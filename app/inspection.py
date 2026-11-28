"""Background block-wise inspection of the sample file against the baseline.

Every block is compared as a pair of snapshots taken together under the file
read lock: the sample bytes read now and the baseline bytes read now.  The
read lock is held only for those two reads and is released before the block
is compared and its progress persisted, so a trial write never waits for a
whole scan to finish -- only for the microseconds a single block is being
read.
"""
from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass

from . import database as db
from .baseline import FILE_LOCK


DEFAULT_BLOCK_SIZE = 4096


def diff_ranges(sample: bytes, baseline: bytes, offset: int) -> list[dict]:
    """Contiguous byte runs that differ, in absolute file coordinates."""
    ranges: list[dict] = []
    run_start: int | None = None
    limit = min(len(sample), len(baseline))
    for i in range(limit):
        if sample[i] != baseline[i]:
            if run_start is None:
                run_start = i
        elif run_start is not None:
            ranges.append({"start": offset + run_start, "end": offset + i,
                           "length": i - run_start})
            run_start = None
    if run_start is not None:
        ranges.append({"start": offset + run_start, "end": offset + limit,
                       "length": limit - run_start})
    if len(sample) != len(baseline):
        ranges.append({"start": offset + limit,
                       "end": offset + max(len(sample), len(baseline)),
                       "length": abs(len(sample) - len(baseline))})
    return ranges


@dataclass
class _Active:
    inspection_id: int
    thread: threading.Thread


class InspectionRunner:
    """Owns at most one running inspection per process."""

    def __init__(self, db_path: str, sample_path: str, baseline_path: str,
                 block_size: int = DEFAULT_BLOCK_SIZE, block_delay: float = 0.0,
                 guard=None):
        self.db_path = db_path
        self.sample_path = sample_path
        self.baseline_path = baseline_path
        self.block_size = block_size
        self.block_delay = block_delay
        self._guard_lock = guard if guard is not None else FILE_LOCK
        self._guard = threading.Lock()
        self._active: _Active | None = None

    # -- public API ---------------------------------------------------------

    def active_id(self) -> int | None:
        with self._guard:
            a = self._active
            return a.inspection_id if a and a.thread.is_alive() else None

    def start(self) -> dict:
        """Create the inspection record and launch the scan thread."""
        sample_size = os.path.getsize(self.sample_path)
        baseline_size = os.path.getsize(self.baseline_path)
        if sample_size != baseline_size:
            raise ValueError(
                f"sample file ({sample_size} B) and baseline ({baseline_size} B) "
                "differ in size; inspection not started"
            )
        total_blocks = (sample_size + self.block_size - 1) // self.block_size
        now = time.time()
        with self._guard:
            if self._active and self._active.thread.is_alive():
                raise RuntimeError(
                    f"inspection #{self._active.inspection_id} is still running"
                )
            with db.transaction(self.db_path) as conn:
                cur = conn.execute(
                    "INSERT INTO inspections(block_size, status, total_blocks, "
                    "blocks_scanned, mismatch_blocks, started_at) "
                    "VALUES(?, 'running', ?, 0, 0, ?)",
                    (self.block_size, total_blocks, now),
                )
                inspection_id = cur.lastrowid
            thread = threading.Thread(
                target=self._run,
                args=(inspection_id, sample_size, total_blocks, now),
                name=f"inspection-{inspection_id}",
                daemon=True,
            )
            self._active = _Active(inspection_id, thread)
            thread.start()
        return self.summary(inspection_id)

    def summary(self, inspection_id: int) -> dict:
        with db.get_conn(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM inspections WHERE id = ?", (inspection_id,)
            ).fetchone()
        if row is None:
            raise KeyError(inspection_id)
        return _row_to_summary(row)

    def detail(self, inspection_id: int) -> dict:
        with db.get_conn(self.db_path) as conn:
            row = conn.execute(
                "SELECT * FROM inspections WHERE id = ?", (inspection_id,)
            ).fetchone()
            findings = [
                dict(r)
                for r in conn.execute(
                    "SELECT * FROM inspection_findings "
                    "WHERE inspection_id = ? ORDER BY block_index",
                    (inspection_id,),
                ).fetchall()
            ]
        if row is None:
            raise KeyError(inspection_id)
        payload = _row_to_summary(row)
        payload["findings"] = [
            {**f, "diff_ranges": json.loads(f["diff_ranges"])}
            for f in findings
        ]
        return payload

    @staticmethod
    def summaries(limit: int = 20, db_path: str | None = None) -> list[dict]:
        with db.get_conn(db_path or db.DB_PATH) as conn:
            return [
                _row_to_summary(r)
                for r in conn.execute(
                    "SELECT * FROM inspections ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            ]

    # -- scan ---------------------------------------------------------------

    def _run(self, inspection_id: int, sample_size: int, total_blocks: int,
             started_at: float) -> None:
        mismatch_blocks = 0
        scanned = 0
        try:
            with open(self.sample_path, "rb") as sf, \
                    open(self.baseline_path, "rb") as bf:
                for block_index in range(total_blocks):
                    offset = block_index * self.block_size
                    length = min(self.block_size, sample_size - offset)
                    # One read lock covers both reads: same instant, no
                    # trial write can slip between them.
                    with self._guard_lock.read():
                        sf.seek(offset)
                        sample = sf.read(length)
                        bf.seek(offset)
                        baseline = bf.read(length)
                    diffs = diff_ranges(sample, baseline, offset)
                    scanned += 1
                    if diffs:
                        mismatch_blocks += 1
                    # Persist outside the read lock: a trial write waits at
                    # most for this block's two reads, never for the DB write.
                    with db.transaction(self.db_path) as conn:
                        conn.execute(
                            "UPDATE inspections SET blocks_scanned = ?, "
                            "mismatch_blocks = ? WHERE id = ?",
                            (scanned, mismatch_blocks, inspection_id),
                        )
                        if diffs:
                            conn.execute(
                                "INSERT INTO inspection_findings("
                                "inspection_id, block_index, start, end, length, "
                                "diff_ranges, created_at) VALUES(?,?,?,?,?,?,?)",
                                (
                                    inspection_id, block_index, offset,
                                    offset + length, length,
                                    json.dumps(diffs), time.time(),
                                ),
                            )
                    if self.block_delay:
                        # Deliberate pacing after the lock is released: lets
                        # demos (and tests) observe interleaved trial writes.
                        time.sleep(self.block_delay)
            with db.transaction(self.db_path) as conn:
                conn.execute(
                    "UPDATE inspections SET status = 'completed', "
                    "finished_at = ?, blocks_scanned = ?, mismatch_blocks = ? "
                    "WHERE id = ?",
                    (time.time(), scanned, mismatch_blocks, inspection_id),
                )
        except BaseException as exc:  # noqa: BLE001 - reported on the record
            with db.transaction(self.db_path) as conn:
                conn.execute(
                    "UPDATE inspections SET status = 'failed', "
                    "finished_at = ?, blocks_scanned = ?, mismatch_blocks = ?, "
                    "error = ? WHERE id = ?",
                    (time.time(), scanned, mismatch_blocks, repr(exc),
                     inspection_id),
                )


def mark_interrupted(db_path: str, now: float) -> int:
    """Close out scans left ``running`` by a previous process life."""
    with db.transaction(db_path) as conn:
        cur = conn.execute(
            "UPDATE inspections SET status = 'interrupted', finished_at = ? "
            "WHERE status = 'running'",
            (now,),
        )
        return cur.rowcount


def _row_to_summary(row) -> dict:
    return {
        "id": row["id"],
        "block_size": row["block_size"],
        "status": row["status"],
        "total_blocks": row["total_blocks"],
        "blocks_scanned": row["blocks_scanned"],
        "mismatch_blocks": row["mismatch_blocks"],
        "progress": (
            row["blocks_scanned"] / row["total_blocks"]
            if row["total_blocks"] else 1.0
        ),
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "error": row["error"],
    }
