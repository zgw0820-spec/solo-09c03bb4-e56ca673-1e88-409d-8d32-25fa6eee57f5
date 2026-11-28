"""FastAPI drill page: byte-range locks on a shared NFS-style job index.

Scenario (printing-shop imposition stations):
  * stations acquire / release / reclaim byte-range locks on one sample file;
  * a trial write is allowed only when a *valid* lock held by that station
  * fully covers the requested byte range;
  * after a service restart, previously held locks enter a grace period and
    can only be reclaimed by their original station; fresh applications are
    refused while the period is active;
  * a second restart inside the grace period preserves reclaimable locks and
    does not bring released ones back;
  * when every old lock is reclaimed or released, the period ends early;
  * when the deadline passes, un-reclaimed ranges are reallocatable and late
    reclaims are refused.

Index inspection:
  * the first enablement saves the sample file's current bytes as the
    baseline; later restarts reuse that saved baseline;
  * an inspection walks the file in blocks and reports the absolute byte
    ranges of mismatching blocks;
  * each block compares sample and baseline snapshots taken under the same
    file read lock, so a concurrent trial write is never half-observed;
  * the lock is held only per block, so a station need not wait for a whole
    scan before writing;
  * a successful trial write updates the baseline for exactly the written
    bytes; a failed trial leaves the baseline untouched.  Corruption that
    already exists elsewhere in the same block therefore still shows up in
    later inspections.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import baseline as baseline_mod
from . import database as db
from .inspection import InspectionRunner, mark_interrupted

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GRACE_PERIOD_SECONDS = float(os.environ.get("GRACE_PERIOD_SECONDS", "60"))
DATA_DIR = os.environ.get("DATA_DIR", "/data")
SAMPLE_FILE = os.environ.get("SAMPLE_FILE", os.path.join(DATA_DIR, "sample.bin"))
BASELINE_FILE = os.environ.get(
    "BASELINE_FILE", os.path.join(DATA_DIR, "baseline.bin")
)
SAMPLE_FILE_SIZE = int(os.environ.get("SAMPLE_FILE_SIZE", "1048576"))  # 1 MiB
MAX_LOCK_LENGTH = int(os.environ.get("MAX_LOCK_LENGTH", str(SAMPLE_FILE_SIZE)))
INSPECTION_BLOCK_SIZE = int(os.environ.get("INSPECTION_BLOCK_SIZE", "4096"))  # 4 KiB
# Optional per-block pacing *after* the read lock is released; used by demos
# and tests to interleave trial writes with a scan.
INSPECTION_BLOCK_DELAY = float(os.environ.get("INSPECTION_BLOCK_DELAY", "0"))

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")

# The runner is constructed at import time, but its file/db paths are read
# from this module's globals on each call (see _runner()), so tests can
# re-point them just like DATA_DIR/SAMPLE_FILE.
_INSPECTOR: InspectionRunner | None = None


def _runner() -> InspectionRunner:
    global _INSPECTOR
    if _INSPECTOR is None:
        _INSPECTOR = InspectionRunner(
            db_path=db.DB_PATH,
            sample_path=SAMPLE_FILE,
            baseline_path=BASELINE_FILE,
            block_size=INSPECTION_BLOCK_SIZE,
            block_delay=INSPECTION_BLOCK_DELAY,
        )
    # Tests may re-point the module globals after import; keep the runner in
    # sync with them on every use.
    _INSPECTOR.db_path = db.DB_PATH
    _INSPECTOR.sample_path = SAMPLE_FILE
    _INSPECTOR.baseline_path = BASELINE_FILE
    _INSPECTOR.block_size = INSPECTION_BLOCK_SIZE
    _INSPECTOR.block_delay = INSPECTION_BLOCK_DELAY
    return _INSPECTOR


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------

class LockRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)


class ReclaimRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)


class WriteRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)
    pattern: str | None = Field(default=None, max_length=32)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _row_to_lock(row) -> dict:
    return {
        "id": row["id"],
        "station_id": row["station_id"],
        "start": row["start"],
        "length": row["length"],
        "end": row["start"] + row["length"],
        "status": row["status"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _validate_range(start: int, length: int) -> None:
    if start + length > SAMPLE_FILE_SIZE:
        raise HTTPException(
            status_code=422,
            detail=(
                f"range [{start}, {start + length}) exceeds sample file "
                f"size {SAMPLE_FILE_SIZE}"
            ),
        )
    if length > MAX_LOCK_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"lock length {length} exceeds maximum {MAX_LOCK_LENGTH}",
        )


def _overlapping_active_lock(conn, start: int, length: int, exclude_id: int | None = None):
    """Return an active (held/reclaimable) lock overlapping [start, start+length)."""
    end = start + length
    sql = (
        "SELECT * FROM locks WHERE status IN ('held', 'reclaimable') "
        "AND start < ? AND (start + length) > ? "
        "ORDER BY id"
    )
    params: list = [end, start]
    if exclude_id is not None:
        sql = sql.replace("ORDER BY id", "AND id != ? ORDER BY id")
        params.append(exclude_id)
    return conn.execute(sql, params).fetchone()


def _state_payload(conn) -> dict:
    now = time.time()
    db.sweep_expired(conn, now)
    deadline = db.grace_deadline(conn)
    active = db.grace_active(conn, now)
    locks = [
        _row_to_lock(r)
        for r in conn.execute("SELECT * FROM locks ORDER BY id").fetchall()
    ]
    attempts = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM write_attempts ORDER BY id DESC LIMIT 20"
        ).fetchall()
    ]
    runner = _runner()
    inspections = runner.summaries(limit=20, db_path=db.DB_PATH)
    running = [i for i in inspections if i["status"] == "running"]
    baseline_exists = os.path.exists(BASELINE_FILE)
    baseline_created_at = db.get_meta(conn, "baseline_created_at")
    return {
        "now": now,
        "grace": {
            "active": active,
            "deadline": deadline,
            "remaining_seconds": max(0.0, deadline - now) if deadline and active else 0,
            "grace_period_seconds": GRACE_PERIOD_SECONDS,
            "reclaimable": db.reclaimable_count(conn),
        },
        "sample_file": {
            "path": SAMPLE_FILE,
            "size": SAMPLE_FILE_SIZE,
            "baseline_path": BASELINE_FILE,
            "baseline_size": os.path.getsize(BASELINE_FILE) if baseline_exists else None,
            "baseline_created_at": (
                float(baseline_created_at) if baseline_created_at else None
            ),
        },
        "locks": locks,
        "recent_write_attempts": attempts,
        "inspections": inspections,
        "inspection_running": running[0] if running else None,
        "inspection_block_size": INSPECTION_BLOCK_SIZE,
    }


def _ensure_sample_file() -> None:
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    p = Path(SAMPLE_FILE)
    if not p.exists():
        with open(p, "wb") as fh:
            fh.truncate(SAMPLE_FILE_SIZE)


def _ensure_baseline() -> dict:
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    return baseline_mod.ensure_baseline(SAMPLE_FILE, BASELINE_FILE)


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------

app = FastAPI(title="Imposition Range-Lock Drill", version="1.0.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.on_event("startup")
def on_startup() -> None:
    """(Re)start handling: enter a fresh grace period over old held locks."""
    db.init_db()
    _ensure_sample_file()
    baseline_mod.FILE_LOCK.configure(os.path.join(DATA_DIR, ".file.lock"))
    baseline_meta = _ensure_baseline()
    now = time.time()
    with db.transaction() as conn:
        # Held locks from the previous process life become reclaimable.
        # Reclaimable locks survive a second restart; released/expired stay
        # terminal and never come back.
        conn.execute(
            "UPDATE locks SET status = 'reclaimable', updated_at = ? "
            "WHERE status = 'held'",
            (now,),
        )
        waiting = db.reclaimable_count(conn)
        if waiting > 0:
            db.set_meta(
                conn, "grace_deadline", str(now + GRACE_PERIOD_SECONDS)
            )
        else:
            # Nothing to wait for: applications stay open.
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        if baseline_meta["created_on_this_start"]:
            db.set_meta(conn, "baseline_created_at", str(now))
        elif db.get_meta(conn, "baseline_created_at") is None:
            # Baseline predates this metadata key (or was restored manually):
            # record what the filesystem can tell us, never recopy the file.
            db.set_meta(
                conn, "baseline_created_at", str(baseline_meta["initialized_at"])
            )
    # A scan from the previous life cannot have completed; label it so it is
    # not mistaken for a live one.  Its findings so far are kept.
    mark_interrupted(db.DB_PATH, now)


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/state")
def get_state():
    with db.get_conn() as conn:
        return _state_payload(conn)


@app.post("/api/locks", status_code=201)
def acquire_lock(req: LockRequest):
    _validate_range(req.start, req.length)
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.grace_active(conn, now):
            deadline = db.grace_deadline(conn)
            raise HTTPException(
                status_code=409,
                detail=(
                    "grace period active after restart: existing stations must "
                    f"reclaim their locks first ({max(0.0, deadline - now):.1f}s "
                    "remaining); new lock applications are refused"
                ),
            )
        clash = _overlapping_active_lock(conn, req.start, req.length)
        if clash is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"overlaps active lock #{clash['id']} "
                    f"[{clash['start']}, {clash['start'] + clash['length']}) "
                    f"held/reclaimable by station '{clash['station_id']}'"
                ),
            )
        cur = conn.execute(
            "INSERT INTO locks(station_id, start, length, status, created_at, updated_at) "
            "VALUES(?, ?, ?, 'held', ?, ?)",
            (req.station_id, req.start, req.length, now, now),
        )
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (cur.lastrowid,)).fetchone()
        return _row_to_lock(row)


@app.post("/api/locks/{lock_id}/reclaim")
def reclaim_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["status"] == "held":
            if row["station_id"] == req.station_id:
                raise HTTPException(
                    status_code=409, detail=f"lock #{lock_id} is already held by you"
                )
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is currently held"
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409,
                detail=f"lock #{lock_id} was released and cannot be reclaimed",
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410,
                detail=(
                    f"grace period ended before reclaim: lock #{lock_id} expired "
                    "and its range may have been reallocated; late reclaim refused"
                ),
            )
        # status == reclaimable
        if not db.grace_active(conn, now):
            # Defensive: sweep should normally have marked it expired already.
            raise HTTPException(
                status_code=410,
                detail=f"grace period not active; lock #{lock_id} cannot be reclaimed",
            )
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not reclaim it"
                ),
            )
        conn.execute(
            "UPDATE locks SET status = 'held', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Early reopening: no more waiting locks -> grace period ends now.
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/locks/{lock_id}/release")
def release_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not release it"
                ),
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is already released"
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410, detail=f"lock #{lock_id} already expired"
            )
        was_reclaimable = row["status"] == "reclaimable"
        conn.execute(
            "UPDATE locks SET status = 'released', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Releasing the last waiting old lock also ends the grace period early.
        if was_reclaimable and db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/write")
def trial_write(req: WriteRequest):
    """Attempt to write a byte span; succeeds only under a covering valid lock.

    Lock order is: file writer guard, then the database transaction.  The
    authorisation and the file update happen in one critical section, so a
    lock cannot be released between the check and the write.  A successful
    write updates the baseline for exactly the bytes written; a refused write
    touches neither file, so the baseline stays as it was.
    """
    _validate_range(req.start, req.length)
    pattern = (req.pattern or req.station_id)
    filler = pattern.encode("utf-8", errors="replace")[:32] or b"X"
    payload = (filler * ((req.length // len(filler)) + 1))[: req.length]

    with baseline_mod.FILE_LOCK.write():
        now = time.time()
        refusal: str | None = None
        with db.transaction() as conn:
            db.sweep_expired(conn, now)
            row = conn.execute(
                "SELECT * FROM locks WHERE status = 'held' AND station_id = ? "
                "AND start <= ? AND (start + length) >= ? ORDER BY id LIMIT 1",
                (req.station_id, req.start, req.start + req.length),
            ).fetchone()
            if row is None:
                refusal = (
                    f"station '{req.station_id}' holds no valid lock covering "
                    f"[{req.start}, {req.start + req.length}); write refused"
                )
                locked_id = None
            else:
                locked_id = row["id"]
        if refusal is not None:
            # Record the refusal in its own transaction: the failed attempt
            # must stay in the audit trail, and neither file is touched.
            with db.transaction() as conn:
                conn.execute(
                    "INSERT INTO write_attempts(lock_id, station_id, start, "
                    "length, success, reason, created_at) "
                    "VALUES(?, ?, ?, ?, 0, ?, ?)",
                    (locked_id, req.station_id, req.start, req.length,
                     refusal, now),
                )
            raise HTTPException(status_code=403, detail=refusal)

        file_error: Exception | None = None
        try:
            baseline_mod.write_span_locked(
                SAMPLE_FILE, BASELINE_FILE, req.start, payload
            )
        except OSError as exc:
            file_error = exc

        with db.transaction() as conn:
            if file_error is None:
                conn.execute(
                    "INSERT INTO write_attempts(lock_id, station_id, start, "
                    "length, success, reason, created_at) "
                    "VALUES(?, ?, ?, ?, 1, ?, ?)",
                    (
                        locked_id,
                        req.station_id,
                        req.start,
                        req.length,
                        f"written under lock #{locked_id}; baseline updated for "
                        f"[{req.start}, {req.start + req.length})",
                        now,
                    ),
                )
            else:
                reason = (
                    f"trial write under lock #{locked_id} failed before "
                    f"completion: {file_error!r}"
                )
                conn.execute(
                    "INSERT INTO write_attempts(lock_id, station_id, start, "
                    "length, success, reason, created_at) "
                    "VALUES(?, ?, ?, ?, 0, ?, ?)",
                    (locked_id, req.station_id, req.start, req.length,
                     reason, now),
                )
        if file_error is not None:
            raise HTTPException(status_code=500, detail=reason)
        return JSONResponse(
            status_code=200,
            content={
                "success": True,
                "lock_id": locked_id,
                "station_id": req.station_id,
                "start": req.start,
                "length": req.length,
                "bytes_written": req.length,
                "baseline_updated": [req.start, req.start + req.length],
            },
        )


@app.post("/api/inspect", status_code=202)
def start_inspection():
    """Scan the sample file block by block against the baseline."""
    try:
        summary = _runner().start()
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return summary


@app.get("/api/inspect/{inspection_id}")
def get_inspection(inspection_id: int):
    try:
        return _runner().detail(inspection_id)
    except KeyError:
        raise HTTPException(
            status_code=404, detail=f"inspection #{inspection_id} not found"
        ) from None


@app.get("/api/inspect")
def list_inspections(limit: int = 20):
    limit = max(1, min(limit, 100))
    return {"inspections": _runner().summaries(limit=limit, db_path=db.DB_PATH)}

