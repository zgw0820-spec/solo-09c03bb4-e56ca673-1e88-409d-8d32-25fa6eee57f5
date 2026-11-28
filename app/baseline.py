"""Baseline snapshot and reader/writer coordination for the sample file.

The baseline is a byte-for-byte copy of the *sample file as it was when the
drill was first enabled*.  It is created exactly once and is then kept in
sync only for byte spans that a trial write actually lands.  That byte-level
update is what keeps pre-existing corruption in the untouched part of a block
visible to later inspections.

Inspections and trial writes are coordinated by a reader/writer lock made of
two layers:

* an in-process writer-preferring RW lock (threads of this server), and
* an ``flock`` on a small coordination file (other server processes sharing
  the same data volume).

An inspector holds the read side while it copies the current block and the
matching baseline block, so both come from the same instant; a trial write
holds the write side while it updates the sample file and the baseline, so an
inspector can never observe half of a write.  The lock is taken per block,
not per scan: a station waits at most for the block currently being read or
written, never for the whole inspection.
"""
from __future__ import annotations

import errno
import fcntl
import os
import shutil
import tempfile
import threading
from contextlib import contextmanager
from typing import Iterator


class RWLock:
    """A small writer-preferring reader/writer lock (threads only)."""

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._readers = 0
        self._writer = False
        self._waiting_writers = 0

    @contextmanager
    def read(self) -> Iterator[None]:
        with self._cond:
            while self._writer or self._waiting_writers:
                self._cond.wait()
            self._readers += 1
        try:
            yield
        finally:
            with self._cond:
                self._readers -= 1
                if self._readers == 0:
                    self._cond.notify_all()

    @contextmanager
    def write(self) -> Iterator[None]:
        with self._cond:
            self._waiting_writers += 1
            try:
                while self._writer or self._readers:
                    self._cond.wait()
            finally:
                self._waiting_writers -= 1
            self._writer = True
        try:
            yield
        finally:
            with self._cond:
                self._writer = False
                self._cond.notify_all()


class FileGuard:
    """Thread RW lock + cross-process flock over a coordination file."""

    def __init__(self) -> None:
        self._rw = RWLock()
        self._lock_path: str | None = None

    def configure(self, lock_path: str) -> None:
        self._lock_path = lock_path

    def _flock_path(self, write: bool) -> str:
        path = self._lock_path
        if path is None:
            raise RuntimeError("FileGuard used before configure(lock_path)")
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        return path

    @contextmanager
    def read(self) -> Iterator[None]:
        with self._rw.read():
            path = self._flock_path(False)
            fd = os.open(path, os.O_RDONLY | os.O_CREAT, 0o644)
            try:
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_SH)
                        break
                    except OSError as exc:
                        if exc.errno == errno.EINTR:
                            continue
                        raise
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)

    @contextmanager
    def write(self) -> Iterator[None]:
        with self._rw.write():
            path = self._flock_path(True)
            fd = os.open(path, os.O_RDONLY | os.O_CREAT, 0o644)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)


# Shared by the trial-write endpoint and the inspection worker.
FILE_LOCK = FileGuard()


def ensure_baseline(sample_path: str, baseline_path: str) -> dict:
    """Create the baseline on first enable; never rebuild an existing one.

    Returns metadata about the baseline.  A size mismatch between the saved
    baseline and the current sample file is a configuration error: silently
    rebuilding or padding would destroy the evidence the drill is meant to
    preserve.
    """
    os.makedirs(os.path.dirname(baseline_path) or ".", exist_ok=True)
    created = False

    if not os.path.exists(baseline_path):
        with FILE_LOCK.write():
            # Re-check under the writer lock so concurrent starts do not
            # overwrite each other's copy.
            if not os.path.exists(baseline_path):
                fd, tmp_path = tempfile.mkstemp(
                    prefix=".baseline-", dir=os.path.dirname(baseline_path) or "."
                )
                try:
                    with os.fdopen(fd, "wb") as dst, open(sample_path, "rb") as src:
                        shutil.copyfileobj(src, dst, 64 * 1024)
                        dst.flush()
                        os.fsync(dst.fileno())
                    os.replace(tmp_path, baseline_path)
                    created = True
                except BaseException:
                    try:
                        os.unlink(tmp_path)
                    except FileNotFoundError:
                        pass
                    raise

    sample_size = os.path.getsize(sample_path)
    baseline_size = os.path.getsize(baseline_path)
    if sample_size != baseline_size:
        raise RuntimeError(
            "sample file and saved baseline differ in size "
            f"({sample_size} vs {baseline_size} bytes); refusing to rebuild or "
            "resize the baseline. Restore the sample file or archive the old "
            "baseline deliberately."
        )

    return {
        "path": baseline_path,
        "size": baseline_size,
        "initialized_at": os.path.getmtime(baseline_path),
        "created_on_this_start": created,
    }


def write_span_locked(sample_path: str, baseline_path: str, start: int,
                      payload: bytes) -> None:
    """Land ``payload`` at ``start`` in sample *and* baseline.

    Caller must already hold ``FILE_LOCK.write()``.  Splitting the "already
    locked" variant out keeps the lock order globally consistent
    (file guard first, database transaction second) and avoids re-entering
    the non-reentrant writer lock.

    The sample write is ordered before the baseline write: if the process
    dies between the two, the inspection will report the sample bytes as
    damaged, which is the safe direction for an audit trail.
    """
    with open(sample_path, "r+b") as sf:
        sf.seek(start)
        sf.write(payload)
        sf.flush()
        os.fsync(sf.fileno())
    with open(baseline_path, "r+b") as bf:
        bf.seek(start)
        bf.write(payload)
        bf.flush()
        os.fsync(bf.fileno())


def write_span(sample_path: str, baseline_path: str, start: int,
               payload: bytes) -> None:
    """Convenience wrapper: take the file writer lock, then write."""
    with FILE_LOCK.write():
        write_span_locked(sample_path, baseline_path, start, payload)