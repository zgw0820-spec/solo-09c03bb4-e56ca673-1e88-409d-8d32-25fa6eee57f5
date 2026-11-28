"""End-to-end self test for the range-lock drill service.

Two suites:
  A) in-process FastAPI TestClient: validation, overlap, write-coverage,
     simulated restart (startup hook re-run against the same SQLite file),
     wrong-station reclaim and early grace opening;
  B) real uvicorn subprocess restarts on a persistent data directory:
     restart persistence, double restart inside the grace period, grace
     expiry, late-reclaim refusal and range reallocation.

Run:  PYTHONPATH=/tmp/pylibs python3 tests/selftest.py
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TMP = Path(tempfile.mkdtemp(prefix="lockdrill-test-"))
DATA_A = TMP / "data_inproc"
DATA_A2 = TMP / "data_inspect"
DATA_B = TMP / "data_subproc"
DATA_A.mkdir()
DATA_A2.mkdir()
DATA_B.mkdir()

# Subprocess suite reads configuration from the environment; the in-process
# suite re-points the imported module attributes below.
os.environ["DATA_DIR"] = str(DATA_B)
os.environ["LOCK_DB_PATH"] = str(DATA_B / "locks.db")
os.environ["SAMPLE_FILE"] = str(DATA_B / "sample.bin")
os.environ["GRACE_PERIOD_SECONDS"] = "60"
os.environ["SAMPLE_FILE_SIZE"] = "1048576"
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app import baseline as baseline_mod  # noqa: E402
from app import database as db  # noqa: E402
from app import main  # noqa: E402
from app.inspection import diff_ranges  # noqa: E402
from app.main import app  # noqa: E402

# Isolate suite A in its own data directory (module-level constants).
# Both modules must point at the same path: on_startup() calls database
# helpers via the original database module reference.
db.DB_PATH = str(DATA_A / "locks.db")
main.DATA_DIR = str(DATA_A)
main.SAMPLE_FILE = str(DATA_A / "sample.bin")
main.BASELINE_FILE = str(DATA_A / "baseline.bin")
main.INSPECTION_BLOCK_SIZE = 4096
main.INSPECTION_BLOCK_DELAY = 0
SAMPLE_FILE = main.SAMPLE_FILE
BASELINE_FILE = main.BASELINE_FILE


def repoint(data_dir: Path) -> None:
    """Point the app modules and this test at a fresh data directory."""
    global SAMPLE_FILE, BASELINE_FILE
    db.DB_PATH = str(data_dir / "locks.db")
    main.DATA_DIR = str(data_dir)
    main.SAMPLE_FILE = str(data_dir / "sample.bin")
    main.BASELINE_FILE = str(data_dir / "baseline.bin")
    SAMPLE_FILE = main.SAMPLE_FILE
    BASELINE_FILE = main.BASELINE_FILE

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def expect_error(resp, status: int, name: str) -> None:
    check(name, resp.status_code == status, f"got {resp.status_code} {resp.text}")


def wait_inspection(c, timeout: float = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = c.get("/api/state").json()
        if st["inspection_running"] is None:
            return st["inspections"][0]
        time.sleep(0.02)
    raise RuntimeError("inspection did not finish")


def run_inspection(c) -> dict:
    r = c.post("/api/inspect")
    check("inspection started", r.status_code == 202, r.text)
    iid = r.json()["id"]
    wait_inspection(c)
    return c.get(f"/api/inspect/{iid}").json()


# ---------------------------------------------------------------------------
# Suite A: in-process TestClient
# ---------------------------------------------------------------------------

def suite_in_process() -> None:
    print("== Suite A: in-process API behavior ==")
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        check("fresh start: grace inactive", st["grace"]["active"] is False)

        # --- acquire / overlap ------------------------------------------------
        r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
        check("A acquires [0,128)", r.status_code == 201, r.text)
        l1 = r.json()["id"]

        expect_error(
            c.post("/api/locks", json={"station_id": "B", "start": 64, "length": 10}),
            409, "overlapping acquire refused",
        )
        r = c.post("/api/locks", json={"station_id": "B", "start": 128, "length": 64})
        check("adjacent [128,192) does not overlap", r.status_code == 201, r.text)
        l2 = r.json()["id"]

        expect_error(
            c.post("/api/locks", json={"station_id": "A", "start": 1_048_570, "length": 100}),
            422, "range beyond file size refused",
        )

        # --- trial write coverage --------------------------------------------
        r = c.post("/api/write", json={"station_id": "A", "start": 0, "length": 128})
        check("A writes fully covered range", r.status_code == 200, r.text)
        expect_error(
            c.post("/api/write", json={"station_id": "A", "start": 64, "length": 200}),
            403, "partially covered write refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "B", "start": 0, "length": 10}),
            403, "write under another station's lock refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "C", "start": 500, "length": 10}),
            403, "write with no lock refused",
        )
        with open(SAMPLE_FILE, "rb") as fh:
            head = fh.read(8)
        check("bytes actually landed in sample file", head == b"AAAAAAAA", head)

        # --- release / ownership ---------------------------------------------
        expect_error(
            c.post(f"/api/locks/{l1}/release", json={"station_id": "B"}),
            403, "non-owner release refused",
        )
        r = c.post(f"/api/locks/{l2}/release", json={"station_id": "B"})
        check("owner releases lock", r.status_code == 200 and r.json()["status"] == "released")
        r = c.post("/api/locks", json={"station_id": "C", "start": 128, "length": 64})
        check("released range allocatable again", r.status_code == 201, r.text)
        c.post(f"/api/locks/{r.json()['id']}/release", json={"station_id": "C"})
        # Only l1 remains held going into the restart.

    # --- simulated restart: run the startup hook again on the same DB --------
    print("-- simulated service restart (same SQLite file) --")
    from app.main import on_startup

    on_startup()
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        check("grace active after restart", st["grace"]["active"] is True)
        check("one reclaimable lock waiting", st["grace"]["reclaimable"] == 1)

        expect_error(
            c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
            409, "new application refused during grace",
        )
        expect_error(
            c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "B"}),
            403, "reclaim by wrong station refused",
        )
        r = c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "A"})
        check("original station reclaims lock", r.status_code == 200 and r.json()["status"] == "held", r.text)

        st = c.get("/api/state").json()
        check("grace ends early after last reclaim", st["grace"]["active"] is False)
        r = c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10})
        check("fresh applications reopen early", r.status_code == 201, r.text)

        r = c.post("/api/write", json={"station_id": "A", "start": 0, "length": 16})
        check("reclaimed lock permits writes again", r.status_code == 200, r.text)


# ---------------------------------------------------------------------------
# Suite A2: index inspection, baseline and concurrent trial writes
# ---------------------------------------------------------------------------

def damaged_byte(path: str, offset: int) -> bytes:
    """Corrupt a single byte outside any API path (simulated media damage).

    Returns the byte originally present, and stores a value guaranteed to
    differ from it (the sample file starts full of zeroes, so writing a zero
    would not be corruption at all).
    """
    with open(path, "r+b") as fh:
        fh.seek(offset)
        original = fh.read(1)
        fh.seek(offset)
        fh.write(b"\x00" if original != b"\x00" else b"\xff")
        fh.flush()
        os.fsync(fh.fileno())
    return original


def read_span(path: str, start: int, length: int) -> bytes:
    with open(path, "rb") as fh:
        fh.seek(start)
        return fh.read(length)


def suite_inspection() -> None:
    print("== Suite A2: inspection, baseline, concurrent writes ==")

    # --- diff helper: contiguous runs in absolute coordinates ---------------
    d = diff_ranges(b"abc", b"abc", 4096)
    check("diff helper: identical block -> no ranges", d == [], str(d))
    d = diff_ranges(b"abXde", b"abcde", 4096)
    check("diff helper: one changed byte -> one range",
          d == [{"start": 4098, "end": 4099, "length": 1}], str(d))
    d = diff_ranges(b"XbcYe", b"abcde", 4096)
    check("diff helper: two runs -> two ranges",
          [(r["start"], r["end"]) for r in d] == [(4096, 4097), (4099, 4100)],
          str(d))

    # Fresh data directory: no locks exist, so the restart hook does not open
    # a grace period.
    repoint(DATA_A2)
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        sf = st["sample_file"]
        check("baseline exists on first enable", sf["baseline_size"] == sf["size"],
              str(sf))
        check("baseline remembers its creation time",
              sf["baseline_created_at"] is not None, str(sf))
        check("first enable starts from a clean sample",
              read_span(SAMPLE_FILE, 0, main.SAMPLE_FILE_SIZE)
              == read_span(BASELINE_FILE, 0, main.SAMPLE_FILE_SIZE))

        # --- clean inspection -------------------------------------------------
        d = run_inspection(c)
        check("clean scan completes", d["status"] == "completed", str(d))
        check("clean scan has no mismatching block", d["mismatch_blocks"] == 0)
        check("clean scan keeps no findings", d["findings"] == [], str(d))

        # --- simulated single-byte corruption at block 3 ----------------------
        B = main.INSPECTION_BLOCK_SIZE
        original_byte = damaged_byte(SAMPLE_FILE, 3 * B + 17)
        d = run_inspection(c)
        check("one corrupted byte -> exactly one mismatching block",
              d["mismatch_blocks"] == 1, str(d))
        check("finding names block 3", d["findings"][0]["block_index"] == 3, str(d))
        check("block range reported is [12288, 16384)",
              (d["findings"][0]["start"], d["findings"][0]["end"]) == (3 * B, 4 * B),
              str(d["findings"][0]))
        check("exact corrupt byte reported",
              [(r["start"], r["end"]) for r in d["findings"][0]["diff_ranges"]]
              == [(3 * B + 17, 3 * B + 18)], str(d["findings"][0]))

        # --- trial write inside the already-damaged block ---------------------
        # Station locks the whole block, writes a span that does not include
        # the corrupted byte.  The baseline updates only for the written
        # span, so the pre-existing damage must still be reported.
        r = c.post("/api/locks", json={"station_id": "D", "start": 3 * B,
                                       "length": B})
        check("station D locks damaged block", r.status_code == 201, r.text)
        lid = r.json()["id"]
        r = c.post("/api/write", json={"station_id": "D", "start": 3 * B + 100,
                                       "length": 50, "pattern": "Q"})
        check("partial trial write in damaged block succeeds", r.status_code == 200,
              r.text)
        check("response names the baseline span",
              r.json()["baseline_updated"] == [3 * B + 100, 3 * B + 150],
              str(r.json()))
        check("sample bytes landed",
              read_span(SAMPLE_FILE, 3 * B + 100, 50) == b"Q" * 50)
        check("baseline updated only for written bytes",
              read_span(BASELINE_FILE, 3 * B + 100, 50) == b"Q" * 50)
        check("baseline keeps the pre-damage byte at the corrupted offset",
              read_span(BASELINE_FILE, 3 * B + 17, 1) == original_byte
              and read_span(SAMPLE_FILE, 3 * B + 17, 1) != original_byte,
              f"baseline={read_span(BASELINE_FILE, 3 * B + 17, 1)!r} "
              f"sample={read_span(SAMPLE_FILE, 3 * B + 17, 1)!r}")
        d = run_inspection(c)
        check("same block still reported after local trial write",
              d["mismatch_blocks"] == 1
              and d["findings"][0]["block_index"] == 3, str(d))
        check("only the old damage range remains",
              [(r["start"], r["end"]) for r in d["findings"][0]["diff_ranges"]]
              == [(3 * B + 17, 3 * B + 18)], str(d["findings"][0]))

        # --- refused trial write leaves baseline unchanged --------------------
        before = read_span(BASELINE_FILE, 0, main.SAMPLE_FILE_SIZE)
        expect_error(
            c.post("/api/write", json={"station_id": "E", "start": 5000,
                                       "length": 10, "pattern": "E"}),
            403, "trial write without lock refused",
        )
        after = read_span(BASELINE_FILE, 0, main.SAMPLE_FILE_SIZE)
        check("failed trial write leaves baseline byte-identical",
              before == after)
        st = c.get("/api/state").json()
        check("failed attempt is still in the audit trail (not rolled back)",
              st["recent_write_attempts"][0]["success"] == 0
              and st["recent_write_attempts"][0]["station_id"] == "E", str(st))

        # --- a write outside the damaged block repairs its own block ----------
        r = c.post("/api/locks", json={"station_id": "F", "start": 2 * B,
                                       "length": B})
        check("station F locks a clean block", r.status_code == 201, r.text)
        fid = r.json()["id"]
        r = c.post("/api/write", json={"station_id": "F", "start": 2 * B,
                                       "length": 10, "pattern": "F"})
        check("write to clean block succeeds", r.status_code == 200, r.text)
        c.post(f"/api/locks/{fid}/release", json={"station_id": "F"})

        # --- restart keeps the saved baseline (damage not absorbed) -----------
        # If startup recopied the sample file, the corrupt byte would become
        # the new "truth" and the next scan would be clean.  It must not.
        from app.main import on_startup
        on_startup()
        st = c.get("/api/state").json()
        d = run_inspection(c)
        check("restart reuses saved baseline; damage still reported",
              d["mismatch_blocks"] == 1
              and [(r["start"], r["end"]) for r in d["findings"][0]["diff_ranges"]]
              == [(3 * B + 17, 3 * B + 18)], str(d))
        check("baseline size unchanged across restart",
              st["sample_file"]["baseline_size"] == main.SAMPLE_FILE_SIZE)
        check("restart did not recopy the sample into the baseline",
              read_span(BASELINE_FILE, 3 * B + 17, 1) == original_byte)

        # --- concurrent inspection and trial write ---------------------------
        # Pacing after each block's read lock gives the writer a wide window;
        # the write must complete while the scan is still running, and the
        # scan must not observe a half-written block.
        # The restart moved station D's held lock to reclaimable and opened a
        # grace period; reclaim it so applications work again.
        r = c.post(f"/api/locks/{lid}/reclaim", json={"station_id": "D"})
        check("reclaim after restart for concurrency phase", r.status_code == 200,
              r.text)
        main.INSPECTION_BLOCK_DELAY = 0.02
        c.post("/api/locks", json={"station_id": "G", "start": 5 * B, "length": B})
        r = c.post("/api/inspect")
        check("paced inspection starts", r.status_code == 202, r.text)
        iid = r.json()["id"]
        time.sleep(0.1)
        st = c.get("/api/state").json()
        check("scan is still running when the write is attempted",
              st["inspection_running"] is not None, str(st["inspection_running"]))
        t0 = time.time()
        r = c.post("/api/write", json={"station_id": "G", "start": 5 * B + 1,
                                       "length": 4094, "pattern": "G"})
        elapsed = time.time() - t0
        st = c.get("/api/state").json()
        check("trial write succeeds during a running inspection",
              r.status_code == 200, r.text)
        check("trial write did not wait for the whole scan",
              elapsed < 1.0, f"took {elapsed:.2f}s")
        check("scan was still incomplete when the write returned",
              st["inspection_running"] is not None,
              str(st["inspection_running"]))
        wait_inspection(c)
        got = c.get(f"/api/inspect/{iid}").json()
        check("paced scan completed", got["status"] == "completed", str(got))
        # Block 5: byte 5B+0 was never written (still 0 == baseline), bytes
        # 5B+1..5B+4095 were written and baseline-updated -> clean block.
        check("interleaved write leaves its block consistent (no false finding)",
              all(f["block_index"] != 5 for f in got["findings"]), str(got["findings"]))
        check("only the standing block-3 damage is reported",
              got["mismatch_blocks"] == 1, str(got))

        # --- baseline size mismatch is refused, never silently rebuilt -------
        with open(BASELINE_FILE, "ab") as fh:
            fh.write(b"\x00")
        r = c.post("/api/inspect")
        check("size-mismatched baseline refuses inspection",
              r.status_code == 409, r.text)
        with open(BASELINE_FILE, "r+b") as fh:
            fh.truncate(main.SAMPLE_FILE_SIZE)
        main.INSPECTION_BLOCK_DELAY = 0


# ---------------------------------------------------------------------------
# Suite B: real subprocess restarts
# ---------------------------------------------------------------------------

def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, port: int, grace: str):
        self.port = port
        env = os.environ.copy()
        env["GRACE_PERIOD_SECONDS"] = grace
        env["PYTHONPATH"] = "/tmp/pylibs"
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
            cwd=str(ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=10)

    def wait_up(self, timeout: float = 20) -> None:
        deadline = time.time() + timeout
        with self.client() as c:
            while time.time() < deadline:
                try:
                    if c.get("/api/state").status_code == 200:
                        return
                except httpx.TransportError:
                    pass
                time.sleep(0.2)
        out = self.proc.stdout.read() if self.proc.stdout else ""
        raise RuntimeError(f"server did not start; output:\n{out}")

    def stop(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def suite_subprocess() -> None:
    print("== Suite B: real uvicorn process restarts (3s grace) ==")
    port = free_port()

    # -- process life #1: create three locks, release one --------------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
            l1 = r.json()["id"]
            r = c.post("/api/locks", json={"station_id": "B", "start": 200, "length": 100})
            l2 = r.json()["id"]
            r = c.post("/api/locks", json={"station_id": "A", "start": 400, "length": 100})
            l3 = r.json()["id"]
            c.post(f"/api/locks/{l2}/release", json={"station_id": "B"})
            c.post("/api/write", json={"station_id": "A", "start": 0, "length": 32, "pattern": "PERSIST"})
            check("life#1: three locks created, one released", True)
    finally:
        srv.stop()

    # -- process life #2: restart, grace period begins -----------------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#2: grace active", st["grace"]["active"] is True)
            check("life#2: held locks turned reclaimable",
                  by_id[l1]["status"] == "reclaimable" and by_id[l3]["status"] == "reclaimable")
            check("life#2: released lock stays released", by_id[l2]["status"] == "released")
            expect_error(
                c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
                409, "life#2: new lock refused during grace",
            )
            r = c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "A"})
            check("life#2: A reclaims l1", r.status_code == 200 and r.json()["status"] == "held")
            st = c.get("/api/state").json()
            check("life#2: grace stays active while l3 waits", st["grace"]["active"] is True)
    finally:
        srv.stop()

    # -- process life #3: restart AGAIN inside the grace period --------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#3: grace still active after second restart", st["grace"]["active"] is True)
            check("life#3: re-held lock becomes reclaimable again", by_id[l1]["status"] == "reclaimable")
            check("life#3: waiting lock survived restart", by_id[l3]["status"] == "reclaimable")
            check("life#3: released lock never restored", by_id[l2]["status"] == "released")
            check("life#3: two reclaimable locks", st["grace"]["reclaimable"] == 2)

            expect_error(
                c.post(f"/api/locks/{l3}/reclaim", json={"station_id": "B"}),
                403, "life#3: wrong station cannot reclaim l3",
            )
            r = c.post(f"/api/locks/{l3}/reclaim", json={"station_id": "A"})
            check("life#3: A reclaims l3", r.status_code == 200)
            expect_error(
                c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
                409, "life#3: applications still refused (l1 waiting)",
            )
            r = c.post(f"/api/locks/{l1}/release", json={"station_id": "A"})
            check("life#3: A releases waiting l1", r.status_code == 200)
            st = c.get("/api/state").json()
            check("life#3: grace opens early once none wait", st["grace"]["active"] is False)
            r = c.post("/api/locks", json={"station_id": "B", "start": 600, "length": 50})
            check("life#3: new application accepted after early open", r.status_code == 201, r.text)
            l4 = r.json()["id"]
    finally:
        srv.stop()

    # -- process life #4: grace expiry, late reclaim and reallocation --------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#4: grace active again", st["grace"]["active"] is True)
            check("life#4: l4 reclaimable", by_id[l4]["status"] == "reclaimable")
            expect_error(
                c.post("/api/locks", json={"station_id": "C", "start": 700, "length": 10}),
                409, "life#4: applications refused while grace runs",
            )
            print("  ... waiting for 3s grace to elapse ...")
            time.sleep(4.0)
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#4: grace inactive after deadline", st["grace"]["active"] is False)
            check("life#4: un-reclaimed lock marked expired", by_id[l4]["status"] == "expired")
            expect_error(
                c.post(f"/api/locks/{l4}/reclaim", json={"station_id": "B"}),
                410, "life#4: late reclaim refused (410 Gone)",
            )
            r = c.post("/api/locks", json={"station_id": "C", "start": 600, "length": 50})
            check("life#4: expired range reallocated to another station", r.status_code == 201, r.text)
            r = c.post("/api/write", json={"station_id": "C", "start": 600, "length": 20, "pattern": "C"})
            check("life#4: write under new lock succeeds", r.status_code == 200, r.text)
            with open(DATA_B / "sample.bin", "rb") as fh:
                fh.seek(0)
                check("life#4: earlier writes persisted across restarts",
                      fh.read(7) == b"PERSIST")
    finally:
        srv.stop()


if __name__ == "__main__":
    suite_in_process()
    suite_inspection()
    suite_subprocess()
    print(f"\n{('ALL GREEN' if FAIL == 0 else 'FAILURES PRESENT')}: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
