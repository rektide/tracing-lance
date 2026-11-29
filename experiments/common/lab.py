"""Paths and process controls shared by the timeline experiment drivers."""

import os
from pathlib import Path
import signal
import tempfile
import time

COMMON = Path(__file__).resolve().parent
WORK = COMMON / ".work"
SINK = COMMON / "sink.py"
BIN = WORK / "target" / "debug"


def new_run(experiment, *artifacts):
    if not __debug__:
        raise SystemExit(
            "Run with Python assertions enabled (no -O or PYTHONOPTIMIZE)."
        )
    for name in ("tracing-lance", *artifacts):
        if not (BIN / name).is_file():
            raise SystemExit(
                f"Missing {BIN / name}; first run python3 experiments/common/build.py"
            )
    os.umask(0o077)
    folder = WORK / "runs" / experiment
    folder.mkdir(parents=True, exist_ok=True)
    run = Path(tempfile.mkdtemp(prefix="run-", dir=folder))
    (run / "tmp").mkdir()
    os.environ["TMPDIR"] = str(run / "tmp")
    return run


def wait_parked(process, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pid, status = os.waitpid(process.pid, os.WUNTRACED | os.WNOHANG)
        if pid:
            if not os.WIFSTOPPED(status):
                process.returncode = os.waitstatus_to_exitcode(status)
                raise RuntimeError(
                    f"Child {pid} exited {process.returncode} before parking"
                )
            assert os.WSTOPSIG(status) == signal.SIGSTOP
            return
        time.sleep(0.005)
    raise TimeoutError(f"Waiting for child {process.pid} to park")
