#!/usr/bin/env python3
"""Opt-in process cuts for the pinned local WAL publication path."""

import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent


def build(work, revision):
    snapshot = work / "rev"
    snapshot.mkdir()
    tmp = work / "tmp"
    tmp.mkdir()
    with subprocess.Popen(["git", "archive", revision], cwd=ROOT, stdout=subprocess.PIPE) as archive:
        subprocess.run(["tar", "-x", "-C", snapshot], stdin=archive.stdout, check=True)
        assert archive.wait() == 0
    shutil.copyfile(HERE / "wal_crash_check.rs", snapshot / "capture/examples/wal_crash_check.rs")
    shim = work / "wal_cut.so"
    subprocess.run(["cc", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", "-o", shim, HERE / "wal_cut.c", "-ldl"], check=True)
    target = ROOT / "target"
    build_env = dict(os.environ, TMPDIR=str(tmp), CARGO_TARGET_DIR=str(target), CARGO_BUILD_JOBS="3",
                     CARGO_PROFILE_DEV_DEBUG="0", RUSTFLAGS="-C link-arg=-fuse-ld=lld")
    subprocess.run(["cargo", "+stable", "build", "--locked", "-p", "tracing-lance", "--example", "wal_crash_check"],
                   cwd=snapshot, env=build_env, check=True)
    fixture = work / "wal_crash_check"
    subprocess.run(["cp", "--reflink=auto", target / "debug/examples/wal_crash_check", fixture], check=True)
    return fixture, shim


def identity(path, links):
    info = path.stat()
    assert info.st_nlink == links and info.st_size > 0, (path, info)
    return info.st_dev, info.st_ino, info.st_size


def case(work, fixture, shim, mode):
    directory = work / mode
    directory.mkdir(mode=0o700)
    producer_log = directory / "producer.log"
    env = dict(os.environ)
    env.pop("LD_PRELOAD", None)
    child_env = dict(env, LD_PRELOAD=str(shim), TL_WAL_CUT_CASE=str(directory), TL_WAL_CUT_MODE=mode)
    published = mode == "before-unlink"
    pub_arg = "published" if published else "unpublished"

    def owner(phase):
        with (directory / f"{phase}.log").open("wb") as log:
            subprocess.run([fixture, phase, directory, pub_arg], env=env, stdout=log, stderr=log, check=True, timeout=60)

    with producer_log.open("wb") as log, subprocess.Popen([fixture, "produce", directory], env=child_env, stderr=log) as child:
        try:
            end = time.monotonic() + 30
            while True:
                pid, status = os.waitpid(child.pid, os.WNOHANG | os.WUNTRACED)
                if pid:
                    if not os.WIFSTOPPED(status):
                        child.returncode = os.waitstatus_to_exitcode(status)
                        raise AssertionError(producer_log.read_text())
                    assert os.WSTOPSIG(status) == signal.SIGSTOP
                    break
                assert time.monotonic() < end, producer_log.read_text()
                time.sleep(0.01)
            text = producer_log.read_text()
            assert "INJECT SIGSTOP" in text and "NOT CALLED" in text
            assert ("REAL linkat returned 0" in text) == published
            assert not (directory / "flushed").exists()
            run = (directory / "arm").read_text()
            wal = directory / "events.lance" / "_mem_wal" / run / "wal"
            [stage] = wal.glob("*.arrow.tmp.*")
            canonical = stage.with_name(stage.name.split(".tmp.")[0])
            original = identity(stage, 2 if published else 1)
            if published:
                assert identity(canonical, 2) == original
            else:
                assert not canonical.exists()
            owner("live")
            assert identity(stage, 2 if published else 1) == original
            child.kill()
            assert child.wait(timeout=10) == -signal.SIGKILL
        finally:
            if child.returncode is None:
                child.kill()

    owner("disabled")
    assert identity(stage, 2 if published else 1) == original
    # Observe the link count of precisely the original open inode. Close the
    # witness fd before making any claim about an unlinked object.
    with stage.open("rb") as witness:
        owner("collect")
        assert not stage.exists()
        if published:
            assert identity(canonical, 1) == original
            owner("retire")
        assert not canonical.exists()
        assert os.fstat(witness.fileno()).st_nlink == 0
    owner("idle")
    assert not list(wal.iterdir()), list(wal.iterdir())
    print(f"{mode}: original dev/ino/length={original}; stage removed, final links=0, exact keys verified ({directory})")


def main():
    if sys.platform != "linux" or os.environ.get("TRACING_LANCE_WAL_CRASH_CHECK") != "1" or len(sys.argv) != 2:
        raise SystemExit(f"usage: TRACING_LANCE_WAL_CRASH_CHECK=1 {sys.argv[0]} PRODUCT_REVISION (Linux/glibc)")
    scratch = ROOT / ".test-agent/correction"
    scratch.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="wal-cut-", dir=scratch))
    revision = subprocess.check_output(["git", "rev-parse", "--verify", f"{sys.argv[1]}^{{commit}}"], cwd=ROOT, text=True).strip()
    (work / "product-revision").write_text(revision + "\n")
    print(f"Results: {work}", flush=True)
    fixture, shim = build(work, revision)
    for mode in ("before-link", "before-unlink"):
        case(work, fixture, shim, mode)


if __name__ == "__main__":
    main()
