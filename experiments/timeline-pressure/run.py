#!/usr/bin/env python3
import array, ctypes as ct, fcntl, hashlib, json, os, platform, signal, sqlite3, subprocess as sp, sys, termios, time, uuid
from contextlib import closing, ExitStack
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))
from lab import BIN, SINK, new_run, wait_parked

if platform.machine() != "x86_64" or os.sysconf("SC_PAGE_SIZE") != 4096:
    raise SystemExit(
        "The pressure offsets and syscall checks require x86-64 Linux with 4 KiB pages."
    )
os.sched_setaffinity(0, sorted(os.sched_getaffinity(0))[:4])
FIXTURE = BIN / "timeline-pressure-fixture"
DIRECT = BIN / "libtimeline_direct.so"
W = new_run("timeline-pressure", FIXTURE.name, DIRECT.name)
root = W / "root"
G = str(uuid.uuid4())
CLI = [BIN / "tracing-lance", "tail", "--root", root, "--generation", G, "--once"]
libc = ct.CDLL(None, use_errno=True)
libc.tee.argtypes = [ct.c_int, ct.c_int, ct.c_size_t, ct.c_uint]
libc.tee.restype = ct.c_ssize_t


def out(*parts):
    print(*parts, flush=True)
    with (W / "transcript.txt").open("a") as f:
        print(*parts, file=f)


def fixture(mode):
    result = sp.run(
        [FIXTURE, mode, root, G], capture_output=True, text=True, timeout=65
    )
    out(mode, result.stdout.strip(), result.stderr.strip())
    result.check_returncode()


def storage(cold):
    head = json.loads((root / "head").read_bytes())
    floor = json.loads((root / "floor").read_bytes())
    dirs = sorted(root.glob("segment-*"))
    seals = [json.loads((p / "seal").read_bytes()) for p in dirs]
    out("source", head, floor, "seals", seals)
    assert head["tip"] == dict(seq=4, end=193) and floor == dict(
        point=dict(seq=4 if cold else 0, end=193 if cold else 0), deleting=False
    )
    assert len(dirs) == (0 if cold else 4)


def verify(db, k, locked=False):
    with closing(sqlite3.connect(db, timeout=0)) as c:
        q = lambda sql: c.execute(sql).fetchall()
        assert q("pragma integrity_check") == [("ok",)]
        assert q("select g,n,frame from effects order by n") == [
            (G, i, l) for i, l in enumerate(lines[:k], 1)
        ]
        assert q("select * from events order by n") == [
            (G, n, C, 1, frames[n - 1]["row"]["fields_json"])
            for n in range(3, min(k + 1, 193))
        ]
        assert q("select * from spans order by opened") == [
            (C, 1, "A", 1, 193 if k == 193 else None),
            (C, 2, "B", 2, None),
        ]
        cursor = q("select g,n,token from cursor")
        assert cursor == [(G, k, frames[k - 1]["after"])]
        try:
            c.execute("begin immediate")
        except sqlite3.OperationalError as e:
            assert locked and e.sqlite_errorcode == sqlite3.SQLITE_BUSY
        else:
            assert not locked
            c.rollback()
        out(db.name, "prefix", k, "events", min(k - 2, 190), "reserved_by_sink", locked)
        return cursor[0][2]


def cleanup(p):
    if p.poll() is None:
        p.kill()
        p.wait(timeout=10)


def launch(stack, label, db, park=False, token=None, abandon=False):
    args = [sys.executable, SINK, db, G]
    direct = label.startswith("direct")
    args += ["--stop", "pre", "--at", "71"] if park else []
    args += ["--abandon"] if abandon else []
    cli = None
    pipe = None
    if direct:
        args += ["--direct-library", DIRECT, "--direct-root", root] + (
            ["--after", token] if token else []
        )
    else:
        if park:
            args += ["--unbuffered-through-stop"]
        with (W / (label + ".cli")).open("wb") as err:
            cli = sp.Popen(
                CLI + (["--after", token] if token else []),
                stdout=sp.PIPE,
                pipesize=8192,
                stderr=err,
            )
        stack.callback(cleanup, cli)
        pipe = cli.stdout
        stack.callback(pipe.close)
    with (W / (label + ".ack")).open("wb") as ack, (W / (label + ".err")).open(
        "wb"
    ) as err:
        sink = sp.Popen(args, stdin=pipe or sp.DEVNULL, stdout=ack, stderr=err)
    stack.callback(cleanup, sink)
    out(label, "cli", cli and cli.pid, "sink", sink.pid, "token", token)
    return sink, cli, pipe


def acks(label, lo, hi):
    assert [
        json.loads(line)["ack"]
        for line in (W / (label + ".ack")).read_bytes().splitlines()
    ] == list(range(lo, hi + 1))


def inspect(label, case, stage):
    sink, cli, pipe = case
    acks(label, 1, 70)
    marker = (W / (label + ".err")).read_text()
    assert "PARK pre n=71 in_transaction=True" in marker
    if not cli:
        out(label, marker.strip().replace("\n", "; "))
        assert marker.splitlines()[:2] == ["PAGE 1 64 count=64", "PAGE 65 128 count=64"]
        return
    fd = pipe.fileno()
    cap = fcntl.fcntl(fd, fcntl.F_GETPIPE_SZ)
    end = time.monotonic() + 5
    assert cap == 8192
    while True:
        queued = array.array("i", [0])
        fcntl.ioctl(fd, termios.FIONREAD, queued, True)
        wc = Path(f"/proc/{cli.pid}/wchan").read_text()
        if queued[0] == cap and "pipe_write" in wc:
            break
        if time.monotonic() > end:
            raise RuntimeError((queued, cap, wc))
        time.sleep(0.005)
    # tee a non-consuming copy into a fresh pipe. Keep the original stream intact.
    r, w = os.pipe()
    try:
        fcntl.fcntl(w, fcntl.F_SETPIPE_SZ, cap)
        copied = libc.tee(fd, w, cap, 2)
        assert copied == cap, (copied, ct.get_errno())
        sample = os.read(r, copied)
    finally:
        os.close(r)
        os.close(w)
    assert sample == lines[71] + lines[72][:4096] and sample.count(b"\n") == 1
    sc = Path(f"/proc/{cli.pid}/syscall").read_text().split()
    assert sc[0] == "1" and int(sc[3], 16) == len(lines[72])
    assert os.stat(f"/proc/{cli.pid}/fd/{int(sc[1],16)}").st_ino == os.fstat(fd).st_ino
    out(
        label,
        stage,
        "pipe_bytes",
        queued[0],
        "capacity",
        cap,
        "wchan",
        wc,
        "sys_write_fd",
        sc[1],
        "count",
        int(sc[3], 16),
        "full72",
        len(lines[71]),
        "prefix73",
        len(sample) - len(lines[71]),
        "sha256",
        hashlib.sha256(sample).hexdigest(),
    )
    (W / (label + "." + stage + ".tee")).write_bytes(sample)


out("run", W, "generation", G, "affinity", sorted(os.sched_getaffinity(0)))
fixture("seed")
storage(False)
raw = sp.check_output(CLI, timeout=30)
(W / "hot.jsonl").write_bytes(raw)
lines = raw.splitlines(keepends=True)
frames = list(map(json.loads, lines))
C = frames[0]["row"]["capture_id"]
assert len(lines) == 193 and all(
    f["generation"] == G
    and f["ordinal"] == i
    and f["segment"] == (i - 1) // 64 + 1
    and f["row"]["capture_id"] == C
    for i, f in enumerate(frames, 1)
)
out(
    "jsonl",
    len(raw),
    "sha256",
    hashlib.sha256(raw).hexdigest(),
    "page2",
    sum(map(len, lines[64:128])),
    "n72,73",
    len(lines[71]),
    len(lines[72]),
)
assert len(lines[71]) == 4096 and len(lines[72]) > 8192
labels = ["direct-keep", "pipe-keep", "direct-drop", "direct-kill", "pipe-kill"]
db = lambda l: W / (l + ".sqlite")
with ExitStack() as stack:
    s, c, p = launch(stack, "ref", db("ref"))
    p.close()
    assert s.wait(30) == c.wait(30) == 0
    verify(db("ref"), 193)
    acks("ref", 1, 193)
    cases = {}
    for l in labels:
        cases[l] = launch(stack, l, db(l), True, abandon=l == "direct-drop")
        wait_parked(cases[l][0])
        inspect(l, cases[l], "hot")
        verify(db(l), 70, True)
    with (root / "read-gate").open("rb") as gate:
        fcntl.flock(gate, fcntl.LOCK_EX | fcntl.LOCK_NB)
        out("exclusive gate acquired while all parked")
    fixture("retire")
    storage(True)
    for l, case in cases.items():
        inspect(l, case, "cold")
        verify(db(l), 70, True)
    for l, (s, c, p) in cases.items():
        if "kill" in l:
            s.kill()
        else:
            s.send_signal(signal.SIGCONT)
        if p:
            p.close()
        src = s.wait(30)
        crc = c and c.wait(30)
        out("end", l, src, crc)
        assert src == (-9 if "kill" in l else 0)
        assert not c or crc == (1 if "kill" in l else 0)
        if c:
            assert (W / (l + ".cli")).read_text() == (
                "tracing-lance: output_io\n" if "kill" in l else ""
            )
        if "keep" in l:
            acks(l, 1, 193)
        else:
            acks(l, 1, 70)
            token = verify(db(l), 70)
            s, c, p = launch(stack, l + "-reopen", db(l), token=token)
            if p:
                p.close()
            assert s.wait(30) == 0 and (not c or c.wait(30) == 0)
            acks(l + "-reopen", 71, 193)
            if l.startswith("direct"):
                assert (W / (l + "-reopen.err")).read_text().splitlines()[
                    0
                ] == "PAGE 71 128 count=58"
        final = verify(db(l), 193)
        assert sp.check_output(CLI + ["--after", final], timeout=20) == b""
assert sp.check_output(CLI, timeout=30) == raw
out("PASS ref + 5 treatments, complete prefixes/effects and terminal cursor")
