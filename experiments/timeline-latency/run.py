#!/usr/bin/env python3
"""Pair true polling and probe followers through SQLite commit on the same seals."""
import fcntl, hashlib, json, queue, random, signal, sqlite3, subprocess, sys, threading
from pathlib import Path
from select import select
from time import monotonic_ns as ns, sleep

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))
from lab import BIN, SINK, new_run

CLI = BIN / "tracing-lance"
writer = BIN / "timeline-sparse-writer"
MODES = ("poll", "probe")


def writer_reply(w, timeout):
    # Only one reply can be pending: a generation on startup, then one line per request.
    if not select([w.stdout], [], [], timeout)[0]:
        raise TimeoutError("Waiting for fixture writer reply")
    line = w.stdout.readline()
    if not line:
        raise RuntimeError("Fixture writer closed stdout")
    return line


def run(d, burst, delay):
    d.mkdir()
    root = d / "root"
    jobs = []
    tails = {}
    sinks = {}
    acks = {}
    qs = {}
    threads = []
    seals = []
    last = 61 if burst else 41
    rng = random.Random(76)

    def spawn(args, label, **kwargs):
        with (d / f"{label}.stderr").open("wb") as err:
            p = subprocess.Popen(args, stderr=err, **kwargs)
            jobs.append(p)
            return p

    def drain(mode, stream):
        with (d / f"{mode}.ack").open("wb") as f:
            for line in stream:
                f.write(line)
                a = json.loads(line)
                acks[mode].append(a)
                qs[mode].put(a["ack"])

    try:
        w = spawn([writer, root], "writer", stdin=-1, stdout=-1)
        gen = writer_reply(w, 30).decode().strip()
        args = [
            CLI,
            "tail",
            "--root",
            root,
            "--generation",
            gen,
            "--check-archive-predecessors",
        ]
        for mode in MODES:
            t = tails[mode] = spawn(
                [*args, "--wait=" + mode], mode + "-cli", stdout=-1, pipesize=8192
            )
            assert fcntl.fcntl(t.stdout, fcntl.F_GETPIPE_SZ) == 8192
            k = sinks[mode] = spawn(
                [
                    sys.executable,
                    SINK,
                    d / (mode + ".db"),
                    gen,
                    "--delay-ms",
                    str(delay),
                ],
                mode + "-sink",
                stdin=t.stdout,
                stdout=-1,
            )
            t.stdout.close()
            acks[mode] = []
            qs[mode] = queue.Queue()
            th = threading.Thread(target=drain, args=(mode, k.stdout), daemon=True)
            th.start()
            threads.append(th)
        for n in range(1, last + 1):
            if not burst or n == 1:
                sleep(rng.uniform(0.15, 0.49))
            else:
                if n == 2:
                    epoch = ns() + 317_000_000
                sleep(max(0, epoch + (n - 2) * 20_000_000 - ns()) / 1e9)
            # Seed lower even if scheduled away across the write; tighten on each old-tip observation.
            # Adapted from follow-probe-ab/sparse.py, using head's atomically published `tip` field.
            lower = ns()
            assert json.loads((root / "head").read_bytes())["tip"] == {
                "seq": n - 1,
                "end": n - 1,
            }
            cmd = ns()
            w.stdin.write(b"seal\n")
            w.stdin.flush()
            while ns() - cmd < 5_000_000_000:
                before = ns()
                tip = json.loads((root / "head").read_bytes())["tip"]
                upper = ns()
                if tip == {"seq": n, "end": n}:
                    break
                assert tip == {"seq": n - 1, "end": n - 1}
                lower = before
                sleep(0.001)
            else:
                raise TimeoutError("seal")
            assert int(writer_reply(w, 10)) == n
            seals.append(dict(n=n, L=lower, U=upper, command=cmd))
            if not burst or n == 1:
                for mode in MODES:
                    assert qs[mode].get(timeout=10) == n
        if burst:
            for mode in MODES:
                for n in range(2, last + 1):
                    assert qs[mode].get(timeout=10) == n
        # Both terminal commits are known before we allow the writer to shut down.
        assert all(j.poll() is None for j in jobs)
        assert json.loads((root / "head").read_bytes())["tip"] == tip
        for t in tails.values():
            t.terminate()
            assert t.wait(timeout=3) == -signal.SIGTERM
        for k in sinks.values():
            assert k.wait(timeout=3) == 0
        for th in threads:
            th.join(timeout=2)
            assert not th.is_alive()
        w.stdin.close()
        assert w.wait(timeout=10) == 0
        ref = subprocess.check_output([*args, "--once"], timeout=30)
        (d / "reference.jsonl").write_bytes(ref)
        lines = ref.splitlines(True)
        assert len(lines) == last
        events = []
        for n, line in enumerate(lines, 1):
            f = json.loads(line)
            r = f["row"]
            assert (f["generation"], f["ordinal"], f["segment"], f["after"]) == (
                gen,
                n,
                n,
                f"tl1:{gen}:{n}",
            )
            assert (r["target"], r["kind"], r["span_id"], r["parent_id"]) == (
                "sparse",
                "event",
                None,
                None,
            ) and json.loads(r["fields_json"]) == [["n", n]]
            events.append((gen, n, r["capture_id"], None, r["fields_json"]))
        assert len({e[2] for e in events}) == 1
        for mode in MODES:
            a = acks[mode]
            assert [x["ack"] for x in a] == list(range(1, last + 1))
            for i, x in enumerate(a):
                assert seals[i]["L"] <= x["parsed"] <= x["committed"] and (
                    not i or a[i - 1]["committed"] <= x["parsed"]
                )
                seals[i][mode] = x
            db = sqlite3.connect(d / (mode + ".db"))
            rows = lambda sql: db.execute(sql).fetchall()
            assert rows("pragma integrity_check") == [("ok",)]
            assert rows("select g,n,frame from effects order by n") == [
                (gen, i, l) for i, l in enumerate(lines, 1)
            ]
            assert (
                rows("select * from events order by n") == events
                and rows("select * from spans") == []
            )
            cur = rows("select * from cursor")
            assert cur == [(1, gen, last, f"tl1:{gen}:{last}")]
            assert (
                subprocess.check_output(
                    [*args, "--once", "--after", cur[0][-1]], timeout=30
                )
                == b""
            )
            db.close()
        (d / "rows.json").write_text(
            json.dumps(dict(generation=gen, rows=seals), indent=1)
        )
        print(d, gen, last, hashlib.sha256(ref).hexdigest(), flush=True)
    finally:
        for j in reversed(jobs):
            if j.poll() is None:
                j.kill()
            j.wait(timeout=3)


if __name__ == "__main__":
    d = new_run("timeline-latency", writer.name)
    print(d, flush=True)
    run(d / "sparse", False, 0)
    run(d / "burst", True, 65)
    run(d / "deep", True, 250)
