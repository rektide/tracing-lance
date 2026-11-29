#!/usr/bin/env python3
import hashlib, json, signal, sqlite3, subprocess as sp, sys, uuid
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "common"))
from lab import BIN, SINK, new_run, wait_parked

FIXTURE = BIN / "timeline-acceptance-fixture"
W = new_run("timeline-acceptance", FIXTURE.name)
ROOT = W / "root"
G = str(uuid.uuid4())
CLI = [BIN / "tracing-lance", "tail", "--root", ROOT, "--generation", G, "--once"]
LOG = W / "transcript.txt"


def out(*parts):
    msg = " ".join(map(str, parts))
    print(msg, flush=True)
    with LOG.open("a") as f:
        print(msg, file=f)


def fixture(mode):
    result = sp.run([FIXTURE, mode, ROOT, G], capture_output=True, timeout=60)
    out(
        mode,
        result.returncode,
        result.stdout.decode().strip(),
        result.stderr.decode().strip(),
    )
    result.check_returncode()


def storage(stage):
    rd = lambda p: json.loads((ROOT / p).read_bytes())
    floor = rd("floor")
    head = rd("head")
    dirs = list(ROOT.glob("segment-*"))
    versions = sorted(
        p.name for p in (ROOT / "events.lance/_versions").glob("*.manifest")
    )
    out(stage, head, floor, [p.name for p in dirs], versions)
    assert head["tip"] == dict(seq=1, end=4) and not floor["deleting"]
    if stage == "hot":
        assert (
            len(dirs) == 1
            and floor["point"] == dict(seq=0, end=0)
            and len(versions) == 1
        )
        out("seal", rd(dirs[0] / "seal"))
    else:
        assert (
            dirs == [] and floor["point"] == dict(seq=1, end=4) and len(versions) == 2
        )


def pipeline(label, db, stop=None, token=None):
    args = CLI + (["--after", token] if token else [])
    with (W / (label + ".cli-stderr")).open("wb") as clierr, (
        W / (label + ".ack")
    ).open("wb") as ack, (W / (label + ".sink-stderr")).open("wb") as err:
        cli = sp.Popen(args, stdout=sp.PIPE, stderr=clierr)
        sink = None
        try:
            sink = sp.Popen(
                [sys.executable, SINK, db, G] + (["--stop", stop] if stop else []),
                stdin=cli.stdout,
                stdout=ack,
                stderr=err,
            )
            cli.stdout.close()
            if stop:
                wait_parked(sink)
                cli_rc = cli.wait(timeout=20)
                sink.kill()
            else:
                cli_rc = cli.wait(timeout=20)
            rc = sink.wait(timeout=20)
        finally:
            for child in [cli, sink]:
                if child is not None and child.poll() is None:
                    child.kill()
                    child.wait(timeout=10)
            cli.stdout.close()
    acks = [
        json.loads(line)["ack"]
        for line in (W / (label + ".ack")).read_bytes().splitlines()
    ]
    marker = (W / (label + ".sink-stderr")).read_text().strip()
    out(
        label,
        "after",
        token,
        "cli_pid",
        cli.pid,
        "rc",
        cli_rc,
        "sink_pid",
        sink.pid,
        "rc",
        rc,
        "acks",
        acks,
        marker,
    )
    assert cli_rc == 0 and not (W / (label + ".cli-stderr")).read_bytes()
    if stop:
        assert (
            rc == -signal.SIGKILL
            and acks == [1, 2]
            and marker == f'PARK {stop} n=3 in_transaction={stop=="pre"}'
        )
    else:
        assert rc == 0 and marker == ""
    return acks


def snapshot(path, k):
    with closing(sqlite3.connect(path)) as db:
        q = lambda sql: db.execute(sql).fetchall()
        assert q("pragma integrity_check") == [("ok",)]
        ledger = q("select g,n,frame from effects order by n")
        spans = q("select * from spans order by opened")
        events = q("select * from events order by n")
        cursor = q("select g,n,token from cursor")
    assert ledger == [(G, i + 1, l) for i, l in enumerate(lines[:k])]
    assert spans == [(C, A, "A", 1, 4 if k == 4 else None), (C, B, "B", 2, None)]
    assert events == ([(G, 3, C, A, frames[2]["row"]["fields_json"])] if k >= 3 else [])
    assert cursor == [(G, k, frames[k - 1]["after"])]
    out(path.name, "prefix", k, "spans", spans, "events", events, "cursor", cursor)
    return ledger, spans, events, cursor


out("run", W, "generation", G)
fixture("seed")
storage("hot")
raw = sp.check_output(CLI, timeout=30)
(W / "hot.jsonl").write_bytes(raw)
lines = raw.splitlines(keepends=True)
frames = list(map(json.loads, lines))
assert [f["ordinal"] for f in frames] == [1, 2, 3, 4] and all(
    f["generation"] == G and f["segment"] == 1 for f in frames
)
rows = [f["row"] for f in frames]
C = rows[0]["capture_id"]
A = rows[0]["span_id"]
B = rows[1]["span_id"]
assert C != G and A != B and all(r["capture_id"] == C for r in rows)
assert [r["kind"] for r in rows] == ["span_open", "span_open", "event", "span_close"]
assert (
    [r["name"] for r in (rows[0], rows[1], rows[3])] == ["A", "B", "A"]
    and rows[2]["span_id"] is None
    and rows[2]["parent_id"] == A
    and rows[3]["span_id"] == A
)
assert json.loads(rows[2]["fields_json"]) == [["message", "synthetic mark"]]
db = lambda label: W / (label + ".sqlite")
assert pipeline("reference", db("reference")) == [1, 2, 3, 4]
ref = snapshot(db("reference"), 4)
for case in ["pre", "post"]:
    pipeline(case, db(case), stop=case)
fixture("retire")
storage("cold")
for case, k in [("pre", 2), ("post", 3)]:
    prefix = snapshot(db(case), k)
    token = prefix[-1][0][2]
    assert pipeline(case + "-resume", db(case), token=token) == list(range(k + 1, 5))
    actual = snapshot(db(case), 4)
    assert actual == ref
    assert sp.check_output(CLI + ["--after", actual[-1][0][2]], timeout=30) == b""
cold = sp.check_output(CLI, timeout=30)
(W / "cold.jsonl").write_bytes(cold)
assert cold == raw
out("PASS bytes", len(raw), "sha256", hashlib.sha256(raw).hexdigest())
