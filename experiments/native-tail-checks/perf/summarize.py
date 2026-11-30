#!/usr/bin/env python3
"""Check CLI LF frames against the fixture and print exact nearest-rank timings."""

from argparse import ArgumentParser
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
import csv
import json
import sys


def frames(path, source, first, second):
    out = {}
    last = defaultdict(int)
    with path.open("rb") as f:
        for line in f:
            assert line.endswith(b"\n")
            frame = json.loads(line)
            advance = frame["advance"]
            run = advance["capture_id"]
            assert run in (first, second)
            last[run] += 1
            seq = last[run]
            assert frame == {
                "v": 1,
                "advance": {"source_id": source, "capture_id": run, "producer_seq": str(seq)},
                "row": {
                    "captured_us": str(7 - seq % 3),
                    "kind": "cost-witness",
                    "level": None,
                    "target": "native-tail\nfixture",
                    "name": None,
                    "module_path": None,
                    "file": None,
                    "line": None,
                    "span_id": None,
                    "parent_id": None,
                    "related": None,
                    "thread_id": None,
                    "fields": [{"name": "witness", "slot": "u64", "type": "u64", "value": str(seq ^ 0x5A)}],
                },
            }, (path, run, seq)
            out[run, seq] = line
    assert last == {first: 128, second: 2}, (path, last)
    return out


def report(work, timings_only):
    samples = defaultdict(list)
    frame_fixture = None
    with (work / "raw.csv").open(newline="") as f:
        for kind, scenario, *fields in csv.reader(f):
            if kind == "timing":
                phase, _index, ns = fields
                samples[scenario, phase].append(int(ns))
            elif (kind, scenario) == ("fixture", "frames"):
                frame_fixture = fields
    if not timings_only:
        assert frame_fixture is not None, "missing CLI frame fixture in full cost run"
        hot = frames(work / "hot.jsonl", *frame_fixture)
        cold = frames(work / "cold.jsonl", *frame_fixture)
        assert hot == cold, "tier reads do not reproduce exact CLI bytes per key"
        with (work / "frames.sha256").open("w") as f:
            print(f"sha256,frames,{len(hot)},{sha256(b''.join(hot[key] for key in sorted(hot))).hexdigest()}", file=f)

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow("scenario phase n p50_ns p95_ns max_ns".split())
    for (scenario, phase), values in samples.items():
        values.sort()
        n = len(values)
        writer.writerow([scenario, phase, n, values[(n - 1) // 2], values[(95 * n + 99) // 100 - 1], values[-1]])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("--timings-only", action="store_true", help="summarize an explicitly partial run without evaluating frame gates")
    args = parser.parse_args()
    report(args.work, args.timings_only)
