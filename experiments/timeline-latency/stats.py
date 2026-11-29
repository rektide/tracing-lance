#!/usr/bin/env python3
"""Recalculate the report from original or fresh integer-nanosecond snapshots."""

import argparse
import json
import math
from pathlib import Path

CASES = {
    "sparse": ("Sparse / 0 ms", 40),
    "burst": ("Burst / 65 ms", 60),
    "deep": ("Burst / 250 ms", 60),
}
MODES = ("poll", "probe")


def q(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1]


def ms(ns):
    return f"{ns / 1e6:.2f}"


def quantiles(values):
    return [ms(q(values, p)) for p in (0.5, 0.95, 0.99)]


def bounds(intervals):
    lower, upper = map(quantiles, zip(*intervals))
    return [f"{lo}–{hi}" for lo, hi in zip(lower, upper)]


def summarize(rows, mode):
    parse, commit, service, overlap, fraction, gap, seen = [], [], [], [], [], [], []
    for r in rows:
        lo, hi = r["L"], r["U"]
        parsed, committed = (r[mode][k] for k in ("parsed", "committed"))
        parse.append((max(0, parsed - hi), parsed - lo))
        commit.append((max(0, committed - hi), committed - lo))
        service.append(committed - parsed)
        # Prior intervals end before this parse; intersect them with [hi, parsed].
        occupied = sum(max(0, end - max(hi, start)) for start, end in seen)
        overlap.append(occupied)
        fraction.append(occupied / (committed - lo))
        if seen:
            gap.append(parsed - seen[-1][1])
        seen.append((parsed, committed))
    first_last = [tuple(map(ms, interval)) for interval in (commit[0], commit[-1])]
    details = (
        f'{mode} seal-commit first and last {first_last} '
        f'prior service overlap {" ".join(quantiles(overlap))} positive {sum(x > 0 for x in overlap)} '
        f'overlap/commit lower fraction p50 {q(fraction, .5):.4f} '
        f'between C(prev) and P p50/95/99 {" ".join(quantiles(gap))}',
        f'{mode} sealed but not yet committed at last U {sum(end > rows[-1]["U"] for _, end in seen)} '
        f'service rate {len(seen) * 1e9 / (seen[-1][1] - seen[0][0])}',
    )
    return bounds(parse), quantiles(service), bounds(commit), details


def analyze(root, table):
    if table:
        print("| Pair / delay | Wait | Endpoint | p50 (ms) | p95 (ms) | p99 (ms) |")
        print("|---|---|---|---:|---:|---:|")
    for case, (label, size) in CASES.items():
        snapshot = json.loads((root / case / "rows.json").read_text())
        rows = snapshot["rows"]
        assert [r["n"] for r in rows] == list(range(1, size + 2))
        for i, row in enumerate(rows):
            lo, hi = row["L"], row["U"]
            assert lo <= hi
            for mode in MODES:
                ack = row[mode]
                assert (
                    ack["ack"] == row["n"] and lo <= ack["parsed"] <= ack["committed"]
                )
                if i:
                    assert rows[i - 1][mode]["committed"] <= ack["parsed"]
        # Producers wait for both warm-up commits before seal 2 under all schedules.
        assert max(rows[0][m]["committed"] for m in MODES) <= rows[1]["L"]
        rows = rows[1:]
        if not table:
            print(
                case,
                "n",
                len(rows),
                "max bracket",
                ms(max(r["U"] - r["L"] for r in rows)),
            )
            print(
                "first..last seals",
                ms(rows[-1]["L"] - rows[0]["U"]),
                ms(rows[-1]["U"] - rows[0]["L"]),
            )
        for mode in MODES:
            parse, service, commit, details = summarize(rows, mode)
            if table:
                pair = f" {label} " if mode == "poll" else " "
                print(f'|{pair}| {mode} | Seal → parse | {" | ".join(parse)} |')
                print(f'| | | Parse → commit | {" | ".join(service)} |')
                print(f'| | | Seal → commit | {" | ".join(commit)} |')
            else:
                print(
                    mode,
                    "seal-parse",
                    *parse,
                    "service",
                    *service,
                    "seal-commit",
                    *commit,
                )
                print(*details, sep="\n")
        if not table:
            diffs = [r["poll"]["committed"] - r["probe"]["committed"] for r in rows]
            print(
                "paired Cpoll-Cprobe",
                *quantiles(diffs),
                "probe earlier",
                sum(d > 0 for d in diffs),
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "root", type=Path, nargs="?", default=Path(__file__).with_name("recorded")
    )
    parser.add_argument(
        "--table", action="store_true", help="Output the report’s Markdown table"
    )
    args = parser.parse_args()
    analyze(args.root, args.table)
