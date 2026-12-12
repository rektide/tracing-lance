#!/usr/bin/env python3
"""Run the Rust ingress probe in fresh processes, or audit and summarize a saved directory."""
import argparse
import csv
import os
import subprocess
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median


# Emitters, heads, depth, probe budget, reader, scoped dispatch representation.
CASES = {
    "base": (16, 64, 64, 4, "live", "arc"),
    "eight": (8, 64, 64, 4, "live", "arc"),
    "one": (16, 1, 4096, 1, "live", "arc"),
    "split": (16, 128, 32, 4, "live", "arc"),
    "deep": (16, 64, 256, 4, "live", "arc"),
    "wide": (16, 256, 64, 4, "live", "arc"),
    "deep1k": (16, 64, 1024, 4, "live", "arc"),
    "search": (16, 64, 64, 16, "live", "arc"),
    "both": (16, 64, 256, 16, "live", "arc"),
    "static": (16, 64, 64, 4, "live", "static"),
    "paused": (16, 64, 64, 4, "pause", "arc"),
    "buffered": (16, 64, 1024, 4, "pause", "arc"),
    "held": (16, 64, 64, 4, "held", "arc"),
}
DEFAULTS = list(CASES)
# Opt-in finite burst comparison: 85 cycles = 255 rows per distinct home.
CASES["held256"] = (16, 64, 256, 4, "held", "arc")
EVENTS = ["cycles:u", "instructions:u", "cache-references:u", "cache-misses:u"]
HISTOGRAMS = {"rings", "retries", "visible", "sizes"}
LABELS = {"case", "reader", "dispatch", "profile"}


def execute(args, case, rep, profile, run):
    threads, heads, depth, probes, reader, dispatch = CASES[case]
    command = [str(args.binary.resolve()), threads, args.cycles, heads, depth, probes, reader, dispatch, profile]
    if args.reader_cpu is not None:
        command.append(args.reader_cpu)
    if args.perf:
        command = ["perf", "stat", "-x,", "-e", ",".join(EVENTS), "--", *command]
    result = subprocess.run(list(map(str, command)), env={**os.environ, "LC_ALL": "C"}, capture_output=True, text=True)
    if result.returncode:
        raise SystemExit(result.stderr or f"probe failed: {result.returncode}")
    record = dict(run=run, case=case, rep=rep, profile=profile, threads=threads, cycles=args.cycles,
                  heads=heads, depth=depth, probes=probes, reader=reader, dispatch=dispatch)
    if args.reader_cpu is not None:
        record["reader_cpu"] = args.reader_cpu
    writers = []
    for line in result.stdout.splitlines():
        tag, *pairs = line.split()
        fields = dict(p.split("=", 1) for p in pairs)
        if tag == "writer":
            writers.append(dict(run=run, **fields))
        else:
            assert tag == "run"
            record.update(fields)
    if args.perf:
        for fields in csv.reader(result.stderr.splitlines()):
            if len(fields) >= 5 and fields[2] in EVENTS:
                assert float(fields[4]) >= 99.9, f"multiplexed: {fields}"
                record[fields[2]] = int(fields[0])
        assert all(e in record for e in EVENTS), result.stderr
    return record, writers


def collect(args):
    runs, emitters = [], []
    cases = args.case or DEFAULTS
    for rep in range(args.reps):
        shift = (rep * 5) % len(cases)
        for case in cases[shift:] + cases[:shift]:
            # Alternate the first half of each adjacent pair across repetitions.
            for mode in (("off", "on") if (rep + cases.index(case)) % 2 == 0 else ("on", "off")):
                record, writers = execute(args, case, rep, mode, len(runs))
                runs.append(record)
                emitters.extend(writers)
    args.directory.mkdir(parents=True, exist_ok=False)
    for name, rows in [("runs", runs), ("writers", emitters)]:
        keys = dict.fromkeys(k for row in rows for k in row)
        with (args.directory / f"{name}.csv").open("x", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=keys, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


def load(path):
    with path.open(newline="") as source:
        for row in csv.DictReader(source):
            for k, v in row.items():
                if k in HISTOGRAMS:
                    row[k] = Counter({int(i): int(n) for i, n in (entry.split(":") for entry in v.split(";") if entry)})
                elif k not in LABELS:
                    row[k] = int(v) if v else None
            yield row


def audit(directory):
    ledgers = defaultdict(list)
    for w in load(directory / "writers.csv"):
        ledgers[w["run"]].append(w)
    groups = defaultdict(list)
    for r in load(directory / "runs.csv"):
        writers = ledgers.pop(r["run"])
        assert sorted(w["id"] for w in writers) == list(range(r["threads"]))
        active = r["profile"] == "on"
        for w in writers:
            misses = w["busy_miss"] + w["full_miss"]
            assert w["accepted"] + misses == w["attempts"] == 3 * r["cycles"]
            assert 3 * w["triples"] <= w["accepted"]
            if active:
                assert w["accepted"] == w["retries"].total() == w["rings"].total()
                assert all(0 <= i < r["heads"] for i in w["rings"])
                assert all(0 <= i < r["probes"] for i in w["retries"])
                retries = sum(k * v for k, v in w["retries"].items())
                assert w["busy"] + w["full"] == retries + misses * r["probes"]
                assert w["mixed_miss"] <= w["busy_miss"]
                assert w["switches"] <= w["accepted"]
        for key in ["attempts", "accepted", "triples", "busy_miss", "full_miss"] + (
                ["busy", "full", "mixed_miss", "mixed_hit", "switches"] if active else []):
            r[key] = sum(w[key] for w in writers)
        assert r["accepted"] == r["drained"]
        assert r["hit_samples"] + r["drop_samples"] == r["threads"] * ((3 * r["cycles"] + 256) // 257)
        r["lost"] = r["attempts"] - r["drained"]
        r["worst"] = min(w["accepted"] for w in writers)
        r["emit_ns"] = sum(w["cpu_ns"] for w in writers)
        r["rate"] = 1000 * r["drained"] / r["wall_ns"]
        if r["reader"] == "held":
            assert r["drained"] <= r["heads"] * r["depth"]
        if active:
            r["visits"] = r["heads"] * r["sweeps"]
            assert r["sizes"].total() == r["visible"].total() == r["visits"]
            assert r["drained"] == sum(k * v for k, v in r["sizes"].items())
            assert r["sizes"][0] == r["visible"][0] and max(r["visible"]) <= r["depth"]
            assert sum(min(32, k) * v for k, v in r["visible"].items()) == r["drained"]
            r["first"] = sum(w["retries"][0] for w in writers)
            # How much of the traffic to each ring was from its largest contributor?
            r["dominant"] = sum(max(w["rings"][i] for w in writers) for i in range(r["heads"]))
            r["active_heads"] = len(set().union(*(w["rings"] for w in writers)))
            r["worst_spread"] = max(len(w["rings"]) for w in writers)
        groups[r["case"], r["profile"]].append(r)
    assert not ledgers
    for (name, mode), runs in groups.items():
        other = groups[name, "on" if mode == "off" else "off"]
        assert sorted(r["rep"] for r in runs) == sorted(r["rep"] for r in other)
    return groups


def report(groups):
    print("case mode loss_by_trial exact_runs drained/attempts median_M/s emitter_ns/attempt process_ns/drained hit_p99_ns worst_count")
    for (name, mode), runs in sorted(groups.items()):
        attempts = sum(r["attempts"] for r in runs)
        drained = sum(r["drained"] for r in runs)
        print(name, mode, "/".join(str(r["lost"]) for r in runs), sum(r["lost"] == 0 for r in runs),
              f"{drained}/{attempts}", f'{median(r["rate"] for r in runs):.2f}',
              round(median(r["emit_ns"] / r["attempts"] for r in runs)),
              round(median(r["cpu_ns"] / r["drained"] for r in runs if r["drained"])),
              round(median(r["hit_p99_ns"] for r in runs if r["hit_samples"])), min(r["worst"] for r in runs))
    print("case first/attempts% full busy mixed_miss switches dominant/drained% idle_sweep_cpu_ns empty_visits% full_visits%")
    for (name, mode), runs in sorted(groups.items()):
        if mode == "on":
            total = Counter({k: sum(r[k] for r in runs) for k in
                             ("attempts", "first", "full", "busy", "mixed_miss", "switches", "dominant", "drained", "visits")})
            print(name, round(100 * total["first"] / total["attempts"], 3), total["full"], total["busy"],
                  total["mixed_miss"], total["switches"], round(100 * total["dominant"] / total["drained"], 2),
                  round(median(r["idle_ns"] / r["idle_sweeps"] for r in runs)),
                  round(100 * sum(r["visible"][0] for r in runs) / total["visits"], 2),
                  round(100 * sum(r["visible"][r["depth"]] for r in runs) / total["visits"], 2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--collect", action="store_true", help="run the probe and create a NEW output directory")
    parser.add_argument("--binary", type=Path, default=Path("target/release/examples/probe"))
    parser.add_argument("--case", choices=CASES, action="append", help="limit the run to named cases")
    parser.add_argument("--cycles", type=int, default=80000)
    parser.add_argument("--reps", type=int, default=4)
    parser.add_argument("--perf", action="store_true", help="include unprivileged perf stat user-space counters")
    parser.add_argument("--reader-cpu", type=int, help="Linux: place reader on this logical CPU and exclude emitters from it")
    args = parser.parse_args()
    if args.collect:
        if args.directory.exists():
            parser.error("output directory already exists")
        collect(args)
    report(audit(args.directory))
