#!/usr/bin/env python3
"""Check offer accounting, pool trials and report typical costs per configuration."""
import csv
import sys
from collections import defaultdict
from statistics import median

groups = defaultdict(list)
with open(sys.argv[1], newline="") as source:
    for row in csv.DictReader(source):
        mode = row.pop("mode")
        data = {k: float(v) for k, v in row.items()}
        assert data["attempts"] == sum(data[k] for k in ("drained", "busy", "full", "window"))
        assert data["triples"] * 3 <= data["drained"]
        groups[int(data["threads"]), mode].append(data)

print("threads mode       row% triple% busy% full% window% Mrows/s emitterCPU/attempt processCPU/drain hitP99 dropP99")
for (threads, mode), trials in groups.items():
    attempts = sum(r["attempts"] for r in trials)
    percentages = [sum(r[k] for r in trials) * scale / attempts for k, scale in
                   (("drained", 100), ("triples", 300), ("busy", 100), ("full", 100), ("window", 100))]
    costs = [median(r[k] for r in trials) for k in ("drained_M_s", "emit_cpu_ns_attempt", "process_cpu_ns_drained")]
    # A zero-sample trial has no p99; do not treat it as zero latency.
    for outcome in ("ok", "drop"):
        p99 = [r[outcome + "_p99_ns"] for r in trials if r[outcome + "_samples"]]
        costs.append(median(p99) if p99 else float("nan"))
    print(f"{threads:>7} {mode:<10}", *(f"{v:7.2f}" for v in percentages + costs))
