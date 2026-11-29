#!/usr/bin/env python3
"""Recheck the saved original pipe measurement and JSONL byte counts without a build."""

import csv
import hashlib
import json
from pathlib import Path
import re

recorded = Path(__file__).with_name("recorded")
with (recorded / "hot-frame-lengths.csv").open() as f:
    sizes = {int(r["ordinal"]): int(r["jsonl_bytes"]) for r in csv.DictReader(f)}
assert list(sizes) == list(range(1, 194))
transcript = (recorded / "transcript.txt").read_text()
total, page, n72, n73 = map(
    int,
    re.search(
        r"jsonl (\d+) sha256 \w+ page2 (\d+) n72,73 (\d+) (\d+)", transcript
    ).groups(),
)
assert (total, page, n72, n73) == (
    sum(sizes.values()),
    sum(sizes[n] for n in range(65, 129)),
    sizes[72],
    sizes[73],
)
frame72, frame73 = (recorded / "hot-72-73.jsonl").read_bytes().splitlines(keepends=True)
assert (len(frame72), len(frame73)) == (n72, n73) == (4096, 16771)
assert [json.loads(line)["ordinal"] for line in (frame72, frame73)] == [72, 73]
sample = (recorded / "pipe.tee").read_bytes()
assert (
    len(sample) == 8192
    and sample == frame72 + frame73[:4096]
    and sample.count(b"\n") == 1
)
before, after = transcript.split("exclusive gate acquired while all parked")
measurement = r"^(pipe-keep|pipe-kill) pipe_bytes 8192 capacity 8192 wchan anon_pipe_write sys_write_fd 0x3 count 16771 full72 4096 prefix73 4096$"
for stage in (before, after):
    assert re.findall(measurement, stage, flags=re.M) == ["pipe-keep", "pipe-kill"]
print(
    f"Recorded JSONL: {total} bytes; page 2 = {page}; records 71–128 = {sum(sizes[n] for n in range(71, 129))}"
)
print(
    f"Recorded tee: 8192 bytes = all of 72 + 4096 bytes of 73; sha256 {hashlib.sha256(sample).hexdigest()}"
)
print(
    "Both pipe arms recorded the same size, blocked write and frame boundary before and after retirement."
)
