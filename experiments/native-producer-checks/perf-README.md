---
type: Experiment
title: Native archive performance experiment
description: Same-host benchmark for owner polling, verified reopen, and retained manifest growth.
resource: /experiments/native-producer-checks/perf-README.md
status: experimental
generated: { by: 'model:openai/gpt-6.2-sol', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd406bd4effeWSsVs5HfB2CNoV', title: Commission and run the same-host native archive benchmark }
  - { resource: 'opencode://ses_dd408374bffeEifn5vJk4RdVcR', title: Run the corrected product snapshot and compare with the baseline }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Joined producer reviews and performance gate }
  - { resource: /design/tracing/producer-review0.gpt62s.md, title: Prior single-revision scaling smoke test }
---

# Native archive performance experiment

Run from the repository on a Linux local filesystem, with no other benchmark
running on the host. Both commands use the same locked dependency cache in
the checkout's `target/` and build in disk-backed scratch. They do not change
the product checkout or add a benchmark package to the lockfile.
The runner assumes Bash, GNU coreutils, `rg`, `flock`, and a stable Rust
toolchain with `lld` installed.

```sh
experiments/native-producer-checks/perf-native.sh before ea2f2ce7
experiments/native-producer-checks/perf-native.sh after 61063f67
```

Use `worktree` in place of the commit to snapshot product edits before they
are committed. Keep the worktree stable while the runner copies it. The runner
prints the path to its retained snapshot, file hashes, build log, measurement
CSV, executable, and `events.lance` fixture under `.test-agent/correction/`.
For a smoke run, append `1,16,64 10` (entry tiers and samples per timing burst).
The full run grows the fixture to 1,024 entries and can take minutes.
The two snapshots create independent fixtures; they do not cross-open old
on-disk formats.

The fixture uses one producer, the default typed layout, no markers, one row
per forced WAL flush and one archive receipt per entry. The retention deadline
is far in the future; every tier asserts zero canonical retirements and exact
entry/sequence coverage. The corrected policy also allows one stage visit per
step. Baseline has no stage policy or advisory probes.

- `quiet_owner`: no-work `ArchiveOwner::step()` burst after one priming step.
  Primarily reports fast idle calls; the burst is not paced to measure
  periodic-work cost or ongoing CPU use.
- `authoritative_refresh`: direct `ArchiveView::refresh()` against the same
  verified pin and head, on a live runtime. This is not an advisory probe.
- `archive_probe`, `source_probe`, `source_run_probe`: corrected advisory fast
  paths, with no growth during measurement. A stale archive pin is also
  checked for a positive hint after growth. A quiet hint is not a guarantee of
  absence; readers still need periodic authoritative refresh.
- `fresh_strict_open`: one full verified open in a newly exec'd process with
  retained WAL. `fresh_source_bind` reports the separate, preceding source
  open. This is fresh process state, **not** a cold OS page cache.
- `manifest_bytes`: combined logical lengths of canonical manifests including
  both genesis versions. Not allocated blocks or total dataset bytes.
- `active_entry`: emit + force flush + archive, including any no-work retries
  counted separately in `owner_retries`. This is a serial workload, not a
  throughput benchmark.

Timings are nanoseconds, with nearest-rank p50 and p95 and the observed maximum.
`manifest_bytes` and `owner_retries` use the last column for their raw value
instead; `n=0` identifies these non-timing rows. This development-profile
fixture does not establish a release latency target or scaling with run count.

## Measured comparison

`ea2f2ce7` → `61063f67`, same Ryzen 7 5800X Linux/btrfs host, Rust stable
1.99.0 unoptimized, retained WAL, 40 samples per timing burst. Fresh strict
open is one new process per tier with the OS page cache left alone. The
shared host and differing load during these runs preclude precise speedup
claims; these numbers separate the common no-work path from verification.

| Entries (base version) | Idle owner p50 before → after | Authoritative refresh p50 before → after | Fresh strict open before → after | Logical manifest bytes before → after |
| ---: | ---: | ---: | ---: | ---: |
| 1 (3) | 15.81 ms → 28.9 µs | 0.79 → 0.85 ms | 21.72 → 21.47 ms | 5,744 → 5,609 |
| 64 (66) | 17.49 ms → 24.9 µs | 1.81 → 1.30 ms | 0.927 → 0.547 s | 395,836 → 389,335 |
| 256 (258) | 15.78 ms → 16.5 µs | 2.87 → 3.41 ms | 2.647 → 2.460 s | 4,760,599 → 4,677,484 |
| 1,024 (1,026) | 41.97 ms → 16.8 µs | 11.18 → 11.33 ms | 17.683 → 17.317 s | 70,497,115 → 69,009,708 |

At 1,024 entries, quiet owner p95 was 97.43 ms → 27.2 µs in the unpaced
burst. The corrected archive-only / source / source-with-run advisory probes
were 2.87 / 4.88 / 10.95 µs p50. Neither the authoritative refresh nor
fresh strict open is a constant-cost operation. Cumulative manifests still
dominate the tiny rows; the one-receipt-per-entry chain remains mandatory.
Raw outputs for this run are under the local disk scratch
`.test-agent/correction/perf-{before.10Ovm6kj,after.P86Aqj2k}/`.

## Optional syscall witness (not a timing run)

Once the growth benchmark has exited, trace a fresh owner stepping over the
same unchanged table. Use the final benchmark tier for `entries` (1024 by
default). Inspect successful `openat` calls for `_versions/*.manifest` between
the `PERF_OBSERVE` markers to distinguish ordinary and periodic strict steps.

```bash
D=.test-agent/correction/perf-after.REPLACE_ME
entries=1024
read -r source run < <(sed -n 's/^fixture: source=\([^ ]*\) run=\([^ ]*\)$/\1 \2/p' "$D/stderr.log")
strace -f -tt -s 512 -e trace=openat,getdents64,write -o "$D/observe.strace" \
  "$D/perf-native-owner" --observe "$D/events.lance" "$source" "$run" "$entries" 100 25
```

In the recorded corrected run, two of 25 steps (10 and 20, zero-based)
opened the current manifest twice each. The other 23 opened no archive
manifests. No paced step opened an archived data fragment or WAL IPC body;
the periodic checks still enumerated the version directory and WAL names.
