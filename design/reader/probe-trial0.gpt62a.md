---
type: ExperimentReceipt
title: Timer-probe follower on sparse seals and a stopped capture
description: Paired publication-to-frame latencies, idle process CPU, and metadata open counts for the first timer-only implementation.
resource: /design/reader/probe-trial0.gpt62a.md
status: local-observation
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddc30b371ffesZEEOfrEh1ShHN', title: Run the sparse paired and idle comparisons on the two-stage build }
  - { resource: /design/reader/file-watch0-syn0.gpt62a.md, title: Implementation sequence and A/B decision }
  - { resource: /design/reader/file-watch-review0.gpt61t.md, title: Original small-root observations and cost hypothesis }
  - { resource: /reader/README.md, title: Reader API and trial CLI policies }
---

# Timer-probe follower on sparse seals and a stopped capture

**On this local sparse stream, `--wait=probe` reduced p95 time from sealed-head publication to parsed JSONL frame from about 245 ms to 49 ms.** All frames matched. Ordinary probe mode also used less idle CPU on a small stopped capture; strict probe used *more* than strict polling. Keep the 250 ms poll default. Try the opt-in with the intended consumer before paying for a filesystem watcher.

Measured the dev CLI at `76d37acc` (reader probe at `c1f206b5`) on Linux/Btrfs. Policies and their full-validation intervals are described in the [reader guide](../../reader/README.md). The timing below is **after publication**: capture buffering, time spent writing the WAL, and any downstream transaction after parsing are outside it.

## Two followers, same final rename

A private synthetic writer appended one event per explicit `flush()`; automatic flush, table and cleanup intervals were one hour, and the byte trigger was disabled. Two persistent CLI processes followed from genesis, one with `--wait=poll`, the other with `--wait=probe`. Each frame was parsed immediately on a separate Python thread. After each pair arrived, the producer waited a seeded random 150–490 ms before the next event. Discard the first warm-up seal; all 40 subsequent single-row frames matched across readers, including ordinal, segment, generation, token and row.

An external observer sampled `head` roughly every millisecond during each publication. On the same monotonic clock, bracket the rename between *before* the last read of the old tip and *after* the first read of the new tip. Subtract those endpoints from frame-parse time; take nearest-rank quantiles separately on the lower and upper bounds. Largest sampling bracket was 7.25 ms. This avoids mistaking a preparatory rename or the writer's return from `flush()` for the final rename.

| Mode | p50, ms | p95, ms | p99, ms |
|---|---:|---:|---:|
| `poll` | 122.97–124.11 | 243.92–245.05 | 247.67–248.79 |
| `probe` | 28.41–29.56 | 48.15–49.29 | 49.71–50.85 |

These are timing brackets for this run, not confidence intervals. With 40 samples p99 is the slowest observed frame. The policies share the same warm local pages, observer and scheduler; there was no cold replay, sink stall or retirement burst.

## Cost at a stopped, retired three-row root

Run the actual CLI untraced, starting after ordinal 2. Verify its next frame matches the final frame of a reference finite read. After 600 ms to settle, measure the Linux process CPU clock over eight seconds of silence. Run each mode twice in opposite orders. For strict comparisons pass `--check-archive-predecessors` to **both** modes.

| Mode | Full-check interval | CPU ms / 8 s, two runs |
|---|---:|---:|
| `poll` | 250 ms | 51.69, 52.05 |
| `probe` | 2 s | 30.87, 31.24 |
| strict `poll` | 250 ms | 62.88, 71.85 |
| strict `probe` | 250 ms | 89.28, 92.86 |

Separately, resume after ordinal 3, trace `openat` attempts, and count an eight-second window excluding startup. `poll` opened `events.lance/_versions` **23** times and `head` **23** times; `probe` opened them **4** and **133** times; strict `probe` **22** and **101**. Directory opens proxy archive lookups, not total I/O. Tracing perturbs cadence; the CPU numbers above are from different, untraced runs. Ordinary probe substitutes frequent small-file reads for most full validations; strict probe adds those reads while retaining frequent full checks. It should not be advertised as a universal idle CPU saving.

## Next decision

Use [the handoff's downstream witness](handoff0.gpt62s.md#what-to-build-and-what-to-measure) to set a budget and time frame-to-commit as well as seal-to-frame. Repeat at representative archive size, with a burst of retirements and normal consumer backpressure. If the timer probe meets both latency and idle budgets, stop there. If either still matters, compare the optional watch to **this** probe at the same full-validation cadence. No watcher was measured here.

Local scratch in this checkout: `.test-agent/follow-probe-ab/` contains the interactive writer (`sparse.rs`), paired parser/sampler (`sparse.py`), idle counter (`idle.py`) and process-clock run (`cpu.py`). The stopped fixture is the synthetic root from the GLM review. None of the measurements depends on real user traces.
