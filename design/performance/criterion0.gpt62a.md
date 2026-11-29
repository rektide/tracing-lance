---
type: DesignProposal
title: Five Criterion measurements for local trace capture and replay
description: Fixed workloads and observable completion points for measuring caller cost, WAL publication, and exact resume from retained or retired segments.
resource: /design/performance/criterion0.gpt62a.md
status: proposed
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_dd6cdb248ffePMNOEmCOXgdW0T', title: Design the Criterion workloads and check their timing boundaries against the current workspace }
  - { resource: /capture/src/worker.rs, title: Admission counters, count trigger, FIFO flush reply and maintenance progress }
  - { resource: /storage/memwal/README.md, title: First conditional append and byte-level scan contract }
  - { resource: /reader/src/lib.rs, title: Open-time cut and Once polling semantics }
  - { resource: /experiments/timeline-pressure/fixture.rs, title: Constructing and retiring a multi-segment capture through public APIs }
  - { resource: /experiments/timeline-latency/README.md, title: Separate experiment for wake and downstream commit latency }
---

# Five measurements, one Cargo target

The [latency experiment](../../experiments/timeline-latency/README.md) ends at SQLite commit; it cannot tell an application how long its tracing calls took or a stopped reader how quickly it can replay. Measure those boundaries directly. Use one `capture/benches/local_io.rs` target (`harness = false`) in `tracing-lance`: this package already has public access to the writer and a dev-dependency on the reader. Add Criterion 0.8 as a dev-dependency and commit the resolved lockfile. No product API or experiment executable is needed.

| Stable Criterion ID | One timed operation | Throughput denominator |
|---|---|---:|
| `capture_v1/emit32` | First span creation through last span drop on an installed thread-local subscriber. Includes registry, field encoding, queue offer and concurrent receiver activity. | 32 admitted rows |
| `capture_v1/emit32_flush` | Identical start; stop on successful `Control::flush()` reply covering all 32 rows. Includes draining and publishing one sealed segment. | 32 sealed rows |
| `memwal_v1/first_append_32x256` | On an open empty shard, time one `Writer::append(&slices)` through its reply. Includes IPC and local conditional publication; excludes initializing, opening and subsequently scanning the shard. | 8,192 input bytes |
| `replay_v1/wal_after65` | Open a fresh default `Reader` with `Start::After(token65), Mode::Once`; poll through `Done(192)` on a stopped WAL-only source. | 127 returned rows |
| `replay_v1/archive_after65` | Same operation and logical rows after all three segments have been verified, retired and unlinked on that root. | 127 returned rows |

Report time per operation alongside these units. The first two are alternative application endpoints; subtracting independent estimates does not measure worker time. The replay pair measures **open plus resume**, including opening-cut validation. “Archive” names the data source, not a cold filesystem cache. Neither reader timing includes CLI output or consumer acceptance.

## Construct and prove the workload

- **Capture:** one producer thread, target `bench_app`, queue 256, batch limit 64, WAL/table/cleanup intervals and retention one hour, table byte trigger off. Inside the subscriber scope repeat eight groups: open `work(job=u64)`, emit two explicit-parent `mark(n=u64, message=&str)` events, drop `work`. Use sequential group/event indices and the same prebuilt 128-byte ASCII string. Exactly 32 rows, below the count trigger. Set up the dispatch before starting the clock. In `emit32`, flush **after** stopping it. In both arms require reply 32, then successful shutdown with 32 enqueued, zero drops, WAL ordinal 32, table/floor zero, no worker failure or maintenance errors. Replay once untimed to check one segment, all row kinds, indices, field values, and open/event/close linkage. A short count fails the run; never normalize by attempts.
- **Raw storage:** generate 32 × 256 bytes before timing (`byte[i,j] = (i+j) mod 256`), prebuild borrowed slices, use distinct non-nil generation/shard UUIDs. After append check head `(entry_position, ordinal) = (1,32)`; drop writer, `Reader::scan_single` the entry from ordinal 1, compare every slice in order. This measures a first entry because production uses one new shard per capture segment.
- **Replay:** seed one root with 48 groups as above, flush at each 64-row boundary, then shut down. Assert `(wal, table, retired_segment) = (192,0,0)`, zero drops/errors and segments of exactly 64. Untimed full replay supplies a checked reference: validate contiguous ordinals/tokens, segment numbers, field values and span links against the generator. Time the WAL arm, then follow the [retirement fixture](../../experiments/timeline-pressure/fixture.rs): restart **in place**, emit nothing, use 25 ms table/cleanup intervals and zero retention, wait for floor 3 with a 40 s failure deadline; join, verify `(192,192,3)`, zero errors and absence of the three segment directories. Time the archive arm. Setup must also work when either ID is filtered out. Compare each representation's suffix to reference records 66–192, including original timestamps, capture IDs and tokens. UUIDs and timestamps are real, compared within a root, never golden constants across runs.

Use `iter_custom`: for each requested iteration sum just its monotonic elapsed interval. For writes, create **one fresh root per operation**, outside the timer, and delete it after verification before preparing another; no ever-growing WAL or pool of live writers. For reads reuse the stopped source at each stage, create the token before timing, move returned pages into a preallocated bounded accumulator and stop the clock at `Done` before reader drop, comparisons or deallocation. Page handoff and loop overhead count. Permit `Progress`; fail on `Contended`, `AtTip`, any error, more than 127 rows or a 32-poll budget exceeded on this fixed fixture. Keep verification enabled in optimized builds. Run all blocking APIs outside Tokio. Use flat sampling (10 samples, 1 s warm-up, 3 s measurement target); setup, checks and cleanup add wall time. Never truncate Criterion's requested iteration count.

## Build handoff

On disk-backed local Linux, from the checkout with its Rust/Lance build prerequisites:

```sh
umask 077
mkdir -p .test-agent/criterion
export TMPDIR="$(pwd -P)/.test-agent/criterion"
cargo +stable bench --locked -p tracing-lance --bench local_io --no-run
cargo +stable bench --locked -p tracing-lance --bench local_io -- --test
cargo +stable criterion --locked -p tracing-lance --bench local_io
```

Keep temp parents private and initialize new canonical child paths (never clone a bound root). Smoke must exercise all five oracles. For a named before/after comparison use `cargo +stable bench --locked -p tracing-lance --bench local_io -- --save-baseline before`, then the same command with `--baseline before` on the candidate. Keep the same target directory and save revision, toolchain, lockfile, build flags, CPU/affinity, filesystem/device and Criterion settings with the report. Keep generated reports in ignored local output. Change the ID version if workload, units or timer endpoints change. Correctness is a gate; a noisy change in one host's estimate is a reason to rerun, not a CI threshold.
