---
type: ProjectGuide
title: Checked local tracing-lance benchmarks
description: Criterion workload boundaries, correctness checks, and Cargo workflows for local tracing capture, WAL publication, and exact resume.
resource: /capture/benches/README.md
status: implemented
generated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-29 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_dd6bdc959ffed4D7a2PfGlAOLW', title: Implement and verify the five Wave 1 cases and clarify baseline comparisons after review }
  - { resource: /design/performance/criterion0.gpt62a.md, title: Fixed workload, timing and correctness specification }
  - { resource: /capture/benches/local_io.rs, title: Criterion target and executable correctness checks }
---

# Measure local I/O with Criterion

[`local_io`](local_io.rs) uses real synthetic traces and disk-backed storage; it is not the [consumer latency experiment](../../experiments/timeline-latency/README.md). Read the time estimates per operation alongside Criterion’s throughput (rows/s for `Elements`, input bytes/s for `Bytes`).

| Criterion ID | Timed operation | Throughput units per operation |
| --- | --- | ---: |
| `capture_v1/emit32` | Emit eight span-open/two-event/span-close groups under an installed thread-local subscriber. Stop after the last span drops. | 32 admitted rows |
| `capture_v1/emit32_flush` | Same emission, through the FIFO `flush()` reply that covers all 32 rows in one segment. | 32 sealed rows |
| `memwal_v1/first_append_32x256` | One conditional append to an already open empty shard through its reply. | 8,192 input bytes |
| `replay_v1/wal_after65` | Open a default Once reader after ordinal 65 on a stopped WAL-only source and poll through `Done(192)`. | 127 returned rows |
| `replay_v1/archive_after65` | Same open and poll after verifying, retiring and unlinking all three segments of the fixture. | 127 returned rows |

Do not subtract the capture estimates to infer worker time: reception runs concurrently with emission. Replay includes opening-cut validation, polling and handing off owned pages, but excludes reader drop and suffix comparison. The archive arm denotes the data source, **not** a cold OS cache. Neither replay case includes output or consumer acceptance.

Each write iteration initializes a fresh canonical child root outside the timer. It checks admission and flush progress and replays one segment, or scans the raw append and compares every byte, then removes the root before the next iteration. Both replay arms check the fixture phase before timing and compare every returned trace and token to the checked WAL reference from the same source, including original capture IDs, timestamps and span links. Checks are enabled in optimized builds.

Criterion uses flat sampling, 10 samples, a 1 s warm-up and a 3 s measurement target. Warm-up uses iteration wall time, including per-iteration setup, verification and cleanup, to choose the sample iteration count. `iter_custom` reports only the sum of timed intervals, so the measured sum can be much shorter than 3 s. One-time replay fixture setup is outside `iter_custom` and adds wall time too.

## Run on disk-backed Linux

From the checkout with stable Rust, a protobuf compiler (`protoc`), a working C toolchain/linker, and ample disk space for the optimized Lance dependency tree. Use a private, owner-controlled scratch directory; do not use tmpfs or copy a bound root. The `cargo criterion` command requires the `cargo-criterion` subcommand (`cargo +stable install --locked cargo-criterion` if needed).

```sh
umask 077
mkdir -p .test-agent/criterion
export TMPDIR="$(pwd -P)/.test-agent/criterion"
export CARGO_BUILD_JOBS=4  # Reduce further if memory is tight.
cargo +stable bench --locked -p tracing-lance --bench local_io --no-run
cargo +stable bench --locked -p tracing-lance --bench local_io -- --test
cargo +stable criterion --locked -p tracing-lance --bench local_io
```

If `lld` is installed, `RUSTFLAGS='-C link-arg=-fuse-ld=lld'` is optional. Add `--offline` to the Cargo options if the locked dependencies are already cached.

The smoke command runs all five workloads once and must pass before using the timings. To isolate a case, pass its ID (for example, `-- 'replay_v1/archive_after65'`). An archive-only run still seeds and verifies WAL before retiring it in place; no other benchmark has to run beforehand. Generated reports go under the ignored `target/` by default.

For a named before/after comparison, run the first command on the reference revision and the second on the candidate. Use the same target directory, case filter and order, and build/runtime and Criterion settings for both:

```sh
cargo +stable bench --locked -p tracing-lance --bench local_io -- --save-baseline before
cargo +stable bench --locked -p tracing-lance --bench local_io -- --baseline before
```

The first usable Wave 1 baseline was measured at `1dca0080`. On that same revision, an archive-only rerun against the full-suite baseline reported about 15% slower archive replay on a shared host. The rerun skipped WAL measurements on the same fixture, changing the cache history, and host load was not controlled. That comparison is not evidence of a regression.

Keep the revision, lockfile identity, toolchain, build flags/profile, CPU model and affinity, filesystem/device and Criterion settings with reported estimates. Correctness is a gate; rerun noisy results under matched conditions instead of imposing a CI timing threshold. Change the ID version if a workload, its units or timer endpoints change. See the [workload design](../../design/performance/criterion0.gpt62a.md) for the full fixture and assertion contract.
