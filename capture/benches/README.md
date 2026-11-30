---
type: ProjectGuide
title: Checked local tracing-lance benchmarks
description: Checked Criterion workloads and Cargo workflows for measuring wall time or Linux hardware events during local capture, WAL publication, and exact resume.
resource: /capture/benches/README.md
status: implemented
generated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-29 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd63c926affe0GYw36xowfNPcA', title: Update the WAL barrier method name without changing benchmark IDs or timed operations }
  - { resource: 'opencode://ses_dd6bdc959ffed4D7a2PfGlAOLW', title: Implement and verify the five Wave 1 cases and clarify baseline comparisons after review }
  - { resource: 'opencode://ses_dd6968d1bffeGIRaar86735VBD', title: Implement and verify process-thread hardware counters, reporter units and the manual scope probe }
  - { resource: /design/performance/criterion0.gpt62a.md, title: Fixed workload, timing and correctness specification }
  - { resource: /design/performance/perf0.gpt62a.md, title: Perf scope, endpoints and acceptance checks }
  - { resource: /capture/benches/local_io.rs, title: Criterion target and executable correctness checks }
---

# Measure local I/O with Criterion

[`local_io`](local_io.rs) uses real synthetic traces and disk-backed storage; it is not the [consumer latency experiment](../../experiments/timeline-latency/README.md). By default it reports wall time per operation, with throughput in rows/s or input bytes/s.

| Criterion ID | Timed operation | Throughput units per operation |
| --- | --- | ---: |
| `capture_v1/emit32` | Emit eight span-open/two-event/span-close groups under an installed thread-local subscriber. Stop after the last span drops. | 32 admitted rows |
| `capture_v1/emit32_flush` | Same emission, through the FIFO `flush_wal()` reply that covers all 32 rows in one segment. | 32 sealed rows |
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

## Count user-space instructions or cycles

Use wall time for latency; use hardware counters to estimate CPU work inside the same checked intervals. Set `TRACING_LANCE_PERF` to exactly `instructions` (retired instructions) or `cycles` (hardware CPU cycles, not elapsed ticks). Unset it for wall time; that path opens no perf fd. Events run one at a time, so running both costs two suites and does not produce paired IPC measurements.

With the same disk-backed scratch setup:

```sh
perf stat -e instructions:u,cycles:u -- true  # Optional PMU/access preflight, not a scope check.
TRACING_LANCE_PERF=instructions cargo +stable bench --locked -p tracing-lance --bench local_io -- --test
TRACING_LANCE_PERF=instructions cargo +stable criterion --locked -p tracing-lance --bench local_io
TRACING_LANCE_PERF=cycles cargo +stable bench --locked -p tracing-lance --bench local_io -- --save-baseline before
TRACING_LANCE_PERF=cycles cargo +stable bench --locked -p tracing-lance --bench local_io -- --baseline before
```

The benchmark needs no `perf` CLI. The counter requires a supported Linux target and a kernel with thread-only event inheritance (5.13+). It attaches to the initial thread before Criterion, fixtures or worker pools start, verifies that no other threads already exist, and inherits within the benchmark process, not into subprocesses. It does not count kernel or hypervisor work. If opening fails, the benchmark names the event and reports the OS error: check PMU availability, `perf_event_paranoid`, or container seccomp/capabilities. A failed read, zero count, overflow, or partial PMU scheduling also fails the run instead of scaling or falling back. To use ordinary wall time, run `env -u TRACING_LANCE_PERF cargo +stable bench --locked -p tracing-lance --bench local_io` instead.

The counter runs continuously, but only differences between the two snapshots inside each existing window are reported. The reads aggregate threads successively, not atomically. This includes incidental concurrent user-space work near the endpoints: `emit32` counts overlapping worker activity but does not wait for it, while `emit32_flush` runs through the reply. Do not subtract the two counts to price sealing. Seeding, retirement, verification (including full WAL replay), and teardown remain outside the reported intervals. Snapshot overhead varies with thread count and activity; do not subtract a fixed cost.

Perf groups begin with `perf_threads_u_<event>_v1_`, for example `perf_threads_u_instructions_v1_capture_v1/emit32`. Use the prefixed IDs for filtering and compare the **same event and scope** across revisions. Named baselines and cargo-criterion history are isolated by these IDs. Record the kernel and event alongside the host and run settings above.

Read the displayed **units**, not Criterion's fixed `time` and `thrpt` labels. The `time` estimate and bounds are events per operation; warm-up and collection times still refer to elapsed wall time. Criterion prints the `thrpt` bounds in reverse order because it expects throughput to be the reciprocal of the measured cost. To get correctly ordered normalized bounds, divide the lower bound, estimate, and upper bound from `time` by the same denominator: 32 capture rows, 127 replay rows, or 8,192 input bytes for the append. Use the per-operation change (the `time` line) for normalized cost changes too; dividing by a fixed denominator preserves that percentage, while Criterion's reciprocal `thrpt` percentage does not describe it.

The legacy `bencher` reporter emits `instructions/iter` or `cycles/iter`, not `ns/iter`. Do not feed perf output to downstream parsers that expect `ns/iter` or assume all measurements are durations. For machine-readable estimates, use `cargo criterion --message-format json` and read the `unit` field.

For stack attribution, a separate `perf record -e cycles:u -g -- "$bench_binary" --bench --profile-time 5 --exact capture_v1/emit32_flush` on the optimized binary with the selector unset samples the **whole filtered harness**, including repeated setup, verification and cleanup. It does not assign stacks exclusively to the flush interval.

### Hardware qualification

Run the [manual scope probe](local_io/perf_probe.rs) on a host with PMU access. It uses the same meter as the benchmark, without starting Criterion or requiring a storage fixture. The ordinary tests need no PMU access.

```sh
cargo +stable run --locked --release -p tracing-lance --example local_io_perf_probe -- instructions
cargo +stable run --locked --release -p tracing-lance --example local_io_perf_probe -- cycles
```

The probe checks that a busy helper thread contributes events whether it is still alive at the end snapshot or joined before it, and that the same work strictly outside the snapshots contributes no events to the interval. The outside case still counts synchronization work.

Wave 2 was checked on a Ryzen 7 5800X (affinity 0–15), Linux `7.1.0-debplus.1`, `perf_event_paranoid=2`, no effective capabilities, and Btrfs on NVMe. The optimized build used stable Rust 1.99.0 and `lld`. Both events passed all five smokes, including a separate archive-only invocation. A process-local seccomp denial returned the event name and `EACCES` through both Cargo drivers without changing host policy.

The checked-in probe saw about 6.0M instructions or 4.0M cycles for work between the reads, both with the worker still alive at the end read and with it already joined. The same loop strictly outside the reads left only about 1.5k instructions or 4.0k cycles in the window. In a separate probe on the same host, the median time for 500 empty read pairs was about 0.35–0.54 µs with no helpers and 1.54–1.58 µs with 32 waiting helpers. These are scope and overhead checks, not baselines or speedup claims.

`cargo criterion` reported ten samples for each instruction workload, and stored distinct history IDs for wall time, instructions and cycles. On that shared host the typical instruction counts were roughly 282k (emit), 970k (emit and flush), 148k (append), 2.20M (WAL replay) and 8.41M (archive replay) per operation. For `cargo bench`, the named baseline check saved and then compared `verify-perf-cycles` using the **same** optimized `0be5d412` build and full case order, with ten samples per case in each run. This exercised the comparison path, not a comparison between revisions. Wall and instructions both rejected that cycles baseline.
