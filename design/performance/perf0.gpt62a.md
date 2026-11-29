---
type: DesignProposal
title: Count user-space instructions and cycles inside the five Criterion windows
description: A Linux perf measurement for the checked local I/O suite, with thread inheritance, separate baselines and host qualification.
resource: /design/performance/perf0.gpt62a.md
status: proposed
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_dd69a8f42ffee76qDoyzwgx6SG', title: Compared counter integrations and probed inherited counts at the actual workload endpoints }
  - { resource: /capture/benches/local_io.rs, title: Five measured operations and their release-build checks at 85699ccb }
  - { resource: /capture/benches/README.md, title: Wall-clock protocol and matched baseline rules }
  - { resource: 'https://docs.rs/criterion/0.8.2/src/criterion/bencher.rs.html', title: iter_custom returns the supplied measurement but records separate elapsed time }
  - { resource: 'https://docs.rs/perf-event/0.4.9/perf_event/', title: Safe counter builder and count with enabled and running time }
---

# How much CPU work happens before the operation returns?

Keep the five [wall-clock estimates](../../capture/benches/README.md) as the latency reference. Add an opt-in run of the **same Criterion target** reporting retired user-space instructions per operation, or user-space hardware cycles per operation. These answer different questions: a flush can be slow because it waits for storage, or expensive because a worker does more CPU work. Run one event at a time and compare the same event across revisions; separate runs do not give paired IPC samples.

## Count the process's threads during the existing window

Open one free-running Linux perf counter on the initial thread **before** Criterion, fixtures or pools start. Request `pid=0, cpu=-1`, `inherit=true`, `inherit_thread=true` (Linux 5.13+), exclude kernel and hypervisor. Check `/proc/self/task` still has only the caller at attachment; refuse partial coverage. No CPU-wide events, subprocesses, thread enumeration at every operation, or production hooks. `pid=getpid()` alone counts the leader; inheriting at the first timed call is already too late. [Capture](../../capture/src/worker.rs) starts dedicated WAL and maintenance threads, and even a [current-thread archive runtime](../../reader/src/archive.rs) permits blocking helpers.

Take two `read_count_and_time()` snapshots per operation; return only the difference. Check subtraction and sample sums for overflow, and require positive count and `Δtime_running == Δtime_enabled > 0` for these workloads. On a bad read, partial scheduling or unsupported event, fail the requested run; never substitute wall time or silently scale the result. Reading an inherited event aggregates threads successively, not at one atomic instant. This measures all participating process threads active around the endpoints, including incidental concurrent work. For `emit32` it includes worker activity overlapping emission; it neither isolates the producer nor waits for the worker. The flush arm extends through the FIFO reply. Don't subtract these counts to price sealing.

Use the existing `Instant` boundaries in [local_io.rs](../../capture/benches/local_io.rs): inside the installed subscriber; immediately around the first append; from reader open through `Done` before reader drop. Preserve page handoff and poll-loop guards. Seed, retire, post-flush, shutdown, readback, exact suffix comparison and root removal still run in their existing places; none contributes a **reported interval** when outside those boundaries. In particular `checked_full_replay()` also calls `replay_once()`; give that path an unmeasured or wall clock, never append its delta to the perf sample. A free-running absolute count by itself is meaningless here.

## Criterion and operator contract

Use the safe `perf-event` 0.4.9 API as a target-specific dev-dependency on supported Linux architectures. [criterion-perf-events 0.4.0](https://docs.rs/crate/criterion-perf-events/0.4.0/source/Cargo.toml.orig) requires Criterion 0.5; [criterion-linux-perf 0.1.0](https://docs.rs/crate/criterion-linux-perf/0.1.0/source/Cargo.toml.orig) requires 0.3. Neither implements the locked 0.8.2 trait. [criterion-cycles-per-byte 0.8.0](https://docs.rs/criterion-cycles-per-byte/0.8.0/criterion_cycles_per_byte/) matches the trait but reads a timestamp counter on x86: elapsed ticks include waits and cannot count retired instructions on workers.

Select once in the bench `main`: unset `TRACING_LANCE_PERF` uses `WallTime`, the existing IDs, and opens no perf fd. Accept exactly `instructions` or `cycles` for perf. Use a bench-local `Measurement<Value=u64>` and `ValueFormatter`; pass a handle to the same meter into the generic workload functions. `iter_custom` **does not call** `Measurement::start/end`: explicitly sample at each endpoint and return the sum for `iters`. Keep the existing wall-based warm-up calibration, flat sampling and final summary. Prefix perf groups with `perf_threads_u_<event>_v1_` (e.g. `perf_threads_u_instructions_v1_capture_v1/emit32`) so reports, history and named baselines cannot collide. Format estimates in instructions or cycles, and throughput as event/row (32 or 127) or event/input byte (8,192); never rows/s. Support the `cargo criterion` reporter as well as `cargo bench`.

Proposed commands after the [disk-backed scratch setup](../../capture/benches/README.md):

```sh
perf stat -e instructions:u,cycles:u -- true  # optional host preflight; no CLI needed by the bench
TRACING_LANCE_PERF=instructions cargo +stable bench --locked -p tracing-lance --bench local_io -- --test
TRACING_LANCE_PERF=instructions cargo +stable criterion --locked -p tracing-lance --bench local_io
TRACING_LANCE_PERF=cycles cargo +stable bench --locked -p tracing-lance --bench local_io -- --save-baseline before
```

On denial, name the event and syscall error; point to PMU availability, `perf_event_paranoid`, container seccomp/capabilities and the ordinary wall-clock command. No sudo or sysctl changes. For comparisons record CPU/affinity, kernel, event, scope and build metadata alongside the existing fixture/order settings. Running both events costs two full suites. For stack attribution, a separate `perf record -e cycles:u -g -- "$bench_binary" --bench --profile-time 5 --exact capture_v1/emit32_flush` can identify hot threads. That profile covers the **whole filtered harness**, including repeated setup, verification and teardown. It cannot assign samples exclusively to the flush interval.

## Feasibility and acceptance

On this Ryzen 7 5800X, kernel `7.1.0-debplus.1`, perf `7.3.4`, paranoid `2`, zero effective capabilities, both hardware events worked unprivileged. The reviewed bench had one thread at `main`. A release probe with one million loop iterations on a worker created **after attachment but before the window** saw 8.00M `instructions:u` with inheritance versus 2.1k on the waiting caller. Median cost over 500 empty snapshot pairs was 0.50 µs with a small thread set, 1.40 µs with 32 waiting plus a worker; the empty window itself counted 143 instructions. Do not subtract a fixed overhead: the number and activity of threads matter.

A scratch build using the five actual operation bodies and their checks returned, in order, **283k, 968k, 149k, 2.20M and 8.41M** instructions for one operation each; enabled and running deltas matched throughout. By contrast, external `perf stat` on the stock binary's `--test --exact capture_v1/emit32` counted **134M** instructions for the entire invocation. These are feasibility observations, not Criterion baselines.

Build handoff: share the existing endpoints, implement the meter and formatter, then update the bench guide and lockfile. Test selection, invalid deltas and normalization without PMU access; exercise an invalid selector and actionable open failure. On a permitted host, verify worker inheritance with a busy helper alive across the reads and another joined before the end read; show that busy work strictly outside the reads is excluded. Run all five checked smokes in wall and perf modes, a filtered archive-only smoke, a real 10-sample report via `cargo criterion` and a matched before/after via `cargo bench`. Inspect units and distinct history IDs on disk. Report empty-read overhead and host facts; gate on correctness and scope, not a numerical speedup.
