---
type: Experiment
title: Pooled tracing ingress — running the witnesses
description: Standalone Rust crate, allocation probe, controlled preemptions and open/event/close load comparison.
resource: /experiments/tls-batch/README.md
status: experimental
generated: { by: 'model:openai/gpt-6.3-astra#xhigh', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95db4483ffeFRBO3eL3R0k7R6', title: Build the bounded handoff, measure its controls and instrument probe, pressure and routing costs }
  - { resource: /experiments/tls-batch/src/pool.rs, title: Ownership and cut API }
  - { resource: /experiments/tls-batch/src/capture.rs, title: Limited inline observation format and tracing layer }
  - { resource: /experiments/tls-batch/examples/compare.rs, title: Trial design and output columns }
  - { resource: /experiments/tls-batch/examples/probe.rs, title: Isolated paired profiling of one geometry per process }
  - { resource: /experiments/tls-batch/instrument.py, title: Matched comparison and raw data checks }
---

# Pooled tracing ingress

Each emitting thread remembers two integers. It can borrow one of a fixed number of write heads for a single offer. One reader can always take the committed prefix of any block, even if another thread is asleep inside the next write. See the [design and measured tradeoffs](../../design/tracing/tls-batch-build0.gpt63a.md) before drawing conclusions about order, shutdown or storage.

## Run

From `experiments/tls-batch/`, using the checked-in lockfile and cached crates (omit `--offline` on a fresh machine):

```sh
cargo nextest run --release --locked --offline
cargo clippy --all-targets --locked --offline -- -D warnings
cargo run --release --locked --offline --example parked
cargo run --release --locked --offline --example allocations
cargo run --release --locked --offline --example compare -- 80000 4
cargo run --release --locked --offline --example compare -- 80000 4 --hold-reader
```

`parked` prints six real callbacks before releasing the emitter. `allocations` counts system allocator requests in a separate process. `compare` takes cycles **per emitter**, then trials. It writes CSV to stdout, geometry to stderr. `--hold-reader` withholds *all* recycling until the last timed offer returns. The checked-in [concurrent](compare.csv) and [held](held.csv) trials can be summarized directly:

```sh
python3 summarize.py compare.csv
python3 summarize.py held.csv
```

Rows count successful handoffs subsequently drained; triples count cycles in which all three offers succeeded, irrespective of arrival order. `busy`, `full`, `window` distinguish a failed search involving a busy writer (or FIFO lock), a full pass, and only a full probe window. `worst_pct` is the least successful emitter in that trial. CPU nanoseconds use all attempts for emitter cost and only drained rows for process cost. Sampled p99 times cover **the offer**, separated by outcome; a zero sample count means absent. The summary pools counts and takes medians of trial rates, costs and available p99s. The held run measures rejection cost under a stopped reader, not service throughput.

## Follow-up: where do the losses happen?

Start with the [instrumentation review and handoff](../../design/tracing/tls-batch-instrumentation0.gpt63a.md). The [run records](measurements/heads0/runs.csv) and [per-writer ledgers](measurements/heads0/writers.csv) join on `run` **within each directory**. [Reader placement](measurements/reader7/runs.csv) and the [finite burst](measurements/burst85/runs.csv) use the same layout. Recheck counts and print the paired results with Python 3.10+:

```sh
python3 instrument.py measurements/heads0
python3 instrument.py measurements/reader7
python3 instrument.py measurements/burst85
```

To reproduce, build once and give the collector a **new** directory. Omit `--perf` if unprivileged user-space hardware counters are unavailable. Limit the matrix with repeated `--case` flags, e.g. `--case base --case deep --case wide`. `--cycles` defaults to 80,000 per emitter, `--reps` to four pairs. The last command below runs just one instrumented trial, printing the raw records.

```sh
cargo build --release --locked --offline --example probe
python3 instrument.py target/heads-local --collect --perf
python3 instrument.py target/cpu-local --collect --perf --reader-cpu 7 --case base --case deep --case wide --case deep1k --case both --case static
python3 instrument.py target/burst-local --collect --cycles 85 --case held --case held256
target/release/examples/probe 16 80000 64 64 4 live arc on
```

Arguments: emitters, cycles, heads, depth, probes, `live|pause|held`, `arc|static`, `off|on`. Both modes use real spans and the same scoped dispatch lookup. `off` uses ordinary offers and visits, with coarse accounting, CPU clocks and sampled offer times. `on` adds per-thread probe results and reader histograms. Sparse histograms are `index:count;...`; absent bins mean zero on profiled runs, blank profiling fields on off runs mean **not measured**. `retries` bin zero counts first-choice hits, `rings` counts successful offers by block, `sizes` rows extracted per turn, `visible` committed rows at that turn's existing tail load. Timing and pressure limits are in the review.

An optional ninth argument (`--reader-cpu` in the collector) selects a Linux logical CPU allowed to this process, with at least one other CPU available. The harness excludes its emitters from that CPU and pins only its reader there. Choose a suitable ID for the host.

## Use the pieces

- Construct [`pool::<Observation>(geometry)`](src/pool.rs) once per run. Blocks must be a power of two. Pass a handle into [`Capture::new`](src/capture.rs); handle `Reject` in the closure. The example unwraps only for a deliberately tiny input.
- Drive `Reader::visit` with a preallocated, non-full `Vec`. Each call charges one block, even on zero. Keep visiting on a timer after idle sweeps. **Zero on one turn is not empty.**
- `let mut cut = reader.cut()` snapshots a finite obligation. Visit until `None`, handling full output batches along the way. Dropping a cut early cancels the targeting. Already extracted rows belong to the caller.
- `try_seal` starts irreversible close. If false, keep draining and retry or report incomplete shutdown. After true, drain one final cut. No step persists data. `Reader` drop alone can abandon rows.

The [gated tests](src/pool/tests.rs), [contention and lifetime checks](tests/contention.rs) and [public tracing witnesses](tests/tracing.rs) cover different boundaries. Local Rust forbids unsafe code; upstream synchronization and allocation crates implement their safe APIs internally.
