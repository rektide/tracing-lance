---
type: Experiment
title: Pooled tracing ingress — running the witnesses
description: Standalone Rust crate, allocation probe, controlled preemptions and open/event/close load comparison.
resource: /experiments/tls-batch/README.md
status: experimental
generated: { by: 'model:openai/gpt-6.3-astra#xhigh', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95db4483ffeFRBO3eL3R0k7R6', title: Build and exercise the standalone bounded handoff and measure its controls }
  - { resource: /experiments/tls-batch/src/pool.rs, title: Ownership and cut API }
  - { resource: /experiments/tls-batch/src/capture.rs, title: Limited inline observation format and tracing layer }
  - { resource: /experiments/tls-batch/examples/compare.rs, title: Trial design and output columns }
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

## Use the pieces

- Construct [`pool::<Observation>(geometry)`](src/pool.rs) once per run. Blocks must be a power of two. Pass a handle into [`Capture::new`](src/capture.rs); handle `Reject` in the closure. The example unwraps only for a deliberately tiny input.
- Drive `Reader::visit` with a preallocated, non-full `Vec`. Each call charges one block, even on zero. Keep visiting on a timer after idle sweeps. **Zero on one turn is not empty.**
- `let mut cut = reader.cut()` snapshots a finite obligation. Visit until `None`, handling full output batches along the way. Dropping a cut early cancels the targeting. Already extracted rows belong to the caller.
- `try_seal` starts irreversible close. If false, keep draining and retry or report incomplete shutdown. After true, drain one final cut. No step persists data. `Reader` drop alone can abandon rows.

The [gated tests](src/pool/tests.rs), [contention and lifetime checks](tests/contention.rs) and [public tracing witnesses](tests/tracing.rs) cover different boundaries. Local Rust forbids unsafe code; upstream synchronization and allocation crates implement their safe APIs internally.
