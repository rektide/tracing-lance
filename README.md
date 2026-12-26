---
type: ProjectGuide
title: tracing-lance
description: Multicore event collection, live processing and replay for Rust.
resource: /README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Build and run the crate guides and examples }
  - { resource: 'opencode://ses_d568a10d6ffeJvE8K8sbHWVKZ2', title: Stock and Journallogue projections }
  - { resource: /Cargo.toml, title: Workspace }
  - { resource: /crates/lance/Cargo.toml, title: Separate WAL workspace }
  - { resource: /design/architecture/bench-graduated0.gemini-4-neon.md, title: Matched-buffer measurements }
---

# tracing-lance

**Collect events from many Rust threads. Process them live, keep the lead-up
to a failure, or replay them after the process is gone.**

Start with ordinary `tracing` spans and events or your own native records.
A reader can update counters directly on borrowed rows. Another path writes
straight into column buffers for Apache Arrow. Either can feed a retained
Lance write-ahead log (WAL) that a separate program can read.

[Run an example](#two-requests-two-answers) · [Use it in your app](#use-it-in-your-app) · [Row or Column?](#row-vs-column) · [Crate guides](#workspace-crates) · [Performance](#performance)

## Two requests, two answers

From the repository root with a Rust 2024 toolchain:

```sh
cargo run --release --locked -p trace-arrow --example requests
```

```text
Arrow: 6 rows
  200 [("latency_us", "140", U64), ("ok", "true", Bool)]
  503 [("latency_us", "860", U64), ("ok", "false", Bool)]
2 replies, 1 failed, 1000 us total, 0 dropped
```

Why six rows for two requests? Each [request](crates/arrow/examples/requests.rs#L32-L37)
opens a span, emits a reply with that explicit parent, then closes the span.
The [Arrow callback](crates/arrow/examples/requests.rs#L15-L25) keeps all six
observations and prints only the two with a `status`. The
[metrics processor](crates/metrics/src/lib.rs#L120-L186) sees the same
input but only counts rows with a `u64` `latency_us`. No second round of
instrumentation, no database, no Arrow scan to get the sum.

## Use it in your app

The crates are developed together here and aren't published to crates.io.
For a binary next to this checkout, add these dependencies to its `Cargo.toml`:

```toml
[dependencies]
tracing = "0.1.45"
trace-capture = { path = "../tracing-lance/crates/capture" }
trace-driver  = { path = "../tracing-lance/crates/driver" }
trace-event   = { path = "../tracing-lance/crates/event" }
trace-lease   = { path = "../tracing-lance/crates/lease" }
trace-metrics = { path = "../tracing-lance/crates/metrics" }
```

This is the metrics-only version. Put it in `src/main.rs`:

```rust
use trace_capture::{DeliveryPolicy, RingweaveSubscriber};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::InstantClock;
use trace_lease::{Config, pool};
use trace_metrics::MetricsProcessor;

fn main() -> Result<(), trace_driver::DriverError> {
    let (tx, rx) = pool(Config::fixed(4, 64, 4096));
    let metrics = MetricsProcessor::new("latency_us", Some("ok"));
    let worker = DriverHandle::spawn(rx, metrics, ParkedWake::default(), 64);
    let sub = RingweaveSubscriber::new(tx, InstantClock::new(), DeliveryPolicy::Observability);
    let drops = sub.drops().clone();

    tracing::subscriber::with_default(sub, || {
        tracing::info!(latency_us = 140_u64, ok = true);
        tracing::error!(latency_us = 860_u64, ok = false);
    });

    let stats = worker.try_shutdown()?.snapshot();
    println!("{} replies, {} failed, {} dropped",
             stats.matched_events, stats.ok_false, drops.total_dropped());
    Ok(())
}
```

The pool has four blocks, each with 64 slots and 4 KiB of variable-length
storage. The reader runs independently. `with_default` scopes this subscriber
to the current thread; [install a shared dispatch on multiple workers](crates/arrow/tests/end_to_end.rs#L184-L230)
or [add a layer to your existing Registry](crates/arrow/tests/end_to_end.rs#L31-L65).
Finish producing before shutdown so the reader can drain the last rows.

## Use cases

| Question | Start here |
|---|---|
| What happened just before this request failed? | [Keep a bounded incident window](crates/flight-recorder/README.md) around errors, slow replies or manual triggers. Check whether the [parent was recovered or evicted](crates/flight-recorder/tests/flight_recorder_suite.rs#L558-L628). |
| How busy are we right now? | [Aggregate without Arrow](crates/metrics/README.md), or feed an optional dashboard through a [bounded batch tap](crates/arrow/README.md#optional-readers). |
| Can we investigate a healthy request tomorrow? | [Record continuously](crates/lance/README.md) and let each analysis resume from its own checkpoint. [Both capture paths run through a process-kill test](crates/lance/tests/row_and_column_qualification.rs#L496-L615). |
| Why does this object have its current value? | [Replay changes into a stock table](#from-a-recording-to-a-queryable-lance-dataset). Keeping the inputs to rejected decisions too opens up [testing a different rule](design/architecture/next-acts0.gpt63a.md#a-laboratory-for-changing-software). |
| Can I use the transport without `tracing`? | [Send your own payload and bytes](crates/lease/README.md#send-a-row-with-a-variable-length-body), [write a processor](crates/driver/README.md#recover-the-processor-at-shutdown), or [emit native events](crates/event/README.md#emit-without-a-tracing-dependency) for the existing processors. |

## Architecture

The main choice is **when to interpret a field**. Row records what the
emitter supplied and lets each reader-side processor decide what matters.
Column gives the emitter a projection so the reader can hand the resulting
arrays to Arrow directly. Pick either input path; build only the branches
you need.

```mermaid
flowchart TB
    source["tracing callbacks or native events"]
    source --> rows["Row · leased slots + spill bytes"]
    source --> tiles["Column · CPU-local tiles"]
    rows --> reader["Reader · borrowed slices"]
    reader --> metrics["Metrics or your processor"]
    reader --> builder["Arrow builders"]
    reader --> rowrec["Row incident window"]
    tiles --> converter["Freeze tile buffers"]
    tiles --> colrec["Column incident window"]
    builder --> batches["Arrow RecordBatch"]
    converter --> batches
    rowrec -->|selected| batches
    colrec -->|selected| batches
    batches --> sink["Your Arrow sink"]
    batches -.-> tap["Optional bounded tap"]
    batches --> log["Local Lance WAL"]
    log --> replay["Independent replay"]
    replay --> projection["Application-owned table or analysis"]
```

The two arrows out of Column are **alternative consumers**. Reading the same
pool twice divides the tiles. For continuous recording with optional views,
convert once and branch at the batch. For incident-only recording, the
[Column recorder](crates/flight-recorder/src/column.rs#L392-L453) can
recycle healthy tiles without building Arrow batches.

### Row vs. Column

| | [Row](crates/capture/README.md) | [Column](crates/column/README.md) |
|---|---|---|
| Start here when | You want live counters, custom processors, or access to quiet producers. | Your consumers want Arrow and you know which fields to promote. |
| Emitting thread | Writes a 64-byte slot and optional spill. | Writes fields into arrays in a CPU-local tile. |
| Earliest reader access | Published rows, even in a partial block. | A published tile. Arrange rotation for sparse traffic. |
| Long-lived output | Arrow builders produce independent buffers. | A shared array can keep a whole tile leased. Detach long-lived output. |
| Order | FIFO within one cursor on one pool. | Tile publication order; different CPUs can publish in a different order from capture. |

### What happens when a writer goes quiet?

**Row leases the write end.** The reader keeps the read end of every ring
in its pool. A [cursor](crates/lease/src/lib.rs#L199-L212) remembers the
current grant; the writer usually continues without searching for a block.
[Writer state and reader-visible metadata](crates/lease/src/lib.rs#L228-L249)
sit on separate 128-byte-aligned lines. A [sweep](crates/lease/src/lib.rs#L1074-L1160)
can read the last published event and reclaim an idle grant under pressure.
On rollover the next grant names the previous block **and generation**.
This is why a [finite flush](crates/lease/src/lib.rs#L1163-L1239) can
include earlier work it depends on without chasing an endless producer.

**Column leases the storage itself.** Threads select slots using a
[CPU hint](crates/cpu-hint/README.md). Inactive slots need no tile.
The [converter](crates/column/src/convert.rs#L170-L208) checks the pool of
origin, finishes offsets, converts timestamps in place, then freezes the
tile. A retained array can keep it busy after the batch is gone. See this
in [28 lines](crates/column/examples/tiles.rs):

```sh
cargo run --release --locked -p trace-column --example tiles
```

```text
holding status: 0 writable tiles
after release: 1 writable tiles
detached status: 503
```

For low-rate streams, distinguish **publishing input** from **flushing
output**. [Rotate aged Column tiles](crates/column/src/pool.rs#L2217-L2234)
to make a partial tile visible. On Row, set [a maximum Arrow batch age](crates/arrow/tests/end_to_end.rs#L469-L548)
and drive the idle hook. A storage flush cannot expose a row still in either buffer.

### When one reader becomes the bottleneck

Split the work where you can keep state local. The [four-shard example](crates/arrow/tests/end_to_end.rs#L179-L237)
gives 16 producers four independent readers, each with its own Arrow
builders and metrics. [Thread-to-shard routing](crates/lease/src/lib.rs#L1422-L1454)
is stable. Sum the four counters at the end instead of sharing one counter
on every update. The pool budget is **per shard**.

For workloads that move between cores, [trace-topology](crates/topology/README.md)
can group CPUs by shared L3 cache and choose a lane on a new grant. Its
[elastic workers](crates/topology/src/elastic.rs#L244-L325) vary active
parallelism while keeping each lane's processor paired with its reader.
If the application already runs a thread-per-core event loop, the separate
[`compio` path](crates/topology/tests/compio_suite.rs#L83-L124) combines
local and remote input and writes framed Arrow IPC.

### What survives conversion?

- **Values.** Both paths support nullable typed columns and a tagged `extra`
  list whose key dictionary travels with the batch. A signed `-3`, the text
  `"-3"` and a missing value are different. See [how a site becomes a field
  plan](crates/arrow/src/lib.rs#L533-L580) and [what happens when the same
  key arrives twice in opposite orders](crates/arrow/tests/end_to_end.rs#L1150-L1196).
  Field policies matter: [formatted messages](crates/capture/src/subscriber.rs#L489-L501)
  and [unknown fields](crates/column/README.md#decide-what-survives-projection)
  can be deliberately omitted.
- **Relationships.** An event's `related` points at its parent span's opening
  `stamp`. An update or close points at the span it acts on. A moved span
  [can be updated on another thread](crates/capture/src/subscriber.rs#L1350-L1414).
  After restart, join on **capture run and stamp**, not stamp alone.
  [One capture can also span two writer epochs](crates/lance/tests/row_and_column_qualification.rs#L1167-L1220).
- **Time.** A `UInt64` doesn't tell you its unit. Row preserves the clock
  reading. Column applies the supplied calibration. [Choose where to
  convert ticks to nanoseconds](crates/clock-rdtsc/README.md#where-to-pay-for-conversion)
  and keep a common origin when comparing workers.

## When is a recording complete?

Decide first what may fall behind. [`FanOut`](crates/lease/src/lib.rs#L115-L140)
calls both processors synchronously. A stalled second processor delays the
first on the next turn. For optional consumers, [copy admitted slices and
spill into a bounded queue](crates/lease/src/tap.rs#L347-L393) or
[share an Arrow batch](crates/arrow/src/tap.rs#L519-L568). Track tap drops
separately and [leave room for the next writer](crates/column/src/convert.rs#L561-L591).

| Boundary | What you can check |
|---|---|
| Admission | `Observability` sheds under pressure. `Authoritative` waits for capacity and needs a progressing reader. Check refusals and [field omissions](crates/capture/src/lib.rs#L116-L154). Native [`offer`](crates/lease/src/lib.rs#L741-L770) returns the rejected value. |
| Processing | A [Row flush ticket](crates/driver/src/lib.rs#L236-L265) completes after the cut and `on_flush`. Its count can be zero because the worker already processed the rows. For Column, close and join the consumer. |
| Publication | A [Lance receipt](crates/lance/src/receipt.rs#L210-L237) identifies a published prefix. Local `ProcessCrashAtomic` covers process death, not power loss. A cancelled put may have landed; reconcile before retrying. |
| Recovery | [`replay_covering`](crates/lance/src/reader.rs#L381-L443) checks a separately supplied receipt against the retained log. A missing final entry can otherwise look like a shorter, perfectly contiguous history. |
| Acceptance | Apply and verify the replayed rows before [saving a consumer checkpoint](crates/lance/tests/replay_integrity.rs#L97-L157). Saving a file doesn't commit a separate table update. |

Capacity is a separate choice. Cap blocks or tiles to bound the pool, or
allow [Row](crates/lease/src/lib.rs#L166-L196) or [Column](crates/column/src/pool.rs#L1753-L1777)
to grow on demand. Growth trades waiting or shedding for memory consumption;
it cannot absorb a permanently slower sink indefinitely.

## From a recording to a queryable Lance dataset

The log keeps observations. A table answers an application question.
Run the [stock example](crates/lance/examples/wal_to_table.rs) with a **new**
output directory:

```sh
mkdir -p .test-agent
cargo run --release --locked --manifest-path crates/lance/Cargo.toml \
  --example wal_to_table -- .test-agent/stock-demo
```

Three stock changes, `+10, −4, −4`, produce balances `10, 6, 2`. After the
third change is logged, the table still has two rows. The consumer
[appends the third balance with its input position](crates/lance/examples/wal_to_table.rs#L73-L112)
and reopens the table. `balance < 3` now finds exactly revision 3, balance 2.
The [walkthrough](design/sinks/lance-tour0.gpt63a.md#the-files-tell-the-same-story)
shows why `Dataset::open` works on `stock.lance/` and not on `recording/`.

For authoritative event sourcing, the application must also decide which
commands committed and recognize retries. Emitting `info!` after mutating
state leaves a crash window between the two. The [lost-reply exercise](design/architecture/recording-horizons0.gpt63a.md#the-authoritative-companion)
describes the extra contract a caller would need.

### Running Journallogue

We intend `tracing-lance` to run the collection and processing pipeline for
[Journallogue](https://github.com/rektide/journallogue). Journallogue would
select and read the systemd journal; the toolkit would buffer records, drive
processors and maintain queryable history. A [two-run trial](doc/consumer/journallogue.md#the-first-query)
using the real emitter and synthetic records found three cache errors. It
also showed why a multi-run table needs run identity **on the rows**:
appending the batches unchanged attributed all five records to the first run.

The [next step](doc/consumer/journallogue.md#from-example-to-reusable-writer)
is a reusable table writer that records the input range with its commit and
recovers after interruption. [Native journal resume](doc/consumer/journallogue.md#what-it-takes-to-run-journallogue)
needs its own accepted cursor so collection can restart while the table is behind.

## Performance

**The sink changes the choice.** In the [matched-buffer experiment](design/architecture/bench-graduated0.gemini-4-neon.md#part-b-streaming-vs-retaining-and-buffered-vs-synced-sinks),
Column led when the sink released its inputs quickly. Row led when the
MemTable retained them and Column detached. Rates below are **millions of
observations per second**, not requests.

| Direct subscriber, one consumer | Row | Column |
|---|---:|---:|
| Arrow batches, discard output | 5.15 | 20.64 |
| Lance WAL only | 2.63 | 4.25 |
| Lance WAL + live MemTable | 1.66 | 1.41 |
| WAL-only bytes per row | 62.5 | 76.5 |

This run used 16 emitting threads, five observations per request, five
promoted fields, three extras and about 16 MiB of collector buffers on
[a busy Linux host](design/architecture/bench-graduated0.gemini-4-neon.md#host-environment-and-load).
Timing includes drain and close. Readback and decode were checked separately.
Under [paced shedding](design/architecture/bench-graduated0.gemini-4-neon.md#part-c-paced-vs-unpaced-emitters-observability-mode),
Row dropped 32.82% and Column 1.78% of offered rows. Both replayed their
admitted rows. Compare [the workload](crates/lance/examples/bench_graduated.rs#L311-L333)
and [how the pools were sized](crates/lance/examples/bench_graduated.rs#L349-L404)
with your own before extrapolating.

## Workspace crates

Each guide includes a small Rust program. Use the path dependency pattern
[above](#use-it-in-your-app) for the crates it imports (`trace_event` in
Rust is `trace-event` in Cargo). The [root workspace](Cargo.toml) has
eleven crates; [trace-lance](crates/lance/Cargo.toml) builds separately so
collection and Arrow users don't have to build Lance.

| Guide | Use it to… |
|---|---|
| [trace-capture](crates/capture/README.md) | Install a direct `tracing` subscriber or Registry layer. |
| [trace-event](crates/event/README.md) | Describe native sites, encode fields and interpret span references. |
| [trace-lease](crates/lease/README.md) | Move arbitrary rows and bytes through leased rings. |
| [trace-driver](crates/driver/README.md) | Run one reader or a set of shards, choose a wait policy and flush. |
| [trace-metrics](crates/metrics/README.md) | Aggregate numeric fields on borrowed slices. |
| [trace-arrow](crates/arrow/README.md) | Promote fields, decode extras and attach optional batch consumers. |
| [trace-column](crates/column/README.md) | Capture directly into CPU-local arrays and manage their lifetime. |
| [trace-flight-recorder](crates/flight-recorder/README.md) | Select incident windows and account for missing causal context. |
| [trace-lance](crates/lance/README.md) | Publish batches, verify receipts, resume and decode independently. |
| [trace-topology](crates/topology/README.md) | Group CPUs by L3, resize active lanes, or run a local `compio` Arrow IPC drain. |
| [trace-clock-rdtsc](crates/clock-rdtsc/README.md) | Probe hardware counters and calibrate them, with portable fallback. |
| [trace-cpu-hint](crates/cpu-hint/README.md) | Sample CPU and node hints or set thread affinity. |

Nine crates forbid unsafe code. The others isolate it in three small modules:
[counter reads](crates/clock-rdtsc/src/arch.rs), [CPU and affinity operations](crates/cpu-hint/src/arch.rs)
and [Arrow buffers projected from their owner](crates/column/src/zero_copy.rs).

## Build and verification

Run from the root. The last two commands exercise the cross-assembly
scorecard and the benchmark above. Add `--offline` if dependencies are cached.

```sh
cargo test --locked --release --workspace --all-features -- --test-threads=1
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo test --locked --release --manifest-path crates/lance/Cargo.toml -- --test-threads=1
cargo clippy --locked --manifest-path crates/lance/Cargo.toml --all-targets -- -D warnings
cargo test --locked --release --manifest-path experiments/shared-recording-exercise/Cargo.toml
cargo run --locked --release --manifest-path crates/lance/Cargo.toml --example bench_graduated
```

For deeper reading: [working combinations](design/architecture/index.md#which-parts-ran-together),
[how the layers fit together](design/architecture/toolkit-synthesis0.gemini-4-neon.md#2-the-seven-layer-swappable-decision-stack),
[shared recording scorecard](experiments/shared-recording-exercise/README.md),
[regression cases](design/architecture/defects.md), [cache-layout measurements](experiments/PERF.md)
and [earlier experiments](experiments/README.md). Two directions under
exploration are [running the same monitor live and on saved incidents](design/architecture/next-acts0.gpt63a.md#a-monitor-you-can-send-to-someone)
and [sharing work across subscriptions](design/architecture/next-acts0.gpt63a.md#move-the-question-to-the-data).
