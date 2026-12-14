---
type: ReadmeCandidate
title: Ringmill — multicore event collection for Rust
description: "A candidate project README introducing leased-ring transport, sharded processing, and the proposed Ringmill crate family."
resource: /README.gpt63a.md
status: draft
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-14 }
sources:
  - { resource: 'opencode://ses_d8a21ad94ffe9paeWmLAFrNl3v', title: 'Name Ringmill and draft its architecture, diagrams, example and crate guides' }
  - { resource: /Cargo.toml, title: Current workspace packages and dependency boundary }
  - { resource: /crates/lease/src/lib.rs, title: Ring leases, admission and borrowed batches }
  - { resource: /crates/driver/src/lib.rs, title: Driver lifecycle and scheduling }
  - { resource: /crates/arrow/tests/end_to_end.rs, title: Capture, metrics and Arrow composition }
  - { resource: /design/sinks/lance-review0.gpt63a.md, title: Current limits and proposed storage contract }
  - { resource: /design/sinks/otlp0.md, title: Proposed OpenTelemetry processor }
---

# Ringmill

**Multicore event collection and in-process stream processing for Rust.**

When a request finishes, the application knows the route, how many bytes it sent
and whether it succeeded. A counter needs two of those values. An analyst may
want all three in an Arrow table. Ringmill lets the application **capture once**
and lets each processor decide what to do with the same batch.

The core works with your own Rust types. Add the event format for compact
records, a `tracing` layer for existing instrumentation, or a processor for the
output you need.

> Candidate README by **GPT-6.3 Astra**. The [crate guide](#crate-guide) uses
> proposed `ringmill-*` names. The example uses the current `trace-*` packages.

## How it works

**Lease the write side. Leave the read side in place. Defer the expensive work.**

Many application threads feed a pool of single-producer, single-consumer rings.
A producer gets exclusive use of a block’s write end for a run of records. Its
`Cursor` remembers the grant, so successive writes usually stay on the same
block. The reader owns every read end in its shard and can drain published rows
while the producer still has room to write.

```mermaid
flowchart TB
    tracingLayer["Rust tracing callbacks"] --> eventSlot["Compact event + spill bytes"]
    directSite["Direct event calls"] --> eventSlot
    eventSlot --> ringPool["Leased ring pool"]
    subgraph shard["One shard · repeat to use more cores"]
        ringPool --> reader["Reader + driver"]
        reader -->|borrowed batches| processors["Processors"]
    end
    processors --> metrics["Live metrics"]
    processors --> arrow["Arrow batches"]
    processors --> custom["Your processor"]
    processors -.-> otlp["OTLP export"]
    arrow -.-> lance["Lance storage"]
```

Solid lines show the current event pipeline. Dotted lines show proposed sinks.
Each shard has its own pool, reader and processor state. Within a shard,
`FanOut` calls processors in sequence on the same borrowed slices. A slow
processor delays its siblings; give slow I/O its own bounded queue when it
needs to run independently.

### Why lease a ring?

Consider a worker that publishes one event and then goes quiet. Waiting for
the worker to fill or return its block would strand that event. Giving every
thread a permanent buffer would tie up capacity long after the burst ended.

```mermaid
sequenceDiagram
    participant worker as Application worker
    participant pool as Ring pool
    participant reader as Shard reader
    participant processor as Processor
    worker->>pool: Publish one record
    pool-->>worker: Admitted on block 7
    Note over worker: Goes idle with room left
    reader->>pool: Read published records
    pool-->>reader: Borrow records and spill bytes
    reader->>processor: on_batch
    processor-->>reader: Return
    reader->>pool: Release consumed slots
    opt Capacity needed or lease idle
        reader->>pool: Reclaim empty block 7 if writer is clear
    end
    worker->>pool: Offer next record using cached cursor
    pool-->>worker: Continue valid lease or grant another block
```

When a cursor changes blocks, the new block points back to the previous grant.
That link lets the reader preserve **order within a cursor** even if it visits
blocks in a different order. Independent cursors and shards have no shared
total order.

## Try it with your own record

Two application threads report response sizes. A single background processor
adds them up. This example needs only `trace-lease` and `trace-driver`. To try
it in this checkout, save it as `crates/driver/examples/responses.rs`
(create the `examples` directory if needed).

```rust
use trace_driver::{DriverHandle, ParkedWake};
use trace_lease::{Config, Cursor, Processor, SpillSized, pool};

struct ResponseBytes(u64);
impl SpillSized for ResponseBytes {} // No variable-length payload.

#[derive(Default)]
struct Total(u64);

impl Processor<ResponseBytes> for Total {
    fn on_batch(&mut self, rows: &[ResponseBytes], _spill: &[u8]) {
        self.0 += rows.iter().map(|row| row.0).sum::<u64>();
    }
}

fn main() {
    // Four blocks, 64 rows per block, no spill storage.
    let (pool, reader) = pool(Config::fixed(4, 64, 0));
    let driver = DriverHandle::spawn(reader, Total::default(), ParkedWake::default(), 64);

    std::thread::scope(|workers| {
        for bytes in [256, 1024] {
            let pool = pool.clone();
            workers.spawn(move || {
                let mut cursor = Cursor::default();
                for _ in 0..32 {
                    pool.emit_blocking(&mut cursor, ResponseBytes(bytes), &[])
                        .unwrap();
                }
            });
        }
    });

    // The workers have finished. Drain remaining rows and return the processor.
    let total = driver.shutdown();
    assert_eq!(total.0, 40_960);
    println!("{} bytes served", total.0);
}
```

```sh
cargo run --locked -p trace-driver --example responses
# 40960 bytes served
```

Already using `tracing`? The [end-to-end examples](crates/arrow/tests/end_to_end.rs)
connect a subscriber to metrics and Arrow, then show direct emitters using the
same processors.

```sh
cargo test --locked -p trace-arrow --test end_to_end
```

## Crate guide

The first seven crates have implementations in this [workspace](Cargo.toml).
The final two are designs. Choose a record type, a way to drive the reader and
the processors you need.

### `ringmill-lease` · Move records between threads

Start with [`trace-lease`](crates/lease/src/lib.rs) for a `Pool<T>` and its
`Reader<T>`. Implement `SpillSized` for your record and keep a `Cursor` per
ordered stream. `Config::fixed` reserves a fixed pool; `Config::growable`
adds blocks up to a ceiling. Implement `Processor<T>` to consume borrowed
batches, or combine two processors with `FanOut`.

### `ringmill-driver` · Decide when readers run

Use [`trace-driver`](crates/driver/src/lib.rs) to put a reader on a dedicated
OS thread. `ParkedWake` spins briefly and then parks; `FixedPoll` sleeps
between empty checks. Pair `ShardedDriver` with `ShardedPool` to run readers
in parallel. If you already own a loop, call `Reader::sweep_active` yourself.

### `ringmill-event` · Capture compact events

[`trace-event`](crates/event/src/lib.rs) provides `EventSlot<S>` and static
site descriptions. The built-in sites use a 64-byte slot with room for two
inline scalars. Strings, bytes and additional values travel in a paired byte
ring. Use `DirectSite` to emit without a subscriber; the processor can resolve
field names from the site later.

### `ringmill-tracing` · Collect existing instrumentation

Attach [`trace-capture`](crates/capture/src/lib.rs)’s `TracingLayer` to a
`tracing-subscriber` registry. It captures events, span opens, updates,
enters, exits and closes. Choose `single` or `sharded`, select a delivery
policy, and retain `drop_stats()` to see refused events.

### `ringmill-clock` · Choose when to pay for time conversion

The [portable clocks](crates/event/src/clock.rs) cover disabled, monotonic
and wall time. [`trace-clock-rdtsc`](crates/clock-rdtsc/src/lib.rs) adds
calibrated x86-64 and AArch64 counters with an `InstantClock` fallback.
Convert ticks on capture or keep the calibration for batch conversion.
Hardware intrinsics live in an isolated [architecture module](crates/clock-rdtsc/src/arch.rs).

### `ringmill-metrics` · Aggregate directly from events

[`trace-metrics`](crates/metrics/src/lib.rs) can answer “how many bytes did
we serve, and how many requests succeeded?” Use
`MetricsProcessor::new("bytes", Some("ok"))` for a `u64` and a `bool`.
It caches which sites to skip and tracks counts, sum, minimum and maximum
without building Arrow arrays.

### `ringmill-arrow` · Build columnar batches

Give [`trace-arrow`](crates/arrow/src/lib.rs)’s `ArrowProcessor` a list of
`KnownKey`s, a batch size and a callback for finished `RecordBatch`es.
Frequently queried fields become typed columns. Other fields go into `extra`
as text with local key IDs. Resolve those IDs through `extra_keys()` before
moving data beyond the processor’s dictionary lifetime.

### `ringmill-lance` · Record and replay events — proposed

The [Lance sink](design/sinks/lance0.md) would publish batches to a local
write-ahead log for live readers. A separate archiver would make those rows
queryable in Lance. A reader could resume from its last accepted sequence per
shard after archival. The [design review](design/sinks/lance-review0.gpt63a.md)
lays out the first writer, recovery tests and storage tradeoffs.

### `ringmill-otlp` · Export to OpenTelemetry — proposed

The [OTLP processor](design/sinks/otlp0.md) would consume event slots
directly, reconstruct spans from lifecycle events and send traces and logs
to a collector. A separate exporter would handle network I/O and retries.
This path would work without Arrow or Lance.

## Pressure, flushing and shutdown

| When capacity runs out | Direct API | `TracingLayer` policy |
|---|---|---|
| Refuse the record and let the application continue | `try_emit` | `Observability` |
| Wait for capacity, retrying the same record | `emit_blocking` | `Authoritative` |

Use `offer` to recover the owned record on refusal. A successful offer means
**admitted to memory**. A driver flush asks the reader to drain a sample and
call `on_flush`; its return value counts rows drained during that cut. A
storage sink needs its own publication receipt.

This is an experimental workspace. Finish producers before calling `shutdown()`,
as in the example. The [concurrency probes](design/sinks/lance-review0.gpt63a.md#four-findings-that-change-the-plan)
show why concurrent flush and shutdown still need work: a cut can miss a
predecessor and stall, and a racing offer can outlive its reader.

## Build and explore

```sh
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace --release
```

The [four-shard experiment](experiments/tls-capture-driver/README.md)
measured **83.32 million Arrow rows/s** on a Ryzen 7 5800X with 16 direct
emitters, two integer fields and 4,096-row batches. It stopped at batch
construction. For the costs of real `tracing` callbacks, strings, idle wakeups
and storage, see the [performance notes](experiments/PERF.md),
[driver experiments](experiments/DRIVER.md) and [experiment index](experiments/README.md).
