---
type: ReadmeCandidate
title: "Ringweave — high-rate multicore event fabric and stream engine for Rust"
description: "Candidate project README framing Ringweave as an open, zero-schema in-process event fabric evolving out of tracing-lance, covering leased-block transport, deferred callsite compilation, honest engineering trade-offs, and active architectural horizons."
resource: /README.gemini-4-carbon.md
status: draft
generated: { by: 'model:google/gemini-4-carbon', at: 2026-12-14 }
sources:
  - { resource: /Cargo.toml, title: Current seven-crate pure-Rust workspace and unsafe_code policy }
  - { resource: /crates/lease/src/lib.rs, title: Generic leased-ring Pool, Cursor, Reader, Cut and FanOut primitives }
  - { resource: /crates/driver/src/lib.rs, title: Pluggable consumer scheduling and multi-shard driver handles }
  - { resource: /crates/event/src/lib.rs, title: Single-cache-line EventSlot, SiteDescriptor and paired spill codec }
  - { resource: /crates/clock-rdtsc/src/lib.rs, title: Calibrated hardware-counter clocks with isolated arch intrinsics }
  - { resource: /crates/capture/src/lib.rs, title: Zero-allocation tracing_subscriber Layer and admission policies }
  - { resource: /crates/metrics/src/lib.rs, title: Callsite-compiled in-place metrics fold over borrowed slices }
  - { resource: /crates/arrow/src/lib.rs, title: Callsite-compiled Arrow RecordBatch builder with promoted columns }
  - { resource: /experiments/PERF.md, title: Cost anatomy, cache-line lessons and Tracy architectural comparison }
  - { resource: /experiments/DRIVER.md, title: Spill-space trade-offs, ParkedWake latency and four-shard Arrow scaling }
  - { resource: /design/sinks/lance-review0.gpt63a.md, title: Lifecycle race probes, Arrow fidelity limits and Lance storage contract }
  - { resource: /design/architecture/options0.gemini-4-carbon.md, title: Exploration of alternative low-contention high-rate architectures }
  - { resource: /design/architecture/zonal-topology0.gemini-4-carbon.md, title: Zonal NUMA/L3 affinity, elastic consumers and compio thread-per-core RFC }
---

# Ringweave

**A low-contention multicore event fabric and in-process stream engine for Rust.**

Modern Rust services regularly pay four times to observe the same work: once for counters, once for structured logs and `tracing` spans, once for continuous profiling or flight recording, and again for analytical or audit event streams. Each stack taxes application threads differently—formatting strings, hashing field names, allocating scratch buffers, or fighting over shared queues across CPU sockets—so teams end up rationing what they record.

Ringweave starts from a different premise: **capturing structured facts in memory should be cheap enough to happen once, at hardware speed, with every downstream view woven off the hot path.**

* **Bring your own Rust types, or bring `tracing`.** At its foundation, Ringweave transports arbitrary Rust records across threads in bounded memory. Layer on its 64-byte static-site event format for ultra-fast structured telemetry, or attach the `tracing` subscriber layer to capture existing `#[instrument]` and `tracing::info!` calls without per-event heap allocations.
* **Defer all interpretation to consumers.** Emitting threads copy raw values and an 8-byte static descriptor pointer—never field names, schema maps, or formatted strings. Each downstream processor compiles its own plan *once per callsite* and runs directly over borrowed contiguous slices.
* **Weave multiple processors over one cache-warm pass.** Fold live counters in a couple of nanoseconds, assemble typed Arrow `RecordBatch`es for SQL and Lance, feed a local ring buffer flight recorder, or stream OpenTelemetry spans—all from the same captured stream.

> **Status — hot metal on the anvil:** This repository began as `tracing-lance` (recording live, crash-recoverable Rust `tracing` timelines into Lance) and discovered a general multicore collection engine along the way (explored under the working names **Ringweave** and [Ringmill](README.gpt63a.md)). All seven core crates build and pass tests today (`trace-*` package names in [`Cargo.toml`](Cargo.toml)), while core topology, memory layout, and runtime models remain actively open to redesign.

---

## The Core Idea

High-event-rate collection in multi-threaded programs usually hits an uncomfortable trilemma:

1. **Shared MPSC queues** bound total memory, but force every core to contend on the same tail cache line.
2. **Thread-owned ring buffers** (like game profilers) eliminate write contention, but strand megabytes of capacity inside sleeping async workers and grow without bound when a sink slows down.
3. **Synchronous subscriber pipelines** push schema mapping, string formatting, and sink contention straight onto latency-sensitive request threads.

Ringweave separates **temporary write exclusivity** from **permanent memory ownership**:

```mermaid
flowchart LR
    subgraph producers["Application Threads / Tasks"]
        custom["Typed Rust structs"]
        direct["DirectSite events"]
        tracing["tracing::Layer spans & events"]
    end

    subgraph fabric["Leased Block Fabric (per shard or zone)"]
        pool["Bounded / Growable Block Pool<br/>(paired record + byte rings)"]
        reader["Shard Reader & Driver"]
        pool -->|"borrowed &[T] + &[u8]"| reader
    end

    subgraph weave["Processor Weave (one cache-hot pass)"]
        metrics["In-place Metrics<br/>(trace-metrics)"]
        arrow["Columnar Arrow Batches<br/>(trace-arrow)"]
        yours["Custom Processor<T>"]
        otlp["OTLP Wire Encoder<br/>(designed)"]
        lance["Lance MemWAL + Archive<br/>(designed)"]
    end

    custom --> pool
    direct --> pool
    tracing --> pool

    reader --> metrics
    reader --> arrow
    reader --> yours
    reader -.-> otlp
    arrow -.-> lance
```

1. **Lease a block, write at SPSC speed.** A pool manages single-producer, single-consumer ring blocks (optionally paired with a lock-step byte ring for variable-length payloads). An emitter's `Cursor` leases exclusive write access to one block for a run of events. While that lease holds, emission stays inside the core's L1 cache with zero cross-thread cache-line ping-pong.
2. **Drain prefixes without waiting; reclaim from idle threads.** The reader permanently owns every read endpoint in its pool. It drains committed prefixes even while a producer is mid-burst—and if a thread emits two events and parks for an hour, age- and pressure-driven recall reclaims the quiet block so capacity is never stranded.
3. **Movable stream order.** A `Cursor` is a small value, not a pinned thread-local address. Keep one in thread-local storage for per-thread ordering, or move it across threads with an actor or state machine: predecessor links across block transitions preserve strict per-cursor FIFO order without a global lock.
4. **One pool, two overload contracts.** Because `Pool::offer` returns rejected values intact (`Err((Refusal, T))`), the same growable pool supports **non-blocking observability** (`try_emit`, shedding cleanly with exact drop telemetry) and **backpressured event capture** (`emit_blocking`, waiting on block retirement credit).

---

## Two Ways In

### 1. Transport your own Rust types (`trace-lease` + `trace-driver`)

You do not need `tracing` or Arrow to use the fabric. Any type implementing `SpillSized` can stream through a leased pool into a `Processor<T>`:

```rust
use trace_driver::{DriverHandle, ParkedWake};
use trace_lease::{Config, Cursor, Processor, SpillSized, pool};

#[derive(Clone, Copy)]
struct TradeTick {
    symbol_id: u32,
    qty: u32,
    price_micros: u64,
}
impl SpillSized for TradeTick {}

#[derive(Default)]
struct NotionalVolume(u128);

impl Processor<TradeTick> for NotionalVolume {
    fn on_batch(&mut self, ticks: &[TradeTick], _spill: &[u8]) {
        for t in ticks {
            self.0 += u128::from(t.qty) * u128::from(t.price_micros);
        }
    }
}

fn main() {
    let (pool, reader) = pool(Config::growable(4, 16, 1024, 0));
    let driver = DriverHandle::spawn(reader, NotionalVolume::default(), ParkedWake::default(), 256);

    std::thread::scope(|s| {
        for sym in 0..4 {
            let pool = pool.clone();
            s.spawn(move || {
                let mut cursor = Cursor::default();
                for _ in 0..1_000 {
                    pool.emit_blocking(
                        &mut cursor,
                        TradeTick { symbol_id: sym, qty: 10, price_micros: 150_000_000 },
                        &[],
                    )
                    .unwrap();
                }
            });
        }
    });

    let volume = driver.shutdown();
    assert_eq!(volume.0, 6_000_000_000_000);
}
```

### 2. Capture `tracing` once, weave Metrics and Arrow together

Attach `TracingLayer` to your subscriber, promote hot query keys into typed Arrow columns, let unexpected fields spill automatically into symbol-interned `extra` lists, and run live in-place metrics over the exact same slices via `FanOut`:

```rust
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingLayer};
use trace_clock_rdtsc::RdtscClock;
use trace_driver::{ParkedWake, ShardedDriver};
use trace_lease::{Config, FanOut, ShardedPool};
use trace_metrics::MetricsProcessor;
use tracing_subscriber::prelude::*;

let (pool, readers) = ShardedPool::new(4, Config::growable(8, 32, 2048, 64 * 1024));
let layer = TracingLayer::sharded(pool, RdtscClock::new(), DeliveryPolicy::Observability, false);
let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));

let known = [
    KnownKey::u64("bytes"),
    KnownKey::bool("ok"),
    KnownKey::dict_str("route"),
];

let driver = ShardedDriver::spawn(
    readers,
    |_shard| FanOut {
        first: ArrowProcessor::new(&known, 4096, |batch| {
            // Feed DataFusion, Arrow Flight, Parquet, or Lance MemWAL
            let _ = batch.num_rows();
        }),
        second: MetricsProcessor::new("bytes", Some("ok")),
    },
    ParkedWake::default(),
    512,
);

let span = tracing::info_span!("request", route = "/v1/query", region = "us-east");
tracing::info!(parent: &span, bytes = 4096_u64, ok = true);
drop(span);

let _ = driver.flush_all();
let shards = driver.shutdown_all();
```

See [`crates/arrow/tests/end_to_end.rs`](crates/arrow/tests/end_to_end.rs) for full runnable tests combining `tracing` spans, span field updates (`Span::record`), and zero-registry `DirectSite` emitters into shared downstream processors.

---

## Layered Workspace Architecture

Every core crate enforces `#![forbid(unsafe_code)]`. Hardware clock counter intrinsics (`RDTSC` / `CNTVCT_EL0`) are quarantined inside a single ~90-line module in [`crates/clock-rdtsc/src/arch.rs`](crates/clock-rdtsc/src/arch.rs) with automatic runtime fallback to `std::time::Instant`. Heavy external ecosystems (`lance`, `tokio`, `protoc`) are kept strictly outside the core workspace boundary.

| Layer | Crate | Path | What it provides |
|---|---|---|---|
| **Transport** | `trace-lease` | [`crates/lease`](crates/lease/src/lib.rs) | Cache-isolated leased block `Pool<T>`, paired byte spill rings, movable `Cursor`, `Reader<T>`, `Cut`, `Processor<T>`, `FanOut`, `ShardedPool`. |
| **Scheduling** | `trace-driver` | [`crates/driver`](crates/driver/src/lib.rs) | OS-thread `DriverHandle` and `ShardedDriver` with pluggable `WaitStrategy` (`ParkedWake`, `AdaptiveBackoff`, `FixedPoll`), parallel flush tickets, and shutdown. |
| **Event Model** | `trace-event` | [`crates/event`](crates/event/src/lib.rs) | Single-cache-line (64 B) `Copy` `EventSlot<S>`, `SiteDescriptor` trait, `DirectSite` zero-registry emitters, portable clocks, and lock-step spill encoding. |
| **Hardware Time** | `trace-clock-rdtsc` | [`crates/clock-rdtsc`](crates/clock-rdtsc/src/lib.rs) | Calibrated x86-64 `RDTSC` and AArch64 `CNTVCT_EL0` clocks with VM-trap detection and deferred batch ticks-to-nanoseconds conversion. |
| **Front-End** | `trace-capture` | [`crates/capture`](crates/capture/src/lib.rs) | Zero-schema, zero-per-event-alloc `tracing_subscriber::Layer` capturing events and full span lifecycles (`Open`, `Record`, `Enter`, `Exit`, `Close`). |
| **Processors** | `trace-metrics` | [`crates/metrics`](crates/metrics/src/lib.rs) | Callsite-compiled `Plan::Skip` / `Plan::Observe` aggregator computing count, sum, min, max, and boolean rates directly on `&[EventSlot<S>]`. |
| **Processors** | `trace-arrow` | [`crates/arrow`](crates/arrow/src/lib.rs) | Callsite-compiled columnar `RecordBatch` builder with dictionary-interned callsites, typed `KnownKey` columns, and symbol-interned `extra` lists. |
| **Proposed Sinks** | `trace-lance` | [`design/sinks/lance0.md`](design/sinks/lance0.md) | Per-shard Lance MemWAL writer, decoupled base-table archiver, and crash-recoverable logical bookmark tailing ([critical review](design/sinks/lance-review0.gpt63a.md)). |
| **Proposed Sinks** | `trace-otlp` | [`design/sinks/otlp0.md`](design/sinks/otlp0.md) | Direct `EventSlot` → pre-compiled protobuf prefix encoder for OpenTelemetry Traces, Logs, and Metrics without an intermediate Arrow step. |

---

## Silicon Evidence & Honest Boundaries

All numbers below were measured in release mode across 16 emitter threads on an 8-core / 16-thread AMD Ryzen 7 5800X (Zen 3) and are reproducible from [`experiments/`](experiments/README.md):

* **Raw safe leased transport (`64 × 1024`, 64 B slots):** **269–679 M records/s** (`10.6–15.0 ns` emit, `1.5–3.7 ns` zero-copy slice drain; [`experiments/tls-lease`](experiments/tls-lease/README.md)).
* **Direct 2-scalar structured emission + `RdtscClock`:** **194.1 M events/s** (`10.1 ns` hardware tick capture vs `28.1 ns` `Instant::now`; [`crates/clock-rdtsc/examples/bench_clock.rs`](crates/clock-rdtsc/examples/bench_clock.rs)).
* **4-shard parallel Arrow `RecordBatch` construction:** **83.32 M Arrow rows/s** (3.19× over a single 26.14 M rows/s Arrow shard; [`experiments/tls-capture-driver`](experiments/tls-capture-driver/README.md)).
* **Real `tracing` spans + strings (2 strings/row) → Arrow:** **~160 ns/row** emit with **zero per-event heap allocations** via paired byte rings (`tracing::Registry` span locking and dispatch account for ~80–85% of real `tracing` callback cost; [`experiments/PERF.md`](experiments/PERF.md)).
* **Idle wakeup (`ParkedWake`):** **3.8 µs p50 / 5.5 µs p95** sparse wake latency at ~0% idle CPU and zero syscalls under sustained load ([`experiments/DRIVER.md`](experiments/DRIVER.md)).

### Known Sharp Edges Under Active Work

We value falsifiable engineering over marketing claims. Recent adversarial probes in [`design/sinks/lance-review0.gpt63a.md`](design/sinks/lance-review0.gpt63a.md#four-findings-that-change-the-plan) documented four concrete gaps in the current prototype that must be closed before claiming authoritative durability:

1. **`Cut` flush sampling must close over uncommitted predecessors:** A finite flush sample taken mid-spill can capture a successor block without its newly committed predecessor and stall.
2. **Shutdown needs an explicit admission gate:** An offer that passes `closed == false` just before `try_seal()` can currently claim a block after the reader exits; producers should finish before `shutdown()` until pool-level close gating lands.
3. **Inline vs. spill type mismatches in `trace-arrow`:** Mismatched scalar types promoted via `KnownKey` format differently across inline slots vs. spill bytes, and oversized fields (> 64 KiB) drop silently rather than reporting field-omission telemetry.
4. **Admission is RAM admission, not disk durability:** `Authoritative` (`emit_blocking`) backpressures memory queues; surviving process death requires pairing admission with a sink publication receipt.

---

## Open Horizons — Where We Can Strike Next

The current leased-`rtrb` design is our **first** working point in the design space, not our final one. While the concept is still young, we are actively exploring alternative and complementary architectures for extreme-event-rate, low-contention systems:

* **[Zonal Affinity, Elastic Consumers & Thread-per-Core (`compio`) Topologies](design/architecture/zonal-topology0.gemini-4-carbon.md):** Replacing topology-blind `thread_id % K` sharding and rigid 1-thread-per-pool drivers with a unified zonal model that spans **single consumer**, **elastic floating consumer pools**, **NUMA / L3-CCX pinned zones** (eliminating inter-socket coherence traffic), and **share-nothing thread-per-core runtimes (`compio` / `io_uring`)** where capture and `!Send` async sink I/O run cooperatively on the core's own proactor loop.
* **[Architectural Design Options for High-Rate Event Fabrics](design/architecture/options0.gemini-4-carbon.md):** Questioning every assumption of the current stack—comparing unified variable-length byte/arena slabs vs. paired slot+byte rings, direct columnar micro-tile capture (skipping AoS→SoA transposition), Linux `rseq` per-CPU lock-free buffers, compile-time callsite codegen, and zero-copy shared-memory IPC flight recorders so a crashed process never takes its last 10 milliseconds of telemetry down with it.

---

## Verify & Explore

```sh
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace --release
cargo run --locked --release -p trace-clock-rdtsc --example bench_clock
```

For deep dives into the experimental trail that shaped the workspace, start with [`experiments/PERF.md`](experiments/PERF.md), [`experiments/DRIVER.md`](experiments/DRIVER.md), and the full [`experiments/README.md`](experiments/README.md) index.
