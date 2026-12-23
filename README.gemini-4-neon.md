# Cache-Respecting Multi-Core Event & Tracing Collection Engine

*(Candidate README — `tracing-lance` workspace)*

A modular, safe-by-default Rust collection engine built around **a growable SPSC block-leasing transport, deferred static-descriptor capture, and processor-compiled lazy `CallsitePlan` pipelines**.

It serves **both** non-blocking observability and authoritative event sourcing from a single core—feeding pluggable downstream processors (Arrow `RecordBatch`es, live metrics, Lance MemWAL, OTLP, Parquet, custom flight recorders) from both Rust `tracing` and direct non-`tracing` emitters.

---

## Why This Exists

Most telemetry and event collectors force a bad trade-off:

- **Global MPSC queues** bound memory, but bounce shared cache lines across every emitting core and collapse under multi-threaded load.
- **Per-thread unbounded rings** (e.g., Tracy) are blazingly fast, but pin megabytes per parked thread until thread exit and grow RAM without bound when a downstream sink lags.
- **Traditional `tracing-subscriber` stacks** format strings, match field names, allocate buffers, and run sink logic directly on application threads.

This architecture occupies the middle ground:

1. **Leased paired-SPSC blocks (`trace-lease`):** Emitters do not own memory. They lease block IDs from a zero-copy, address-stable **`boxcar::Vec`** pool of paired **`(rtrb<T>, rtrb<u8>)`** blocks via a tiny, movable `Cursor`. Read heads stay permanently in place on the consumer, cache-line isolated from writers (`WriterLine` vs. `MetaLine`), draining committed prefixes lock-free even if a writer pauses mid-flight, and reclaiming quiet partial blocks from parked threads via **emitter-signaled pressure + reader age recall**.
2. **Zero-schema 64-byte capture (`trace-event`, `trace-capture`, `trace-clock-rdtsc`):** Every event is a single cache line (**64 B `Copy` `EventSlot<S>`**) carrying one 8-byte static descriptor pointer (`TracingSite` or `DirectSite`), raw hardware TSC ticks (~10 ns via `RdtscClock`), a packed `(origin_thread << 48 | ordinal)` stamp, two inline scalars with 1-byte `field.index()` values, and `spill_bytes: u16` indexing in lock-step into the block's paired `rtrb<u8>` ring. **Zero** key matching, **zero** metadata formatting, **zero** serialization (`rkyv`/protobuf), and **zero** per-event heap allocation on emitting threads.
3. **Processor-local lazy `CallsitePlan`s (`trace-arrow`, `trace-metrics`, planned `otlp`/`lance`):** Because all static callsite metadata (`target`, `name`, `level`, `file`, `line`, `fields`) lives behind that 8-byte pointer, each downstream processor compiles its own execution plan **once per callsite** and runs zero-copy over `&[EventSlot<S>]` + `&[u8]` slices—composing freely via `FanOut<A, B>`.
4. **One core, two delivery contracts:** `Pool::offer` returns `Result<Admission, (Refusal, T)>` (0 ns overhead on success; returns `T` intact on pressure). Combined with `boxcar::Vec`'s `initial_blocks → max_blocks` ceiling, the same pool serves both **Observability** (`try_emit`, non-blocking shed with exact `DropStats`) and **Authoritative Event Sourcing** (`emit_blocking`, credit-condvar backpressure + finite `Cut` flush barriers + `try_seal()` shutdown).
5. **Safe-by-default & horizontally sharded (`trace-driver`):** All 6 core crates enforce `#![forbid(unsafe_code)]`; hardware-counter `unsafe` is quarantined to one ~90-LOC leaf module (`crates/clock-rdtsc/src/arch.rs`). Consumer scheduling is pluggable (`FixedPoll`, `AdaptiveBackoff`, `ParkedWake` at ~3.8 µs idle wake / ~0% idle CPU) and scales linearly across OS threads via `ShardedPool` + `ShardedDriver`.

---

## Architecture

```text
  [tracing::Layer (trace-capture)]        [DirectSite emitters (trace-event)]
                 │                                          │
                 └────── 64 B Copy EventSlot<S> (1 CL) ─────┘
                          + raw RDTSC ticks (~10 ns)
                          + paired rtrb<u8> spill (0 allocs)
                                       │
                                       ▼
          [trace-lease: Growable boxcar::Vec Leasing Service over rtrb]
           - Cache-isolated WriterLine / MetaLine (zero false sharing)
           - Per-Cursor strict FIFO order across spills & thread migration
           - Emitter pressure + reader age reclamation for parked threads
           - try_emit (observability) | emit_blocking (authoritative)
                                       │
                                       ▼
          [trace-driver: Composable OS DriverHandle / ShardedDriver]
           - WaitStrategy: FixedPoll | AdaptiveBackoff | ParkedWake (3.8 µs)
           - Processor::on_idle() | parallel flush_all() Cut | try_seal()
                                       │  zero-copy &[EventSlot<S>] + &[u8]
                                       ▼
           [Pluggable Processors — Lazy per-&'static CallsitePlan]
            ├── trace-arrow    (callsite dict + known-key columns + extra symbols -> RecordBatch)
            ├── trace-metrics  (Plan::Skip zero-alloc in-place aggregation)
            ├── trace-lance    (planned: per-shard MemWAL + archive owner -> design/sinks/lance0.md)
            └── trace-otlp     (planned: pre-encoded protobuf Traces/Logs/Metrics -> design/sinks/otlp0.md)
```

---

## Workspace Crates

| Crate | Path | Safety | Role | Key dependencies |
|---|---|---|---|---|
| **`trace-lease`** | [`crates/lease`](crates/lease/src/lib.rs) | `forbid(unsafe_code)` | Generic growable `boxcar::Vec` leasing service over paired `(rtrb<T>, rtrb<u8>)` blocks, `Cursor`, `Cut`, `Processor`, `FanOut`, `ShardedPool`. | `rtrb`, `try-lock`, `boxcar` |
| **`trace-event`** | [`crates/event`](crates/event/src/lib.rs) | `forbid(unsafe_code)` | 64 B `Copy` `EventSlot<S>`, `SiteDescriptor`, pluggable `Clock` & `ClockCalibration` (fixed-point SIMD batch scaling), paired spill codec, `DirectSite`. | `trace-lease` |
| **`trace-clock-rdtsc`** | [`crates/clock-rdtsc`](crates/clock-rdtsc/src/lib.rs) | `deny(unsafe_code)` *(isolated `arch.rs`)* | Calibrated x86-64 Invariant `RDTSC` & AArch64 `CNTVCT_EL0` clocks with VM-trap probing and automatic `InstantClock` fallback. | `trace-event` |
| **`trace-driver`** | [`crates/driver`](crates/driver/src/lib.rs) | `forbid(unsafe_code)` | Dedicated OS-thread `DriverHandle` & `ShardedDriver`, composable `WaitStrategy`, `on_idle()` hook, parallel `flush_all()`, `shutdown_all()`. | `trace-lease` |
| **`trace-capture`** | [`crates/capture`](crates/capture/src/lib.rs) | `forbid(unsafe_code)` | Zero-schema, zero-alloc `tracing_subscriber::Layer` (`TracingLayer::single` / `::sharded`, `DeliveryPolicy`, `DropStats`, `TracingSite`). | `trace-event`, `trace-lease`, `tracing` |
| **`trace-metrics`** | [`crates/metrics`](crates/metrics/src/lib.rs) | `forbid(unsafe_code)` | Zero-alloc `Plan::Skip` in-place metrics aggregator over any `SiteDescriptor`. | `trace-event`, `trace-lease` |
| **`trace-arrow`** | [`crates/arrow`](crates/arrow/src/lib.rs) | `forbid(unsafe_code)` | Lazy-`CallsitePlan` Arrow `RecordBatch` processor: `callsite` dictionary, `origin_thread`, typed known-key columns, and lazy symbol-encoded `extra` fallback. | `arrow-array`, `arrow-schema`, `trace-event`, `trace-lease` |

---

## Quickstart (Multi-Shard `tracing` → Arrow + Live Metrics)

```rust
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingLayer};
use trace_clock_rdtsc::RdtscClock;
use trace_driver::{ParkedWake, ShardedDriver};
use trace_lease::{Config, FanOut, ShardedPool};
use trace_metrics::MetricsProcessor;
use tracing_subscriber::prelude::*;

// 1. Create a 4-shard growable pool (8 -> 32 blocks x 2,048 slots + 64 KiB spill ring per block)
let (pool, readers) = ShardedPool::new(4, Config::growable(8, 32, 2048, 64 * 1024));

// 2. Attach a zero-schema tracing Layer using calibrated hardware TSC ticks
let clock = RdtscClock::new();
let _cal = clock.calibration(); // pass to downstream processors for deferred ticks -> ns
let layer = TracingLayer::sharded(pool, clock, DeliveryPolicy::Authoritative, false);
let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));

// 3. Spawn 4 parallel OS consumer threads fanning out each slice into Arrow + Metrics
let known = [
    KnownKey::u64("worker"),
    KnownKey::u64("length"),
    KnownKey::bool("ok"),
    KnownKey::dict_str("route"),
];
let driver = ShardedDriver::spawn(
    readers,
    |_shard| FanOut {
        first: ArrowProcessor::new(&known, 4096, |batch| {
            // Hand `RecordBatch` to Lance MemWAL, Parquet, Arrow Flight, DataFusion, etc.
            let _ = batch.num_rows();
        }),
        second: MetricsProcessor::new("length", Some("ok")),
    },
    ParkedWake::default(),
    512,
);

// 4. Emit normal tracing spans & events; unrecognized keys route cleanly to `extra` symbols
let span = tracing::info_span!("http_req", worker = 3_u64, route = "/v1/items", custom = "tag");
tracing::info!(parent: &span, ok = true, length = 128_u64);
drop(span);

// 5. Parallel finite-cut flush across all 4 shards, then sealed graceful shutdown
let _flushed = driver.flush_all();
let _processors = driver.shutdown_all();
```

---

## Measured Performance (AMD Ryzen 7 5800X, 8C/16T, Release)

| Workload | Result | Notes & Source |
|---|---|---|
| Raw 16T `rtrb` lease (`64×1024`, 64 B, 100% safe) | **269–679 M rows/s** | `10.6–15.0 ns` emit / `1.5–3.7 ns` read ([`tls-lease`](experiments/tls-lease/README.md)) |
| 16T direct non-`tracing` emitter + `RdtscClock` | **194.1 M rows/s** | `10.1 ns` `rdtsc` vs `28.1 ns` `InstantClock` (+39% throughput; [`bench_clock`](crates/clock-rdtsc/examples/bench_clock.rs)) |
| Deferred batch ticks → ns (`convert_in_place_mono_ns`) | **1,325 M ts/s** | `0.755 ns/timestamp` auto-vectorized fixed-point `u128` (`shift = 32`) |
| 16T `tracing` → `MetricsProcessor` (`Plan::Skip`) | **26.9 M rows/s** | `31.4 ns` proc vs `31.7 ns` no-op drain ([`tls-arrow`](experiments/tls-arrow/README.md)) |
| 16T direct → **4 parallel Arrow `RecordBatch` shards** | **83.3 M rows/s** | 3.19× scaling over 1 shard (`26.1 M/s`, 4,096 rows/batch; [`tls-capture-driver`](experiments/tls-capture-driver/README.md)) |
| String-heavy `tracing` (2 strings/row) paired `rtrb<u8>` → Arrow | **160.2 ns/row** emit | 0 heap allocs per string event vs `182.3 ns` heap `Box` control |
| Sparse idle wake latency (`ParkedWake` CV) | **3.8 µs p50 / 5.5 µs p95** | ~0% idle CPU, 0 syscalls under load |

---

## Build, Test & Benchmark

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --release
cargo run --release -p trace-clock-rdtsc --example bench_clock
```

---

## Architecture Docs & Experimental Evidence

- **Guides & Synthesis**
  - [`experiments/PERF.md`](experiments/PERF.md) — Per-event cost anatomy, source-level Tracy (`wolfpld/tracy`) comparison, cache-line & false-sharing physics, and known-key Arrow symbol encoding.
  - [`experiments/DRIVER.md`](experiments/DRIVER.md) — Spill-space trade-offs (paired `rtrb<u8>` vs. `Box` vs. size-classed pools vs. `Allocator`), dual delivery contracts, `ParkedWake`, finite `Cut` flush barriers, and multi-shard consumer scaling.
  - [`experiments/README.md`](experiments/README.md) — Complete index of every standalone experiment (`tls-batch`, `tls-stop-slot`, `tls-grants`, `tls-lease`, `tls-arrow`, `tls-capture-driver`, and historical Lance MemWAL/reader trials).
- **Upcoming Sink & Clock Proposals**
  - [`design/sinks/lance0.md`](design/sinks/lance0.md) — Optional `crates/lance` (`trace-lance`) per-shard Lance 14.0.3 MemWAL sink, durability states, archive owner, and cold-to-hot resume bookmarks.
  - [`design/sinks/otlp0.md`](design/sinks/otlp0.md) — `crates/otlp` (`trace-otlp`) zero-alloc `OtlpCallsitePlan` protobuf encoder for OTLP Traces, Logs, and Metrics over OTLP/HTTP.
  - [`design/clocks/rdtsc0.md`](design/clocks/rdtsc0.md) — Hardware counter selection, calibration math, VM-trap guards, and deferred conversion design implemented in `crates/clock-rdtsc`.
