# tracing-lance — Multi-Core Cache-Respecting Collection Framework

A modular, `#![forbid(unsafe_code)]` Rust workspace for **low-contention, cache-respecting multi-core event & `tracing` collection**, designed to feed many pluggable downstream processors (Arrow `RecordBatch`es, Lance MemWAL, Parquet, OTLP, live metrics, flight recorders) from both `tracing` and direct non-`tracing` emitters.

## Architecture

```text
  [tracing::Layer (trace-capture)]     [DirectSite emitters (trace-event)]
                 │                                       │
                 └────────── 64 B Copy EventSlot ────────┘
                             + paired rtrb<u8> spill
                                       │
                                       ▼
          [trace-lease: Growable boxcar::Vec Leasing Service over rtrb]
           - Cache-isolated TryLock (zero false sharing)
           - Per-Cursor strict FIFO ordering across spills & thread moves
           - Emitter-pressure + reader-age partial reclamation (parked threads)
           - Dual delivery: try_emit (observability) & emit_blocking (event sourcing)
                                       │
                                       ▼
          [trace-driver: Composable OS-Thread Driver / ShardedDriver]
           - WaitStrategy: FixedPoll | AdaptiveBackoff | ParkedWake (~3.8 µs wake)
           - Finite cut() flush barriers & try_seal() graceful shutdown
                                       │  zero-copy &[EventSlot] + &[u8] slices
                                       ▼
           [Pluggable Processors — Lazy per-&'static CallsitePlan]
            ├── trace-arrow    (callsite dict + known-key columns + extra symbols -> RecordBatch)
            ├── trace-metrics  (Plan::Skip zero-alloc in-place aggregation)
            └── your sink      (Lance MemWAL, Parquet, Arrow Flight, OTLP, ...)
```

## Workspace Crates

| Crate | Path | Responsibility | Key dependencies |
|---|---|---|---|
| **`trace-lease`** | [`crates/lease`](crates/lease/src/lib.rs) | Generic growable `boxcar::Vec` leasing service over paired `(rtrb<T>, rtrb<u8>)` blocks, `Cursor`, `Cut`, `Processor`, `FanOut`, `ShardedPool`. | `rtrb`, `try-lock`, `boxcar` |
| **`trace-event`** | [`crates/event`](crates/event/src/lib.rs) | Exact 64 B `Copy` `EventSlot<S>`, `SiteDescriptor`, pluggable `Clock` (`NoClock`, `InstantClock`, `WallClock`) & `ClockCalibration`, paired spill codec, and zero-`Registry` `DirectSite`. | `trace-lease` |
| **`trace-clock-rdtsc`** | [`crates/clock-rdtsc`](crates/clock-rdtsc/src/lib.rs) | Calibrated hardware-counter clocks (`RdtscClock`, `StrictRdtscClock`, `FastHwClock`, `CalibratedRdtscClock`) for x86-64 `RDTSC` / AArch64 `CNTVCT_EL0` with VM-trap guard, automatic `InstantClock` fallback, and isolated `mod arch` `unsafe` boundary. | `trace-event` |
| **`trace-driver`** | [`crates/driver`](crates/driver/src/lib.rs) | Dedicated OS-thread `DriverHandle` & `ShardedDriver`, pluggable `WaitStrategy` (`FixedPoll`, `AdaptiveBackoff`, `ParkedWake`), finite `flush()`, `shutdown()`. | `trace-lease` |
| **`trace-capture`** | [`crates/capture`](crates/capture/src/lib.rs) | Zero-schema, zero-alloc `tracing_subscriber::Layer` (`TracingLayer::single` / `::sharded`) with `Observability` and `Authoritative` delivery policies. | `trace-event`, `trace-lease`, `tracing` |
| **`trace-metrics`** | [`crates/metrics`](crates/metrics/src/lib.rs) | Zero-alloc `Plan::Skip` metrics processor running directly on `&[EventSlot<S>]`. | `trace-event`, `trace-lease` |
| **`trace-arrow`** | [`crates/arrow`](crates/arrow/src/lib.rs) | Lazy-`CallsitePlan` Arrow `RecordBatch` processor: callsite dictionary, known-key typed columns, and symbol-encoded `extra` fallback. | `arrow-array`, `arrow-schema`, `trace-event`, `trace-lease` |

## Verify & Test

```sh
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --release
```

## Design Evidence & Benchmarks

All experimental baselines, silicon measurements, and design guides live in [`experiments/`](experiments/README.md):

- **[`experiments/PERF.md`](experiments/PERF.md)** — Per-event cost anatomy, Tracy (`wolfpld/tracy`) architectural comparison, cache-line lessons, and zero-copy Arrow/symbol encoding notes.
- **[`experiments/DRIVER.md`](experiments/DRIVER.md)** — Spill-space comparison (paired `rtrb<u8>` vs. `Box` vs. size-classed pools vs. Rust `Allocator`), dual delivery contracts, `ParkedWake` futex waking, finite `cut()` flush barriers, and multi-shard Arrow scaling (**83.3 M Arrow rows/s** across 4 shards).
- **[`experiments/README.md`](experiments/README.md)** — Full index of every standalone experiment (`tls-batch`, `tls-stop-slot`, `tls-grants`, `tls-lease`, `tls-arrow`, `tls-capture-driver`, and historical Lance MemWAL/reader trials).
