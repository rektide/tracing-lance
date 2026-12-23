---
type: Experiment
title: Paired rtrb<u8> spill, pluggable clocks, direct emitters, ParkedWake driver, finite cut(), and multi-shard Arrow
description: Option 2 probing crate verifying zero-alloc paired rtrb<u8> spill, Instant/Wall/No clocks, direct non-tracing emitters, FixedPoll/AdaptiveBackoff/ParkedWake OS drivers, finite cut() flush under load, dual delivery contracts, and 1/2/4-shard parallel Arrow consumers.
resource: /experiments/tls-capture-driver/README.md
status: experimental
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-13 }
sources:
  - { resource: /experiments/tls-capture-driver/src/clock.rs, title: Pluggable Clock trait (NoClock, InstantClock, WallClock) }
  - { resource: /experiments/tls-capture-driver/src/event.rs, title: 64-byte Copy EventSlot<S> with SiteDescriptor for both tracing::Metadata and DirectSite }
  - { resource: /experiments/tls-capture-driver/src/pool.rs, title: Paired (rtrb<EventSlot>, rtrb<u8>) growable pool, try_emit vs emit_blocking, reader_parked CV, and finite Cut }
  - { resource: /experiments/tls-capture-driver/src/driver.rs, title: Pluggable WaitStrategy (FixedPoll, AdaptiveBackoff, ParkedWake) and DriverHandle }
  - { resource: /experiments/tls-capture-driver/src/arrow.rs, title: Zero-copy ArrowSpillProcessor decoding paired rtrb<u8> slices directly into RecordBatches }
  - { resource: /experiments/tls-capture-driver/src/tests.rs, title: Spill wrap-around, dual delivery, ParkedWake + finite cut under load, and 4-shard Arrow tests }
  - { resource: /experiments/tls-capture-driver/examples/bench.rs, title: Direct emitter, clock, paired spill vs heap box, sparse wake latency, and multi-shard Arrow benchmarks }
  - { resource: /experiments/DRIVER.md, title: Synthesized driver, lifecycle, spill space, and delivery contract guide }
---

# Capture, Paired Spill & Driver Probes (`tls-capture-driver`)

Standalone `#![forbid(unsafe_code)]` experiment probing the remaining open questions before graduating to production crates (see [`DRIVER.md`](../DRIVER.md) for the full design rationale):

- **Zero-alloc paired `rtrb<u8>` spill** (no `rkyv`, no framing markers, no `rtrb` fork): each leased block pairs `rtrb<EventSlot>` with `rtrb<u8>`; `EventSlot` is now **`Copy` (exact 64 bytes, zero `Drop`)** with a 64-bit timestamp and `spill_bytes: u16`.
- **Originating thread for free:** `stamp` packs `(thread_idx: u16 << 48) | ordinal: u48`, so `origin_thread` is decoded directly from `related >> 48` on cross-thread spans with zero coordination.
- **Pluggable clocks & dual front-ends:** `Clock` trait (`NoClock`, `InstantClock`, `WallClock`) feeding both `TracingCapture` (`tracing_subscriber::Layer`) and a direct non-`tracing` `DirectSite` emitter through the exact same `SiteDescriptor` + `ArrowSpillProcessor`.
- **Dual delivery contracts:** `Pool::try_emit` (observability drop) and `Pool::emit_blocking` (authoritative credit-condvar wait) on the exact same growable `boxcar::Vec` pool.
- **Composable OS-thread driver:** `FixedPoll`, `AdaptiveBackoff`, and `ParkedWake` (`reader_parked` futex-backed Condvar) with finite `cut()` flush barriers and `try_seal()` shutdown.

---

## Results

Ryzen 7 5800X (16 logical CPUs), Rust 1.102.0-nightly, release, unpinned:

### 1. Direct non-`tracing` emitter & pluggable clock cost (16T × 200K = 3.2M rows, lossless)

| Variant | M rows/s | Emit ns/row |
|---|---:|---:|
| Direct emitter + `NoClock` | **280.77** | **31.0** |
| Direct emitter + `InstantClock` | **162.04** | **64.3** |
| Direct emitter + `WallClock` | **166.66** | **64.7** |

### 2. String-heavy `tracing` events: Paired `rtrb<u8>` spill vs. Heap `Box` (16T × 60K = 960K rows, 2 scalars + 2 strings/event)

| Variant | M rows/s | Emit ns/row |
|---|---:|---:|
| **Paired `rtrb<u8>` (0 allocs) → Arrow (`StringDictionary`)** | **10.50** | **160.2** |
| Heap `Box<Vec<u8>>` control → Noop | 65.88 | 182.3 |

Paired `rtrb<u8>` cut emitter CPU by **~22 ns/row** vs. heap boxing while feeding a live Arrow `RecordBatch` builder decoding two dictionary string columns per row with zero per-string `malloc`/`free`.

### 3. Driver sparse idle wake latency (1 row emitted after 3 ms idle, 40 trials)

| Strategy | p50 wake latency | p95 wake latency |
|---|---:|---:|
| `FixedPoll(1ms)` | 104.5 µs | 108.6 µs |
| `AdaptiveBackoff(250us)` | 276.1 µs | 299.3 µs |
| **`ParkedWake` (`reader_parked` CV)** | **3.8 µs** | **5.5 µs** |

### 4. Multi-shard parallel Arrow consumers (16 direct emitters → `K` OS Arrow threads, 3.2M rows, 4,096 rows/batch)

| Topology | M rows/s | Emit ns/row | Scaling |
|---|---:|---:|---:|
| 1 Arrow shard | 26.14 | 65.7 | 1.00× |
| 2 Arrow shards | **50.09** | 50.7 | **1.92×** |
| **4 Arrow shards** | **83.32** | **51.4** | **3.19×** |

---

## Verified tests

[`src/tests.rs`](src/tests.rs) verifies:
- `paired_rtrb_spill_roundtrip_including_wrap_and_origin_thread`: Deliberately tiny 128-byte paired `rtrb<u8>` ring forcing wrap-around and block spill across 20 string-heavy `tracing` events, checking every decoded Arrow `DictionaryArray` string verbatim.
- `dual_delivery_try_emit_drops_while_emit_blocking_waits_for_credit`: Verifies `try_emit` immediately returns `Err(Refusal::NoGrant)` when full while `emit_blocking` blocks cleanly until the reader retires a block and delivers 100% lossless.
- `parked_wake_and_finite_cut_under_continuous_traffic`: Parks the driver, verifies sub-50ms flush of a single sparse row, then hammers the pool from 4 continuous writer threads while `driver.flush()` terminates promptly via finite `cut()`.
- `multi_shard_four_arrow_consumers_exact_conservation`: 16 writers across 4 parallel OS Arrow shard drivers asserting exact row conservation through `shutdown()`.

## Reproduce

```sh
cargo clippy --all-targets --offline --manifest-path experiments/tls-capture-driver/Cargo.toml -- -D warnings
cargo test --release --offline --manifest-path experiments/tls-capture-driver/Cargo.toml
cargo run --release --offline --manifest-path experiments/tls-capture-driver/Cargo.toml --example bench
```
