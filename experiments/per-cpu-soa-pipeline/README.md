# Wave 2 Experiment 2: Per-CPU Direct SoA Micro-Tile Pipeline

End-to-end synthesis of Wave 1's winning axes proving that **real, unmodified `tracing::info_span!` / `tracing::info!` macros** (with both known-key typed fields AND arbitrary unknown/dynamic fields) affix cleanly onto **Per-CPU Direct SoA Micro-Tiles → Zero-Copy Arrow `RecordBatch` → Circular `FlightRecorder`** with zero architectural blockers.

## Architecture Summary

1. **Per-CPU Direct SoA Micro-Tile Fabric (`src/soa_pool.rs`)**:
   - Pre-allocates `P` (`num_logical_cpus() = 16`) cache-line-isolated (`#[repr(align(128))]`) per-CPU active tile slots holding `TryLock<Option<Box<SoaTileData>>>`.
   - Each emit routes in ~0.5 ns via glibc `rseq.cpu_id` (`src/cpu_probe.rs`, fallback `sched_getcpu`) to CPU `c`'s active `N = 1024` 64B-aligned SoA micro-tile.
   - Brief home-slot spin before neighbor probing prevents cross-CPU steal convoys on brief CFS thread migrations while guaranteeing zero deadlocks (tile rotation and backpressure waits always happen outside `TryLock`).
   - Strictly $O(\text{CPUs})$ active tiles (`<= P`), eliminating parked-thread stranding even with 240+ sleeping threads.
   - **Compile-once `CallsitePlan` + 1-pass dynamic `extra` JSON**: each `&'static Metadata` is compiled once into `FieldTarget::{Status, LatencyUs, Ok, Route, User, Extra(&'static str)}` cached in a zero-atomic TLS MRU cache. Known fields write directly into 64B-aligned columnar arrays (`u64`, bit-packed Arrow `bool`, `StringCol` `i32` offsets + contiguous UTF-8 bytes); unknown/dynamic fields append 1-pass as valid JSON straight into the tile's `extra` `StringCol` with zero `SPILL_SCRATCH` double-copy and zero heap allocs per event.
   - **Zero-Copy Arrow `RecordBatch` Lifecycle**: sealing scales `timestamps[..len]` in place via `ClockCalibration::convert_in_place_mono_ns`, freezes `Box<SoaTileData>` inside `Arc<TileGuard>`, and builds Arrow buffers via `Buffer::from_custom_allocation` (`src/zero_copy.rs`). When the final Arrow `Buffer`/`Array`/`RecordBatch` drops, `TileGuard::drop` resets and returns the tile to the free recycler.

2. **All Three Front-Ends Affixed to One `SoaTilePool` (`src/frontends.rs`)**:
   - **Front-End A — `SoaTracingSubscriber`**: zero-`Registry` `tracing::Subscriber` encoding 64-bit stamps directly into `tracing::Id`, TLS span stack, cold clone refcount table.
   - **Front-End B — `SoaTracingLayer`**: `tracing_subscriber::Layer` composing cleanly inside `tracing_subscriber::registry().with(...)` alongside any `LookupSpan` layer.
   - **Front-End C — `SoaWeaveSpan` + Direct Typed Emitters**: 16-byte stack-only native span + direct typed emitters (ceiling reference).

3. **Zero-Copy SoA Circular `FlightRecorder` (`src/flight_recorder.rs`)**:
   - **Tier 1 (steady state)**: scans contiguous `&tile.levels[..len]` and `&tile.col_latency_us[..len]` directly in place to update live counts & 32-bucket log2 latency histogram, retaining a bounded circular window of `W` trailing tiles and recycling older healthy tiles with **0 Arrow `RecordBatch`es and 0 `Arc<TileGuard>` allocations**.
   - **Tier 2 (anomaly trigger)**: on `level >= ERROR`, `latency_us > threshold`, or manual trigger, materializes the trailing `W` pre-error tiles + trigger tile + post-trigger tail zero-copy into Arrow `RecordBatch`es.

4. **Strict `unsafe` Isolation (`#![deny(unsafe_code)]`)**:
   - Entire crate, tests, and benchmarks compile under `#![deny(unsafe_code)]`.
   - `unsafe` is isolated solely inside `src/cpu_probe.rs` (glibc `%fs:0 + __rseq_offset` volatile load) and `src/zero_copy.rs` (`Buffer::from_custom_allocation` over `Arc<TileGuard>`).

---

## Reproduction Commands

```sh
# Lint (0 warnings)
cargo clippy --manifest-path experiments/per-cpu-soa-pipeline/Cargo.toml --all-targets --offline -- -D warnings

# Integration test suite (6/6 passing in 0.06s)
cargo test --manifest-path experiments/per-cpu-soa-pipeline/Cargo.toml --release --offline

# Full idle-CPU release benchmarks
cargo run --manifest-path experiments/per-cpu-soa-pipeline/Cargo.toml --release --offline --example bench
```

---

## Test Verification (`cargo test --release --offline`)

All 6 integration tests pass (`0.06s` total):
- `tracing_subscriber_known_and_unknown_fields_end_to_end`: unmodified nested `tracing::info_span!` + `tracing::info!` + `span.record` with known (`status`, `latency_us`, `ok`, `route`, `user`) and unknown (`region`, `retries`, `msg`, `?CustomErr`) fields → verified exact Arrow columns, null bitmaps, `extra` JSON, and parent `related` stamps.
- `tracing_layer_with_registry_composition`: `tracing_subscriber::registry().with(CountingLayer).with(SoaTracingLayer)` → verified multi-layer composition and identical Arrow output.
- `per_cpu_256_parked_threads_zero_stranding`: 240 parked threads emit 1 `tracing::info!` and sleep indefinitely + 16 active threads emit 1.6M `tracing::info!` events → verified 100% lossless recovery (`1,600,240` exact rows) while all 240 remain parked, strictly `<= P = 16` active slots and `<= 48` total tiles.
- `soa_flight_recorder_zero_copy_pre_error_recovery`: 50,000 healthy `tracing::trace!` events (0 Arrow batches, 0 `Arc<TileGuard>`s) + 1 `tracing::error!` + 200 post-error events → verified full trailing pre-error window recovery in zero-copy Arrow `RecordBatch`es and immediate tile recycling upon drop.
- `soa_tile_arc_lifecycle_safety`: verified holding a single cloned Arrow `ArrayRef` pins `TileGuard` (`in_flight_batches == 1`, `recycled_tiles == 0`) after dropping the `RecordBatch`, and dropping the final `ArrayRef` immediately recycles the tile.
- `soa_weave_span_and_flight_recorder_background_consumer`: verified 16B `SoaWeaveSpan` + `emit_direct_mixed` end-to-end with background `SoaFlightRecorder`.

---

## Idle-CPU Benchmark Results

**Environment:** AMD Ryzen 7 5800X (16 logical CPUs), Linux 7.3.0 x86_64, GLIBC 2.43 (`rseq active=true, size=33, offset=-2176`), `rustc 1.102.0-nightly`, `clock=X86Rdtsc`.

### Bench 1: End-to-End `tracing` Front-Ends → Zero-Copy Arrow (1 Arrow Core)

*`ns/req*` = per-thread producer wall time / request; `ns/row` = E2E wall time / total rows. `tracing` emits 5 rows/req (`Open`, `Enter`, `Event`, `Exit`, `Close`); `SoaWeaveSpan` emits 3 rows/req (`Open`, `Event`, `Close`).*

#### Workload 1A: Known-Key HTTP Trace (span + event)

| Pipeline | Thr | Mreq/s | Mrow/s | ns/req* | ns/row | Batch | Retry |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline (`Registry + TracingLayer + Pool + Arrow`) | 1T | 2.07 | 10.35 | 481.0 | 96.6 | 733 | 0 |
| `SoaTracingLayer + Registry -> Per-CPU SoA` | 1T | 2.28 | 11.42 | 437.5 | 87.6 | 734 | 0 |
| `SoaTracingSubscriber (zero-Reg) -> Per-CPU SoA` | 1T | 3.49 | 17.44 | 286.1 | 57.3 | 737 | 0 |
| `SoaWeaveSpan (native 16B) -> Per-CPU SoA` | 1T | 9.05 | 27.16 | 110.2 | 36.8 | 441 | 0 |
| Baseline (`Registry + TracingLayer + Pool + Arrow`) | 16T | 2.38 | 11.92 | 6374.7 | 83.9 | 4688 | 0 |
| `SoaTracingLayer + Registry -> Per-CPU SoA` | 16T | 7.92 | 39.59 | 2018.9 | 25.3 | 4750 | 109639 |
| `SoaTracingSubscriber (zero-Reg) -> Per-CPU SoA` | 16T | 9.81 | 49.04 | 1629.3 | 20.4 | 4813 | 58580 |
| `SoaWeaveSpan (native 16B) -> Per-CPU SoA` | 16T | 41.37 | 124.10 | 385.3 | 8.1 | 2940 | 9101 |

#### Workload 1B: Mixed Known + Dynamic Unknown Fields (span + event)

| Pipeline | Thr | Mreq/s | Mrow/s | ns/req* | ns/row | Batch | Retry |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline (`Registry + TracingLayer + Pool + Arrow`) | 1T | 1.69 | 8.43 | 507.5 | 118.7 | 733 | 0 |
| `SoaTracingLayer + Registry -> Per-CPU SoA` | 1T | 1.72 | 8.61 | 580.6 | 116.2 | 734 | 0 |
| `SoaTracingSubscriber (zero-Reg) -> Per-CPU SoA` | 1T | 2.63 | 13.17 | 379.2 | 75.9 | 735 | 0 |
| `SoaWeaveSpan (native 16B) -> Per-CPU SoA` | 1T | 5.02 | 15.07 | 198.8 | 66.4 | 440 | 0 |
| Baseline (`Registry + TracingLayer + Pool + Arrow`) | 16T | 1.62 | 8.12 | 9353.4 | 123.1 | 4688 | 0 |
| `SoaTracingLayer + Registry -> Per-CPU SoA` | 16T | 7.63 | 38.15 | 2094.7 | 26.2 | 4741 | 74870 |
| `SoaTracingSubscriber (zero-Reg) -> Per-CPU SoA` | 16T | 9.22 | 46.08 | 1734.0 | 21.7 | 4895 | 141787 |
| `SoaWeaveSpan (native 16B) -> Per-CPU SoA` | 16T | 27.32 | 81.97 | 582.2 | 12.2 | 3040 | 4146 |

**Takeaway:** On 16T → 1 Arrow core with unmodified `tracing` macros, Per-CPU Direct SoA delivers **3.3×–4.7×** higher E2E throughput even *with* `tracing_subscriber::Registry` (`SoaTracingLayer`), **4.1×–5.7×** with zero-`Registry` `SoaTracingSubscriber` (`46.1–49.0 Mrow/s`), and **10×–17×** (`82.0–124.1 Mrow/s`) with native 16B `SoaWeaveSpan`.

---

### Bench 2: Burst vs 256T Parked-Stranding vs Sparse L1-Cold Cache-Line Trade-off

#### 2(i) 16T Tight Burst (1.6M `tracing::info!` HTTP events, 1 Arrow Core)

| Architecture | Emit ns | E2E M/s | Mem (MiB) | Retries |
| --- | ---: | ---: | ---: | ---: |
| AoS (`Registry + TracingLayer + LeasePool`) | 1576.6 | 8.59 | 48.00 | 0 |
| Per-CPU SoA (`Registry + SoaTracingLayer`) | 221.6 | 71.86 | 26.07 | 30532 |
| Per-CPU SoA (`SoaTracingSubscriber` zero-Reg) | 223.6 | 71.19 | 26.07 | 35421 |

#### 2(ii) 256T Parked-Stranding (240 parked + 16 active = 1,600,240 `tracing::info!`)

| Architecture | Blocks/Tiles | Mem (MiB) | Rows Out | E2E M/s | Lossless |
| --- | ---: | ---: | ---: | ---: | :---: |
| AoS `LeasePool` (age-recall, 320 max) | 320 blks | 60.00 | 1,600,240 | 8.09 | YES |
| Per-CPU SoA ($O(P=16)$ active, 48 max) | 16/48 tls | 8.69 | 1,600,240 | 56.74 | YES |

*Per-CPU SoA uses **6.9× less memory** (`8.69 MiB` vs `60.00 MiB`) and runs **7.0× faster** (`56.74` vs `8.09 Mrow/s`) with strictly `<= P = 16` active tiles and 100% lossless recovery while all 240 parked threads remain asleep.*

#### 2(iii) Sparse Emitters with L1D-Evicting Work Between Every `tracing::info!` (`options0` §3B test)

A 64 KiB stride-64B read-modify-write sweep evicts all 32 KiB of Zen 3 L1D cache before **every** emit. Emit latency is measured directly with serialized `lfence; rdtsc` bracketing each emit (minus calibrated `20 ns` empty bracket overhead), immune to turbo-boost drift.

**~500 ns L1-thrash between emits** (`rounds=567`, `work=456 ns/iter`, `N=50,000`):

| Emitter + Backend (L1D-cold on every emit) | Mean ns | p50 ns | p99 ns |
| --- | ---: | ---: | ---: |
| AoS (`Registry + TracingLayer`) [HTTP 5-field] | 152.6 | 140 | 330 |
| AoS (`Registry + TracingLayer`) [Scalar 3-fld] | 108.7 | 90 | 210 |
| SoA (`Registry + SoaTracingLayer`) [HTTP 5-fld] | 113.0 | 100 | 200 |
| SoA (`SoaTracingSubscriber` zero-Reg) [HTTP] | 91.8 | 80 | 160 |
| SoA (`SoaTracingSubscriber` zero-Reg) [Scalar] | 72.1 | 70 | 110 |
| SoA (`Direct emit_direct_scalar`) [Scalar] | 32.9 | 30 | 70 |

**~5 µs L1-thrash between emits** (`rounds=5498`, `work=5363 ns/iter`, `N=20,000`):

| Emitter + Backend (L1D-cold on every emit) | Mean ns | p50 ns | p99 ns |
| --- | ---: | ---: | ---: |
| AoS (`Registry + TracingLayer`) [HTTP 5-field] | 125.4 | 110 | 300 |
| AoS (`Registry + TracingLayer`) [Scalar 3-fld] | 98.2 | 70 | 250 |
| SoA (`Registry + SoaTracingLayer`) [HTTP 5-fld] | 103.2 | 90 | 270 |
| SoA (`SoaTracingSubscriber` zero-Reg) [HTTP] | 109.5 | 80 | 330 |
| SoA (`SoaTracingSubscriber` zero-Reg) [Scalar] | 81.0 | 70 | 230 |
| SoA (`Direct emit_direct_scalar`) [Scalar] | 35.9 | 30 | 120 |

**Honest Verdict on `options0` §3B:** Even when every emit starts with a completely evicted 32 KiB L1D cache, Per-CPU SoA **still beats** AoS `EventSlot + rtrb` on both HTTP 5-field (`103–113 ns` vs `125–153 ns` with `Registry`; `92–110 ns` zero-`Registry`) and Scalar 3-field (`72–81 ns` vs `98–109 ns`, and `33–36 ns` direct). On Zen 3, private 512 KiB L2 + OoO store-buffer MLP hides touching ~6 SoA column lines, whereas AoS still touches ~5 lines (`TLS_CURSOR`, `SPILL_SCRATCH`, `TryLock`, `rtrb<EventSlot>`, `rtrb<u8>`) AND pays for double-copying string spills.

---

### Bench 3: SoA Zero-Copy Continuous Arrow vs SoA `FlightRecorder`

#### 16T `SoaTracingSubscriber` → 1 Consumer Core (4,096,000 `tracing::trace!`/`error!` events, `W=8` pre-window, `post=1`)

| Consumer Mode | E2E M/s | Batches | Mat. Rows | Triggers | Mem (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Continuous Zero-Copy Arrow (100%) | 84.96 | 4,171 | 4,096,000 | — | 26.07 |
| `SoaFlightRecorder` (0.0% error triggers) | 101.22 | 0 | 0 | 0 | 26.07 |
| `SoaFlightRecorder` (0.1% tile triggers) | 83.40 | 18 | 17,409 | 3 | 26.07 |
| `SoaFlightRecorder` (1.0% tile triggers) | 99.47 | 329 | 330,758 | 39 | 26.07 |

#### Pure 1-Core Consumer Ceiling (4,000 pre-sealed tiles = 4,096,000 rows, zero producer overhead)

| Consumer Mode (1 Core, Pre-Sealed Tiles) | Mrow/s | ns/row | Batches | Mat. Rows |
| --- | ---: | ---: | ---: | ---: |
| Continuous Zero-Copy Arrow (100%) | 258.22 | 3.87 | 4,000 | 4,096,000 |
| `SoaFlightRecorder` (0.0% triggers) | 299.53 | 3.34 | 0 | 0 |
| `SoaFlightRecorder` (0.1% tile triggers) | 288.62 | 3.46 | 30 | 30,720 |
| `SoaFlightRecorder` (1.0% tile triggers) | 218.47 | 4.58 | 390 | 399,360 |

**Takeaway:** A single consumer core converts sealed SoA tiles into **100% zero-copy Arrow `RecordBatch`es at `258.2 Mrow/s` (`3.87 ns/row`)**, and drives the Tier-1/Tier-2 `SoaFlightRecorder` at **`299.5 Mrow/s` (`3.34 ns/row`, 0 Arrow batches in steady state)** — sustaining **85–101 Mrow/s** end-to-end from 16 unmodified `tracing` producer threads into 1 consumer core in **26.07 MiB** total RAM.
