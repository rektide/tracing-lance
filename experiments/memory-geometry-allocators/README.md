# Wave 1 Experiment 3: Memory Geometry & Allocators (`experiments/memory-geometry-allocators`)

Head-to-head benchmark and correctness harness comparing three ingestion-to-Arrow memory & wire geometries alongside Rust 1.101+ mainline `std::alloc::Allocator`, `bumpalo`, and global allocator choices (`glibc`, `mimalloc`, `tikv-jemallocator`) for `design/architecture/options0.gemini-4-carbon.md` (Axis 3A vs. Axis 3B).

## 1. Geometries Under Test

All three pipelines consume the exact same workloads (**A**: fieldless `Enter`/`Exit`/`Close` async poll storm; **B**: 2-scalar `status: u64`, `ok: bool`; **C**: 3-string HTTP `route`, `method`, `user_agent`) with `RdtscClock` hardware timestamps and deferred `ClockCalibration` conversion, producing equivalent Arrow `RecordBatch` outputs verified bit-for-bit in [`tests/equivalence.rs`](tests/equivalence.rs).

| Geometry | Implementation | Transport Layout | String Spill Path | Arrow Construction | `unsafe` Surface |
|---|---|---|---|---|---|
| **Baseline** | [`src/baseline.rs`](src/baseline.rs) | Paired `(rtrb<EventSlot<64B>>, rtrb<u8>)` via `trace-lease` + `trace-event` | 2 copies (`&str` → TLS `SPILL_SCRATCH` → `rtrb<u8>`) | AoS→SoA transpose via `trace-arrow::ArrowProcessor` | 0 LOC (`trace-*` is `#![forbid(unsafe_code)]`) |
| **Axis 3A: Unified Byte-Slab** | [`src/byte_slab.rs`](src/byte_slab.rs) | Leased 64 KiB `Box<[u8]>` slabs; **16B** compact poll frame (`4×` denser), **29B** scalar frame (`2.2×` denser) | **1 copy** directly into leased slab (zero `SPILL_SCRATCH`, single write cursor) | Linear `&[u8]` decode (`ByteSlabArrowDecoder`) into identical `ArrowProcessor` schema | **0 LOC** (100% safe `&mut [u8]` framing) |
| **Axis 3B: Direct SoA Micro-Tile** | [`src/soa_tile.rs`](src/soa_tile.rs) | `N = 1024`-row 64B-aligned SoA columns (`[u64; 1024]`, bit-packed bools/validity, `[i32; 1025]` offsets + contiguous UTF-8 arenas) | **1 copy** directly into Arrow-ready UTF-8 byte & `i32` offset buffers | **Zero-copy** `Buffer::from_custom_allocation` over `Arc<TileGuard>` + in-place `convert_in_place_mono_ns` | **~15 LOC** isolated in `soa_tile::zero_copy::slice_buffer` |

### Critical Safety Invariant (Axis 3B Zero-Copy Arrow Lifecycle)

1. While a producer writes a tile, it holds exclusive ownership of `Box<SoaTileData>` (no `Arc` exists yet).
2. On seal, the consumer converts `timestamps[..len]` in place via `&mut` while still exclusively owned, then freezes `Box<SoaTileData>` inside an immutable `Arc<TileGuard>`.
3. Every Arrow `Buffer` created via `Buffer::from_custom_allocation` retains an `Arc<dyn Allocation>` clone of `TileGuard`.
4. **No tile can ever return to `SoaTilePool` while any `RecordBatch`, cloned `Array`, or `Buffer` slice referencing it is alive.** Only when the final Arrow `Buffer` drops does `Arc<TileGuard>` reach strong count 0 and run `TileGuard::drop(&mut self)`, resetting and recycling the exclusively owned tile back to the pool.
5. Verified explicitly by `soa_tile_arc_lifecycle_safety_blocks_reuse_until_last_buffer_drops` in [`tests/equivalence.rs`](tests/equivalence.rs).

---

## 2. Rust 1.101+ `std::alloc::Allocator` Findings (`rustc 1.102.0-nightly`)

Empirically verified on `rustc 1.102.0-nightly (0d885462f 2026-12-07)` with `edition = "2024"`:

- **Zero `#![feature(...)]` gates required** for core allocator usage: `std::alloc::{Allocator, AllocError, Global}`, `Vec::new_in`, `Vec::with_capacity_in`, `Box::new_in`, and `Vec::into_boxed_slice` all compile cleanly on mainline without any feature attributes.
- Adding `#![feature(allocator_api)]` emits a `stable_features` compiler warning confirming partial stabilization since Rust `1.100.0` (remaining unstable extensions moved to `allocator_ext`).
- `bumpalo = { version = "=3.20.4", features = ["collections", "allocator_api"] }` seamlessly implements `std::alloc::Allocator` for `&bumpalo::Bump`, enabling standard `std::vec::Vec::new_in(&bump)` alongside `bumpalo::collections::Vec::new_in(&bump)`.
- [`src/alloc_probe.rs`](src/alloc_probe.rs) implements a reusable 64-byte-aligned bump-arena `SlabAlloc` (`unsafe impl Allocator for &SlabAlloc`) with zero-copy in-place `grow`, LIFO rewind, `Global` overflow fallback, and borrow-checked `reset(&mut self)`, and pits 6 string-staging strategies head-to-head:
  1. Fresh `Vec<u8>` (global allocator per event)
  2. Reused TLS-style `Vec<u8>` (`SPILL_SCRATCH` 2-copy baseline)
  3. `Vec::new_in(&SlabAlloc)` (Rust 1.101+ mainline `std::alloc::Allocator`)
  4. `Vec::new_in(&bumpalo::Bump)` (`std::vec::Vec` via `bumpalo`'s `Allocator` impl)
  5. `bumpalo::collections::Vec::new_in(&bump)`
  6. Unified `ByteSlab` single-pass direct write (zero staging, 1 copy)

---

## 3. Recorded Benchmark Results (Clean Sequential Idle-CPU Run)

Host: AMD Ryzen 7 5800X (16T), Linux 7.3.0 x86_64, `RdtscClock` (3.800 GHz), 16 emitters → 1 Arrow core, 200k events/thread (3.2M rows/iter, median of 3 iters), batch size `1024`.

### 3.1 End-to-End Multi-Threaded Ingestion → Arrow `RecordBatch` (16T → 1 Arrow Core)

| Workload | Geometry | Wire B/row | `glibc` E2E (Mrow/s) | `mimalloc` E2E (Mrow/s) | `jemalloc` E2E (Mrow/s) |
|---|---|---:|---:|---:|---:|
| **A: Async Poll** (0 fields) | Baseline `(EventSlot+rtrb)` | 64.0 | 15.32 | 16.86 | 14.71 |
| **A: Async Poll** (0 fields) | Axis 3A (64 KiB Byte-Slab) | **16.0 (4×)** | 23.66 | 24.45 | 24.04 |
| **A: Async Poll** (0 fields) | **Axis 3B (SoA Micro-Tile)** | 30.0 | **184.70 (12.1×)** | **188.49** | **205.38 (14.0×)** |
| **B: 2-Scalar** (`status, ok`) | Baseline `(EventSlot+rtrb)` | 64.0 | 14.63 | 14.22 | 14.45 |
| **B: 2-Scalar** (`status, ok`) | Axis 3A (64 KiB Byte-Slab) | 29.0 | 18.05 | 16.45 | 17.89 |
| **B: 2-Scalar** (`status, ok`) | **Axis 3B (SoA Micro-Tile)** | 38.4 | **205.62 (14.1×)** | **166.26** | **210.91 (14.6×)** |
| **C: 3-String HTTP** | Baseline `(EventSlot+rtrb)` | 133.2 | 7.54 | 6.38 | 7.69 |
| **C: 3-String HTTP** | Axis 3A (64 KiB Byte-Slab) | **86.2** | 8.32 | 8.20 | 8.92 |
| **C: 3-String HTTP** | **Axis 3B (SoA Micro-Tile)** | 99.6 | **98.02 (13.0×)** | **80.35** | **70.36** |

### 3.2 Isolated Single-Core Arrow `RecordBatch` Construction (400k rows)

| Workload | Consumer Path | `glibc` (Mrow/s · ns/row) | `mimalloc` (Mrow/s · ns/row) | `jemalloc` (Mrow/s · ns/row) |
|---|---|---:|---:|---:|
| **A: Async Poll** | Baseline `ArrowProcessor` | 12.08 (82.8 ns) | **14.97 (66.8 ns, +24%)** | 10.89 (91.8 ns) |
| **A: Async Poll** | Axis 3A `ByteSlabDecoder` | 22.94 (43.6 ns) | **25.60 (39.1 ns)** | 22.75 (44.0 ns) |
| **A: Async Poll** | **Axis 3B SoA Zero-Copy** | 202.46 (4.94 ns) | **205.83 (4.86 ns)** | 165.87 (6.03 ns) |
| **B: 2-Scalar** | Baseline `ArrowProcessor` | 11.24 (89.0 ns) | **14.54 (68.8 ns, +29%)** | 11.68 (85.6 ns) |
| **B: 2-Scalar** | Axis 3A `ByteSlabDecoder` | 25.01 (40.0 ns) | **25.49 (39.2 ns)** | 24.08 (41.5 ns) |
| **B: 2-Scalar** | **Axis 3B SoA Zero-Copy** | 192.15 (5.20 ns) | **221.81 (4.51 ns)** | 197.28 (5.07 ns) |
| **C: 3-String HTTP** | Baseline `ArrowProcessor` | 11.94 (83.8 ns) | **15.40 (64.9 ns, +29%)** | 12.64 (79.1 ns) |
| **C: 3-String HTTP** | Axis 3A `ByteSlabDecoder` | 8.29 (120.7 ns) | 8.86 (112.9 ns) | **9.04 (110.6 ns)** |
| **C: 3-String HTTP** | **Axis 3B SoA Zero-Copy** | **86.62 (11.54 ns)** | 83.09 (12.03 ns) | 74.31 (13.46 ns) |

### 3.3 Rust 1.101+ `std::alloc::Allocator` & `bumpalo` String-Staging Probe (500k Workload C events)

| Staging Strategy | `glibc` (ns/ev) | `mimalloc` (ns/ev) | `jemalloc` (ns/ev) | Notes |
|---|---:|---:|---:|---|
| 1. `Vec<u8>` fresh (Global alloc) | 28.48 | 30.04 | 28.60 | 1 malloc+free + 2 copies / event |
| 2. `Vec<u8>` reused (`SPILL_SCRATCH`) | 23.73 | 23.88 | 24.29 | 0 mallocs, 2 copies / event |
| 3. `Vec::new_in(&SlabAlloc)` [Rust 1.101+] | 23.62 | 24.09 | 24.67 | 0 fallbacks, custom `std::alloc::Allocator` |
| 4. `Vec::new_in(&bumpalo::Bump)` [Rust 1.101+] | 22.48 | 23.30 | 23.48 | `std::vec::Vec` via `bumpalo` `Allocator` |
| 5. `bumpalo::collections::Vec` | 86.44 | 88.42 | 90.44 | extra overhead on `into_bump_slice` |
| **6. `ByteSlab` 1-pass (zero staging)** | **11.22** | **11.32** | **11.92** | **2× faster than all allocator-staged paths** |

---

## 4. Exact Reproduction Commands

All commands work offline (`--offline`) from `experiments/memory-geometry-allocators/`:

```bash
cd experiments/memory-geometry-allocators

# 1. Lint (zero warnings, #![deny(unsafe_code)] at crate root)
cargo clippy --all-targets --offline -- -D warnings

# 2. Equivalence, SoA Arc lifecycle safety, 16-thread lossless, and Allocator tests
cargo test --release --offline

# 3. Build all 3 release allocator benchmark binaries
cargo build --release --offline --examples

# 4. Quick smoke check (< 1s each)
./target/release/examples/bench_glibc --suite smoke
./target/release/examples/bench_mimalloc --suite smoke
./target/release/examples/bench_jemalloc --suite smoke

# 5. Full sequential benchmark sweep (run one at a time on an idle machine!)
./target/release/examples/bench_glibc --suite all --threads 16 --events 200000 --iters 3
./target/release/examples/bench_mimalloc --suite all --threads 16 --events 200000 --iters 3
./target/release/examples/bench_jemalloc --suite all --threads 16 --events 200000 --iters 3
```

### CLI Options
- `--suite all|geometry|consumer|alloc|smoke` (default `all`)
- `--threads <N>` (producer threads, default `16`, `4` in `smoke`)
- `--events <N>` (events per producer thread, default `200000`, `10000` in `smoke`)
- `--workload all|a|b|c` (default `all`)
- `--iters <N>` (timed iterations, median reported, default `3`, `1` in `smoke`)
- `--batch-size <N>` (Arrow `RecordBatch` size, default `1024` matching `TILE_ROWS`)
