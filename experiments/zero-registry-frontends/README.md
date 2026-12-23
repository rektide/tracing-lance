# Zero-Registry Front-Ends & Allocator Impact (`experiments/zero-registry-frontends`)

Wave 1 Experiment 2 for `design/architecture/options0.gemini-4-carbon.md` (Axes **4A**, **4B**, **4C**) plus a direct falsification test of global allocators (**glibc malloc** vs. **`mimalloc`** vs. **`tikv-jemallocator`**) under the Ringweave architecture.

## Motivation

`experiments/PERF.md` established that **80–85%** of a real `tracing` span lifecycle (`130–250 ns` on 16 threads) is spent inside `tracing_subscriber::Registry` (`sharded-slab` slot allocation, per-span `RwLock`, `Box<Tracked>` extension alloc/free) and `dyn Visit` virtual dispatch—not inside `trace-lease` transport (`~8–10 ns`) or `RdtscClock` (`~4–6 ns`).

This crate isolates and measures two questions head-to-head in `#![forbid(unsafe_code)]` Rust:

1. **Do global allocators (`mimalloc`, `tikv-jemallocator`) still move the needle?**
   - Under `Registry + TracingLayer`, every span opens/closes a `Box<Tracked>` extension (1 heap alloc + 1 free per span), so allocator choice affects `Registry`.
   - Under zero-`Registry` front-ends (`RingweaveSubscriber` and `WeaveSpan`), the hot path performs **zero heap allocations**, making allocator choice irrelevant.
2. **How much latency disappears when we bypass `tracing_subscriber::Registry` (Axis 4B) and `tracing` itself (Axes 4A & 4C)?**

## Architecture

### Axis 4B — `RingweaveSubscriber` (`src/subscriber.rs`)
- Implements `tracing::Subscriber` directly—**no `tracing_subscriber::Registry`**, no `sharded-slab`, no per-span `RwLock`, no `Box<Tracked>`.
- Encodes `stamp = trace_event::next_stamp()` (always `>= 1`, `(thread_idx << 48) | ordinal`) directly into `tracing::Id::from_u64(stamp)`.
- Tracks active spans per thread in a fixed 64-entry inline TLS stack (with overflow fallback only past depth 64) plus a 16-entry TLS recent-span metadata cache so `Open`, `Enter`, `Record`, `Exit`, `Close`, and `current_span()` all resolve exact `&'static Metadata<'static>` with zero heap allocation.
- `Enter`, `Exit`, and `Close` bypass `SPILL_SCRATCH` and `SpillVisitor` via a dedicated 0-field fast path (`emit_empty`).
- **Cloned spans (`clone_span` / `try_close`)**: fast path checks `active_clones.load(Ordering::Acquire) == 0` (1 plain `mov` on x86-64, zero locks/RMWs for uncloned sync spans) and only touches a cold `Mutex<HashMap<u64, CloneEntry>>` refcount table when spans are actually cloned across tasks/threads.
- Supports `max_level` (`LevelFilter`) and an optional dynamic `AtomicU8` tap gate (`with_tap_gate`).

### Axes 4A & 4C — `WeaveSpan` + Direct Emitters + `TapSite` (`src/native.rs`)
- **`WeaveSpan` (Axis 4A)**: exact **16-byte** stack-only span handle (`stamp: u64`, `prev_parent: u64`; verified by compile-time `assert!(size_of::<WeaveSpan>() == 16)`). Automatically links nested parents via TLS `WEAVE_CURRENT_PARENT` and emits `Kind::Close` on `Drop`—zero heap allocs, zero `tracing` dispatch, zero `dyn Visit`.
- **Direct typed emitters**: emit `EventSlot<&'static DirectSite>` directly into `ShardedPool` using `RdtscClock`. Small string spills (`<= 256 B`) frame into a stack `[u8; 256]` buffer without touching TLS `RefCell<Vec<u8>>`.
- **`TapSite` (Axis 4C)**: wraps `DirectSite` + `enabled_mask: AtomicU8`. Dormant probes short-circuit on a single relaxed load before `RDTSC`, TLS access, or argument evaluation (`tap_event_2_lazy`, `WeaveSpan::open_tap_2`).

### Shared Benchmark Harness (`src/bench_harness.rs`)
Three allocator binaries share the exact same benchmark code:
- `examples/bench_glibc.rs` (default system glibc `malloc`)
- `examples/bench_mimalloc.rs` (`#[global_allocator] static GLOBAL: mimalloc::MiMalloc`)
- `examples/bench_jemalloc.rs` (`#[global_allocator] static GLOBAL: tikv_jemallocator::Jemalloc`)

By default, each binary spawns clean isolated worker subprocesses (`--worker`) via `std::env::current_exe()` so **every `tracing` variant runs under true `tracing::subscriber::set_global_default`** (avoiding scoped `Dispatch::new` `Arc` contention) and every native variant runs under `set_global_direct`.

All active benchmarks run against a 4-shard `ShardedPool` + `ShardedDriver` with `RdtscClock`, `DeliveryPolicy::Authoritative`, and `CountingProcessor`, asserting **0 drops**, exact row conservation, and exact spill byte conservation (`28 B/triple` on `spill`).

## Workloads

1. **`scalar`** (1T & 16T): `open(u64, bool)` + `event(u64, i64)` + `close` (`3 * N` rows/thread) across `Registry + TracingLayer`, `RingweaveSubscriber`, and `WeaveSpan`.
2. **`spill`** (1T & 16T): `open(route = "/v1/pay", status = 200)` + `event(user = "u_12345", msg = "ok")` + `close` (`3 * N` rows/thread, `28 B` spill/triple) across `Registry + TracingLayer`, `RingweaveSubscriber`, and `WeaveSpan`.
3. **`dormant`** (1T & 16T): disabled `Level::TRACE` site via `Registry + LevelFilter::INFO`, `RingweaveSubscriber(LevelFilter::INFO)`, and `TapSite(AtomicU8 = 0)` (`0` rows emitted).

## Recorded Benchmark Results (Clean Sequential Idle-CPU Run)

Host: AMD Ryzen 7 5800X (16T), Linux 7.3.0 x86_64, `RdtscClock`, 4-shard `ShardedDriver`, `0` drops across all runs.

| Workload | Front-End | Thr | `glibc` (M ops/s · ns/op) | `mimalloc` (M ops/s · ns/op) | `jemalloc` (M ops/s · ns/op) |
|---|---|---:|---:|---:|---:|
| `scalar` | `Registry + TracingLayer` | 1 | 8.09 (123.7 ns) | 6.73 (148.5 ns) | 7.26 (137.7 ns) |
| `scalar` | **`RingweaveSubscriber` (4B)** | 1 | **11.44 (87.4 ns)** | 9.53 (104.9 ns) | 11.12 (89.9 ns) |
| `scalar` | **`WeaveSpan` native (4A)** | 1 | **14.08 (71.0 ns)** | 13.54 (73.9 ns) | 13.83 (72.3 ns) |
| `scalar` | `Registry + TracingLayer` | 16 | 59.70 (219.4 ns) | 51.40 (257.1 ns) | 56.75 (206.3 ns) |
| `scalar` | **`RingweaveSubscriber` (4B)** | 16 | 90.29 (148.5 ns) | 75.15 (162.5 ns) | **93.40 (135.7 ns)** |
| `scalar` | **`WeaveSpan` native (4A)** | 16 | **145.49 (95.0 ns)** | 109.05 (117.5 ns) | 132.33 (88.5 ns) |
| `spill` | `Registry + TracingLayer` | 1 | 6.96 (143.6 ns) | 6.23 (160.6 ns) | 7.06 (141.7 ns) |
| `spill` | **`RingweaveSubscriber` (4B)** | 1 | **10.82 (92.4 ns)** | 8.81 (113.4 ns) | 10.77 (92.9 ns) |
| `spill` | **`WeaveSpan` native (4A)** | 1 | 13.45 (74.3 ns) | 13.32 (75.0 ns) | **13.59 (73.6 ns)** |
| `spill` | `Registry + TracingLayer` | 16 | 56.41 (236.3 ns) | 44.64 (283.8 ns) | 50.89 (246.9 ns) |
| `spill` | **`RingweaveSubscriber` (4B)** | 16 | **80.87 (164.2 ns)** | 68.45 (183.7 ns) | 75.37 (166.1 ns) |
| `spill` | **`WeaveSpan` native (4A)** | 16 | **102.73 (116.0 ns)** | 85.40 (131.3 ns) | 95.04 (125.3 ns) |
| `dormant` | `TapSite AtomicU8` (4C) | 1 | **3504.1 M/s (0.28 ns)** | 3394.6 M/s (0.29 ns) | 1610.8 M/s (0.62 ns) |

Key takeaways:
- **Global allocator swap does NOT fix `Registry`:** On Linux glibc 2.43, neither `mimalloc` nor `jemalloc` outperformed default glibc tcache on `Registry + TracingLayer` (59.70 M glibc vs 56.75 M jemalloc vs 51.40 M mimalloc on 16T scalar) because `Registry`'s bottleneck is `sharded-slab` + `RwLock` + `dyn Visit`, not `malloc`.
- **Bypassing `Registry` is a huge safe-Rust win:** `RingweaveSubscriber` (Axis 4B) boosts unmodified `tracing::info_span!` macros by **+51–56%** on 16T (`59.70 → 90.29–93.40 M ops/s`); native `WeaveSpan` (Axis 4A) reaches **145.49 M ops/s** (**2.44×** faster); dormant `TapSite` probes cost **0.28 ns**.

## Reproduction Commands

From `experiments/zero-registry-frontends/`:

```bash
# Lint & correctness tests (offline)
cargo clippy --all-targets --offline -- -D warnings
cargo test --release --offline

# Build all 3 release allocator binaries
cargo build --release --offline --examples

# Quick smoke check (~2s per allocator)
cargo run --release --offline --example bench_glibc -- --quick
cargo run --release --offline --example bench_mimalloc -- --quick
cargo run --release --offline --example bench_jemalloc -- --quick

# Full benchmark suite (run sequentially for clean numbers)
cargo run --release --offline --example bench_glibc
cargo run --release --offline --example bench_mimalloc
cargo run --release --offline --example bench_jemalloc

# Single isolated mode (e.g., for perf stat / flamegraphs)
./target/release/examples/bench_glibc --mode ringweave --workload scalar --threads 16 --cycles 100000
```
