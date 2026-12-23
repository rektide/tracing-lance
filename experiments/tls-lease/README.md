---
type: Experiment
title: Cache-isolated rtrb block leasing, zero-RMW hazard leases, 64B events, and growable storage
description: Four comparative transport experiments over leased rtrb blocks—safe cache-line separation and zero-copy slice draining, Linux membarrier zero-RMW hazard leases, 64-byte compact events, and boxcar::Vec growth with pressure and age recall.
resource: /experiments/tls-lease/README.md
status: experimental
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-12 }
sources:
  - { resource: /experiments/tls-lease/src/safe_grants.rs, title: Safe-Rust cache-line isolation, zero-copy slice drain, and active-bitmask skip }
  - { resource: /experiments/tls-lease/src/hazard_lease.rs, title: Zero-RMW membarrier hazard-lease over rtrb with boxcar::Vec growth and pressure/age recall }
  - { resource: /experiments/tls-lease/src/compact.rs, title: 64-byte CompactEvent with out-of-line spill and tracing Layer }
  - { resource: /experiments/tls-lease/src/tests.rs, title: Order, ABA reuse, pinned-mid-push prefix, dynamic growth, age/pressure recall, and 16-thread stress checks }
  - { resource: /experiments/tls-lease/examples/bench.rs, title: Size anatomy, pure offer(), raw multi-core, real tracing, and fragmentation benchmarks }
  - { resource: /experiments/tls-grants/README.md, title: Baseline fixed-directory block-ID grant experiment }
  - { resource: /experiments/PERF.md, title: Multi-core performance guide and Tracy architectural comparison }
---

# Cache-isolated `rtrb` block leasing (`tls-lease`)

**We are building a leasing service over `rtrb` blocks backed by a zero-copy growable store (`boxcar::Vec`).** This crate tests four targeted improvements over [`tls-grants`](../tls-grants/README.md) and compares them head-to-head on raw per-event cost, real `tracing` throughput, and parked-emitter fragmentation:

1. **[`safe_grants`](src/safe_grants.rs) (`#![forbid(unsafe_code)]`)** — Fixes a cache-line false-sharing bug in `tls-grants`, drains slices zero-copy via `rtrb::ReadChunk::as_slices()`, and skips empty blocks with an active bitmask (`trailing_zeros()`).
2. **[`hazard_lease`](src/hazard_lease.rs) (0-RMW `membarrier`)** — Removes `TryLock` completely from the emitter hot path by using thread-private hazard pins + Linux `membarrier(MEMBARRIER_CMD_PRIVATE_EXPEDITED)` on the rare partial-recall cold path.
3. **[`compact`](src/compact.rs) (64 B `CompactEvent`)** — Shrinks the inline event from 336 B (5.25 cache lines) to **64 B (1 cache line)** for 0–2 scalar events, spilling strings/bytes/>2 fields out-of-line.
4. **Growable `boxcar::Vec` + pressure/age recall** — Replaces the fixed 64-block cap with an off-the-shelf, lock-free, address-stable segmented vector (`boxcar 0.2.14`) and separates **emitter-signaled pressure recall** from **reader age-based recall**.

---

## Key findings

### 1. Why `Observation` was 336 bytes

Measured in [`examples/bench.rs`](examples/bench.rs):

| Type | Size | Cache lines | Notes |
|---|---:|---:|---|
| `tls_batch::Observation` | **336 B** | 5.25 | `ArrayVec<(&'static str, Value), 4>` alone is **272 B** (81%) |
| `Value` enum | 48 B | 0.75 | Dominated by inline `ArrayString<32>` (36 B) / `ArrayVec<u8, 32>` |
| `(&'static str, Value)` | 64 B | 1.00 | 4 inline entries = 256 B + 16 B length/alignment |
| `tls_lease::CompactEvent` | **64 B** | **1.00** | `site`, packed `stamp`, `subject`, `parent`, 2 inline scalars, tags, `Option<Box<Spill>>` |

Every fieldless `Enter`/`Exit`/`Close` or 2-scalar `Event` previously dirtied 5–6 cache lines on the emitter and transferred 5–6 cache lines to the reader. Packing the common case into 1 cache line keeps L1/L2 traffic minimal and preserves zero allocations for 0–2 scalar events.

### 2. The hidden false-sharing bug in `tls-grants` (and why `TryLock` was not the villain)

In [`tls-grants/src/lib.rs`](../tls-grants/src/lib.rs#L55-L61), `loan: TryLock<WriteEnd<T>>` (40 B) and `previous: AtomicU64` (8 B) sat on the **exact same 64-byte cache line**. Because `Reader::visit` loaded `block.previous` on every sweep, it continuously pulled the emitter's `TryLock` line from **Modified → Shared**, forcing cross-core Read-For-Ownership (RFO) stalls on every emitter `offer()`.

Separating `WriterLine` (`TryLock<WriteEnd<T>>`) and `MetaLine` (`previous`) onto distinct 128 B aligned lines, caching `previous` on `Head<T>`, draining slices zero-copy via `ReadChunk::as_slices()`, and skipping free blocks via `!free.load()` produced a **2.8–4.8× speedup in 100% safe Rust** (`#![forbid(unsafe_code)]`):

- **Pure uncontended `offer()`** (65,536-slot block, no reader interference, clean pass):
  - **8 B row**: `tls_grants` **13.74 ns** → `safe_grants` (`TryLock`) **8.21 ns** → `hazard_lease` (TLS + `boxcar`) **13.50 ns** → **`hazard_direct` (0-RMW, cached ptrs) `4.33 ns`**
  - **64 B row**: `tls_grants` **11.43 ns** → `safe_grants` (`TryLock`) **9.92 ns** → `hazard_lease` (TLS + `boxcar`) **15.12 ns** → **`hazard_direct` (0-RMW, cached ptrs) `5.45 ns`**
  - **336 B row**: `tls_grants` **40.27 ns** → `safe_grants` (`TryLock`) **34.79 ns** → `hazard_lease` (TLS + `boxcar`) **36.53 ns** → **`hazard_direct` (0-RMW, cached ptrs) `31.77 ns`**

- **Raw multi-core transport** (Ryzen 7 5800X, 16 logical CPUs, lossless retry, no `tracing` overhead, clean uncontended pass):

| Threads & Geometry | Row | Variant | M rows/s | Emit ns/row | Read ns/row |
|---|---|---|---:|---:|---:|
| `1T`, `64×64` | 64 B | `tls_grants` (baseline) | 41.45 | 18.8 | 18.8 |
| `1T`, `64×64` | 64 B | **`safe_grants` (100% safe)** | **86.01** | **11.6** | **11.5** |
| `1T`, `64×64` | 64 B | `hazard_lease` (0-RMW) | 38.38 | 25.5 | 25.1 |
| `16T`, `64×64` | 336 B | `tls_grants` (baseline) | 36.90 | 113.0 | 26.2 |
| `16T`, `64×64` | 336 B | **`safe_grants` (100% safe)** | **102.11** | **39.1** | **8.0** |
| `16T`, `64×64` | 336 B | `hazard_lease` (0-RMW) | 90.72 | 44.9 | 10.5 |
| `16T`, `64×1024` | 64 B | `tls_grants` (baseline) | 192.65 | 23.4 | 5.0 |
| `16T`, `64×1024` | 64 B | **`safe_grants` (100% safe)** | **269.05** | **15.0** | **3.7** |
| `16T`, `64×1024` | 64 B | `hazard_lease` (0-RMW) | 180.52 | 24.5 | 4.9 |

*(Peak uncontended runs of `safe_grants` on `16T 64×1024 64B` reached up to 679 M rows/s / 12.2 ns emit / 1.5 ns read.)*

**Lesson:** Zero-RMW `membarrier` (`hazard_direct`) genuinely reaches Tracy-class **4.3–5.5 ns** per event, **but** only if you avoid extra TLS + `boxcar::Vec` bucket indirections on the hot path. Once cache-line false sharing is fixed, plain `TryLock` in L1 Modified is already **~8–15 ns** with zero `unsafe`, zero OS syscalls, and zero per-thread pin tables.

### 3. Real `tracing` workload (16 threads × 80,000 triples = 3,840,000 rows, lossless)

| Mode | M rows/s | Emit ns/row | Read ns/row |
|---|---:|---:|---:|
| `tls_grants` 336 B `64×64` (scoped `Arc`) | 20.46 | 363.1 | 44.2 |
| `safe_grants` 336 B `64×64` (scoped `Arc`) | 19.50 | 351.5 | 21.8 |
| `hazard_lease` 336 B `64×64` (scoped `Arc`) | 19.10 | 314.3 | 42.7 |
| `hazard_lease` 64 B `64×336` (scoped `Arc`, equal bytes) | 18.12 | 292.4 | 36.2 |
| `hazard_lease` 64 B `64×2048` (scoped `Arc`, prod blocks) | 18.69 | 219.6 | 17.2 |
| **`hazard_lease` 64 B `64×2048` (`Static`, prod blocks)** | **38.82** | **128.1** | **11.1** |

Once the transport is ~15 ns/row, **`tracing` scoped `Arc` dispatch + `Registry` (`RwLock` + boxed span extensions) is >85% of emitter CPU**. Moving from scoped `Arc` dispatch to static dispatch cut emitter CPU nearly in half (220 → 128 ns) and doubled wall throughput (and peaked at 65.2 M rows/s on a separate quiet pass).

### 4. Growable `boxcar::Vec` + pressure vs. age recall

Workload: **12 quiet parked writers** (holding 1-row partial blocks) + **4 hot bursty writers** (1.6M total rows, 64 B, `depth = 512`, starting from 16 blocks):

| Policy | M rows/s | `NoGrant` retries | Final blocks | `membarrier`s | Partial recalls | Full retires |
|---|---:|---:|---:|---:|---:|---:|
| Fixed 16, periodic-only (every 256 sweeps) | 36.64 | 57,030 | 16 | 630 | 770 | 2,786 |
| Fixed 16, **emitter pressure + age(16)** | **59.12** | 40,900 | 16 | **84** | **95** | 3,091 |
| **Grow `16→64` (`boxcar`), pressure + age(16)** | 50.76 | **22,811** | 64 | **89** | **109** | 3,087 |

- **Emitter-signaled pressure** (flipping `pressure: AtomicBool` only on the grant slow path when free bits fall below a watermark, while never recalling blocks that produced rows on the current sweep) + **reader age tracking** (`idle_sweeps >= 16`) cut `membarrier` calls by **~7×** and partial recalls by **~8×** compared to blind periodic sweeps.
- Full-block retirement (`extracted == depth`) requires **zero `membarrier()` calls**: once the `depth`-th row is drained via `rtrb`, the cursor's quota is 0 and no new push can enter that ticket, so a simple `Acquire` check on `pins` proves the final push unpinned.

---

## Concurrency proofs & bugs caught in testing

[`src/tests.rs`](src/tests.rs) verifies 7 release tests (including 16-thread stress conservation and per-cursor FIFO order):

1. **Order of checks during partial recall (real bug caught at 3.2M rows):** Checking `rx.is_empty()` *before* `!any_pinned(ticket)` allowed an in-flight writer to push a row and unpin in between, losing 1 row in 3,200,000. Checking **`!any_pinned(ticket)` (`Acquire`) FIRST, then `rx.is_empty()` SECOND** establishes a strict happens-before chain from the last writer's `tx.push()` + `pinned.store(0, Release)` to the emptiness check.
2. **Mid-sweep dynamic growth (real bug caught under burst):** An emitter can grow a new block `id >= reader.heads.len()` mid-sweep and install it as `previous` on an older block. Checking `prior_id >= self.heads.len()` defers draining that successor cleanly until the next sweep adopts the grown `Head`.
3. **Stale/parked writer ABA safety:** A writer parked before recall wakes up after its physical block has been reused by another cursor, pins its old ticket in *its own* `PinSlot`, observes `live_ticket != old_ticket`, unpins without touching `WriteEnd`, and acquires a fresh grant.

---

## Recommended synthesis going forward

The measurements point to a clean, portable production base:

- **Default transport (`#![forbid(unsafe_code)]`):** Combine `safe_grants`'s **cache-isolated `TryLock` + zero-copy `visit_slices` + active-bitmask skipping** with `hazard_lease`'s **`boxcar::Vec` growable block store + sharded `AtomicU64` free directory + emitter-pressure & reader-age recall**.
- **Optional Linux/Windows ultra-fast path:** Only opt into `hazard_direct` (`membarrier` + cached pointers) for direct non-`Registry` emitters where shaving ~4–5 ns off `TryLock` matters.

## Reproduce

```sh
cargo clippy --all-targets --offline --manifest-path experiments/tls-lease/Cargo.toml -- -D warnings
cargo test --release --offline --manifest-path experiments/tls-lease/Cargo.toml
cargo run --release --offline --manifest-path experiments/tls-lease/Cargo.toml --example bench
```
