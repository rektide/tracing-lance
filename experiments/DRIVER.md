---
type: ArchitectureGuide
title: Driver, lifecycle, spill space, dual delivery contracts, and multi-reader scaling
description: Practical guide to consumer driver strategies (FixedPoll, AdaptiveBackoff, ParkedWake), finite cut() flush barriers, observability vs authoritative event sourcing, zero-alloc paired rtrb<u8> spill vs size-classed pools vs Rust Allocator, and multi-shard Arrow scaling.
resource: /experiments/DRIVER.md
status: living
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-13 }
sources:
  - { resource: /experiments/tls-capture-driver/README.md, title: Option 2 experiment verifying paired rtrb<u8> spill, ParkedWake, finite cut(), dual delivery, and 4-shard Arrow scaling }
  - { resource: /experiments/tls-capture-driver/src/pool.rs, title: Paired (rtrb<EventSlot>, rtrb<u8>), try_emit vs emit_blocking, reader_parked CV, and finite Cut }
  - { resource: /experiments/tls-capture-driver/src/driver.rs, title: Composable WaitStrategy traits and DriverHandle OS-thread loop }
  - { resource: /experiments/PERF.md, title: Multi-core collection cost anatomy and Tracy comparison }
  - { resource: /design/tracing/driver-scheduling0.gpt62a.md, title: Earlier driver scheduling and deadline notes }
---

# Driver, Lifecycle, Spill Space & Delivery Contracts (`experiments/DRIVER.md`)

Companion to [`PERF.md`](PERF.md). While `PERF.md` focuses on the hot-path transport and cache-line physics, this document lays out the surrounding architecture validated in [`tls-capture-driver/`](tls-capture-driver/README.md): **how variable-length attributes/strings travel without `rkyv` or heap churn, how one pool serves both observability and authoritative event sourcing, how consumer threads park/wake/flush/shut down, and how to scale across multiple consumer cores in safe Rust.**

---

## 1. Spill Space: Paired `rtrb<u8>` vs. `Box<Spill>` vs. Size-Classed Pools vs. `Allocator`

Because `tracing` borrows `&'a str`, `&'a [u8]`, and `&'a dyn Debug` for only the duration of the callback, any cross-thread collector must copy variable-length payloads somewhere. There are four clean options—none require `rkyv` or complex framing:

| Approach | How it works | Heap allocs per string event? | Framing / complexity | Trade-offs |
|---|---|---:|---|---|
| **1. `Box<Spill>`** (`tls-arrow`) | 64 B slot holds `Option<Box<Spill>>`; `None` for 0–2 scalars; heap-allocates on strings/>2 fields. | Yes (1 `Box` + `String`s) | Trivial | Great starting point for scalar-heavy traces; pays allocator contention under heavy string rates (`182 ns/row` on 16T). |
| **2. Paired `rtrb<u8>` per block** (`tls-capture-driver`) | Each leased block owns `(rtrb<EventSlot>, rtrb<u8>)`. Writer commits raw `[fidx, tag, len16, bytes...]` to `spill_tx` **before** pushing `EventSlot` (which stores `spill_bytes: u16`). Reader batch-reads `sum(spill_bytes)` in lock-step FIFO! | **0** | **Low** (no `rkyv`, no delimiter markers, no `rtrb` fork!) | **Measured faster than `Box` even while building full Arrow `StringDictionary` batches (`160 ns` vs `182 ns` emit)!** `EventSlot` becomes `Copy` (zero `Drop`). If a block's byte ring fills before `depth` slots, the cursor simply takes a fresh block grant. |
| **3. Size-classed `rtrb` pools** (Small 64 B / Med 256 B / Large 1 KiB) | Emitters pick a pool matching the event's size; each pool grows independently via `boxcar::Vec`. | **0** (up to Large cap) | Medium | Zero serialization, good for fixed-size non-`tracing` events; trickier per-cursor ordering when a single stream bounces between size classes. |
| **4. Custom `std::alloc::Allocator`** (Rust 1.101+) | Use `Box<Spill, ArenaAlloc>` / `Vec<u8, ArenaAlloc>` backed by a per-block or slab allocator. | Uses custom arena | Medium–High | **Verified:** `std::alloc::Allocator` + `Vec::new_in` works on `rustc 1.102.0-nightly` without feature gates (still gated on `1.99.0`), and is opt-in per container (not all-or-nothing!). However, paired `rtrb<u8>` already gives `#![forbid(unsafe_code)]` zero-alloc spill on **all** Rust versions without writing an `unsafe impl Allocator`. |

**Why paired `rtrb<u8>` works without framing markers or forking `rtrb`:**
Because each `EventSlot` block is strictly FIFO (SPSC per active lease), the bytes pushed into its paired `rtrb<u8>` arrive in the **exact same order** as the `EventSlot`s. The reader already knows `total_spill = slice.iter().map(|e| e.spill_bytes).sum()`, so `spill_rx.read_chunk(total_spill)` reads the whole batch in one call and hands the processor a contiguous `&[u8]` slice (`b1` zero-copy when unsplit, or assembled in a reusable reader scratch buffer on the rare ring-wrap).

---

## 2. Dual Delivery Contracts on One `Pool`: Observability vs. Event Sourcing

Why does the core API return `Result<Admission, (Refusal, EventSlot)>`?

- **Zero overhead on the happy path:** On `Ok(Admission)` (99.99% of calls), returning a tuple on `Err` costs literally **0 ns**.
- **No wasted re-formatting on overload:** On `Err((Refusal::NoGrant, slot))`, the caller gets the already-built `slot` back by value instead of dropping it.
- **Two thin wrappers give both contracts over the exact same growable `boxcar::Vec` pool:**
  1. **`try_emit(...) -> Result<Admission, Refusal>` (Observability):** Non-blocking. If the pool hits `max_blocks` and all blocks are full, drops the event and returns `Refusal::NoGrant` for local drop-counter telemetry. The application never stalls.
  2. **`emit_blocking(...) -> Result<Admission, Refusal>` (Authoritative event sourcing):** If `NoGrant` occurs after `boxcar::Vec` reaches `max_blocks`, sets `pressure = true`, wakes the reader, and waits on a **credit `Condvar`** woken whenever the reader retires a block—retrying the exact same owned `slot` + `spill_bytes` until admitted. Pair with `driver.flush()` (or a WAL durability callback inside the processor) to issue a durable receipt.

The growable `boxcar::Vec` ceiling (`initial_blocks → max_blocks`) is the **shared scaling control hook** for both modes: absorb bursts by growing up to `max_blocks`, then either **shed** (`try_emit`) or **backpressure** (`emit_blocking`).

---

## 3. Consumer Driver, `reader_parked` Futex Wake, and Composable Strategies

Separating **mechanism** (`Reader::sweep_active`, `Reader::cut`, `Reader::try_seal`) from **scheduling** (`WaitStrategy` + `DriverHandle`) lets users either spawn a dedicated OS thread with one line or drive `Reader` directly from their own loop ("bring your own driver" = calling `reader.sweep_active(...)` inside a game loop, tokio task, or custom thread).

### What is `reader_parked` futex wake?
A classic tension in polling loops is **latency vs. idle CPU**:
- Polling in a tight loop burns 100% of a CPU core when nothing is happening.
- Sleeping `1 ms` (Tracy's `FixedPoll`) saves CPU, but adds **~100–500 µs** latency to the first sparse event.

**`ParkedWake` (`reader_parked: AtomicBool` + futex-backed `Condvar`) gets the best of both worlds:**
1. **When the reader is busy (99.9% of high-load time):** `reader_parked` is `false`. Emitters execute **one `Acquire` load of a read-only L1 Shared cache line (~0.5 ns)** and skip waking completely—**zero mutexes, zero syscalls!**
2. **When the reader runs dry:** After a brief spin (`16` iterations), the reader acquires `reader_wake_mu`, sets `reader_parked = true` (`SeqCst`), performs **one race-safe recheck** (`has_pending_data()`), and only sleeps (`wait_timeout(max_park)`) if still completely empty.
3. **When the first sparse event arrives:** The emitter sees `reader_parked == true`, CASes it back to `false`, and calls `notify_one()`—waking the OS thread in **~3.8 µs p50 / 5.5 µs p95** ([`tls-capture-driver` benchmarks](tls-capture-driver/README.md#3-driver-sparse-idle-wake-latency))!

| Built-in `WaitStrategy` | Idle CPU | Measured sparse wake (p50 / p95) | Best for |
|---|---:|---:|---|
| `FixedPoll(1ms)` | Low (periodic wakeups) | 104.5 µs / 108.6 µs | Ultra-simple background telemetry (Tracy style) |
| `AdaptiveBackoff(250us)` | Low | 276.1 µs / 299.3 µs | Bursty traffic without producer wake flag |
| **`ParkedWake`** | **~0%** (bounded by `max_park`) | **3.8 µs / 5.5 µs** | **General default: low-latency sinks, flush barriers, event sourcing** |

---

## 4. What Is a Finite Flush `cut()`?

When a caller asks `driver.flush()` (e.g. before acknowledging an event-sourced request or rotating a WAL segment), naive "drain until empty" **starves forever** if 16 threads are writing continuously.

A **finite flush `cut()`** ([`pool.rs`](tls-capture-driver/src/pool.rs#L688-L775)) solves this cleanly:
1. On receiving `ControlMsg::Flush`, the reader snapshots `head.owed = head.rx.slots()` on every currently leased block **once**.
2. Every offer that completed *before* `cut()` is guaranteed to be inside `owed`.
3. `Cut::drain_all()` drains **at most `head.owed` rows per block** (ignoring post-cut rows!), retiring any empty partial predecessor blocking a successor, calls `processor.on_flush()` (emitting the final Arrow `RecordBatch` / WAL write), and returns a receipt—**terminating in bounded time even under continuous 16-thread traffic**.

Graceful shutdown (`driver.shutdown()`) is stronger: it calls `reader.try_seal()` (setting `closed = true` and verifying every leased block's `TryLock` is fenced so no in-flight push can still commit), drains every remaining committed row until `free_blocks == allocated_blocks`, flushes the processor, and joins the OS thread.

---

## 5. Multi-Consumer / Multi-Reader Scaling in Safe Rust

Because a single Arrow builder core peaks at ~13–26 M rows/s while 16 emitters can produce 160–280 M rows/s, production Lance/Arrow workloads benefit from multiple consumer threads. Safe Rust supports two clean models:

1. **Sharded `(Pool, Reader, Driver)` (`K` independent shards — tested & recommended default):**
   - Emitters route by `thread_id % K` (or stream key hash % `K`) to one of `K` independent `(Pool, DriverHandle)` instances.
   - Zero cross-reader locks, zero cache-line sharing between consumer threads, preserves strict per-stream/per-thread ordering within each shard, and each shard writes its own independent Arrow `RecordBatch` stream / Lance shard!
   - **Measured scaling** in [`tls-capture-driver`](tls-capture-driver/README.md#4-multi-shard-parallel-arrow-consumers):
     - **1 Arrow OS thread:** **26.14 M rows/s**
     - **2 Arrow OS threads:** **50.09 M rows/s** (1.92×)
     - **4 Arrow OS threads:** **83.32 M rows/s** (3.19×)
2. **Work-stealing consumers over one `Pool` (future option for skewed workloads):**
   - Because `rtrb::Consumer<T>` is `Send`, a single pool *can* also wrap each `Head<T>` in a `TryLock<Head<T>>` so `M` worker threads steal ready blocks (checking predecessor completion atomically). Only worth adding if extreme single-shard skew occurs; sharding is simpler, faster, and already scales linearly to 83+ M Arrow rows/s.
