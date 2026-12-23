---
type: DesignProposal
title: trace-lance — Multi-Shard Native Lance MemWAL Sink Crate
description: Architecture, schema binding, durability state machine, flush/shutdown lifecycle, archive separation, and staged verification plan for crates/lance (trace-lance) atop the 6-crate multi-core collection workspace.
resource: /design/sinks/lance0.md
status: draft
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-14 }
sources:
  - { resource: /Cargo.toml, title: 6-crate pure-Rust workspace layout and exact dependency pins }
  - { resource: /README.md, title: Workspace architecture, crate responsibilities, and verification commands }
  - { resource: /crates/lease/src/lib.rs, title: Growable boxcar::Vec rtrb leasing pool, Cursor, Cut, Processor, FanOut, and ShardedPool }
  - { resource: /crates/event/src/lib.rs, title: 64-byte Copy EventSlot<S>, SiteDescriptor, DirectSite, paired spill codec, and stamp encoding }
  - { resource: /crates/driver/src/lib.rs, title: Dedicated OS-thread DriverHandle, ShardedDriver, WaitStrategy (ParkedWake), flush(), and shutdown() }
  - { resource: /crates/capture/src/lib.rs, title: Zero-alloc TracingLayer::single/sharded, DeliveryPolicy, and DropStats }
  - { resource: /crates/arrow/src/lib.rs, title: Lazy-CallsitePlan ArrowProcessor, KnownKey promotion, SymbolDict, and extra fallback }
  - { resource: /experiments/DRIVER.md, title: Paired rtrb<u8> spill, dual delivery contracts, ParkedWake, finite Cut, and 4-shard 83.3 M rows/s Arrow scaling }
  - { resource: /experiments/PERF.md, title: Per-event cost anatomy, cache-line isolation, and Tracy comparison }
  - { resource: /experiments/README.md, title: Index of multi-core ingress and Lance 14.0.3 MemWAL experiments }
  - { resource: /experiments/field-features/README.md, title: Lance 14.0.3 strict MemWAL logical schema validation vs base append }
  - { resource: /experiments/jsonb-field-features/README.md, title: Fixed-column tagged JSONB field compatibility across 64 numeric policies }
  - { resource: /experiments/multi-producer-wal/README.md, title: Independent native MemWAL shards per writer, late discovery, and per-shard WalTailer }
  - { resource: /design/tracing/producer-build0.gpt62a.md, title: Native producer ownership, run reservations, codec binding, and archive owner contract }
  - { resource: /design/tracing/native-storage-preflight0.gpt62s.md, title: Source-level proof against ShardWriter::put lost-reply duplication and safe WAL retirement }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Qualified Lance 14.0.3 producer/archive/tail lessons, stage-file reclamation, and reopen limits }
  - { resource: /SCHEMA.md, title: Native observation column semantics, span/occurrence keys, and field layout reference }
---

# `trace-lance` (`crates/lance`) — Multi-Shard Native Lance MemWAL Sink Design

This document specifies `crates/lance` (package `trace-lance`), an isolated, optional downstream sink crate that connects the 6-crate multi-core collection framework (`trace-lease`, `trace-event`, `trace-driver`, `trace-capture`, `trace-metrics`, `trace-arrow`) to **native Lance `=14.0.3` MemWAL** storage, independent archival to the Lance base table, and multi-shard live/offline tailing.

The design reconciles two halves of this repository's engineering work:

1. **The new high-throughput ingress core** (`crates/*`, `experiments/PERF.md`, `experiments/DRIVER.md`): `#![forbid(unsafe_code)]`, zero-alloc 64 B `Copy` `EventSlot<S>` + paired `rtrb<u8>` spill rings, cache-isolated `boxcar::Vec` block leasing, `ParkedWake` OS consumer threads, finite `Cut` flush barriers, and **83.32 M Arrow rows/s** across 4 shards in `trace-arrow`.
2. **The battle-tested Lance `=14.0.3` storage invariants** (`design/tracing/native-storage-preflight0.gpt62s.md`, `design/tracing/producer-build0.gpt62a.md`, `design/tracing/native-build-flight0.gpt62a.md`, `experiments/field-features`, `experiments/jsonb-field-features`, `experiments/multi-producer-wal`): strict MemWAL logical schema validation, direct serial `WalAppender::append` (never unpatched `ShardWriter::put`), non-reused epoch-1 shards guarded by permanent `flock(EX)` run reservations, terminal freeze on uncertain PUTs, and receipt-verified base-table archival separated from producers.

---

## 1. Crate Boundary & Dependency Isolation

### 1.1 Hard Isolation Rule

The 6 core crates in the root `Cargo.toml` are pure Rust (`edition = "2024"`, `resolver = "3"`, `unsafe_code = "forbid"`) with **zero** C/C++ build dependencies, **zero** `protoc`, and **zero** `tokio`:

- `trace-lease` → `rtrb = "=0.4.1"`, `try-lock = "=0.2.5"`, `boxcar = "=0.2.14"`
- `trace-event` → `trace-lease`
- `trace-driver` → `trace-lease`
- `trace-capture` → `trace-event`, `trace-lease`, `tracing = "=0.1.44"`, `tracing-subscriber = "=0.3.23"`
- `trace-metrics` → `trace-event`, `trace-lease`
- `trace-arrow` → `arrow-array = "=58.4.2"`, `arrow-schema = "=58.4.2"`, `trace-event`, `trace-lease`

Adding `lance = { version = "=14.0.3", default-features = false }`, `lance-io = "=14.0.3"`, `lance-arrow = "=14.0.3"`, and `tokio` pulls in `protoc`, C/C++ native toolchains, `object_store = "=0.14.2"`, and large link artifacts (historically requiring `lld`).

**Invariant:** Dependency arrows point **strictly one way**:

```text
trace-lance  ──►  trace-arrow, trace-driver, trace-event, trace-lease, (optional) trace-capture
                  lance = "=14.0.3", lance-io = "=14.0.3", lance-arrow = "=14.0.3",
                  arrow-array = "=58.4.2", arrow-schema = "=58.4.2", tokio, uuid, sha2
```

None of the 6 core crates may ever depend on `trace-lance`, `lance*`, `object_store`, or `tokio`.

### 1.2 Cargo Workspace Placement

Because root `README.md` establishes `cargo clippy --workspace --all-targets -- -D warnings` and `cargo test --workspace --release` as the baseline pure-Rust verification commands, adding `crates/lance` directly to root `[workspace.members]` would immediately break `--workspace` builds on hosts lacking `protoc` or a C++ toolchain (even if `default-members` were restricted).

**Recommended Phase 1 layout (standalone excluded crate, matching `experiments/`):**

- Add `"crates/lance"` to root `workspace.exclude = ["experiments", "crates/lance"]`.
- Give `crates/lance/Cargo.toml` its own `[workspace]` table and a checked-in `crates/lance/Cargo.lock` pinning `arrow-array = "=58.4.2"`, `arrow-schema = "=58.4.2"`, `lance = "=14.0.3"`, `lance-io = "=14.0.3"`, and `lance-arrow = "=14.0.3"` (matching `experiments/native-memwal-read/Cargo.lock`).
- Depend on the core crates by relative path (`trace-arrow = { path = "../arrow" }`, `trace-driver = { path = "../driver" }`, `trace-event = { path = "../event" }`, `trace-lease = { path = "../lease" }`).
- Preserve `#![forbid(unsafe_code)]` inside `trace-lance`: Rust `edition = "2024"` / modern `std::fs::File::try_lock()` provides non-blocking exclusive advisory file locks (`flock`/`fcntl` via stdlib) without `unsafe` or raw `libc` bindings (or, if POSIX `flock(2)` semantics across `dup`/inode identity are strictly verified on Linux, isolate the lock primitive behind an audited safe helper crate).

### 1.3 Internal Crate Features

Keep `trace-lance` modular via additive Cargo features:

- `default = ["producer", "jsonb"]`
- `producer`: `Source`, `LanceShardProcessor`, `LancePipeline`, `WalAppender` bridge, and run reservations.
- `jsonb`: `lance-arrow` `lance.json` JSONB encoder/decoder for `extra`.
- `archive`: `ArchiveOwner`, `ArchiveView`, receipt digests (`sha2`), base `Dataset::append`, and crash-stage WAL reclamation.
- `tail`: `MultiShardTailer`, `Bookmark`, and cold-archive-to-live-WAL handoff.
- `capture-helpers`: convenience builders wiring `trace-capture::TracingLayer::sharded` directly to `LancePipeline`.

---

## 2. Architecture & Dataflow Overview

```mermaid
flowchart TD
    subgraph Emitters["Application Threads (Zero-Alloc Hot Path)"]
        TL["TracingLayer::sharded (trace-capture)"]
        DS["DirectSite emitters (trace-event)"]
    end

    subgraph Lease["ShardedPool (trace-lease, K independent Pools)"]
        P0["Pool 0: boxcar::Vec (rtrb<EventSlot>, rtrb<u8>)"]
        PK["Pool K-1: boxcar::Vec (rtrb<EventSlot>, rtrb<u8>)"]
    end

    subgraph Driver["ShardedDriver (trace-driver, K OS threads, ParkedWake)"]
        D0["OS Thread 0: Reader 0 -> LanceShardProcessor 0"]
        DK["OS Thread K-1: Reader K-1 -> LanceShardProcessor K-1"]
        AP0["ArrowProcessor 0 (lazy CallsitePlan)"]
        APK["ArrowProcessor K-1 (lazy CallsitePlan)"]
        D0 --> AP0
        DK --> APK
    end

    subgraph Bridge["Bounded Sync -> Async Bridge (cap = 2..4 batches/shard)"]
        CH0["tokio::sync::mpsc::Sender<WalCmd> (shard 0)"]
        CHK["tokio::sync::mpsc::Sender<WalCmd> (shard K-1)"]
    end

    subgraph Runtime["trace-lance Private Tokio Runtime"]
        W0["ShardWalWorker 0 (serial WalAppender, shard_id_0, epoch=1)"]
        WK["ShardWalWorker K-1 (serial WalAppender, shard_id_K-1, epoch=1)"]
        DT["Optional Deadline Timer (max_batch_age)"]
    end

    subgraph Storage["Local Lance 14.0.3 Dataset (file://)"]
        WAL0["MemWAL Shard 0 (.arrow slots 1, 2, ...)"]
        WALK["MemWAL Shard K-1 (.arrow slots 1, 2, ...)"]
        RES["Permanent Run Reservations (.reservations/<shard_id>.lock)"]
        BASE["Base Table (Dataset::append + tx receipt properties)"]
    end

    subgraph External["Independent Processes (Zero Producer Locks)"]
        ARCH["ArchiveOwner (maintenance lock, round-robin verify -> append -> fsync -> retire)"]
        TAIL["Readers / WalTailer + ArchiveView (logical Bookmark per shard_id)"]
    end

    TL -->|"try_emit / emit_blocking"| P0
    TL -->|"thread_seed % K"| PK
    DS -->|"offer / emit_blocking"| P0
    DS -->|"explicit shard"| PK

    P0 -->|"zero-copy &[EventSlot] + &[u8]"| D0
    PK -->|"zero-copy &[EventSlot] + &[u8]"| DK

    AP0 -->|"RecordBatch + extra_keys ref"| CH0
    APK -->|"RecordBatch + extra_keys ref"| CHK
    DT -.->|"soft flush on stale pending_rows"| D0
    DT -.->|"soft flush on stale pending_rows"| DK

    CH0 --> W0
    CHK --> WK

    W0 -->|"flock(EX) held until runtime settled"| RES
    WK -->|"flock(EX) held until runtime settled"| RES
    W0 -->|"direct serial WalAppender::append"| WAL0
    WK -->|"direct serial WalAppender::append"| WALK

    WAL0 -->|"read_entry(pos)"| ARCH
    WALK -->|"read_entry(pos)"| ARCH
    ARCH -->|"Dataset::append + receipt"| BASE
    ARCH -.->|"retire verified p after q > p or flock(EX|NB)"| WAL0
    ARCH -.->|"retire verified p after q > p or flock(EX|NB)"| WALK

    BASE -->|"ArchiveView cold prefix"| TAIL
    WAL0 -->|"WalTailer hot suffix"| TAIL
    WALK -->|"WalTailer hot suffix"| TAIL
```

---

## 3. Integration with `trace-arrow`, `trace-driver`, and `trace-lease`

### 3.1 Wrapping `ArrowProcessor` (Why a Plain `on_batch` Closure Is Not Enough)

In `crates/arrow/src/lib.rs`, `ArrowProcessor<F>` exposes:

- `ArrowProcessor::new(known_keys: &[KnownKey], batch_size: usize, on_batch: F)` where `F: FnMut(RecordBatch)`
- `Processor::on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8])`
- `Processor::on_flush(&mut self)` which calls `self.flush()`

Critically, if `pending_rows == 0` when `Cut::drain_all` calls `proc.on_flush()` (`crates/lease/src/lib.rs:962`), `ArrowProcessor::flush()` returns early without invoking `on_batch`. Furthermore, `on_batch` runs synchronously when a batch hits `batch_size`, whereas `on_flush` must **fence the asynchronous WAL writer** so that every batch emitted *before or during* the `Cut` is durably confirmed in Lance WAL before `DriverHandle::flush()` unblocks the caller.

Therefore, `trace-lance` provides **`LanceShardProcessor`**, which implements `trace_lease::Processor<EventSlot<S>>` directly and composes `ArrowProcessor` internally:

1. **Inside `LanceShardProcessor::on_batch(events, spill_bytes)`:**
   - If the shard is already latched in `ShardHealth::Frozen` (after a terminal/uncertain WAL error), drop or short-circuit further encoding immediately without touching the WAL worker (preventing wasted CPU and guaranteeing no new `producer_seq` is ever assigned).
   - Otherwise, record `first_pending_at` (if transitioning `pending_rows: 0 -> >0`) and delegate directly to `self.arrow.on_batch(events, spill_bytes)`.
   - Whenever `ArrowProcessor` triggers its internal `on_batch` callback, the callback hands the finished `RecordBatch` to a small per-shard outbound `VecDeque<RecordBatch>` (or sends it directly through `blocking_send(WalCmd::Batch(adapted))` after adapting `extra`/`callsite` — see §5).
   - Notice: because `ArrowProcessor::extra_keys()` and `ArrowProcessor::callsites()` live on `self.arrow`, using an internal outbound queue (`Rc`/`RefCell`-free: `on_batch` pushes raw `RecordBatch` into a `Vec<RecordBatch>` held in a shared local sink closure or drained immediately after `self.arrow.on_batch(...)` returns!) lets `LanceShardProcessor` borrow `&self.arrow.extra_keys()` cleanly right after `self.arrow.on_batch(...)` with zero extra locks or cloning of `SymbolDict`!

2. **Inside `LanceShardProcessor::on_flush()`:**
   - Calls `self.arrow.flush()` to materialize any remaining partial batch (`pending_rows > 0`) and drains any resulting adapted batch(es) into the WAL channel.
   - Clears `first_pending_at`.
   - Sends `WalCmd::Flush { reply }` on the same FIFO channel and blocks the OS driver thread on `reply.recv()` until `ShardWalWorker` has completed `WalAppender::append` for every preceding batch (or observed a latched terminal error).
   - Stores the returned `ShardFlushOutcome` into `Arc<Mutex<ShardState>>` (read by `LancePipeline::flush_wal()`).

3. **Zero-copy `FanOut` compatibility:**
   - Because `LanceShardProcessor` implements `trace_lease::Processor<EventSlot<S>>`, callers can compose `trace_lease::FanOut { first: MetricsProcessor::new(...), second: lance_shard_processor }` on the same `DriverHandle` / `ShardedDriver` and process both live metrics and Lance WAL in a single cache-warm pass over `&[EventSlot<S>]`.

### 3.2 Bridging `DriverHandle::flush() -> usize` to Typed Durability Receipts

`trace_driver::DriverHandle::flush(&self) -> usize` (`crates/driver/src/lib.rs:215`) and `ShardedDriver::flush_all(&self) -> usize` (`crates/driver/src/lib.rs:266`) return only the row count drained in the `Cut`, because `trace-driver` is sink-agnostic.

`trace-lance` provides two layers without requiring breaking changes to `trace-driver`:

- **Low-level (bring-your-own `DriverHandle` / `FanOut`):** Constructing a `LanceShardProcessor` returns `(LanceShardProcessor, ShardHandle)`. After `driver.flush()`, the caller inspects `shard_handle.last_flush_receipt()` / `shard_handle.status()`.
- **High-level (`LancePipeline`):** Owns `ShardedDriver<P>` + `Vec<ShardHandle>` + the private Tokio runtime. Calling `pipeline.flush_wal() -> Result<RunFlushReceipt, SinkError>` drives the flush across all `K` shards and collects every shard's post-barrier `ShardReceipt` atomically into a typed result.

> [!NOTE]
> **Two small, optional upstream ergonomic improvements in `trace-driver` (non-blocking for Phase 1):**
> 1. **Parallel `ShardedDriver::flush_all`:** Currently `crates/driver/src/lib.rs:266-268` loops `self.drivers.iter().map(DriverHandle::flush).sum()`, which sends `Flush` to shard 0 and waits for its disk I/O *before* waking shard 1. Splitting `DriverHandle::flush` into `begin_flush() -> FlushTicket` + `FlushTicket::wait() -> usize` lets `ShardedDriver::flush_all` overlap WAL I/O across all `K` shards concurrently (cutting multi-shard flush latency by up to `K×`).
> 2. **Idle deadline hook:** Currently `WaitStrategy::on_empty(&mut self, reader: &mut Reader<T>, empty_streak: u32)` (`crates/driver/src/lib.rs:18`) does not receive `&mut processor`. Until an optional `Processor::on_idle(&mut self)` hook exists, `LancePipeline` enforces `max_batch_age` via a lightweight deadline timer on its private Tokio runtime that inspects each shard's `AtomicU64` `first_pending_ns` and invokes `DriverHandle::flush()` only when a shard has stale unflushed rows (`0` syscalls and `0` flushes when idle).

### 3.3 Dual Delivery Contracts (`Observability` vs `Authoritative`)

`trace-lease` already provides the exact admission seam (`Pool::offer` → `try_emit` vs `emit_blocking`), and `trace-capture` exposes `DeliveryPolicy::{Observability, Authoritative}`:

| Contract | Emitter behavior when Lance WAL lags | `DropStats` meaning | Durability semantics |
|---|---|---|---|
| **`Observability`** (`Pool::try_emit`) | Bounded WAL channel fills → OS driver blocks → `Reader` stops retiring blocks → `Pool` grows from `initial_blocks` to `max_blocks` → emitters receive `Refusal::NoGrant` and shed immediately without stalling. | Exact count of un-admitted events (`no_grant`, `busy`, `spill_too_large`, `closed`). | Best-effort; admitted rows still receive gap-free `producer_seq` per shard once written to WAL. |
| **`Authoritative`** (`Pool::emit_blocking`) | Same chain, except emitters park on `Pool::credit_cv` once `max_blocks` is full and wake automatically as soon as `Reader` retires a drained block. | Zero drops under overload (only `SpillTooLarge` or `Closed` after shutdown). | Pair `emit_blocking` with `pipeline.flush_wal()?` to obtain a durable `RunFlushReceipt` covering every event offered before the `Cut`. |

**Critical accounting invariant (from `producer-build0.gpt62a.md`):** A WAL publication failure *after* `Pool::offer` returned `Ok(Admission)` is a **terminal sink publication error** (`SinkError`), **never** retroactively counted in `DropStats`.

---

## 4. Multi-Shard Lance MemWAL Architecture

### 4.1 1:1 Mapping: `ShardedDriver` OS Shard → Native Lance MemWAL Shard

In `experiments/DRIVER.md`, `ShardedPool` + `ShardedDriver` scaled Arrow `RecordBatch` production linearly across OS threads (26.14 M rows/s on 1 shard → 50.09 M on 2 → 83.32 M on 4). In `experiments/multi-producer-wal`, Lance `=14.0.3` proved that distinct native MemWAL shard UUIDs operate as completely independent writer domains with zero cross-shard lock or manifest contention.

`trace-lance` maps them **1-to-1**:

- **1 process startup = 1 `CaptureId(Uuid)`** (logical run identity).
- **`K` `ShardedDriver` OS threads = `K` independent native Lance MemWAL shards** (`ShardId(Uuid)`, fresh UUIDv4 per shard, `shard_idx: 0..K`).
- **Per-shard sequence:** Each shard's sole `ShardWalWorker` stamps strictly monotonic, contiguous, 1-based `producer_seq: u64` (`1, 2, 3, ...`) with `checked_add` right before calling `WalAppender::append`. Zero cross-core sequence contention.
- **Per-thread / per-`Cursor` ordering preserved end-to-end:**
  - `TracingLayer::sharded` routes each OS thread stably via `ShardedPool::current_thread_shard()` (`THREAD_SHARD_SEED % K`).
  - Direct emitters with movable `Cursor`s pin a stream to a chosen shard index `pool.shard(stream_key % K)`.
  - Within shard `s`, `Reader` preserves per-`Cursor` FIFO via `previous` links → `ArrowProcessor` preserves row order → `WalCmd` channel is FIFO → `WalAppender` appends sequentially to WAL positions `1, 2, 3, ...`.
- **Cross-shard span correlation within a run:**
  - `trace_event::next_stamp()` packs `(origin_thread_idx: u16 << 48) | ordinal: u48` (`crates/event/src/lib.rs:176-192`).
  - Because `origin_thread_idx` is process-wide and `capture_id` is shared across all `K` shards of a run, a span opened on thread A (shard 0) and entered/closed on thread B (shard 2) carries the **exact same `(capture_id, stamp/related)` key** in both shards!
  - *(Note: `NEXT_THREAD_IDX` in `trace-event` currently masks `& 0xFFFF`; long-lived processes spawning >65,535 short-lived OS threads should eventually upgrade `stamp` allocation or use checked thread-index recycling. Documented in §8.)*

### 4.2 Occurrence & Entity Addressing

Every durable row carries explicit self-describing provenance columns:

| Identity question | Key | Notes |
|---|---|---|
| Unique dataset incarnation | `source_id: SourceId(Uuid)` | Stored in Lance table schema metadata (`tracing-lance.source-id`); verified on `Source::open`. |
| Unique process run | `capture_id: CaptureId(Uuid)` | Shared across all `K` shards of one `LancePipeline` startup; restart always mints a new UUIDv4. |
| Unique MemWAL writer stream | `shard_id: ShardId(Uuid)` | Equals the native Lance MemWAL shard UUID. Never reused; strictly `epoch = 1`, spec `0`, keyless. |
| Unique event/row occurrence | `(source_id, shard_id, producer_seq)` | Immutable across WAL and base table. `capture_id` groups all shards of a run for SQL queries (`WHERE capture_id = ...`). |
| Unique span lifetime | `(capture_id, stamp)` | Joined via `related` (`parent` on `Open`/`Event`; `subject` on `Record`/`Enter`/`Exit`/`Close`). |

*(For `K = 1` single-shard deployments, `shard_id` may optionally equal `capture_id`, matching the single-shard convention in `SCHEMA.md` while keeping the physical column schema uniform across `K = 1` and `K > 1`.)*

### 4.3 Direct Serial `WalAppender::append` (Why Not `ShardWriter::put`)

The independent storage preflight ([`native-storage-preflight0.gpt62s.md`](../tracing/native-storage-preflight0.gpt62s.md)) discovered a source-level duplication defect in unmodified Lance `=14.0.3` WAL-only `ShardWriter`:

1. On local `file://`, `lance-io`'s `put_if_absent` writes `.tmp.<uuid>` and invokes `object_store::local`'s `RenameTargetMode::Create`, which hard-links the staging file to the canonical `[01]{64}.arrow` path and **then** fallibly unlinks `.tmp.<uuid>`.
2. If that unlink fails after the canonical hard-link is visible, `WalAppender::append_for_target` returns an error, `WalFlusher` latches poison, **but** `ShardWriter`'s handler does not check the poison latch before the next timer/trigger/`close()` invocation.
3. The next trigger starts with `io_attempts = 0`, treats `AlreadyExists(p)` as a first-touch collision, advances to `p + 1`, and **publishes duplicate rows at `p + 1`** while the producer still sees failure.

**Mandatory `trace-lance` rule:**

- **Never use `ShardWriter::put` or `ShardWriter::close` on Lance `=14.0.3`.**
- Instead, at shard startup:
  1. Reserve a fresh `shard_id = Uuid::new_v4()` by creating a permanent exclusive reservation file `<table_root>/_tracing_lance/reservations/<shard_id>.lock` (`create_new(true)`) and acquiring `flock(EX)` on its open `File` descriptor.
  2. Verify the native shard directory does **not** already exist under the table root *before* calling `ShardManifestStore::claim_epoch` (preventing silent epoch-2 mutation and fence emission on collision, per `native-storage-preflight0.gpt62s.md`).
  3. Claim epoch 1 (spec `0`, keyless, zero SSTables, `enable_memtable = false`). Assert `epoch == 1`.
  4. Construct a direct **`WalAppender`** for `shard_id` and execute **at most one serial, directly awaited `WalAppender::append`** at a time inside `ShardWalWorker`.
  5. On **any** `Err` from `WalAppender::append`, immediately latch `ShardHealth::Uncertain` (or `FailedBeforeWrite` if pre-call), drop the `WalAppender`, and refuse every future batch/flush on that shard.

### 4.4 Sync OS Thread ↔ Async Tokio I/O Bridge

`ShardedDriver` drives `K` dedicated `std::thread` OS threads; Lance `=14.0.3` (`Dataset`, `WalAppender`, `ObjectStore`) is async on Tokio and uses `object_store`'s `maybe_spawn_blocking` on Tokio's blocking thread pool for local filesystem syscalls.

**Bridge design:**

- **`trace-lance` owns a private Tokio runtime** (`tokio::runtime::Builder::new_multi_thread().worker_threads(rt_threads).enable_all()` where `rt_threads = K.clamp(1, 4)` by default, configurable). Emitters never enter or block on this runtime, and callers running inside their own Tokio runtime never hit nested `block_on` panics (setup/flush/shutdown expose async variants or run via `spawn_blocking` when called from async host code).
- **Per-shard bounded `tokio::sync::mpsc::channel<WalCmd>(inflight_batches)`** (`inflight_batches` default `3`):
  - `LanceShardProcessor` (running on `ShardedDriver`'s plain OS thread) sends batches via `tx.blocking_send(WalCmd::Batch(adapted))`.
  - While `ShardWalWorker` awaits `WalAppender::append` for batch `N`, the OS driver thread continues draining `rtrb` blocks and encoding batch `N+1` in `ArrowProcessor` — overlapping CPU encoding with WAL disk I/O!
  - Because `inflight_batches` is small (`2..=4`), total in-flight memory is tightly bounded and backpressure propagates immediately to `Reader` → `Pool` (`try_emit` shedding or `emit_blocking` credit wait).
- **Flush barrier synchronization:** `WalCmd::Flush { reply: std::sync::mpsc::SyncSender<ShardFlushOutcome> }` (or `Arc<(Mutex<Option<_>>, Condvar)>`) travels in strict FIFO order behind all preceding `WalCmd::Batch` items. `LanceShardProcessor::on_flush` blocks its OS thread on `reply.recv()` so `Cut::drain_all()` only completes once the WAL write has actually settled.

---

## 5. Schema, Symbol Dictionaries, and Schema Evolution

### 5.1 Bridging `trace-arrow`'s Schema to Lance `=14.0.3` MemWAL

Inspecting `crates/arrow/src/lib.rs` (lines 241–266) reveals **three critical mismatches** between `ArrowProcessor`'s sink-agnostic `RecordBatch` and what Lance `=14.0.3` MemWAL requires on disk:

1. **Missing provenance & occurrence columns:** `trace-arrow` emits `timestamp, stamp, related, origin_thread, kind, callsite, level, <known_keys...>, extra`. It has no `capture_id`, `shard_id`, or `producer_seq`.
2. **Volatile shard-local `extra.item.key_sym: UInt16`:** In `crates/arrow/src/lib.rs:189`, `extra` stores `key_sym: UInt16` referencing `ArrowProcessor.extra_keys: SymbolDict` in RAM! Across `K` shards, Shard 0 and Shard 1 assign different `u16` IDs to the same field name, and across process restarts the mapping vanishes completely. **Raw `key_sym` integers must NEVER be written to Lance.**
3. **Per-batch / per-shard `Dictionary(UInt16, Utf8)` stability (`callsite` and `KnownType::DictStr`):**
   - `callsite` is emitted as `DictionaryArray<UInt16Type>` backed by that shard's growing `self.callsites.as_string_array()`.
   - `KnownType::DictStr` uses `StringDictionaryBuilder<UInt16Type>`, which resets its dictionary table on every `finish()` (every single batch gets fresh dictionary codes `0, 1, 2...`).
   - In Lance `=14.0.3`, strict MemWAL schema validation (`experiments/field-features/README.md`) and base `Dataset::append` must agree on column types across batches, shards, and restarts. While Arrow IPC carries per-batch dictionary tables, Lance v2.2's physical columnar storage already applies per-page dictionary/FSST encoding automatically to plain `Utf8` columns without cross-fragment dictionary-ID unification hazards!

### 5.2 Physical Lance Table Schema (`trace-lance/1`)

`LanceBatchAdapter` transforms each `trace-arrow` `RecordBatch` at the batch boundary (zero-copy for all numeric/primitive columns!) into the fixed, table-provisioned Lance schema:

| # | Column | Arrow type in Lance | Nullable | Source / Transformation |
|---|---|---|---|---|
| 0 | `capture_id` | `Utf8` | no | Lowercase hyphenated UUIDv4 of the run (constant per batch; Lance RLE/dict compresses to ~0 B). |
| 1 | `shard_id` | `Utf8` | no | Lowercase hyphenated UUIDv4 of this MemWAL shard (matches native shard directory UUID). |
| 2 | `producer_seq` | `UInt64` | no | Strictly contiguous 1-based sequence (`start_seq..start_seq + rows`), stamped by `ShardWalWorker`. |
| 3 | `timestamp` | `UInt64` | no | Zero-copy `Arc<dyn Array>` from `trace-arrow` (`Clock::now()`, ties/regressions preserved). |
| 4 | `stamp` | `UInt64` | no | Zero-copy from `trace-arrow` (`(origin_thread << 48) \| ordinal`). |
| 5 | `related` | `UInt64` | no | Zero-copy from `trace-arrow` (`0` = none; parent on `Open`/`Event`, subject on `Record`/`Enter`/`Exit`/`Close`). |
| 6 | `origin_thread` | `UInt16` | no | Zero-copy from `trace-arrow` (`stamp_thread_idx(related != 0 ? related : stamp)`). |
| 7 | `kind` | `UInt8` | no | Zero-copy from `trace-arrow` (`0=Open, 1=Record, 2=Enter, 3=Exit, 4=Event, 5=Close`; `240+` reserved for optional lifecycle markers). |
| 8 | `callsite` | `Utf8` *(or `Dictionary(UInt16, Utf8)` — see §5.3)* | no | Materialized from `trace-arrow`'s `DictionaryArray<UInt16Type>` (`"{target}::{name}"`) or kept dict-encoded if Stage 0 gate passes. |
| 9 | `level` | `UInt8` | no | Zero-copy from `trace-arrow` (`0=TRACE..4=ERROR`). |
| 10..10+M | `<known_key_i>` | `UInt64`, `Int64`, `Float64`, `Boolean`, or `Utf8` *(for `DictStr`)* | **yes** | Promoted typed columns provisioned at `Source::create`. Zero-copy for scalars; `new_null_array` for unconfigured narrow writers. |
| 10+M | `extra` | **Codec-selected:** `LargeBinary` (`ARROW:extension:name = "lance.json"`) **or** `List<item: Struct<name: Utf8!, val: Utf8!>!>` | **yes** | Resolves `key_sym` via `ArrowProcessor::extra_keys().lookup(sym)` into durable string names before WAL write! |

**Table schema metadata** (stored on `Schema::metadata` at `Source::create` and validated on `Source::open`):

- `tracing-lance.format = "trace-lance/1"`
- `tracing-lance.source-id = "<source_uuid>"`
- `tracing-lance.canonical-location = "<canonical_path>"`
- `tracing-lance.extra-codec = "tagged-jsonb/1" | "list-struct-utf8/1"`
- `tracing-lance.clock-unit = "ns-monotonic" | "us-utc" | "none"` (advisory provenance for readers)

### 5.3 Handling `Dictionary(UInt16, Utf8)` Across Batches, Shards, and Restarts

Two options exist for `callsite` and `KnownType::DictStr`:

1. **Default Safe Path — Materialize `Dictionary(UInt16, Utf8)` → `Utf8` in `LanceBatchAdapter` (Recommended default):**
   - `ArrowProcessor` **keeps** its full hot-path speed (`u16` integer writes into `callsite_keys` and per-callsite `CallsitePlan`, zero string copying per row during ring draining).
   - At batch flush (once per 4,096 rows), `arrow_cast::cast(&col, &DataType::Utf8)` (or a tight direct `StringBuilder` expansion loop over `keys.values()` + `dict_values.value(k)`) materializes `Utf8`.
   - **Why this wins for durability & compatibility:** Zero dictionary-ID stability assumptions across batches, shards, restarts, `WalTailer` reads, or `Dataset::append` base scans; plain SQL queries (`WHERE callsite = 'app::req'`) work universally; Lance v2.2's physical encoder automatically re-applies per-page dictionary/FSST compression on disk!
2. **Optional Fast-IPC Path — Native `Dictionary(UInt16, Utf8)` (Gated by Stage 0 Preflight):**
   - Only enable if Stage 0 verifies on Lance `=14.0.3` that (a) `WalAppender::append` accepts two consecutive batches with *different* dictionary value tables, (b) `WalTailer::read_entry` decodes each batch with its own dictionary intact, and (c) `Dataset::append` + `Dataset::scan` across two shards with conflicting `u16 -> &str` mappings return exact strings with zero cross-shard corruption.

### 5.4 `extra` Codecs: Lessons from `field-features` & `jsonb-field-features`

`experiments/field-features/README.md` established that Lance `=14.0.3` MemWAL rejects *any* mismatch in `List<Struct<...>>` child fields in either direction during writes, whereas `experiments/jsonb-field-features/README.md` established that a single `lance.json` (`LargeBinary` with `ARROW:extension:name = "lance.json"`) column keeps its physical Arrow type fixed forever while preserving field order, duplicates, and explicit type tags.

`trace-lance` supports two `ExtraCodec` implementations selected once at `Source::create`:

1. **`ExtraCodec::TaggedJsonb` (Recommended default):**
   - Physical Arrow field: `lance_arrow::json::json_field("extra", true)` (nullable `LargeBinary` with `ARROW:extension:name = "lance.json"`).
   - `LanceBatchAdapter` resolves each row's `extra` list `(key_sym, val)` using `&ArrowProcessor::extra_keys()`, producing a JSON array of ordered `[name, tag, value]` triples encoded via `lance_arrow::json::encode_json` / `JsonArray`.
   - **v1 (over current `trace-arrow`):** `trace-arrow` currently formats unknown fields into `val: Utf8` (`crates/arrow/src/lib.rs:445-474, 658-694`), so v1 emits `[name, "utf8", val]` (null row when `extra` is null).
   - **v2 (typed `extra` evolution without breaking physical schema!):** When `trace-arrow` later adds an optional typed extra capture mode (retaining `ScalarTag` / `SpillTag` without stringifying), `trace-lance` begins emitting `["retries", "u64", 7]`, `["delta", "i64", -3]`, `["ratio", "f64", 0.5]` (using 16-hex-digit bit strings for `-0.0`/`NaN`/`Inf` per `SCHEMA.md`) into the **exact same `lance.json` column with zero table schema migration!**
   - **Critical Lance 14.0.3 Rust API reminder (`producer-build0.gpt62a.md`):** Always construct WAL batches with the stored schema including `ARROW:extension:name = "lance.json"` and encode genuine JSONB bytes (`LargeBinary`); never hand `WalAppender` a `StringArray` with `arrow.json`. On `Dataset::scan`, handle both `lance.json` (`LargeBinary`) and `arrow.json` (`Utf8`) readback representations.

2. **`ExtraCodec::ListStruct` (Alternative for pure Arrow nested queries):**
   - Physical Arrow field: `List<item: Struct<name: Utf8!, val: Utf8!>!>` (nullable list; non-null items; `name` resolved from `extra_keys`).
   - Simple, zero JSONB dependency, exact compatibility with Arrow/DataFusion list unnesting, at the cost of fixed child fields (no adding numeric children later without a new table format).

### 5.5 Schema Binding & Schema Evolution Rules

- **Bind once at startup, zero runtime DDL:** Every producer validates the opened dataset's schema against its configured `KnownKey` list and `ExtraCodec` **before** creating any reservation file or claiming a MemWAL shard.
- **Narrow writer → wide table (Supported seamlessly!):** If a table was provisioned with known keys `[http.status, latency_us, user_id, region]`, a binary that only configures `[http.status, latency_us]` binds cleanly: `LanceBatchAdapter` supplies `arrow_array::new_null_array(&field.data_type(), num_rows)` for `user_id` and `region` on every batch — zero per-row overhead, 100% compliant with Lance `=14.0.3` MemWAL strict schema validation!
- **Wide writer → narrow table (Explicit policy):**
  - `BindPolicy::Strict` (default): fail fast at startup with a structured `SchemaMismatch { column, expected, actual }` error — zero shard side effects.
  - `BindPolicy::DemoteUnknownKnownKeysToExtra`: automatically strips keys absent from the table's provisioned schema out of `ArrowProcessor`'s `known_keys` before constructing `ArrowProcessor`, routing them harmlessly into `extra`!
- **Promoting a new `KnownKey` column:** Never performed online by producers. Treated as an explicit offline/maintenance schema migration or a new table incarnation (`Source::create`).

---

## 6. Batch Sizing, WAL Ceilings, Backpressure & Durability Receipts

### 6.1 Batch Sizing & WAL Entry Ceilings

High-rate producers (83 M rows/s) and low-rate producers (5 events/s) have opposite batching needs. `trace-lance` handles both cleanly with two cooperating layers:

| Parameter | Default | Role |
|---|---|---|
| `arrow_batch_size` | `4_096` rows | Passed to `ArrowProcessor::new`. Caps in-memory builder footprint per shard and matches L2/L3 cache friendliness. |
| `wal_max_rows_per_entry` | `4_096` rows *(configurable up to `65_536`)* | Upper bound on total rows passed to a single `WalAppender::append`. If a single incoming batch exceeds this cap, `ShardWalWorker` slices it zero-copy via `RecordBatch::slice(off, len)`. |
| `wal_max_bytes_per_entry` | `4 MiB` | Upper bound on estimated Arrow buffer bytes (`get_array_memory_size()`) per WAL `.arrow` entry. Prevents string-heavy spill bursts from producing oversized WAL objects or OOMs. |
| `max_batch_age` | `100 ms` | Non-sliding deadline from the first buffered row in `ArrowProcessor` (checked by the quiet deadline timer). Bounds tail latency on sparse streams without polling hot streams. |
| `inflight_channel_cap` | `3` batches/shard | Capacity of the bounded `WalCmd` channel per shard. Provides 1-batch CPU/IO overlap while capping unconfirmed RAM per shard to `~(3 + 1) × 4 MiB = 16 MiB`. |

**Adaptive Coalescing inside `ShardWalWorker`:**
When `ShardWalWorker` finishes an `append`, it drains any additional `WalCmd::Batch`es already waiting in its `mpsc::Receiver` via `try_recv()` — stopping if it hits `WalCmd::Flush`, `WalCmd::Shutdown`, `wal_max_rows_per_entry`, or `wal_max_bytes_per_entry` — and submits the coalesced `Vec<RecordBatch>` in **one** `WalAppender::append` call!

- Under low load: 1 small batch → 1 WAL entry (minimal latency).
- Under burst load (e.g. `wal_max_rows_per_entry = 16_384`, `arrow_batch_size = 4_096`): 4 Arrow batches coalesce into 1 WAL entry → **4× fewer filesystem `open`/`write`/`link`/`fsync` syscalls and 4× fewer archive manifest commits!**

### 6.2 Three Explicit Durability States (Never Conflate)

Every event progresses through strictly distinct states, surfaced directly in the Rust API:

1. **`AdmittedInMemory` (`Pool::offer` / `try_emit` / `emit_blocking` returned `Ok(Admission)`):**
   - The 64 B `EventSlot` and its paired spill bytes sit in a leased `rtrb` block.
   - It has **no `producer_seq`** yet. Process death loses it silently.
2. **`ConfirmedInWal` (`ShardReceipt { capture_id, shard_id, through_seq, through_wal_pos }`):**
   - `WalAppender::append` returned `Ok(wal_pos)` for the contiguous sequence range ending at `through_seq`.
   - The canonical `[01]{64}.arrow` file is atomically visible on local storage to any independent `WalTailer`.
   - *(Per `native-storage-preflight0.gpt62s.md`: local `object_store` defaults to `fsync: false`; durable publication guarantees local process-failure atomic visibility, while archive commits perform explicit `fsync` before WAL retirement.)*
3. **`OutcomeUncertain` (`UncertainPublication { shard_id, confirmed_through_seq, attempted_seq_start, attempted_seq_end, attempted_wal_pos, cause }`):**
   - `WalAppender::append` returned `Err(...)` after invoking storage I/O where the canonical file at `attempted_wal_pos` **may or may not** have become visible (e.g. local hard-link succeeded, staging unlink failed).

A fourth pre-write error state, **`FailedBeforePublication`** (e.g. `producer_seq` `checked_add` overflow at `u64::MAX`, or internal IPC encoding error prior to calling `WalAppender::append`), is kept distinct because zero storage mutation occurred.

### 6.3 Terminal Freeze Protocol on Uncertain PUT

When `ShardWalWorker` encounters an uncertain `WalAppender::append` error:

1. **Latch terminal state immediately:** Transition shard state from `Healthy` to `Frozen(UncertainPublication)` (irreversible for the lifetime of this shard).
2. **Zero retries, zero higher sequences, zero stop rows:** Never re-submit the batch to slot `p` or `p + 1`, never allocate `attempted_seq_end + 1`, never emit a `producer_stop` marker, and never invoke `ShardWriter::close()`.
3. **Fail all queued and future barriers:** Immediately reply `Err(SinkError::ShardFrozen(...))` to every queued `WalCmd::Flush` and drop queued `WalCmd::Batch`es without mutating storage.
4. **Propagate according to `FailurePolicy`:**
   - `FailurePolicy::FreezeShard` (default for multi-shard observability): only the affected shard freezes; sibling shards continue operating independently, and `flush_wal()` reports per-shard receipts alongside the frozen shard's error.
   - `FailurePolicy::FreezeRun` (recommended for strict authoritative event sourcing): immediately seals/closes admission on all shards' `Pool`s so emitters receive `Refusal::Closed` and the process can fail fast and restart with a fresh `capture_id` + fresh `shard_id`s.
5. **Reconciliation happens offline / in `ArchiveOwner`:** After the frozen shard's Tokio tasks settle and its `flock(EX)` reservation releases (or the process exits), `ArchiveOwner` inspects `attempted_wal_pos` under quiescence: if the canonical `.arrow` file landed intact, it archives that exact sequence range once; if absent, it never fabricates those rows.

---

## 7. Flush (`Cut`), Graceful Shutdown (`try_seal`), Archival & Tailing

### 7.1 Finite Flush (`Cut`) Lifecycle

Calling `pipeline.flush_wal()` must terminate in **bounded time** even while 16 application threads continuously emit events (`experiments/DRIVER.md` §4):

1. `LancePipeline::flush_wal()` sends `Flush` to all `K` `DriverHandle`s (concurrently once `begin_flush` lands, or via `ShardedDriver::flush_all`).
2. Each OS driver thread calls `let mut cut = reader.cut();` — snapshotting `head.owed = head.rx.slots()` **once** on every leased block. Any event committed *before* `cut()` is guaranteed inside `owed`; post-cut events are ignored by this barrier.
3. `cut.drain_all(quantum, &mut processor)` drains at most `owed` rows per block (retiring any empty predecessor blocking a successor), feeding `LanceShardProcessor::on_batch` → `ArrowProcessor`.
4. `cut.drain_all` invokes `LanceShardProcessor::on_flush()`:
   - Flushes `ArrowProcessor`'s partial batch into `WalCmd::Batch`.
   - Enqueues `WalCmd::Flush { reply }` and waits synchronously on `reply`.
5. `ShardWalWorker` coalesces and appends all queued batches up to the barrier via `WalAppender::append`, updates `confirmed_through_seq` & `confirmed_wal_pos`, and sends `Ok(ShardReceipt)` (or `Err(SinkError)` if frozen).
6. `LancePipeline::flush_wal()` returns `RunFlushReceipt { capture_id, drained_rows, shards: Vec<ShardReceipt> }` — or `Err(SinkError::PartialOrFrozen { ... })`.

### 7.2 Graceful Shutdown (`try_seal`) & Runtime Settlement

1. `pipeline.shutdown()` calls `ShardedDriver::shutdown_all()`.
2. Each OS driver thread loops `while !reader.try_seal()` (setting `pool.closed = true`, waking all `emit_blocking` credit waiters with `Refusal::Closed`, and verifying every leased block's `TryLock` is unlocked so no in-flight push can still commit).
3. Each driver drains every remaining committed row until `pool.free_blocks() == pool.allocated_blocks()`.
4. Each driver calls `processor.on_flush()` → flushes final `ArrowProcessor` batch → sends `WalCmd::Shutdown` (which flushes final batches if `Healthy`, or exits immediately without writing if `Frozen`).
5. All `K` OS driver threads join and return their `LanceShardProcessor`s.
6. **Runtime settlement BEFORE releasing `flock(EX)` (`native-storage-preflight0.gpt62s.md`):**
   - `LancePipeline::shutdown` calls `runtime.shutdown_timeout(...)` (or waits for all `ShardWalWorker` `JoinHandle`s AND shuts down the owned Tokio runtime, which joins Tokio's blocking pool where `object_store::local::maybe_spawn_blocking` executes!).
   - **Only after** the owned Tokio runtime has fully terminated are the `K` `ShardReservation` `File` handles dropped, releasing `flock(EX)` on `<table_root>/_tracing_lance/reservations/<shard_id>.lock`.
   - This guarantees `ArchiveOwner` can **never** observe an unlocked reservation while a local filesystem syscall from that shard is still in flight.

### 7.3 Independent Archive Owner & Compaction Separation

Producers **never** write to the Lance base table, **never** publish SSTables, and **never** run table compaction or WAL GC. A separate `ArchiveOwner` (independent OS process or dedicated maintenance task holding a single exclusive maintenance lock `<table_root>/_tracing_lance/archive.lock`) owns WAL → base publication:

- **Fair multi-shard rotation:** Discovers shards via `Dataset::list_mem_wal_latest_shard_ids()` plus historical shards from verified base receipts (`ArchiveView`). Rotates round-robin across all `K × M` shards (multiple OS shards per process × multiple processes) with a bounded budget (at most 1 data-bearing WAL entry per shard per turn) so one hot shard cannot starve quiet shards.
- **Unit of commit & receipt proof:**
  - Reads `WalTailer::read_entry(through_entry + 1)`, validates `epoch == 1`, table schema, `shard_id`, `capture_id`, and strictly consecutive `producer_seq`.
  - Computes a deterministic logical SHA-256 content digest over the decoded rows (canonical fixed column order, LE scalars including raw float bits, raw UTF-8, normalized `extra` entries — never hashing uncanonical Arrow IPC padding or dictionary IDs).
  - Appends the exact typed rows to the base dataset via `Dataset::append` with `WriteParams::with_transaction_properties` (`skip_auto_cleanup = true`), attaching `tracing-lance/native-range/1` (`source_id`, `capture_id`, `shard_id`, `prev_seq`, `prev_entry`, `final_seq`, `final_entry`, `row_count`, `digest_sha256`, `archived_utc_us`).
  - Re-scans the newly committed fragments to verify exact row count, sequence range, and logical digest, then `fsync`s committed fragment files, manifest, transaction file, and parent directories.
- **Safe WAL retirement (two strict gates from `native-storage-preflight0.gpt62s.md`):**
  - **Live shard slot `p`:** Retire canonical `[01]{64}.arrow` only after (a) verified & `fsync`ed base receipt covers `p`, (b) configured minimum retention window has elapsed since `archived_utc_us`, AND (c) `ArchiveOwner` has directly read and validated a data-bearing successor slot `q > p` of the same shard/epoch (proving the serial `WalAppender` has moved past `p`). Revalidate `p` against its receipt immediately before unlinking, then `fsync` the shard WAL directory.
  - **Final slot & crash-stage cleanup:** Acquire non-blocking `flock(EX|NB)` on the shard's permanent reservation file (if busy, defer). Under the lock, take an exact directory inventory via `util::shard_wal_path` / `util::wal_entry_filename`: archive any uncovered canonical suffix, unlink verified canonical files and any crash-left `.arrow.tmp.<uuid>` staging files (`experiments/native-producer-checks/wal-cut-README.md`), and `fsync` the directory. **Never delete** the shard manifest or reservation file (which preserves permanent non-reuse).
- **Compaction & history growth note:** `native-build-flight0.gpt62a.md` measured that `1,024` 1-row archive commits created 69 MB of cumulative manifests and took 17.32 s for a fresh strict cold audit (while quiet polls stayed at 16.8 µs p50). Because `trace-lance` defaults to `4,096`-row (or coalesced `16,384`-row) WAL entries, manifest/commit growth drops by **~4,000–16,000×** for equivalent row volume. Multi-entry coalesced archive commits and verified history checkpoints remain explicit future format work; never run silent upstream `Dataset::cleanup_old_versions` or `optimize::compact_files` while receipt-chain verification depends on retained transaction history.

### 7.4 Tailing & Resume Bookmarks Across WAL Retirement

- **Physical WAL coordinates are private:** `(shard_id, wal_pos, batch_idx, row_idx, epoch)` is strictly internal transport state (`experiments/wal-resume` proved physical offsets cannot survive WAL retirement).
- **Logical caller bookmark:**
  ```rust
  pub struct Bookmark {
      pub source_id: SourceId,
      pub accepted: BTreeMap<ShardId, u64>, // shard_id -> last caller-accepted producer_seq
  }
  ```
- **Unified cold-to-hot handoff per shard:**
  - `ArchiveView` pins a base version, walks verified receipts (caching immutable verified prefixes across polls), discovers even completely-archived shards with zero live WAL files, and yields ordered pages for `(shard_id, seq > accepted)`.
  - Once a shard catches up to its verified archive coverage `through_seq`, `MultiShardTailer` opens `WalTailer` at `through_entry + 1`, skipping any overlap where `row.producer_seq <= accepted[shard_id]`.
  - If `WalTailer::read_entry(pos)` returns `Ok(None)` mid-tail (racing retirement or at tip): refresh `ArchiveView` and check whether `ArchiveOwner` retired `pos` into the base table; if a higher slot `q > pos` exists, re-read `pos` and refresh `ArchiveView` before declaring a hole.
  - **Caller acceptance invariant:** Advance `Bookmark` only after the downstream consumer explicitly accepts each row/page — never on `WalTailer` fetch alone.

---

## 8. Concrete Rust API Sketch

```rust
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use trace_arrow::KnownKey;
use trace_driver::{ParkedWake, ShardedDriver, WaitStrategy};
use trace_event::{EventSlot, SiteDescriptor};
use trace_lease::{Config as LeaseConfig, Processor, Reader, ShardedPool};
use uuid::Uuid;

// --- Strongly-typed identifiers ---

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceId(pub Uuid);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CaptureId(pub Uuid);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShardId(pub Uuid);

// --- Schema & Codec Configuration ---

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtraCodec {
    /// Fixed `LargeBinary` column with `ARROW:extension:name = "lance.json"`.
    /// Ordered JSONB array of `[name, tag, value]` triples.
    TaggedJsonb,
    /// `List<item: Struct<name: Utf8!, val: Utf8!>!>` with materialized key names.
    ListStructUtf8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DictMaterialization {
    /// Default safe path: expand `Dictionary(UInt16, Utf8)` -> `Utf8` at WAL boundary.
    MaterializeUtf8,
    /// Opt-in (gated by Stage 0 Lance 14.0.3 preflight): preserve Arrow DictionaryArray.
    PreserveDictionary,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindPolicy {
    /// Reject startup if caller declares a KnownKey absent from the provisioned table.
    Strict,
    /// Route caller KnownKeys absent from the provisioned table into `extra`.
    DemoteUnknownToExtra,
}

#[derive(Clone, Debug)]
pub struct TableLayout {
    pub known_keys: Vec<KnownKey>,
    pub extra_codec: ExtraCodec,
    pub dict_mode: DictMaterialization,
    pub clock_unit: &'static str, // e.g. "us-utc" | "ns-monotonic" | "none"
}

// --- Source (provisioned local Lance dataset binding) ---

#[derive(Clone, Debug)]
pub struct Source {
    // canonical path, SourceId, validated TableLayout, Arrow SchemaRef
    /* private */
}

impl Source {
    /// Exclusively provision a brand-new local Lance dataset with empty schema-bearing
    /// base table, initialized `__lance_mem_wal` index (spec 0, keyless), and metadata.
    pub fn create(path: impl AsRef<Path>, layout: TableLayout) -> Result<Self, SinkError> {
        todo!()
    }

    /// Open an existing dataset and verify `tracing-lance.source-id == expected_id`
    /// and `tracing-lance.format == "trace-lance/1"`.
    pub fn open(path: impl AsRef<Path>, expected_id: SourceId) -> Result<Self, SinkError> {
        todo!()
    }

    pub fn source_id(&self) -> SourceId { todo!() }
    pub fn layout(&self) -> &TableLayout { todo!() }
}

// --- Producer / Pipeline Configuration & Durability Receipts ---

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailurePolicy {
    /// Freeze only the failing shard; sibling shards continue.
    FreezeShard,
    /// Close admission on all shards in this run on any uncertain/terminal shard error.
    FreezeRun,
}

#[derive(Clone, Debug)]
pub struct LanceSinkConfig {
    pub arrow_batch_size: usize,          // default: 4_096
    pub wal_max_rows_per_entry: usize,    // default: 4_096 (coalescing ceiling)
    pub wal_max_bytes_per_entry: usize,   // default: 4 * 1024 * 1024
    pub max_batch_age: Duration,          // default: 100 ms
    pub inflight_channel_cap: usize,      // default: 3 batches/shard
    pub tokio_worker_threads: usize,      // default: shards.clamp(1, 4)
    pub bind_policy: BindPolicy,          // default: BindPolicy::Strict
    pub failure_policy: FailurePolicy,    // default: FailurePolicy::FreezeShard
    pub driver_quantum: usize,            // default: 256
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardReceipt {
    pub capture_id: CaptureId,
    pub shard_id: ShardId,
    pub shard_idx: u16,
    pub confirmed_through_seq: u64,
    pub confirmed_wal_pos: u64,
}

#[derive(Clone, Debug)]
pub struct UncertainPublication {
    pub shard_id: ShardId,
    pub confirmed_through_seq: u64,
    pub attempted_seq_start: u64,
    pub attempted_seq_end: u64,
    pub attempted_wal_pos: u64,
    pub cause: String, // bounded, payload-free error summary
}

#[derive(Clone, Debug)]
pub enum ShardHealth {
    Healthy { confirmed_through_seq: u64, confirmed_wal_pos: u64 },
    FailedBeforePublication { confirmed_through_seq: u64, cause: String },
    Uncertain(UncertainPublication),
}

#[derive(Clone, Debug)]
pub struct RunFlushReceipt {
    pub capture_id: CaptureId,
    pub rows_drained_in_cut: usize,
    pub shards: Vec<ShardReceipt>,
}

// --- Low-level Processor (composable with trace_lease::FanOut) ---

pub struct LanceShardProcessor {
    // owns ArrowProcessor<LocalBatchSink>, LanceBatchAdapter, mpsc::Sender<WalCmd>,
    // Arc<ShardState>, first_pending_ns: Arc<AtomicU64>
    /* private */
}

impl<S: SiteDescriptor> Processor<EventSlot<S>> for LanceShardProcessor {
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) { todo!() }
    fn on_flush(&mut self) { todo!() }
}

// --- High-level Multi-Shard Pipeline ---

pub struct LancePipeline<P = LanceShardProcessor> {
    // capture_id, ShardedDriver<P>, Vec<ShardHandle>, owned tokio::runtime::Runtime,
    // deadline timer abort handle, Vec<ShardReservation> (dropped LAST after runtime shutdown!)
    /* private */
}

impl LancePipeline<LanceShardProcessor> {
    /// Validate schema, reserve `K` epoch-1 MemWAL shards under `flock(EX)`,
    /// start the private Tokio runtime + `K` serial `ShardWalWorker` tasks,
    /// and spawn `ShardedDriver` with `ParkedWake`.
    pub fn start<S: SiteDescriptor>(
        source: &Source,
        known_keys: &[KnownKey],
        readers: Vec<Reader<EventSlot<S>>>,
        config: LanceSinkConfig,
    ) -> Result<Self, SinkError> {
        todo!()
    }

    /// Execute finite `Cut` barriers across all `K` shards and await durable WAL receipts.
    pub fn flush_wal(&self) -> Result<RunFlushReceipt, SinkError> { todo!() }

    /// Inspect current per-shard health/durability without forcing a flush.
    pub fn shard_health(&self) -> Vec<(ShardId, ShardHealth)> { todo!() }

    /// Seal all pools (`try_seal`), drain remaining rows, flush healthy shards,
    /// join all OS threads, settle Tokio runtime & blocking pool, THEN drop `flock(EX)` locks.
    pub fn shutdown(self) -> Result<RunFlushReceipt, SinkError> { todo!() }
}

// --- Independent Archive Owner & Tailing Bookmark ---

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bookmark {
    pub source_id: SourceId,
    pub accepted: BTreeMap<ShardId, u64>,
}

pub struct ArchiveOwner { /* private */ }

impl ArchiveOwner {
    pub fn open(source: &Source, policy: ArchivePolicy) -> Result<Self, SinkError> { todo!() }
    /// Bounded round-robin pass: discover shards, archive <=1 entry/shard, verify, retire eligible WAL + crash stages.
    pub fn step(&mut self) -> Result<ArchiveStepProgress, SinkError> { todo!() }
}
```

### 8.1 End-to-End Composition Example

```rust
let source = Source::create("/var/lib/traces/app.lance", TableLayout {
    known_keys: vec![KnownKey::u64("latency_us"), KnownKey::bool("ok"), KnownKey::dict_str("route")],
    extra_codec: ExtraCodec::TaggedJsonb,
    dict_mode: DictMaterialization::MaterializeUtf8,
    clock_unit: "us-utc",
})?;

let (pool, readers) = ShardedPool::new(4, LeaseConfig::growable(16, 128, 1024, 64 * 1024));
let layer = trace_capture::TracingLayer::sharded(
    pool.clone(),
    trace_event::WallClock,
    trace_capture::DeliveryPolicy::Authoritative,
    false,
);
let pipeline = LancePipeline::start(
    &source,
    &source.layout().known_keys,
    readers,
    LanceSinkConfig::default(),
)?;

// ... application runs with `layer` installed ...

let receipt = pipeline.flush_wal()?;   // finite Cut -> Arrow -> WalAppender -> confirmed WAL receipts
let final_receipt = pipeline.shutdown()?; // try_seal -> drain -> settle Tokio -> release flock(EX)
```

---

## 9. Open Design Trade-Offs

| # | Trade-off | Option A | Option B | Current Recommendation |
|---|---|---|---|---|
| 1 | **Workspace membership** | `exclude = ["experiments", "crates/lance"]` with own `Cargo.lock` | Add to `members` with `default-members` excluding `crates/lance` | **Option A** first so root `cargo test --workspace` stays `protoc`-free; re-evaluate if Lance drops `protoc` or CI standardizes toolchains. |
| 2 | **`callsite` & `DictStr` storage** | Materialize `Dictionary(UInt16, Utf8)` → `Utf8` in `LanceBatchAdapter` | Persist Arrow `Dictionary(UInt16, Utf8)` directly in Lance WAL/base | **Option A** default (immune to cross-shard/restart dict ID drift; Lance v2.2 auto-encodes `Utf8` pages). Benchmark Option B in Stage 0 preflight. |
| 3 | **Typed vs stringified `extra`** | Adapt current `trace-arrow` stringified `extra` (`[name, "utf8", val]`) | Add typed `extra` builder mode in `trace-arrow` preserving `ScalarTag`/`SpillTag` | Start with **Option A** over `TaggedJsonb` (zero changes to `trace-arrow`), then add **Option B** seamlessly with zero physical Lance schema break! |
| 4 | **`capture_id` + `shard_id` columns** | Store both `capture_id: Utf8` and `shard_id: Utf8` on every row | Store only `shard_id: Utf8` and map `shard_id -> capture_id` via manifest metadata | **Option A**: SQL queries (`WHERE capture_id = ...`) work directly on plain Lance scans without metadata joins; constant-per-batch strings compress to negligible bytes. |
| 5 | **Tokio runtime topology** | 1 shared multi-thread runtime (`min(K, 4)` workers) inside `LancePipeline` | 1 dedicated `current_thread` Tokio runtime per shard | **Option A**: keeps thread count bounded for high `K` and shares Tokio's blocking pool cleanly; still settles completely before dropping `flock(EX)`. |
| 6 | **`trace-driver` flush concurrency & idle deadlines** | Keep `trace-driver` untouched; sequential `flush_all` + external deadline timer | Add `DriverHandle::begin_flush` (parallel `flush_all`) + `Processor::on_idle` | Start with **Option A** (zero core edits for MVP), then land **Option B** as a clean additive PR to `trace-driver` before performance qualification. |
| 7 | **`trace-event` 16-bit thread prefix** | Keep existing `(u16 << 48) \| u48` `next_stamp()` | Checked thread-slot allocation / warning on >65,535 threads | Document the 65,535-thread-per-process limit now; add checked thread-ID recycling in `trace-event` if short-lived thread churn is targeted. |
| 8 | **Local `flock` under `#![forbid(unsafe_code)]`** | Use Rust stdlib `std::fs::File::try_lock()` | Use `fs2`/`rustix` for explicit Linux `flock(2)` semantics | Verify in Stage 0 that `std::fs::File::try_lock()` on Linux maps to `flock(2)` (OFD/per-open-fd, NOT POSIX `fcntl` process-wide release-on-close!) before relying on it for same-process tests. |

---

## 10. Staged Implementation & Verification Plan

Every stage maintains `#![forbid(unsafe_code)]`, `cargo clippy --all-targets -- -D warnings`, and exact row-conservation / ordering assertions.

### Stage 0 — Lance `=14.0.3` Preflight Gates (Zero Product Code Yet)
1. **Dictionary round-trip probe:** Test `WalAppender::append` + `WalTailer::read_entry` + `Dataset::append` + `Dataset::scan` across two shards whose `Dictionary(UInt16, Utf8)` batches assign conflicting integer codes (`0 -> "a"` vs `0 -> "b"`). Decide whether `PreserveDictionary` is safe or `MaterializeUtf8` stays mandatory.
2. **Rust `lance.json` round-trip probe:** Verify `lance_arrow::json::json_field("extra", true)` + `encode_json` through direct `WalAppender::append` → `WalTailer::read_entry` → `Dataset::append` → fresh `Dataset::scan` (handling both `lance.json` and `arrow.json` readback).
3. **Lock semantics probe:** Confirm `std::fs::File::try_lock()` on Linux enforces per-open-file-description exclusion (`flock(2)`) even when opened twice within the same process (essential for in-process `ArchiveOwner` tests).

### Stage 1 — Core `crates/lance` Producer (`Source`, `LanceBatchAdapter`, `ShardWalWorker`, `LanceShardProcessor`)
1. Implement `Source::create` / `Source::open` with atomic directory reservation, empty schema-bearing base table, `__lance_mem_wal` init, metadata validation, and non-reuse shard reservations.
2. Implement `LanceBatchAdapter` (prepending `capture_id`, `shard_id`, `producer_seq`, materializing `extra` via `ArrowProcessor::extra_keys()`, expanding `Dictionary`, padding unconfigured `KnownKey` columns via `new_null_array`).
3. Implement `ShardWalWorker` over direct serial `WalAppender::append` with `(wal_max_rows_per_entry, wal_max_bytes_per_entry)` coalescing/slicing and `ShardHealth` state machine.
4. **Verification gates:**
   - Single-shard `DirectSite` + `TracingLayer` → `flush_wal()` → independent `WalTailer` reads exact rows while base dataset remains empty.
   - Narrow writer → wide table (`new_null_array` padding) succeeds; wide writer → narrow table fails fast under `BindPolicy::Strict` with zero shard side effects and routes cleanly to `extra` under `DemoteUnknownToExtra`.
   - Two shards interning different `extra` keys at `key_sym = 0` read back with exact uncorrupted string names.

### Stage 2 — Multi-Shard `LancePipeline`, Dual Delivery & Fault Injection
1. Wire `ShardedPool` + `ShardedDriver` (`ParkedWake`) + `LancePipeline` (`K = 4` shards), plus quiet deadline timer (`max_batch_age`) and `FanOut<MetricsProcessor, LanceShardProcessor>` test.
2. **Verification gates:**
   - **16-thread stress conservation:** 16 emitter threads (`Authoritative` + `TracingLayer::sharded`), continuous load + concurrent `flush_wal()` calls → finite `Cut` returns in bounded time, zero lost rows, strictly consecutive `1..=N_s` per shard, cross-shard span `(capture_id, stamp/related)` join intact.
   - **Observability shedding:** Artificial WAL delay + `DeliveryPolicy::Observability` → emitters never block, `DropStats::no_grant > 0`, admitted rows remain gap-free in WAL.
   - **Uncertain PUT fault injection (`native-storage-preflight0` gate):** Inject error *after* canonical `.arrow` file is hard-linked and before returning from `append`. Drive another batch, `flush_wal()`, and `shutdown()`. Assert: shard freezes immediately, **only** the original physical slot exists (no duplicate at `p + 1`), no higher `producer_seq` or stop marker emitted, `flock(EX)` held until runtime settles.
   - **Pre-publication error gate:** Inject `u64::MAX` sequence overflow / pre-write failure; assert `FailedBeforePublication` and zero on-disk slot created.

### Stage 3 — `ArchiveOwner`, Crash Reclamation & `MultiShardTailer`
1. Implement `ArchiveOwner` (`archive.lock`, round-robin shard queue, deterministic SHA-256 content digest, `Dataset::append` + `tracing-lance/native-range/1` receipt, fragment re-scan verification, explicit `fsync`).
2. Implement live `p` retirement (requiring validated successor `q > p` + retention window) and final-slot + crash-left `.arrow.tmp.<uuid>` reclamation under `flock(EX|NB)`.
3. Implement `ArchiveView` + `MultiShardTailer` + logical `Bookmark` resume across WAL retirement and late-joining shards (including an entirely archived shard with zero live WAL files).
4. **Verification gates:**
   - Real child-process `SIGKILL` before and after hard-link: verify zero orphan staging inodes after `ArchiveOwner` reclamation, exact logical rows recovered once, and live-lock refusal while child is alive.
   - Offline resume test matching `native-build-flight0`: bookmark `{S0: 41, S1: 7}`, retire `S0`'s WAL, keep `S1`'s hot suffix, run and fully archive `S2` offline → reopened reader delivers exact suffixes for `S0`, `S1`, discovers `S2` from base receipts alone, and follows new hot `S1` rows with zero duplicates or skips.

### Stage 4 — Throughput & Latency Benchmarks
Benchmark `crates/lance` on local NVMe/tmpfs against the existing workspace baselines (`experiments/DRIVER.md`):
- **Arrow-only ceiling reference:** 83.32 M rows/s across 4 shards (`tls-capture-driver`).
- **Measure & publish:**
  1. End-to-end 4-shard sustained throughput (`DirectSite` and `TracingLayer`) into Lance MemWAL at `wal_max_rows_per_entry = 4_096` and `16_384` (rows/s, MB/s, emitter p50/p99 ns, WAL entry size).
  2. Sparse event-to-`WalTailer` visibility latency with `ParkedWake` + `max_batch_age`.
  3. Finite `flush_wal()` p50/p95 latency under 16-thread continuous load (before and after parallel `ShardedDriver::flush_all`).
  4. `ArchiveOwner` quiet-poll latency vs cold reopen time across 100 / 1,000 / 10,000 archived 4,096-row entries.
