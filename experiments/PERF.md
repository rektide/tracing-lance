---
type: PerformanceGuide
title: Multi-core cache-respecting collection — costs, Tracy comparison, and next steps
description: Engineering notes from the tls-batch, tls-stop-slot, tls-grants, and tls-lease experiments compared against Tracy's collector architecture, plus a roadmap into zero-copy Arrow and known-key symbol encoding.
resource: /experiments/PERF.md
status: living
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-12 }
sources:
  - { resource: /experiments/tls-lease/README.md, title: Cache-isolated rtrb block leasing, membarrier hazard leases, 64B events, and boxcar growth }
  - { resource: /experiments/tls-grants/README.md, title: Block-ID grant baseline and equal-capacity comparison }
  - { resource: /design/tracing/tls-batch-instrumentation0.gpt63a.md, title: 168-trial routing, reader placement, and scoped Arc dispatch controls }
  - { resource: /design/tracing/tls-batch-build0.gpt63a.md, title: Allocation witness and Registry extension overhead }
  - { resource: /design/tracing/tls-performance-handoff0.gpt63a.md, title: Event-sourcing acceptance criteria and cost centers }
  - { resource: /experiments/field-features/README.md, title: Arrow/Lance schema evolution and runtime mapper experiments }
---

# Multi-Core Collection Performance Notes (`experiments/PERF.md`)

This document distills what our multi-core ingress experiments (`tls-batch` → `tls-stop-slot` → `tls-grants` → `tls-lease`) and a source-level comparison against **Tracy** (`wolfpld/tracy`) established about where every nanosecond goes, what actually matters on real hardware, and how the established base architecture grows into Arrow and other downstream processors.

---

## 1. Per-Event Cost Anatomy (Where Time Actually Goes)

On a 16-logical-CPU Zen 3 (Ryzen 7 5800X), a real `tracing` callback (`open` / `event` / `close`) spends time in four distinct layers:

| Layer | Typical cost (16T) | Dominant cause | Biggest lever |
|---|---:|---|---|
| **1. `tracing` dispatch** | **~100–225 ns** | Scoped `Dispatch::new` clones & drops a shared `Arc` per span across all 16 cores (`442 → 216 ns` in [`tls-batch-instrumentation0`](../design/tracing/tls-batch-instrumentation0.gpt63a.md#L123); `220 → 128 ns` in [`tls-lease`](tls-lease/README.md#3-real-tracing-workload-16-threads--80000-triples--3840000-rows-lossless)). | Use static/global dispatch in production, or offer a direct non-`Registry` emitter API alongside `Layer`. |
| **2. `Registry` + visitor** | **~80–130 ns** | `sharded-slab` span lookup, per-span `RwLock`, `Box<Tracked>` extension alloc/free (1 alloc+free per span), `Visit` dynamic dispatch. | Avoid `Registry` for ultra-low-latency direct emitters; keep `Layer` for ecosystem compatibility. |
| **3. Payload copy / bandwidth** | **~5–35 ns** | 336 B `Observation` dirties **5.25 cache lines** on producer + reader; 64 B `CompactEvent` fits in **1 cache line** (272 B of `Observation` was 4 inline 32 B strings). | **64 B inline header + out-of-line spill** (or byte-framed blocks). |
| **4. Transport synchronization** | **~4–15 ns** | Uncontended L1-Modified `TryLock` (`~8–10 ns`) vs. 0-RMW `membarrier` hazard-lease (`~4–5 ns` direct, `~14–15 ns` with TLS + `boxcar` lookup). | **Eliminate false sharing first** (saved 30–80 ns!), drain zero-copy via `as_slices()`, skip free blocks via bitmask. |

**Rule of thumb:** Never optimize a 5 ns synchronization trick before verifying that (a) no reader load shares a cache line with a writer store, (b) payload size is 1–2 cache lines, and (c) `tracing`/`Registry` isn't dominating 85% of the profile.

---

## 2. Architecture Comparison vs. Tracy (`wolfpld/tracy`)

Tracy is a gold-standard high-speed collector. Comparing its source (`public/client/tracy_concurrentqueue.h`, `TracyProfiler.hpp/.cpp`, `common/TracyQueue.hpp`) directly against our `rtrb` block-leasing architecture clarifies which tricks we **should** adopt and which trade-offs we **deliberately reject**:

| Dimension | Tracy | Our `rtrb` Leasing Service (`tls-lease`) | Engineering verdict |
|---|---|---|---|
| **Memory model** | **Unbounded**: 2 MiB blocks (`64K × 32 B`) grow dynamically per thread via `rpmalloc`. | **Bounded / capped growth**: `boxcar::Vec` grows `rtrb` blocks up to a configured ceiling. | Our problem is strictly harder—we prevent OOM and bound RSS under slow sinks or thread churn. |
| **Parked threads** | Pins ≥ 2 MiB per live parked thread until thread exit (prefix still drains). | **Reclaims partial blocks** from parked living threads via pressure + age recall. | Major win for Tokio/async/server workloads with many quiet threads. |
| **Emitter hot path** | 0 RMWs, 0 locks: `ExplicitProducer` in TLS + 1 Release store of `tailIndex` (`~3–6 ns`). | Safe `TryLock` in L1 M (`~8–10 ns`, `#![forbid(unsafe_code)]`) or `hazard_direct` + `membarrier` (`~4–5 ns`). | Both are well below `tracing` overhead; safe `TryLock` is the better portable default. |
| **Slot footprint** | Strictly **32 B** (`QueueItemSize == 32`); dynamic text out-of-line via `rpmalloc`; static `SourceLocationData*` lazy-queried. | **64 B** `CompactEvent` (1 cache line) + out-of-line spill; static `&'static Metadata` kept by pointer. | Keep the core slot ≤ 64 B; factor `thread_id`/context into the block header once per grant (like Tracy's `ThreadContext`). |
| **Consumer drain** | **Zero-copy slice visitor** (`processData(ptr, len)`, up to 8,192 items) mutating/encoding in place. | **Zero-copy `ReadChunk::as_slices()`** + partial `commit(k)` + active-bitmask skipping. | **Adopted!** Cuts reader CPU 3–5× and lets multiple processors share one cache-warm pass. |
| **Cross-thread order** | Per-thread FIFO + `rdtsc`; falls back to **global mutex** (`m_serialLock`) for `TRACY_FIBERS`, locks, allocs. | **Lock-free per-`Cursor` FIFO across block spills & thread moves** via `previous` link. | Movable `Cursor` + predecessor link solves ordered stream handoff without a global mutex. |
| **Overload semantics** | Never refuses (grows until OOM). | **Fallible owned API**: `Err((Refusal, T))` returns `T` intact (no re-formatting). | Essential for supporting both lossy observability and lossless event-sourcing sinks. |

---

## 3. Core Hardware & Concurrency Lessons

### Lesson 1: False sharing dwarfs atomic RMW cost
In `tls-grants`, placing `loan: TryLock<WriteEnd<T>>` (40 B) and `previous: AtomicU64` (8 B) inside the same `#[repr(align(128))]` struct put them on the **same 64 B cache line**. Every reader poll of `previous` downgraded the emitter's `loan` line from **Modified → Shared**, causing 30–80 ns RFO stalls on every `offer()`.

Separating `WriterLine` and `MetaLine` onto distinct 128 B cache lines—and caching `previous` on the reader's `Head<T>` after grant discovery—immediately took 16-thread `64×64` raw throughput from **36.9 → 102.1 M rows/s** (and `64×1024` 64 B up to **269–679 M rows/s**) with **zero `unsafe`**.

### Lesson 2: Indirection beats synchronization if you aren't careful
Zero-RMW `membarrier` (`hazard_direct`) proved you *can* get **4.3–5.5 ns** per event with parked-thread reclamation. However, when the hot path did a TLS lookup + two `boxcar::Vec` bucket lookups (`hazard_lease`), those extra pointer chases cost ~8–10 ns—making the zero-RMW path *slower* than a flat cache-isolated `TryLock`!

- **Takeaway:** Keep the **100% safe, cache-isolated `TryLock` over `rtrb` + `boxcar::Vec`** as the default core (caching the `WriterLine` reference/index cleanly). Reserve `membarrier` + cached raw pointers for a specialized non-`Registry` emitter only if profiling proves `TryLock` is the bottleneck.

### Lesson 3: Two distinct recall tensions — Emitter Pressure vs. Reader Age
Blind periodic recall (e.g. every 256 sweeps) is the worst of both worlds: it wastes CPU/barriers yanking active hot blocks and still reacts too slowly under sudden burst fragmentation. Separating the two mechanisms cleanly solved both:
- **Emitter-signaled pressure recall:** When `grant()` sees remaining free bits fall below a watermark (or hits `NoGrant`), it flips `pressure: AtomicBool` on the slow path. The reader immediately recalls any **quiet** (`idle_sweeps >= 1`) empty blocks—never yanking a block that just delivered rows this sweep.
- **Reader age-based recall:** Each `Head<T>` counts consecutive empty sweeps (`idle_sweeps`). Quiet partial blocks exceeding `idle_recall_sweeps` are recalled automatically in the background, returning memory from parked threads without waiting for exhaustion.
- **Zero-barrier full retirement:** When `head.extracted == depth`, all slots in that grant are already consumed and the cursor's quota is 0—retirement needs no recall barrier at all.

### Lesson 4: Production block sizing + zero-copy growth (`boxcar::Vec`)
64-slot blocks are great for forcing wrap/spill races in tests, but far too small for production:
- Moving from `64 × 64` to `64 × 1024` / `64 × 2048` (64–128 KiB per 64 B block) slashes directory CAS turnover by 16–32× and gives `ReadChunk::as_slices()` large contiguous slices to feed downstream encoders.
- **`boxcar::Vec`** provides lock-free, address-stable, zero-copy segmented growth (no reallocating or moving existing `rtrb` blocks), letting a pool start small (e.g. 16 blocks) and grow smoothly on burst pressure up to a configured memory cap.

### Lesson 5: Single-reader scaling ceiling
Even with zero-copy slice draining, one reader core has a physical ceiling (and downstream encoding/compression/WAL I/O is far heavier than empty draining). Because `(Pool, Reader)` is self-contained, scaling beyond one reader core is just **sharding into `K` independent `(Pool, Reader)` instances** (e.g. per NUMA node / L3 CCX / processor worker), keeping coherence traffic inside one L3 domain.

---

## 4. Growing Forward: Pluggable Processors, Arrow, and Known-Key Symbol Encoding

With the base transport architecture established (`boxcar::Vec` growable `rtrb` block leasing + cache-isolated per-cursor ordered streams + zero-copy `visit_slices`), the framework cleanly separates **collection** from **processing**:

```text
  [Emitters: tracing::Layer | Direct EventSource | Metrics]
                         │  offer(&mut cursor, Event) -> Result<Admission, (Refusal, Event)>
                         ▼
  [Leased rtrb Block Pool (boxcar::Vec + pressure/age recall)]
                         │  visit_slices(|ctx, s1: &[Event], s2: &[Event]| -> consumed)
                         ▼
  [Processor Pipeline (1 cache-warm pass over &[Event])]
     ├── Arrow / Lance RecordBatch Builder (known-key columns + symbol dict + spill)
     ├── Metrics / Histogram Aggregator (inspects &[Event], drops/folds in place)
     ├── OTLP / Tracy-style Compressed Wire Emitter
     └── In-Memory Ring / Flight Recorder
```

### Getting started with Arrow: Known Keys → Compact Symbols & Typed Columns

Rather than converting every `tracing` field name string into a generic `List<Struct>` or JSON blob on every row (which was a major allocation and serialization cost in the original `capture` path), the processor layer can iterate cleanly in three stages:

1. **Stage 1 — Callsite & Symbol Registry (Tracy's `SourceLocation` trick, in Rust):**
   - Every `CompactEvent` already carries `site: &'static Metadata<'static>` (an 8-byte static pointer!).
   - The Arrow processor maintains a local pointer-keyed map `HashMap<usize, CallsiteId>` (`u16`/`u32`): the **first** time it sees a callsite pointer, it interns `(target, name, level, file, line)` into an Arrow `DictionaryArray` (or sidecar symbol table) and caches the `CallsiteId`. Every subsequent row from that callsite writes a single `u16`/`u32` integer—zero string hashing or UTF-8 copying!
   - The same works for **field names** (`&'static str` pointer → `SymbolId(u16)`).

2. **Stage 2 — Known-Key Schema Promotion (Typed Fast Columns + Spill Fallback):**
   - Register a small table of **recognized keys** at startup (e.g. `http.status_code -> u16`, `latency_us -> u64`, `user_id -> Utf8/Dict`, `ok -> bool`, `trace_id -> FixedSizeBinary(16)`—building on [`runtime-mappers0`](../design/tracing/runtime-mappers0.gpt62a.md) and [`field-features`](field-features/README.md)):
     - **Option A (Processor-side recognition — simplest first step):** `CompactEvent` stays tiny and generic; during `visit_slices`, the Arrow builder matches field keys (via cached `CallsitePlan` per `&'static Metadata` so field-name matching runs **once per callsite**, not once per row!) and scatters recognized fields straight into dedicated Arrow primitive/dictionary builders (`UInt64Builder`, `StringDictionaryBuilder`), sending unrecognized fields to a fallback `extra` JSONB/Map column.
     - **Option B (Capture-side symbol encoding — fastest hot path):** A precompiled/registered `SymbolTable` maps known `&'static str` keys (or callsite field indices) to compact `u16` `KeySym` IDs right inside the `Visit` callback, so even out-of-line spill entries carry `(KeySym, Value)` instead of string slices.

3. **Stage 3 — Zero-Copy Arrow Batch Construction from `visit_slices`:**
   - Because `visit_slices` hands the Arrow processor contiguous slices `&[CompactEvent]` (typically 128–2,048 rows at a time), the builder appends straight into pre-sized Arrow column builders (`PrimitiveBuilder`, `StringDictionaryBuilder`) and only calls `finish()` when hitting the batch row/byte/deadline threshold—with **zero intermediate `Vec<Observation>` allocation**.
   - Once the Arrow `RecordBatch` is built, it can feed **any** Arrow-native consumer: Lance MemWAL, Parquet files, Arrow Flight / IPC streams, or DataFusion live queries.
