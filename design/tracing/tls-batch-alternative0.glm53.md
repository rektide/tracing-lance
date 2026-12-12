---
type: DesignProposal
title: TLS batch ingress — the block is the lease and the batch
description: A competing high-concurrency ingress design; one preallocated leaked block pool, a single-word per-block write lease, safe-Rust atomic-word row storage, central steal-and-cut publication into one awaited native append.
resource: /design/tracing/tls-batch-alternative0.glm53.md
status: draft
generated: { by: 'model:zai-coding-plan/glm-5.3#max', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95db447affezoZQ3oWmaY8TlZ', title: Drafted the competing leaseword design from production code, prior papers, and pinned dependency sources; checked and committed the document }
  - { resource: /design/tracing/tls-batch-libraries0.gpt62s.md, title: "Library study: sharded-sink, parkring, rtrb handoff limits and the design checks left to tracing-lance" }
  - { resource: /capture/src/capture.rs, title: Layer callbacks, TLS thread token, reentrancy guard, and owned-row construction today }
  - { resource: /capture/src/worker.rs, title: Current bounded mutex FIFO, batch bounds, barrier, single awaited native append, and drop counters }
  - { resource: /capture/src/mapping.rs, title: Typed visitors, FieldWriter bounds, deferred rendering, and omission accounting on the emitter }
  - { resource: /capture/src/lib.rs, title: Producer source surface and error shape }
  - { resource: /storage/native/src/wire.rs, title: native/2 columns, payload bounds, Arrow encoding of observations }
  - { resource: /SCHEMA.md, title: Column contract, occurrence identity, and tracing coverage limits }
  - { resource: /capture/README.md, title: "Capture guide: routing, drops, markers, and queue behavior" }
  - { resource: /ROADMAP.md, title: Epic outline and the long-history entry-cost motivation }
  - { resource: /design/tracing/driver-scheduling0.gpt62a.md, title: Driver, visit, deadline, and wake vocabulary for the central loop }
  - { resource: /design/tracing/span-id-rollover0.gpt62s.md, title: Registry slot reuse and why capture-local span keys stay }
  - { resource: /Cargo.lock, title: Pinned lance 14.0.3, arrow-buffer 58.4.2, bytes 1.12.2 }
  - { resource: 'https://docs.rs/crate/lance/14.0.3/source/src/dataset/mem_wal/wal.rs', title: WalAppender serializes batches and atomic-PUTs one entry; buffers are not retained after the awaited append }
  - { resource: 'https://docs.rs/arrow-buffer/58.4.2/arrow_buffer/struct.Buffer.html', title: "Buffer::from_bytes and From<Bytes> enable zero-copy wrapping of static slices" }
  - { resource: 'https://docs.rs/bytes/1.12.2/bytes/struct.Bytes.html', title: "Bytes::from_static wraps a static slice without allocation" }
---

# TLS batch ingress — the block is the lease and the batch

**One 8-byte word per block performs admission, publication, theft, and recycling.** A fixed, preallocated, deliberately *leaked* pool of column-shaped blocks hands every emitting thread a `&'static Block` through a destructor-free TLS handle; rows are reserved, written, and committed with two uncontended `compare_exchange` calls against that block's single *leaseword*; a single central collector scans lanes, *steals* committed prefixes out from under living-but-silent writers, wraps the blocks' scalar columns as Arrow arrays with zero copy, and awaits one native append per cut. The silence requirement — harvest committed data from a parked living thread with no further activity, not even a destructor — is met by construction: nothing the emitter owns ever needs to be dropped, and the steal never consults the writer.

This is a *competing* design for the requested seeds. It keeps the skeleton (fixed global pool, cheap TLS handle and local cursor, no unbounded per-thread buffers, one central read head, detach partial blocks, one awaited native append) and **replaces the mechanism**: no `ArcSwap`, no refcounted block ownership, no hazard pointers, no per-lane mutex, no descriptor ring. The speculative seeds each have a home below: the revocable write lease *is* the leaseword; "null-out now writing" is a protocol state; the per-row commit frontier is the leaseword's cursor half; the free pool, read head, and scheduling policy are three separately-owned structures.

## Ground: what a row costs today

At product revision `vrmsloru`, one observation on an emitting thread pays, per row:

| Stage | Cost today (emitter thread) | Where |
|---|---|---|
| Build owned `Observation` | ~8–12 heap allocations: `kind`, `level`, `target`, `name`, plus per-field `name`, `slot`, `value` strings and `Vec` growth — even though `kind` has 9 values, `level` 5, and `target`/`name`/`module_path`/`file` are `&'static str` from `Metadata` | [`capture.rs`](/capture/src/capture.rs#L127-L143) |
| Validate payload | `validate_payload` *serializes the whole row into a fresh `Vec` to measure it* (`row_bytes`, plus a JSON pass for the tagged codec) — the row is serialized once to measure and again to publish | [`wire.rs`](/storage/native/src/wire.rs#L293-L325) |
| Offer | `Box<Observation>`, `try_lock` on **one** global mutex per capture run; contention drops the row outright; `notify_one` on a condvar (a futex wake whenever the worker is parked) | [`worker.rs`](/capture/src/worker.rs#L295-L315) |
| Worker side | Pops rows one at a time under the same mutex, re-reads every owned row to build Arrow via `encode`, awaits one append per 32-row batch | [`worker.rs`](/capture/src/worker.rs#L535-L593) |

The known failure at high concurrency is not throughput of the worker — it is that *every* row crosses one mutex with the writer, and a writer holding the lock while moving rows drops unrelated events (`DropReason::Contended`), with [documented loss](/capture/README.md#why-rows-were-dropped) even when space is free. The [library study](/design/tracing/tls-batch-libraries0.gpt62s.md#design-checks-these-apis-leave-to-tracing-lance) concludes that no available ring both transfers owned blocks and lets the worker repossess from a parked producer: the ownership problem is ours either way.

## The design in one pass

```mermaid
flowchart LR
    emitter["emitter thread: TLS handle (Copy, no Drop)"]
    reserve["reserve: CAS leaseword COMMIT to INPROG"]
    rowwrite["write typed row: scatter into block columns + var arena"]
    commit["commit: CAS leaseword INPROG to COMMIT"]
    fullclose["block full: CAS to CLOSED, self-serve the spare via lane word"]
    collector["central collector: scan lane words round-robin"]
    steal["steal: CAS leaseword to STOLEN, swap cur/spare in the lane word"]
    convert["convert: wrap scalar columns zero-copy, gather strings/fields, assign producer_seq"]
    append["await ONE native append of all cut batches"]
    recycle["recycle: resolved+appended blocks back to the free stack"]

    emitter --> reserve --> rowwrite --> commit --> emitter
    emitter --> fullclose --> collector
    collector --> steal --> convert --> append --> recycle
    recycle -.-> "spare install" .-> emitter
```

### Ownership: leak the pool, never drop anything

```rust
struct Pool {
    blocks: &'static [Block],   // Box::leak once, sized and pre-faulted at start
    lanes:  &'static [Lane],    // Box::leak once, L entries
    free:   FreeStack,           // lock-free Treiber stack of block slot ids
}
```

The pool is allocated once (per process, shared across runs; see [memory credits](#memory-credits-and-pool-sizing)) and **leaked**. `&'static` references into it are honest forever. Consequences, in order of importance:

- **The silence constraint is structural.** A TLS handle is `Cell<Handle>` where `Handle: Copy` holds `{ lane: u16, epoch: u30, slot: u16, gen: u27 }` plus the cached `rows`/`var` cursors. No `Drop` type is registered for the thread-local, so a thread that parks forever costs literally nothing and owes nothing: no destructor, no final notification, no tombstone. Harvest does not consult it.
- **Zero-copy Arrow is safe Rust.** `bytes::Bytes::from_static(&block.col_captured_us)` → `arrow_buffer::Buffer::from_bytes` → `ScalarBuffer` → `UInt64Array` wraps pool memory without allocation, copy, or `unsafe` ([`Buffer::from_bytes`](https://docs.rs/arrow-buffer/58.4.2/arrow_buffer/struct.Buffer.html) exists in the pinned 58.4.2). The batch holds `&'static` bytes: even if Lance retained them, the pool cannot dangle — which is what makes a *fixed* pool compatible with handing buffers to native code.
- **Recycling is a protocol decision, never a lifetime decision.** Blocks are reused only through the leaseword states below; the pool's immortality removes all use-after-free classes and replaces them with one bounded problem: *when is it safe to overwrite a stolen block?* — answered by the retire rule.

This directly replaces `ArcSwap`. Arc-swap solves "swap a shared pointer safely," but our pointer never needs revocation-by-refcount: the storage is immortal, so the swap primitive degenerates to one atomic word, and every hazard-pointer publication and refcount hop the general-purpose container would pay per row is simply absent. What `ArcSwap` does *not* solve — the torn in-progress row, the lost/duplicated commit, the recycling proof — is the actual hard part, and it is solved by the leaseword protocol instead.

### The leaseword: one word, four verbs

Every block begins with a cache-aligned `AtomicU64`:

```text
W (u64):  [ gen:27 | flags:3 | rows:12 | var:22 ]
flags:    writer state COMMIT(0) | INPROG(1) | CLOSED(2) | STOLEN(3), plus RESOLVED bit
rows/var: the per-row commit frontier: count of committed rows and committed var-arena bytes
          (rows caps R_max at 4,095; larger blocks buy arena, not row slots)
```

Header continues in the same cache line: `torn_rows: u32`, `torn_var: u32` (the pre-reservation frontier, valid while INPROG), `lane: u16`, `slot: u16`, padding to 64 B.

**Emitter protocol, per row** (steady state; all RMWs uncontended because the block is single-writer):

1. **Reserve.** `W.compare_exchange((gen, COMMIT, rows, var), (gen, INPROG, rows+1, var+need))`. The single CAS atomically claims one fixed slot in every scalar column, one slot in every offsets column, and `need` bytes of the var arena, and checks capacity for all of them at once. Before the CAS, store `torn_{rows,var}` (the old pair) into the header — plain stores, ordered by the CAS's release.
2. **Write.** Scatter the row: ~8 typed stores into per-column arrays (`captured_us` u64, `kind` u8, `level` u8, `null_flags` u16, `line` u32, four u64 id columns, 16-byte `related_capture`), 6 × u32 offsets, then memcpy the bounded strings and the fields blob into the var arena at the reserved range. Zero allocation; every bound the mapper checks today (`MAX_TEXT`, `MAX_BYTES`, `MAX_FIELD_NAME`, `MAX_FIELDS`) is checked before the reserve with the same code.
3. **Commit.** `W.compare_exchange((gen, INPROG, rows+1, var+need), (gen, COMMIT, rows+1, var+need))`. This is the per-row commit frontier: one word's low 37 bits now say exactly how far the block's committed prefix reaches.

A failed reserve means one of three things, each with a distinct recovery: *capacity* → close the block and self-serve the spare; *gen/state mismatch* → the block was stolen under us → redo (below); *closed run* → drop with the existing counter taxonomy. One window needs its own rule: between the collector's `W`-CAS and its `P`-CAS, `P.cur` still names the stolen block. An emitter arriving there fails its reserve on gen, re-reads `P`, and finds the stale `cur`; it spins on `P` with a small bounded budget (the collector's `P`-CAS is nanoseconds away), and on budget exhaustion counts a handoff-race drop or, in lossless mode, parks on the lane futex that the `P`-CAS wakes. Cost per row beyond the mapper: **two uncontended `lock cmpxchg` (~5–15 ns each on x86-64, line resident in the emitter's L1 in Modified state), one lane-word acquire load per 64 rows (bounded staleness for the gen/epoch cache, amortized to noise on a Shared-state line), and one free-stack touch per block**. No lock, no allocation, no syscall, no cross-thread cacheline except on rare handoffs.

**Emitter self-serve flip when full.** CAS `W` COMMIT→CLOSED (the block's data is entirely committed; a CLOSED block has no torn row), then CAS the lane word `P {cur=A, spare=B}` → `{cur=B, spare=NONE}` and bump a global closed-block counter (one `fetch_add` per ~R_max rows). The collector discovers CLOSED blocks on its scan and converts them; a full-but-unserved lane never blocks.

**Central steal (the silent harvest).** The collector loads `P`, loads the current block's `W`, and when a cut trigger fires:

1. CAS `W` `(gen, COMMIT|CLOSED, r, v)` → `(gen+1, STOLEN|RESOLVED, r, v)`: no writer can be mid-row (a reservation is the only gate to writing bytes, and it now fails on gen), so the block is already recyclable once converted and appended. If the state was INPROG, the CAS instead sets `STOLEN` and *leaves RESOLVED clear*, and the conversion prefix is the `torn_*` pair, not `(r, v)` — the in-progress row is excluded by construction, and recycling waits for the writer's resolve (below).
2. CAS `P` `{cur=A, spare=B}` → `{cur=B, spare=C}` where `C` is popped from the free stack — the *atomic replacement*: the lane's next current block and a fresh spare are installed in the same word-swap that seizes `A`. An emitter whose next reserve fails on gen simply re-reads `P` and finds a live block; it never observes a missing `cur`.
3. Rows `[0, torn_or_r)` and arena `[0, torn_or_v)` are the harvest: the committed prefix *while the writer may be preempted mid-row above it* — prior-prefix access with no writer participation.

**Redo of the preempted row.** The preempted emitter eventually resumes; its commit-CAS on the stolen block fails on gen. It then re-reads `P`, reserves in the new current block, **copies its own row out of the stolen block** (readable precisely because the block is retired, below), commits there, and only then CASes the old block's `W` to set `RESOLVED`. This is the answer to "prior prefix access" for the writer side: the retired block remains readable until its writer resolves, so the redo is one memcpy guided by the cached row descriptor — it does not re-run application visitor or `Debug` formatting. A row is never lost or duplicated by the race: whether the commit-CAS or the steal-CAS wins the word decides, once and linearizably, in which block the row lives.

**Retire rule (recycling proof).** A stolen block is recyclable only when *converted, appended, and resolved*. Resolution happens immediately at steal time when no writer was mid-row (COMMIT/CLOSED steals set `RESOLVED` in the steal-CAS itself), when the emitter's failed commit path marks it after a redo, or when the emitter's RAII cancel-guard marks it on unwind. The guard is an optimization, never a dependency: between reserve and commit the emitter holds a stack guard whose `Drop` cancels the reservation (INPROG→COMMIT at the old cursors) or, if already stolen, sets `RESOLVED` — covering mapper panics, which today simply lose the un-offered row. The only writers that never resolve are threads that never run again, and **the number of such blocks is bounded by the one-in-flight-row invariant**: one OS thread executes one `tracing` callback at a time, so at most one reservation per thread, so unresolved retires ≤ thread count. The pool sizes for it (below). Optionally a `pidfd` liveness probe resolves blocks of provably dead threads; it is a promptness refinement, not a correctness requirement.

### The lane word and the lane registry

```text
P (u64):  [ epoch:30 | flags:2 | spare:16 | cur:16 ]   // spare 0xFFFF = none
```

Lanes follow the **emitting thread**, as the [study](/design/tracing/tls-batch-libraries0.gpt62s.md#ground-and-the-three-meanings-of-circle) directs. A thread's first event acquires a lane: pop two blocks from the free stack, CAS `P` FREE→ACTIVE with `{cur, spare}`. Lane identity and the row's `thread_id` token ([capture.rs](/capture/src/capture.rs#L24-L34)) remain separate: the token is the stable per-thread key in the schema; the lane is a pool seat.

Reclaim is by the central side on silence: a lane idle past `T_reclaim` is stolen (harvesting its partial block under the very rule that makes parked threads safe) and marked FREE. A parked-then-resumed emitter finds its epoch mismatched, re-acquires a lane, and resolves its old block on the way through — the same mechanism, one level up. Threads beyond `L` live at once fall back to one shared slow lane behind a small mutex, which is today's behavior, scoped to overflow only.

### The block layout: typed rows without serializing everything

**Does tracing lend a flat, ready-to-move event?** At the `tracing` *callback* boundary, no: `Event`/`Metadata` and the `Visit` are borrowed, dynamic, and reentrant; values exist only while the visitor runs. But the interchange the product already defines is flat: [native/2](/SCHEMA.md#columns-in-physical-order) is 15 fixed columns plus an ordered field list, and every payload is bounded (strings ≤ 1 KiB, field names ≤ 128 B, 16 fields, 64 KiB total). The mapper already flattens into `FieldItem`s at the same place the block would receive them. So the honest answer is: *flat enough* — 64 bytes of POD plus bounded var-bytes — and the block layout is that answer:

```text
Block (BLOCK_BYTES, 64-byte aligned; default 128 KiB):
  [ header 64 B ]
  [ fixed-stride column arrays, R_max rows:
      captured_us: u64, kind: u8, level: u8, null_flags: u16, line: u32,
      span_id/parent_id/related_span_id/thread_id: u64 ×4,
      related_capture_id: [u8;16] ]              -- 64 B/row, contiguous per column
  [ offsets columns: target/name/module_path/file/blob: u32 ×5 + blob_len u32 ]  -- 24 B/row
  [ var arena: target/name/module_path/file string bytes + compact fields blob ]
```

The fixed columns are **already Arrow arrays**: each column region is contiguous, fixed-stride, wrapped with `Bytes::from_static` at cut time with no copy. Nullable columns' validity bitmaps are built centrally from the row's `null_flags` (O(rows/8)). Strings and the fields blob are gathered once by the converter into per-cut builder buffers — the only data-sized copy, replacing today's copy chain (visitor→`String`→`Observation`→`StringArray`). `kind` and `level` are one-byte enums expanded to literals centrally. `capture_id` and `producer_seq` are central: the run UUID is constant, and the sequence is assigned in cut order by the single collector, preserving the [no-callback-reserves-numbers](/design/tracing/tls-batch-libraries0.gpt62s.md#ground-and-the-three-meanings-of-circle) rule.

Validation becomes arithmetic instead of double serialization: the emitter sums known component lengths (the same bounds it already checks) to size the reserve; the converter re-checks structural invariants (offsets inside the arena, `rows ≤ R_max`). Today's `row_bytes()`-to-measure pass disappears.

The **fields blob** is the compact `[name, slot, value]` triple stream the codec already defines conceptually; the converter expands it into the `List<Struct>` or tagged-JSONB column with reused scratch builders. A later optimization — not required for correctness — interns repeated strings per run: `kind`/`level` already are enums; `target`/`name`/`module_path`/`file` are `&'static` callsite data and field names are callsite-static too, so a read-mostly per-run dictionary with a tiny TLS direct-mapped cache would shrink both var bytes and central gathers, at the cost of a registry to emit as a sidecar. Keep the block self-contained first.

### The central collector: read head, cut policy, one append

The collector is one thread (the existing worker thread and its private runtime). Its state is private: a rotation cursor, per-lane `last_visit: Instant`, a cut staging vector, and convert scratch. Per the [scheduling paper](/design/tracing/driver-scheduling0.gpt62a.md#publication-distinguish-pressure-deadline-barrier-and-uncertainty), it has visits, reasons, and deadlines, and policy stays off the emitting thread:

| Trigger (why) | Action (visit) | Bounded by |
|---|---|---|
| Closed-block counter ≥ threshold | Scan → convert CLOSED blocks | visit budget per scan |
| Lane idle past `batch_delay` (today's 10 ms class) | Steal that lane's partial block | one steal per lane per cycle |
| Cut staged bytes ≥ `batch_bytes` | Convert, await one append | ≤ `batch_bytes` per entry |
| `flush_wal` barrier | Steal **all** active lanes, convert, await, reply | one round-trip |
| Shutdown | Close admission, steal all, drain, stop marker, join | as today |

The scan is the read head: a rotating pass over the lane table loading `P` then `W` (two acquire loads per lane, skip clean lanes), **not a descriptor ring** — the study's point that a second ready-ring hop on the same worker buys nothing is accepted; the lanes' own words are the ready set. The collector parks on a condvar with timeout (the closed-block counter and the barrier wake it), with the race-safe recheck before park the study demands.

**One awaited native append per cut** is kept exactly: the collector passes all cut blocks as `Vec<RecordBatch>` — one block, one batch — to a single `appender.append(...)` call, preserving the [serial-owner and extent-verification](/capture/src/worker.rs#L496-L533) discipline (`num_batches` becomes the cut's block count). Because `WalAppender::append` serializes the batches and atomic-PUTs the entry, the pool blocks are referenced only during the awaited append — after it returns, nothing native retains them (checked against lance 14.0.3 source). Block-sized entries are also ~30× larger than today's 32-row batches, which attacks the [history-baseline](/ROADMAP.md) receipt-and-commit amortization directly.

## Concurrency counterexamples

Each of these is an interleaving that a plausible shortcut permits; the design closes them, and each closure is a falsifiable claim for the model checker.

1. **Plain-store commit + steal loses rows.** Let commit be a release store of `W.len` and steal a plain swap. Emitter writes row, is preempted before the store; collector steals, snapshots the prefix, recycles; emitter resumes, stores into a converted/recycled block. The row is silently lost — or, if the store lands between snapshot and read, *sometimes* included, an outcome the emitter cannot distinguish from "definitely included," forcing a redo that can duplicate. Two CASes on the same word linearize commit against steal; that is why the protocol pays two, and why one-CAS variants below are priced but not chosen.
2. **Null-out "now writing" without a generation still corrupts.** If the emitter only cleared an INPROG bit (the literal null-out seed), a steal could not distinguish "writer gone" from "writer between bits," and recycling a block whose stale writer is preempted mid-memcpy would interleave its bytes into the *next owner's* rows. The gen field plus the retire rule (resolve-or-hold) is the fix; the bound that makes holding safe is the next counterexample's inversion.
3. **Unbounded retires contradict the fixed pool — unless the one-in-flight invariant holds.** An emitter can hold at most one reservation (one `tracing` callback at a time per OS thread; async emitting would break this and is explicitly out of scope — see [Safe Rust and invariants](#safe-rust-the-unsafe-question-and-invariants)). Therefore unresolved retires ≤ live thread count ≤ `L`, and the pool formula absorbs them. If a future `tracing`-adjacent design emitted rows across `await` points, this bound would fail and the retire protocol would need per-reservation leases; that is the falsification edge of the whole design.
4. **Generation ABA.** A narrow gen lets a stale TLS cache reserve into a block now owned by another lane after the gen wraps. With 27 bits at one steal per 128 KiB, a slot wraps after ~16 TiB of its own traffic — roughly 20 days of a lane sustaining 10 MB/s, which is *not* never. So gen width alone is not the answer, and the design does not lean on it: the emitter re-validates the lane word every 64 rows (bounded staleness), its cached pair must alias a fresh block's exact `(gen, COMMIT, rows, var)` word — which for a stale cache means `(gen, COMMIT, 0, 0)`, the block's birth state, inside a 64-row window in which that slot must first wrap — and the lane `epoch` comparison is `!=` with wrap-tolerant (serial-number) ordering over its 2³⁰ space. The composition is what closes ABA, and E2 must model a forced gen wrap explicitly.
5. **Steal without atomic spare install stalls or sheds on every cut.** If the collector took the block without installing a replacement in the same `P` transition, a busy lane's next row would find `cur` missing and drop. Forced cuts during load would then shed rows systematically. The spare *is* the replacement, which is why `P` carries `cur`/`spare` as one swappable pair.
6. **Two writers on one lane tear the bitmap/offset RMWs.** The design's single-writer-per-lane invariant is enforced by lane ownership (acquire/reclaim by liveness), not by the block protocol; the word-atomic safe mode would tolerate it bit-wise but the gather would see interleaved offsets. Any future lane sharing must add a real mutual-exclusion boundary, not lean on the leaseword.
7. **Barrier crossing without a fence.** A flag read followed by an uncoordinated append can straddle the cut — the study's exact warning. Here the barrier's cut point *is* the per-lane steal-CAS: a row committed before its lane's steal is in the barrier's append; a row committed after goes to the replacement block and the next cut. The reply arrives after the append that contains every pre-steal row. The cut is linearizable per lane without touching any emitter.
8. **Bitmap word straddle.** A validity bitmap word spans committed and uncommitted rows. Safe only because the single writer's read-modify-write preserves committed bits; with two writers (see 6) it tears. The converter reads whole words atomically and committed bits are stable in both pre/post images.

## Memory credits and pool sizing

The pool is the credit ledger, enforced by slot counting rather than counters. Each lane holds exactly two credits (`cur` + `spare`); each unresolved retire holds at most one; each in-flight append holds its cut's blocks; the free stack holds the rest.

```text
pool_blocks = 2·L + L + K + slack
  L = lanes (default 64; configurable; overflow threads share one slow lane)
  K = one cut's blocks = batch_bytes / BLOCK_BYTES (default 32 at 128 KiB blocks, 4 MiB cut)
  +L = unresolved-retire bound (the one-inflight invariant)
```

| BLOCK | R_max | fixed region | pool @ L=64, K=32 | rows per max entry |
|---|---|---|---|---|
| 64 KiB | 256 | 22 KiB | 160 blocks = 10 MiB | 8 K |
| 128 KiB (default) | 512 | 45 KiB | 192 blocks = 24 MiB | 16 K |
| 256 KiB | 1024 | 90 KiB | 208 blocks = 52 MiB | 32 K |

Exhaustion behavior mirrors today's bounded-nonblocking posture: an emitter finding `spare = none` re-reads `P` once, then **drops the row with the existing `DropReason`-class counter** (a new `PoolExhausted` class beside `queue_full`). An optional lossless mode parks on the lane futex with a bounded wait — off by default, because the product's promise today is a never-blocking callback. The central side never waits on emitters: if the free stack is empty, it skips installing spares, converts what it holds, awaits the append, and refills — backpressure lands on the collector, where the [scheduling paper](/design/tracing/driver-scheduling0.gpt62a.md#which-inputs-can-a-driver-use) wants it.

**Per-run leak versus process-global pool.** The simplest correct instantiation leaks the pool per producer start: bounded, and honest about the silence requirement (nothing is ever reclaimed). Run-churning processes should instead create the pool once per process and *lend* credits per run: a run's shutdown returns resolved blocks to the shared stack; unresolved retires ride the same resolve-or-hold rule; cross-run slot reuse is safe because the leaseword's gen is stamped per run. Present both; the leak-per-run version is what I would build first, and the global pool is the productionization step with the same protocol.

Pool opportunities beyond blocks: per-run string/enum dictionaries (callsite-static columns), central convert scratch (reused builders and bitmap buffers — no per-row allocation anywhere in the system), and the lane registry itself as the TLS-handle pool.

## Cut, flush, fairness, and order

- **Cut policy** is the table above: closed-block pressure, idle deadline, byte target, barrier, shutdown. The deadline starts, as today, when the collector begins filling an empty cut — not at callback time ([scheduling paper](/design/tracing/driver-scheduling0.gpt62a.md#publication-distinguish-pressure-deadline-barrier-and-uncertainty)); a scan interval bounds idle sleep, not append latency.
- **Fairness** is the rotating scan with a visit budget: no lane's partial data outlives one `batch_delay`-class interval plus one append; a hot lane cannot consume the scan because steals are one-per-lane-per-cycle and CLOSED conversion is bounded per visit.
- **Order within a lane is total.** Rows commit in callback order; a lane's blocks are handed off in order (self-flip or steal of `cur`), and the single collector converts in handoff order and assigns contiguous `producer_seq` there. A stolen-and-redone row lands before any later row of that lane (the redo completes inside the same callback).
- **Order across lanes is cut order.** Today it is FIFO arrival under one mutex, which is already not a happens-before reconstruction: a span opened on A and closed on B can already invert, and `captured_us` may tie or regress ([SCHEMA](/SCHEMA.md#columns-in-physical-order)). Lane-batching widens the reorder window from row-build time to the cut interval; the contract — `producer_seq` is publication order, per-lane rows are sequenced in emission order, and cross-thread causality is never inferred from sequence — is stated and testable (open-on-A/close-on-B fixture across a forced cut). Span identity is unaffected: capture-local keys are assigned in `on_new_span` exactly as today ([span-ID paper](/design/tracing/span-id-rollover0.gpt62s.md#what-could-make-pass-through-correct)), and nothing here persists Registry IDs.

## Costs, and what would falsify them

Expected orders (to be measured; none of the prior studies benchmarked timing):

| Path | Today (per row) | Leaseword (per row) |
|---|---|---|
| Allocation | ~8–12 small heap allocations | 0 |
| Validation | serialize row to measure (~1× payload) | sum of lengths |
| Coordination | mutex `try_lock` + push + condvar `notify_one` | 2 uncontended CAS |
| Cross-thread traffic | one mutex line shared by all threads | the block's own line, single writer |
| Worker copy | re-read + build Arrow per row | wrap scalars; gather strings/fields once |
| Drop risk | contended/full under burst | only pool exhaustion |

At 32 threads × 50 k rows/s, today's path takes ~1.6 M lock attempts on one line and sheds on contention; the leaseword path takes 3.2 M uncontended CAS on 32 private lines and no shared line per row. The mapper and opaque `Debug` rendering still dominate CPU for field-heavy events; this design removes the fixed overhead and the contention, it does not speed up formatting.

Falsifying experiments, each with a failure condition:

1. **E1 per-row cost (criterion, 32 threads, no formatter):** if reserve+commit CAS adds more than ~30 ns median over the minimal store path, or exceeds today's uncontended offer path, the two-CAS claim is wrong; measure the one-CAS publish-store variant (with its loss window counted) as the floor.
2. **E2 protocol model (shuttle, small scale):** model W/P as atomic registers with bounded preemption points; assert no lost/dup rows against a sequential oracle across interleavings including steal-during-write, steal-during-commit, self-flip racing steal (both orders of the two CAS pairs), the mid-swap `P` window, panic-guard unwind, a forced gen wrap, and barrier races. Any divergence falsifies the linearization argument.
3. **E3 preemption storm:** N emitters, randomly SIGSTOP mid-row for 50–500 ms, forced cuts at high frequency; assert zero corruption, rows ≥ oracle minus parked-lane tails, and unresolved-retire high-water ≤ N. Exceeding it falsifies the one-inflight bound.
4. **E4 pool exhaustion soak:** fault-injected stalled append at full admission rate; assert total blocks in all states ≤ pool, drop counter monotone, no emitter spin beyond bounded retries, clean recovery on unstall.
5. **E5 barrier linearization:** `flush_wal` racing high-rate admission with per-row markers; assert every marker committed before the barrier request is in the acknowledged prefix, and no acknowledged prefix gap.
6. **E6 entry amortization:** equal traffic, compare rows/entry and archive `step()` time against today's 32-row batches (ties to the [history](/ROADMAP.md) baseline pain).
7. **E7 drop parity:** saturated 32-thread burst; compare contended+queue_full drops today versus pool-exhaustion drops here at equal memory budget.
8. **E8 safe-mode overhead:** word-atomic stores versus a `ptr::copy_nonoverlapping` fast path for the row scatter; if the safe mode costs more than ~2×, the `forbid(unsafe_code)`-preserving default is wrongly chosen and the lint question must be faced.

## Competing designs, honestly

| Design | Emitter per row | Silent harvest | Bounded memory | Notes |
|---|---|---|---|---|
| **This design (leaseword)** | 2 CAS, 0 alloc | steal + retire rule | fixed pool, formula above | protocol complexity lives in one word; safe-Rust expressible |
| Seed sketch (ArcSwap lane pointer + read head) | ArcSwap load (hazard publication) + store | same hard parts, unsolved by the container | refcount-gated recycle | Arc churn against a fixed pool is awkward; the container solves lifetimes we made immortal instead |
| Per-lane short mutex (the study's safe baseline) | 1 uncontended lock ~20–50 ns + row move | worker `try_lock` skips, then idle-flush needs the same steal-or-lease protocol for parked writers | owned blocks, lent pool | **build this first as the parity baseline**; simplest correct step, and the comparison at equal capacity the study demands |
| parkring/rtrb transport | push CAS | no: transfer requires a published, owned value | per-ring capacity ≠ global budget | the study's verdict: transport after ownership, which is the part these designs change |
| Per-row MPMC ring (Disruptor-style) | contended claim CAS on one global sequence | yes (per-row publish) | yes, but slot-count bound | contention concentrates exactly where this workload is hottest; per-lane capacity is not a shared byte budget |
| Status quo FIFO | mutex + alloc | yes (rows are values in the queue) | queue_rows bound | drops on contention; the baseline to beat on loss and per-row cost |

What I keep from the seeds: the fixed global preallocated pool (leaked, so `&'static`), the cheap TLS handle and local cursor (a `Copy` cell, no destructor), the single central read head (a scan, not a ring), detaching partial blocks (steal), and the single awaited native append. What I replace: `ArcSwap` (by an immortal-pool single word), the revocable write lease (by the leaseword's four verbs), null-out-now-writing (by the INPROG state plus gen), and any unbounded or per-thread buffering (by lane seats with credits).

## Safe Rust, the unsafe question, and invariants

The workspace sets `unsafe_code = "forbid"`. The design can be expressed **entirely in safe Rust** by making block storage `[AtomicU64]`/`[AtomicU8]` arrays and doing every shared access through relaxed/acquire/release atomics — the protocol does not need raw aliasing, only atomicity and ordering. Cost: relaxed atomic stores compile to plain `mov` on x86-64, but LLVM will not vectorize across them, so row scatters become word loops instead of fused memcpy (hence E8). The `&'static` pool, `Bytes::from_static`, and the Arrow wrapping are safe as shown. If the word-loop overhead is material, the escape hatch is one leaf module in one crate overriding the lint, holding the scatter/redo memcpys with the invariants written down; that is a policy change to propose explicitly, not a default.

**Invariants that gate this design** (each is checkable in debug builds and by E2/E3):

- One in-flight reservation per OS thread (sync `tracing` callbacks only; async emitting is out of scope and would require per-reservation leases).
- Single writer per lane, enforced by lane ownership (acquire/reclaim), never assumed by the block protocol.
- Blocks are pool-immortal; no code path frees or moves them; all reuse flows through the leaseword states.
- `producer_seq` is assigned only by the single collector, in cut order, after a successful steal or close.

## Recommendations

1. **Build the per-lane mutex baseline first** (the study's own proposal) and the shuttle model of the leaseword protocol in the same slice; the model is the design's real specification and costs a day.
2. **Then implement the leaseword collector in safe word-atomic mode** behind a producer-config flag, defaulting to today's FIFO, with E1/E3/E5 as gates and the drop-counter taxonomy extended by `PoolExhausted`. No product default flips until parity on [fidelity fixtures](/ROADMAP.md) and the fault-injection cut tests is green.
3. **Leak-per-run pool first**; adopt the process-global credit pool only if run churn is real in target applications.
4. **Keep the barrier semantics identical** (steal-all + await + acknowledged prefix) and add the cross-lane open/close reorder fixture to the cut tests, since the window widens by design.
5. **Skip ArcSwap, descriptor rings, and per-row shared rings**; the study's evidence and the counterexamples above both point at the ownership protocol, not the container, as the load-bearing part.

## Evidence and limits

Ground: production code at revision `vrmsloru` ([capture](/capture/src/capture.rs), [worker](/capture/src/worker.rs), [mapping](/capture/src/mapping.rs), [wire](/storage/native/src/wire.rs)); [SCHEMA.md](/SCHEMA.md); [capture guide](/capture/README.md). Prior inputs: the [library study](/design/tracing/tls-batch-libraries0.gpt62s.md), the [driver scheduling paper](/design/tracing/driver-scheduling0.gpt62a.md), and the [span-ID rollover paper](/design/tracing/span-id-rollover0.gpt62s.md). Dependency facts verified against the pinned lockfile sources: `WalAppender::append` serializes and atomic-PUTs one entry per call and does not retain the batch buffers after the awaited future completes (lance 14.0.3 `src/dataset/mem_wal/wal.rs`); `Buffer::from_bytes`/`From<Bytes>` (arrow-buffer 58.4.2) and `Bytes::from_static` (bytes 1.12.2) exist as used. Latency figures are expected orders, not measurements; the same-wave experimental crate and its design file were deliberately not read, so all comparisons are against the shipped FIFO path, not against a sibling wave. This document proposes no product change and touches no product code.
