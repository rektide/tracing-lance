---
type: Navigation
title: Experiments index — multi-core ingress, performance, and MemWAL reader findings
description: Index of standalone experiments across low-contention multi-core collection (tls-batch, tls-stop-slot, tls-grants, tls-lease), performance lessons (PERF.md), Arrow/Lance field schemas, and native MemWAL reader/sink trials.
resource: /experiments/README.md
status: maintained
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
updated: { by: 'model:google/gemini-4-neon', at: 2026-12-12, note: 'Add low-contention TLS block-leasing ingress experiments, PERF.md guide, and standalone experiment conventions' }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Commission the experiments and synthesize their implications for trace addressing, reader drive and downstream acceptance' }
  - { resource: 'opencode://ses_dd408374bffeEifn5vJk4RdVcR', title: Add process-crash and quiet archive checks for the native producer' }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: The reader assessment that motivated the experiments }
  - { resource: /experiments/PERF.md, title: Multi-core collection cost anatomy, Tracy comparison, and Arrow/symbol roadmap }
  - { resource: /experiments/DRIVER.md, title: Driver strategies, lifecycle, paired rtrb<u8> spill, dual delivery contracts, and multi-shard scaling }
  - { resource: /experiments/tls-capture-driver/README.md, title: Paired rtrb<u8> spill, pluggable clocks, direct emitters, ParkedWake driver, finite cut(), and 4-shard Arrow scaling }
  - { resource: /experiments/tls-arrow/README.md, title: Deferred CallsitePlan Arrow RecordBatch and Metrics fan-out processors }
  - { resource: /experiments/tls-lease/README.md, title: Cache-isolated rtrb block leasing, zero-RMW hazard leases, 64B events, and boxcar::Vec growth }
  - { resource: /experiments/tls-grants/README.md, title: Fixed 64-bit directory block-ID grants and parked-emitter reclamation }
  - { resource: /experiments/tls-batch/README.md, title: Pooled ring ingress, routing probes, and tracing adapter baseline }
---

# Experiments Index

This directory holds isolated, reproducible experiments excluded from the root Cargo workspace so each hypothesis can be tested, benchmarked, and preserved cleanly as a baseline.

**Start with [`PERF.md`](PERF.md)** for the multi-core performance guide and Tracy architectural comparison, and **[`DRIVER.md`](DRIVER.md)** for spill space, dual delivery contracts, driver wake/flush lifecycle, and multi-shard consumer scaling.

## Experiment map

| Area | Directory | What it establishes |
|---|---|---|
| **Multi-core ingress** | [`tls-batch/`](tls-batch/README.md) | Fixed pool of `rtrb` rings with TLS `(hint, stride)` four-head probing, `tracing::Layer` adapter, allocation probe, and 168-trial instrumentation ([design](../design/tracing/tls-batch-build0.gpt63a.md), [probes](../design/tracing/tls-batch-instrumentation0.gpt63a.md)). |
| **Multi-core ingress** | [`tls-stop-slot/`](tls-stop-slot/src/main.rs) | Exhaustive interleaving witness (12,870 schedules) for cutting a block at the first unfinished slot with a reader-placed stop marker ([design](../design/tracing/tls-batch-stop-slot0.gpt63a.md)). |
| **Multi-core ingress** | [`tls-grants/`](tls-grants/README.md) | Replace four-head probing with an `AtomicU64` free-block directory, per-`Cursor` predecessor links for strict stream order across spills/thread moves, parked-emitter partial recall, and fallible `Err((Refusal, T))` return. |
| **Multi-core ingress** | [`tls-lease/`](tls-lease/README.md) | Fixes `Block` false sharing (`safe_grants`, 100% safe, up to **269–679 M rows/s**), tests zero-RMW Linux `membarrier` hazard leases (`4.3–5.5 ns` direct), shrinks `Observation` **336 B → 64 B** `CompactEvent`, and adds zero-copy `boxcar::Vec` growth + emitter-pressure / reader-age recall. |
| **Multi-core ingress + Arrow** | [`tls-arrow/`](tls-arrow/README.md) | Deferred-work prototype (`#![forbid(unsafe_code)]`): captures only `&'static Metadata` + 1-byte `field.index()`; fans out `visit_slices` into a lazy-`CallsitePlan` **Arrow `RecordBatch` processor** (**13.5 M rows/s** on 1 core) and a `Plan::Skip` **Metrics processor** (**26.9 M rows/s**). |
| **Capture, spill & driver** | [`tls-capture-driver/`](tls-capture-driver/README.md) | **Latest Option 2 probe (`#![forbid(unsafe_code)]`).** Paired `rtrb<u8>` zero-alloc spill (`EventSlot` is 64 B `Copy`), pluggable `Clock`, direct non-`tracing` emitter (**280 M/s**), `try_emit` vs `emit_blocking`, `ParkedWake` (**3.8 µs** wake), finite `cut()` flush under load, and **4-shard Arrow (`83.3 M rows/s`)**. |
| **Field & Arrow schemas** | [`field-features/`](field-features/README.md) | Six-build `List<Struct>` feature-width compatibility and runtime mappers on Lance 14.0.3 ([design](../design/tracing/runtime-mappers0.gpt62a.md)). |
| **Field & Arrow schemas** | [`jsonb-field-features/`](jsonb-field-features/README.md) | Tagged JSONB field layout compatibility across 64 writer/reader numeric policies. |
| **Native producer & WAL** | [`native-memwal-read/`](native-memwal-read/README.md) | Live writer-local `LsmScanner` vs external `WalTailer` vs base-table catch-up on Lance 14.0.3. |
| **Native producer & WAL** | [`wal-resume/`](wal-resume/src/main.rs) | Mid-entry resume across epochs and WAL retirement handoff to base table ([notes](../design/reader/wal-resume0.gpt62a.md)). |
| **Native producer & WAL** | [`multi-producer-wal/`](multi-producer-wal/README.md) | Multi-producer shard discovery and per-producer ordered tailing. |
| **Native producer & WAL** | [`lsm-freshness/`](lsm-freshness/run.sh) | Embedded LanceDB SSTable discovery and split-read watermarks ([notes](../design/reader/lsm-freshness0.gpt62a.md)). |
| **Native producer & WAL** | [`native-producer-checks/`](native-producer-checks/wal-cut-README.md) | Process-death WAL stage cleanup (`wal-cut`) and archive reopen performance (`perf`). |
| **Native producer & WAL** | [`native-tail-checks/`](native-tail-checks/perf/README.md) | Native tailer syscall/race witnesses and recorded perf profiles. |
| **Downstream timeline sinks** | [`timeline-acceptance/`](timeline-acceptance/README.md), [`timeline-pressure/`](timeline-pressure/README.md), [`timeline-latency/`](timeline-latency/README.md), [`timeline-lost-reply/`](timeline-lost-reply/README.md) | Historical SQLite sink fixtures verifying lost-reply receipts, stalled-reader pressure, wake latency, and crash recovery (shared build in [`common/`](common/README.md)). |

---

## Low-contention multi-core ingress (`tls-*`)

The `tls-*` sequence converged on **a bounded, growable leasing service over `rtrb` blocks** designed to feed *any* downstream processor (Arrow/Lance, metrics, OTLP, compressed wire streams, flight recorders):

1. **Leave the read heads in place, lend block IDs** ([`tls-grants`](tls-grants/README.md)): Each `Cursor` (stored in TLS or moved with an application stream) holds a lease on one `rtrb` block at a time and links each new grant to its `previous` `(generation, block_id)`. The reader drains committed prefixes lock-free even if a writer is paused, preserves per-`Cursor` FIFO order across spills and thread migration, and reclaims quiet partial blocks from parked threads without waiting for thread exit.
2. **Cache-line isolation + zero-copy slices + 64 B slots** ([`tls-lease`](tls-lease/README.md)): Separating `TryLock<WriteEnd<T>>` from `previous` (eliminating cross-core RFO false sharing), draining zero-copy via `rtrb::ReadChunk::as_slices()`, skipping empty blocks via an active bitmask, and shrinking the inline row from **336 B → 64 B** (`CompactEvent` + out-of-line spill) moved 16-thread raw transport from **36.9 → 102–269+ M rows/s** in **100% `#![forbid(unsafe_code)]` Rust** (~10–15 ns/row).
3. **Zero-RMW `membarrier` vs. safe `TryLock`** ([`PERF.md`](PERF.md#lesson-2-indirection-beats-synchronization-if-you-arent-careful)): Linux `membarrier(PRIVATE_EXPEDITED)` hazard leases proved a **4.3–5.5 ns** zero-RMW hot path is achievable *with* parked-thread reclamation when block/pin pointers are cached directly—while proving that once false sharing is removed, safe `TryLock` (~8–10 ns) is already fast enough to be the portable default and `tracing`'s scoped `Arc` dispatch + `Registry` dominates >85% of real callback CPU.
4. **Zero-copy growth + pressure/age recall** ([`tls-lease`](tls-lease/README.md#4-growable-boxcarvec--pressure-vs-age-recall)): Backing the pool with `boxcar::Vec` grows `rtrb` blocks up to a cap with zero copying of existing blocks; splitting **emitter-signaled pressure recall** from **reader age-based recall** cut recall barriers ~7–8× over periodic sweeps.

### How to iterate on new experiments

- Create a new standalone folder `experiments/<name>/` with `[workspace]` in its `Cargo.toml` so it builds independently of the root workspace and preserves prior crates as untouched baselines (depend on earlier crates via `path = "../tls-lease"` when comparing head-to-head).
- Keep `cargo clippy --all-targets --offline -- -D warnings`, exact row-conservation/order stress tests (`cargo test --release --offline`), and a short `README.md` with exact reproduction commands and recorded numbers.

---

## What the MemWAL reader experiments established

**Choose the read by what the caller wants to keep.** A viewer can refresh a query. A tail that promises every event needs an ordered position. An archive consumer can catch up by whole table versions. Only a consumer performing an external action also has to prove whether that action happened. These are different jobs; none of the experiments needed Kubeless to read Lance.

## What native Lance gives a consumer

| Need | Finding and evidence |
|---|---|
| See work before the table catches up | In the [native live-read probe](native-memwal-read/README.md#observed-run) at Lance 14.0.3, two durable puts with identical payloads were visible to a writer-local `LsmScanner` given memory references and to an external `WalTailer` reading disk. A manifest-only scan saw neither before flush. |
| Query the current view from a different process | In the [external query study](../design/reader/lsm-freshness0.gpt62a.md), embedded LanceDB discovered flushed SSTables (immutable intermediate tables) before the base version changed and excluded obsolete ones after compaction. Enterprise documents routing queries to the node holding **unflushed** rows; its client was inspected, its live service wasn't tested. A scanner executes a finite query. Its split-read watermark bounds which keys shadow older values; it is not a consumer checkpoint. Reusing result offset 1 after flush actually skipped a new row and repeated an old one. |
| Resume every occurrence on retained WAL | A [fresh reader](../design/reader/wal-resume0.gpt62a.md) resumed mid-entry from `(source, shard, entry, batch, next row)` across a writer epoch change. No application ID column was needed. The tailer's highest fetched position and the writer's replay watermark do not record what the consumer accepted. |
| Resume after WAL retirement | Two histories had identical cold rows and the same entry-local cursor but required **four vs. two** remaining rows. In the [handoff trial](../design/reader/wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample), a saved generation-relative row offset plus a known order-preserving base append recovered both suffixes. The base commits were real; GC was simulated by unlinking files. A keyed merge can discard an earlier occurrence entirely. |
| Catch up only on base-table inserts | With native stable IDs enabled and only a `message` column, a [reopened dataset](native-memwal-read/README.md#archive-only-control) selected both identical inserts in versions `(1,2]` with distinct native row IDs. This supports catch-up by whole committed version; it doesn't identify a row previously seen only in WAL. |
| Tail several producers | In [five two-producer runs](multi-producer-wal/README.md), one consumer discovered B after already reading A, then resumed both mid-entry: all 12 occurrences in per-producer order. One native shard per writer and one `WalTailer` per shard sufficed. Cross-shard interleaving is not a global commit order. Today's tracing-lance capture root still has a single writer. |

## What happens downstream of the reader

These four experiments used SQLite **only as a test fixture** to inspect effects after process death. It is excluded from the product. A read-only viewer does not need a sink ledger.

| Question | Recorded observation |
|---|---|
| [Which row survived a lost commit reply?](timeline-acceptance/README.md) | Two sinks last acknowledged ordinal 2. One recovered at 2, the other at 3; both reconstructed the same timeline after WAL unlink. Both had accepted the complete prefix even though span B had no observed close at the end. |
| [How far ahead is a stalled reader?](timeline-pressure/README.md) | The sink was at 70, the reader had scanned through 128, and a pipe held part of frame 73. All four source segments retired while output was stalled. Keeping the pending work or reopening after 70 produced the same 193 effects. |
| [Does a faster wake show up at commit?](timeline-latency/README.md) | Sparse p95 fell from about 259 to 64 ms; under sustained overload both modes took about 10.5 s. |
| [What if the destination and checkpoint are in separate stores?](timeline-lost-reply/README.md) | After a lost reply, an exact receipt let the consumer accept 3 and send 4. Across seven restarts with unknown or mismatched receipts, it read 4 seven times and sent it zero times. [Original call and effect records](timeline-lost-reply/result.jsonl). |

The [timer-only comparison](../design/reader/probe-trial0.gpt62a.md) measured seal-to-parsed-frame (~245 vs. 49 ms p95), not commit. Both modes delivered the final seal without a later write; the independent full poll still matters because hints can miss archive changes. Strict probing cost more idle CPU in that trial. Measure the endpoint the user cares about: a faster wake helped a ready sink, but both overloaded sinks still drained only 3.7 rows/s.

## What tracing-lance might want

**Configure field mappings at startup.** The [runtime mapper design and experiment](../design/tracing/runtime-mappers0.gpt62a.md) use the same Rust constructors to generate a new table schema or select compatible encoders for an existing table. On native MemWAL one binary wrote `UInt64` to one table and checked `Int64` to another. The feature-width trials below establish read compatibility, independently of how applications select their mappers.

**Optional trace field types:** in the [six-build `List<Struct>` experiment](field-features/README.md), readers of base data and retained WAL kept every row and selected supported field occurrences by child name, even when the writer omitted numeric children that the reader understood. Direct native WAL writes to an existing table rejected a mismatched struct schema in either direction. The [tagged JSONB experiment](jsonb-field-features/README.md) passed all 64 writer/reader numeric policies on a base dataset; its physical field type stayed fixed across appends. These are field-layout experiments, not shipped Cargo features.

1. **Start with a real tracing workload on the native path.** Put typed open/event/close rows through a Lance writer. Have a separate process show the last event before a table flush and a query reconstruct the span from `(capture_id, span_id)` and the event's `parent_id`. Include two equal events and a missing close. That small vertical test exercises what tracing-lance contributes: trace semantics, useful fields and links between observations. The [existing reader](../reader/README.md#what-authorizes-a-read) supplies an ordered replay reference.
2. **Keep a bookmark useful after WAL cleanup.** The [proposed handoff](../design/tracing/native-capture0.gpt62a.md#archive-catch-up-and-live-handoff) carries `(capture_id, producer_seq)` unchanged through WAL and archive. The existing `tl1:G:n` contract belongs to the single-writer reader. The [envelope inventory](../design/reader/upstream-first-handoff0.gpt62a.md#what-we-already-add-and-what-to-challenge) identifies what each current check protects.
3. **Build multi-producer fan-in into the product.** Test an offline follower resuming A and B with only part of their suffixes still in WAL; discover C even if its whole lifetime was archived in the meantime. The feed preserves per-producer order while each source moves independently between tiers.

## Is there a job for Kubeless?

**Recommendation: keep the native reader and its simple loop.** The [Walcap/Kubeless source comparison](../design/reader/kubeless-assessment-handoff0.gpt62s.md#walcap-precedent-two-source-witnesses) suggests two narrower uses. Neither was run as a tracing-lance adapter.

- **Drive a long-lived tail on behalf of a caller.** If a host needs to drive several shard readers up to a specified cut, detach, and later reattach without discarding pending work, Kubeless `Run::to` could drive bounded turns while the host retains the readers and per-shard positions. The host must still discover shards and say what “through this cut” means. Today's round-robin loop already delivered both producers. A reason to try `Run` would be a demonstrated need to keep discovery or a quiet shard serviceable under load. Compare the two loops on that workload: a cooperative turn budget alone cannot interrupt a blocked read or output write.
- **Reconcile an external effect whose reply was lost.** Kubeless staged custody could retain the particular pending attempt and withhold successor work while a read-only check asks the destination what happened. This is useful for a publisher, not for displaying trace rows. The destination must still provide an exact receipt, and any state needed after process death must be durable outside the in-memory owner. In the lost-reply test the receipt, not the scheduler, distinguished “applied” from “not applied.”

The [upstream-first handoff](../design/reader/upstream-first-handoff0.gpt62a.md#copyable-starter-prompt) carries those decisions into a new session. The earlier [local sink RFC](../design/timeline/implementation0.gpt62a.md) is withdrawn.

## Inspect or reproduce

The reports above link the harnesses, run instructions and recorded observations. From the checkout root, these commands inspect the checked-in measurements without a Rust build:

```sh
python3 experiments/timeline-pressure/check-recorded.py
python3 experiments/timeline-latency/stats.py --table
```

For native trials, see [live reads](native-memwal-read/README.md#run), [LSM queries](lsm-freshness/run.sh), [WAL restart](../design/reader/wal-resume0.gpt62a.md#reproduce) and [multi-producer tail](multi-producer-wal/README.md#run). For the historical sink trials, use the [shared build](common/README.md) or the [separate-destination build](timeline-lost-reply/README.md#reproduce).

For the current native producer, the [local WAL process-cut harness](native-producer-checks/wal-cut-README.md) checks stage cleanup under real process death, and the [archive performance comparison](native-producer-checks/perf-README.md) separates quiet probes from strict archive reopen at growing history sizes.
