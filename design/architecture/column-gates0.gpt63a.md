---
type: DesignAssessment
title: "What can Column promise at graduation?"
description: "Public-API controls at f1c1a301 for progress with pinned tiles, field promotion, moved spans, nested incidents and tap closure; fresh performance and compatibility results."
resource: /design/architecture/column-gates0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Review the 23 changes after the composition review, exercise the current release builds and identify promotion gates' }
  - { resource: /design/architecture/toolkit-synthesis0.gemini-4-neon.md, title: Proposed shared graduation criteria }
  - { resource: /design/architecture/toolkit-review0.gpt63a.md, title: Prior composition failures used to choose new controls }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: Column specification, tile checkout, rollover gate, writer credit and recycling }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: Column field promotion, fallback policy and subscriber span metadata }
  - { resource: /experiments/per-cpu-soa-pipeline/src/flight_recorder.rs, title: Late-parent tracking and history retention }
  - { resource: /experiments/per-cpu-soa-pipeline/tests/integration.rs, title: Closure, migration, pressure and custom schema controls }
  - { resource: /experiments/shared-recording-exercise/src/exercises.rs, title: Exercise 3c and Exercise 5 inputs and lifetime boundaries }
  - { resource: /experiments/shared-recording-exercise/src/model.rs, title: Producer-independent decoder used in the new controls }
  - { resource: /crates/capture/src/subscriber.rs, title: RingweaveSubscriber metadata recovery on another thread }
  - { resource: /crates/arrow/src/lib.rs, title: Row promotion and typed extras }
  - { resource: /crates/arrow/src/tap.rs, title: Optional send and EOF ordering }
  - { resource: /crates/lease/src/lib.rs, title: Row continuation fencing and rollover admission }
  - { resource: /experiments/per-cpu-soa-pipeline/examples/bench.rs, title: Fresh embedded Layer comparison }
  - { resource: /experiments/durable-wal-replay/examples/bench.rs, title: Fresh sink comparison including Column detachment }
---

# What can Column promise at graduation?

**Column earned a place in the toolkit. I'd first repair its credit
protocol and its handling of promoted fields.** Then move the pool, typed
columns, checked conversion and direct tests together. Keep the HTTP
conveniences, incident selection and benchmark harness replaceable. A move
into `crates/column` needn't freeze every experimental interface.

## Progress since the first review

At `f1c1a30124defaed03a14129953c8cedb8e4d16d` the old [composition
review](toolkit-review0.gpt63a.md) is largely a regression checklist. Both
collectors now emit self-contained typed extras. The new tests cover
cross-pool rejection, formatter unwind, in-flight close, shared headroom
and three publication orders. [Exercise 5](../../experiments/shared-recording-exercise/src/exercises.rs#L3583-L3638)
really does exercise cross-worker updates, `follows_from` and independent
decoding. The [Row fast path](../../crates/lease/src/lib.rs#L772-L811)
and [Column fast path](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L2361-L2406)
recheck closure under a writer loan or slot lock. Rollover-only fencing
describes the *extra admission gate*, not removal of synchronization.

The remaining problems show up when varying **one more condition** than
the passing fixtures.

## 1. One optional column can still stop a required producer

Use `Authoritative`, two CPU slots, two tiles, continuous Arrow conversion
and `headroom_batch_tap(pool, 1, drop, tx)` with tap capacity one. On CPU 0
publish a single event with `flush_all()`. Receive the optional batch, clone
just its timestamp array and release the tap lease. Start a new partial on
CPU 0, then emit once on CPU 1. The required callback drops every batch.

| Control | CPU 1 after 150 ms | Waiting writers | Active partials | Arrow pins | Ready | Tap leases |
|---|---|---:|---:|---:|---:|---:|
| Release everything | Returned | 0 | 2 | 0 | 0 | 0 |
| Hold the array only | Still waiting | 1 | 1 | 1 | 0 | 0 |

With the array **still held**, `rotate_aged_tiles(Duration::ZERO)` published
one tile and the writer finished. Both runs drained all three events.
The [credit wait](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1981-L2019)
and [rotation helper](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L2024-L2059)
both disable relief whenever *any* Arrow batch lives. A retained array
doesn't imply an active consumer will soon return credit. The [continuous
consumer](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L3156-L3179)
only waits for published tiles. This can persist indefinitely.

**Fix:** keep the anti-storm optimization, but after sustained no-progress
let one waiter request one partial publication even with older pins. Recheck
the ready queue and credit progress before doing more. Retain the existing
full-tile throughput control. If all tiles truly are held by required
consumers, waiting is correct.

Two related API cases:

- With **uncapped** `Observability`, one slot and four allocated tiles, I
  paused a `Debug` formatter on the second row. Another producer hit contention
  and stayed blocked for 150 ms despite **three free tiles**. All three
  events arrived on release. The [contention loop](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L2492-L2545)
  can yield forever. Give it a bounded path to detached checkout or explicit
  busy refusal. Avoid running arbitrary user formatting under shared writer
  locks where feasible.
- [Receiving a raw box](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L2277-L2290)
  and simply dropping it on a cancelled read left a one-tile pool at
  allocated=1, free=active=ready=0. The next event dropped. Make read
  checkout an origin-bound lease that returns capacity on drop, transferable
  to the Arrow guard or history. This is especially worth fixing **before**
  exposing a reusable public interface.

## 2. Exercise 5 needs a moved-and-entered span

Open an **uncloned** `info_span!("checkout", stage = field::Empty)` on A.
Move to B under the same dispatch. **Enter first**, then run:

```rust
let current = tracing::Span::current();
current.record("stage", "via_current");
span.record("stage", "via_handle");
```

| Front end | Current metadata | Decoded `stage` values |
|---|---|---|
| Row Layer + Registry | `checkout` | `via_current`, `via_handle` |
| Column Layer + Registry | `checkout` | `via_current`, `via_handle` |
| Row `RingweaveSubscriber` | `span_lifecycle` | none; one empty record |
| Column `SoaTracingSubscriber` | `span_lifecycle` | `via_handle` only |

[Row enters with fallback metadata](../../crates/capture/src/subscriber.rs#L470-L478).
It has [no fields](../../crates/capture/src/subscriber.rs#L39-L51), so
`current.has_field("stage")` is false. A [TLS hit](../../crates/capture/src/subscriber.rs#L337-L347)
on that placeholder also suppresses [callsite recovery](../../crates/capture/src/subscriber.rs#L421-L439)
when recording through the original handle. Column's [name fallback](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L354-L363)
helps only after a field reaches the visitor. Ex5 records on the moved handle
without entering first.

Use the Registry layers as the reference for instrumented futures for now.
If the direct subscribers promise `current()` parity, a live ID needs a way
to recover its original metadata **before** the first enter on a new thread.
Repairing field lookup later is too late. Keep the cheaper profile if useful,
but make this difference explicit.

## 3. A common `extra` format is real; exact capture still depends on routing

I used both Layers with debug rendering enabled and `status` promoted to
`u64`. The shared decoder, with no producer dictionary, returned:

| Ordinary `tracing` input | Row | Column |
|---|---|---|
| `pos = 3_i64` (unknown key) | `I64(3)` | `I64(3)` |
| `status = 3_i64` | `I64(3)` | `U64(3)` |
| `status = 1_u64, status = 2_u64` in one event | both values | only `2` |
| `bytes = &[1_u8, 2, 255][..]` | `Bytes([1,2,255])` | `Str("[01 02 ff]")` |

The [signed-to-unsigned branch](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L388-L415)
accepts positive signed values; the [promoted setter](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1196-L1213)
overwrites a previously filled cell. Column has no `record_bytes` override.
The [passing signed example](../../experiments/shared-recording-exercise/src/exercises.rs#L2035-L2063)
uses a **negative** promoted value and a positive **unpromoted** value.
Add paired promoted/unpromoted cases. Preserve the original typed occurrences
in complete mode, including their order when a key alternates matching and
mismatched types. If a projection coerces or collapses them, label it as such.

One naming collision is entirely in decoding: `SoaColumnSpec::u64("origin_thread")`
is [accepted](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1571-L1589).
The physical array contained 98, but [the shared normalizer](../../experiments/shared-recording-exercise/src/model.rs#L433-L443)
silently skipped it as Row metadata. Reserve the same envelope names or
identify envelope columns explicitly.

[`DropUnknowns`](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L320-L340)
is a compile-time choice. It avoids extra writes, but [registration](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L380-L400)
still interns keys and [each tile](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L877-L891)
still reserves storage. For an envelope-only schema both policies reported
100,612 bytes per tile via `resident_bytes()` and allocated two key IDs.
Dropping extras also emptied the [follows-from record](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L655-L695).
Keep graph edges independent of payload filtering, or explicitly scope that
profile to projections. “No runtime policy dispatch” is a defensible claim.

## 4. Test two more composition boundaries

**Incident selection.** Repeat [the original CPU migration](quiet-lane0.gpt63a.md#one-request-two-cpus)
with sweep enabled and close first. Open a root on CPU 1. On CPU 0, open a
child of that root, emit the error on the child, close it, then fill the same
three tiles with unrelated events. Close the root on CPU 1. Without the
child: 3,074 exported, zero broken links. With it: **3,074 ingested, 3,072
exported, one broken link, zero reported unresolved parents**. No drops.
[Tracking](../../experiments/per-cpu-soa-pipeline/src/flight_recorder.rs#L405-L448)
propagates ancestry only when resolving an already pending open. The child
was already beside its error. Also, `exported_open_stamps` grows for the
recorder lifetime. Give each incident a bounded dependency set and explicit
incompleteness, separate from retaining the entire recording.

**Optional tap EOF.** Call `tx.try_tap_if(&batch, || { tx2.close(); true })`
with a cloned sender and capacity one. Result: `true`, forwarded=1,
receiver disconnected, one batch still pinning a tile until receiver drop.
[Close queues EOF](../../crates/arrow/src/tap.rs#L226-L238) between
[eligibility and enqueue](../../crates/arrow/src/tap.rs#L325-L348). Order
admission with closure so the receiver drains accepted sends before EOF.
An extra flag check alone leaves another race.

## Checks and performance

Release `cargo nextest run --workspace --locked --offline --release --test-threads 1`
on the root and separately on Column, shared exercise, zonal and durable WAL:
**49 + 23 + 6 + 8 + 6 = 92 passed**. All five CPU hint tests also passed
with glibc `rseq` disabled. Root Clippy completed with an unused workspace
dependency warning. New cases above are constructed Linux release controls,
not frequency estimates. Local ignored scratch: `.test-agent/graduation-review/`
(`check.py` and binaries `graduation-review`, `incident`, `policy`, `contention`).

Fresh single runs of the release `bench` examples on 16 logical CPUs:

| M rows/s, Row → Column | Observed |
|---|---:|
| [Mixed HTTP, Registry + Layer, one Arrow consumer](../../experiments/per-cpu-soa-pipeline/examples/bench.rs#L97-L142) | 8.27 → 35.89 |
| [16,384 target, pure Lance WAL](../../experiments/durable-wal-replay/examples/bench.rs#L568-L606) | 2.85 → 6.64 |
| Same target, retaining Lance MemTable with Column detachment | 2.68 → 2.06 |
| Same target, IPC `SyncData` | 0.38 → 0.39 |

These are different workloads and whole pipelines on a shared machine.
The WAL workload uses [known fields](../../experiments/durable-wal-replay/examples/bench.rs#L276-L291);
it doesn't verify nonempty typed extras through storage. The [crash test
writer](../../experiments/durable-wal-replay/src/bin/writer_app.rs#L98-L137)
uses Row. Ex5's Column arrays are independently decodable but still hold the
pool alive via [TileGuard](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L2683-L2713),
confirmed with a weak reference. Add a real Column-to-independent-reader
round trip with nonempty extras before claiming identical recovery.

**Comparison drift:** `cargo check --locked --offline --all-targets` passed
for the raw arena, SHM sidecar, Column and durable WAL. `zero-registry-frontends`
still pins `tracing` 0.1.44 vs 0.1.45. `memory-geometry-allocators` and
`predecessor-free-and-flight-recorder` needed lock updates; isolated copies
then failed type checking with Arrow 58 vs 59 `RecordBatch`es. Pin historical
baselines to their whole revision or keep live comparison manifests aligned.
