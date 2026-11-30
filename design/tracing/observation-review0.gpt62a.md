---
type: ImplementationReview
title: What the native producer actually observes
description: Callback delivery, span identity, marker fields and mapper fidelity in the Rust producer at ea2f2ce7, with a filter and cross-registry WAL witness.
resource: /design/tracing/observation-review0.gpt62a.md
status: reviewed-with-corrections
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd45fc4a4ffeNi0ZhVS0Xd5pRM', title: Review the landed callbacks and execute a scoped native WAL, filter, PID and JSONB witness }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Accepted PID location, producer-first gates and direct-appender correction }
  - { resource: /design/tracing/producer-build0.gpt62a.md, title: Design being reviewed }
  - { resource: /capture/src/capture.rs, title: Incoming callback resolution, key installation and recursion policy }
  - { resource: /capture/src/mapping.rs, title: Two visits, one mapper, omissions and diagnostics }
  - { resource: /capture/src/worker.rs, title: Producer flags, marker creation and append-time sequences }
  - { resource: /storage/native/src/wire.rs, title: Runtime schema binding and observation codecs }
  - { resource: /capture/tests/native_process/fixture.rs, title: Real hook vectors, two thread tokens, duplicate observations and marker fixtures }
  - { resource: /capture/tests/native_process/archive.rs, title: Independent native JSONB WAL and post-retirement base readback }
  - { resource: /capture/tests/mapping.rs, title: Whole-observation policy and lost-open qualification }
  - { resource: 'https://docs.rs/tracing-subscriber/0.3.23/src/tracing_subscriber/filter/layer_filters/mod.rs.html#813-819', title: Filtered forwards an edge only when both spans are enabled by that filter }
  - { resource: 'https://docs.rs/tracing/0.1.44/src/tracing/span.rs.html#1310-1317', title: Span::follows_from converts the predecessor to an optional subscriber-local Id }
---

# What the native producer actually observes

**Recommendation: accept the occurrence and span model; correct the routing and marker contract before freezing the tail’s input schema.** At `ea2f2ce7` (core `e703f4b2` plus the lost-open test), the producer captures all seven ordinary callback kinds, distinguishes execution from lifetime, and preserves repeated edges, values and events. I found no need for a new edge kind, a global clock, or a change to `(capture_id, producer_seq)`. I did reproduce a plausible-looking **wrong local edge** when the application passed a span from another registry, and two conflicting `process.pid` occurrences on a single start marker. A reader cannot repair either by inspecting the row.

## Corrections before tail

### 1. High: specify the dispatch boundary for parents and links

`on_follows_from(B, A)` receives only two subscriber-local `Id`s. It resolves both in **B's** `Context`; the stored run qualifier correctly identifies that lookup, but doesn't authenticate where the caller obtained A. A valid-looking local ID from a different registry can resolve to the wrong span. One capture layer per registry is necessary but doesn't prevent this misuse when two dispatchers coexist in one process.

I ran a disposable Rust example against an unchanged copy of the reviewed crates. It created a private JSONB table, one capture layer with `with_filter(filter_fn(|m| m.name() != "mid"))` and a peer layer on the same registry. A second registry supplied a live span named `foreign`. I entered local `a`, entered `mid`, opened local `b`, emitted contextual and explicit-parent events, and invoked `b.follows_from` four times. Shutdown and native WAL decode reported **zero drops of every class**:

| Action | Durable result |
|---|---|
| Open `b` contextually inside `mid`; emit a contextual event there | Both rows named **`a`** as parent. `mid` was present for the peer but hidden from capture's `Context`; `span.parent()` / `lookup_current()` can yield a visible ancestor. |
| Emit event explicitly parented to `mid` | Event survived with null parent, not `a`. |
| Follow `mid`, disabled for capture by subscriber `Filtered` | **No edge row.** The filter requires both endpoints enabled before calling the layer. |
| Follow an enabled span excluded only by `ProducerConfig::target_roots` | **One edge row, null related pair.** The callback arrived; B was tracked, the predecessor was not. |
| Follow `foreign` from the other registry | **One edge row, related = local `a`.** Both raw IDs printed `1`. B's structural parent was unchanged. |
| Follow `Span::none()` | **No callback/row**; `Span::follows_from` received no predecessor ID. |

The [capture guide](../../capture/README.md#what-gets-captured) is too categorical on null references and ancestors. **Fix:** document that explicit parent IDs and follows-from predecessors must come from the same live dispatch as the subject/event. Guard this at the application/propagation boundary, where both handles still have provenance. A `Layer` cannot reliably reject a foreign raw number that collides. Don't attempt a registry-global search, emit remote IDs, or invent null edges for callbacks never delivered. Add a real `Filtered` + peer regression covering the first four cases above; distinguish target exclusion, subscriber filtering, disabled instrumentation, and lost admission. Consumers can count **observed edge callbacks**, not all causes the application attempted to express.

### 2. Medium: make the collected PID unambiguous on a start marker

`markers=false` by default; `include_pid` and descriptors require markers, `include_source_location` is independent. The [build decision](native-build-flight0.gpt62a.md#architecture-decisions-for-the-build) prefers optional PID **in marker fields**. The worker correctly gathers it on start only as `("process.pid", "u64", actual_pid)`. Yet `Observation::pid` and a fixed `pid: UInt32?` column also exist and are always null on producer output. A plain `SELECT pid` therefore never reports the collected PID. The process fixture explicitly asserts the null column even when PID was collected.

Worse, the config accepts a user descriptor called `process.pid`. With `include_pid=true` my first row contained, in order, `("process.pid","text","not-a-pid")` and `("process.pid","u64",958176)`; with the flag off the same descriptor would still appear as operator-supplied text. This isn't a UUID/sequence collision. It makes the *system field* unreliable by name, especially for first-match clients.

**Fix:** reserve `process.pid` in the start-marker **descriptor API** (including when collection is off), reject the conflict before shard reservation, keep the sole collected integer on start, and remove the unused fixed PID field before pinning the new wire format, per the agreed preference. Record the pre-release format change explicitly; don't silently treat old layouts as equal. Do not ban duplicate names in application observations. Test markers off, start/stop without PID, with true PID, same service descriptors on distinct runs, and a rejected collision. Keep PID/`service.instance.id` out of occurrence, span and bookmark keys.

### 3. Medium: correct the admission example

The [quickstart](../../capture/examples/quickstart.rs) and capture README assert one emission implies `flush_wal()?.through_seq == 1`. `Sink::offer` uses `try_lock` against the worker, so even a single valid event on an empty source can be rejected as `contended`. The checked-in fixtures account for this; the first user-facing example does not. Inspect progress and drop counts and report what happened; don't recommend replaying arbitrary callbacks to fill an expected sequence. Clarify that `field_counts()` increments during mapping *before* final offer: a field omission can be counted on an attempt that later loses admission. It isn't a count of omission items in durable history.

## What is already fit for the reader

- **Identity and callback mix.** The [layer](../../capture/src/capture.rs) installs a fresh nonzero span key and resolved structural parent before offering its open. Parent and subject qualify with the row's run; related has its own complete qualified pair. `ea2f2ce7` exercises a rejected oversized open followed by a child, edge, enclosed event and both closes: the lost predecessor retains its key, unlike an untracked span. No FK to an open row. Separate producer UUIDs distinguish two spans even when their local counters and callsite names match. Unknown `kind` strings decode without coercion. Sequence identifies occurrences, not spans; assignment precedes one serial native append after admission. Equal wall times and equal payloads need no tie-break in the reader.
- **Execution.** Open/update/close, enter/exit, event and follows-from remain distinct. A nonempty update mapped to zero fields survives; empty input updates generate none. The process fixture checks two identical updates, two predecessors including a repeated edge, nested enters/exits and traversal on another thread. Nonzero TLS tokens denote the callback thread qualified by run, including for exit; they are not tasks, OS TIDs or matching interval IDs. This fixture uses the second thread *after* the first exits, not two overlapping entries; that stronger concurrency test is still useful. Ordinary clones do not create spans or close rows. `on_id_change` only copies tracked identity when old and new resolve, appropriate for the supported `Registry`; no promise about custom subscribers with different close semantics.
- **Mapper.** One borrowed view of bounded, owned typed inputs plus deferred opaque positions, on the callback thread, before enqueue; no registry extension lock across user code. It can use the whole event, preserve/reorder/duplicate occurrences, or skip a field. A second synchronous visit formats only requested positions, once per input. Strict mode never exposes the formatter. Native `%`/`?` are representations; no underlying object or assured discriminator. Row bounds, invalid clock and failed offer can independently prevent publication. Reentrant tracked close bypasses the application mapper. The TLS guard deliberately suppresses **all capture layers on that thread** while any capture is mapping (including explicit dispatch into another registry); this is broader than the design's per-capture phrasing. Document it as cycle prevention. Sibling noncapture layers are not disabled by this guard.
- **Codec.** List/struct requires one active nullable value slot per item and preserves order/duplicate names; tagged JSONB is real `lance.json` with typed triples. The process fixture checks physical extension metadata in WAL and logical values after archive/retirement, including positive signed/unsigned duplicates and exceptional f64 bits. As an additional codec-only check, I passed 65,536 deterministic xorshift64 bit patterns as `FieldValue::F64` through `TableLayout::tagged_jsonb().encode/decode` on the locked graph: zero bit mismatches, zero failed batches. This sample isn't an exhaustive float proof or an archive benchmark. The four checked-in `mapping` tests also passed in this review, including the lost-open follow-up. I inspected the process fixture/oracles; I did not rerun the whole process-kill suite.

## Follow-ups that don't block logical tail work

1. **Decimal diagnostic:** `FieldLayout::accepts` combines slot compatibility and decimal coefficient fit into one boolean. With a `Decimal128(2,0)` slot, emitting `FieldValue::Decimal128(100,2,0)` yields `incompatible_slot` even though both types match; the problem is range overflow. Report `omitted_overflow`, preserve siblings, and keep a genuine scale/type mismatch distinct. The existing integer conversion helpers already distinguish the two outcomes.
2. **Right-sized layouts:** v1 allows custom *additional* nullable scalar/decimal children, always requires `name` and all nine stock slots, and rejects unrecognized nullable types. Two runtime mappers can use disjoint slots on the same table. It does not allow provisioning an `i64`-only payload or a narrower encoder binding an arbitrary newer nullable child by constructing typed nulls. The capture guide largely describes the implemented subset; don't market previous cross-feature probes as product behavior. No reader feature negotiation is necessary for the present layouts.
3. **Coverage worth keeping:** exercise the same span name/local number on both real runs, true simultaneous enters on two threads, and markerless/start-only death without inferring a missing stop. Assert per-thread subsequences and key equality within run; avoid requiring a cross-thread global timestamp order. All span callbacks are on for tracked spans; returning no fields doesn't disable a kind. Per-kind traffic controls are a possible producer policy, not needed for tail correctness.

The tail can use this model once the relationship preconditions and canonical marker schema are settled. It must pass through missing references, repeated observations, unknown kinds and empty fields while advancing only by caller-accepted contiguous sequences. It should not pair exits, reconstruct hidden ancestors, deduplicate equal events or discard an update whose open is missing. The separate archive-integrity review determines storage readiness.
