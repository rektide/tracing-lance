---
type: DesignExploration
title: "Record once, ask a better question tomorrow"
description: "A proposed direction for the graduated toolkit: live and replayable analyses, inspectable incidents, and evidence for authoritative streams. Includes a first demonstrator and decisions to defer."
resource: /design/architecture/recording-horizons0.gpt63a.md
status: proposal
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Human direction on composable offerings, complete tracing and growth; post-graduation review and forward design' }
  - { resource: 'agy://760da0b7-1424-4329-91f3-1350383fe48e', title: 'Earlier direction on deferring interpretation, delivery modes and the role of Lance' }
  - { resource: /design/architecture/after-graduation0.gpt63a.md, title: 'Cross-run join, timeout receipt and worker lifetime witnesses' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Multiple offerings, bounded and uncapped collection and optional views' }
  - { resource: /ROADMAP.md, title: 'Earlier request query, fidelity and archive ideas' }
  - { resource: /design/tracing/otel-conventions0.gpt62s.md, title: 'Prior separation of run identity, occurrences, source and links' }
  - { resource: /design/tracing/tls-performance-handoff0.gpt63a.md, title: Early direct submission and noncommuting update exercise }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Earlier independently accepted positions and quiet-tail evidence }
  - { resource: /design/reader/wal-resume0.gpt62a.md, title: Counterexample to physical-only resume after retirement }
  - { resource: /crates/lease/src/lib.rs, title: Generic borrowed processor surface }
  - { resource: /crates/metrics/src/lib.rs, title: Live measurements using compiled field plans }
  - { resource: /crates/lance/src/decode.rs, title: Current decoded observation surface }
  - { resource: /crates/lance/src/reader.rs, title: Current replay work and accumulation of the entire suffix }
  - { resource: /crates/flight-recorder/tests/flight_recorder_suite.rs, title: Different current integration points for required recording and optional incident selection }
  - { resource: /crates/flight-recorder/src/column.rs, title: Sealed-tile ownership and selective materialization }
---

# Record once, ask a better question tomorrow

**My bet: the distinctive thing to build next is the ability to write an
analysis *after* the interesting execution and then run it live on the next
one.** You already have two ways to collect facts cheaply. Now make it cheap
to change your mind about what those facts mean.

Suppose a service returns a 503. The dashboard shows the failure rate.
The on-call engineer wants the child span that changed the request's status.
Tomorrow someone suspects that *successful retries* are hiding the same
problem. Can they write a new processor, run it over yesterday's recording,
then attach it to today's traffic without reinstrumenting the service?

There is a second, harder question: **did the retry charge the customer
twice?** Request history explains what the program observed. A payment
stream should establish which changes took effect. I'd build those two
examples against the same failure schedules. The second one is how I'd
keep [authoritative event sourcing](#the-authoritative-companion) central
while the first makes the toolkit immediately useful.

## One demonstration I'd commission now

Build **“follow this request across a restart”** as an example in the isolated
Lance workspace. Start with a small Rust program someone can run, inspect and
modify. The [current qualification fixture](../../crates/lance/tests/row_and_column_qualification.rs#L423-L541)
already does most of the process choreography. The new work is what the
reader can answer.

1. Two starts of the same instrumented service write to one retained shard.
   Use ordinary `#[instrument]`, `Span::record` and events. Each opens
   `checkout`, moves the future to another worker, follows another span,
   and emits a final quiet event. A records attempts 1 and 2; B stops after
   attempt 1. Include a healthy control that never triggers anything. Give
   both runs identical local span numbers and one repeated payload.
2. During capture a cheap live processor counts attempts and flags a slow
   request. Have an optional reader fall behind. Save what the required
   destination actually confirmed. Stop one run before its root closes.
3. From a fresh process, show the incident and follow its references into
   the full recording. Display **unknown** for the absent close. Demonstrate
   that a narrow window can miss context which is still present in history.
4. Add a new analysis *only to the reader*: count requests that saw a 503
   before a later success. Run it across the saved data, then install it live
   and compare results on the same fixture. Use the application attempt
   numbers, and deliberately deliver attempt 2 first. Without those numbers
   or other order evidence, report indeterminate cases separately.
5. Run with Row, then Column. Repeat with a capped waiting producer and an
   uncapped burst. The expected answers stay the same; the cost and memory
   traces should differ.

The output I'd like to see is closer to this **illustrative** transcript
than another rows-per-second table:

```text
run A   checkout 7   status 503 → 200   recovered after retry
run B   checkout 7   status 503         close not observed
run B   checkout 8   status 200         no incident; present in full history
incident B           parent outside window; found in retained history
live view            2 optional batches missed; refreshed through receipt B:4
required recording   verified through B:4; later rows not claimed
new analysis         1 recovered, 1 indeterminate, 1 first-try success
```

Keep the first output textual. Make the reader depend only on the delivered
artifact, not on a producer registry. The deciding failure cases are a wrong
parent that *does exist* in the other run, a receipt beyond the visible tip,
a field omitted before admission, and two equal rows with different restart
positions. If the example can't distinguish these, fix the evidence before
building a UI.

## The small pieces this experience needs

### A recording has a beginning and a vocabulary

Make one immutable **run description** available alongside the first batch:
fresh capture ID, source, schema and field-selection policy, clock basis and
calibration. Keep stable metadata out of the per-event hot path. Bind batches
to that description even if another process repackages them. Check that an
old segment can still be interpreted after a new run changes promoted fields.

There are four useful questions and four different keys:

| Question | Minimum useful coordinate |
|---|---|
| Which span is this? | Capture run + non-reused open key. A worker may move. |
| Which observation is this? | Stable occurrence key in its source stream. Two equal payloads are still two occurrences. |
| What did the destination confirm? | Source, destination shard and confirmed range with a named survival level. |
| What can this consumer skip? | Its own accepted position per source stream, saved after its work succeeds. |

The [older native design](../tracing/otel-conventions0.gpt62s.md#core-otel-model-and-native-implications)
already knew much of this. Bring the distinctions back. A column needn't be
added for each one. For example, capture ID may be constant for an entire
group of batches, and a consecutive range can sometimes be stored once.
Do not manufacture order across independent writers.

**Time is the first interoperability test.** [Row writes the supplied
timestamp](../../crates/arrow/src/lib.rs#L710-L726); [Column converts in place](../../crates/column/src/convert.rs#L171-L177).
`RdtscClock` can provide ticks, wall time is microseconds, and fallback can
be monotonic nanoseconds. Both outputs say `UInt64`. The [current decoded
observation](../../crates/lance/src/decode.rs#L120-L131) doesn't expose time.
Carry units and origin or normalize explicitly. A replay that cannot tell how
long anything took is a poor flight recorder even with perfect row counts.

### A recording can say how far it is complete

I want to ask a running service for a **finite cut** and get a useful answer
while it keeps emitting. Start with one required destination. On demand:

1. Snapshot which source lanes belong to the cut and each lane's published
   boundary. Keep a retiring lane responsible for its old rows. A worker
   change moves the work; it doesn't give it a new identity.
2. Drive the partial tiles, Row processor buffers and pending writes from
   the reader side. Freeze the target even under continuous input. A writer
   that finished its last callback and parked forever owes no further action.
3. Return the boundaries covered by the required destination, with evidence
   for omissions, failed lanes and any still-unknown writes. A missing reply
   leaves the result incomplete. Keep the optional view's progress separate.

For example, `published={east:40, west:9}`, `confirmed={east:40, west:8}`
means “west 9 is outstanding” even if east is now at 900. If west 9 arrives
with a missing required field, the cut is stored but incomplete. Make the
scope of callbacks racing the cut explicit; an exact wall-clock snapshot
of the entire application would be a much stronger promise.

This makes **complete ordinary `tracing`** a testable session property.
A blocker, a refusal and an unbounded backlog have different consequences.
Run one test with capped credit and an independent drain, one growing
without a configured ceiling up to allocator exhaustion, and one deliberately
shedding optional work. Meter total owned bytes including spill, retained
arrays, detached copies and queued writes. A synchronous emitter cannot wait
on the only thread capable of returning its credit.

### An analysis has a cheap live path and a reproducible answer

Start with one calculation, not a universal record trait. Let the existing
[metrics processor](../../crates/metrics/src/lib.rs#L121-L187) read slots
directly. Write a small second adapter that projects only the necessary
columns and typed extras from replay. Share the reduction and its rules for
missing fields, repeated values and merging. Compare their answers against
an independent input list, not just against one another.

This is where deferred callsite planning gets a second life. A live plan
maps a static site to field indices. A replay plan maps an Arrow schema and
dictionary to the same logical inputs. **Share the question and the result;
specialize the reads.** A useful second example would be a stateful span
reducer. If two real examples need the same abstraction, extract it then.

Pull the reusable typed decoder toward `trace-arrow` or a small read-side
module once a non-Lance caller actually uses it. Keep storage discovery,
receipt validation and checkpointing in their native libraries. A caller
who only wants a process-local counter should still be able to use
[`Processor<T>`](../../crates/lease/src/lib.rs#L94-L105) without Arrow.

### An incident can be a selection over a recording

There are two compelling products here:

- **Memory-only black box.** Keep a bounded history, record explicit losses,
  and on a trigger hand over an independently usable bundle. No background
  database required. This is the right first offering for a test runner or
  a developer who needs the last actions before a failure.
- **Continuous recording with incident bookmarks.** Write the history once.
  A trigger records its reason, run, per-stream ranges, selected relationships
  and known holes. A later reader can expand the window, attach a new analysis
  or resolve a missing parent. A bookmark doesn't keep referenced bytes alive;
  state a retention guarantee or materialize the selected data before expiry.

For the [missing Column assembly](after-graduation0.gpt63a.md#the-missing-assembly),
let one drainer examine a borrowed tile, remember only trigger candidates
and occurrence keys, and convert it once for the required writer. Resolve
keys to ranges as receipts arrive. Use the same selection rules on replay.
If the selector is optional, a stall can miss an alert; rescan the affected
range when it catches up. If every alarm must fire live, the detector is
required work and needs its own budget. Force a trigger on the very batch
the optional tap refuses; the recording must still explain the incident.

If the dashboard misses three
batches, mark the hole and refill from the required recording once its
receipt covers the interval. If there is no recording, show a gap. Test the
handoff with overlap and duplicate values. A **latest-value** dashboard can
instead reset from a snapshot; an **every-occurrence** consumer must resume
from its own accepted position. They don't need the same machinery.

## The authoritative companion

Start with one business stream and one owner. An application submits
`(stream, expected_version, event_key, payload)` and can refer to `event_key`
even after the submitting process dies. The key belongs to the application;
a fresh capture ID on restart must not turn a retry into a new charge.
Use a small in-memory reference ledger and a retained-WAL implementation
of the same exercise. Let the ledger say what is legal, not the transport.

For `checkout/7`, start at version 11 with a $30 authorization. Submit
`capture $20` at version 11, then `release remainder` at version 12. Reverse
their arrival across two CPU lanes. Releasing first would leave nothing to
capture. Give a different stream work while the first is waiting.

| Situation | What I would let the caller rely on |
|---|---|
| No capacity before admission | Refusal returns the owned event for retry, as [Row `offer` already does](../../crates/lease/src/lib.rs#L734-L748) for its row. An admitted in-memory event is pending. |
| Missing predecessor | The owner waits within a budget or rejects the unexpected version. Neither arrival order nor a timestamp settles the conflict. |
| Timeout after admission | Outcome unknown. Keep the key. Reconcile against the fenced writer's history before authorizing a retry. Absence on a lagging read isn't rejection. |
| Same key and intent seen again | Return the prior confirmed outcome, including the assigned version. Check identity **before** rejecting a stale expected version. The same key with changed intent is a conflict. |
| Successful commit | One logical transition with a specific version and a receipt naming the destination, range and survival level. Persist the key and intent with the transition; rebuild any lookup index from that evidence. |

The decisive test: interrupt the first reply after publication, restart,
and resubmit the same intent. Recover exactly `$20 captured, $10 released`,
one occurrence of each accepted transition, and no missing acknowledged
keys. Then kill **the reader process** between applying a transition
and saving its checkpoint. A projection needs atomic state-plus-position or
idempotent application by key. A WAL receipt alone says nothing about a
separate payment provider's side effects.

This is the [earlier ordering exercise](../tracing/tls-performance-handoff0.gpt63a.md#new-requirement-event-sourcing)
with an observable answer. I would partition stream ownership only once
the single-owner example works. Move ownership with a fenced handover and
carry the last version and the retry history with it. Keep collection
CPU-local and let unrelated streams go out of order.

**A useful join between the products:** include the business key on the
request span. From a disputed transition, jump to the attempts and timing
that led to it. From a timeout, look up whether the transition committed.
A diagnostic session may expire without erasing the business decision.

## Where I would put the next bets

| Direction | First useful proof | What would change my priority |
|---|---|---|
| **Request history and replayable analyses** | The example above, including one analysis written after capture. | First choice: exercises nearly every new boundary and gives a human a useful answer. |
| **Authoritative direct submissions** | The two transitions above. Write the reference ledger while fixing writer ownership and cancellation. | Take the storage implementation ahead of broader query work once the first restart example works. Only callers needing a per-event reply need the direct API. |
| **A small always-on recorder** | Run an ordinary test suite with a bounded recorder. Keep only failing cases, prove the final quiet event is available, and inspect an artifact from a different process. | If producer death is the dominant failure, use the [shared-memory peer](../../experiments/rseq-shm-sidecar/README.md) as the capture owner. Test the supervisor and the unflushed tail separately. |
| **Long-lived follow and archive** | Follow a quiet stream during a large catch-up, resume mid-batch after a writer epoch change and show bounded time and memory to first useful row. | Prioritize as soon as retained-log reopen or full-tail materialization is the limiting cost. Reuse the [older fairness and restart fixtures](../reader/native-tail-check0.gpt62s.md#what-was-exercised); require [handoff evidence](../reader/wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample) before deleting history. |
| **Runtime and placement specialization** | Measure application p99 and useful work at matched retained bytes, including spill, slow storage and lane handoff. | Promote the configuration that protects the application under its actual workload. Do the NUMA comparison on real separate domains. |

One storage choice is worth making early: expose a **bounded read turn**
before building long-lived follow. Today [reopen scans the retained
history](../../crates/lance/src/reader.rs#L111-L149) and [replay collects
the suffix](../../crates/lance/src/reader.rs#L333-L438). A caller that wants
the next 100 observations should be able to stop after accepting 17, restart
there and give a quiet neighbor a turn. Bound discovery and bytes read as
well as output rows. Measure time to first answer, peak resident memory
and cost when already caught up. Save a second, verified prefix index only
if measurements show the need. Never make an index the only evidence of
which updates committed.

## How I'd keep the toolkit navigable

Keep the modules where they are. Offer **recipes** for “observe this
process”, “keep an incident” and “record and resume”. Each recipe should
say who drains, who may block, what grows, who owns retained memory, and
what a successful stop returns. Let the examples select tested defaults;
the underlying parts remain available individually.

The first thing to prune is **duplicate maintenance**. Run the shared
exercise against the graduated crates and retain old experiment revisions
for historical comparisons. Keep distinct mechanisms when they buy a real
use case. Avoid a matrix promising every emitter, storage layout, driver
and sink in every combination.

I'd call the next round successful when somebody can use one recipe, add
one new question of their own, and get the same defensible answer from a
recording after the application is gone.
