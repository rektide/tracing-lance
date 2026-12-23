---
type: DesignAssessment
title: "After the two waves: what do we want to be able to ask?"
description: "Decision brief for a general multicore collector: where to specialize, when observations become visible and what to try before choosing a transport."
resource: /design/architecture/crossroads0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-22 }
updated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-23 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Test cross-CPU recording, capture toolkit requirements and connect the original integration plan to the subsequent composition review' }
  - { resource: 'opencode://ses_d606535a8ffeMB7fnzR728oj3V', title: 'Sol identified the original delivery and ordering direction and mapped the research sessions' }
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: 'Messages 1479–1481: quiet writers, 100% acceptance goal, deterministic block grants over neighbor probing' }
  - { resource: 'opencode://ses_de8eae350ffelJDroAHGGr9FHe', title: 'Messages 237–239: persisted WAL as the restart point for the systemd journal use case' }
  - { resource: 'agy://760da0b7-1424-4329-91f3-1350383fe48e', title: 'Messages 180, 224 and 226: defer work, Lance as one sink, both contracts, out-of-order reads' }
  - { resource: 'agy://8147df07-5f70-4ca5-bbc9-d58b349c9908', title: 'Provisional identity, flexible consumer count, placement and thread-per-core hosting' }
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Two experiment waves, integration claims and the request for orientation before an RFC' }
  - { resource: /design/architecture/quiet-lane0.gpt63a.md, title: Cross-CPU parent visibility and recorder credit probes }
  - { resource: /design/architecture/options0.gemini-4-carbon.md, title: Original alternatives }
  - { resource: /design/sinks/lance-review0.gpt63a.md, title: Earlier flush, shutdown, recovery and fidelity witnesses }
  - { resource: /design/tracing/tls-performance-handoff0.gpt63a.md, title: Direct event sourcing and replay acceptance test }
  - { resource: /SCHEMA.md, title: Historical native/2 distinction between occurrences, span relationships and consumer positions }
  - { resource: /crates/capture/src/lib.rs, title: Layer admission, drop counters and references to an opening stamp }
  - { resource: /crates/lease/src/lib.rs, title: Current block directory and growth limits, borrowed slices, sequential fan-out and cuts }
  - { resource: /experiments/predecessor-free-and-flight-recorder/src/predecessor_free.rs, title: Cursor stamp mutation and the adversarial cut test }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: Numeric coercion at collection time }
  - { resource: /experiments/per-cpu-soa-pipeline/README.md, title: Mixed tracing and pre-sealed consumer trials }
  - { resource: /experiments/rseq-per-cpu-arena/README.md, title: Atomic reservation control }
  - { resource: /experiments/tls-grants/README.md, title: Equal-capacity burst, free-block directory and retry controls }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: Shared tile recycler, active CPU slots, neighbor probes and publication }
  - { resource: /experiments/zonal-compio-lanes/README.md, title: Lane consolidation and cooperative execution }
  - { resource: /Cargo.toml, title: Seven workspace members and standalone experiments }
  - { resource: /experiments/zonal-compio-lanes/Cargo.toml, title: Zonal consumer dependencies on the workspace }
  - { resource: /experiments/per-cpu-soa-pipeline/Cargo.toml, title: Columnar pipeline dependencies on the workspace }
  - { resource: /experiments/rseq-shm-sidecar/README.md, title: Host-death accounting with a surviving reader }
---

# After the two waves: what do we want to be able to ask?

> **Follow-up at `49fbd84b`:** The shared exercise, CPU hint, segmented Row
> pool, quiet-lane controls and optional taps now exist. This is the earlier
> planning snapshot. Start with the [composition review](toolkit-review0.gpt63a.md)
> for current evidence and the next step.

**The opportunity is to capture a fact once, close to the CPU doing the
work, and let several consumers put it to different uses. When consumers
fall behind, the application can pay in memory, waiting time or lost detail.**

Imagine a checkout changes from `pending` to `paid`. A counter can fold the
event and forget it. A flight recorder can keep nearby details until the next
incident. A system rebuilding the order tomorrow needs the change intact, in
the right stream, even if the process died just after saying “paid.”

**User direction after the review:** build a toolkit with multiple offerings
that people can assemble. Keep exploring distinct systems now and expect to
prune some later. Composability should outlive this exploratory phase.
Ordinary `tracing` must be capable of
complete flight recording. Internal tools are welcome in many cases.
Backpressure is optional. A recording must also be able to grow without a
configured ceiling, even if that ultimately exhausts memory.

[Three options](#how-the-three-options-fit) · [Integration](#what-to-integrate-now) · [Resume the session](#resume-the-experiment-session) · [Conversation guide](discovery0.gpt62s.md) · [What actually ran together](index.md#which-parts-ran-together) · [New two-CPU evidence](quiet-lane0.gpt63a.md)

## What you already answered

Before Antigravity, [the intake discussion](opencode://ses_d95fc2336ffe3r3JviH4YMLLQv)
#1479–1481 set three important tests: a thread may never wake again; 100%
acceptance is a goal for event sourcing; don't make admission depend on a
lucky walk among neighboring buffers.

In the [earlier Antigravity conversation](agy://760da0b7-1424-4329-91f3-1350383fe48e)
you wanted to defer work using static callsite metadata (#180), make Lance
one crate among many (#224), and support **both** delivery contracts (#226):
“I personally value the authoritative event sourcing the most.” You accepted
cross-thread reads arriving out of order. The later [topology request](agy://8147df07-5f70-4ca5-bbc9-d58b349c9908)
asked for freedom to place and scale consumers. [Discovery #71](agy://93066a9d-27db-40c8-ba01-7b5702285c03)
made attachable `tracing` explicit.

These fit together. A reader may encounter a close before it sees the open
and still join them by identity. For a replayable stream, the consumer must
also know whether a preceding change is missing. Neither requires putting
every thread in the process on one global timeline. A useful distinction from
the [earlier schema](../../SCHEMA.md#columns-in-physical-order) carries over:

| Question | Identity that answers it |
|---|---|
| Where can I write cheaply right now? | CPU or lane. This may change on migration. |
| What request does this belong to? | Span key and its links. These travel with the work. |
| Which update comes next? | Logical stream and position, when order matters. |
| How far can I safely replay or resume? | The named writer's confirmation or the consumer's own accepted position, depending on the job. |

## Complete flight recording through tracing

My proposed test: start recording, run an already instrumented application
and its dependencies, then ask **“do I have everything through this point?”**
The recorder should be able to answer without changing those callsites.

- **Define the scope before capture.** Record the filters, field policy and
  interval. Cover every selected event, span open, update, enter, exit,
  follows-from edge and close delivered to the recorder. Preserve field
  occurrences and links across CPU changes. A span opened before the interval
  is a boundary case; an open lost inside it is a gap.
- **Check completeness at a checkpoint or stop.** Include quiet lanes and
  unfinished processor work. A successful checkpoint must account for all
  in-scope observations through its boundary, including the last event if
  nothing follows it. A lost row or unexpected field omission prevents a
  complete result. Numbering only successful admissions can hide both.
- **Keep retention explicit.** A rolling recorder can guarantee a declared
  window; a full session must retain or continuously drain its earlier data.
  A trigger can select what to display or export. It cannot retroactively
  collect a disabled event. State separately whether the result is in memory,
  survives application death, or has been confirmed by durable storage.

Use a direct API when the caller needs an immediate refusal, ownership back
for retry, or confirmation of a particular event. Both paths can feed a
complete recording. A per-event receipt is an additional caller capability.

## Capacity and backpressure are separate policies

Choose **what must be retained** separately from **how to absorb a backlog**.
The same complete `tracing` recording should work under either of the first
two policies below. These are proposed configurations, not current API names.

| Policy | When the reader falls behind |
|---|---|
| **Grow without a cap** | Reuse free blocks first, then allocate more for rows and variable-length data. No intentional wait for reader credit, eviction, or shedding due to backlog. Allocation takes time; OOM may end the process. |
| **Backpressure** | Use fixed capacity or grow to a limit, then wait for the reader to release capacity. Requires a reader that can make progress independently. |
| **Refuse** | Return an unaccepted value to a direct caller for retry. A `tracing` callback cannot return it to its caller; a missed required event makes the recording incomplete. |
| **Best effort or rolling history** | Count refused input or evict history outside the promised window. Distinguish both from omitted fields. |

Uncapped **backlog** doesn't require keeping processed blocks forever. A
full recording held entirely in RAM also needs growing **retention**; a
recording streamed to storage can recycle confirmed blocks. Neither growth
policy determines what survives process death.

Today [`Authoritative`](../../crates/capture/src/lib.rs#L253-L280) selects
[blocking admission](../../crates/lease/src/lib.rs#L610-L642). A recording's
completeness should be independent of that choice. [FanOut](../../crates/lease/src/lib.rs#L81-L105)
calls both processors synchronously, so a slow optional export can still
delay required work or cause an uncapped pool to grow. A destination's
confirmation is separate from admission to memory.

For the [journal example](opencode://ses_de8eae350ffelJDroAHGGr9FHe) #237–239,
you already chose the last persisted WAL row as the restart point. The
analogous boundary for a generic processor is still a design choice.

## The combination worth testing

**CPU-local writing, shared spare blocks, independently readable prefixes.**
This reuses three different discoveries. The [raw CPU arena](../../experiments/rseq-per-cpu-arena/src/arena.rs#L188-L215)
can report its local ring full while other rings are empty. The
[tile pool](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1011-L1030)
already shares spare tiles, but [probes neighbors on contention](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1197-L1299)
and normally publishes at rotation. The [older grants](../../experiments/tls-grants/README.md#ownership-and-costs)
lend block IDs while the reader keeps access to committed rows.

Try a CPU-local current block with a short writer loan. Get additional block
IDs from the shared pool on turnover. Keep a reader able to see committed
prefixes before the block fills. Make contention, local exhaustion and
global exhaustion observable separately. This buys a chance to handle a hot
CPU and a quiet CPU well at once. It costs coordination on turnover and a
protocol for deciding when a partially read block is safe to reuse. Start
with ordinary synchronization; test that cost before optimizing it.

**Bound the number of active write positions by CPU count; let outstanding
data determine the number of backing blocks.** The current
[directory](../../crates/lease/src/lib.rs#L33-L41) has 1,024 entries per pool,
block IDs occupy 16 bits, and [construction](../../crates/lease/src/lib.rs#L319-L329)
reserves reader capacity up front. Setting a very large `max_blocks` cannot
provide uncapped growth. Try adding segments on demand, each with its own
free directory and stable block addresses. A block reference needs to
identify its segment as well as its slot and generation. Keep this work on
block turnover, off the common per-event path.

## How the three options fit

Using [Antigravity's original numbering](discovery0.gpt62s.md#decisions-the-rfc-must-make):

1. **Per-CPU columns — a fast path to analytical batches.** Take the locality
   and direct column writes seriously. The distinction I care about is
   *whose schema*: time, kind, identity and links are useful to almost
   everyone; turning `status` into an unsigned integer is an application
   decision. A general collector can be columnar. The prototype's particular
   application schema should have to earn its place.
2. **General collector with elastic lanes — a starting point for custom processors.**
   Preserve typed facts, defer interpretation and let one or several workers
   drive the readers. Start with a dedicated thread; keep a bounded drain turn
   usable from `compio`. This choice doesn't commit us to a byte codec. The
   [16-byte frame](../../experiments/memory-geometry-allocators/src/byte_slab.rs#L246-L272)
   targets fieldless lifecycle events; the elastic experiment used existing
   leases. The whole proposed combination hasn't run together.
3. **Shared-memory sidecar — choose by failure model.** Move this first if the
   decisive demonstration is killing the app and reading its last unflushed
   events. Otherwise keep it as a second deployment. A fixed mapping needs
   a growth protocol to offer uncapped backlog. [Host `SIGKILL` recovery](../../experiments/rseq-shm-sidecar/tests/sigkill_sidecar.rs#L130-L186)
   ends at a surviving reader's Arrow batches; durable replay needs
   [another acknowledgement](../sinks/lance-review0.gpt63a.md#what-were-buying).

## What to integrate now

**Keep several working assemblies. Share parts when a second assembly can
actually use them.** Growing or waiting for space is a policy. A processor
borrowing a readable prefix, an Arrow consumer retaining an immutable tile,
and a sidecar reading another process's memory have different ownership
rules. Those differences can justify separate libraries and ready-to-use
combinations. Users should be able to start with one and replace a part
without having to construct every layer themselves.

**Starting point after the as-is check-in:** use the seven crates in the
[root Cargo workspace](../../Cargo.toml) and both experiment waves in this
checkout as the comparison baseline. The check-in preserves the alternatives;
the experiments still have independent Cargo workspaces. Integration already
runs in one direction: the
[zonal trial](../../experiments/zonal-compio-lanes/Cargo.toml) uses the actual
lease and Arrow crates; the [columnar trial](../../experiments/per-cpu-soa-pipeline/Cargo.toml)
shares event, capture and clock code but owns its tile lifecycle.

1. **Integrate a common recording exercise first.** Give both embedded
   assemblies the same ordinary `tracing` workload and compare decoded
   observations, refusals and checkpoint results. Allow different batch
   types. Keep running the original trials as comparison points.
2. **Extract small shared parts next.** For example, both the
   [zonal](../../experiments/zonal-compio-lanes/src/sys.rs#L133-L158) and
   [columnar](../../experiments/per-cpu-soa-pipeline/src/cpu_probe.rs#L60-L82)
   paths want a CPU hint. Sharing that lookup needn't commit either to
   restartable-sequence reservation. Keep `rseq` and allocator comparisons
   exploratory. A useful standalone part or assembly can join `crates/`
   without making every other crate depend on it.
3. **Prune by use.** Keep an offering if it solves a distinct caller problem,
   gives a materially different result under the same contract, or enables a
   combination the others cannot. Retire redundant implementations when a
   simpler one covers their use cases. Keep the measurements that explain why.

## Resume the experiment session

The saved Antigravity conversation is **Rseq And Allocator Experiments**.
From `~/src/tracing-lance`, run `agy --conversation 93066a9d-27db-40c8-ba01-7b5702285c03`.
The original assignment is preserved below. For the work after `49fbd84b`,
use the [updated next turn](toolkit-review0.gpt63a.md#suggested-next-turn).

> Start from the as-is check-in of the seven-crate rewrite and both experiment
> waves. Read `design/architecture/crossroads0.gpt63a.md` and the two-CPU
> counterexample in `design/architecture/quiet-lane0.gpt63a.md`. Ordinary
> `tracing` must support complete flight recording. Native emitters are
> welcome too. Both backpressure and uncapped growth to OOM must be available.
>
> We're building a composable toolkit. I want several useful offerings while
> we learn, with room to prune later. Sketch what someone could assemble
> today from the three options, which parts are worth integrating into the
> root workspace next, and which need distinct ownership or deployment models.
> Keep `rseq` and allocator work exploratory.
>
> Walk one request through the row and column assemblies. A writer goes
> quiet after one event, the request fails on another CPU, and an Arrow
> consumer holds an old batch. Who can see the event, who owns the memory,
> and when is the recording complete? What changes with a sidecar?
>
> Propose the first shared recording exercise against both implementations.
> What can we check identically without forcing a common batch type? Which
> piece would you share first, and what evidence would justify keeping both
> offerings or retiring one? Keep this turn to a short design discussion in chat.

## What the numbers change

- **CPU locality is useful independently of assembly.** At 16 producers and
  one reader, the [raw arena control](../../experiments/rseq-per-cpu-arena/README.md#3-recorded-benchmark-results-clean-sequential-idle-cpu-run)
  reported 421 M events/s with CPU lookup plus atomic reservation versus 404 M
  with a restartable reservation. The ranking changed with parked workers.
  Test CPU-directed placement first. Keep a portable route.
- **Column layout earned a serious trial.** In the [mixed `tracing` run](../../experiments/per-cpu-soa-pipeline/README.md#workload-1b-mixed-known--dynamic-unknown-fields-span--event),
  keeping Registry and Layer gave 8.12 → 38.15 M rows/s with the new pipeline;
  switching to the custom Subscriber reached 46.08. That makes existing
  instrumentation a credible starting point. Several things changed together,
  including string encoding and fallback. The often-quoted 258 M starts
  **after** producers filled and sealed the tiles. Neither measures disk.
- **The number of writers needn't set the number of busy readers.** The
  [elastic trial](../../experiments/zonal-compio-lanes/README.md#clean-release-benchmark-results)
  made 14 rather than 56 Arrow batches for the same 240 quiet rows, then
  approached four fixed workers on a burst. Preserve the option to drive a
  bounded turn on an application core or a background thread. The machine had
  one L3 and `compio` used `Poll`; multi-socket and `io_uring` gains remain open.

## What the combined design still owes us

**A place to write is not a unit of history.** In the [two-CPU probe](quiet-lane0.gpt63a.md),
all 3,074 rows arrived, yet the triggered export contained an error without
its parent. The other CPU published the parent's partial tile last, so it
arrived outside the window. A lone error needed an explicit flush. In a
deliberately small pool, keeping healthy history consumed the last tile
needed to report the failure.

**A stream position is not a span identity.** The predecessor-free experiment
[replaces `EventSlot.stamp`](../../experiments/predecessor-free-and-flight-recorder/src/predecessor_free.rs#L67-L88)
with a cursor sequence. [Capture](../../crates/capture/src/lib.rs#L311-L339)
uses the open's original stamp as the key referenced by later rows. Keep
those meanings separate. Its [forced cut](../../experiments/predecessor-free-and-flight-recorder/src/predecessor_free.rs#L1497-L1519)
also finishes with row 12 parked and **nothing** delivered to the ordered
consumer until another sweep. That's progress over the [original hang](../sinks/lance-review0.gpt63a.md#1-a-finite-sample-can-still-hang).
It makes “sample drained” and “ordered output delivered through X” distinct.
The [workspace](../../crates/lease/src/lib.rs#L857-L975) still uses the older cut and seal.

**A column is a decision about meaning.** The [tile visitor](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L339-L371)
maps `status = -3_i64` to `0`. That is a poor default for a general
collector. Try putting stable facts (time, kind, site, identity and links)
in columns while keeping application fields in a typed payload. Promote a
few hot fields when a consumer can justify it. This hybrid is a hypothesis;
it should have to beat simpler rows.

## The next comparison I would run

**One request, two promises, one deliberately slow consumer.** Start with
leased rows, one reader on an OS thread and a bounded amount of work per turn
so an application loop could drive it too. First use ordinary `tracing` alone,
with a required recording and an optional live view. Compare the recording to
an independent list of expected observations and values. Then add two direct
submissions to test ordered acknowledgements separately.

1. Repeat the [4,080-row burst into 4,096 slots](../../experiments/tls-grants/README.md#results-and-reproduction)
   with the reader stopped, then concentrate the same traffic on one CPU.
   Report first-attempt admissions separately from eventual success after retry.
2. Stall the optional export while the required consumer keeps acknowledging.
   Hold an Arrow array. Check the accounting of every byte still pinned, the
   worst emitter delay and the required consumer's progress.
3. Stall the required consumer instead. In capped mode verify waiting and
   wakeup. In uncapped mode use small blocks and a finite input that crosses
   the old 1,024-block limit before the reader resumes, including spill data.
   Check that the producer finishes without reader credit, then verify exact
   contents and reuse after drain. Race flush and close separately.
   Every accepted change must reach the required consumer in
   stream order; refusals must be explicit. For a durable claim add the
   [kill and replay test](../tracing/tls-performance-handoff0.gpt63a.md#new-requirement-event-sourcing)
   against an actual writer. A mock receipt only tests coordination.
4. Move the request across CPUs and leave a lone error. A complete recording
   must contain the matching in-scope open; the optional view may explicitly
   report missing context. Force a gap and require the completeness check to fail.
   Compare the per-CPU alternative with the same fields, promises and capacity
   policy. Match byte budgets for capped trials and measure peak bytes for
   uncapped trials. Measure time to see the last event as well as peak rate.

If rows meet the workload, keep the simpler representation. If continuous
conversion dominates, specialize columns. If the limiting factor is how far
back we can see, try compact frames. If *unflushed diagnostics* must survive
application death, move the sidecar up. Allocator, assembly, crate names and
an exhaustive backend interface can wait.
