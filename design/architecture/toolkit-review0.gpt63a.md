---
type: DesignAssessment
title: "What survives composition? Review of the shared recording exercise and both collectors"
description: "Review of 2c98e876..49fbd84b: tested progress, reproduced shutdown, capacity, identity and recording failures, and a proposed next integration exercise."
resource: /design/architecture/toolkit-review0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-23 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Review the new assemblies, run release suites, construct cross-feature controls and recommend the next integration exercise' }
  - { resource: 'opencode://ses_d606535a8ffeMB7fnzR728oj3V', title: 'Sol reviewed Row growth, cut and seal and reproduced the spill rollover and bare reader drop schedules' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: Toolkit direction and complete recording requirements }
  - { resource: /design/architecture/quiet-lane0.gpt63a.md, title: Original two-CPU parent and credit schedules }
  - { resource: /experiments/shared-recording-exercise/README.md, title: Baseline scorecard and before/after claims }
  - { resource: /experiments/shared-recording-exercise/src/exercises.rs, title: Ex2 pacing, Ex4 trigger schedules and expected rows }
  - { resource: /experiments/shared-recording-exercise/src/model.rs, title: Observation normalization and completeness verdict }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: Column allocation, closure, Arrow ownership and tap gating }
  - { resource: /experiments/per-cpu-soa-pipeline/src/flight_recorder.rs, title: Window retention and trigger-time sampling }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: Column field handling }
  - { resource: /crates/lease/src/lib.rs, title: Segmented growth, predecessor closure and admission gates }
  - { resource: /crates/driver/src/lib.rs, title: Driver control and failure paths }
  - { resource: /crates/lease/src/tap.rs, title: Optional copies of borrowed row batches }
  - { resource: /crates/arrow/src/lib.rs, title: Row extra-key dictionary and idle age checks }
  - { resource: /crates/arrow/src/tap.rs, title: Arrow tap lease accounting and accessible batch handles }
  - { resource: /crates/cpu-hint/src/lib.rs, title: Shared CPU fallback and test preconditions }
---

# What survives composition?

**Keep both collectors. Use Row as the reference for live delivery and
Column as the specialist for analytical batches. Before expanding the public
API, make one ordinary `tracing` recording usable after the producing objects
are gone.** That's a useful product milestone and a much stronger test of the
toolkit than counting batches inside the process.

The biggest advance in these 14 commits is the [shared exercise](../../experiments/shared-recording-exercise/README.md).
It lets two different implementations answer the same questions. Keep the
negative controls. The [new Row cut](../../crates/lease/src/lib.rs#L1031-L1117)
includes the predecessors it needs, the graceful seal accounts for offers
already in progress, and both assemblies handled the tested 4,080-row burst.
The shared CPU hint is a good extraction. The two taps also earn their
distinct shapes: [copying borrowed rows](../../crates/lease/src/tap.rs#L345-L375)
frees transport storage, while [sharing Arrow buffers](../../crates/arrow/src/tap.rs#L115-L170)
can extend its lifetime. Those are different costs a user can choose.

The main risk now is that individually passing features make incompatible
assumptions about the same resource. Here are the cases I would act on.

## 1. Fix progress and finality first

**Column can finish before its last writer.** I paused the first
`tracing::info!` inside a `Debug` formatter, called `flush_and_close()` and
observed `recv_tile() == None`. Releasing the writer installed an active tile.
A further post-close `info!` also succeeded from the application's perspective.
Zero drops were counted. A second `flush_all()` recovered **both rows after
EOF**. The lazy [cold path](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1551-L1587)
holds a tile privately while formatting. [Close](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1258-L1308)
scans slots first; it neither fences that path nor prevents [active writes](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1375-L1389).
Even [acquisition](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1145-L1170)
pops a free tile before checking `closed`.

**Column can also wait for credit only it can release.** With two CPU slots,
one capped tile, `Authoritative` and a running `spawn_arrow_consumer`, emit one
row on CPU 0, then one on CPU 1. The second had not returned after 100 ms:
one active partial, no free tile, no published tile. The reader needs a
publication and the writer needs a recycled tile. An external `flush_all()`
immediately allowed the second call to finish; shutdown yielded two rows.
The recorder's opt-in timer is not present on this continuous Arrow path.
On the same one-tile budget, unwinding a first-row formatter left one tile
counted as allocated but none active, ready or free. The next observation
dropped. [Row rollback](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L810-L837)
doesn't return the detached allocation.

**What I'd change:** make checked-out tiles return themselves on cancellation
or unwind. Before sleeping for credit, arrange for partial tiles to be serviced
even if no producer runs again. Close admission, wake waiters, settle in-flight
work, publish the remaining rows, then signal EOF. A permanently stuck callback
can leave close pending; it cannot justify a successful completion. Until
then use a joined-producers shutdown discipline, with an independent way to
release pressure while joining.

**Row has a stronger graceful path, with qualifications.** Sol reproduced two
different edge cases:

- Dropping the sole `Reader` after [gate entry](../../crates/lease/src/lib.rs#L695-L712)
  but before the first grant let the offer return `Ok(Granted(0))` after the
  reader was gone. The pause used debug-only spill validation. [Bare drop](../../crates/lease/src/lib.rs#L1265-L1268)
  only closes admission. Distinguish abort from [graceful seal](../../crates/lease/src/lib.rs#L1128-L1151)
  in the API and account for unconfirmed work on abort.
- With two depth-four blocks, one spill byte each, and **both** recall
  settings zero, two one-byte offers succeeded. Normal sweeps delivered only
  the first. A cut delivered the second in order. [Successor eligibility](../../crates/lease/src/lib.rs#L967-L998)
  depends on retiring a partial predecessor. A rollover should signal the end
  of that grant independently of optional idle reclamation.

Two further source-level risks: [closed stripes](../../crates/lease/src/lib.rs#L548-L570)
temporarily count even a doomed offer, so preemption before its decrement can
delay seal. More importantly, the [driver's ticket](../../crates/driver/src/lib.rs#L119-L162)
waits only for success and [ignores failed sends](../../crates/driver/src/lib.rs#L256-L278).
Return a failure if a processor dies, and close all shards before joining
the first. A drained count still isn't a destination receipt.

## 2. Give retained memory one owner

I combined the *two* new Column headroom controls. One CPU, three tiles,
`Observability`, eight pre-trigger tiles requested, zero post-trigger tiles.
Set both the recorder and optional tap to preserve one writable tile. Flush
one error into the tap, consume two full healthy tiles, then issue a second
error. The required callback immediately releases every batch.

| What the optional reader kept | Tap leases before second error | Tiles still pinned by Arrow | Free tiles | Triggers / drops |
|---|---:|---:|---:|---:|
| Nothing | 0 | 0 | 1 | 2 / 0 |
| First lease | 1 | 1 | 0 | 1 / 1 |
| Only a cloned column, lease dropped | 0 | 1 | 0 | 1 / 1 |

The [recorder limits its own history to two](../../experiments/per-cpu-soa-pipeline/src/flight_recorder.rs#L229-L249).
The [tap checks current availability](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1094-L1118)
before forwarding the first batch. Both behave as implemented. Together
they spend all three tiles. This is a sequential failure; stronger atomic
ordering alone won't fix it.

Reserve writer capacity **once per pool**, accounting for the union of tiles
held by history and optional readers. Charge a tile until the last backing
buffer is released, even if the tap lease is gone. If that accounting is
unattractive, offer an explicit copy into optional storage. On a capped
pool, copying one small column may buy far more isolation than pinning the
whole tile. Never evict required history to make an optional view work.

**The comparison also needs a pacing label.** The [Column Ex2 producer](../../experiments/shared-recording-exercise/src/exercises.rs#L1301-L1325)
under `Observability` voluntarily yields for up to 20 ms at tile boundaries.
In a paired release control changing only that branch, required progress
during the stall was 5,120 rows with zero drops when paced, versus 3,072
with 2,048 drops without pacing. The counts depend on scheduling. Keep both
controls; the paced result shows a workable cooperative policy, not lossless
unpaced admission. Use a barrier to hold the optional reader for correctness
checks and a separate timed trial for latency.

On Row, [`pinned_pool_bytes: 0`](../../experiments/shared-recording-exercise/src/exercises.rs#L1043-L1068)
is a literal, while the free-block count is sampled after driver shutdown.
Label the former a design inference. Use the same barrier to establish that
the optional lease is still held at the sample.

## 3. Make the interpretation travel with the bytes

- **Row:** Two independent `ArrowProcessor`s with the same `acme::update`
  label, fixed stamp and value 7 emitted **equal tapped `RecordBatch`es**
  for fields `cost` and `count`. Each writer's local symbol 0 meant something
  different. [Flush](../../crates/arrow/src/lib.rs#L518-L552) carries the
  callsite dictionary but not `extra_keys`. The [exercise](../../experiments/shared-recording-exercise/src/exercises.rs#L1175-L1182)
  borrows the writer's dictionary after shutdown. Have a tap-only reader
  decode extras from a self-contained dictionary or a bound immutable
  dictionary snapshot.
- **Column:** I deliberately passed pool B's `refund` tile to pool A's
  converter, where the same site index meant `charge`. Output said `charge`.
  After drop, A reported **2 free / 1 allocated**, B **0 / 1**.
  [Conversion](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1696-L1722)
  uses the converter's dictionary and recycler. Bind the tile to its origin;
  reject mismatches before interpretation. The same ownership handle can
  also recover credits on unwind. Derive trigger sweep and headroom from the
  recorder's own pool rather than taking another pool argument.

Neither issue needs a shared physical batch type. A shared test should drop
the producer and decode using **only what the consumer received**.

## 4. Tighten what “complete” means

**The verifier accepts the wrong parent.** I recorded two opens, an event
on the first, and both closes. With the original event kinds, levels and
fields as the control, changing only the event's parent to the other open,
or clearing it to zero, still yielded `complete=true`. [Link checking](../../experiments/shared-recording-exercise/src/model.rs#L522-L556)
tests whether nonzero targets exist; [expected rows](../../experiments/shared-recording-exercise/src/model.rs#L75-L96)
cannot express the intended edge. Give the input fixture symbolic identities
and explicit expected parent, subject and follows-from links. Match those
independently of arrival order. Reject wrong edges, missing edges and
unexpected fields. Keep legitimate links outside a rolling window distinct.

**Value fidelity is narrower than the negative-number example.** The fixes
to `-3_i64` are real. My Column `status=3_i64` and `pos=3_i64` both normalized
as `U64(3)`, and `a\u{0001}b` was already `a?b` in the raw Arrow string.
See the [numeric conversion](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L351-L370),
[JSON escaping](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L345-L359)
and [sign inference](../../experiments/shared-recording-exercise/src/model.rs#L447-L468).
Row's text fallback also loses type. Keep a fidelity-preserving representation
for full recording, with explicit typed occurrences, alongside convenient
projections. A map keyed by field name cannot check repeated occurrences.

**The original quiet-lane test still depends on scheduling.** Replaying
[the same request](quiet-lane0.gpt63a.md#one-request-two-cpus) with
`with_trigger_pool_sweep` **enabled in every run**, all 3,074 rows ingested,
no busy slots and zero drops:

| Before handling the trigger | Swept | Exported | Broken links |
|---|---:|---:|---:|
| Process ready tiles before close | 1 | 3,074 | 0 |
| Close first | 0 | 3,072 | 1 |
| Rotate partials with zero age first | 0 | 3,072 | 1 |

The [passing case](../../experiments/shared-recording-exercise/src/exercises.rs#L2422-L2462)
leaves the parent in an active slot. Once it's at the back of the ready
queue, [sweeping active slots](../../experiments/per-cpu-soa-pipeline/src/flight_recorder.rs#L356-L401)
can't find it. This is an **incident selection** gap, not loss from the
continuous recording. Either advertise arrival windows with best-effort
context or track unresolved links across queued and partial tiles through
a finite boundary. Keep full recording independent of whether a trigger fires.

## What I would do next

1. **Make the shared exercise harder to fool.** Add the wrong-parent,
   producer-gone, paced/unpaced and three publication-order controls. Compare
   submitted, admitted, recorded, selected and confirmed separately.
2. **Make Column progress and closure reliable.** First reproduce one credit,
   two CPUs, and close during an active formatter. Then combine history, tap
   and held-array pressure. Keep Row's forced schedules as reference cases.
3. **Use one real independent consumer.** Have an ordinary instrumented
   request cross workers, update a field twice and end quietly. Return a
   recording through a named checkpoint or a specific incomplete outcome.
   Destroy the producer. Let a fresh consumer reconstruct that request using
   only the exported artifact. Start in memory; add the [process-kill and
   durable replay check](../tracing/tls-performance-handoff0.gpt63a.md#new-requirement-event-sourcing)
   when the destination actually promises it.

This keeps expansion productive: Row and Column compete on application cost
and usefulness **after** agreeing what evidence survived. Use a sidecar when
the question becomes what survives the host's death.

### Suggested next turn

> Extend `experiments/shared-recording-exercise` with an independent reader.
> Give it only what the recording exports. Open two requests, move one to
> another worker, update a field twice, follow a link and end with a quiet
> error. Destroy the producers before decoding. Prove the reader detects a
> substituted parent, an omitted field and a missing dictionary. Keep the
> native representations and report exactly where each one loses evidence.
> Preserve the failing controls before attempting repairs. See
> `design/architecture/toolkit-review0.gpt63a.md` for the pressure and close
> schedules to carry forward.

## Scope and verification

Reviewed `2c98e876..49fbd84b4fe1950f06d63c9c6c7a77f0bd4810b4`. Linux x86-64,
CPUs 0–15 available. Release nextest, locked and offline, one test at a time:
**34 workspace + 13 Column + 4 shared exercise + 8 zonal = 59 passed**.
`cargo check --all-targets --locked --offline` passed on the other five
wave crates (arena, frontends, geometry, predecessor-free and sidecar).
These are functional checks, not fresh peak throughput results.

One separate portability check failed:
`GLIBC_TUNABLES=glibc.pthread.rseq=0 cargo nextest run --release -p trace-cpu-hint -E 'test(probe_and_bounds_are_consistent)'`.
The implementation correctly selected `LinuxSchedGetCpu`; the
[test](../../crates/cpu-hint/src/lib.rs#L204-L237) requires active `rseq`.
Test the selected fallback too, and pin to CPUs allowed by the environment.

The schedules above use unmodified product APIs. Local ignored scratch:
`cargo run --offline --manifest-path .test-agent/toolkit-review/Cargo.toml`
(also `--bin mix` and `--bin dictionary`); `python3 .test-agent/toolkit-review/pace.py`
generates the paired Ex2 variant for `--release --bin pace`.
Sol's two Row controls use `.test-agent/sol-lease-review/Cargo.toml`.
All probes except the paired pacing control used debug builds.
