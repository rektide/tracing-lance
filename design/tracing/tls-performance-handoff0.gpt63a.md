---
type: ReviewBrief
title: Performance handoff for pooled capture and lossless event submission
description: Revisions, cost centers, baseline counters, and separate tests for burst delivery and an event source that must not lose acknowledged data.
resource: /design/tracing/tls-performance-handoff0.gpt63a.md
status: draft
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: Identify the handoff targets, inventory synchronization and distinguish 100 percent burst delivery from durable event sourcing }
  - { resource: /experiments/tls-batch/src/pool.rs, title: Write-head probes, ring publication, reader cuts and close }
  - { resource: /experiments/tls-batch/src/capture.rs, title: Thread-local stamping and limits on event fidelity }
  - { resource: /experiments/tls-batch/compare.csv, title: Original four unpaced 16-emitter trials }
  - { resource: /experiments/tls-stop-slot/src/main.rs, title: Independent ownership witness for interrupted slot exchange }
  - { resource: /capture/src/worker.rs, title: Existing FIFO admission and WAL confirmation }
---

# Review brief: where does a row wait, contend or disappear?

**Question for the next session:** can one globally budgeted pool accept every valid event in a specified workload, at acceptable emitter latency, and make every acknowledged event recoverable in its required order? Track where each promise begins. A benchmark that drains every attempted row is useful; it tests only the first part.

## Two independent starting points

| Cut in `~/src/tracing-lance` | Read first | Code / experiment |
|---|---|---|
| `b45de22c` — Astra xhigh, working transport | [Published prefix, reader rotation and results](tls-batch-build0.gpt63a.md) | [Run commands & raw data](../../experiments/tls-batch/README.md), [routing](../../experiments/tls-batch/src/pool.rs), [preemption and reorder witnesses](../../experiments/tls-batch/src/pool/tests.rs). |
| `b8d31b53` — parent, alternative cutover | [Stop-slot protocol](tls-batch-stop-slot0.gpt63a.md) | [Four-slot Rust witness](../../experiments/tls-stop-slot/src/main.rs). A one-block correctness experiment, **not** a performance peer yet. |

Both are present together at `c74b3aef` with the [three-design assessment](tls-batch-comparison0.gpt63a.md), including G's proposed [columnar lease](tls-batch-alternative0.glm53.md). Use the original revisions for the baseline, and pin any newer instrumentation separately. Production still uses [one FIFO](../../capture/src/worker.rs#L295-L315). Do not assume the standalone tracing adapter or FIFO benchmark has the cost, field limits, wakeups or reliability of production.

## What is shared?

**Astra:** the global `SEED.fetch_add` initializes a thread's routing *once*, before timed offers in the warmed benchmark. The two TLS integers are `(hint, stride)`. With seed 5 and 64 rings, the first four choices are 5, 16, 27, 38 (odd stride 11, wrap modulo 64). Success at 16 makes 16 the next first choice. The actual slot index belongs to each ring's producer. The [experimental span stamp](../../experiments/tls-batch/src/capture.rs#L59-L95) uses thread identity and a local ordinal, distinct from the [production checked span counter](../../capture/src/capture.rs#L206-L232) and from the worker's `producer_seq`.

There is no central fetch-add per offer or exchange of whole blocks. Each attempted ring loan [swaps its own flag to true](https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs#L165-L174), including a failed busy probe. On success with room, the producer [writes the value and releases the tail](https://github.com/mgeier/rtrb/blob/5596032eda8043c5180ba05d9863e375f0890fbc/src/lib.rs#L346-L357) and then releases the loan. The consumer owns the opposite endpoint and releases slots in chunks. Potential traffic: writer-to-writer migration of the same loan and producer cursor, plus producer-to-reader handoff of data and head/tail. The global closed flag is ordinarily read-only. Distinct loan padding reduces false sharing; it doesn't remove true sharing. Profile on hardware before attributing cost to cache-line transfers. Count cold thread startup separately.

**Stop-slot:** a worker changes the block visible to future calls. A protected old reference can outlive the swap. Only an exchange in the old block decides admission. A producer that loses to the reader's stop must retain or explicitly reject its owned value. Verify no admission is counted twice. To time this fairly implement the directory, bounded spare/recycle rules, repeated laps and identical typed payload first. The schedule enumerator's `String` construction, assertions and barriers aren't a hot path benchmark.

## What 16 emitters tell us so far

At `64 × 64`, four probes, quantum 32, the [original CSV](../../experiments/tls-batch/compare.csv) has 15,360,000 attempts across four trials: **13,476,149 drained; 1,683,580 missed four full rings; 200,271 missed with at least one busy loan**. The last category can also include full rings. No failure establishes simultaneous global fullness. `full=0` is inevitable with fewer probes than rings; it doesn't mean spare capacity existed. “Triples” count admission, not order. A stopped reader drained only fixed capacity when finally released.

Vary ring **depth**, ring **count**, probes and reader quantum separately. For a replayed burst, compare cumulative offered rows against cumulative service: a deficit of 1 million rows/s for 10 ms alone needs 10,000 free slots. That's a necessary capacity estimate for that interval, not a routing guarantee. More rings can spread writes but increase revisit times. Distinguish hardware effects from a scheduling loss: report placement of the consumer as well as 16 producers, especially with 16 logical CPUs. Keep instrumented counters emitter-local, compare with probes disabled, and measure the worst emitter as well as totals. For a zero-loss target use exact integer differences, identity sets and order witnesses, not rounded percentages.

## New requirement: event sourcing

Test two separate interfaces against the same machinery:

- **Observation:** a `tracing` callback can offer, count a rejection, or omit a field. The application calling `info!` gets no durable result. Even perfect ring admission can discard the fifth field in this example. Treat sustained saturation, formatter rejection, disabled callsites and loss before publication as distinct cases.
- **Authoritative event:** the application directly submits an owned event with a stable event key, stream identity and order requirement. If capacity is unavailable, wait for credit or return the unadmitted value for controlled retry. The current `offer(T) -> Result<(), Reject>` consumes `T` even on rejection; it needs a different API for this use. Persist the full intended payload or explicitly refuse it. Distinguish `not admitted`, `admitted in memory`, `confirmed in WAL`, and `outcome uncertain`. Retain a way to reconcile by key after a crash or ambiguous append. Do not silently resubmit an uncertain mutation. No success acknowledgement until the selected durability boundary is met. Today's [process-failure model](../../storage/native/README.md) is narrower than power-loss durability.

**Replay test:** issue two noncommuting updates to the same stream across a forced ring spill and a barrier. Pause the reader, fill the pool, resume it, kill the writer before and after physical publication, and recover from the agreed durable evidence. Account for every requested identity, every explicit refusal and every ambiguous outcome. Require no acknowledged event missing, no duplicate logical effect, no partial event accepted, and correct per-stream order. `producer_seq` assigned at drain cannot by itself supply that order. With finite memory and an indefinitely stalled sink, lossless submission must eventually slow the caller or leave it responsible for the unaccepted event. Growing the pool changes the burst window, not this constraint.
