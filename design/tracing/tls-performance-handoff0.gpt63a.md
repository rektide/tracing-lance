---
type: ReviewBrief
title: Performance handoff for pooled capture and lossless event submission
description: Revisions, cost centers, baseline counters, and separate tests for burst delivery and an event source that must not lose acknowledged data.
resource: /design/tracing/tls-performance-handoff0.gpt63a.md
status: draft
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: Identify the handoff targets, inventory synchronization and distinguish 100 percent burst delivery from durable event sourcing }
  - { resource: 'opencode://ses_d95db4483ffeFRBO3eL3R0k7R6', title: Instrument routing, reader service and shared dispatch costs and run 168 geometry and placement trials }
  - { resource: /design/tracing/tls-batch-instrumentation0.gpt63a.md, title: Follow-up measurements, exact misses and reproduction commands }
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

Both are present together at `c74b3aef` with the [three-design assessment](tls-batch-comparison0.gpt63a.md), including G's proposed [columnar lease](tls-batch-alternative0.glm53.md). **Use `d97e2592` for the instrumented review**, retaining the original cuts for comparison. Production still uses [one FIFO](../../capture/src/worker.rs#L295-L315). Do not assume the standalone tracing adapter or FIFO benchmark has the cost, field limits, wakeups or reliability of production.

## Start here: the one missing row

**Follow-up at `cd22d9d2`:** the [free-ID experiment](../../experiments/tls-grants/README.md) removes probe windows and orders block changes within a cursor. With the same 4,096 slots it held the 4,080-row burst without loss. Its four-block counterexample isolates a different failure: quiet partial grants can leave 252 slots unused but no whole block available to another writer. Compare the one-shot and returned-row retry cases separately.

Read [Astra's 168-trial follow-up](tls-batch-instrumentation0.gpt63a.md) and use its [reproduction and audit instructions](../../experiments/tls-batch/README.md#follow-up-where-do-the-losses-happen). In `heads0` run 50, writer 13 missed one offer among 3,840,000 total attempts across all writers. Thirty-seven rings were never used in that timed run. The [controlled gate](../../experiments/tls-batch/src/pool/tests.rs#L171) separately proves that a four-ring search can reject with 3,840 slots free. Compare three separate hypotheses:

- **Capacity reachable from this route:** 64 rings × 256 rows held every one of 4,080 rows in all eight stopped-reader burst trials, each of 16 writers starting with a distinct empty home and writing only 255 rows. The same geometry still lost rows on long runs. Test a cold fallback that retains the rejected value before growing the pool.
- **Reader service:** compare the `heads0` and `reader7` ledgers. Reserving a logical CPU for the reader among the test participants improved baseline delivery; it also changed emitter placement. Measure service gaps and paced demand before drawing conclusions about core count or a WAL writer.
- **Shared state outside routing:** scoped `tracing` dispatch clones a shared subscriber `Arc` per span. A static-reference control lowered median emitter CPU from 442 to 216 ns/attempt but increased loss at unconstrained input speed. Repeat at fixed arrival rates. `perf stat` succeeded, `perf c2c` was denied; neither counter data nor probe outcomes identify the contested cache line.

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
