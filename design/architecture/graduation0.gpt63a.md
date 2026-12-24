---
type: DesignAssessment
title: "Graduate the tile engine; qualify the log against missing evidence"
description: "Independent review of 44725388..f1c1a301: four extraction boundaries, Lance replay counterexamples, zonal grant and flush schedules, and a proposed order."
resource: /design/architecture/graduation0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d5a0e63aeffew9pLyrJ8PnmXqc', title: Independent graduation review and focused missing-entry, checkpoint, migration, scale-down and concurrent-flush probes }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: Toolkit requirements and order boundaries }
  - { resource: /design/architecture/toolkit-review0.gpt63a.md, title: Previous integration failures }
  - { resource: /design/architecture/toolkit-synthesis0.gemini-4-neon.md, title: Proposed assemblies and graduation criteria }
  - { resource: /design/sinks/lance-review0.gpt63a.md, title: Storage and confirmation boundaries }
  - { resource: /design/tracing/native-storage-preflight0.gpt62s.md, title: Earlier lost-reply analysis at Lance 14 }
  - { resource: /design/reader/wal-resume0.gpt62a.md, title: Physical resume ambiguity after retirement }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Prior accepted-prefix recovery controls }
  - { resource: /crates/capture/src/lib.rs, title: Row sink and field admission }
  - { resource: /crates/lease/src/lib.rs, title: Cut completion and credit }
  - { resource: /crates/driver/src/lib.rs, title: Request-scoped failure replies }
  - { resource: /experiments/shared-recording-exercise/tests/scorecard_tests.rs, title: Independent reader fixtures and synthetic repeated occurrences }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: Tile ownership, schema, close and publication }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: Promotion and extra policies }
  - { resource: /experiments/durable-wal-replay/src/lance_wal.rs, title: Shard wrapper and recovery scan }
  - { resource: /experiments/durable-wal-replay/src/bin/replay_reader.rs, title: Checkpoint persistence and verifier ordering }
  - { resource: /experiments/durable-wal-replay/tests/kill_and_replay.rs, title: Scope of process failure proof }
  - { resource: /experiments/durable-wal-replay/examples/bench.rs, title: Bench workload, retention and timing boundaries }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs', title: Lance 15.0.0 appender and position hint checked in local Cargo source }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/write/handlers.rs', title: Lance 15.0.0 ticker and flush error handling checked locally }
  - { resource: /experiments/predecessor-free-and-flight-recorder/src/flight_recorder.rs, title: Row history semantics }
  - { resource: /experiments/per-cpu-soa-pipeline/src/flight_recorder.rs, title: Tile retention and late-parent accounting }
  - { resource: /experiments/zonal-compio-lanes/src/topology.rs, title: Grant prediction and routing }
  - { resource: /experiments/zonal-compio-lanes/src/elastic.rs, title: Worker handoff and barrier accounting }
  - { resource: /experiments/zonal-compio-lanes/src/compio_core.rs, title: Local file payload and flush scope }
---

# Four promotions, four different promises

**Land Column's tile engine first. Start the Lance failure tests immediately.**
My order for maintained offerings is **Column → Lance WAL → flight recorder →
topology**. Column already has multiple consumers; the log buys restart for
both collectors; incident selection benefits from being able to refer back
to a complete recording. Scaling the writers before one writer can explain
its history multiplies the recovery problem. A small placement helper could
move earlier when Column actually consumes it. Keep all four experiments.

The [toolkit criteria](toolkit-synthesis0.gemini-4-neon.md#4-shared-acceptance-contract-and-graduation-criteria)
belong to **assemblies**. Make each component answer its part. An ordinary
`tracing` session needs a scope, evidence of missed callbacks or fields,
and a cut through quiet lanes and the required destination. Exercise that
under both capped waiting and uncapped backlog growth. A rolling view is
optional. For authoritative changes add a fallible submit and a confirmed
logical prefix **per stream**, distinct from capture-scoped span identity,
lane assignment and the consumer's accepted position. No global arrival
order. Test by replaying two updates after migration: does the final state
match even if the later update arrives first?

## 1. Column: extract ownership, leave policy replaceable

The [old close and credit failures](toolkit-review0.gpt63a.md#1-fix-progress-and-finality-first)
now have [targeted regression schedules](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L1523-L1830).
Keep configurable and envelope-only tiles, recycling, sealed reads and Arrow
conversion together. Keep HTTP defaults, native shortcuts and incident policy
outside that core. Reuse capture semantics without forcing an intermediate
`EventSlot` onto a direct column write. Before exposing the API:

- Make the [unsafe slice constructor](../../experiments/per-cpu-soa-pipeline/src/zero_copy.rs#L7-L31)
  obtain initialized primitive storage from its owner. Today the safe helper
  accepts an unrelated `&[T]` and guard; its safety comment relies on every
  internal caller pairing them correctly. Audit that boundary explicitly.
  [Close fences writers](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L2172-L2275);
  rotating partials alone does not acknowledge downstream work. Require a
  failed reader to release blocked writers and fail pending checkpoints.
- Keep the [three-way Ex5 pass](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L596-L623)
  but try real repeated promoted fields. The [parity test builds Arrow by hand](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L701-L774).
  A [positive signed value promoted to U64](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L388-L405)
  loses its tag; [another assignment overwrites the scalar](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1195-L1213).
  `DropUnknowns` can even [omit the follows-from endpoint](../../experiments/per-cpu-soa-pipeline/src/frontends.rs#L663-L695).
  It specializes the visitor; [key interning](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L382-L401)
  and [tile storage](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1013-L1031)
  remain. Claim a projection, not zero total cost. Test ordered original
  occurrences separately from projections; include [Row spill omissions](../../crates/capture/src/lib.rs#L624-L708).

The best performance finding is **who retains the buffers**. A capped writer
can wait for tiles a MemTable won't release until it receives more rows.
Preserve [detachment and the streaming control](../../experiments/durable-wal-replay/README.md#architectural-takeaways).
The published 12.68 vs 5.60 M rows/s predates `2846dfd3`. The [five promoted
fields](../../experiments/durable-wal-replay/examples/bench.rs#L276-L290)
exercise no unknowns; 256 blocks vs CPUs+256 tiles isn't equal bytes.
[Timing ends before abort](../../experiments/durable-wal-replay/examples/bench.rs#L628-L657),
without replay. Compare confirmed, independently decoded mixed traffic and
peak retained bytes before assigning today's speedup.

## 2. Lance: keep the process proof; change what success means

The [kill test](../../experiments/durable-wal-replay/tests/kill_and_replay.rs#L89-L217)
really kills a Row writer after an eight-row reply, decodes from another
process, then resumes three new rows across an epoch change. That's useful
local process-crash evidence. It doesn't compare replay to a supplied
receipt, require a nonempty burst, or qualify the faster WAL-only Column
path. [Default MemTable is on](../../experiments/durable-wal-replay/src/lance_wal.rs#L73-L82);
the durable experiment's [Column decoder still unwraps `extra` as a string](../../experiments/durable-wal-replay/src/verify.rs#L507-L512).

**Fresh negative controls**, disposable local logs, existing release binaries:

| Intervention | Observed result |
|---|---|
| Kill after Ex5, read intact, then hide entry 2 and read afresh | 360 → 344 rows; `burst_tail_valid=true`, exit 0, checkpoint through 23 both times |
| Substitute invalid bytes at 2 | Eight rows, one “torn tail”, exit 0 despite 21 later entries |
| Reject intact input with `--expect req_c`, retry `--expect ex5` with that checkpoint | First exit 1; retry got **zero** rows |
| Write the three-row fixture twice, separately receipted at 1 and 3; hide 1 | Six → three rows; fresh `--expect req_c` succeeded through 3. A foreign checkpoint at 23 also loaded without error |

These are injected gaps, **not spontaneous loss of acknowledged data**.
The [reader](../../experiments/durable-wal-replay/src/lance_wal.rs#L381-L429)
starts at the first survivor, skips missing entries and folds every read
error into a torn tail. The [burst check](../../experiments/durable-wal-replay/src/verify.rs#L1242-L1264)
allows jumps. [The replay CLI saves before decoding on both backends](../../experiments/durable-wal-replay/src/bin/replay_reader.rs#L117-L182).
Advance a source-bound bookmark only on explicit acceptance. Refuse holes,
foreign or impossible offsets and corruption; distinguish an unknown live tip.
Keep the WAL until a [verified archive can serve the exact suffix](../reader/wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample).
IPC isn't automatically safer: [reopen truncates](../../experiments/durable-wal-replay/src/ipc_wal.rs#L229-L250)
even when an [interior checksum failure](../../experiments/durable-wal-replay/src/ipc_wal.rs#L427-L435)
classified the entire remainder as tail.

Graduate an isolated, separately locked **retained WAL** adapter first.
Give each request its logical range, failure/uncertainty and survival level.
The [wrapper](../../experiments/durable-wal-replay/src/lance_wal.rs#L279-L302)
infers position from a [best-effort hint](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs#L965-L969);
`cumulative_rows` restarts on Lance reopen but IPC restores it. Separate
publication, sync and archive visibility. Re-run the [lost-reply gate](../tracing/native-storage-preflight0.gpt62s.md#blocking-the-next-flush-can-repeat-an-ambiguous-append)
on 15: its [handler returns success after reporting a failure](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/write/handlers.rs#L158-L201)
and [WAL-only retains failed snapshots](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs#L931-L952).
Inject publication followed by error, drive another tick and shutdown,
require one physical copy and no false receipt. This is a source risk,
not a duplicate I reproduced. Compare one serial direct appender.

## 3. Flight recorder: share selection, keep two retention strategies

The [shared Row exercise uses a private recorder](../../experiments/shared-recording-exercise/src/exercises.rs#L2325-L2413),
not the [older ring](../../experiments/predecessor-free-and-flight-recorder/src/flight_recorder.rs#L442-L518).
The latter reserves spill bytes but extends the vector without enforcing
that budget; its [manual trigger](../../experiments/predecessor-free-and-flight-recorder/src/flight_recorder.rs#L277-L283)
marks the current block, so triggering just after a full block and flushing
with no more input can export nothing. Column drains its window immediately,
but [tracks exported opens indefinitely and seeks anomalous parents](../../experiments/per-cpu-soa-pipeline/src/flight_recorder.rs#L405-L448).
If an ordinary child's open was exported before its error, its already
evicted grandparent need never be requested. Zero pending parents isn't
causal closure. Define window units, overlap, late context, eviction evidence
and metadata budgets; run both real adapters with a quiet stop, nested links,
spills and a held array. Keep copied Row history and pinned Column history
distinct. Continuous full capture must work with no trigger at all.

## 4. Topology: routing is useful; elastic ownership needs repair

Three public-API probes on two synthetic lanes/zones:

- Pin to CPU 0, then 1. With depth four and one spill byte per block and
  row, **all ten subsequent grants stayed in zone 0**. [Early grants reset
  `remaining` without resampling](../../experiments/zonal-compio-lanes/src/topology.rs#L381-L447).
  The [100% metric](../../experiments/zonal-compio-lanes/examples/bench.rs#L379-L408)
  compares the final cursor once per 100,000 rows to the requested zone.
  It measures neither per-row locality nor NUMA benefit.
- Force two lanes down to one after a partial grant. The old cursor got
  `Granted(0)` on now-dormant lane 1. **1/2** delivered after 100 ms with
  a 5 ms idle interval; explicit flush restored **2/2**. [Dormant readers
  wait for control](../../experiments/zonal-compio-lanes/src/elastic.rs#L585-L626).
  Revalidate at actual grant, fence retirement and service late arrivals.
- Block primary flush A, let secondary finish A then B, release primary A
  and hold primary B. **Both callers returned while B was blocked.**
  [The shared count resets and ignores request ID](../../experiments/zonal-compio-lanes/src/elastic.rs#L297-L324).
  Also [the helper calls `on_flush` again](../../experiments/zonal-compio-lanes/src/elastic.rs#L359-L367)
  after [the cut already did](../../crates/lease/src/lib.rs#L1389).
  Serialize or track each request by lane through handoff, with [failure
  replies](../../crates/driver/src/lib.rs#L148-L165).

Keep CPU mapping independent of Row grants, elastic execution and `compio`.
The latter's [Arrow file contains counts and lengths](../../experiments/zonal-compio-lanes/src/compio_core.rs#L406-L433);
the [local-only sink silently returns without a binding](../../experiments/zonal-compio-lanes/src/tracing_frontend.rs#L136-L159).
Test real data and missing bindings before counting it as another recorder.

**Scope:** source review at `f1c1a301`; Linux local probes in ignored
`.test-agent/graduation-ast/{replay,zonal}.py`, using existing binaries and
release libraries (compiled only a small probe). Counts vary with kill timing.
No fresh dependency builds, benchmark runs or workspace suite in this review.
