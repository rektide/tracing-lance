---
type: Navigation
title: What the MemWAL reader experiments established
description: Native Lance options for live queries, ordered tailing and restart; consumer failure cases and the remaining case for orchestration.
resource: /experiments/README.md
status: maintained
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
updated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29, note: 'Join native read, restart and multi-producer findings with the consumer experiments' }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Commission the experiments and synthesize their implications for trace addressing, reader drive and downstream acceptance' }
  - { resource: 'opencode://ses_dd408374bffeEifn5vJk4RdVcR', title: Add process-crash and quiet archive checks for the native producer' }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: The reader assessment that motivated the experiments }
---

# What the MemWAL reader experiments established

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
