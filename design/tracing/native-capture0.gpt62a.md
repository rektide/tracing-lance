---
type: ImplementationRFC
title: Many tracing producers, one Lance dataset and one live tail
description: Product direction for typed trace observations, producer attribution, extensible span relationships and a retained-WAL consumer contract.
resource: /design/tracing/native-capture0.gpt62a.md
status: proposed-implementation
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Incorporate the producer, trace model, mapper and retained-WAL decisions into one build target }
  - { resource: /capture/README.md, title: Current tracing callbacks and admission rules }
  - { resource: /design/tracing/runtime-mappers0.gpt62a.md, title: Whole-observation mapping and bounded field rendering }
  - { resource: /experiments/multi-producer-wal/README.md, title: Two writer processes and late shard discovery on one native dataset }
  - { resource: /design/reader/wal-resume0.gpt62a.md, title: Native retention and restart limits }
  - { resource: /design/reader/lsm-freshness0.gpt62a.md, title: Query refresh and visibility across tiers }
---

# Many tracing producers, one Lance dataset and one live tail

**Build this target directly.** Two applications install a tracing layer, open the same pre-initialized Lance dataset, and emit events and span lifecycle observations. A third process tails both while they are writing. An analyst can query the published history independently. Multiple producers are part of the first product acceptance test. SQLite is excluded; there is no Kubeless component.

## What the tail promises

The **current tracing-lance `Reader`** uses our single-owner root, seal chain, verified retirement floor and exclusive `tl1:G:n` token. **That** is what can resume a global ordinal after the original WAL is gone. It is not upstream `WalTailer` behavior. Do not give the new dataset or its bookmark the old format's meaning, or silently change what existing roots mean.

For the new path, initialize the dataset/schema once, then give each producer run its own native shard. Use its fresh run UUID both for attribution in rows (`capture_id`) and as the shard UUID. A new run claims a new shard. Optional `producer_start`/`producer_stop` records can include PID and other bookkeeping in their fields. Stop means orderly capture shutdown; a crash leaves no stop record. Discovery and attribution work with the markers disabled.

The follower opens read-only, periodically discovers shards (including late arrivals), and drives a `WalTailer` per shard. Save the **next unread** entry and row offset within it per shard, scoped to the source. On reopen, skip the already consumed prefix of a retained entry. Native entries may contain several rows/batches. A present empty fence consumes a position without yielding an observation. A not-yet-published next entry means wait; a known missing required entry means report a gap. Never quietly jump to a later entry. Specify the starting policy for a first attach or a newly discovered shard; do not imply a complete prefix if its early WAL is already gone. The product promises per-shard WAL order while retained, without a cross-producer total order, retention lease, atomic sink acknowledgment, or automatic cold continuation. The [restart trials](../reader/wal-resume0.gpt62a.md) show why that last distinction matters.

## One row per observation, including future trace kinds

Keep a stable core: producer UUID, capture time, an extensible `kind`, callsite metadata where available, subject span, contextual parent, application `fields`. The span key is `(producer UUID, span_id)`; raw registry handles and PIDs are unsuitable persisted span keys. Keep lifecycle, execution and causality distinct:

| Record | What its references mean |
|---|---|
| `event`, `span_open`, `span_update`, `span_close` | Carry the four [currently captured kinds](../../capture/README.md#what-gets-captured) over. An event may refer to its enclosing span. A span update contains only that call's fields. Close is final release, not an exit from an execution scope. |
| Future `span_enter`, `span_exit` | Each transition is another observation of the subject span. The same span can be entered repeatedly or concurrently on different threads. Allow an optional producer-local execution-context reference (e.g. emitting thread) distinct from `parent_id`. If implementing interval pairing, account for nesting, loss and clock choice; open/close timestamps do not measure busy time. |
| Future `span_follows_from` | One directed edge per callback: subject span **B follows from A**, with **A** in a distinct related-span reference. B may have several predecessors independently of its single structural parent. Use producer-qualified endpoints so a future explicit propagation adapter can express a remote link. Rust's local callback does not supply distributed IDs. |
| `producer_start`, `producer_stop` | Run-scoped observations with no subject span. No special consumer registration or PID join. |

Provide a nullable related-span endpoint and execution-context slot in the logical design. For the initial schema, include them as nullable if testing the extension rows on the same dataset; every producer binds to that one schema. A reader must be able to pass through an unfamiliar kind without reinterpreting it as an event or discarding the rest of the stream. Missing endpoints are possible after filtering or drops. Schema fixtures can exercise repeated enters, exits, and two links from the same span before the corresponding hooks are enabled.

## Fields and queries

Choose the field encoding when provisioning **the table**. Start with an ordered Arrow `List<Struct>` and a useful default layout. Two equal events and two same-name fields are legitimate separate occurrences. The [whole-event mapper](runtime-mappers0.gpt62a.md) lets the app keep typed status on every response and render opaque details only on a failure. Use bounded owned output before queueing, keep callback work off the writer lock, preserve strict formatting and distinguish field omission from a dropped submission. Different producer configurations must emit batches matching the same schema: validate before shard claim; construct unused nullable slots as null. Tagged JSONB is a second field codec under the same observation contract.

**A viewer refreshes by asking the same question again.** For example: query “which warnings from producer A have been published?”; later obtain a fresh read view, run that filter again and replace the displayed list. Reopen/refresh the base version and shard snapshots as the chosen API requires. An ordinary base-table query sees committed base rows; an integrated LSM query can also see published intermediate tables, and active memory when the read is served with access to it. Neither is a promise to deliver each intervening occurrence. An outside client with only storage can use the WAL tail for the newest durable entries. See the [observed query sequences](../reader/lsm-freshness0.gpt62a.md#executed-a-child-given-only-the-database-directory).

## Build and acceptance

1. **Agree on the physical table and its owner.** Choose one provisioned schema, append-only occurrence semantics and a plain query supported for that schema. Start keyless where supported. If a required planner needs a primary key, qualify an occurrence key; using the span key would collapse unrelated observations about the same span. If the archive promises to fold updates in emission order, give it a proven producer-local ordering field or mapping; neither timestamps nor query result order suffice. Such an order is not a global tail cursor.
2. **Implement capture and fan-in together.** Exercise two real tracing processes with overlapping lifetimes, a follower already running when B starts, identical payloads, and open/event/update/close from both. Check producer attribution, parent links, mapper behavior on 2xx/5xx and bounded drop reporting. The follower sees the final durable events without another write or a base commit. Reopen mid-entry with a per-shard bookmark; compare each suffix. A busy producer must not starve a quiet one. A graceful stop should drain the bounded queue; a process kill need not recover observations never written to WAL.
3. **Publish and query the history; qualify loss and retention.** Name who moves flushed data to the base table and who may reclaim it when several producers run; test one maintenance owner and verify no lost or collapsed occurrences. Use deliberate retention on private fixtures until that ownership is verified. A fresh query sees published records, two identical events remain two, a missing close stays missing, and an expired bookmark reports a gap rather than skipping work. Test producer death and schema mismatch without disturbing the other producer. Include synthetic future span kinds in the schema/readback tests. Enable actual enter/exit and link capture independently once their cost and semantics are understood.

**Done means the full path works with real tracing and more than one producer.** The native probes establish the components. This implementation connects them under a shared schema, a bounded capture policy, a usable tail, and a documented visibility/retention contract.
