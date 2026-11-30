---
type: ImplementationRFC
title: Many tracing producers, one Lance dataset and one live tail
description: Product direction for typed trace observations and a multi-producer tail that resumes from the Lance archive and follows live WAL with one sequence per producer run.
resource: /design/tracing/native-capture0.gpt62a.md
status: proposed-implementation
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Specify the multi-producer trace model and archive-to-live resume contract and compare clocks with per-run sequence numbers }
  - { resource: /capture/README.md, title: Current tracing callbacks and admission rules }
  - { resource: /design/tracing/runtime-mappers0.gpt62a.md, title: Whole-observation mapping and bounded field rendering }
  - { resource: /experiments/multi-producer-wal/README.md, title: Two writer processes and late shard discovery on one native dataset }
  - { resource: /design/reader/wal-resume0.gpt62a.md, title: Native retention and restart limits }
  - { resource: /design/reader/lsm-freshness0.gpt62a.md, title: Query refresh and visibility across tiers }
---

# Many tracing producers, one Lance dataset and one live tail

**Build this target directly.** Two applications install a tracing layer, open the same pre-initialized Lance dataset, and emit events and span lifecycle observations. A third process can stop, resume from the archive after its old WAL is gone, catch up, and keep following live writes. An analyst can query the published history independently. Multiple producers and an offline follower are part of the first product acceptance test. SQLite is excluded; there is no Kubeless component.

## What the tail promises

The **current tracing-lance `Reader`** uses our single-owner root, seal chain, verified retirement floor and exclusive `tl1:G:n` token. **That** is what can resume a global ordinal after the original WAL is gone. It is not upstream `WalTailer` behavior. Do not give the new dataset or its bookmark the old format's meaning, or silently change what existing roots mean.

For the new path, initialize the dataset/schema once, then give each producer run its own native shard. Use its fresh run UUID both for attribution in rows (`capture_id`) and as the shard UUID. A new run claims a new shard. Optional `producer_start`/`producer_stop` records can include PID and other bookkeeping in their fields. Stop means orderly capture shutdown; a crash leaves no stop record. Discovery and attribution work with the markers disabled.

**Stable occurrence address: `(capture_id, producer_seq)`.** Store one `UInt64` sequence column alongside the producer-run UUID in each WAL row and carry both unchanged into the archive. Start each run at 1. The single shard writer assigns consecutive positions in append order after mapping, filtering and queue admission; concurrent tracing callbacks do not allocate them. A durable batch therefore contains a known consecutive range. Do not publish a later range until the previous put's outcome is known. On an uncertain reply, stop that writer and reconcile the attempted range with durable storage before continuing the run. A fresh capture start uses a fresh UUID; it never resets a counter under an old UUID. Data-less fence entries consume no sequence. Overflow must not wrap. The lossless archival promise starts at durable WAL publication; pre-admission drops are accounted separately.

`captured_us` remains the observed clock time. Two rows can share a timestamp; a timestamp can go backwards; a callback sampled first can enqueue second. A per-run timestamp made strictly increasing at append time (e.g. `max(now, previous + 1)`) could order that producer's rows, but it is a logical clock and it cannot tell the reader whether an intermediate timestamp is missing. A consecutive sequence is simpler and leaves time queries meaningful.

### Archive catch-up and live handoff

- **Bookmark:** bind a versioned bookmark to the dataset incarnation and store `{producer UUID: last accepted contiguous sequence}`. Persist the positions the caller accepted, not the end of a page read ahead. On first attach or discovery an absent producer starts at 0. Physical WAL entry/batch/row positions can accelerate a live read; [the restart trials](../reader/wal-resume0.gpt62a.md) show why such a hint cannot be the only bookmark after cleanup. This is per-producer order; interleaving across producers may differ on replay.
- **Archive before reclaiming:** the maintenance owner copies every durable observation, preserving its key and contents. Publish a verified *contiguous* archived-through position per producer with its corresponding data commit (e.g. per-run range receipts in Lance transaction metadata, recoverable as a catalog). Persist enough source-range information to reclaim the correct covered WAL entries. Retry a lost commit reply by reading its receipt before reappending. A maximum observed sequence alone doesn't prove coverage. Keep the last readable WAL copy until a durable archive version contains the full range. Eventual archival alone would otherwise leave a temporary hole.
- **Read both tiers:** pin a current archive version and its coverage; discover producers from that archive as well as live shard discovery and the bookmark. This includes a producer that started, wrote, stopped and had all its WAL reclaimed while the reader was away. For each producer, read from `last + 1` through its archived prefix, explicitly ordered by `producer_seq`, then consume the remaining prefix through native `WalTailer` as new durable entries appear. Page fairly across producers. Repeatedly refresh archive coverage and shard discovery even on a quiet source. Equal payloads with different keys are distinct events; a verified archive/WAL overlap with the same key is delivered once.
- **Race rule:** only deliver the next contiguous sequence for that producer. If WAL is removed after the archive snapshot was pinned, refresh the archive and retry **the same sequence**. If a higher sequence appears first, never advance past the missing one. An idle producer can be retried while others progress. A proven hole in a published range or conflicting data for one key is an integrity error. Ordinary WAL retirement is a handoff, not bookmark expiry, for as long as the archive retains those observations. Recovery of downstream effects still depends on the consumer saving its accepted bookmark appropriately.

For example, after `{A:41, B:7}`, a pinned archive covering `A:43, B:7` yields `A:42,43`. WAL may still contain `A:43` plus `A:44` and `B:8`; emit `A:44` and `B:8`, not `A:43` twice. If `B:8` moves before the WAL fetch, retry `B:8` in a refreshed archive. A newly discovered archived run `C` starts at `C:1` regardless of its timestamps.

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

1. **Agree on the physical table and its owner.** Choose one provisioned schema, append-only occurrence semantics and a plain query supported for that schema. Use `(capture_id, producer_seq)` for archive ranges and per-run ordering; use it as the occurrence key if a planner needs a primary key. Using the span key would collapse distinct observations about the same span. Pin per-producer coverage to a specific archive commit and verify contiguity before retirement.
2. **Implement capture and fan-in together.** Exercise two real tracing processes with overlapping lifetimes, a follower already running when B starts, identical payloads, and open/event/update/close from both. Check producer attribution, parent links, mapper behavior on 2xx/5xx and bounded drop reporting. The follower sees the final durable events without another write or a base commit. Stop mid-entry with a logical bookmark; test equal and regressing clocks and compare each resumed suffix. A busy producer must not starve a quiet one. A graceful stop should drain the bounded queue; a process kill need not recover observations never written to WAL.
3. **Prove offline catch-up into live follow.** Stop the reader, continue A and B, and run producer C entirely during the outage. Archive and physically remove the bookmarked WAL, keep a hot suffix and an overlapping range, then reopen. Compare each producer's exact suffix with uninterrupted consumption. Force retirement between archive scan and WAL fetch; deliver the final new write with no later write to wake the reader. Exercise lost archive commit replies and refusal on an actual hole. A fresh query sees published records, two identical events remain two, and a missing close stays missing. Test producer death and schema mismatch without disturbing the other producer. Include synthetic future span kinds in readback tests; enable the actual hooks separately.

**Done means the full path works with real tracing and more than one producer.** The native probes establish the components. This implementation connects them under a shared schema, a bounded capture policy, a usable tail, and a documented visibility/retention contract.
