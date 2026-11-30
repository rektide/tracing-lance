---
type: ImplementationRFC
title: Tail work directly from Lance MemWAL
description: Native read paths for an independent follower that sees sealed work before archival and resumes it across the transition into the Lance table.
resource: /design/reader/native-memwal-tail0.gpt62a.md
status: research-input
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Correct the product direction and exercise a separate follower before archival }
  - { resource: /reader/README.md, title: Current replay and follow semantics }
  - { resource: /storage/memwal/src/lib.rs, title: Current use of the upstream WalTailer }
  - { resource: /capture/src/archive.rs, title: Existing archive append and verification }
  - { resource: 'https://github.com/lance-format/lance/tree/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal', title: Pinned Lance 14.0.3 MemWAL source }
  - { resource: 'file:///home/rektide/src/journallogue/design/ingest/memwal-followers0.gpt62a.md', title: Earlier independent-follower investigation at a different Lance pin }
---

# Tail work directly from Lance MemWAL

**The [multi-producer implementation design](../tracing/native-capture0.gpt62a.md) supersedes this delivery sketch.** The new tail promises resume on retained WAL. Automatic resume across retirement, discussed below, is the stronger historical proposal. See the [upstream-first research handoff](upstream-first-handoff0.gpt62a.md#copyable-starter-prompt) for the distinguishing tests.

**Goal:** start a read-only follower, publish a trace event, and see it in that follower while `events.lance` is still empty. A follower that goes away and resumes later must see the same ordered suffix, even if those events have since moved to the table. The storage system is Lance. SQLite is excluded from the product; its only use in this repository is in preserved experiments.

## What works today

On an initialized capture, run `tracing-lance tail --root "$ROOT" --generation "$GEN" --wait=probe`. The timer looks for a change in the published sealed tip or retirement floor. The [reader](../../reader/README.md#what-authorizes-a-read) validates the cut and reads hot rows using Lance's `WalTailer` through the [local adapter](../../storage/memwal/src/lib.rs). It reads retired rows from `events.lance`. A storage object can become visible before capture finishes publishing its seal: waking is a reason to look, not permission to emit it early.

Baseline rerun: parked a CLI subprocess on a fresh root, asked an independent writer for one seal, and kept the writer open without another write. The follower emitted ordinal 1; the archive still had only its genesis manifest. This demonstrates timer-driven hot delivery, not a filesystem subscription. The [final-seal and deadline fixtures](../../reader/cli/src/wait/tests.rs) also cover contention and unhinted changes. The producer currently uses a raw WAL shard per sealed segment and a separate [archive append](../../capture/src/archive.rs); the integrated scanner does not automatically attach to that layout.

## Where native Lance fits

| Pinned interface | What to use it for |
|---|---|
| [`WalTailer::read_entry(position)`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1433-L1528) | A separate process can read a known shard's published Arrow batches without becoming a writer. It returns the entry or reports that the position isn't present. It doesn't park for notification or tell us that a missing entry was safely archived. |
| [`LsmScanner`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/scanner.rs) | Query the base table, published SSTables (immutable flushed tables), and any active/frozen memory references supplied to the scan. Inspect which tiers a fresh **external** process actually sees; a writer-local handle seeing its own put is a different result. A keyed query can collapse older versions of the same key. Two events with identical content must still be two occurrences. |
| [`WalObserver`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/observer.rs) | Writer-side flush timings/counts. It is not a cross-process event stream. For local wakeups, start from the existing [root-watch design](file-watch0-syn0.gpt62a.md); validate after waking and recover a missed hint by an independent full check. |

## Delivery order

1. **Native visibility boundary: first probe passed.** In the [two-process run at 14.0.3](../../experiments/native-memwal-read/README.md#observed-run), two durable puts had different occurrence keys and identical payloads. Before any SSTable or base table existed, `LsmScanner` with writer memory references returned both. A child using the shard manifest alone returned zero; the same child opened `WalTailer` and read both from disk. No new put was required. The child was given the shard ID. This establishes external fetch, not discovery, notification, ordered restart or handoff. A follower must never claim a writer epoch to look for work.
2. **Exercise the handoff before changing production storage.** Publish two equal payloads at distinct occurrence positions. Take a cursor between them, flush, advance into the base table, remove the old WAL only when covered, then resume in another process. Compare the exact ordered suffix with a finite reference; force an overlap and a missing required entry. Use the integrated scanner wherever that test shows it supplies the rows; cover the WAL-only interval with the native tailer if needed. Record the smallest durable cursor that survives this test. Keep today's `(generation, ordinal)` contract until a simpler native coordinate does the same job. No second row envelope is required of a consumer.
3. **Connect the verified read path to `tail`.** Put wake logic beside the existing CLI waiter. Arm before the last check; a late wake owes a full poll. Demonstrate the final seal with no later write, old/new overlap with no duplicate, and resume after retirement. If a producer layout change is needed for integrated scans, specify it against real roots and keep the working tail as the comparison. No secondary database, mirror or consumer registry.

The product guarantee is about source history: sealed work can be followed live and replayed by identity. Reading a row cannot guarantee that a separate application acted on it. The [consumer experiments](../../experiments/README.md) measured that distinction; they do not prescribe any storage for tailing.
