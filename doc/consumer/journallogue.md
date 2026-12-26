---
type: ConsumerAccount
title: "Journallogue: from selected journal entries to queryable Lance history"
description: "Intended integration, a two-run query and metadata control, and a proposed path from a retained recording to a restartable dataset writer."
resource: /doc/consumer/journallogue.md
status: proposed integration; local projection trial
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d568a10d6ffeJvE8K8sbHWVKZ2', title: 'Human direction to run Journallogue with this toolkit; implement and run two-epoch projection and direct-append controls, then query from a fresh process' }
  - { resource: /crates/lance/examples/wal_to_table.rs, title: 'Stock projection, transaction property and separate consumer checkpoint' }
  - { resource: /crates/lance/src/writer.rs, title: 'Capture-run selection, storage level, writer epochs and persistence' }
  - { resource: /crates/lance/src/reader.rs, title: 'Entry coordinates, run metadata, receipt coverage and checkpoint slicing' }
  - { resource: /crates/lance/src/decode.rs, title: 'Run-scoped typed decoding of the trace projection' }
  - { resource: /design/architecture/next-acts0.gpt63a.md, title: 'First Journallogue emission and replay probe' }
  - { resource: /design/sinks/lance-tour0.gpt63a.md, title: 'Lance WAL and table distinction and earlier archive design' }
  - { resource: /design/tracing/producer-build0.gpt62a.md, title: 'Precedent for committing and verifying input coverage with table data' }
  - { resource: 'file:///home/rektide/src/journallogue/journal/emit/src/lib.rs', title: 'Journal record projection and fields used by the trial' }
  - { resource: 'file:///home/rektide/src/journallogue/ingest/cli/src/wal.rs', title: 'Current exclusive journal resume and required batch write' }
  - { resource: 'file:///home/rektide/src/journallogue/ingest/cli/README.md', title: 'Native selection, loss of a cursor, binary fields and process-kill tests' }
  - { resource: 'file:///home/rektide/src/journallogue/storage/memwal/README.md', title: 'Existing journal/1 scope, delivery ordinals, raw record fidelity, bounds and sync policy' }
  - { resource: 'file:///home/rektide/src/journallogue/design/mapping/projections0.gpt62a.md', title: 'Typed mapping, required outputs and contiguous progress in the jobs example' }
---

# Journallogue: from selected journal entries to queryable Lance history

The intended destination is for `tracing-lance` to run
[Journallogue](https://github.com/rektide/journallogue)'s collection and processing
pipeline. Journallogue knows how to select journal entries, validate their
origin, interpret fields and resume the native reader. The toolkit can
provide the shared machinery for buffering, recording, replay and, next,
maintaining queryable Lance datasets. Applications can also use those
parts with ordinary `tracing` or another native source.

## The first query

“Show me the errors and more severe entries for `svc/cache`.” Journallogue
emits `journal.record` at **INFO**. The original producer's target and
journal priority are **fields**. Filter on those, preserving a missing
priority as unknown. This is the ordinary Lance read used in the trial:

```rust
let table = lance::Dataset::open(uri).await?;
let matches = table.scan()
    .filter("producer_target = 'svc/cache' AND journal_priority <= 3")?
    .project(&["capture_run_id", "entry_seq", "row_in_entry", "journal_priority"])?
    .try_into_batch().await?;
```

I tried this on `tracing-lance` `e4783fee` (Lance 15.0.0) with
[Journallogue's emitter at `ebe33b31`](https://github.com/rektide/journallogue/blob/ebe33b313619da06023073c25f4f38dbaeae15bc/journal/emit/src/lib.rs#L65-L124).
The source was five synthetic `Record`s, all with identical clocks and boot
ID, distinct cursors and default message/lifecycle projection. No live journal
or native restart was involved. Two successive writers used one local shard:

| Capture | Input `(target, priority)` in order | WAL | Table after this append | Matches at that version |
|---|---|---|---|---|
| A | `(svc/cache, 3)`, `(svc/cache, 3)`, `(svc/web, 2)` | Entry 1 | v1: 3 rows | A rows 0 and 1 |
| B | `(svc/cache, 6)`, `(svc/cache, 2)` | Entry 3, after empty fence 2 | v2: 5 rows | Both A matches plus B row 1 |

The trial captured each group with `RingweaveSubscriber` and `ArrowProcessor`,
promoting `producer_target`, `journal_priority` and `journal_realtime_usec`.
After both writers closed, it read [`ReplayEntry`](../../crates/lance/src/reader.rs#L258-L286)
groups, decoded the fields, and built one Arrow batch per data entry. Each row
carried **source, shard, entry sequence, zero-based row within entry, capture
run, boot ID, both journal clocks, producer target and priority**. No cursor
or message went into the query table. A second process opened `journal.lance`,
checked out both versions, read their transaction properties and checked the
matching tuples. Two equal-looking deliveries remained independently addressable.

**Why not just append the replay batches?** I also wrote entry 1 unchanged
to a fresh dataset and appended entry 3 unchanged. Both operations succeeded.
The five-row scan returned `ringweave:capture_run_id=run-A` in the schema
metadata, so the decoder attributed **all five** rows to A. [Run metadata
on each replay batch](../../crates/lance/src/reader.rs#L629-L646) works for
replay. A table spanning runs needs a `capture_run_id` **column** or an
equivalent persistent per-row association. Keep this as a regression case.

## From example to reusable writer

Start with one local shard, one table and one writer in the isolated
[`trace-lance` workspace](../../crates/lance/Cargo.toml). Keep the WAL
intact. The first deliverable should let a fresh process open the table,
run the filter above and tell **how current the answer is**.

1. **Map records to a stable schema.** Extract the write/append and
   transaction-readback pattern from [the stock example](../../crates/lance/examples/wal_to_table.rs#L73-L112).
   Let a caller supply the mapping. Start with one output per input,
   explicit types and nullability, and the coordinates above. Use the
   journal clocks as recorded; don't substitute the collector timestamp.
   For a general trace table, preserve the trace envelope and typed field
   occurrences too. A narrow journal projection cannot replace the raw log.
2. **Commit an exact range with the rows.** Group contiguous whole WAL
   entries by byte/row budget and age; flush a final partial group. Put
   the source/shard, previous and new input boundaries, mapping version
   and output count into the same Lance transaction as the data. Account
   for fences without adding events. A checkpoint's row offset is a
   **consumed count**; a table row index starts at zero. `replay_covering`
   checks a minimum and may return later rows. Advance only through the
   group actually written. For long histories add bounded reads: today's
   reader checks the full retained prefix and collects the unread suffix.
3. **Recover before retrying.** Under exclusive table ownership, reopen
   and verify the committed ranges and actual projected rows against the
   retained input. A cursor file can lag a committed append. Kill the
   writer after v2 commits but before the cursor save: restart must still
   yield five rows and three matches, without reappending B. Stop on
   inconsistent coverage. The trial verified clean readback, not this
   recovery protocol. [Earlier archive work](../../design/tracing/producer-build0.gpt62a.md#archive-owner-a-usable-catalog-without-a-tail-implementation)
   details the stronger verification required before retiring any WAL.

## What it takes to run Journallogue

The [tracing projection](../../design/architecture/next-acts0.gpt63a.md#journallogue-the-distinction-between-a-record-and-a-projection)
is a useful first integration for queries. Exact intake also needs a
**native batch path**: preserve repeated and binary field values, carry
the selected feed's delivery order, and publish the final opaque journal
cursor with its selection and batch in one recoverable write.

Three positions can legitimately disagree:

| Position | Who uses it |
|---|---|
| Last accepted native cursor under this selection | Journallogue validates the anchor and reads **after** it. A lost anchor is an error, not permission to guess by timestamp. |
| Last verified input range in a table version | The table writer catches up from retained input. A query can report lag. |
| Last result accepted by a downstream consumer | That consumer decides what it can skip on restart. |

Use [Journallogue's existing intake](https://github.com/rektide/journallogue/blob/ebe33b313619da06023073c25f4f38dbaeae15bc/ingest/cli/src/wal.rs#L55-L95)
as the reference. Its [private `journal/1` WAL](https://github.com/rektide/journallogue/blob/ebe33b313619da06023073c25f4f38dbaeae15bc/storage/memwal/README.md)
uses Lance 14, an explicit source mark and file/directory sync. The toolkit's
Lance 15 local writer reports `ProcessCrashAtomic`. Sharing Lance as a
dependency doesn't establish format or durability parity.

Before switching intake, run the same offline journal through both paths.
Include a 70 KB binary field, repeated values, a selection change, a missing
anchor and process death on either side of publication. Pause the table
writer, restart intake, then catch the table up. Require the same exact
next journal entry and the same query results as uninterrupted operation.
