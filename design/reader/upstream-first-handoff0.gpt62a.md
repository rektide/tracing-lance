---
type: Handoff
title: What can a tracing consumer see now, and what can it resume later?
description: A fresh-session research prompt and inventory for choosing how much addressing tracing-lance actually needs beyond the trace data.
resource: /design/reader/upstream-first-handoff0.gpt62a.md
status: research-handoff
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Commission independent Astra investigations and inventory the existing trace and storage coordinates }
  - { resource: /experiments/native-memwal-read/README.md, title: Scope of the first fresh-tier observation }
  - { resource: /storage/memwal/src/envelope.rs, title: Local IPC columns and their current validation }
  - { resource: /storage/history/src/archive.rs, title: Typed base columns and seal verification }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/row_id_lineage.md', title: Base-table addresses, stable row IDs and incremental queries }
---

# What can a tracing consumer see now, and what can it resume later?

Start a new session with the prompt below. The existing reader is a working comparison, not the specification for a new architecture. The earlier SQLite proposal is withdrawn. Start from the use people want to make of traces: seeing work soon after capture, querying its history, and, **for consumers that need it**, continuing after an interruption. These uses may require different amounts of metadata.

**Independent Astra round:** [What an external reader sees](lsm-freshness0.gpt62a.md) covers queries, serving and refresh. [What survives a Lance WAL resume point?](wal-resume0.gpt62a.md) reports four cross-process trials on physical positions, retention and cross-tier identity.

| If the consumer asks… | Start here |
|---|---|
| “Show me the current trace view.” | Rerun a query. In the [directory-only test](lsm-freshness0.gpt62a.md#who-serves-the-read), embedded LanceDB discovered flushed tables before the base changed. Seeing active memory from another process requires access to the writer's fresh data; Enterprise documents query routing to that node. Its client was inspected, its live service wasn't tested. No durable per-viewer cursor is needed for a redraw. |
| “Give me every occurrence after the last one I handled.” | On retained WAL, save the physical position of the next unread row per shard. A finite LSM result's offset is unsafe on refresh: after a flush, offset 1 skipped a new row and repeated an old one. Decide how long a cursor must remain usable after WAL retirement before adding source metadata. |
| “Tell me which inserts reached the base since the last complete version I processed.” | Query the version range with native version tracking and stable row IDs enabled. One base version can cover multiple rows. A mid-version checkpoint requires more information; a whole-version consumer can use a version boundary. |

## Copyable starter prompt

```text
Work in ~/src/tracing-lance. Start fresh from design/reader/upstream-first-handoff0.gpt62a.md and the two Astra research reports it points to. Assess Lance's own answer before designing a tracing-lance protocol. Use the locked Lance release and distinguish it from newer code, LanceDB services, and marketing claims. SQLite is excluded. Kubeless is optional: consider it only if you can name a consumer duty left over after using upstream.

Walk one trace event through a writer, a second process viewing recent changes, and a consumer restarting after the event has moved into the table. Compare three concrete users: someone reopening a live view, someone who needs every occurrence in order, and someone catching up only through published table versions. For each, give the smallest working upstream call sequence and say what, if anything, the consumer must save.

Investigate LsmScanner and its serving/refresh APIs, not only a manifest-only local scan. What state is in one result stream? What identifies a query snapshot or fresh-tier watermark? Who serves writer memory to a different process, how does the next query see new work, and which (if any) of these positions survives process death as a consumer continuation? Do the same for WalTailer: shard discovery, entry position, batches/rows within an entry, epoch changes, retention, and handoff to SSTable and base. Check base row IDs and change-feed/version APIs on their own terms.

Then take tracing-lance's additions apart: span identity, generation, ordinal, per-row IPC envelope, segment seal/receipt, and tl1 token. For each: use native / derive / store once per batch or commit / keep per row, with one concrete reason. Name which fields identify a span, an occurrence, storage, and a consumer's progress. A saved source address is not proof that a downstream effect happened.

Use two equal trace payloads and a restart between them as the distinguishing example. Name any discriminator the test itself added. Repeat after the original WAL address is unavailable, and distinguish real upstream publication from copying rows into a new dataset by hand. Report what was executed, what was read in source, and what remains unknown. End with the simplest supported path for each user, and the smallest unfinished test that could change it. Discuss the result before writing a product RFC.
```

## What we already add, and what to challenge

The [first probe](../../experiments/native-memwal-read/README.md#observed-run) had no base dataset and no published SSTables. Its child knew the shard ID. It showed that a manifest-only scan missed the live rows that a writer-supplied scan and an external WAL fetch both found. It did **not** test a client talking to an upstream fresh-tier service, refresh after flush, or restart after retirement. Use it as a control, not a ruling on what an external `LsmScanner` client can see.

| Item in today's implementation | What it means; question to test |
|---|---|
| [Trace fields and span links](../../capture/src/capture.rs) | Names, fields, times and event kinds are observations. `(capture_id, span_id)` lets distinct open and close records refer to one span; an event points to its enclosing span via `parent_id`. A row address alone does not express that relationship. Preserve the relationship even if the storage representation changes. |
| [Private WAL IPC framing](../../storage/memwal/src/envelope.rs) | **Our** `generation, segment UUID, shard-local ordinal, binary payload` schema. Decode checks identities and ordinal sequence for every row. Test typed Arrow trace columns with identity supplied by the native batch/shard; see which misplaced-entry or reordered-row cases would remain distinguishable. Don't assume a second copy of the payload is necessary. |
| [Seal, tip and floor](../../capture/src/lifecycle.rs) | In our layout, a per-segment seal supplies the preceding global count and new end; moving the published tip makes the batch readable. A verified retirement floor authorizes cold reads. Which of these duties does the integrated writer/manifest already discharge? Which local guarantees did we add solely because we use a separate raw shard and archive append? |
| [Archive address and transaction receipt](../../storage/history/src/archive.rs) | Today's table `segment` is a sequence number, not the IPC segment UUID; the stored global ordinal is `previous + local ordinal`. The [writer](../../capture/src/archive.rs) attaches the seal as a transaction property. This control information doesn't itself need to become trace rows. Test whether upstream can carry just enough information once per commit, or supply the mapping without it. |
| [Reader token](../../reader/src/token.rs) | `tl1:G:n` encodes an exclusive logical position. It is neither an extra source row nor an upstream ID. Evaluate the usefulness of one human-portable resume position independently of whether `G` or `n` must be repeated on disk. A viewer rerunning a query may need none of it. |

**An upstream option for the archive-only user.** At the pin, [`Dataset::delta().…get_inserted_rows()`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/delta.rs#L428-L462) queries inserts over a base version range and returns row/version metadata. [Stable row IDs and version tracking](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/row_id_lineage.md) are dataset features. Our archive constructor uses default `WriteParams` for stable IDs (off at this pin). A version-range query could serve a consumer that accepts whole committed versions; this source inspection does not establish a base ID for an event that exists only in WAL, or an order within a partially accepted result.

An [executed base-table control](../../experiments/native-memwal-read/README.md#archive-only-control) tried the underlying version predicate on a fresh dataset with stable IDs enabled. With one user column, `message`, a reopened handle selected both identical messages inserted in `(1,2]`, with distinct native IDs 1 and 2. This is a concrete case where identifying stored occurrences does not require another application field.

**What the WAL study adds.** On retained WAL, the [cross-process restart](wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample) worked mid-entry with just the source, shard, entry, batch and next row. After trimming, the same entry-local coordinates and same cold rows could require either two or four rows of suffix: the original writes had packed those rows into entries differently. In the keyless, order-preserving append case, saving **how many rows preceded the cut in that generation** and knowing where the generation landed in the base was sufficient. The fixture used real SSTable/base writes and simulated GC. This shows why a translation can be necessary, and why repeating a global ordinal or a new ID on every row is not the only solution. A keyed merge that replaces an earlier occurrence requires a different history guarantee entirely.
