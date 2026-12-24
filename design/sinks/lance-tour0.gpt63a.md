---
type: DesignExploration
title: "Where Lance starts: from tracing::info! to a log, then a table"
description: "An executable tour of the maintained trace-lance adapter, a separately queried stock projection, and the boundary between replay, archive and event sourcing."
resource: /design/sinks/lance-tour0.gpt63a.md
status: worked example
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d568a10d6ffeJvE8K8sbHWVKZ2', title: 'Trace the maintained Lance integration, write and exercise the stock example, inspect both directories and compare future uses' }
  - { resource: /crates/lance/examples/wal_to_table.rs, title: 'Executable local experiment, including the extra application-owned table' }
  - { resource: /crates/lance/Cargo.toml, title: 'Separate workspace and Lance, Arrow and Tokio pins' }
  - { resource: /crates/lance/src/writer.rs, title: 'Local writer ownership, durability watcher configuration, detachment and taint at c7887e6a' }
  - { resource: /crates/lance/src/receipt.rs, title: 'Shard metadata, receipt, checkpoint and directory guard' }
  - { resource: /crates/lance/src/reader.rs, title: 'Retained-prefix verification, replay and receipt coverage' }
  - { resource: /crates/lance/src/decode.rs, title: 'Decoded observation and tagged field handling' }
  - { resource: /crates/lance/tests/row_and_column_qualification.rs, title: 'Both live assemblies, OS subprocesses, pinning and stalled tap tests' }
  - { resource: /crates/lance/tests/replay_integrity.rs, title: 'Rejected reads, ownership, cancellation, altered checkpoint and missing suffix controls' }
  - { resource: /crates/arrow/src/lib.rs, title: 'Row batch construction, field promotion and self-contained dictionaries' }
  - { resource: /crates/column/src/convert.rs, title: 'Column envelope and detachment' }
  - { resource: /experiments/durable-wal-replay/README.md, title: 'Earlier idle and full-batch measurements and tile exhaustion' }
  - { resource: /design/tracing/producer-build0.gpt62a.md, title: 'Precedent for recording input coverage in Lance transaction properties' }
  - { resource: /design/reader/wal-resume0.gpt62a.md, title: 'Two indistinguishable cold histories requiring different suffixes, Lance 14' }
  - { resource: /design/architecture/defects.md, title: 'Reported scope of the local retained-WAL fixes' }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/write/writer.rs', title: 'Lance 15 ShardWriter, checked in the pinned Cargo sources' }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs', title: 'IPC streams, fences, position hint and reader' }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset.rs', title: 'Dataset write, append, scan, version and transaction reads' }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance-table-runtime/src/write/params.rs', title: 'WriteParams and transaction properties' }
---

# Where Lance starts: from `tracing::info!` to a log, then a table

**The library uses the part of Lance that can record a batch before there's
a table to query.** It keeps those log entries and can read them back without
the application. You can get a useful flight recording that way. For a
query like “when did stock fall below reserve?”, somebody still has to
interpret the events. That somebody can also use Lance.

I tried both jobs with the same three events. The interesting moment came
after the third: **the log had three events, the table had two rows, and
both were correct.** They belonged to different writers doing different work.

## Try it

From the repository root, give the [example](../../crates/lance/examples/wal_to_table.rs)
a **new** output directory with an existing parent. It leaves the files behind.
The example uses the [standalone workspace](../../crates/lance/Cargo.toml):
Rust Lance and `lance-io` 15.0.0, Arrow 59.3.3, Tokio. No database server.

```sh
mkdir -p .test-agent
cargo run --release --locked --manifest-path crates/lance/Cargo.toml \
  --example wal_to_table -- .test-agent/stock-tour
```

The input is ordinary Rust `tracing`:

```rust
for (revision, delta) in [(1_u64, 10_i64), (2, -4), (3, -4)] {
    tracing::info!(revision, delta, item = "bolt");
}
```

One stock item, one thread, no concurrent writes. Two withdrawals of the
same amount are **two changes**. The application supplies revisions. The
collector supplies neither stock rules nor authority to withdraw anything.

| Step | Result in the local release run |
|---|---|
| Publish the two-row Arrow batch | WAL entry 1, epoch 1, cumulative rows 2. The disk reader recovers both. `Dataset::open` on the recording returns **`DatasetNotFound`**, not an empty table. |
| Fold deltas into balances; create a second dataset | Table v1 holds `(revision, balance) = (1, 10), (2, 6)`. The filter `balance < 3` returns no rows. Its transaction records the input boundary `shop:<shard>:1:2`. Save the consumer cursor. |
| Publish the final partial batch | Entry 2, same epoch, cumulative rows 3. Resume returns **one** new row. Reopening the table still returns **two** rows. |
| Append the computed balance and reopen | Table v2 reports input through `shop:<shard>:2:1`. The filter returns exactly `(3, 2)`. After saving the cursor and closing the writer, replay from that cursor yields zero rows. |

The [first half](../../crates/lance/examples/wal_to_table.rs#L14-L56) exercises
the toolkit. The [second half](../../crates/lance/examples/wal_to_table.rs#L58-L118)
is application code: fold, `Dataset::write` then `append`, read the transaction,
query, accept. Only **revision and balance** go into the table. It's a
projection, not an archive of the input. You could throw it away and
recompute it from the retained log. You couldn't reconstruct all the
original `tracing` metadata from it. The [decision replay thought
experiment](../architecture/next-acts0.gpt63a.md#a-laboratory-for-changing-software)
adds a customer whose **rejected** request changes the answer under a
different stock policy.

### The files tell the same story

Abbreviated from the run; default directory namespace:

```text
recording/
  .lance_wal.lock                         local writer exclusion
  lance_wal_meta.txt                      source_id=shop, shard_id=<UUID>
  _mem_wal/<UUID>/
    manifest/                             shard generation/epoch metadata
    wal/1000….arrow                       entry 1: +10, −4
    wal/0100….arrow                       entry 2: −4
stock.lance/
  data/                                   two Lance data files
  _versions/                              two table manifests and a hint
  _transactions/                          two transaction records
stock.cursor                              this consumer's accepted position
```

The `.arrow` objects are [Arrow IPC streams with Lance
metadata](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs#L1660-L1734).
Their names use [bit-reversed positions](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/util.rs#L103-L141).
Sorting filenames would put the second change group first. The shard
manifest is different from a version manifest under `_versions/`. The
adapter created only `recording/`; the example chose the two sibling paths.

## Follow one event

```text
                          emitter               consumer
ordinary tracing ─┬─ Row: slot + spill ──────→ ArrowProcessor ───────┐
or native input   └─ Column: per-CPU tile ───→ SoaTileArrowConverter ┤
                                                                     ↓
                                                      Arrow RecordBatch
                                                                     ↓
                           trace-lance → Lance ShardWriter → retained WAL
                                                                     ↓
                       independent reader ← WalTailer ← published entries
                                  ↓
                  typed events, another sink, or a derived Lance Dataset
```

**1. Nothing on the emitting thread needs to know Lance.** The Row
[subscriber or layer](../../crates/capture/src/lib.rs#L1-L50) captures a
64-byte slot with a reference to static callsite metadata and pairs it with
spill bytes for variable data. A [reader](../../crates/lease/src/lib.rs#L94-L105)
can process a borrowed slice directly; a counter can stop there. The example
drains a finite three-row cut on the calling thread, then explicitly flushes
the last partial Arrow batch. This works because the fixture fits. A blocking
producer that can fill its pool needs an independently progressing drainer.

The [live Row fixture](../../crates/lance/tests/row_and_column_qualification.rs#L110-L165)
uses a driver thread; its callback waits for `put_batch` via a Tokio handle.
The [Column fixture](../../crates/lance/tests/row_and_column_qualification.rs#L193-L262)
drains sealed tiles instead. Those are concrete ways to wire the async writer
to synchronous consumers. There is no mandatory queue between conversion
and Lance. [Driver flush counts](../../crates/driver/src/lib.rs#L435-L448)
describe a drain, not a storage receipt.

**2. Arrow is where the two paths can meet.** It's a columnar representation
in memory. [Row](../../crates/arrow/src/lib.rs#L406-L437) and
[Column](../../crates/column/src/convert.rs#L35-L61) share `timestamp`,
`stamp`, `related`, `kind`, `level`, dictionary-coded `callsite`, configured
typed columns and `extra`. Row also includes `origin_thread`; column order
and promoted string representations can differ. Bind the writer to the
actual batch schema. Sharing an Arrow version doesn't make schemas identical.

In the example `revision` and `delta` have their own columns. `item` goes
in a list of `{key_sym, val, tag}`: the key dictionary travels with the batch,
the value is text, and a tag identifies its type. [The decoder](../../crates/lance/src/decode.rs#L326-L412)
gets `"bolt"` back without a producer dictionary. Use the batch itself for
time: `NormalizedObservation` leaves out `timestamp`, and a `UInt64` alone
doesn't specify clock units. Keep the entry context for joins across restarts;
a local span stamp isn't a durable process identity.

**3. `trace-lance` owns a local recording convention.** At
`c7887e6a160987905c2c3dc9b6d83617c5c1bc50`, [open](../../crates/lance/src/writer.rs#L139-L208)
takes a [directory lock](../../crates/lance/src/receipt.rs#L25-L102),
creates or checks the source/shard identity, counts retained rows, opens
the native writer on a `file://` store and checks the tail again after
fencing. A new writer epoch can add an empty entry. It advances the log
position without inventing an event. A producer CPU, logical business
stream, writer epoch and WAL shard are four different things.

**4. Lance owns the actual write.** The adapter asks for `durable_write`,
no indexes and, by default, no MemTable. The soft flush trigger is one
byte with a 5 ms ticker. The [native WAL-only path](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/write/writer.rs#L1830-L1893)
queues batches, triggers a flush and awaits publication through the submitted
batch range. The ticker doesn't flush a half-full tile or a Rust Arrow
builder upstream. The [adapter](../../crates/lance/src/writer.rs#L287-L324)
serializes puts and marks the writer uncertain before awaiting. Once that
point is reached, an error or cancelled wait prevents further puts until
recovery. The rows may still have landed.

**5. A separate reader can start with just the directory.** It resolves
the identity, lists and decodes positions, checks continuity from 1,
reads through `WalTailer`, checks the cursor against actual prefix counts,
skips data-less fences and projects away `_tombstone` when present.
[`replay_from`](../../crates/lance/src/reader.rs#L338-L343) returns the
unaccepted suffix. [`replay_covering`](../../crates/lance/src/reader.rs#L345-L408)
also requires the visible history to cover an independently supplied
receipt. **That's a minimum, not a stop position.** A later producer
write can appear in the same result.

Use `replay.entries` for epoch and entry position, or `replay.batches`
for convenient flat processing. They are two views of the same recovered
rows. The example uses a fresh reader object in one process; the
[separate-process tests](../../crates/lance/tests/row_and_column_qualification.rs#L423-L541)
also exercise producer `SIGKILL`, independent recovery and a second writer
epoch for both layouts.

## What is safe to conclude?

| Evidence | What it tells you | What it leaves open |
|---|---|---|
| Successful Row admission | The in-memory collector took a row. | All intended fields captured? Published before death? |
| `LanceWalReceipt` | The serial put completed; source, shard, epoch, entry, rows and cumulative total are reported. Local `ProcessCrashAtomic` distinguishes process death from power loss. | No per-entry media-sync promise. No answer about whether a caller retried the same intent. |
| `replay_covering` succeeds | Identity, entry epoch, entry size and cumulative count agree with retained history. A missing promised final entry matters even when there is no interior gap. | These checks don't compare payloads. The adapter derives position from a [native stats hint](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs#L965-L970); don't infer a universal put-to-file correspondence. |
| Table version and its `stock-demo/input-through/1` property | A reopened table returned the application's claimed input boundary with the commit. | Lance doesn't know whether the application folded correctly. The marker alone isn't verified archival coverage. |
| `stock.cursor` | The example accepted through entry 2, **one row consumed** in that entry, three total. Row offset is a count, not a zero-based “last index.” | Atomic replacement of this file doesn't atomically update the table. A different consumer needs its own cursor. |

The [earlier review](../architecture/after-graduation0.gpt63a.md#writer-ownership-and-receipts)
explains why the lock, cancellation handling and prefix checks matter.
The [later tests](../../crates/lance/tests/replay_integrity.rs#L597-L1074)
cover those failures and a missing acknowledged suffix. A receipt still
describes storage, not the legality of a business decision.

## Why leave the MemTable off?

Lance can also keep a **MemTable**: active in-memory data that can be
frozen and flushed into intermediate immutable tables. That is useful for
fresh queries. A log follower already has a different route to the newest
published changes. The wrapper exposes the switch, not a managed live-query
service or a background base-table archiver.

There's a physical reason too. Row builds independent Arrow arrays.
Column can lend Arrow the tile's buffers; the last reference returns the
tile. If a downstream MemTable retains them all while waiting for more
rows, the producer can run out of tiles before reaching the freeze threshold.
The [earlier experiment](../../experiments/durable-wal-replay/README.md#architectural-takeaways)
ran out after 16 entries. [`put_detached_batch`](../../crates/lance/src/writer.rs#L261-L279)
copies into independent storage; release the caller's original too. The
[capped-pool controls](../../crates/lance/tests/row_and_column_qualification.rs#L666-L819)
exercise both choices. Zero-copy here concerns the handoff, not disk encoding.

Batch size may matter more than the collector. The [older 16-thread
trial](../../experiments/durable-wal-replay/README.md#truth-telling-storage-vs-collection-benchmarks) reported
Column WAL-only at **1.25 M rows/s** with 1,024-row batches and **12.68 M**
at 16,384. A separate single-row trial cost **4,552 bytes/row**. Different
fixtures from this tour; not current throughput claims. I'd compare
time to the last quiet row, bytes per delivered event and application p99
under a storage stall before picking a default.

## Three ways to go further with Lance

1. **A queryable product first.** Store balances, request summaries or
   incident windows, each with its input range and interpretation version.
   The example borrows [an earlier archive technique](../tracing/producer-build0.gpt62a.md#archive-owner-a-usable-catalog-without-a-tail-implementation):
   set `WriteParams::with_transaction_properties`, then read the property
   after reopening. Next, kill the projector after append but before cursor
   save. Under a single owner, verify the committed input and output, recover
   the balance and advance without reapplying `−4`. A missing or contradictory
   transaction needs reconciliation. The demo keeps its balance in memory
   and starts fresh; it doesn't implement that recovery protocol.
2. **An archive for every occurrence.** Give each original observation a
   durable address, preserve it through grouped table commits, and resume
   in the middle of a group after retiring a log prefix. The [older Lance 14
   experiment](../reader/wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample)
   needed four versus two more rows from apparently identical cold data.
   A latest-state table can even collapse repeated keys. The current reader
   expects the whole log starting at 1; deleting old files breaks that contract.
3. **A follower for long histories.** Today even [an up-to-date replay](../../crates/lance/src/reader.rs#L485-L574)
   rereads retained entries to verify the prefix, and the unread suffix is
   accumulated in memory. Start with a verified prefix plus a bounded read
   turn. Measure discovery, time to first row and caught-up cost. Use a
   [freshness query](../reader/lsm-freshness0.gpt62a.md#executed-a-child-given-only-the-database-directory) for a dashboard
   that can refresh; result offsets are poor restart tokens for a follower.

The [earlier multi-shard proposal](lance0.md#73-independent-archive-owner--compaction-separation) and the
[historical roadmap](../../ROADMAP.md#completed-epics) contain useful machinery for
these directions. The maintained adapter is smaller. A system can use its
log without a table, use a Lance table built from another log, or consume
the same Arrow output with neither.
