---
type: ResearchReport
title: What survives a Lance WAL resume point?
description: A mid-entry restart on Lance 14.0.3, two indistinguishable cold layouts, and a restricted no-key bridge into stable base row IDs.
resource: /design/reader/wal-resume0.gpt62a.md
status: tested-at-pin
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd5ecedb5ffeHwl5CUWvaiQ5sA', title: Independent pinned-source inspection and four local cross-process materialization trials }
  - { resource: /experiments/wal-resume/src/main.rs, title: Executable distinguishing cases }
  - { resource: /experiments/native-memwal-read/README.md, title: Earlier visibility-only control }
  - { resource: /design/reader/native-memwal-tail0.gpt62a.md, title: Handoff question left by the previous investigation }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md', title: Experimental MemWAL format, reader expectations, and background jobs }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/row_id_lineage.md', title: Scope and allocation of Lance row identities }
---

# What survives a Lance WAL resume point?

**For retained WAL, persist the next unread row as `(source, shard UUID, entry position, batch index, row index)`.** A new process can fetch the same entry and skip to that row, even after the writer changes epoch and publishes an SSTable. No application key is needed. The consumer saves this coordinate; `WalTailer` has no persistent consumer checkpoint. After the necessary WAL objects disappear, the coordinate alone does **not** locate the row in an SSTable or the base table.

**A keyless handoff is possible with more information.** In a single forward-written generation, save the physical row count preceding the cut. With a known order-preserving append into a stable-ID base, one native data commit per generation and no interleaving, we recovered two different exact suffixes from the base after removing both the required WAL and the SSTable. The count and the compactor's order contract do real work. Neither is a property of the saved WAL address. A keyed merge, even with stable IDs, does not have this property.

## The independent restart and its counterexample

The [probe](../../experiments/wal-resume/src/main.rs) initializes a real filesystem Lance table and MemWAL. One child discovers the sole shard, fetches entry 2, accepts its first batch and one row of the next, reads ahead to entry 3, and saves **next** `(entry 2, batch 1, row 1)` with shard and epoch. Batch and row are zero-based; the bound table URI is supplied separately. Another file holds an optional count from the known start of generation 1. Each read phase launches a new process. No row ordinal is stored in the table.

The decisive pair has **no key column**. Each writer submits exactly the same five Arrow batches, `A=[x]`, `B=[x,x]`, `C=[x,x]`, `D=[x,x]`, `E=[end]`. Only the partition into durable puts changes:

| Trial | Entry 1 | Entry 2 | Entry 3 | First unread in generation | Required suffix |
|---|---|---|---|---:|---|
| Short first entry | A | B,C,D | E | offset 4 | `x,x,x,end` |
| Longer first entry | A,B | C,D | E | offset 6 | `x,end` |

The saved indices, including a flattened **entry-local** next row index of 3, agree. So do the generation, physical row count (8), replay watermark (3), later WAL entries, and cold user rows in forward order. Each run has its own random table/shard/file identities; those names contain no entry-boundary information. Even preserving the original batch boundaries in the cold file would not tell us where entry 2 started. Guessing either suffix gives a wrong count in the other history.

Full prefix retention is sufficient, not necessary. If a reader knows the generation's end, its exact physical row count, and the number of rows from the cursor **through that end** (including the rest of the cut entry), it can subtract to get the same offset. Here the lost cut entry has different remaining lengths; entry 3 and the total alone do not distinguish them.

1. `force_freeze_active().wait()` publishes the real generation-1 SSTable and its shard manifest. Closing and reopening the writer adds an epoch-2 fence at position 4. A fresh tailer gets the expected suffix in each run using **only** the saved WAL coordinate. The cut entry's epoch is 1; requiring it to equal the current manifest epoch would reject valid history.
2. We commit actual base data and generation progress together (mechanics below). With writers stopped, the probe unlinks WAL objects 1 and 2. Another process gets `None` on the required lookup; `first_position() == 3`, `next_position() == 5`, and position 4 is present with zero batches. Advancing straight to 3 would incorrectly emit only `end` in both histories.
3. A child with the **additional count** selects `_rowaddr >= 4` or `>= 6` in the manifest-selected, single-fragment SSTable. Both suffixes match. We then remove the SSTable directory; an independent base read still gets both exact suffixes using the count and a checked base transaction. These removals are real unlinks in disposable roots, **simulated retention**, not an upstream GC run.

The two keyed controls use the same batch shape. The keys are deliberately nonmonotonic: they identify values but do not encode delivery order. In the last run one key is reused *inside* the required suffix. Here `k` denotes `(k,"x")` except `9`, which carries `"end"`.

| Control | Required WAL suffix | Normal SST scan from offset 4 | Physical SST scan from offset 4 | Visible base |
|---|---|---|---|---|
| Distinct keys | `2,4,6,9` | `2,4,6,9` | `2,4,6,9` | All eight keys, one row each |
| Reused key | `2,4,2,9` | `4,2,9` | `2,4,2,9` | Seven keys, only one `2` |

The [forward flush and deletion vector](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/memtable/flush.rs#L46-L85) keep the bytes of the earlier `2` while hiding its offset. An ordinary logical read omits it. The exceptional direct physical read, `with_row_address().with_row_id().include_deleted_rows()`, recovered it from the **retained SSTable**. This does not restore it in the marked base version, which never received that row. A unique occurrence key helps a keyed table avoid that loss; by itself it does not restore entry boundaries or establish a total order. Content equality cannot identify which `x` was accepted.

## Which address, which guarantee?

| Item at 14.0.3 | What the independent reader can rely on |
|---|---|
| Source + shard | Bind the table location/branch and incarnation under the caller's retention/restore rules. A shard UUID scopes one sequence. [`list_mem_wal_latest_shard_ids`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/api.rs#L752-L775) lists UUID directories and sorts IDs, not writes. Read latest shard manifests (fresh store or `refresh_latest`); base index snapshots can lag. Rediscover for new shards. |
| Epoch + position | 1-based positions run across claims within the shard; epoch is writer fencing/provenance, not a separate log or row number. Save an observed epoch to check that a retained mid-entry object still belongs to the expected writer. A boundary cursor for an unread future entry need not predict its epoch. Epoch alone cannot repair unsafe reuse of a deleted path. |
| Entry + row | [`read_entry(p)`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1433-L1549) returns an entire decoded entry, not a row subscription. Index its batches in IPC order, then rows within a batch; a row count from entry start is equivalent while the object survives. At an accepted entry boundary persist `p+1` with zero offsets. Skip a **present**, data-less fence position; a missing object is not an empty entry. Zero is a coverage sentinel, not an entry to consume. |
| Put, batch, flush | `ShardWriter::put(Vec<RecordBatch>)` can contain several batches/rows. `WriteResult.batch_positions` is a range of writer batch positions. The [flusher](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L857-L962) writes pending ranges, potentially collecting multiple puts; a redundant empty flush need not write a slot. Low-level `WalAppender::append` reports its actual entry position. Count decoded rows, not puts, entries, batches or queue positions. |
| Reads vs acceptance | A successful fetch, even out of order, does `highest_read.fetch_max`; clones share that atomic, a new tailer starts at 0. `next_position` uses it or shard `wal_entry_position_last_seen` to probe toward the tip, with directory-list fallback. It returns a candidate *append* position, not the reader's next unaccepted row. `first_position` is the earliest listed object (1 on empty); neither bound proves the whole prefix exists. No claim, receipt, blocking wait or retention lease is acquired. Checkpoint after accepting a contiguous prefix; coordinating effects with that save is the sink's concern. |
| Replay vs retention | `replay_after_wal_entry_position` is the shard writer's flushed coverage, not consumer progress or an entry→row index. [Recovery](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/write.rs#L1488-L1555) starts at watermark+1 and may skip older already-flushed generations; coverage can trail the last entry of a generation. `wal_entry_position_last_seen` may be stale. For a missing expected object below known coverage, use a proven cold mapping or report an unrecoverable gap. Near the unknown live tip, retry/resample. `None` alone proves neither EOF nor archival. Never skip a known hole on the strength of a later entry. |
| Multiple shards | Track accepted positions **per shard** plus a membership/discovery policy. Position 17 on A is incomparable in write time with position 17 on B. No observed MemWAL global commit sequence, membership barrier or ordered merge of writes across shards. A deterministic presentation order is a caller policy; a time-ordered replay promise needs a separate ordering/watermark contract. |

## Where lineage ends, and where a caller can supply it

* **WAL → SSTable.** The [format](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md#sstable-row-order) specifies forward insert order and one fragment per SSTable. For a known recorded generation, physical offset = rows in earlier entries **of that generation** + rows in earlier batches of this entry + intra-batch row. Fence slots contribute zero. Compute before losing counts, or retain a span map. In MemTable mode the IPC schema can name the generation (one entry never spans two); WAL-only lacks it. In the Rust tailer's [`WalReadEntry`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1121-L1134), `generation` and blob-placement `target` are crate-private; [decode removes their reserved keys](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1665-L1719) from public batches. A format-aware IPC reader can inspect raw metadata. Neither the generation nor a blob file target gives a batch's starting row. Our single-generation start was known independently. Follow the **published manifest path**, not a guessed flush-attempt directory.
* **SSTable → base.** [`ShardManifest` / `SsTable` / `CompactedSsTable`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/protos/table.proto#L576-L689) store per-shard progress, run identities and optional aggregate counts. The [base update transaction](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/protos/transaction.proto#L273-L302) can list fragments and compacted generations. Even retaining that transaction does not give a per-input row permutation, WAL group sizes or pairing of multiple runs to fragments. The format explicitly [explains the generation-to-fragment mapping gap](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md#memwal-index-details) when deriving index catch-up. A marker alone does not verify input content; the caller controls when it is attached.
* **Base row identity.** `_rowaddr` encodes fragment and physical offset within *one dataset*; a rewrite can move it. Stable `_rowid` is allocated in the base table's `next_row_id` space, and can survive an update of the same logical row. Creation/update versions describe base commits. None is allocated by `WalTailer`, and none by itself identifies a source WAL occurrence. In both keyed fixtures `9` is the last input row at SSTable offset 7, yet the merged `9:end` has stable **base ID 0**, belonging to an existing `9:base`. A base-ID threshold derived from its SST offset misses it. The [row-ID specification](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/row_id_lineage.md) describes table-local lineage, not WAL lineage.
* **Restricted positive base result.** We staged append fragments from the whole order-preserving SSTable scan with `InsertBuilder::execute_uncommitted`; a native `Operation::Update` committed just those new fragments and the single generation marker atomically. The child read the actual transaction, checked its marker and one new fragment, and read the precommit manifest's `next_row_id`. Sorting by stable IDs and resuming at `precommit.next_row_id + saved_generation_offset` gave `x,x,x,end` vs `x,end`. This is a **caller-controlled pure append** with stable IDs, no interleaving, no unrelated output, no prior generations in this commit, no deletions/reordering and retained transaction/version metadata. It neither discovers nor proves all those invariants from a marker. In contrast the keyed trials used upstream [`MergeInsertBuilder::mark_sstables_as_compacted`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/write/merge_insert.rs#L1023-L1037) on actual visible run rows, updating existing and inserting new base rows in the marked data commit. We checked base contents as a set, not by assuming a merge emits source order.

## Retention decision and limits

For an independent event reader, first decide **how long an address is valid**. Keeping the original WAL for the promised window needs only a bound per-shard WAL cursor. A longer-lived append-only reader could keep per-generation entry row counts plus a verified binding to the order-preserving base append; a suitable occurrence-and-order column is another choice. Neither a per-row application key nor a global ordinal follows as a requirement from `WalTailer`. If the sink can fall behind every retained source and translation record, return “history unavailable” rather than guessing at a suffix. The existing [reader's sealed-history guarantee](../../reader/README.md#what-authorizes-a-read) is stronger than the upstream log lookup.

At `c7dc014f` we found public writer/flush and data-commit primitives, and a [specification of compactor and GC jobs](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md#background-job-expectations); we did not find an automatic public SSTable-to-base service or consumer-aware GC to run. The harness is that caller for a fixed one-generation input. It does not clear the shard manifest's SSTable entry when injecting the unlink, exercise index catch-up, or establish safe production unlink timing. In particular a stale writer may write into a GC'd WAL hole unless fencing compensates. No races, crash-atomic checkpointing, concurrent rebases, later base rewrites, object-store consistency or multi-shard delivery were tested. Local crate `.cargo_vcs_info.json` confirms the exact revision; source inspection used the archived Git object at that pin rather than checkout HEAD.

## Reproduce

From the repository root, seed the standalone experiment with the [prior probe's lockfile](../../experiments/native-memwal-read/Cargo.lock). Cargo adjusts the local package stanza; external versions in the observed lock are unchanged. Linux, rustc 1.102.0-nightly, Arrow 58, `protoc`, C/C++ toolchain and lld. Use disk-backed scratch for the automatically removed test tables.

```sh
cp experiments/native-memwal-read/Cargo.lock experiments/wal-resume/Cargo.lock
mkdir -p "$HOME/.cache/opencode/tmp"
TMPDIR="$HOME/.cache/opencode/tmp" CARGO_TARGET_DIR="$PWD/target" \
  RUSTFLAGS='-C link-arg=-fuse-ld=lld' CARGO_BUILD_JOBS=2 \
  cargo run --offline --manifest-path experiments/wal-resume/Cargo.toml
```

Subsequent runs may add `--locked`. The program asserts the suffixes above and exits successfully on all four trials. Temporary checkpoints model a reader restart, not a power-loss durable sink.
