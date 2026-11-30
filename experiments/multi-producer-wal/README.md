---
type: Experiment
title: Two native Lance MemWAL producers, one live WAL consumer
description: Distinct writer processes share one local Lance 14.0.3 table; an independent reader discovers a late shard and reopens on retained WAL coordinates.
resource: /experiments/multi-producer-wal/README.md
status: tested-at-pin
generated: { by: 'model:openai/gpt-6.2-sol', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Link the experiment to the tracked lockfile for a fresh checkout }
  - { resource: 'opencode://ses_dd5c768b3ffeZyCiIRL8HfrmmC', title: Build and execute the two-writer fixture, inspect pinned upstream ownership and discovery, verify the independent restart }
  - { resource: /experiments/multi-producer-wal/src/main.rs, title: Runnable fixture and assertions }
  - { resource: /experiments/native-memwal-read/README.md, title: Earlier visibility-only experiment with a known shard ID }
  - { resource: /design/reader/wal-resume0.gpt62a.md, title: Prior single-shard restart and retention counterexample }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md', title: MemWAL shard, writer fencing and reader format at the 14.0.3 pin }
---

# Two native Lance MemWAL producers, one live WAL consumer

**Yes, on one local Lance 14.0.3 table with one native shard per writer.** A
separate process opened the table with no shard IDs, read A, then discovered and
read B on the same handle. Both writers were alive before the shared write gate
and still alive after the receipt checks. Neither shard had published an SSTable;
the base was still at its setup version with only the seed row. A replacement
reader recovered both retained suffixes using one physical checkpoint per shard.

## Run

From the repository root, with Rust, a C/C++ toolchain, `protoc` and lld. Seed
the ignored local lockfile from the [checked-in native probe lockfile](../native-memwal-read/Cargo.lock)
and reuse the existing target directory. Cargo updates the local package stanza on the first run.

```sh
p=experiments/multi-producer-wal
cp experiments/native-memwal-read/Cargo.lock "$p/Cargo.lock"
mkdir -p "$HOME/.cache/opencode/tmp"
export TMPDIR="$HOME/.cache/opencode/tmp" CARGO_TARGET_DIR="$PWD/target"
export RUSTFLAGS='-C link-arg=-fuse-ld=lld' CARGO_BUILD_JOBS=2
cargo run --offline --manifest-path "$p/Cargo.toml"
```

Use `--locked` on subsequent runs (don't recopy the lock); omit `--offline` if
the dependencies aren't already cached. Run with no arguments. The supervisor
creates and removes its private table and test-sidecar files under `TMPDIR`.

## Observed run

2026-11-30, Linux, disk-backed Btrfs scratch, rustc 1.102.0-nightly, Arrow 58,
Lance 14.0.3 (`c7dc014f`, confirmed by the crate's `.cargo_vcs_info.json`). The
final harness passed one locked Cargo run and four direct reruns. One excerpt:

```text
writer A pid=3301594 claimed 8daf15ca-90f2-4c6e-ba20-6b0407b90369 epoch=1
reader prefix pid=3301595 accepted from sole shard; starting B is now permitted
reader prefix pid=3301595 discovered 18048a19-3ec4-4bf1-af20-b836b02dc89d at Cursor { entry: 1, skip: 0, epoch: 0 }
writer B pid=3301602 claimed 18048a19-3ec4-4bf1-af20-b836b02dc89d epoch=1
after both shard claims, before releasing concurrent puts: both writers still live (pids 3301594 and 3301602)
after independent live reader accepted from both shards and exited: both writers still live (pids 3301594 and 3301602)
reader suffix pid=3301606 discovered 18048a19-3ec4-4bf1-af20-b836b02dc89d at Cursor { entry: 2, skip: 1, epoch: 1 }
reader suffix pid=3301606 discovered 8daf15ca-90f2-4c6e-ba20-6b0407b90369 at Cursor { entry: 2, skip: 1, epoch: 1 }
after reopened reader drained retained suffixes: both writers still live (pids 3301594 and 3301602)
prefix verified delivery: A0 A1 A2 A3 B0 B1 B2 B3
suffix verified delivery: B4 B5 A4 A5
PASS: 12 distinct WAL coordinates, 6 rows per writer, base still v2 with only its seed row
```

The live reader had already accepted A's first put before the supervisor even
spawned B. Once both writers had claimed their shards, a gate released A's
second put and B's two puts; this synchronizes writer lifetimes, not the exact
instants of individual writes. Each put had three rows in two Arrow batches.
Both writers waited for the reader checks before calling `abort()`, not `close()`.
Both reader processes checked each latest shard manifest for zero SSTables and a
zero replay watermark. A fresh base open checked the version and row count.

Each producer wrote `first,equal,equal,cut,equal,last`. The `producer` and `seq`
columns distinguish test occurrences, not primary keys or delivery cursors.
The first reader accepted 4 per shard. The second read the retained remainder
(2 per shard) from `(table URI, shard UUID, entry 2, next row 1, epoch 1)`;
`next row` is zero-based across the entry's batches. The supervisor asserted
exact `(seq, payload)` vectors for each producer in each phase, correct shard
membership and unique `(shard, entry, row)` across all 12 receipts. Positions
and delivery interleaving in the excerpt are observations, not a routing or
batching promise. The intentional reader exit models a restart, not a crash
during acceptance or a durable checkpoint/sink transaction.

## What upstream supplies at this pin

- **Setup and registration.** `Dataset::write` makes the base table;
  [`initialize_mem_wal().execute()`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/api.rs#L265-L345)
  commits the `__lance_mem_wal` system index once. Default manual routing uses
  spec ID `0` and lets the caller choose shard UUIDs. Each process opens that
  same URI and calls `mem_wal_writer(uuid, config)` with durable writes enabled.
  Writer open [claims its shard's epoch](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/write.rs#L2901-L2928),
  creating the manifest for a new shard. No additional base-table commit or separate
  registry is required. A UUID directory can be visible during writer open;
  discovery alone does not prove a write is ready.
- **Tail one shard, multiplex at the caller.** At this Rust pin,
  [`WalTailer`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1433-L1515)
  takes one shard UUID and reads one entry by position; no public aggregate WAL
  tail object was found. The [harness](src/main.rs) repeats
  [`list_mem_wal_latest_shard_ids()`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/api.rs#L751-L774)
  on the same open handle, adds newly listed UUIDs and visits one entry per
  shard per pass. That listing reads storage, not the base index's optional
  shard snapshots. The loop waits 20 ms between passes, fails on API errors,
  and has a 40 s process deadline; synchronization gates have 20 s deadlines.
  The live reader retries `None` at the same position; a present data-less
  fence consumes a position. The suffix reader stops on a quiescent pass only
  because the supervisor already knows all puts were acknowledged; a missing
  saved mid-entry object fails. On a general live tail, `None` proves neither
  end-of-stream nor safe retirement. `next_position()` is a tip probe, not an
  acceptance checkpoint.
- **Ordering and ownership.** Follow increasing positions, batches and rows
  *within* a shard. Identical positions across shards don't compare in time;
  directory sort or polling order does not define global delivery order or an
  atomic membership snapshot. Distinct shards are independent writer domains.
  Competing claims of one UUID are [fencing, not two active writers](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md#writer-fencing):
  the newer epoch takes over. We inspected the upstream
  [same-shard collision test](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L2337-L2365)
  but did not run that negative control in this fixture. For keyed tables the
  [format requires the same key to route to the same shard](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/docs/src/format/table/mem_wal.md#memwal-shard);
  this test is keyless.

**This does not make today's tracing-lance capture root multiwriter.** Its
[`Root::owner`](../../capture/src/lifecycle.rs#L73-L81) takes an exclusive lock on the
root directory and maps lock failure to `Error::Busy`. `start_inner` acquires it
before recovery, and the [WAL and table worker threads](../../capture/src/worker.rs#L389-L445)
hold it for their lifetimes. This fixture bypasses that capture path and uses
the upstream table and shard APIs directly.

This is local retained-WAL evidence, not a throughput or publication test. A
production follow policy still needs to specify what to do with new shards,
incomplete discovery, gaps or retirement, and how accepting a row coordinates
with any external effect. See the [single-shard retention counterexample](../../design/reader/wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample)
for why a saved WAL address alone cannot provide a cold-tier continuation.
