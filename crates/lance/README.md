---
type: CrateGuide
title: trace-lance
description: Publish Arrow batches to a local Lance WAL and resume an independent reader after restart.
resource: /crates/lance/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Explain the write and acceptance boundaries with a replay example }
  - { resource: /crates/lance/src/writer.rs, title: Writer ownership and put lifecycle }
  - { resource: /crates/lance/src/reader.rs, title: Checkpoint and expected receipt verification }
  - { resource: /crates/lance/src/decode.rs, title: Scoped joins and typed fields }
  - { resource: /crates/lance/examples/wal_to_table.rs, title: Application-owned stock table }
---

# trace-lance

Keep [Row](../arrow/README.md) or [Column](../column/README.md) batches in a
local Lance 15 write-ahead log (WAL). A separate reader can recover them
with just the directory. A **receipt** says what the writer published.
A **checkpoint** says what one consumer has accepted. The two can be
arbitrarily far apart.

## Try the whole path

From the repository root, choose a **new** output directory:

```sh
cargo run --release --locked --manifest-path crates/lance/Cargo.toml \
  --example wal_to_table -- stock-demo
```

The [example](examples/wal_to_table.rs#L46-L117) records `+10, −4, −4`,
replays the two batches and builds a stock projection. At one point the log
has three changes and the table still has two rows. The final query finds
revision 3 with balance 2. Inspect `stock-demo/recording/`, `stock.cursor`
and `stock.lance/` inside the demo directory. Only the last is a Lance
`Dataset`. [Follow the files and commits](../../design/sinks/lance-tour0.gpt63a.md#the-files-tell-the-same-story).

## Write and accept a single batch

This standalone program takes a new directory as its first argument. It
uses `trace-lance`, `arrow-array = "=59.3.3"` and Tokio with `macros` and
`rt-multi-thread`. It demonstrates ordinary Arrow data; the typed tracing
decoder below expects the collector's envelope.

```rust
use arrow_array::{Int32Array, RecordBatch};
use std::{error::Error, path::PathBuf, sync::Arc};
use trace_lance::{LanceCheckpoint, LanceWalReader, LanceWalWriter};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let dir = PathBuf::from(std::env::args_os().nth(1).ok_or("pass a new directory")?);
    std::fs::create_dir(&dir)?;
    let cursor = dir.join("audit.cursor");
    let batch = RecordBatch::try_from_iter([
        ("delta", Arc::new(Int32Array::from(vec![10, -4])) as _),
    ])?;
    let mut writer = LanceWalWriter::open(&dir, "shop", batch.schema(), Default::default()).await?;
    let receipt = writer.put_batch(batch).await?;
    writer.close().await?;

    let reader = LanceWalReader::open(&dir).await?;
    let replay = reader.replay_covering(None, &receipt).await?;
    assert_eq!(replay.recovered_rows, 2);
    assert_eq!(replay.batches[0]["delta"].as_ref(), &Int32Array::from(vec![10, -4]));
    replay.next_checkpoint.save_atomic(&cursor)?;
    let saved = LanceCheckpoint::load(&cursor)?;
    assert_eq!(reader.replay_from(saved.as_ref()).await?.recovered_rows, 0);
    Ok(())
}
```

## Recovery protocol

1. [Open one writer](src/writer.rs#L168-L247) per local directory. Use
   stable whitespace-free source and directory IDs. The writer locks before
   creating [shard metadata](src/receipt.rs#L503-L571), checks the retained
   prefix, opens a new epoch and reconciles the tail. A fence can consume
   an entry number without adding a row.
2. Await [`put_batch` or `put_batches`](src/writer.rs#L355-L393). Keep the
   [receipt](src/receipt.rs#L210-L239) independently if you need to detect a
   missing tail. Local `ProcessCrashAtomic` covers [process death](tests/row_and_column_qualification.rs#L496-L615),
   not power loss: no per-entry media sync is promised.
3. A cancelled in-flight put or native write failure leaves the outcome
   uncertain. The writer refuses further puts. [Await shutdown](src/writer.rs#L429-L502),
   reopen and reconcile before retrying. On a current-thread runtime an
   implicit drop schedules cleanup; keep driving it. Use an application
   key to identify a particular attempt. A count cannot decide whether
   your request already landed.
4. [`replay_from`](src/reader.rs#L362-L379) returns the unaccepted suffix.
   [`replay_covering`](src/reader.rs#L381-L444) additionally checks the
   source, shard, entry, epoch, entry size and cumulative count against a
   receipt. That's a **minimum**: later entries may appear too. It doesn't
   compare payloads, run labels or durability labels. An ordinary open
   can't infer an absent final entry from a hole-free prefix. See the
   [hide and restore test](tests/replay_integrity.rs#L981-L1078).
5. Verify and apply the rows, then save `next_checkpoint`. Positions are
   one-based; `last_row_in_entry` counts rows consumed, so `1` resumes at
   the second row. [Mid-entry and fence checks](tests/replay_integrity.rs#L839-L977)
   validate the accepted count. A separate cursor file is not atomic with
   your database update: use idempotent application or commit state and
   position together.

This reader expects retained entries starting at 1. Even a caught-up
reader [rechecks the prefix](src/reader.rs#L533-L598) and a large unread
suffix is materialized in memory. Plan retention and catch-up accordingly.

## Span identity

Use `try_decode_batches(&replay.batches)` for typed observations. `field`
returns the last occurrence, `field_values` returns all occurrences. Keep
the original batches for timestamps and `replay.entries` for WAL positions.
[`join_parent_in_run`](src/decode.rs#L123-L194) matches `related` to an
`Open` stamp **within the same capture run**. A parent can be in an earlier
batch than your current checkpoint.

The writer chooses an explicit `LanceWalConfig::with_capture_run_id`, then
schema metadata `ringweave:capture_run_id`, otherwise a fresh UUID per open.
Keep the same ID across a [writer rotation within one capture](tests/row_and_column_qualification.rs#L1167-L1220).
Choose a fresh one when [restarting the stamp source](tests/row_and_column_qualification.rs#L1069-L1165).
Directory replay [restores the mapping onto batches](src/reader.rs#L629-L666).
`open_uri` has no directory mapping; missing batch metadata falls back to an
epoch label, which cannot represent a shared multi-epoch run.

## Streaming or retaining

Default WAL-only mode lets Lance release published input. For a live
MemTable set `enable_memtable = true`. When feeding a capped Column pool,
use [`put_detached_batch` or `put_detached_batches`](src/writer.rs#L317-L348)
and release your originals. Otherwise retained arrays can occupy every
tile the producer needs. Compare the [streaming](tests/row_and_column_qualification.rs#L740-L812)
and [retaining](tests/row_and_column_qualification.rs#L814-L892) tests.

This crate has its own [manifest and lockfile](Cargo.toml). From the root:

```sh
cargo test --manifest-path crates/lance/Cargo.toml --release --locked -- --test-threads=1
```

[All crates](../../README.md#workspace-crates) · [Benchmark harness](examples/bench_graduated.rs#L1088-L1149) · [Crash and replay suite](tests/replay_integrity.rs)
