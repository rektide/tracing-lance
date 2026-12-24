---
type: ExperimentReport
title: Durable WAL Replay and Storage vs. Collection Benchmarks
description: Real multi-process SIGKILL crash-and-replay proofs (checksummed Arrow IPC WAL and Lance 14.0.3 MemWAL), Epoch 2 checkpoint resume, decoupled BatchTap isolation, and Row vs. Column storage-vs-collection benchmarks.
resource: /experiments/durable-wal-replay/README.md
status: verified
generated:
  by: model:google/gemini-4-neon
  at: 2026-12-23
sources:
  - resource: agy://93066a9d-27db-40c8-ba01-7b5702285c03
    title: Parent session directing durable WAL replay experiment, SIGKILL proofs, and benchmarks
  - resource: agy://74660297-bcef-4e09-8bcb-43b835ae29d6
    title: Subagent session fixing multi-process test & Lance replay bugs, running idle-CPU release benchmarks, and authoring this report
  - resource: agy://59160480-c10c-4086-8605-2ba2b4e922bc
    title: Subagent session running equal-capacity Row vs. Column benchmarks (max_blocks = 256 vs. max_tiles = cpus + 256), identifying the Zero-Copy TileGuard x Lance MemTable pinning law, and measuring pure-WAL vs. detached-MemTable throughput
  - resource: /experiments/durable-wal-replay/src/ipc_wal.rs
    title: Checksummed framed Arrow IPC WAL writer and producer-free checkpoint reader
  - resource: /experiments/durable-wal-replay/src/lance_wal.rs
    title: Real Lance 14.0.3 MemWAL ShardWriter and producer-free WalTailer reader
  - resource: /experiments/durable-wal-replay/src/verify.rs
    title: Producer-free symbolic completeness verifier for Exercise 5 and Epoch 2 workloads
  - resource: /experiments/durable-wal-replay/src/bin/writer_app.rs
    title: Multi-process OS writer binary driving RingweaveSubscriber into IPC or Lance WAL
  - resource: /experiments/durable-wal-replay/src/bin/replay_reader.rs
    title: Producer-free OS replay reader binary with persistent checkpoint resume
  - resource: /experiments/durable-wal-replay/tests/kill_and_replay.rs
    title: Multi-process SIGKILL, torn-tail, Epoch 2 resume, and BatchTap isolation tests
  - resource: /experiments/durable-wal-replay/examples/bench.rs
    title: Truth-telling small-flush and production Row vs. Column WAL benchmark harness
---

# Durable WAL Replay and Storage vs. Collection Benchmarks

Step 4 verification experiment pairing the graduated `tracing` capture pipeline
(`RingweaveSubscriber` → `trace-lease` → `DriverHandle` → `ArrowProcessor`) with two
real on-disk durable WAL sinks — a checksummed framed Arrow IPC WAL
([`ipc_wal.rs`](/experiments/durable-wal-replay/src/ipc_wal.rs)) and real
`lance = "=14.0.3"` MemWAL (`ShardWriter` + `WalTailer`,
[`lance_wal.rs`](/experiments/durable-wal-replay/src/lance_wal.rs)) — plus real
multi-process `SIGKILL` crash-and-replay proofs, Epoch 2 checkpoint resumption,
decoupled `BatchTap` isolation, and truth-telling storage vs. collection benchmarks.

## Architecture Overview

1. **Checksummed Framed Arrow IPC WAL ([`src/ipc_wal.rs`](/experiments/durable-wal-replay/src/ipc_wal.rs))**:
   - Appends self-contained 32-byte-framed Arrow IPC stream entries (`magic`,
     `epoch`, `entry_seq`, `payload_len`, `fnv1a64` checksum) with explicit
     `SyncMode::Buffered` (page cache) and `SyncMode::SyncData` (real `fdatasync`).
   - Returns `DurableReceipt` only after write (and `sync_data` when enabled) completes.
   - Independent `IpcWalReader` stops cleanly at any torn/corrupt tail without
     panicking and persists atomic byte-offset checkpoints; Epoch 2 reopen scans
     valid frames, truncates any torn tail cleanly, and bumps `epoch = max_epoch + 1`.

2. **Real Lance `14.0.3` MemWAL ([`src/lance_wal.rs`](/experiments/durable-wal-replay/src/lance_wal.rs))**:
   - Wraps `lance::dataset::mem_wal::ShardWriter` (`durable_write = true`) over
     `ArrowProcessor`'s self-contained 13-column schema (`Dictionary(UInt16, Utf8)`
     for callsites, promoted strings, and `extra` keys + `ExtraValueTag`).
   - Independent `LanceWalReader` attaches purely via on-disk `file://` URI using
     `WalTailer` (zero producer state in RAM), handles Epoch ≥ 2 fence sentinels,
     supports entry- and mid-entry-row checkpoints, and zero-copy projects out
     Lance's internal `_tombstone` system column so recovered batches match the exact
     13-column user schema.

3. **Producer-Free OS Binaries ([`writer_app.rs`](/experiments/durable-wal-replay/src/bin/writer_app.rs), [`replay_reader.rs`](/experiments/durable-wal-replay/src/bin/replay_reader.rs))**:
   - `writer_app` runs unmodified `tracing` macros through `RingweaveSubscriber` +
     `DriverHandle` + `ArrowProcessor`, emits the 8-observation Exercise 5 workload
     (including cross-worker span moves, `follows_from`, `record`, and quiet error
     events), flushes to a durable receipt printed on stdout, and then continuously
     hammers the WAL with un-receipted burst events until terminated by real `SIGKILL`.
   - `replay_reader` launches as a completely fresh OS process with zero shared memory,
     decodes every batch strictly from on-disk Arrow data, verifies symbolic
     completeness (`8/8` Exercise 5 or `3/3` Epoch 2 `req_c`), and saves the next
     checkpoint atomically.

## Multi-Process `SIGKILL`, Torn-Tail, Epoch 2 Resume, and `BatchTap` Proofs

All 2 unit tests (`0.08s`) and 4 integration tests (`0.17s`) pass in release mode
with zero `cargo clippy --all-targets --offline -- -D warnings` diagnostics:

| Test | Observed Result |
| :--- | :--- |
| `ipc_wal::tests::ipc_wal_handles_torn_tail_checksum_mismatch_and_epoch2_resume` | PASS (`0.08s` unit suite) |
| `lance_wal::tests::lance_wal_supports_mid_entry_checkpoint_and_multi_epoch_resume` | PASS (`0.08s` unit suite) |
| `ipc_wal_sigkill_mid_burst_recovers_exact_receipt_and_resumes_epoch2` | **Pass 1 (`SIGKILL`, pid 462):** `recovered_entries=4`, `recovered_rows=56` (`8` Ex5 + `48` burst), `torn_tail_bytes=0`, `ex5=8/8`. **Pass 2 (Epoch 2 resume):** `epoch=2`, `entry_seq=5`, `recovered_entries=1`, `recovered_rows=3`, `req_c=3/3` (`0` dup, `0` skip). |
| `lance_memwal_sigkill_mid_burst_recovers_exact_receipt_and_resumes_epoch2` | **Pass 1 (`SIGKILL`, pid 461):** `recovered_entries=39`, `recovered_rows=616` (`8` Ex5 + `608` burst), `torn_tail_entries=0`, `ex5=8/8`. **Pass 2 (Epoch 2 resume):** `epoch=2`, `entry_seq=40`, `fence_sentinels=1`, `recovered_entries=1`, `recovered_rows=3`, `req_c=3/3` (`0` dup, `0` skip). |
| `ipc_wal_explicit_torn_tail_recovers_and_truncates_cleanly_on_epoch2` | Deterministically appended 19-byte torn frame recovered cleanly (`torn_tail_bytes=19`, `ex5=8/8`); Epoch 2 truncated tail to exact valid boundary and resumed with `torn_tail_bytes=0`, `3/3` `req_c` rows. |
| `decoupled_batch_tap_isolates_durable_wal_receipts_from_50ms_stalled_optional` | 19 durable IPC WAL batches committed in **1.18 ms** while optional `BatchTap` consumer stalled 50 ms; `320/320` rows intact on disk via independent `IpcWalReader`; optional tap `forwarded=2`, `dropped=18`. |

## Truth-Telling Storage vs. Collection Benchmarks

Measured in release mode on an idle 16-logical-CPU Linux host (`16T` HTTP emitters,
`5 rows/req` = span Open/Enter/Exit/Close + Event; `262,160` rows at batch `1,024`
and `524,320` rows at batch `16,384`). Part 2 gives both pipelines an **equal
authoritative backpressure budget**: Row `max_blocks = 256` vs. Column
`max_tiles = cpus + 256` (`272` on 16 CPUs, i.e. 256 buffer tiles above the 16
active per-CPU slots).

### Part 1: Small Idle Flushes (`1` row/flush & `16` rows/flush — Small-File WAL Amplification)

| rows / flush | Sink | Flushes | µs / flush | M rows/s | WAL B/row | Total WAL B |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | IPC WAL (Buffered) | 512 | 28.2 | 0.0355 | 4,328.0 | 2,215,936 |
| 1 | IPC WAL (SyncData) | 64 | 15,080.9 | 0.0001 | 4,328.0 | 276,992 |
| 1 | Lance 14.0.3 MemWAL | 64 | 400.2 | 0.0025 | 4,552.0 | 291,328 |
| 16 | IPC WAL (Buffered) | 512 | 28.7 | 0.5574 | 294.5 | 2,412,544 |
| 16 | IPC WAL (SyncData) | 64 | 21,747.1 | 0.0007 | 294.5 | 301,568 |
| 16 | Lance 14.0.3 MemWAL | 64 | 394.8 | 0.0405 | 308.5 | 315,904 |

### Part 2: Production Batch Sizes (`1,024` & `16,384` rows/batch, `16T` Emitters: Equal-Capacity Row vs. Column)

| Batch | Assembly | Sink | M rows/s | µs / flush | emit ms | e2e ms | WAL B/row |
| ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 1,024 | Row (`RingweaveSubscriber`) | Null (in-mem ceiling) | 9.71 | 105.0 | 7.7 | 27.0 | 0.0 |
| 1,024 | Column (`SoaTilePool`) | Null (in-mem ceiling) | 38.52 | 26.7 | 6.7 | 6.8 | 0.0 |
| 1,024 | Row (`RingweaveSubscriber`) | IPC WAL (Buffered) | 4.92 | 207.4 | 7.7 | 53.3 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | IPC WAL (Buffered) | 8.06 | 127.1 | 7.0 | 32.5 | 69.6 |
| 1,024 | Row (`RingweaveSubscriber`) | IPC WAL (SyncData) | 0.05 | 22,203.8 | 1,639.2 | 5,706.4 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | IPC WAL (SyncData) | 0.05 | 21,900.8 | 264.5 | 5,584.7 | 69.8 |
| 1,024 | Row (`RingweaveSubscriber`) | Lance 14.0.3 (WAL) | 0.73 | 1,396.3 | 42.2 | 358.9 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | Lance 14.0.3 (WAL) | 1.16 | 885.1 | 10.7 | 225.7 | 70.3 |
| 1,024 | Row (`RingweaveSubscriber`) | Lance 14.0.3 (MemTbl) | 1.74 | 586.6 | 13.9 | 150.7 | 58.6 |
| 1,024 | Column (`SoaTilePool+detach`) | Lance 14.0.3 (MemTbl) | 2.17 | 471.4 | 8.6 | 120.7 | 70.6 |
| 16,384 | Row (`RingweaveSubscriber`) | Null (in-mem ceiling) | 10.96 | 1,450.0 | 29.2 | 47.8 | 0.0 |
| 16,384 | Column (`SoaTilePool`) | Null (in-mem ceiling) | 38.64 | 411.2 | 13.4 | 13.6 | 0.0 |
| 16,384 | Row (`RingweaveSubscriber`) | IPC WAL (Buffered) | 5.64 | 2,816.9 | 53.5 | 93.0 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | IPC WAL (Buffered) | 9.14 | 1,737.5 | 33.0 | 57.3 | 68.7 |
| 16,384 | Row (`RingweaveSubscriber`) | IPC WAL (SyncData) | 0.62 | 25,649.6 | 434.4 | 846.4 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | IPC WAL (SyncData) | 0.56 | 28,393.7 | 413.1 | 937.0 | 68.7 |
| 16,384 | Row (`RingweaveSubscriber`) | Lance 14.0.3 (WAL) | 5.40 | 2,943.1 | 57.2 | 97.1 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | Lance 14.0.3 (WAL) | 10.43 | 1,523.8 | 31.4 | 50.3 | 68.7 |
| 16,384 | Row (`RingweaveSubscriber`) | Lance 14.0.3 (MemTbl) | 4.31 | 3,684.9 | 64.2 | 121.6 | 55.2 |
| 16,384 | Column (`SoaTilePool+detach`) | Lance 14.0.3 (MemTbl) | 4.66 | 3,514.8 | 65.8 | 112.5 | 68.9 |

## Architectural Takeaways

1. **Real `fdatasync` completely dominates collection (`IPC WAL SyncData`)**:
   - Per-flush `fdatasync` costs **15.1–28.4 ms** on local disk, collapsing both
     Row and Column pipelines to **0.05 M rows/s** at `1,024` rows/batch and
     **0.56–0.62 M rows/s** at `16,384` rows/batch (virtual parity).
   - Increasing batch size from `1,024` to `16,384` delivers **~11–12×** more
     durable throughput — far more than any Row vs. Column collection optimization
     when strict per-batch `fdatasync` is required.

2. **Without per-batch `fdatasync`, the 3.5–4.0× in-memory Column lead compresses to 1.6–1.9× on streaming WALs and 1.08–1.25× on retaining MemTables**:
   - In memory (`Null`), zero-copy `SoaTilePool` leads `RingweaveSubscriber` by
     **3.53–3.97×** (`38.52–38.64` vs. `9.71–10.96 M rows/s`).
   - Through streaming WAL serialization that drops each `RecordBatch` immediately
     after write, the gap narrows to **1.62–1.64×** on `IPC WAL (Buffered)`
     (`8.06–9.14` vs. `4.92–5.64 M rows/s`) and **1.59–1.93×** on pure-WAL
     `Lance 14.0.3 (WAL)` (`enable_memtable = false`: `1.16–10.43` vs.
     `0.73–5.40 M rows/s`).
   - Through a retaining `Lance 14.0.3 (MemTbl)` (`enable_memtable = true`) under
     equal bounded pool capacity, mandatory Column buffer detachment compresses
     the lead further to **1.25×** at `1,024` (`2.17` vs. `1.74 M rows/s`) and
     **1.08×** at `16,384` (`4.66` vs. `4.31 M rows/s`).
   - Note on local-disk Lance latency: `ObjectStore::put_if_not_exists` uses
     atomic temp-file publish without calling `fdatasync` per entry, explaining
     its `~395–400 µs` small-flush latency vs. `15.1–21.7 ms` for `SyncData`.

3. **Small-file WAL amplification makes idle flush policy first-order**:
   - Flushing `1` row/entry costs **4,328 B/row** (IPC) / **4,552 B/row** (Lance) —
     **78–82×** larger than the **55.1–55.2 B/row** steady state at `16,384` rows/batch,
     because every entry repeats the 13-column Arrow schema and dictionary metadata.
   - Even `16` rows/flush still incurs **~5.4×** byte amplification (`294.5–308.5 B/row`).

4. **Dictionary encoding makes Row ~20% smaller on disk than prototype Column**:
   - `ArrowProcessor` dictionary-encodes `route` and `user` (`Dictionary(UInt16, Utf8)`),
     producing **55.1–58.6 B/row** vs. prototype `SoaTilePool`'s flat `Utf8`
     `StringArray`s (**68.7–70.6 B/row**).

5. **Zero-Copy `TileGuard` × Retaining `MemTable` Pinning Law**:
   - Gating `SoaTilePool` partial-tile credit rotation on an empty ready queue
     (`needs_credit_rotation()`) completely eliminated the earlier 1-row
     partial-tile storm under tight equal capacity `max_tiles = cpus + 256`
     across Null, IPC Buffered, IPC SyncData (`33` full flushes, `68.7 B/row`),
     and pure-WAL Lance `14.0.3 (WAL)`.
   - However, running tight `max_tiles = cpus + 256` (`272`) directly against
     Lance `14.0.3` with `enable_memtable = true` (`max_memtable_rows = 10_000_000`)
     uncovered a fundamental resource-ownership invariant: `SoaTilePool` builds
     zero-copy Arrow `RecordBatch`es backed by `Buffer::from_custom_allocation(..., Arc<TileGuard>)`,
     so a tile only recycles when all Arrow buffers referencing it drop. Because
     Lance's `ShardWriter::put` retains owned `RecordBatch`es inside its active
     in-memory `MemTable` until MemTable freeze or shutdown, passing raw
     `TileGuard`-backed batches into a live MemTable pins every written tile
     indefinitely — deadlocking `16,384 | Column` (`512` tiles > `272`) after
     exactly `16` WAL entries (`256` pinned tiles + `16` active/pending tiles =
     `272 == max_tiles`).
   - **Rule for bounded zero-copy pools:** A capped `Authoritative` zero-copy
     pool can only remain zero-copy into **non-retaining streaming sinks** (such
     as `IPC WAL` or Lance `enable_memtable = false`, verified by
     `assert_eq!(pool.in_flight_batches(), 0)` before sink teardown). Any
     **long-lived retaining sink** (such as Lance's active `MemTable`) must either
     detach/copy buffers into standalone Arrow allocations before handoff
     (`SoaTilePool+detach` in [`examples/bench.rs`](/experiments/durable-wal-replay/examples/bench.rs),
     also verified at `0` pinned `TileGuard`s before `abort()`) or bound the sink's
     retention strictly below `max_tiles - cpus`. Row (`ArrowProcessor`) never
     hits this hazard because its emitted `RecordBatch`es already own standalone
     Arrow buffers independent of `trace-lease` blocks.

6. **Additional Lance `14.0.3` integration findings**:
   - **Internal `_tombstone` column**: `ShardWriter::put` injects an internal
     `_tombstone: Boolean` column into persisted WAL batches that `WalTailer::read_entry`
     exposes verbatim; `LanceWalReader` zero-copy projects it out so downstream
     decoders see the exact user schema.
   - **MemTable headroom invariant**: `max_memtable_size` must remain strictly
     below `max_unflushed_memtable_bytes` (default `1 GiB`) minus in-memory index
     reservation (`32 KiB` at `max_memtable_rows = 10_000_000`); `examples/bench.rs`
     configures `512 MiB`.

## Reproduction Commands

```sh
# 1. Lint (0 warnings)
cargo clippy --manifest-path experiments/durable-wal-replay/Cargo.toml --all-targets --offline -- -D warnings

# 2. Full unit + multi-process SIGKILL + Epoch 2 + BatchTap isolation suite
cargo test --manifest-path experiments/durable-wal-replay/Cargo.toml --release --offline -- --nocapture

# 3. Full idle-CPU release benchmark (Part 1 small flushes + Part 2 Row vs. Column)
cargo run --manifest-path experiments/durable-wal-replay/Cargo.toml --release --offline --example bench
```
