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
and `524,320` rows at batch `16,384`).

### Part 1: Small Idle Flushes (`1` row/flush & `16` rows/flush — Small-File WAL Amplification)

| rows / flush | Sink | Flushes | µs / flush | M rows/s | WAL B/row | Total WAL B |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | IPC WAL (Buffered) | 512 | 35.2 | 0.0284 | 4,328.0 | 2,215,936 |
| 1 | IPC WAL (SyncData) | 64 | 20,096.9 | 0.0000 | 4,328.0 | 276,992 |
| 1 | Lance 14.0.3 MemWAL | 64 | 488.1 | 0.0020 | 4,552.0 | 291,328 |
| 16 | IPC WAL (Buffered) | 512 | 28.2 | 0.5680 | 294.5 | 2,412,544 |
| 16 | IPC WAL (SyncData) | 64 | 5,417.5 | 0.0030 | 294.5 | 301,568 |
| 16 | Lance 14.0.3 MemWAL | 64 | 412.8 | 0.0388 | 308.5 | 315,904 |

### Part 2: Production Batch Sizes (`1,024` & `16,384` rows/batch, `16T` Emitters: Row vs. Column)

| Batch | Assembly | Sink | M rows/s | µs / flush | emit ms | e2e ms | WAL B/row |
| ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 1,024 | Row (`RingweaveSubscriber`) | Null (in-mem ceiling) | 10.21 | 99.9 | 7.8 | 25.7 | 0.0 |
| 1,024 | Column (`SoaTilePool`) | Null (in-mem ceiling) | 41.96 | 24.5 | 6.1 | 6.2 | 0.0 |
| 1,024 | Row (`RingweaveSubscriber`) | IPC WAL (Buffered) | 4.60 | 221.7 | 8.3 | 57.0 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | IPC WAL (Buffered) | 7.12 | 143.8 | 6.6 | 36.8 | 69.6 |
| 1,024 | Row (`RingweaveSubscriber`) | IPC WAL (SyncData) | 0.14 | 7,084.1 | 100.4 | 1,820.6 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | IPC WAL (SyncData) | 0.04 | 27,337.0 | 12.2 | 6,998.3 | 69.6 |
| 1,024 | Row (`RingweaveSubscriber`) | Lance 14.0.3 MemWAL | 1.68 | 607.4 | 11.6 | 156.1 | 58.6 |
| 1,024 | Column (`SoaTilePool`) | Lance 14.0.3 MemWAL | 2.72 | 378.9 | 6.7 | 96.2 | 70.7 |
| 16,384 | Row (`RingweaveSubscriber`) | Null (in-mem ceiling) | 12.19 | 1,303.6 | 24.1 | 43.0 | 0.0 |
| 16,384 | Column (`SoaTilePool`) | Null (in-mem ceiling) | 43.29 | 367.0 | 12.0 | 12.1 | 0.0 |
| 16,384 | Row (`RingweaveSubscriber`) | IPC WAL (Buffered) | 4.46 | 3,560.3 | 51.2 | 117.5 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | IPC WAL (Buffered) | 8.11 | 2,020.2 | 12.7 | 64.6 | 68.8 |
| 16,384 | Row (`RingweaveSubscriber`) | IPC WAL (SyncData) | 0.65 | 24,627.8 | 445.6 | 812.7 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | IPC WAL (SyncData) | 0.71 | 23,208.9 | 7.1 | 742.7 | 68.6 |
| 16,384 | Row (`RingweaveSubscriber`) | Lance 14.0.3 MemWAL | 6.43 | 2,471.6 | 45.8 | 81.6 | 55.2 |
| 16,384 | Column (`SoaTilePool`) | Lance 14.0.3 MemWAL | 12.21 | 1,342.3 | 8.5 | 43.0 | 68.8 |

## Architectural Takeaways

1. **Real `fdatasync` completely dominates collection (`IPC WAL SyncData`)**:
   - Per-flush `fdatasync` costs **5.4–27.3 ms** on local disk, collapsing both
     Row and Column pipelines to **0.04–0.14 M rows/s** at `1,024` rows/batch and
     **0.65–0.71 M rows/s** at `16,384` rows/batch.
   - Increasing batch size from `1,024` to `16,384` delivers **5–18×** more durable
     throughput — far more than any Row vs. Column collection optimization when
     strict per-batch `fdatasync` is required.

2. **Without per-batch `fdatasync`, the 3.6–4.1× in-memory Column lead compresses to 1.55–1.90×**:
   - In memory (`Null`), `SoaTilePool` leads `RingweaveSubscriber` by **3.55–4.11×**
     (`41.96–43.29` vs. `10.21–12.19 M rows/s`).
   - Through real WAL serialization, the gap shrinks to **1.55–1.82×** on
     `IPC WAL (Buffered)` (`7.12–8.11` vs. `4.46–4.60 M rows/s`) and
     **1.62–1.90×** on `Lance 14.0.3 MemWAL` (`2.72–12.21` vs. `1.68–6.43 M rows/s`).
   - At `16,384` rows/batch, `Lance 14.0.3 MemWAL` reaches **6.43 M rows/s** (Row)
     and **12.21 M rows/s** (Column) — outperforming single-file `IPC WAL (Buffered)`
     because Lance writes per-entry WAL objects atomically without re-framing into a
     single growing stream (note: on local filesystem, `ObjectStore::put_if_not_exists`
     uses atomic temp-file publish without calling `fdatasync` per entry, explaining
     its `~413–488 µs` small-flush latency vs. `5.4–20.1 ms` for `SyncData`).

3. **Small-file WAL amplification makes idle flush policy first-order**:
   - Flushing `1` row/entry costs **4,328 B/row** (IPC) / **4,552 B/row** (Lance) —
     **78–82×** larger than the **55.1–55.2 B/row** steady state at `16,384` rows/batch,
     because every entry repeats the 13-column Arrow schema and dictionary metadata.
   - Even `16` rows/flush still incurs **~5.4×** byte amplification (`294.5–308.5 B/row`).

4. **Dictionary encoding makes Row ~20% smaller on disk than prototype Column**:
   - `ArrowProcessor` dictionary-encodes `route` and `user` (`Dictionary(UInt16, Utf8)`),
     producing **55.1–58.6 B/row** vs. prototype `SoaTilePool`'s flat `Utf8`
     `StringArray`s (**68.6–70.7 B/row**).

5. **Concrete integration findings from running real durability & crash tests**:
   - **Lance `14.0.3` `_tombstone` column**: `ShardWriter::put` injects an internal
     `_tombstone: Boolean` column into persisted WAL batches that `WalTailer::read_entry`
     exposes verbatim; `LanceWalReader` zero-copy projects it out so downstream
     decoders see the exact user schema.
   - **Lance `14.0.3` MemTable headroom invariant**: `max_memtable_size` must remain
     strictly below `max_unflushed_memtable_bytes` (default `1 GiB`) minus in-memory
     index reservation (`32 KiB` at `max_memtable_rows = 10_000_000`); `examples/bench.rs`
     configures `512 MiB`.
   - **Prototype `SoaTilePool` + grouped WAL backpressure**: In
     `experiments/per-cpu-soa-pipeline`, `SoaTilePool` publishes tiles after 1 row
     whenever `credit_waiters > 0`, which interacts poorly with a multi-tile
     `GroupFlusher` pinning zero-copy `RecordBatch`es when `max_tiles` saturates.
     `examples/bench.rs` guards `GroupFlusher` with a pinned-batch cap (`max_pinned = 64`)
     and sizes `SoaTilePool` with burst headroom; any future graduation of `SoaTilePool`
     should gate credit-waiter partial rotation on `is_ready_queue_empty()`.

## Reproduction Commands

```sh
# 1. Lint (0 warnings)
cargo clippy --manifest-path experiments/durable-wal-replay/Cargo.toml --all-targets --offline -- -D warnings

# 2. Full unit + multi-process SIGKILL + Epoch 2 + BatchTap isolation suite
cargo test --manifest-path experiments/durable-wal-replay/Cargo.toml --release --offline -- --nocapture

# 3. Full idle-CPU release benchmark (Part 1 small flushes + Part 2 Row vs. Column)
cargo run --manifest-path experiments/durable-wal-replay/Cargo.toml --release --offline --example bench
```
