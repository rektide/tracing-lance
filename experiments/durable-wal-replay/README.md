---
type: ExperimentReport
title: Durable WAL Replay and Storage vs. Collection Benchmarks
description: Real multi-process SIGKILL crash-and-replay proofs (checksummed Arrow IPC WAL and Lance 15.0.0 MemWAL), Epoch 2 checkpoint resume, decoupled BatchTap isolation, and Row vs. Column storage-vs-collection benchmarks.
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
  - resource: agy://9a85d465-1bf0-4320-bee0-4aee9e5764df
    title: Subagent session upgrading durable-wal-replay to Lance 15.0.0 + Arrow 59.3.3, adapting WalTailer dir_id, verifying release SIGKILL/Epoch 2 proofs, and refreshing idle-CPU benchmarks
  - resource: /experiments/durable-wal-replay/src/ipc_wal.rs
    title: Checksummed framed Arrow IPC WAL writer and producer-free checkpoint reader
  - resource: /experiments/durable-wal-replay/src/lance_wal.rs
    title: Real Lance 15.0.0 MemWAL ShardWriter and producer-free WalTailer reader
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
`lance = "=15.0.0"` MemWAL (`ShardWriter` + `WalTailer`,
[`lance_wal.rs`](/experiments/durable-wal-replay/src/lance_wal.rs)) on Arrow
`59.3.3` — plus real multi-process `SIGKILL` crash-and-replay proofs, Epoch 2
checkpoint resumption, decoupled `BatchTap` isolation, and truth-telling storage
vs. collection benchmarks.

## Architecture Overview

1. **Checksummed Framed Arrow IPC WAL ([`src/ipc_wal.rs`](/experiments/durable-wal-replay/src/ipc_wal.rs))**:
   - Appends self-contained 32-byte-framed Arrow IPC stream entries (`magic`,
     `epoch`, `entry_seq`, `payload_len`, `fnv1a64` checksum) with explicit
     `SyncMode::Buffered` (page cache) and `SyncMode::SyncData` (real `fdatasync`).
   - Returns `DurableReceipt` only after write (and `sync_data` when enabled) completes.
   - Independent `IpcWalReader` stops cleanly at any torn/corrupt tail without
     panicking and persists atomic byte-offset checkpoints; Epoch 2 reopen scans
     valid frames, truncates any torn tail cleanly, and bumps `epoch = max_epoch + 1`.

2. **Real Lance `15.0.0` MemWAL ([`src/lance_wal.rs`](/experiments/durable-wal-replay/src/lance_wal.rs))**:
   - Wraps `lance::dataset::mem_wal::ShardWriter` (`durable_write = true`,
     default `dir_id = ""` → `_mem_wal/`) over `ArrowProcessor`'s self-contained
     13-column schema (`Dictionary(UInt16, Utf8)` for callsites, promoted strings,
     and `extra` keys + `ExtraValueTag`).
   - Independent `LanceWalReader` attaches purely via on-disk `file://` URI using
     `WalTailer::new(store, base_path, "", shard_id)` (zero producer state in
     RAM), handles Epoch ≥ 2 fence sentinels, supports entry- and mid-entry-row
     checkpoints, and zero-copy projects out Lance's internal `_tombstone` system
     column so recovered batches match the exact 13-column user schema.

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

All 2 unit tests (`0.03s`) and 4 integration tests (`0.13s`) pass in release mode
with zero `cargo clippy --all-targets --offline -- -D warnings` diagnostics:

| Test | Observed Result |
| :--- | :--- |
| `ipc_wal::tests::ipc_wal_handles_torn_tail_checksum_mismatch_and_epoch2_resume` | PASS (`0.03s` unit suite) |
| `lance_wal::tests::lance_wal_supports_mid_entry_checkpoint_and_multi_epoch_resume` | PASS (`0.03s` unit suite) |
| `ipc_wal_sigkill_mid_burst_recovers_exact_receipt_and_resumes_epoch2` | **Pass 1 (`SIGKILL`, pid 4701):** `recovered_entries=7`, `recovered_rows=104` (`8` Ex5 + `96` burst), `torn_tail_bytes=0`, `ex5=8/8`. **Pass 2 (Epoch 2 resume):** `epoch=2`, `entry_seq=8`, `recovered_entries=1`, `recovered_rows=3`, `req_c=3/3` (`0` dup, `0` skip). |
| `lance_memwal_sigkill_mid_burst_recovers_exact_receipt_and_resumes_epoch2` | **Pass 1 (`SIGKILL`, pid 4700):** `recovered_entries=36`, `recovered_rows=568` (`8` Ex5 + `560` burst), `torn_tail_entries=0`, `ex5=8/8`. **Pass 2 (Epoch 2 resume):** `epoch=2`, `entry_seq=38`, `fence_sentinels=1`, `recovered_entries=1`, `recovered_rows=3`, `req_c=3/3` (`0` dup, `0` skip). |
| `ipc_wal_explicit_torn_tail_recovers_and_truncates_cleanly_on_epoch2` | Deterministically appended 19-byte torn frame recovered cleanly (`torn_tail_bytes=19`, `ex5=8/8`); Epoch 2 truncated tail to exact valid boundary and resumed with `torn_tail_bytes=0`, `3/3` `req_c` rows. |
| `decoupled_batch_tap_isolates_durable_wal_receipts_from_50ms_stalled_optional` | 19 durable IPC WAL batches committed in **1.04 ms** while optional `BatchTap` consumer stalled 50 ms; `320/320` rows intact on disk via independent `IpcWalReader`; optional tap `forwarded=2`, `dropped=18`. |

## Truth-Telling Storage vs. Collection Benchmarks

Measured in release mode on an idle 16-logical-CPU Linux host (`16T` HTTP emitters,
`5 rows/req` = span Open/Enter/Exit/Close + Event; `262,160` rows at batch `1,024`
and `524,320` rows at batch `16,384`) on `lance = "=15.0.0"` + Arrow `59.3.3`.
Part 2 gives both pipelines an **equal authoritative backpressure budget**: Row
`max_blocks = 256` vs. Column `max_tiles = cpus + 256` (`272` on 16 CPUs, i.e.
256 buffer tiles above the 16 active per-CPU slots).

### Part 1: Small Idle Flushes (`1` row/flush & `16` rows/flush — Small-File WAL Amplification)

| rows / flush | Sink | Flushes | µs / flush | M rows/s | WAL B/row | Total WAL B |
| ---: | :--- | ---: | ---: | ---: | ---: | ---: |
| 1 | IPC WAL (Buffered) | 512 | 33.1 | 0.0302 | 4,328.0 | 2,215,936 |
| 1 | IPC WAL (SyncData) | 64 | 3,815.5 | 0.0003 | 4,328.0 | 276,992 |
| 1 | Lance 15.0.0 MemWAL | 64 | 348.9 | 0.0029 | 4,552.0 | 291,328 |
| 16 | IPC WAL (Buffered) | 512 | 27.4 | 0.5845 | 294.5 | 2,412,544 |
| 16 | IPC WAL (SyncData) | 64 | 3,707.8 | 0.0043 | 294.5 | 301,568 |
| 16 | Lance 15.0.0 MemWAL | 64 | 388.8 | 0.0412 | 308.5 | 315,904 |

### Part 2: Production Batch Sizes (`1,024` & `16,384` rows/batch, `16T` Emitters: Equal-Capacity Row vs. Column)

| Batch | Assembly | Sink | M rows/s | µs / flush | emit ms | e2e ms | WAL B/row |
| ---: | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| 1,024 | Row (`RingweaveSubscriber`) | Null (in-mem ceiling) | 9.52 | 107.2 | 9.4 | 27.5 | 0.0 |
| 1,024 | Column (`SoaTilePool`) | Null (in-mem ceiling) | 36.03 | 28.5 | 7.2 | 7.3 | 0.0 |
| 1,024 | Row (`RingweaveSubscriber`) | IPC WAL (Buffered) | 4.52 | 225.5 | 7.9 | 57.9 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | IPC WAL (Buffered) | 8.77 | 116.8 | 4.2 | 29.9 | 69.8 |
| 1,024 | Row (`RingweaveSubscriber`) | IPC WAL (SyncData) | 0.17 | 5,993.4 | 471.4 | 1,540.3 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | IPC WAL (SyncData) | 0.26 | 3,942.1 | 27.4 | 1,009.2 | 69.7 |
| 1,024 | Row (`RingweaveSubscriber`) | Lance 15.0.0 (WAL) | 0.68 | 1,503.3 | 41.6 | 386.3 | 58.3 |
| 1,024 | Column (`SoaTilePool`) | Lance 15.0.0 (WAL) | 1.25 | 820.5 | 37.7 | 209.2 | 70.4 |
| 1,024 | Row (`RingweaveSubscriber`) | Lance 15.0.0 (MemTbl) | 1.27 | 802.7 | 21.1 | 206.3 | 58.6 |
| 1,024 | Column (`SoaTilePool+detach`) | Lance 15.0.0 (MemTbl) | 1.64 | 624.4 | 35.0 | 159.8 | 71.0 |
| 16,384 | Row (`RingweaveSubscriber`) | Null (in-mem ceiling) | 9.94 | 1,598.1 | 30.9 | 52.7 | 0.0 |
| 16,384 | Column (`SoaTilePool`) | Null (in-mem ceiling) | 50.72 | 323.1 | 10.2 | 10.3 | 0.0 |
| 16,384 | Row (`RingweaveSubscriber`) | IPC WAL (Buffered) | 5.22 | 3,043.9 | 55.5 | 100.4 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | IPC WAL (Buffered) | 7.66 | 2,140.3 | 42.9 | 68.5 | 68.8 |
| 16,384 | Row (`RingweaveSubscriber`) | IPC WAL (SyncData) | 1.57 | 10,148.0 | 183.6 | 334.9 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | IPC WAL (SyncData) | 1.80 | 8,813.6 | 131.1 | 290.9 | 68.7 |
| 16,384 | Row (`RingweaveSubscriber`) | Lance 15.0.0 (WAL) | 5.60 | 2,837.5 | 57.2 | 93.6 | 55.1 |
| 16,384 | Column (`SoaTilePool`) | Lance 15.0.0 (WAL) | 12.68 | 1,252.7 | 26.1 | 41.3 | 68.7 |
| 16,384 | Row (`RingweaveSubscriber`) | Lance 15.0.0 (MemTbl) | 5.73 | 2,774.4 | 50.0 | 91.6 | 55.2 |
| 16,384 | Column (`SoaTilePool+detach`) | Lance 15.0.0 (MemTbl) | 7.82 | 2,032.5 | 35.0 | 67.1 | 68.8 |

## Architectural Takeaways

1. **Real `fdatasync` completely dominates collection (`IPC WAL SyncData`)**:
   - Per-flush `fdatasync` costs **3.7–10.1 ms** on an idle local disk (and
     **15.1–28.4 ms** under background I/O), collapsing both Row and Column
     pipelines to **0.17–0.26 M rows/s** at `1,024` rows/batch and
     **1.57–1.80 M rows/s** at `16,384` rows/batch (virtual parity at `1.15×`).
   - Increasing batch size from `1,024` to `16,384` delivers **~7–9×** more
     durable throughput on `SyncData` (and **8–10×** on pure-WAL Lance) — far
     more than any Row vs. Column collection optimization when strict per-batch
     durability is required.

2. **Without per-batch `fdatasync`, the 3.8–5.1× in-memory Column lead compresses to 1.5–2.3× on streaming WALs and 1.29–1.36× on retaining MemTables**:
   - In memory (`Null`), zero-copy `SoaTilePool` leads `RingweaveSubscriber` by
     **3.78–5.10×** (`36.03–50.72` vs. `9.52–9.94 M rows/s`).
   - Through streaming WAL serialization that drops each `RecordBatch` immediately
     after write, the gap narrows to **1.47–1.94×** on `IPC WAL (Buffered)`
     (`7.66–8.77` vs. `4.52–5.22 M rows/s`) and **1.84–2.26×** on pure-WAL
     `Lance 15.0.0 (WAL)` (`enable_memtable = false`: `1.25–12.68` vs.
     `0.68–5.60 M rows/s`).
   - Through a retaining `Lance 15.0.0 (MemTbl)` (`enable_memtable = true`) under
     equal bounded pool capacity, mandatory Column buffer detachment compresses
     the lead further to **1.29×** at `1,024` (`1.64` vs. `1.27 M rows/s`) and
     **1.36×** at `16,384` (`7.82` vs. `5.73 M rows/s`).
   - Note on local-disk Lance latency: `ObjectStore::put_if_not_exists` uses
     atomic temp-file publish without calling `fdatasync` per entry, explaining
     its `~349–389 µs` small-flush latency vs. `3.7–3.8 ms` for `SyncData`.

3. **Small-file WAL amplification makes idle flush policy first-order**:
   - Flushing `1` row/entry costs **4,328 B/row** (IPC) / **4,552 B/row** (Lance) —
     **78–82×** larger than the **55.1–55.2 B/row** steady state at `16,384` rows/batch,
     because every entry repeats the 13-column Arrow schema and dictionary metadata.
   - Even `16` rows/flush still incurs **~5.4×** byte amplification (`294.5–308.5 B/row`).

4. **Dictionary encoding makes Row ~20% smaller on disk than prototype Column**:
   - `ArrowProcessor` dictionary-encodes `route` and `user` (`Dictionary(UInt16, Utf8)`),
     producing **55.1–58.6 B/row** vs. prototype `SoaTilePool`'s flat `Utf8`
     `StringArray`s (**68.7–71.0 B/row**).

5. **Zero-Copy `TileGuard` × Retaining `MemTable` Pinning Law**:
   - Gating `SoaTilePool` partial-tile credit rotation on an empty ready queue
     (`needs_credit_rotation()`) completely eliminated the earlier 1-row
     partial-tile storm under tight equal capacity `max_tiles = cpus + 256`
     across Null, IPC Buffered, IPC SyncData (`33` full flushes, `68.7 B/row`),
     and pure-WAL Lance `15.0.0 (WAL)`.
   - However, running tight `max_tiles = cpus + 256` (`272`) directly against
     Lance `15.0.0` with `enable_memtable = true` (`max_memtable_rows = 10_000_000`)
     exposes a fundamental resource-ownership invariant: `SoaTilePool` builds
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

6. **Lance `14.0.3` → `15.0.0` MemWAL upgrade & integration findings**:
   - **`WalTailer::new` `dir_id` parameter**: Lance `15.0.0` added a scoped
     `dir_id: &str` argument to `WalTailer::new(object_store, base_path, dir_id, shard_id)`
     (paired with `ShardWriterConfig::dir_id`, which defaults to `""` for the
     legacy `_mem_wal/` directory). Passing `""` preserves full compatibility
     with default `ShardWriterConfig::new(shard_id)`.
   - **Internal `_tombstone` column (unchanged)**: `ShardWriter::put` still
     injects an internal `_tombstone: Boolean` column into persisted WAL batches
     that `WalTailer::read_entry` exposes verbatim; `LanceWalReader` continues
     zero-copy projecting it out so downstream decoders see the exact user schema.
   - **MemTable headroom invariant (unchanged + WAL-only reuse)**:
     `max_memtable_size` + index reservation must still fit within
     `max_unflushed_memtable_bytes` (default `1 GiB`) when using the built-in
     backpressure valve (`examples/bench.rs` configures `512 MiB`). In `15.0.0`,
     `max_unflushed_memtable_bytes` is also reused as the WAL-only pending-batch
     queue budget when `enable_memtable = false`, and `ShardWriterConfig` adds
     pluggable `backpressure: Option<Arc<dyn BackpressureController>>`,
     `max_wal_persist_retries` (default `3`), and `frozen_memtable_grace`.
   - **Throughput delta (`15.0.0` + Arrow `59.3.3` vs. `14.0.3` + Arrow `58.4.2`)**:
     On-disk `WAL B/row` is unchanged (`55.1–71.0 B/row`), small-flush latency
     improved slightly (`348.9–388.8 µs` vs. `394.8–400.2 µs`), and at `16,384`
     rows/batch Lance `15.0.0` improved substantially on both pure-WAL Column
     (`12.68` vs. `10.43 M rows/s`, `+22%`) and live MemTable (`5.73` vs.
     `4.31 M rows/s` Row `+33%`; `7.82` vs. `4.66 M rows/s` Column+detach `+68%`).

## Reproduction Commands

```sh
# 1. Lint (0 warnings)
cargo clippy --manifest-path experiments/durable-wal-replay/Cargo.toml --all-targets --offline -- -D warnings

# 2. Full unit + multi-process SIGKILL + Epoch 2 + BatchTap isolation suite
cargo test --manifest-path experiments/durable-wal-replay/Cargo.toml --release --offline -- --nocapture

# 3. Full idle-CPU release benchmark (Part 1 small flushes + Part 2 Row vs. Column)
cargo run --manifest-path experiments/durable-wal-replay/Cargo.toml --release --offline --example bench
```
