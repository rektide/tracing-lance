---
type: BenchmarkReport
title: "Post-graduation matched-byte mixed-schema benchmark (G8)"
description: "Fresh Row vs. Column throughput, buffer-budget, sink-close, pacing and independent decode measurements across the graduated crates at 94936083."
resource: /design/architecture/bench-graduated0.gemini-4-neon.md
status: observed
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-25 }
sources:
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Commission post-graduation G8 matched-byte mixed-schema benchmark and defect register closure' }
  - { resource: 'agy://dc58d440-1b97-4aa8-8d2c-432d4fd24e73', title: 'Implement bench_graduated.rs, execute sequential release benchmark on graduated crates, and record G8 measurements' }
  - { resource: /crates/lance/examples/bench_graduated.rs, title: 'Graduated matched-byte mixed-schema G8 benchmark harness' }
  - { resource: /crates/lance/src/writer.rs, title: 'Graduated trace-lance LanceWalWriter including put_detached_batch and put_detached_batches' }
  - { resource: /design/architecture/defects.md, title: 'Collector graduation defect register and G8 closure condition' }
  - { resource: /design/architecture/graduation0.gpt63a.md, title: 'G8 benchmark comparability requirements (mixed schema, matched bytes, sink close, independent decode)' }
---

# Post-graduation matched-byte mixed-schema benchmark (G8)

This report closes [G8](defects.md#additional-checks) against the graduated
crates (`trace-capture`, `trace-lease`, `trace-driver`, `trace-arrow`,
`trace-column`, `trace-lance` on Lance `15.0.0`, `trace-clock-rdtsc`,
`trace-cpu-hint`) at commit `94936083`, replacing the pre-graduation comparison
noted in [graduation0.gpt63a.md](graduation0.gpt63a.md#1-column-extract-ownership-leave-policy-replaceable).

## What changed relative to the pre-graduation benchmark

1. **Graduated crates directly**: built in
   [`crates/lance/examples/bench_graduated.rs`](../../crates/lance/examples/bench_graduated.rs)
   (`#![forbid(unsafe_code)]`) with zero dependencies on `experiments/*`.
2. **Mixed-schema workload on every request**: `5` promoted columns
   (`status: u64`, `latency_us: u64`, `ok: bool`, `route: dict/utf8`,
   `user: dict/utf8`) **plus** `3` nonempty typed unknown fields routed to
   `extra` (`region = "us-east"` `Utf8`, `retries = 2_i64` `I64`,
   `trace_tag = "checkout"` `Utf8`) on every request (`5` rows/request:
   `Open`, `Enter`, `Event`, `Exit`, `Close`; `16` threads × `6,554` reqs =
   `524,320` rows/run, `104,864` `Event` rows/run).
3. **Matched `~16 MiB` retained-byte buffer budget**: calibrated from exact
   Row block capacity and runtime-measured `SoaTileData::resident_bytes()` on a
   populated `1,024`-row mixed-schema tile.
4. **Full sink `close()` included in confirmed timing**: every end-to-end
   measurement (`e2e+close ms` and `Confirmed M rows/s`) includes draining the
   collector **and** closing the sink (`LanceWalWriter::close()` or IPC file
   flush/sync/close), rather than stopping before `abort()`.
5. **Independent producer-free decode verification**: every persisted Part B
   run is reopened from disk via a fresh `LanceWalReader` or checksummed IPC
   reader, decoded via `trace_lance::try_decode_batches`, and verified for exact
   row count (`524,320`), exact `Event` count (`104,864`), promoted scalars
   (`status = 200`, `ok = true`), and typed `extra` values (`retries = I64(2)`,
   `region = Str("us-east")`, `trace_tag = Str("checkout")`).

## Host environment and load

Captured immediately before and after the sequential release run on the
16-logical-CPU Linux host:

```text
# Pre-run (vmstat 1 2, 1-second sample)
r=14  b=51  us=61%  sy=13%  id=1%  wa=25%  in=24712  cs=48514

# Post-run (vmstat 1 2, 1-second sample)
r=28  b=52  us=64%  sy=24%  id=1%  wa=11%  in=53951  cs=40996
```

> [!NOTE]
> The host was heavily loaded during execution (`1%` idle CPU, `11%–25%` I/O
> wait, `51–52` blocked tasks). Absolute rates—and especially per-batch
> `fdatasync` latency under `IPC WAL (SyncData)`—reflect contended CPU and
> storage rather than an idle dedicated benchmark host. Paired Row vs. Column
> comparisons ran back-to-back within the same 13-second window under identical
> matched-byte caps.

## Matched ~16 MiB retained-byte budget calibration

| Collector | Unit geometry | Configured cap | Cap (MiB) | Measured peak (MiB) |
|---|---|---:|---:|---:|
| Row (`trace-lease` `Pool`) | `1,024 × 64 B EventSlot<TracingSite>` + `64 KiB` paired `rtrb<u8>` = `131,072 B` (`128.0 KiB/block`) | `128 max_blocks` (`32` initial) | `16.00` | `16.00` (`128/128`) |
| Column (`trace-column` `SoaTilePool`) | Runtime `SoaTileData::resident_bytes()`: `192,836 B` empty; `198,224 B` (`193.6 KiB/tile`) populated at `1,024` mixed rows | `84 max_tiles` (`24` initial, `>= cpus + 16`) | `15.88` | `15.88` (`84/84`) |

Column's `GroupFlusher` caps in-flight zero-copy tile pins at `16` tiles
(`16,384` rows), leaving `52` tiles of headroom above `16` active per-CPU slots
and `16` pinned batches (`84 - 16 - 16 = 52`). Every Column run asserts
`pool.in_flight_batches() == 0` **before** calling sink `close()`, proving that
neither streaming WAL-only nor live `MemTable` (`put_detached_batches`) leaves
tiles pinned.

## Part A: Layer vs. direct subscriber mixed-schema in-memory ceiling

`16T`, `16,384`-row batch, `Authoritative` backpressure, matched `~16 MiB`
buffer cap, Null sink (`524,320` rows/run, `0` drops):

| Assembly | Confirmed M rows/s | emit ms | e2e+close ms | Peak Buffer MiB | Peak Units (alloc/cap) |
|---|---:|---:|---:|---:|---:|
| Row (`TracingLayer` + `Registry`) | `5.26` | `77.0` | `99.6` | `16.00` | `128/128` |
| Row (`RingweaveSubscriber`) | `4.78` | `88.6` | `109.6` | `16.00` | `128/128` |
| Column (`SoaTracingLayer` + `Registry`) | `23.30` | `22.2` | `22.5` | `15.88` | `84/84` |
| Column (`SoaTracingSubscriber`) | `23.32` | `22.2` | `22.5` | `15.88` | `84/84` |

At `16T` unpaced `Authoritative` saturation, both pools hit their `~16 MiB` cap
and throttle emitters to the single consumer thread's conversion ceiling:
`~4.8–5.3 M rows/s` on Row (`ArrowProcessor` spill decode + Arrow builder) vs.
`~23.3 M rows/s` on Column (`SoaTileArrowConverter` zero-copy wrap, **~4.4×–4.9×
faster**). Front-end `Registry` overhead is masked once 16 writers saturate the
single consumer.

## Part B: Streaming vs. retaining and buffered vs. synced sinks

`16T`, `16,384`-row batch, `Authoritative` backpressure, matched `~16 MiB`
buffer cap, `524,320` rows/run (`0` drops), **timing includes full sink
`close()`**, followed by fresh producer-free disk readback +
`try_decode_batches`:

| Assembly | Sink | Confirmed M rows/s | emit ms | e2e+close ms | WAL B/row | Peak Buffer MiB | Decode M rows/s | Independent Decode Check |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Row (`RingweaveSub`) | Null (in-mem ceiling) | `5.15` | `82.5` | `101.8` | `0.0` | `16.00` | n/a | n/a (in-mem) |
| Col (`SoaSub`) | Null (in-mem ceiling) | `20.64` | `25.1` | `25.4` | `0.0` | `15.88` | n/a | n/a (in-mem) |
| Row (`RingweaveSub`) | IPC WAL (`Buffered`) | `3.82` | `105.7` | `137.2` | `62.5` | `16.00` | `1.07` | PASS (`524,320` rows / `104,864` ev) |
| Col (`SoaSub`) | IPC WAL (`Buffered`) | `2.82` | `178.4` | `185.7` | `76.3` | `15.88` | `1.20` | PASS (`524,320` rows / `104,864` ev) |
| Row (`RingweaveSub`) | IPC WAL (`SyncData`) | `0.24` | `1948.4` | `2222.5` | `62.5` | `16.00` | `0.95` | PASS (`524,320` rows / `104,864` ev) |
| Col (`SoaSub`) | IPC WAL (`SyncData`) | `0.50` | `919.1` | `1052.4` | `76.4` | `15.88` | `1.23` | PASS (`524,320` rows / `104,864` ev) |
| Row (`RingweaveSub`) | Lance 15 (`WAL-only`) | `2.63` | `153.0` | `199.5` | `62.5` | `16.00` | `1.16` | PASS (`524,320` rows / `104,864` ev) |
| Col (`SoaSub`) | Lance 15 (`WAL-only`) | `4.25` | `104.3` | `123.4` | `76.5` | `15.88` | `1.28` | PASS (`524,320` rows / `104,864` ev) |
| Row (`RingweaveSub`) | Lance 15 (`MemTable`) | `1.66` | `190.7` | `316.1` | `88.8` | `16.00` | `1.28` | PASS (`524,320` rows / `104,864` ev) |
| Col (`SoaSub+detach`) | Lance 15 (`MemTable`) | `1.41` | `164.4` | `372.0` | `101.6` | `15.88` | `1.15` | PASS (`524,320` rows / `104,864` ev) |

`Decode M rows/s` measures full producer-free readback from disk (reopening a
fresh `LanceWalReader` or IPC file, validating every WAL entry/checksum, and
materializing all `524,320` typed `NormalizedObservation`s via
`try_decode_batches`).

## Part C: Paced vs. unpaced emitters (`Observability` mode)

`16T`, `16,384`-row batch, `Observability` (non-blocking shed on saturation),
matched `~16 MiB` buffer cap, feeding streaming Lance `15.0.0` WAL-only
(`enable_memtable = false`), `524,320` offered rows/run, with post-close
`LanceWalReader` replay confirming zero silent loss of admitted rows:

| Workload | Assembly | Admitted / Dropped | Drop % | Confirmed M rows/s | Peak Buffer MiB | Replay Check |
|---|---|---:|---:|---:|---:|---|
| Unpaced tight burst | Row (`RingweaveSub`) | `161,959 / 362,361` | `69.11%` | `2.73` | `16.00` | PASS (exact) |
| Unpaced tight burst | Col (`SoaSub`) | `254,091 / 270,229` | `51.54%` | `5.87` | `15.88` | PASS (exact) |
| Paced (`50 µs` / `10` reqs) | Row (`RingweaveSub`) | `352,221 / 172,099` | `32.82%` | `2.37` | `16.00` | PASS (exact) |
| Paced (`50 µs` / `10` reqs) | Col (`SoaSub`) | `514,983 / 9,337` | `1.78%` | `3.97` | `15.88` | PASS (exact) |

## Architectural conclusions

1. **In-memory mixed-schema lead holds at matched bytes**: Even with `3`
   nonempty typed `extra` fields on every request and an exact `~16 MiB` buffer
   cap (`84` Column tiles vs. `128` Row blocks), Column reaches
   `20.6–23.3 M rows/s` vs. Row's `4.8–5.3 M rows/s` (`~4.0×–4.5×`), because
   Column avoids the intermediate `EventSlot` + spill encode/decode copy.
2. **Streaming Lance 15 WAL-only is the fast durable path**: Column streaming
   WAL-only confirms `4.25 M rows/s` end-to-end including `close()` vs. Row's
   `2.63 M rows/s` (`1.62×` faster), even though Column writes `22%` more bytes
   per row (`76.5` vs. `62.5 B/row`) because promoted `route` and `user` are
   stored as flat `Utf8` rather than Row's `Dictionary(UInt16, Utf8)`.
3. **Timing full sink `close()` exposes the real cost of live `MemTable`
   retention**: With `enable_memtable = true`, `LanceWalWriter::close()` spends
   `125 ms` (Row) to `208 ms` (Column) flushing/closing MemTable state and adds
   `~25 B/row` under `_mem_wal`. Including `close()`, streaming `WAL-only` is
   `3.0×` faster on Column (`4.25` vs. `1.41 M rows/s`) and `1.58×` faster on
   Row (`2.63` vs. `1.66 M rows/s`). Detaching Column batches via
   `put_detached_batches` prevents capped-pool deadlock (`0` pinned tiles before
   `close()`), at the expected deep-copy cost.
4. **Buffered vs. synced durability is storage-dominated**: Adding per-entry
   `fdatasync` (`IPC WAL SyncData`) cuts confirmed throughput by `5.6×–16×`
   (`0.24–0.50 M rows/s`, dominated by 32 disk syncs under `11%–25%` host I/O
   wait), completely swamping collector layout differences.
5. **Paced `Observability` traffic rewards streaming drain speed**: Under
   `50 µs / 10 reqs` synthetic application pacing at `~16 MiB`, Column's higher
   streaming Lance WAL drain rate reduces shedding from `32.82%` (Row) to
   `1.78%` (Column), with `100%` of admitted rows independently verified on
   disk.

## Reproduction

```sh
vmstat 1 2
cargo clippy --manifest-path crates/lance/Cargo.toml --all-targets --locked --offline -- -D warnings
cargo test --manifest-path crates/lance/Cargo.toml --release --locked --offline
cargo run --manifest-path crates/lance/Cargo.toml --release --locked --offline --example bench_graduated
```
