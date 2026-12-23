---
type: ExperimentReport
title: "Shared Recording Exercise — Row vs. Column Scorecard (Post Row & Column Fixes)"
description: "Falsifiable, schema-neutral recording harness comparing Row (crates/*) and Column (per-cpu-soa-pipeline) embedded assemblies across four adversarial ordinary-tracing workloads, including Before vs. After verification of both Row and Column fix series."
resource: /experiments/shared-recording-exercise/README.md
status: observed
generated: { by: 'model:google/antigravity', at: 2026-12-23 }
updated: 2026-12-23
sources:
  - { resource: 'agy://54f93c04-a053-43e1-8751-ed7f398a7859', title: 'Built the shared-recording-exercise crate, common verification model, 4 adversarial exercises, release tests, and baseline scorecard' }
  - { resource: 'agy://369c01b8-b469-4d60-b78a-a0b75f00fbe2', title: 'Row Step 4 verification: added Ex3b uncapped mode + segment reuse, updated Ex3c decoded status assertion, added Ex4b max_batch_age=10ms idle-flush check, and recorded Row Before vs. After scorecard' }
  - { resource: 'agy://c16983fa-3651-4183-bec4-68e857fbc1db', title: 'Column Step 4 verification: updated Ex1b exact 4096-slot lazy-slot check, added Ex2 & Ex3b Column uncapped controls, updated Ex3c lossless extra fidelity check, added Ex4a trigger_pool_sweep, Ex4b max_tile_age=10ms, and Ex4d write-headroom controls, and recorded Column Before vs. After scorecard' }
  - { resource: 'agy://8c333901-97fc-43ba-9e87-efb3936ba3c7', title: 'Ex2 decoupled optional consumer Step 4 verification: added Ex2-Row-Tap1 (NonBlockingTap), Ex2-Row-Tap2 (ArrowProcessor + BatchTap), and Ex2-Column-Tap2 (Capped(4) + headroom_batch_tap for Auth/Obs) controls, tests, and Before vs. After scorecard' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Specification of the 4 shared adversarial recording comparisons' }
  - { resource: /design/architecture/quiet-lane0.gpt63a.md, title: 'Two-CPU quiet-lane parent visibility, lone-error, and write-headroom controls' }
  - { resource: /crates/lease/src/lib.rs, title: 'Row pool segmented directory (Config::with_uncapped_blocks, MAX_POOL_BLOCKS = 2^24 - 1), FanOut, and credit backpressure' }
  - { resource: /crates/lease/src/tap.rs, title: 'Row Seam #1 NonBlockingTap decoupled bounded optional consumer with buffer recycling and TapStatsSnapshot' }
  - { resource: /crates/arrow/src/lib.rs, title: 'Row ArrowProcessor known-key mismatch decoding, extra fallback, and opt-in max_batch_age on_idle flushing' }
  - { resource: /crates/arrow/src/tap.rs, title: 'Seam #2 BatchTap / wrap_batch_tap zero-copy Arc<RecordBatch> optional consumer tap with headroom gating' }
  - { resource: /crates/driver/src/lib.rs, title: 'DriverHandle ParkedWake on_idle dispatch' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: 'Column per-CPU SoaTilePool with lazy CPU slots, exact CapacityMode::Capped / Uncapped, rotate_aged_tiles, take_quiet_partial_tiles, and headroom_batch_tap' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: 'Column lossless typed-field mismatch routing into extra JSON' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/flight_recorder.rs, title: 'Column SoaFlightRecorder with opt-in with_trigger_pool_sweep, with_max_tile_age, with_write_headroom, and spawn' }
---

# Shared Recording Exercise — Row vs. Column Scorecard

An honest, falsifiable recording harness (`#![deny(unsafe_code)]`, offline-only)
running the **exact same ordinary `tracing` workloads and strict completeness
checks** against both embedded assemblies:

1. **Row Assembly**: workspace [`crates/{lease,event,capture,arrow,driver}`](../../Cargo.toml)
2. **Column Assembly**: [`experiments/per-cpu-soa-pipeline`](../per-cpu-soa-pipeline/README.md)

No shared internal batch type is forced. Each assembly emits its native Arrow
`RecordBatch`es, which [`src/model.rs`](src/model.rs) decodes into
`NormalizedObservation` with strict `TypedValue` discrimination (`U64`, `I64`,
`F64`, `Bool`, `Str`) and verifies via `CompletenessReport`.

## Row Assembly Before vs. After (Steps 1–3 Impact)

All existing capped and default controls remain intact with **zero regressions**
on bounded capacity (`Ex1a/b/c`, `Ex2`, `Ex3a`, `Ex3b` capped `max=1024`,
`Ex4a`, `Ex4b` default `max_batch_age=None`, `Ex4c`). Three Row cells improved
from Steps 1–3 (`93dffbfb`, `142c161c`, `369d3c07`):

| Exercise / Cell | Before (Baseline `8dd82085`) | After (Row Steps 1–3 `369d3c07` + `fe8d2419`) | Standing |
|---|---|---|---|
| **Ex3b** Row >1,024-block backlog (20,000 rows + spill, reader stopped) | **FAIL** (`MAX_POOL_BLOCKS=1024` hard assert; `>1024` panicked; `16384/20000`, `3616` drops) | Bounded control `max=1024` still enforces cap cleanly (`16384/20000`, `3616` drops, `1` seg, `>1024` no longer panics); **`Config::with_uncapped_blocks()`**: **PASS** (`20000/20000`, `0` drops, `1250` blocks / `2` segs / `2500 KiB`, wave-2 segment reuse `true`) | **Fixed (opt-in uncapped) + capped default verified** |
| **Ex3c** Row `status = -3_i64` under mismatched `status: u64` schema | Corrupted raw two's-complement bits in `extra`: `Str("18446744073709551613")` | Properly decoded signed value in `extra`: `Str("-3")` (still `2` strict-type mismatches because `extra` is untyped `Utf8`; `i64` schema still **PASS** `0` mismatches) | **Bit-cast bug fixed; strict-type distinction preserved** |
| **Ex4b** Row lone `ERROR` Arrow visibility without explicit `flush()` (50 ms window) | Transport **PASS** (`~7 us`); `ArrowProcessor[64]` **FAIL** (waited for `on_flush()`) | Default `max_batch_age=None` unchanged (Transport **PASS** `11 us`, Arrow[64] waits for `on_flush`); **Opt-in `max_batch_age=10ms`** via `DriverHandle` / `on_idle()`: **PASS** (`1`-row Arrow `RecordBatch` materialized automatically in `10.3 ms` with zero `flush()`) | **Fixed (opt-in `max_batch_age`) + default verified** |

## Column Assembly Before vs. After (Commits `749040e1`, `1719a76f`, `d29a2ab0`)

All existing Row checks and Column default/capped controls remain intact with
**zero regressions**. Seven Column cells improved across the three Column fix
commits:

| Exercise / Cell | Before (`fe8d2419`) | After (`749040e1`, `1719a76f`, `d29a2ab0` + Step 4) | Standing |
|---|---|---|---|
| **Ex1a / Ex1b** `4,080` burst into `4,096` slots, reader stopped | `max_tiles` silently clamped to `P+2 = 6` (`6,144` slots); 1 pinned CPU **FAIL** (`3072/4080`, `1008` drops; 3 idle CPU slots stranded empty tiles) | Exact `Capped(4)` (`4,096` slots); lazy per-CPU slots strand `0` idle tiles -> **PASS** on BOTH 4 CPUs spread AND 1 pinned CPU (`4080/4080`, `0` drops, `0` idle tiles stranded) | **Fixed (exact cap + lazy CPU slots)** |
| **Ex2** `4` pinned Arrow `ArrayRef`s (`50 ms` hold, `759 KiB` pinned / `22.9x` amplification) | `Capped(4)` only: exhausted pool -> `52.2 ms` Auth stall / `2,048` Obs drops (`0` required rows during hold) | `Capped(4)` control preserved (`51.9 ms` Auth stall / `2,048` Obs drops, `22.9x` amplification honestly reported); **opt-in `new_uncapped`**: **PASS** (`2,048` required rows during hold, `0.01 ms` worst emit, `0` drops, `6` pool tiles peak, all recycled on release) | **Mitigated (opt-in uncapped) + capped control preserved** |
| **Ex3b** `20,000` rows + spill, reader stopped | Required finite upfront `max_tiles` (`max=2048` pre-sized `Vec`) | Bounded `max=2048` control preserved (`20000/20000`, `0` drops, `20` tiles); **opt-in `new_uncapped(4, 2)`** (zero upfront `max_tiles`): **PASS** (`20000/20000`, `0` drops, `20` tiles / `3708 KiB`, wave-2 reuse `Some(true)`) | **Fixed (opt-in uncapped + wave-2 reuse)** |
| **Ex3c** Typed value fidelity (`status = -3_i64`, `custom_neg = -99_i64`) | **FAIL** (`1` mismatch: `status = -3_i64` irreversibly clamped to `U64(0)`) | **PASS** (`0` mismatches: typed `UInt64` `status` column stays `NULL`, exact `I64(-3)` and `I64(-99)` preserved losslessly in `extra` JSON) | **Fixed (zero lossy coercion)** |
| **Ex4a** Two-CPU `quiet-lane0` migration (triggered flight recorder) | **FAIL** without manual flush (`3072` exported, parent `Open` missing, `1` broken link); needed flush-on-move control | Default control preserved (`FAIL`, `1` broken link) + flush-on-move control preserved; **opt-in `with_trigger_pool_sweep(pool)`**: **PASS** (`0` manual flushes, `3074` exported, parent `Open` present, `0` broken links) | **Fixed (opt-in trigger sweep) + defaults preserved** |
| **Ex4b** Lone `ERROR` visibility without explicit `flush_all()` (`50 ms` window) | **FAIL** (invisible at transport and Arrow layers until `flush_all()`) | Default control preserved (invisible until `flush_all()`); **opt-in `SoaFlightRecorder::with_max_tile_age(10ms).spawn()`**: **PASS** (`1`-row Arrow `RecordBatch` materialized automatically in `10.2 ms` with zero `flush_all()` and no duplicate on shutdown) | **Fixed (opt-in `max_tile_age`) + default preserved** |
| **Ex4d** `quiet-lane0` Control #3 (`1` CPU slot, `Capped(3)`, `pre_window = 8`) | Unprotected (`window` pinned all `3` tiles -> `3072/3073` ingested, `1` drop, `0` triggers, trailing `ERROR` lost) | Default control reproduces starvation (`1` drop, `0` triggers); **opt-in `with_write_headroom(pool, 1)`**: **PASS** (`effective_pre_window = 2`, `3073/3073` ingested, `0` drops, `1` trigger, `1` eviction, `2049` rows + trailing `ERROR` exported, all recycled) | **Fixed (opt-in write headroom) + default verified** |

## Ex2 Decoupled Optional Consumer Before vs. After (Commits `bfd6fedb`, `4cf6cc2c`, `eb993888`)

All existing synchronous `FanOut`, capped unbounded-pin, and uncapped Ex2
controls remain intact with **zero regressions**. Adding the two decoupled tap
seams (`NonBlockingTap` in `crates/lease`, `BatchTap` / `wrap_batch_tap` in
`crates/arrow`, and `headroom_batch_tap` in `experiments/per-cpu-soa-pipeline`)
isolates required recording from a **50 ms stalled optional consumer** on both
assemblies — including tightly bounded `Capped(4)` Column pools:

| Ex2 Control / Seam | Before (Synchronous / Unguarded) | After (Decoupled Tap, 50 ms Stall) | Standing |
|---|---|---|---|
| **Ex2-Row-Tap1** — Row + `NonBlockingTap` (Seam #1, `crates/lease`, `cap=2`) | `FanOut<Required, SlowOpt>`: `0` required rows during stall, `50.16 ms` worst emit delay (blocks required + backpressures emitter) | **PASS**: `1,984` required rows during stall, `0.04 ms` worst emit, `0` required drops, `0 B` pinned (`8/8` blocks free while stalled), opt `fwd=91 r (2 b)` / `drop=1,957 r (40 b)`, `hi=2` | **Fixed (Seam #1 non-blocking tap) + `FanOut` control preserved** |
| **Ex2-Row-Tap2** — Row + `ArrowProcessor` + `wrap_batch_tap` (Seam #2, `crates/arrow`, `cap=2`) | Same `FanOut` coupling (`0` required rows during stall, `50.16 ms` worst emit) | **PASS**: `31` batches / `1,984` required rows during stall, `0.05 ms` worst emit, `0` required drops, `0 B` transport ring pinned (`8/8` blocks free while stalled), opt `fwd=2/32 b (128 r)` / `drop=30 b (1,920 r)`, `hi=2` | **Fixed (Seam #2 zero-copy `Arc<RecordBatch>` tap)** |
| **Ex2-Column-Tap2** — Column `Capped(4)` + `headroom_batch_tap` (`Authoritative`, `cap=4`, `headroom=2`) | Unguarded `4` pinned `ArrayRef`s exhausted `Capped(4)`: `0` required rows during hold, `52.51 ms` emitter stall | **PASS**: `5,120` required rows during stall, `0.75 ms` worst emit (`<< 50 ms`), `0` drops, `headroom_drops=4` (`fwd=2/6 b`), `4/4` tiles recycled after `join()` | **Fixed in bounded `Capped(4)` (Seam #2 + write headroom)** |
| **Ex2-Column-Tap2** — Column `Capped(4)` + `headroom_batch_tap` (`Observability`, `cap=4`, `headroom=2`) | Unguarded `4` pinned `ArrayRef`s exhausted `Capped(4)`: `0` required rows during hold, **`2,048` drops**, completeness **FAIL** | **PASS**: `5,120` required rows during stall, `1.13 ms` worst emit (`<< 50 ms`), **`0` drops**, `headroom_drops=4` (`fwd=2/6 b`), `4/4` tiles recycled after `join()` | **Fixed in bounded `Capped(4)` (zero drops, zero unbounded growth)** |

## Current Scorecard (Release Run)

Observed on Linux x86-64 (Ex1 spread `[0, 1, 2, 3]`, Ex4 migration
`CPU 1 <-> CPU 0`) via
`cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline --example scorecard`:

| Exercise / Contract | Row Assembly (`crates/*`) | Column Assembly (`per-cpu-soa-pipeline`) |
|---|---|---|
| **Ex1a** 4,080-row burst, 4 CPUs spread, reader stopped | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops; actual `4096` slots) |
| **Ex1b** 4,080-row burst, 1 pinned CPU, reader stopped | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops; actual `4096` slots, `0` idle tiles stranded) |
| **Ex1c** Eventual delivery with active reader (`Authoritative`) | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops) |
| **Ex2** Slow optional export / pinned `ArrayRef` (50 ms) | `FanOut` **BLOCKS** (`0` rows, `50.2 ms`); **`NonBlockingTap` (Seam #1)**: PASS (`1984` rows during stall, `0.04 ms`, `0` drops, opt `fwd=91/drop=1957`); **`BatchTap` (Seam #2)**: PASS (`31` batches / `1984` rows during stall, `0.05 ms`, `0 B` pinned, opt `fwd=2/drop=30`) | `Capped(4)` unguarded: `1` pinned `ArrayRef` pins `185 KiB` (progress `5120`); `4` pinned exhaust pool (`52.5 ms` Auth / `2048` Obs drops); Uncapped: PASS (`2048` rows, `0.01 ms`); **`Capped(4)` + `headroom_batch_tap(2)`**: Auth PASS (`5120` rows during stall, `0.75 ms`, `0` drops, `headroom_drops=4`, `4/4` recycled) / Obs PASS (`5120` rows during stall, `1.13 ms`, `0` drops, `headroom_drops=4`, `4/4` recycled) |
| **Ex3a** Stalled required consumer (30 ms, capped `Authoritative`) | PASS (blocked `30.4 ms`, `1024/1024`, `0` drops) | PASS (blocked `32.1 ms`, `4096/4096`, `0` drops) |
| **Ex3b** >1,024-block backlog stress (20,000 rows + spill, reader stopped) | Capped `max=1024`: FAIL (`16384/20000`, `3616` drops); Uncapped: PASS (`20000/20000`, `0` drops, `1250` blocks / `2` segs, wave2 reuse=`Some(true)`) | Capped `max=2048`: PASS (`20000/20000`, `0` drops, `20` tiles); Uncapped `new_uncapped(4, 2)`: PASS (`20000/20000`, `0` drops, `20` tiles / `3708 KiB`, wave2 reuse=`Some(true)`) |
| **Ex3c** Strict typed value fidelity (`status = -3_i64`, `custom_neg = -99_i64`) | PASS w/ `i64` schema (`0` mismatches); FAIL w/ `status:u64` schema (`2` mismatches; decoded `status=Some(Str("-3"))` in `extra`) | PASS (`0` mismatches; typed `status` NULL=`Some(true)`, `status=Some(I64(-3))` & `custom_neg=Some(I64(-99))` lossless in `extra`) |
| **Ex4a** Two-CPU quiet-lane migration (complete recording) | PASS (`3074/3074`, `open=true`, `err=true`, `close=true`, `broken=0`) | PASS (`3074/3074`, `open=true`, `err=true`, `close=true`, `broken=0`) |
| **Ex4a** Two-CPU quiet-lane migration (triggered flight recorder) | PASS (exported `3072`, error parent `found=true`, `broken=0`) | Default: FAIL (exported `3072`, parent `found=false`, `broken=1`); Flush-on-move: PASS; Opt-in `trigger_pool_sweep`: PASS (`0` manual flushes, exported `3074`, parent `found=true`, `broken=0`) |
| **Ex4b** Lone `ERROR` visibility without explicit flush (50 ms window) | Default (`max_batch_age=None`): Transport PASS (`Some(5) us`), Arrow[64] FAIL; Opt-in (`max_batch_age=10ms`): Arrow[64] PASS (`Some(10306) us`, `1` row) | Default (no `max_tile_age`): FAIL; Opt-in (`max_tile_age=10ms`): PASS (`Some(10151) us`, `1` row) |
| **Ex4d** `quiet-lane0` Control #3 (`Capped(3)`, `pre_window=8`) | N/A (Row `EventSlot` flight recorder copies out of pool) | Default: FAIL (`3072/3073` ingested, `1` drop, `0` trigger, `ERROR=false`); Opt-in `with_write_headroom(pool, 1)`: PASS (`3073/3073` ingested, `0` drops, `1` trigger, `ERROR=true`) |
| **Ex4c** Forced gap check (drop middle row & drop `Open`) | PASS (mid `complete=false`, `missing=1`; open `broken=2`) | PASS (mid `complete=false`, `missing=1`; open `broken=2`) |

## Detailed Measurements & Exposed Gaps

### Exercise 1 — 4,080-Row Burst into 4,096 Slots

| Assembly | Placement | Requested (Actual) Slots | First-Attempt Admitted | Stopped Drops | Stopped Verdict | Eventual (`Authoritative`) |
|---|---|---|---:|---:|---|---|
| Row (`64x64`) | 4 CPUs spread | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Row (`64x64`) | 1 CPU | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Column (`4x1024`) | 4 CPUs spread | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Column (`4x1024`) | 1 CPU | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |

- **Verified (Column):** `SoaTilePool::new(4, 4, 4, ...)` now respects exact
  `CapacityMode::Capped(4)` (`4,096` slots, no silent bump to `P + 2 = 6`) and
  starts all `P` per-CPU slots lazily empty (`None`). Idle CPUs strand `0`
  tiles, so single-CPU bursts use all `4` tiles and admit `4,080/4,080` with
  `0` drops.
- **Row behavior:** `trace-lease`'s shared free-block directory lends blocks on
  demand without pre-stranding per idle CPU, admitting `4,080/4,080` in both
  spread and single-CPU runs.

### Exercise 2 — Slow Optional Export / Pinned Arrow `ArrayRef` (50 ms)

| Case | Policy | Pinned Pool Bytes | Logical `ArrayRef` Bytes | Required Progress During Stall | Worst Emitter Delay (ms) | Drops | Complete |
|---|---|---:|---:|---:|---:|---:|---|
| Row `FanOut<Required, SlowOpt>` + held `ArrayRef` | Authoritative | `0 B` (`8/8` blocks free while held) | — | `0` rows | `50.16` | `0` | PASS |
| Column (`1 ArrayRef` pinned / `4` tiles) | Authoritative | `189824 B` (`1` opt / `1` peak in-flight, `4` pool tiles) | `8288 B` | `5120` rows | `3.88` | `0` | PASS (`recycled=true`) |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Authoritative | `759296 B` (`4` opt / `4` peak in-flight, `4` pool tiles) | `33152 B` | `0` rows | `52.51` | `0` | PASS (`recycled=true`) |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Observability | `759296 B` (`4` opt / `4` peak in-flight, `4` pool tiles) | `33152 B` | `0` rows | `0.01` | `2048` | FAIL (`recycled=true`) |
| Column (`4 ArrayRef`s pinned / uncapped mode) | Observability (uncapped) | `759296 B` (`4` opt / `4` peak in-flight, `6` pool tiles) | `33152 B` | `2048` rows | `0.01` | `0` | PASS (`recycled=true`) |

#### Ex2 Decoupled Optional Consumer Controls (50 ms Stalled Optional Consumer)

| Control | Policy | Required Progress During Stall | Worst Emitter Delay (ms) | Required Drops | Transport Pinning / Recycling | Optional Tap Accounting | Complete |
|---|---|---:|---:|---:|---|---|---|
| **Ex2-Row-Tap1** (`NonBlockingTap`, `cap=2`) | Authoritative | `1984` rows | `0.04` | `0` | `0 B` (`8/8` blocks free while stalled) | `fwd=91` rows (`2 b`) / `drop=1957` rows (`40 b`), `hi=2` | PASS |
| **Ex2-Row-Tap2** (`ArrowProcessor` + `wrap_batch_tap`, `cap=2`) | Authoritative | `31` batches / `1984` rows | `0.05` | `0` | `0 B` (`8/8` blocks free while stalled) | `fwd=2/32 b` (`128 r`) / `drop=30 b` (`1920 r`), `hi=2` | PASS |
| **Ex2-Column-Tap2** (`Capped(4)` + `headroom_batch_tap`, `cap=4`, `headroom=2`) | Authoritative | `5120` rows | `0.75` | `0` | `4/4` tiles recycled after join (`recycled=true`) | `fwd=2/6 b` (`2048 r`) / `drop=4 b` (`headroom=4`), `hi=2` | PASS |
| **Ex2-Column-Tap2** (`Capped(4)` + `headroom_batch_tap`, `cap=4`, `headroom=2`) | Observability | `5120` rows | `1.13` | `0` | `4/4` tiles recycled after join (`recycled=true`) | `fwd=2/6 b` (`2048 r`) / `drop=4 b` (`headroom=4`), `hi=2` | PASS |

- **Decoupled Row seams (`NonBlockingTap` & `BatchTap`):** Synchronous `FanOut`
  still reproduces the `50.16 ms` stall (`0` required rows during stall).
  Replacing `FanOut` with Seam #1 `non_blocking_tap(required, 2)` or Seam #2
  `wrap_batch_tap(required_sink, tap_tx)` keeps required recording running at
  full speed (`1,984` rows / `31` batches completed during the `50 ms` stall,
  `0.04–0.05 ms` worst emit, `0` required drops, `0 B` of transport ring pinned
  with `8/8` blocks free while stalled) with exact `forwarded + dropped`
  accounting on the optional consumer.
- **Decoupled Column seam (`headroom_batch_tap`):** Unguarded zero-copy
  `Arc<TileGuard>` pinning still pins `189,824 B` per held `8,288 B`
  `UInt64Array` (`22.9x` amplification) and exhausts `Capped(4)` (`52.51 ms`
  Auth stall / `2,048` Obs drops). Wiring `headroom_batch_tap(pool, 2, ...)`
  with `batch_tap(4)` sheds optional batches before cloning `Arc<RecordBatch>`
  whenever fewer than `2` writable tiles remain (`headroom_drops=4`), keeping
  both `Authoritative` (`0.75 ms`) and `Observability` (`1.13 ms`) lossless
  (`5,120` required rows during the `50 ms` stall, `0` drops) inside `Capped(4)`
  with full `4/4` tile recycling after `join()`.

### Exercise 3 — Stalled Required Consumer & Strict Typed Value Fidelity

#### 3a & 3b — Backpressure and Growth Beyond 1,024 Blocks

| Sub-case | Assembly | Peak Units | Peak Bytes | Observed / Emitted | Drops | Recycled All | Verdict |
|---|---|---:|---:|---:|---:|---|---|
| 3a Capped (30 ms stall) | Row (`4x64` fixed) | `4` blocks | — | `1024/1024` (`30.4 ms`) | `0` | yes | PASS |
| 3a Capped (30 ms stall) | Column (`3x1024` fixed) | `3` tiles | — | `4096/4096` (`32.1 ms`) | `0` | yes | PASS |
| 3b Bounded control (+spill) | Row (capped `max=1024`, `depth=16`) | `1024` blocks (`1` seg) | `2048 KiB` | `16384/20000` | `3616` | true | FAIL |
| 3b Uncapped stress (+spill) | Row (uncapped mode, `depth=16`) | `1250` blocks (`2` segs) | `2500 KiB` | `20000/20000` | `0` | true (wave2 reuse=`Some(true)`) | PASS |
| 3b Bounded control (+spill) | Column (capped `max=2048`, `1024`-row tiles) | `20` tiles | `3707 KiB` | `20000/20000` | `0` | true | PASS |
| 3b Uncapped stress (+spill) | Column (`new_uncapped(4, 2)`, `1024`-row tiles) | `20` tiles | `3708 KiB` | `20000/20000` | `0` | true (wave2 reuse=`Some(true)`) | PASS |

- **Verified (3b — Row):** `trace-lease`'s segmented directory raises
  `MAX_POOL_BLOCKS` to `2^24 - 1` (`16,777,215`). Bounded configs (`max=1024`)
  still enforce their configured cap cleanly (`16,384/20,000`, `3,616` drops,
  `1` segment), while opt-in `Config::with_uncapped_blocks()` absorbs all
  `20,000/20,000` rows + exact spill bytes across `1,250` blocks (`2` directory
  segments, `2,500 KiB`) with `0` drops, recycles all blocks after drain, and
  reuses both segments on a second 20,000-row wave with zero additional growth.
- **Verified (3b — Column):** Both the bounded `Capped(2048)` control and the
  new opt-in `SoaTilePool::new_uncapped(4, 2, Observability)` (starting from
  just `2` initial tiles with zero upfront `max_tiles`) absorb all
  `20,000/20,000` rows + spill strings across `20` tiles (`3,708 KiB`) with `0`
  drops, recycle every tile after drain, and reuse all `20` tiles on Wave 2
  with zero additional allocations (`wave2 reuse = Some(true)`).

#### 3c — Typed Value Fidelity

On `tracing::info!(status = -3_i64, latency_us = 42_u64, ok = true, custom_neg = -99_i64, route = "/checkout")`:

- **Column (`SoaTracingSubscriber`):** **PASS (`0` mismatches)** — negative
  `status = -3_i64` no longer clamps to `U64(0)`; the typed `UInt64` `status`
  column stays `NULL` (`typed_status_col_null = Some(true)`) while `extra` JSON
  preserves exact `TypedValue::I64(-3)` alongside `custom_neg = I64(-99)`.
- **Row (`ArrowProcessor` with `status: u64` schema):** **FAIL (`2` mismatches)** —
  `row 0 field custom_neg: expected I64(-99), got Str("-99")` and
  `row 0 field status: expected I64(-3), got Str("-3")`. Row Step 2 fixed the
  old raw-bits `Str("18446744073709551613")` corruption; both values are
  accurately decoded, while untyped `Utf8` `extra` still differs from strict
  typed `I64`.
- **Row (`ArrowProcessor` with `i64`-typed schema):** **PASS (`0` mismatches)** —
  confirms `trace-capture`'s `EventSlot` preserves `ScalarTag::I64` losslessly
  at capture time so consumer schema choice remains reversible.

### Exercise 4 — Two-CPU Quiet-Lane Migration, Lone `ERROR`, Headroom, and Forced Gap

#### 4a — Two-CPU Quiet-Lane Migration

| Assembly | Mode | Batch/Tile Sizes | Ingested | Exported | Open / Err / Close | Error Parent Found | Broken Links |
|---|---|---|---:|---:|---|---|---:|
| Row | Complete recording | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `true / true / true` | `true` | `0` |
| Row | Triggered flight recorder | `[1024, 1024, 1024, 2]` | `3074` | `3072` | `true / true / false` | `true` | `0` |
| Column | Complete recording | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `true / true / true` | `true` | `0` |
| Column | Triggered flight recorder (ordinary rotation) | `[1024, 1024, 1024, 2]` | `3074` | `3072` | `false / true / false` | `false` | `1` |
| Column | Triggered flight recorder (flush on move control) | `[1, 1024, 1024, 1024, 1]` | `3074` | `3073` | `true / true / false` | `true` | `0` |
| Column | Triggered flight recorder (`trigger_pool_sweep`) | `[1024, 2, 1024, 1024]` | `3074` | `3074` | `true / true / true` | `true` | `0` |

- **Verified (4a — Column):** Default ordinary rotation still reproduces
  [`quiet-lane0.gpt63a.md`](../../design/architecture/quiet-lane0.gpt63a.md)
  (`3,072` exported, parent `Open` stranded on CPU 1, `1` broken link). Opting
  into `SoaFlightRecorder::with_trigger_pool_sweep(pool)` pulls CPU 1's quiet
  partial tile directly into the incident window on anomaly trigger with **zero
  manual flushes** (`[1024, 2, 1024, 1024]`, `3,074` exported, error parent
  `Open` present, `0` broken parent links).

#### 4b — Lone `ERROR` Visibility Without Explicit Flush (50 ms Window)

| Assembly | Transport Visible (us) | Arrow Batch Visible (us) | Rows Before Flush | After Explicit Flush |
|---|---|---|---:|---|
| Row (`DriverHandle` + `ArrowProcessor[64]`, `max_batch_age=None`) | PASS (`Some(5)`) | FAIL (`None`) | `0` | PASS |
| Row (`ArrowProcessor[64]` + `max_batch_age=10ms`) | PASS (`Some(5)`) | PASS (`Some(10306)`) | `1` | PASS |
| Column (`SoaTilePool` + arrow consumer) | FAIL (`None`) | FAIL (`None`) | `0` | PASS |
| Column (`SoaFlightRecorder` + `max_tile_age=10ms`) | PASS (`Some(10151)`) | PASS (`Some(10151)`) | `1` | PASS |

- **Verified (4b — Row & Column):** Both default assemblies preserve their
  unmodified batch/tile-size behavior. Both opt-in age controls — Row
  `ArrowProcessor::with_max_batch_age(10ms)` (`10.3 ms`) and Column
  `SoaFlightRecorder::with_max_tile_age(10ms).spawn()` (`10.2 ms`) —
  automatically materialize a lone `tracing::error!` into a `1`-row Arrow
  `RecordBatch` with zero subsequent traffic, zero manual flush, and zero
  duplicate rows on shutdown.

#### 4d — `quiet-lane0` Control #3: `Capped(3)`, `pre_window=8` Write Headroom

| Mode | Effective Pre-Window | Ingested / Emitted | Drops | Triggers | Evictions | Exported Rows | ERROR Exported | Recycled All |
|---|---:|---:|---:|---:|---:|---:|---|---|
| Default (no write headroom, `pre_window=8`) | `8` | `3072/3073` | `1` | `0` | `0` | `0` | `false` | `true` |
| Opt-in `with_write_headroom(pool, 1)` | `2` | `3073/3073` | `0` | `1` | `1` | `2049` | `true` | `true` |

- **Verified (4d — Column):** Without write headroom, retaining healthy history
  tiles fills all `3` tiles of a `Capped(3)` pool and drops the trailing
  `ERROR`. Opting into `with_write_headroom(pool, 1)` clamps effective healthy
  retention to `2` tiles (`1` headroom eviction), preserving `1` writable tile
  so all `3,073` rows are ingested with `0` drops, `1` trigger fires, and
  `2,049` rows including the `ERROR` are exported cleanly.
- **Harness check (4c — Forced Gap):** Intentionally dropping `seq == 32` or
  dropping a span's `Open` observation flips `CompletenessReport::complete` to
  `false` on both assemblies (`missing_events = 1` / `broken_parent_links = 2`).

## Reproduction (Offline)

```sh
cargo clippy --manifest-path experiments/shared-recording-exercise/Cargo.toml --all-targets --offline -- -D warnings
cargo test --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline -- --nocapture
cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline --example scorecard
```
