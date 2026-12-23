---
type: ExperimentReport
title: "Shared Recording Exercise — Row vs. Column Scorecard (Post-Steps 1–3)"
description: "Falsifiable, schema-neutral recording harness comparing Row (crates/*) and Column (per-cpu-soa-pipeline) embedded assemblies across four adversarial ordinary-tracing workloads, including Before vs. After verification of Steps 1–3."
resource: /experiments/shared-recording-exercise/README.md
status: observed
generated: { by: 'model:google/antigravity', at: 2026-12-23 }
sources:
  - { resource: 'agy://54f93c04-a053-43e1-8751-ed7f398a7859', title: 'Built the shared-recording-exercise crate, common verification model, 4 adversarial exercises, release tests, and baseline scorecard' }
  - { resource: 'agy://369c01b8-b469-4d60-b78a-a0b75f00fbe2', title: 'Step 4 verification: added Ex3b uncapped mode + segment reuse, updated Ex3c decoded status assertion, added Ex4b max_batch_age=10ms idle-flush check, and recorded Before vs. After scorecard' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Specification of the 4 shared adversarial recording comparisons' }
  - { resource: /design/architecture/quiet-lane0.gpt63a.md, title: 'Two-CPU quiet-lane parent visibility and lone-error controls' }
  - { resource: /crates/lease/src/lib.rs, title: 'Row pool segmented directory (Config::with_uncapped_blocks, MAX_POOL_BLOCKS = 2^24 - 1), FanOut, and credit backpressure' }
  - { resource: /crates/arrow/src/lib.rs, title: 'Row ArrowProcessor known-key mismatch decoding, extra fallback, and opt-in max_batch_age on_idle flushing' }
  - { resource: /crates/driver/src/lib.rs, title: 'DriverHandle ParkedWake on_idle dispatch' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: 'Column per-CPU SoaTilePool, TileGuard zero-copy Arrow pinning, and max_tiles clamping' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: 'Column SoaFieldVisitor capture-time numeric coercion' }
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

## Before vs. After (Steps 1–3 Impact)

All existing capped and default controls remain intact with **zero regressions**
on bounded capacity (`Ex1a/b/c`, `Ex2`, `Ex3a`, `Ex3b` capped `max=1024`,
`Ex4a`, `Ex4b` default `max_batch_age=None`, `Ex4c`). Exactly three Row cells
improved from Steps 2–3 (while Step 1 extracted `trace-cpu-hint` cleanly):

| Exercise / Cell | Before (Baseline `8dd82085`) | After (Steps 1–3 `369d3c07` + Step 4) | Standing |
|---|---|---|---|
| **Ex3b** Row >1,024-block backlog (20,000 rows + spill, reader stopped) | **FAIL** (`MAX_POOL_BLOCKS=1024` hard assert; `>1024` panicked; `16384/20000`, `3616` drops) | Bounded control `max=1024` still enforces cap cleanly (`16384/20000`, `3616` drops, `1` seg, `>1024` no longer panics); **`Config::with_uncapped_blocks()`**: **PASS** (`20000/20000`, `0` drops, `1250` blocks / `2` segs / `2500 KiB`, wave-2 segment reuse `true`) | **Fixed (opt-in uncapped) + capped default verified** |
| **Ex3c** Row `status = -3_i64` under mismatched `status: u64` schema | Corrupted raw two's-complement bits in `extra`: `Str("18446744073709551613")` | Properly decoded signed value in `extra`: `Str("-3")` (still `2` strict-type mismatches because `extra` is untyped `Utf8`; `i64` schema still **PASS** `0` mismatches; Column still clamps `-3_i64` -> `U64(0)`) | **Bit-cast bug fixed; strict-type distinction preserved** |
| **Ex4b** Row lone `ERROR` Arrow visibility without explicit `flush()` (50 ms window) | Transport **PASS** (`~7 us`); `ArrowProcessor[64]` **FAIL** (waited for `on_flush()`) | Default `max_batch_age=None` unchanged (Transport **PASS** `6 us`, Arrow[64] waits for `on_flush`); **Opt-in `max_batch_age=10ms`** via `DriverHandle` / `on_idle()`: **PASS** (`1`-row Arrow `RecordBatch` materialized automatically in `10.3 ms` with zero `flush()`) | **Fixed (opt-in `max_batch_age`) + default verified** |

## Current Scorecard (Release Run)

Observed on Linux x86-64 (Ex1 spread `[0, 1, 2, 3]`, Ex4 migration
`CPU 1 <-> CPU 0`) via
`cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline --example scorecard`:

| Exercise / Contract | Row Assembly (`crates/*`) | Column Assembly (`per-cpu-soa-pipeline`) |
|---|---|---|
| **Ex1a** 4,080-row burst, 4 CPUs spread, reader stopped | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops; actual `6144` slots) |
| **Ex1b** 4,080-row burst, 1 pinned CPU, reader stopped | PASS (`4080/4080`, `0` drops) | FAIL (`3072/4080`, `1008` drops; idle CPU slots strand tiles) |
| **Ex1c** Eventual delivery with active reader (`Authoritative`) | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops) |
| **Ex2** Slow optional export / pinned `ArrayRef` (50 ms) | `FanOut` **BLOCKS** required (`0` rows during stall, worst emit `50.2 ms`); held `ArrayRef` pins `0` blocks | `1` pinned `ArrayRef` pins `185 KiB` (`required` progresses `5120`); `4` pinned `ArrayRef`s exhaust pool (`52.2 ms` Auth stall / `2048` Obs drops) |
| **Ex3a** Stalled required consumer (30 ms, capped `Authoritative`) | PASS (blocked `30.3 ms`, `1024/1024`, `0` drops) | PASS (blocked `31.2 ms`, `4096/4096`, `0` drops) |
| **Ex3b** >1,024-block backlog stress (20,000 rows + spill, reader stopped) | Capped `max=1024`: FAIL (`16384/20000`, `3616` drops); Uncapped: PASS (`20000/20000`, `0` drops, `1250` blocks / `2` segs, wave2 reuse=`Some(true)`) | PASS (`20000/20000`, `0` drops, `20` tiles / `3707 KiB`; requires finite `max_tiles`) |
| **Ex3c** Strict typed value fidelity (`status = -3_i64`, `custom_neg = -99_i64`) | PASS w/ `i64` schema (`0` mismatches); FAIL w/ `status:u64` schema (`2` mismatches; decoded `status=Some(Str("-3"))` in `extra`) | FAIL (`1` mismatch: `status=-3_i64` coerced to `U64(0)`) |
| **Ex4a** Two-CPU quiet-lane migration (complete recording) | PASS (`3074/3074`, `open=true`, `err=true`, `close=true`, `broken=0`) | PASS (`3074/3074`, `open=true`, `err=true`, `close=true`, `broken=0`) |
| **Ex4a** Two-CPU quiet-lane migration (triggered flight recorder) | PASS (exported `3072`, error parent `found=true`, `broken=0`) | FAIL w/o flush (exported `3072`, parent `found=false`, `broken=1`); PASS w/ flush-on-move |
| **Ex4b** Lone `ERROR` visibility without explicit flush (50 ms window) | Default (`max_batch_age=None`): Transport PASS (`Some(6) us`), Arrow[64] FAIL; Opt-in (`max_batch_age=10ms`): Arrow[64] PASS (`Some(10316) us`, `1` row) | Transport & Arrow: FAIL (invisible until `flush_all()`) |
| **Ex4c** Forced gap check (drop middle row & drop `Open`) | PASS (mid `complete=false`, `missing=1`; open `broken=2`) | PASS (mid `complete=false`, `missing=1`; open `broken=2`) |

## Detailed Measurements & Exposed Gaps

### Exercise 1 — 4,080-Row Burst into 4,096 Slots

| Assembly | Placement | Requested (Actual) Slots | First-Attempt Admitted | Stopped Drops | Stopped Verdict | Eventual (`Authoritative`) |
|---|---|---|---:|---:|---|---|
| Row (`64x64`) | 4 CPUs spread | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Row (`64x64`) | 1 CPU | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Column (`4x1024` req) | 4 CPUs spread | `4096` (`6144` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Column (`4x1024` req) | 1 CPU | `4096` (`6144` actual) | `3072/4080` | `1008` | FAIL | `4080/4080` (`0` drops, PASS) |

- **Gap exposed (Column):** `SoaTilePool::new(4, 4, 4, ...)` both silently bumps
  `max_tiles` to `max(4, P + 2) = 6` (`6,144` slots) and pre-populates every CPU
  slot at construction. When traffic concentrates on 1 CPU with the reader
  stopped, the 3 idle CPU slots strand 3 empty tiles (`3,072` unused slots),
  causing `1,008` drops even though total capacity exceeds the burst.
- **Row behavior:** `trace-lease`'s shared free-block directory lends blocks on
  demand without pre-stranding per idle CPU, admitting `4,080/4,080` in both
  spread and single-CPU runs.

### Exercise 2 — Slow Optional Export / Pinned Arrow `ArrayRef` (50 ms)

| Case | Policy | Pinned Pool Bytes | Logical `ArrayRef` Bytes | Required Progress During Stall | Worst Emitter Delay (ms) | Drops | Complete |
|---|---|---:|---:|---:|---:|---:|---|
| Row `FanOut<Required, SlowOpt>` + held `ArrayRef` | Authoritative | `0 B` (`8/8` blocks free while held) | — | `0` rows | `50.16` | `0` | PASS |
| Column (`1 ArrayRef` pinned / `4` tiles) | Authoritative | `189824 B` (`1` opt / `1` peak in-flight) | `8288 B` | `5120` rows | `0.61` | `0` | PASS |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Authoritative | `759296 B` (`4` opt / `4` peak in-flight) | `33152 B` | `0` rows | `52.20` | `0` | PASS |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Observability | `759296 B` (`4` opt / `4` peak in-flight) | `33152 B` | `0` rows | `0.00` | `2048` | FAIL |

- **Gap exposed (Row):** `FanOut` invokes both processors synchronously on one
  consumer thread, so a 50 ms slow optional processor halts the required
  consumer (`0` rows progress) and backpressures emitters (`50.16 ms`).
  Separately, holding a cloned `ArrayRef` from `ArrowProcessor` pins `0` pool
  blocks because `trace-arrow` owns copied Arrow buffers.
- **Gap exposed (Column):** Zero-copy `Arc<TileGuard>` pins an entire
  `189,824 B` `SoaTileData` for a single `8,288 B` cloned `UInt64Array`
  (`22.9x` memory amplification). While spare tiles remain, an async optional
  consumer does not block the required consumer (`5,120` rows progress), but
  pinning `max_tiles` `ArrayRef`s exhausts the shared tile pool — stalling
  emitters (`52.20 ms`) under `Authoritative` or dropping `2,048` rows under
  `Observability`.

### Exercise 3 — Stalled Required Consumer & Strict Typed Value Fidelity

#### 3a & 3b — Backpressure and Growth Beyond 1,024 Blocks

| Sub-case | Assembly | Peak Units | Peak Bytes | Observed / Emitted | Drops | Recycled All | Verdict |
|---|---|---:|---:|---:|---:|---|---|
| 3a Capped (30 ms stall) | Row (`4x64` fixed) | `4` blocks | — | `1024/1024` (`30.3 ms`) | `0` | yes | PASS |
| 3a Capped (30 ms stall) | Column (`3x1024` fixed) | `3` tiles | — | `4096/4096` (`31.2 ms`) | `0` | yes | PASS |
| 3b Bounded control (+spill) | Row (capped `max=1024`, `depth=16`) | `1024` blocks (`1` seg) | `2048 KiB` | `16384/20000` | `3616` | true | FAIL |
| 3b Uncapped stress (+spill) | Row (uncapped mode, `depth=16`) | `1250` blocks (`2` segs) | `2500 KiB` | `20000/20000` | `0` | true (wave2 reuse=`Some(true)`) | PASS |
| 3b Uncapped stress (+spill) | Column (`1024`-row tiles, `max=2048`) | `20` tiles | `3707 KiB` | `20000/20000` | `0` | true | PASS |

- **Verified (3b — Row):** `trace-lease`'s segmented directory raises
  `MAX_POOL_BLOCKS` to `2^24 - 1` (`16,777,215`). Bounded configs (`max=1024`)
  still enforce their configured cap cleanly (`16,384/20,000`, `3,616` drops,
  `1` segment), while opt-in `Config::with_uncapped_blocks()` absorbs all
  `20,000/20,000` rows + exact spill bytes across `1,250` blocks (`2` directory
  segments, `2,500 KiB`) with `0` drops, recycles all blocks after drain, and
  reuses both segments on a second 20,000-row wave with zero additional growth.
- **Caveat (3b — Column):** `SoaTilePool` absorbed all 20,000 rows (`20` tiles,
  `3,707 KiB`) without reader credit, but still requires a finite `max_tiles`
  because `SoaTilePool::new` pre-reserves `Vec::with_capacity(max_tiles)` up
  front.

#### 3c — Typed Value Fidelity

On `tracing::info!(status = -3_i64, latency_us = 42_u64, ok = true, custom_neg = -99_i64, route = "/checkout")`:

- **Column (`SoaTracingSubscriber`):** **FAIL (`1` mismatch)** —
  `row 0 field status: expected I64(-3), got U64(0)`. `SoaFieldVisitor`
  irreversibly clamps negative `i64` to `0_u64` at capture time.
- **Row (`ArrowProcessor` with `status: u64` schema):** **FAIL (`2` mismatches)** —
  `row 0 field custom_neg: expected I64(-99), got Str("-99")` and
  `row 0 field status: expected I64(-3), got Str("-3")`. Step 2 fixed the old
  raw-bits `Str("18446744073709551613")` corruption; both values are accurately
  decoded, while untyped `Utf8` `extra` still differs from strict typed `I64`.
- **Row (`ArrowProcessor` with `i64`-typed schema):** **PASS (`0` mismatches)** —
  confirms `trace-capture`'s `EventSlot` preserves `ScalarTag::I64` losslessly
  at capture time so consumer schema choice remains reversible.

### Exercise 4 — Two-CPU Quiet-Lane Migration, Lone `ERROR`, and Forced Gap

#### 4a — Two-CPU Quiet-Lane Migration

| Assembly | Mode | Batch/Tile Sizes | Ingested | Exported | Open / Err / Close | Error Parent Found | Broken Links |
|---|---|---|---:|---:|---|---|---:|
| Row | Complete recording | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `true / true / true` | `true` | `0` |
| Row | Triggered flight recorder | `[1024, 1024, 1024, 2]` | `3074` | `3072` | `true / true / false` | `true` | `0` |
| Column | Complete recording | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `true / true / true` | `true` | `0` |
| Column | Triggered flight recorder (ordinary rotation) | `[1024, 1024, 1024, 2]` | `3074` | `3072` | `false / true / false` | `false` | `1` |
| Column | Triggered flight recorder (flush on move control) | `[1, 1024, 1024, 1024, 1]` | `3074` | `3073` | `true / true / false` | `true` | `0` |

- **Gap exposed (4a — Column):** Exact reproduction of
  [`quiet-lane0.gpt63a.md`](../../design/architecture/quiet-lane0.gpt63a.md):
  under ordinary rotation, CPU 1 keeps `Open` in its partial tile while CPU 0
  publishes three full tiles (`1024, 1024, 1024`), exhausting the post-trigger
  window before CPU 1's `[Open, Close]` tile arrives. On Row, the thread cursor
  preserves `Open -> Error` order so the triggered recorder keeps the parent.

#### 4b — Lone `ERROR` Visibility Without Explicit Flush (50 ms Window)

| Assembly | Transport Visible (us) | Arrow Batch Visible (us) | Rows Before Flush | After Explicit Flush |
|---|---|---|---:|---|
| Row (`DriverHandle` + `ArrowProcessor[64]`, `max_batch_age=None`) | PASS (`Some(6)`) | FAIL (`None`) | `0` | PASS |
| Row (`ArrowProcessor[64]` + `max_batch_age=10ms`) | PASS (`Some(6)`) | PASS (`Some(10316)`) | `1` | PASS |
| Column (`SoaTilePool` + arrow consumer) | FAIL (`None`) | FAIL (`None`) | `0` | PASS |

- **Verified (4b — Row):** Default `ArrowProcessor[64]` (`max_batch_age = None`)
  preserves its batch-size-driven contract (transport wakes in `~6 us`; Arrow
  batch waits for `on_flush()`). Opt-in `with_max_batch_age(10ms)` driven by
  `DriverHandle` / `Processor::on_idle()` automatically materializes the lone
  `tracing::error!` into a 1-row Arrow `RecordBatch` in **`~10.3 ms`** with
  zero manual `flush()` and no duplicate row on subsequent `flush()`.
- **Gap exposed (4b — Column):** Column has no age/deadline rotation: the lone
  `ERROR` remains completely invisible at both transport and Arrow layers until
  explicit `flush_all()`.
- **Harness check (4c — Forced Gap):** Intentionally dropping `seq == 32` or
  dropping a span's `Open` observation flips `CompletenessReport::complete` to
  `false` on both assemblies (`missing_events = 1` / `broken_parent_links = 2`).

## Reproduction (Offline)

```sh
cargo clippy --manifest-path experiments/shared-recording-exercise/Cargo.toml --all-targets --offline -- -D warnings
cargo test --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline -- --nocapture
cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline --example scorecard
```
