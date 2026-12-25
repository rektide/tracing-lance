---
type: ExperimentReport
title: "Shared Recording Exercise — Row vs. Column Scorecard (Graduated Workspace Crates)"
description: "Falsifiable, schema-neutral, producer-free recording harness comparing graduated Row (crates/{lease,event,capture,arrow,driver,flight-recorder}) and Column (crates/{column,flight-recorder,topology,cpu-hint}) assemblies across five adversarial ordinary-tracing workloads, including barrier-verified Ex2/Ex4 controls, hardened symbolic completeness verification, and Exercise 5 post-producer-death independent decoding."
resource: /experiments/shared-recording-exercise/README.md
status: observed
generated: { by: 'model:google/antigravity', at: 2026-12-23 }
updated: 2026-12-25
sources:
  - { resource: 'agy://46fff74d-391b-44fa-b172-2c92bffe911b', title: 'B2 graduation repoint: switched shared-recording-exercise from experimental per-cpu-soa-pipeline and zonal-compio-lanes to graduated crates/{column,flight-recorder,topology,cpu-hint}, routed Row/Column flight recorders through RowFlightRecorder/ColumnFlightRecorder (with explicit with_pool_write_headroom(0) starvation control vs I2 default capped headroom), and replaced wall-clock timing-race assertions with barrier/counter checks' }
  - { resource: 'agy://54f93c04-a053-43e1-8751-ed7f398a7859', title: 'Built the shared-recording-exercise crate, common verification model, 4 adversarial exercises, release tests, and baseline scorecard' }
  - { resource: 'agy://369c01b8-b469-4d60-b78a-a0b75f00fbe2', title: 'Row Step 4 verification: added Ex3b uncapped mode + segment reuse, updated Ex3c decoded status assertion, added Ex4b max_batch_age=10ms idle-flush check, and recorded Row Before vs. After scorecard' }
  - { resource: 'agy://c16983fa-3651-4183-bec4-68e857fbc1db', title: 'Column Step 4 verification: updated Ex1b exact 4096-slot lazy-slot check, added Ex2 & Ex3b Column uncapped controls, updated Ex3c lossless extra fidelity check, added Ex4a trigger_pool_sweep, Ex4b max_tile_age=10ms, and Ex4d write-headroom controls, and recorded Column Before vs. After scorecard' }
  - { resource: 'agy://8c333901-97fc-43ba-9e87-efb3936ba3c7', title: 'Ex2 decoupled optional consumer Step 4 verification: added Ex2-Row-Tap1 (NonBlockingTap), Ex2-Row-Tap2 (ArrowProcessor + BatchTap), and Ex2-Column-Tap2 (Capped(4) + headroom_batch_tap for Auth/Obs) controls, tests, and Before vs. After scorecard' }
  - { resource: 'agy://2daac561-947c-492b-9738-a8ab46fb426e', title: 'toolkit-review0 Step 5 verification: upgraded to producer-free Row/Column decoders with ExtraValueTag & repeated-occurrence preservation, added hardened symbolic completeness verifier, added Exercise 5 post-producer-death reader + 3 negative proofs, tightened Ex2 barrier & paced/unpaced controls and Ex4 3 publication-order + combined 3-tile headroom controls' }
  - { resource: 'agy://bff7383b-af40-40a3-b8fb-efad607adeb8', title: 'Wired Layer::on_follows_from in trace-capture and verified Row matches Column with full 8/8 PASS on Exercise 5' }
  - { resource: 'agy://bd8123ae-6d66-4a52-b445-c6d627cfff13', title: 'Added graduated Row RingweaveSubscriber (zero-Registry) alongside Row TracingLayer and Column in Exercise 5 with full 8/8 PASS and negative verifier proofs' }
  - { resource: 'agy://3c2cfdc6-676e-410b-ac90-1c7a32a57efa', title: 'Unified Column extra onto List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>> with configurable SoaColumnSpec and ExtraPolicy, deleted hand-rolled JSON parser from model.rs, and verified I64(3) vs U64(3) parity across Row and Column' }
  - { resource: /crates/capture/src/lib.rs, title: 'Row TracingLayer zero-alloc capture and EmitSink trait with Layer::on_follows_from emitting inline ScalarTag::U64 follows_from records' }
  - { resource: /crates/capture/src/subscriber.rs, title: 'Graduated zero-Registry RingweaveSubscriber parameterized over EmitSink with callsite metadata recovery, clone tracking, and record_follows_from' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Specification of the 4 shared adversarial recording comparisons' }
  - { resource: /design/architecture/quiet-lane0.gpt63a.md, title: 'Two-CPU quiet-lane parent visibility, lone-error, and write-headroom controls' }
  - { resource: /design/architecture/toolkit-review0.gpt63a.md, title: 'Composition review driving Steps 1–5 hardening: progress/finality, single-owner headroom, self-contained dictionaries, symbolic edge verification, and Exercise 5 post-producer-death reader' }
  - { resource: /crates/lease/src/lib.rs, title: 'Row pool segmented directory (Config::with_uncapped_blocks, MAX_POOL_BLOCKS = 2^24 - 1), FanOut, spill rollover retirement, and graceful seal vs abort' }
  - { resource: /crates/lease/src/tap.rs, title: 'Row Seam #1 NonBlockingTap decoupled bounded optional consumer with buffer recycling and TapStatsSnapshot' }
  - { resource: /crates/arrow/src/lib.rs, title: 'Row ArrowProcessor self-contained extra Dictionary(UInt16, Utf8) + ExtraValueTag, decode_extra_row, and opt-in max_batch_age on_idle flushing' }
  - { resource: /crates/arrow/src/tap.rs, title: 'Seam #2 BatchTap / wrap_batch_tap zero-copy Arc<RecordBatch> optional consumer tap with headroom gating' }
  - { resource: /crates/driver/src/lib.rs, title: 'DriverHandle ParkedWake on_idle dispatch and error/shutdown propagation' }
  - { resource: /crates/column/src/pool.rs, title: 'Graduated Column per-CPU SoaTilePool with caller-configured SoaColumnSpec promoted columns, unified flat typed extra (List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>), lazy CPU slots, exact CapacityMode::Capped / Uncapped, unwind-safe checkout, TileOriginMismatch origin binding, and single-owner available_write_tiles' }
  - { resource: /crates/column/src/frontends.rs, title: 'Graduated Column lossless typed-field mismatch routing into unified typed extra, compile-time ExtraPolicy / IntPolicy / BytesPolicy, and record_follows_from support' }
  - { resource: /crates/flight-recorder/src/column.rs, title: 'Graduated ColumnFlightRecorder with I2 default capped write headroom (min_write_headroom=1), explicit with_pool_write_headroom(0) opt-out, with_pool_trigger_sweep, unresolved incident parent resolution across publication orders, with_max_tile_age, and spawn' }
  - { resource: /crates/flight-recorder/src/row.rs, title: 'Graduated RowFlightRecorder with bounded circular history, strict max_spill_bytes enforcement, and shared TriggerPolicy/RetentionBudget' }
  - { resource: /crates/topology/src/placement.rs, title: 'Graduated topology placement affinity/CPU probing (allowed_cpus, pin_current_thread) backed by trace-cpu-hint' }
---

# Shared Recording Exercise — Row vs. Column Scorecard

An honest, falsifiable recording harness (`#![deny(unsafe_code)]`, offline-only)
running the **exact same ordinary `tracing` workloads and strict completeness
checks** against both embedded assemblies:

1. **Row Assembly**: graduated workspace [`crates/{lease,event,capture,arrow,driver,flight-recorder}`](../../Cargo.toml)
2. **Column Assembly**: graduated workspace [`crates/{column,flight-recorder,topology,cpu-hint}`](../../Cargo.toml)

No shared internal batch type is forced and **no producer-side dictionaries are
borrowed**. Each assembly emits its native Arrow `RecordBatch`es sharing the
unified self-contained flat typed `extra` schema
(`List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>`),
which [`src/model.rs`](src/model.rs) decodes independently via one shared
producer-free `trace_arrow::decode_extra_row` + `ExtraValueTag` path
(`try_normalize_row_batches` / `try_normalize_column_batches`, with zero
`SymbolDict` parameter and zero JSON parsing) into `NormalizedObservation` with
ordered field occurrence vectors (`Vec<(String, TypedValue)>`) and verifies via
`verify_completeness` and the hardened order-independent
`verify_symbolic_completeness`.

## `toolkit-review0` Resolution Summary (Steps 1–5)

| Review Finding (`toolkit-review0.gpt63a.md`) | Resolution & Verification Standing |
|---|---|
| **§1 Progress, finality & portability** (Steps 1, 2, 4: `f93a8ffc`, `81317dc5`, `0a00c866`) | `trace-cpu-hint` tests honor `Cpus_allowed_list` and `rseq` fallback; Row fixes spill rollover retirement, closed-stripe CAS, reader abort vs seal, and driver panic/shutdown handling; Column closes admission with offer-gate fencing, unwind-safe `CheckedOutTile`, and credit-waiter partial publication. |
| **§2 Single-owner headroom & Ex2 pacing/barrier transparency** (Steps 4–5) | Column `with_pool_write_headroom(1)` + `headroom_batch_tap(pool, 1, ...)` share `SoaTilePool::available_write_tiles()` as single ground truth — all 3 combined 3-tile retention cases (`nothing` / `first lease` / `cloned column with lease dropped`) now achieve **`2` triggers and `0` drops** in Ex4d. Ex2 now uses explicit `Arc<Barrier>` gates proving the optional worker is actively holding its batch/lease at the sample instant, and runs **both** `paced (20ms yield)` (`5,120` rows, `0` drops) and `unpaced (tight loop)` (`3,072` rows, `2,048` drops) Observability controls transparently. |
| **§3 Interpretation travels with the bytes** (Steps 3–5 + unified Column `extra`) | Both Row (`ArrowProcessor`) and Column (`SoaTilePool`) embed `Dictionary(UInt16, Utf8)` + `ExtraValueTag` directly in `extra` (`decode_extra_row`); both normalizers share one producer-free decoder with **zero `SymbolDict`** and zero JSON parsing, cross-producer symbol-0 collisions (`cost` vs `count`) decode cleanly after both producers drop, and bare `UInt16` `extra.key_sym` fails with `Err(DecodeError::MissingExtraDictionary)`. Ex3c now passes with **`0` mismatches** on both Row (`status:u64`) and Column, preserving `status = I64(-3)`, `custom_neg = I64(-99)`, AND distinct positive `pos = I64(3)` vs `cnt = U64(3)` identically. Column binds tiles to `pool_id` (`TileOriginMismatch`) and derives sweep/headroom from the recorder's own pool. |
| **§4 Hardened completeness, control-char fidelity & all 3 publication orders** (Steps 4–5 + unified Column `extra`) | Added `SymbolicExpected` / `ExpectedLink::{None, Span(&'static str)}` / `verify_symbolic_completeness` tracking `wrong_parent_links`, `missing_fields`, and `unexpected_fields` over ordered `Vec<(String, TypedValue)>`. Both Row and Column store control chars (`a\u{0001}b`) verbatim as raw UTF-8 in `extra.val` with zero JSON escaping/unescaping. Ex4a verifies `with_pool_trigger_sweep()` across all **3** publication orders (`process_before_close`, `close_first`, `rotate_zero_age_first`) — all export `3,074` rows with parent `Open` and **`0` broken links**. |
| **Suggested Next Turn — Exercise 5 Independent Post-Producer-Death Reader** (Step 5 + `863eec60` + `RingweaveSubscriber`) | Opens `req_a` + `req_b`, records `req_b.follows_from(&req_a)`, moves `req_a` to another OS worker/CPU (`Cpus_allowed_list`), updates `stage` twice (`parsed`, `routed`), emits quiet `ERROR` with `status = -3_i64` and `payload = "a\u{0001}b"`, **explicitly drops all producers/pools/drivers/subscribers/`ArrowProcessor`s BEFORE decoding**, and proves all 3 negative verifier controls fail cleanly (substituted & cleared `0` parent, omitted & unexpected field, bare-`UInt16` missing dictionary). **Row (`TracingLayer + Registry`), graduated Row (`RingweaveSubscriber`, zero-`Registry`), AND Column all pass the full 8/8 contract** (`follows_from = true`, `missing_events = 0`, `wrong_parent_links = 0`). |

## Current Scorecard (Release Run — Graduated Crates)

Observed on Linux x86-64 (Ex1 spread `[0, 1, 2, 3]`, Ex4 migration
`CPU 1 <-> CPU 0`, Ex5 cross-worker `CPU 1 -> CPU 0`) via
`cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --locked --offline --example scorecard`:

| Exercise / Contract | Row Assembly (`crates/*`) | Column Assembly (`crates/{column,flight-recorder,topology}`) |
|---|---|---|
| **Ex1a** 4,080-row burst, 4 CPUs spread, reader stopped | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops; actual `4096` slots) |
| **Ex1b** 4,080-row burst, 1 pinned CPU, reader stopped | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops; actual `4096` slots, `0` idle tiles stranded) |
| **Ex1c** Eventual delivery with active reader (`Authoritative`) | PASS (`4080/4080`, `0` drops) | PASS (`4080/4080`, `0` drops) |
| **Ex2** Slow optional export / pinned `ArrayRef` (50 ms, barrier-verified) | `FanOut` **BLOCKS** (`0` rows, `50.1 ms`); **`NonBlockingTap`**: PASS (`1984` rows, `0.03 ms`, `barrier-held=true`, `8/8` blocks free); **`BatchTap`**: PASS (`31 b / 1984 r`, `0.13 ms`, `barrier-held=true`, `8/8` blocks free) | `Capped(4)` unguarded: `1` pin=`188 KiB` (progress `5120`); `4` pins exhaust (`51.8 ms` Auth / `2048` Obs drops); Uncapped: PASS (`2048 r`, `0.02 ms`); **`Capped(4)` + `headroom_batch_tap(2)`**: Auth PASS (`5120 r`, `0.84 ms`, `0` drops) / Obs paced (20ms yield) PASS (`5120 r`, `0.95 ms`, `0` drops) / Obs unpaced (tight loop) FAIL (`3072 r`, `0.01 ms`, `2048` drops) |
| **Ex3a** Stalled required consumer (30 ms, capped `Authoritative`) | PASS (blocked `30.4 ms`, `1024/1024`, `0` drops) | PASS (blocked `30.6 ms`, `4096/4096`, `0` drops) |
| **Ex3b** >1,024-block backlog stress (20,000 rows + spill, reader stopped) | Capped `max=1024`: FAIL (`16384/20000`, `3616` drops); Uncapped: PASS (`20000/20000`, `0` drops, `1250` blocks / `2` segs, wave2 reuse=`Some(true)`) | Capped `max=2048`: PASS (`20000/20000`, `0` drops, `20` tiles); Uncapped `new_uncapped(4, 2)`: PASS (`20000/20000`, `0` drops, `20` tiles / `3766 KiB`, wave2 reuse=`Some(true)`) |
| **Ex3c** Strict typed value fidelity (`status = -3_i64`, `custom_neg = -99_i64`, `pos = 3_i64` vs `cnt = 3_u64`, producer-free) | PASS w/ `i64` schema (`0` mismatches); PASS w/ `status:u64` schema (`0` mismatches; typed `status` NULL=`Some(true)`, `status=Some(I64(-3))`, `pos=Some(I64(3))`, `cnt=Some(U64(3))` lossless via `ExtraValueTag`) | PASS (`0` mismatches; typed `status` NULL=`Some(true)`, `status=Some(I64(-3))`, `pos=Some(I64(3))`, `cnt=Some(U64(3))` lossless via unified `ExtraValueTag`) |
| **Ex4a** Two-CPU quiet-lane migration (complete recording) | PASS (`3074/3074`, `open=true`, `err=true`, `close=true`, `broken=0`) | PASS (`3074/3074`, `open=true`, `err=true`, `close=true`, `broken=0`) |
| **Ex4a** Two-CPU quiet-lane migration (triggered, all 3 publication orders) | PASS (`RowFlightRecorder`, exported `3072`, error parent `found=true`, `broken=0`) | Default: PASS (`broken=0`, late-resolved=`1`); Flush-on-move: PASS; **`with_pool_trigger_sweep()` all 3 orders**: PASS (`process_before_close=PASS`, `close_first=PASS`, `rotate_zero_age_first=PASS`; all `0` broken links) |
| **Ex4b** Lone `ERROR` visibility without explicit flush (50 ms window) | Default (`max_batch_age=None`): Transport PASS (`Some(16) us`), Arrow[64] FAIL; Opt-in (`max_batch_age=10ms`): Arrow[64] PASS (`Some(10388) us`, `1` row) | Default (no `max_tile_age`): FAIL; Opt-in (`max_tile_age=10ms`): PASS (`Some(10181) us`, `1` row) |
| **Ex4d** `Capped(3)` write headroom + combined 3-tile recorder+tap control | N/A (Row copies out of transport pool) | Single-control: `with_pool_write_headroom(0)` FAIL (`1` drop) / Default (`min_write_headroom=1`) PASS (`0` drops, `1` trigger); **Combined 3-tile (nothing / lease / cloned col)**: PASS (all 3: `2` triggers, `0` drops, recycled) |
| **Ex4c** Forced gap check (drop middle row & drop `Open`) | PASS (mid `complete=false`, `missing=1`; open `broken=2`) | PASS (mid `complete=false`, `missing=1`; open `broken=2`) |
| **Ex5** Independent post-producer-death reader + hardened symbolic verifier | `TracingLayer`: PASS (`8/8`, `follows_from=true`, `status=Some(I64(-3))`, `payload=Some(Str("a\u{1}b"))`); **`RingweaveSubscriber` (zero-`Registry`)**: PASS (`8/8`, `follows_from=true`, `status=Some(I64(-3))`, `payload=Some(Str("a\u{1}b"))`) | Full 8/8: PASS (`8/8`, producer dropped before decode, `follows_from=true`, `status=Some(I64(-3))`, `payload=Some(Str("a\u{1}b"))`) |

## Detailed Measurements

### Exercise 1 — 4,080-Row Burst into 4,096 Slots

| Assembly | Placement | Requested (Actual) Slots | First-Attempt Admitted | Stopped Drops | Stopped Verdict | Eventual (`Authoritative`) |
|---|---|---|---:|---:|---|---|
| Row (`64x64`) | 4 CPUs spread | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Row (`64x64`) | 1 CPU | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Column (`4x1024`) | 4 CPUs spread | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |
| Column (`4x1024`) | 1 CPU | `4096` (`4096` actual) | `4080/4080` | `0` | PASS | `4080/4080` (`0` drops, PASS) |

### Exercise 2 — Slow Optional Export / Pinned Arrow `ArrayRef` (50 ms)

| Case | Policy | Pinned Pool Bytes | Logical `ArrayRef` Bytes | Required Progress During Stall | Worst Emitter Delay (ms) | Drops | Complete |
|---|---|---:|---:|---:|---:|---:|---|
| Row `FanOut<Required, SlowOpt>` + barrier-held `ArrayRef` | Authoritative | `0 B` (design inference; `barrier-held=true`, `8/8` blocks free) | — | `0` rows | `50.35` | `0` | PASS |
| Column (`1 ArrayRef` pinned / `4` tiles) | Authoritative | `189824 B` (`1` opt / `1` peak in-flight, `4` pool tiles) | `8288 B` | `5120` rows | `1.04` | `0` | PASS (`recycled=true`) |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Authoritative | `759296 B` (`4` opt / `4` peak in-flight, `4` pool tiles) | `33152 B` | `0` rows | `52.05` | `0` | PASS (`recycled=true`) |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Observability | `759296 B` (`4` opt / `4` peak in-flight, `4` pool tiles) | `33152 B` | `0` rows | `0.01` | `2048` | FAIL (`recycled=true`) |
| Column (`4 ArrayRef`s pinned / uncapped mode) | Observability (uncapped) | `759296 B` (`4` opt / `4` peak in-flight, `6` pool tiles) | `33152 B` | `2048` rows | `0.02` | `0` | PASS (`recycled=true`) |

#### Ex2 Decoupled Optional Consumer Controls (Barrier-Synchronized Lease Sample)

| Control | Policy / Pacing | Required Progress During Stall | Worst Emitter Delay (ms) | Required Drops | Live Barrier Sample (While Held) | Optional Tap Accounting | Complete |
|---|---|---:|---:|---:|---|---|---|
| **Ex2-Row-Tap1** (`NonBlockingTap`, `cap=2`) | Authoritative | `1984` rows | `0.04` | `0` | `held=true`, `8/8` blocks free (`0 B` inference) | `fwd=87 r (2 b)` / `drop=1961 r (31 b)`, `hi=2` | PASS |
| **Ex2-Row-Tap2** (`ArrowProcessor` + `wrap_batch_tap`, `cap=2`) | Authoritative | `31 b / 1984 r` | `0.03` | `0` | `held=true`, `8/8` blocks free (`0 B` inference) | `fwd=2/32 b (128 r)` / `drop=30 b (1920 r)`, `hi=2` | PASS |
| **Ex2-Column-Tap2** (`Capped(4)` + `headroom_batch_tap`, `cap=4`, `headroom=2`) | Authoritative (credit backpressure) | `5120` rows | `1.03` | `0` | `held=true`, `in_flight=2`, `avail_write=2`; after join `4/4` `recycled=true` | `fwd=2/6 b (2048 r)` / `drop=4 b (headroom=4)`, `hi=2` | PASS |
| **Ex2-Column-Tap2** (`Capped(4)` + `headroom_batch_tap`, `cap=4`, `headroom=2`) | Observability (paced 20ms yield) | `5120` rows | `1.09` | `0` | `held=true`, `in_flight=2`, `avail_write=2`; after join `4/4` `recycled=true` | `fwd=2/6 b (2048 r)` / `drop=4 b (headroom=4)`, `hi=2` | PASS |
| **Ex2-Column-Tap2** (`Capped(4)` + `headroom_batch_tap`, `cap=4`, `headroom=2`) | Observability (unpaced tight loop) | `3072` rows | `0.02` | `2048` | `held=true`, `in_flight=2`, `avail_write=2`; after join `4/4` `recycled=true` | `fwd=2/4 b (2048 r)` / `drop=2 b (headroom=2)`, `hi=2` | FAIL |

### Exercise 3 — Stalled Required Consumer & Strict Typed Value Fidelity

#### 3a & 3b — Backpressure and Growth Beyond 1,024 Blocks

| Sub-case | Assembly | Peak Units | Peak Bytes | Observed / Emitted | Drops | Recycled All | Verdict |
|---|---|---:|---:|---:|---:|---|---|
| 3a Capped (30 ms stall) | Row (`4x64` fixed) | `4` blocks | — | `1024/1024` (`30.4 ms`) | `0` | yes | PASS |
| 3a Capped (30 ms stall) | Column (`3x1024` fixed) | `3` tiles | — | `4096/4096` (`30.8 ms`) | `0` | yes | PASS |
| 3b Bounded control (+spill) | Row (capped `max=1024`, `depth=16`) | `1024` blocks (`1` seg) | `2048 KiB` | `16384/20000` | `3616` | true | FAIL |
| 3b Uncapped stress (+spill) | Row (uncapped mode, `depth=16`) | `1250` blocks (`2` segs) | `2500 KiB` | `20000/20000` | `0` | true (wave2 reuse=`Some(true)`) | PASS |
| 3b Bounded control (+spill) | Column (capped `max=2048`, `1024`-row tiles) | `20` tiles | `3707 KiB` | `20000/20000` | `0` | true | PASS |
| 3b Uncapped stress (+spill) | Column (`new_uncapped(4, 2)`, `1024`-row tiles) | `20` tiles | `3708 KiB` | `20000/20000` | `0` | true (wave2 reuse=`Some(true)`) | PASS |

#### 3c — Typed Value Fidelity (`status = -3_i64, latency_us = 42_u64, ok = true, custom_neg = -99_i64, pos = 3_i64, cnt = 3_u64, route = "/checkout"`)

- **Column (`SoaTracingSubscriber`):** **PASS (`0` mismatches)** — typed `UInt64` `status` column stays `NULL` (`Some(true)`), while unified flat typed `extra` (`Dictionary(UInt16, Utf8)` + `ExtraValueTag`) preserves exact `I64(-3)`, `I64(-99)`, `pos = I64(3)`, and `cnt = U64(3)` with zero JSON serialization or parsing.
- **Row (`ArrowProcessor` `status:u64` schema):** **PASS (`0` mismatches)** — self-contained `extra` (`Dictionary(UInt16, Utf8)` + `ExtraValueTag`) preserves exact `I64(-3)`, `I64(-99)`, `pos = I64(3)`, and `cnt = U64(3)` with zero `SymbolDict`, while typed `UInt64` `status` column stays `NULL` (`Some(true)`).
- **Row (`ArrowProcessor` `i64`-typed schema):** **PASS (`0` mismatches)** — typed `Int64` `status` column populated directly (`typed_status_col_null = Some(false)`), with `pos = I64(3)` and `cnt = U64(3)` preserved distinctly in `extra`.

### Exercise 4 — Two-CPU Quiet-Lane Migration, Lone `ERROR`, Headroom, and Forced Gap

#### 4a — Two-CPU Quiet-Lane Migration (All 3 Publication Orders)

| Assembly | Mode | Batch/Tile Sizes | Ingested | Exported | Swept / Late-Resolved | Open / Err / Close | Error Parent Found | Broken Links |
|---|---|---|---:|---:|---|---|---|---:|
| Row | Complete recording | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `0 / 0` | `true / true / true` | `true` | `0` |
| Row | Triggered flight recorder (`RowFlightRecorder`) | `[1024, 1024, 1024]` | `3074` | `3072` | `0 / 0` | `true / true / false` | `true` | `0` |
| Column | Complete recording | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `0 / 0` | `true / true / true` | `true` | `0` |
| Column | Triggered flight recorder (ordinary rotation) | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `0 / 1` | `true / true / true` | `true` | `0` |
| Column | Triggered flight recorder (flush on move control) | `[1, 1024, 1024, 1024, 1]` | `3074` | `3073` | `0 / 0` | `true / true / false` | `true` | `0` |
| Column | Triggered flight recorder (`sweep: process_before_close`) | `[1024, 2, 1024, 1024]` | `3074` | `3074` | `1 / 0` | `true / true / true` | `true` | `0` |
| Column | Triggered flight recorder (`sweep: close_first`) | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `0 / 1` | `true / true / true` | `true` | `0` |
| Column | Triggered flight recorder (`sweep: rotate_zero_age_first`) | `[1024, 1024, 1024, 2]` | `3074` | `3074` | `0 / 1` | `true / true / true` | `true` | `0` |

#### 4b — Lone `ERROR` Visibility Without Explicit Flush (50 ms Window)

| Assembly | Transport Visible (us) | Arrow Batch Visible (us) | Rows Before Flush | After Explicit Flush |
|---|---|---|---:|---|
| Row (`DriverHandle` + `ArrowProcessor[64]`, `max_batch_age=None`) | PASS (`Some(16)`) | FAIL (`None`) | `0` | PASS |
| Row (`ArrowProcessor[64]` + `max_batch_age=10ms`) | PASS (`Some(20)`) | PASS (`Some(10388)`) | `1` | PASS |
| Column (`SoaTilePool` + arrow consumer) | FAIL (`None`) | FAIL (`None`) | `0` | PASS |
| Column (`ColumnFlightRecorder` + `max_tile_age=10ms`) | PASS (`Some(10181)`) | PASS (`Some(10181)`) | `1` | PASS |

#### 4d — `Capped(3)`, `pre_window=8` Write Headroom & Combined 3-Tile Recorder+Tap Control

| Mode | Effective Pre-Window | Ingested / Emitted | Drops | Triggers | Evictions | Exported Rows | ERROR Exported | Recycled All |
|---|---:|---:|---:|---:|---:|---:|---|---|
| Explicit `with_pool_write_headroom(0)` (unprotected control, `pre_window=8`) | `3` | `3072/3073` | `1` | `0` | `0` | `0` | `false` | `true` |
| Default capped headroom (`min_write_headroom=1`) | `2` | `3073/3073` | `0` | `1` | `1` | `2049` | `true` | `true` |

| Combined 3-Tile Control (`Capped(3)`, `pre=8`, `post=0`, `headroom=1` on recorder & tap) | Tap Leases Before 2nd Err | In-Flight Tiles Before 2nd Err | Avail Write Tiles Before 2nd Err | Triggers | Drops | Evictions | Req Errors | Recycled |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Holding nothing (tap lease dropped) | `0` | `0` | `1` | `2` | `0` | `0` | `2` | `true` |
| Holding first `BatchTapLease` | `1` | `1` | `1` | `2` | `0` | `1` | `2` | `true` |
| Holding cloned column `ArrayRef` (lease dropped) | `0` | `1` | `1` | `2` | `0` | `1` | `2` | `true` |

### Exercise 5 — Independent Post-Producer-Death Reader & Hardened Symbolic Verifier

| Assembly | Producer Dropped Before Decode | Batches | Decoded Obs | Full 8/8 (w/ `follows_from`) | Core 7/7 | `stage` Updates | Error `status` / `payload` | Notes |
|---|---|---:|---:|---|---|---|---|---|
| Row (`TracingLayer + Registry`) | `true` | `1` | `8` | PASS (`missing=0`) | N/A (full 8/8 PASS) | `["parsed", "routed"]` | `Some(I64(-3))` / `Some(Str("a\u{1}b"))` | Complete `8/8` including `follows_from`, cross-worker record updates, control-char `\u0001`, and signed `-3_i64` |
| Row (`RingweaveSubscriber`, zero-`Registry`) | `true` | `1` | `8` | PASS (`missing=0`) | N/A (full 8/8 PASS) | `["parsed", "routed"]` | `Some(I64(-3))` / `Some(Str("a\u{1}b"))` | Complete `8/8` including `follows_from`, cross-worker record updates, control-char `\u0001`, and signed `-3_i64` |
| Column (`trace-column` + `ColumnFlightRecorder`) | `true` | `2` | `8` | PASS (`missing=0`) | N/A (full 8/8 PASS) | `["parsed", "routed"]` | `Some(I64(-3))` / `Some(Str("a\u{1}b"))` | Complete `8/8` including `follows_from`, cross-worker record updates, control-char `\u0001`, and signed `-3_i64` |

#### Ex5 Negative Verifier & Dictionary Proofs

| Negative Proof | Row (`TracingLayer`) | Row (`RingweaveSubscriber`) | Column Verdict |
|---|---|---|---|
| **1a. Substituted parent** (`req_a` error -> `req_b` stamp) | PASS (`complete=false`, `wrong_parent_links=1`) | PASS (`complete=false`, `wrong_parent_links=1`) | PASS (`complete=false`, `wrong_parent_links=1`) |
| **1b. Cleared parent** (`req_a` error -> `0`) | PASS (`complete=false`, `wrong_parent_links=1`) | PASS (`complete=false`, `wrong_parent_links=1`) | PASS (`complete=false`, `wrong_parent_links=1`) |
| **2a. Omitted field** (drop `payload` on error) | PASS (`complete=false`, `missing_fields=1`) | PASS (`complete=false`, `missing_fields=1`) | PASS (`complete=false`, `missing_fields=1`) |
| **2b. Unexpected field** (inject `injected=999`) | PASS (`complete=false`, `unexpected_fields=1`) | PASS (`complete=false`, `unexpected_fields=1`) | PASS (`complete=false`, `unexpected_fields=1`) |
| **3. Missing / unbound `extra` dictionary** (bare `UInt16`) | PASS (`Err(DecodeError::MissingExtraDictionary)`) | PASS (shared `ArrowProcessor` schema) | PASS (shared unified `extra` decoder) |
| **Cross-producer symbol 0 isolation** (`cost` vs `count`, both dropped) | PASS | PASS (shared `ArrowProcessor` schema) | PASS (shared self-contained `Dictionary(UInt16, Utf8)` `extra`) |

## Reproduction (Offline)

```sh
cargo clippy --manifest-path experiments/shared-recording-exercise/Cargo.toml --all-targets --offline -- -D warnings
cargo check --manifest-path experiments/shared-recording-exercise/Cargo.toml --locked --offline --all-targets
cargo test --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --locked --offline -- --nocapture
cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --locked --offline --example scorecard
cargo test --workspace --offline
```
