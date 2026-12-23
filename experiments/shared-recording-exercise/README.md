---
type: ExperimentReport
title: "Shared Recording Exercise — Row vs. Column Baseline Scorecard"
description: "Falsifiable, schema-neutral recording harness comparing unmodified Row (crates/*) and Column (per-cpu-soa-pipeline) embedded assemblies across four adversarial ordinary-tracing workloads."
resource: /experiments/shared-recording-exercise/README.md
status: observed
generated: { by: 'model:google/antigravity', at: 2026-12-23 }
sources:
  - { resource: 'agy://54f93c04-a053-43e1-8751-ed7f398a7859', title: 'Built the shared-recording-exercise crate, common verification model, 4 adversarial exercises, release tests, and baseline scorecard' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Specification of the 4 shared adversarial recording comparisons' }
  - { resource: /design/architecture/quiet-lane0.gpt63a.md, title: 'Two-CPU quiet-lane parent visibility and lone-error controls' }
  - { resource: /crates/lease/src/lib.rs, title: 'Row pool block directory (MAX_POOL_BLOCKS = 1024), FanOut, and credit backpressure' }
  - { resource: /crates/arrow/src/lib.rs, title: 'Row ArrowProcessor known-key routing and extra fallback behavior' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: 'Column per-CPU SoaTilePool, TileGuard zero-copy Arrow pinning, and max_tiles clamping' }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: 'Column SoaFieldVisitor capture-time numeric coercion' }
---

# Shared Recording Exercise — Row vs. Column Baseline Scorecard

An honest, falsifiable recording harness (`#![deny(unsafe_code)]`, offline-only)
running the **exact same ordinary `tracing` workloads and strict completeness
checks** against **both unmodified embedded assemblies** as they exist today:

1. **Row Assembly**: workspace [`crates/{lease,event,capture,arrow,driver}`](../../Cargo.toml)
2. **Column Assembly**: [`experiments/per-cpu-soa-pipeline`](../per-cpu-soa-pipeline/README.md)

No shared internal batch type is forced. Each assembly emits its native Arrow
`RecordBatch`es, which [`src/model.rs`](src/model.rs) decodes into
`NormalizedObservation` with strict `TypedValue` discrimination (`U64`, `I64`,
`F64`, `Bool`, `Str`) and verifies via `CompletenessReport`.

## Baseline Scorecard (Release Run)

Observed on Linux x86-64 (16 logical CPUs; Ex1 spread `[0, 1, 2, 3]`, Ex4
migration `CPU 1 <-> CPU 0`) via `cargo run --release --offline --example scorecard`:

| Exercise / Contract | Row Assembly (`crates/*`) | Column Assembly (`per-cpu-soa-pipeline`) |
|---|---|---|
| **Ex1a** 4,080-row burst, 4 CPUs spread, reader stopped | **PASS** (`4080/4080`, `0` drops) | **PASS** (`4080/4080`, `0` drops; actual `6144` slots) |
| **Ex1b** 4,080-row burst, 1 pinned CPU, reader stopped | **PASS** (`4080/4080`, `0` drops) | **FAIL** (`3072/4080`, `1008` drops; idle CPU slots strand tiles) |
| **Ex1c** Eventual delivery with active reader (`Authoritative`) | **PASS** (`4080/4080`, `0` drops) | **PASS** (`4080/4080`, `0` drops) |
| **Ex2** Slow optional export / pinned `ArrayRef` (50 ms) | `FanOut` **BLOCKS** required (`0` rows during stall, worst emit `50.08 ms`); held `ArrayRef` pins `0` pool blocks | `1` pinned `ArrayRef` pins `185 KiB` (`required` progresses `5120` rows); `4` pinned `ArrayRef`s exhaust pool (`52.26 ms` Auth stall / `2048` Obs drops) |
| **Ex3a** Stalled required consumer (30 ms, capped `Authoritative`) | **PASS** (blocked `30.3 ms`, `1024/1024`, `0` drops) | **PASS** (blocked `32.1 ms`, `4096/4096`, `0` drops) |
| **Ex3b** >1,024-block backlog stress (20,000 rows + spill, reader stopped) | **FAIL** (`16384/20000`, `3616` drops at `MAX_POOL_BLOCKS=1024`; `>1024` panics) | **PASS** (`20000/20000`, `0` drops, `20` tiles / `3707 KiB`; still requires finite `max_tiles`) |
| **Ex3c** Strict typed value fidelity (`status = -3_i64`, `custom_neg = -99_i64`) | **PASS** w/ `i64` schema (`0` mismatches); **FAIL** w/ `status:u64` schema (`2` mismatches) | **FAIL** (`1` mismatch: `status=-3_i64` coerced to `U64(0)`) |
| **Ex4a** Two-CPU quiet-lane migration (complete recording) | **PASS** (`3074/3074`, open/err/close present, `0` broken links) | **PASS** (`3074/3074`, open/err/close present, `0` broken links) |
| **Ex4a** Two-CPU quiet-lane migration (triggered flight recorder) | **PASS** (`3072` exported, error parent found, `0` broken links) | **FAIL** w/o flush (`3072` exported, parent missing, `1` broken link); **PASS** w/ flush-on-move control (`3073` exported) |
| **Ex4b** Lone `ERROR` visibility without explicit flush (50 ms window) | Transport: **PASS** (`7 us`); `ArrowProcessor[64]` batch: **FAIL** (waits for `on_flush`) | Transport & Arrow: **FAIL** (invisible until `flush_all()`) |
| **Ex4c** Forced gap check (drop middle row & drop `Open`) | **PASS** (mid `complete=false`, `missing=1`; open `broken=2`) | **PASS** (mid `complete=false`, `missing=1`; open `broken=2`) |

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
| Row `FanOut<Required, SlowOpt>` + held `ArrayRef` | Authoritative | `0 B` (`8/8` blocks free while held) | — | `0` rows | `50.08` | `0` | PASS |
| Column (`1 ArrayRef` pinned / `4` tiles) | Authoritative | `189824 B` (`1` opt / `2` peak in-flight) | `8288 B` | `5120` rows | `1.43` | `0` | PASS |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Authoritative | `759296 B` (`4` opt / `4` peak in-flight) | `33152 B` | `0` rows | `52.26` | `0` | PASS |
| Column (`4 ArrayRef`s pinned / `4` tiles) | Observability | `759296 B` (`4` opt / `4` peak in-flight) | `33152 B` | `0` rows | `0.01` | `2048` | FAIL |

- **Gap exposed (Row):** `FanOut` invokes both processors synchronously on one
  consumer thread, so a 50 ms slow optional processor halts the required
  consumer (`0` rows progress) and backpressures emitters (`50.08 ms`).
  Separately, holding a cloned `ArrayRef` from `ArrowProcessor` pins `0` pool
  blocks because `trace-arrow` owns copied Arrow buffers.
- **Gap exposed (Column):** Zero-copy `Arc<TileGuard>` pins an entire
  `189,824 B` `SoaTileData` for a single `8,288 B` cloned `UInt64Array`
  (`22.9x` memory amplification). While spare tiles remain, an async optional
  consumer does not block the required consumer (`5,120` rows progress), but
  pinning `max_tiles` `ArrayRef`s exhausts the shared tile pool — stalling
  emitters (`52.26 ms`) under `Authoritative` or dropping `2,048` rows under
  `Observability`.

### Exercise 3 — Stalled Required Consumer & Strict Typed Value Fidelity

| Sub-case | Assembly | Peak Units | Peak Bytes | Observed / Emitted | Drops | Recycled All | Verdict |
|---|---|---:|---:|---:|---:|---|---|
| 3a Capped (30 ms stall) | Row (`4x64` fixed) | `4` blocks | — | `1024/1024` (`30.3 ms`) | `0` | yes | PASS |
| 3a Capped (30 ms stall) | Column (`3x1024` fixed) | `3` tiles | — | `4096/4096` (`32.1 ms`) | `0` | yes | PASS |
| 3b Uncapped stress (+spill) | Row (`depth=16`, `max=1024`) | `1024` blocks | `2048 KiB` | `16384/20000` | `3616` | true | FAIL |
| 3b Uncapped stress (+spill) | Column (`1024`-row tiles, `max=2048`) | `20` tiles | `3707 KiB` | `20000/20000` | `0` | true | PASS |

- **Gap exposed (3b — Row):** `trace-lease` hard-asserts
  `max_blocks <= MAX_POOL_BLOCKS` (`1,024`). Requesting `1,025` panics; at
  `1,024` blocks (`depth=16`) the 20,000-row spill burst drops `3,616` events.
- **Caveat (3b — Column):** `SoaTilePool` has no 1,024-entry ceiling and
  absorbed all 20,000 rows (`20` tiles, `3,707 KiB`) without reader credit, but
  still requires a finite `max_tiles` because `SoaTilePool::new` pre-reserves
  `Vec::with_capacity(max_tiles)` up front.
- **Gaps exposed (3c — Typed Value Fidelity)** on
  `tracing::info!(status = -3_i64, latency_us = 42_u64, ok = true, custom_neg = -99_i64, route = "/checkout")`:
  - **Column (`SoaTracingSubscriber`):** **FAIL (`1` mismatch)** —
    `row 0 field status: expected I64(-3), got U64(0)`. `SoaFieldVisitor`
    irreversibly clamps negative `i64` to `0_u64` at capture time.
  - **Row (`ArrowProcessor` with `status: u64` schema):** **FAIL (`2` mismatches)** —
    `status` hits `ArrowProcessor::route_scalar`'s schema-mismatch fallback and
    prints raw two's-complement `u64` bits (`Str("18446744073709551613")`), and
    `custom_neg` loses its `I64` type tag in untyped `Utf8` `extra` (`Str("-99")`).
  - **Row (`ArrowProcessor` with `i64`-typed schema):** **PASS (`0` mismatches)** —
    confirms `trace-capture`'s `EventSlot` preserves `ScalarTag::I64` losslessly
    at capture time so consumer schema choice remains reversible.

### Exercise 4 — Two-CPU Quiet-Lane Migration, Lone `ERROR`, and Forced Gap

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
- **Gap exposed (4b — Lone `ERROR` without flush):**
  - Row's `Reader` wakes and delivers the lone `ERROR` to `Processor::on_batch`
    in **~7 us** without flush, but `ArrowProcessor` (batch size 64) does not
    override `Processor::on_idle`, so its Arrow batch waits for `on_flush()`.
  - Column has no age/deadline rotation: the lone `ERROR` remains completely
    invisible at both transport and Arrow layers until explicit `flush_all()`.
- **Harness check (4c — Forced Gap):** Intentionally dropping `seq == 32` or
  dropping a span's `Open` observation flips `CompletenessReport::complete` to
  `false` on both assemblies (`missing_events = 1` / `broken_parent_links = 2`).

## Reproduction (Offline)

```sh
cargo clippy --manifest-path experiments/shared-recording-exercise/Cargo.toml --all-targets --offline -- -D warnings
cargo test --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline -- --nocapture
cargo run --manifest-path experiments/shared-recording-exercise/Cargo.toml --release --offline --example scorecard
```
