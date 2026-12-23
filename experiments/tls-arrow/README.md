---
type: Experiment
title: Deferred CallsitePlan Arrow RecordBatch & Metrics processors over safe leased rtrb blocks
description: End-to-end 100% safe-Rust tracing capture deferring all schema, key-matching, and symbol-encoding work behind a single &'static Metadata pointer into zero-copy visit_slices Arrow and Metrics processors.
resource: /experiments/tls-arrow/README.md
status: experimental
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-12 }
sources:
  - { resource: /experiments/tls-arrow/src/pool.rs, title: Safe-Rust growable boxcar::Vec leasing service over rtrb blocks with Processor<T> and FanOut }
  - { resource: /experiments/tls-arrow/src/event.rs, title: 64-byte CompactEvent storing only &'static Metadata and 1-byte field.index() }
  - { resource: /experiments/tls-arrow/src/arrow_proc.rs, title: Lazy CallsitePlan Arrow RecordBatch processor with known-key columns, callsite dictionary, and extra symbol fallback }
  - { resource: /experiments/tls-arrow/src/metrics_proc.rs, title: Second independent processor with lazy Plan::Skip on the same slice pass }
  - { resource: /experiments/tls-arrow/src/tests.rs, title: Known/unknown key cell-by-cell verification, sparse span.record, and 16-thread end-to-end order check }
  - { resource: /experiments/tls-arrow/examples/bench.rs, title: End-to-end 16-thread tracing -> Arrow RecordBatch & FanOut benchmark }
  - { resource: /experiments/PERF.md, title: Multi-core collection performance guide and Arrow roadmap }
---

# Deferred `CallsitePlan` Arrow & Metrics Processors (`tls-arrow`)

**Capture only the static `site: &'static Metadata<'static>` pointer and 1-byte `field.index()` values; defer all metadata extraction, key matching, dictionary interning, and schema encoding to each downstream processor's own lazy `CallsitePlan`.**

This standalone crate (`#![forbid(unsafe_code)]`) combines the established transport from [`tls-lease`](../tls-lease/README.md) with two independent zero-copy processors sharing the exact same `&[CompactEvent]` slice pass:

- **[`pool.rs`](src/pool.rs):** 100% safe growable `boxcar::Vec` leasing service over `rtrb` blocks, cache-line separated `WriterLine` / `MetaLine`, active-bitmask skipping, emitter-pressure + reader-age recall, `try_seal()`, and `Processor<T>` / `FanOut<A, B>`.
- **[`event.rs`](src/event.rs):** Exact 64-byte `CompactEvent` storing `site: &'static Metadata` plus `(idx0, tag0, v0)` and `(idx1, tag1, v1)`—no field-name `&'static str` stored even in `Spill`, zero key matching or schema work at capture time.
- **[`arrow_proc.rs`](src/arrow_proc.rs):** Compiles a `CallsitePlan` lazily on first sight of each `site` pointer (with a 2-entry MRU cache + Fibonacci pointer-hashed map):
  - Interns `target::name` into a `callsite: Dictionary(UInt16, Utf8)` column (O(1) `u16` append per row).
  - Pre-routes each `field.index()` to either a registered **known-key typed Arrow column** (`UInt64`, `Int64`, `Float64`, `Boolean`, `Dictionary(UInt16, Utf8)`) or an interned **symbol ID** (`key_sym: u16`) in the lazily allocated `extra: List<Struct<key_sym: UInt16, val: Utf8>>` fallback column (O(1) `new_null_array` when a batch has no unknown keys).
- **[`metrics_proc.rs`](src/metrics_proc.rs):** Runs alongside `ArrowProcessor` on the exact same `&[CompactEvent]` slice, compiling non-matching callsites to `MetricPlan::Skip` for instant skipping.

---

## Results

Ryzen 7 5800X (16 logical CPUs), Rust 1.102.0-nightly, release, unpinned, 16 emitting threads × 80,000 open/event/close triples = **3,840,000 rows** (lossless), growable `64 → 128` `boxcar::Vec` blocks × `2,048` slots of 64 B `CompactEvent`, Arrow batch size = `4,096` rows (938 finished `RecordBatch`es):

| Pipeline | M rows/s | Emit ns/row | Proc ns/row | Final blocks |
|---|---:|---:|---:|---:|
| 1. Drain only (`NoopProc`, scoped `Arc`) | **27.38** | 376.6 | 31.7 | 64 |
| 2. Metrics only (`Plan::Skip`, scoped `Arc`) | **26.88** | 415.3 | **31.4** | 87 |
| 3. **Arrow `RecordBatch` only** (11 cols, 4,096/batch, `Arc`) | **13.49** | 802.2 | **71.7** | 128 |
| 4. FanOut: Arrow + Metrics (scoped `Arc`) | 7.12 | 1,486.1 | 126.8 | 128 |
| 5. **FanOut: Arrow + Metrics (Static dispatch)** | **11.15** | 1,032.1 | **80.0** | 128 |

### What this shows

1. **Lazy `Plan::Skip` is effectively free:** `MetricsProcessor` ran at **26.88 M rows/s** (`31.4 ns/row`), indistinguishable from a no-op drain (`31.7 ns/row`).
2. **One Arrow core sustains 13.5M real `RecordBatch` rows/s (`71.7 ns/row`):** With zero capture-time schema work, zero string comparisons per row, bitmask null-padding, and O(1) lazy `extra` null arrays, a single consumer core builds full 11-column Arrow `RecordBatch`es (including callsite dictionary and known-key typed columns) at **13.49 M rows/s**.
3. **Graceful growth + backpressure:** When 16 emitters (~27–40 M/s) outran 1 Arrow core (~13.5 M/s), `boxcar::Vec` grew smoothly from 64 → 128 blocks (262K buffered rows) and then backpressured emitters losslessly without dropping a single row. Scaling past 13.5 M Arrow rows/s is simply sharding into `K` independent `(Pool, Reader, ArrowProcessor)` pairs.

## Verified tests

[`src/tests.rs`](src/tests.rs) verifies:
- `deferred_callsite_plan_known_keys_extra_symbols_and_fanout`: End-to-end cell-by-cell inspection of Arrow `RecordBatch` columns across `Open`, sparse `span.record` (`field::Empty` filled later), `Event`, and `Close`, checking `callsite` dictionary values, typed known columns (`worker`, `length`, `ok`, `route`), interned `key_sym` unknown keys (`custom_tag`, `extra_num`) in `extra`, and exact `MetricsProcessor` aggregates on the same pass.
- `sixteen_thread_end_to_end_arrow_exact_conservation_and_order`: 16 concurrent threads through `tracing` → growable `boxcar::Vec` `rtrb` pool → `FanOut<ArrowProcessor, MetricsProcessor>`, asserting exact row conservation and strict per-worker FIFO ordering inside the emitted Arrow `RecordBatch`es.

## Reproduce

```sh
cargo clippy --all-targets --offline --manifest-path experiments/tls-arrow/Cargo.toml -- -D warnings
cargo test --release --offline --manifest-path experiments/tls-arrow/Cargo.toml
cargo run --release --offline --manifest-path experiments/tls-arrow/Cargo.toml --example bench
```
