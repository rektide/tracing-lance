---
type: SchemaReference
title: Native tracing observation schema
description: Physical Arrow columns, field codecs, callback coverage and interpretation of the native/2 observation table.
resource: /SCHEMA.md
status: current
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Check the qualified schema and tracing visitor against the implementation and document its limits }
  - { resource: /storage/native/src/wire.rs, title: Physical schema, validation, row encoding and decoding }
  - { resource: /storage/native/src/source.rs, title: Dataset binding metadata }
  - { resource: /capture/src/capture.rs, title: Layer callbacks and reference resolution }
  - { resource: /capture/src/mapping.rs, title: Typed visitors, deferred rendering and omission behavior }
  - { resource: /capture/src/worker.rs, title: Producer markers and sequence assignment }
---

# Native tracing observation schema (`native/2`)

One row is **one published observation**, not the current state of a span. The same logical row lives first in a producer's native WAL and later in the Lance base table. A plain table scan sees archived rows; the [reader](reader/README.md) reads both tiers. This reference describes the [qualified build](design/tracing/native-build-flight0.gpt62a.md) `534f0b11` (Lance 14.0.3).

## Columns, in physical order

| Column | Arrow type | Nullable | Meaning |
|---|---|---|---|
| `capture_id` | `Utf8` | no | Canonical UUID of this producer start; also its native shard UUID. Restart gets a new one. |
| `producer_seq` | `UInt64` | no | Starts at 1; consecutive in the writer's publication order after admission. Together with `capture_id`, identifies the occurrence within this dataset. |
| `captured_us` | `UInt64` | no | Observed time in microseconds (system UTC by default; clock configurable). Can tie or go backwards. |
| `kind` | `Utf8` | no | Observation kind. Readers preserve unfamiliar nonempty kinds. |
| `level` | `Utf8` | yes | Callsite level, e.g. `WARN`. |
| `target` | `Utf8` | yes | Callsite target as supplied by `tracing`. |
| `name` | `Utf8` | yes | Callsite event/span name. A formatted `message`, when supplied, is an application field. |
| `module_path` | `Utf8` | yes | Rust module, when provided and source locations enabled. |
| `file` | `Utf8` | yes | Source file, under the same opt-in. |
| `line` | `UInt32` | yes | Source line, under the same opt-in. |
| `span_id` | `UInt64` | yes | Nonzero producer-local key of the **subject** span. Null for an event or producer marker. |
| `parent_id` | `UInt64` | yes | Nonzero key in this run. The resolved enclosing/explicit span for an event; the open-time structural parent for a span observation. |
| `related_capture_id` | `Utf8` | yes | Run UUID of the referenced predecessor on a follows-from edge. |
| `related_span_id` | `UInt64` | yes | Its nonzero span key. Both related columns must be set or both null. |
| `thread_id` | `UInt64` | yes | Nonzero token for the emitting thread; interpret within the run. Not an OS thread ID or async task ID. |
| `fields` | `List<Struct>` or `LargeBinary` (`lance.json`) | no | Ordered field occurrences under the table's selected codec. May be empty. |

**Three keys for three questions.** Look up a row by `(capture_id, producer_seq)`, a span by `(capture_id, span_id)`, and an accepted resume position by `(source_id, {capture_id: last_accepted_seq})`. `source_id` identifies the dataset incarnation. There is no global sequence across runs. A consumer combining multiple datasets should include `source_id` in its occurrence key.

The stored `span_id` is assigned by capture. In the [upstream ID rollover test](design/tracing/span-id-rollover0.gpt62s.md#contract-source-witness), the pinned default x86-64 Registry returned the same full raw ID on allocations 1 and 8,192 when one thread repeatedly opened and closed spans in the same slot. A producer UUID alone would give those two lifetimes the same stored key.

The [source binding](storage/native/src/source.rs) puts `tracing-lance.format` (`native/2`), `tracing-lance.source-id`, `tracing-lance.canonical-location`, and `tracing-lance.fields-codec` in Arrow schema metadata. Every producer binds to the same provisioned schema. `native/2` is a format version, independent of Lance's increasing dataset commit version. The pre-release `native/1` had an unused fixed `pid` column; reprovision rather than mixing layouts. Archive range receipts are [transaction metadata](storage/native/README.md), not columns or extra trace rows.

## What Rust `tracing` actually records

**All seven ordinary event/span observation kinds are implemented** for a capture layer on the supported `Registry` (`tracing` 0.1.44, `tracing-core` 0.1.36, `tracing-subscriber` 0.3.23 in the [lockfile](Cargo.lock)). The following rules describe callbacks that reach the layer, pass routing, and survive publication. [Callback code](capture/src/capture.rs) · [routing and dispatch boundaries](capture/routing.md) · [review with real filter and link examples](design/tracing/observation-review0.gpt62a.md).

| Produced kind | How to interpret it |
|---|---|
| `event` | The supplied fields and metadata. Use `parent_id`, not `span_id`, to find its enclosing span. An explicit root has no parent. |
| `span_open` | New span key, resolved parent, initial values. A declared `field::Empty` has no supplied value. |
| `span_update` | Delta from one nonempty `Span::record` callback. Two recordings of the same value are two occurrences. Empty input makes no update; mapping away all fields of a nonempty update can leave an update with empty `fields`. |
| `span_enter`, `span_exit` | Each observed execution transition on the callback thread. A span can be entered repeatedly or on different threads. |
| `span_follows_from` | **Subject B follows from related A**. Several predecessors and repeated edges are legal. This does not change B's structural parent. |
| `span_close` | Final release of a tracked span; dropping an enter guard produces an exit instead. A process crash or rejected observation can leave no close row. |
| `producer_start`, `producer_stop` | Optional product markers (off by default), with null callsite, span and thread columns. Start can carry configured text descriptors and one opt-in `process.pid` (`u64`); stop denotes orderly shutdown. Discovery works without either. |

For example, if `request` is span 4 and child `db` is span 9, an event inside `db` has `(span_id=null, parent_id=9)`. If `db.follows_from(cache)` and `cache` is span 3, the edge has `(span_id=9, parent_id=4, related_span_id=3)` in the same run. To query all activity **of** `db`, select its subject rows; to include events **inside** it, also select `kind='event' AND parent_id=9`. Constrain both predicates to the same `capture_id`, then order by `producer_seq`.

**Limits of the coverage claim:**

- Span clones and subscriber ID changes preserve identity where resolvable; they do not each emit a row. Callsite registration, filter/interest decisions and `current_span` queries are subscriber mechanics, not stored observations. `#[instrument]` and instrumented futures use the ordinary span/event callbacks; the table does not contain a function invocation ID, poll ID, executor task migration record, callsite inventory, or full snapshot of declared-but-unset fields.
- An explicit parent or predecessor must come from the **same live dispatch**. A foreign raw ID can alias an unrelated local span. The related pair can *represent* another run, but the native hook cannot infer remote provenance or distributed trace IDs. A subscriber filter can suppress the entire edge callback; if only capture routing excludes its predecessor, a delivered edge can have a null endpoint. A missing open does not invalidate later rows referring to the tracked key.
- `tracing` supplies some values as representations. A `?Debug`, `%Display`, or [`Visit::record_error`](https://docs.rs/tracing-core/0.1.36/tracing_core/field/trait.Visit.html#method.record_error) field can yield bounded text or an omission. The last uses the upstream display fallback; we neither visit `Error::source()` nor encode an error type or cause graph. There is no structured `valuable` tree codec. Numeric types are the visitor's types (e.g. `u32` arrives as `u64`), not a reflection of the original Rust type.
- Completeness of *kinds* is not lossless instrumentation. Filters and reentrant suppression can prevent observation; a bounded, nonblocking queue can reject a whole event. Such an event has no sequence. Conversely, an existing row can lack a field. Under these conditions, `close − open` is not measured busy time, and two adjacent per-run sequences do not prove every application callback was captured.

## Field layouts and wire examples

The default `list-struct/1` is a non-null list of non-null `item` structs. Each item has a required `name: Utf8` and **exactly one** populated value slot; its other value slots are null. The name is application data, independent of the slot name. The stock slots are `text: Utf8`, `bool: Boolean`, `i64: Int64`, `u64: UInt64`, `f64: Float64`, `bytes: Binary`, `i128: Utf8`, `u128: Utf8`, and `omitted: Utf8`. The wide integers use canonical decimal strings. `list_struct(custom)` adds nullable slots to this set; `list_struct_slots(slots)` selects **exactly** 1–31 nullable value slots, which can include supported scalar types and `Decimal128(precision,scale)`. No `omitted` slot is required. See [schema binding and bounds](storage/native/src/wire.rs) and the [runtime mapper example](capture/README.md#opaque-and-typed-fields).

`tagged-jsonb/1` instead stores a real `lance.json` extension over `LargeBinary`: an ordered array of `[name, slot, value]` triples using the stock tags. For example, `[["n","i64",7],["n","u64",7]]` preserves two occurrences, their order and their signedness. Bytes are lowercase hex; `i128`/`u128` are decimal strings; finite `f64` except negative zero are numbers, while negative zero and nonfinite values use 16 hex digits of the original bits. Custom typed slots, including decimals, belong to the list layout. A Lance scan can expose JSON as `arrow.json` text; the native reader handles both representations.

The mapper runs on the emitter and chooses field order, repetition, conversion and rendering; it cannot set fixed columns. Current bounds include 16 field occurrences, 128 bytes per field name, 1,024 per text value, 256 per byte value and a 64 KiB validated payload limit. An incompatible emission can increment a field counter and produce an `omitted` item, or simply leave that item absent on a narrow layout. Mapping runs before queue admission: omission counts are **not** a ledger of durable rows. Oversize input can reject a whole row. See the [drop and field counters](capture/README.md#why-rows-were-dropped).

The [CLI JSONL frame](reader/README.md#command) is a third representation: `advance` carries the occurrence and source, `row` carries the observation, and every float is rendered as exact hex bits. Writing a complete frame offers it; only the caller advances its bookmark after acceptance. For proposed extensions and compatibility gates see the [roadmap](ROADMAP.md).
