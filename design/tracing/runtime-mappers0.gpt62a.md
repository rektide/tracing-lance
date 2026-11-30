---
type: DesignNote
title: Construct trace mappers and bind them to a Lance table
description: Runtime output declarations, table compatibility, and checked per-value conversions, with a native MemWAL witness.
resource: /design/tracing/runtime-mappers0.gpt62a.md
status: design-discussion-with-probe
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Test constructor-selected mappings and simplify the application interface to schema inspection, checks and callbacks }
  - { resource: /experiments/field-features/examples/runtime_mappers.rs, title: Same Rust constructor writing to signed and unsigned native WAL destinations }
  - { resource: /experiments/field-features/README.md, title: Separate evidence for reading optional nested children and native WAL schema checks }
  - { resource: /experiments/jsonb-field-features/README.md, title: Tagged JSONB as another representation of field occurrences }
---

# Construct trace mappers and bind them to a Lance table

**Proposal: configure the layout of the application `fields` payload once, then register field callbacks.** Capture owns the rest of the trace row (kind, identities, time, and so on). A callback receives one tracing field and its value and may emit a mapped field or skip it. Its output is confined to that payload. A general row hook would be a separate proposal. A new table with a custom typed layout needs the list of possible output slots once for the whole capture; an existing table already carries that information. The same field name may occur repeatedly or have different types across events.

### Example: an app stores byte counts as signed integers

```rust
// Proposed API, not shipped. Shared schema for all field callbacks.
let fields = Fields::list([Field::new("i64", DataType::Int64, true)]);
// The list already supplies the attribute name. This emits ("bytes", 42_i64).
mappers.on_u64("bytes", |field, n, out| out.emit(field.name(), i64::try_from(n)?));
```

**Optional setup helpers.** An app may inspect the stored or planned field layout. `fields.require_slot("i64", DataType::Int64)?` asserts that the destination has that output slot; it says nothing about whether any event has an input named `bytes`. Return a `Result` with the path and expected/actual types, so the app can fail startup or choose another mapping. Neither inspection nor a per-callback list of possible outputs is required for registration.

**Default vs checked.** By default, run the callback and let the ordinary field writer encode its output. No callback introspection, trial execution or independent output audit. The field writer still cannot write an undeclared type or an invalid Arrow batch. For checked mode, propose a diagnostic wrapper around the same field writer: check each attempted emission against the layout and report the mapper, input field name, attempted output type and available slot types at that point. For example: `bytes mapper, input bytes: emitted Utf8; available: Int64`. Both modes invoke the callback once; conversion overflow and deliberate skips remain separate from schema mismatches. The diagnostic need not log the field value. This optional wrapper describes actual emissions; it cannot predict an unexercised branch.

The general slot check can accept an Arrow `Field`, including parameters (such as decimal precision and scale) and nested children. For example an app can map `price = "12.30"` to `Decimal128(18, 2)` under its chosen rounding/error policy. `tracing::Visit` limits which input representations a callback sees; an opaque `Debug` representation does not give the callback access to the original Rust object.

Base-table feasibility check: PyLance 14.0.3 on disk round-tripped `Timestamp(Microsecond, UTC)`, `Decimal128(18, 2)` and `List<Struct<name: Utf8, score: Float32>>` together with equal schemas and values. This checks those output types in Lance, not their integration into the capture writer or every Arrow type in MemWAL.

This follows the capture error model: incompatible schema is a setup error; [row-drop accounting](../../capture/README.md#why-rows-were-dropped) applies only when a row was actually rejected. The working-tree opaque formatter is a narrower callback precedent: if formatting a field fails it can record an omission and keep the row. A numeric overflow is a conversion failure, not a formatting error. An app can choose to omit that field or reject the row under its mapping policy. The field callback does not return a `Result` to the original `tracing` macro.

The earlier constructor experiment below tested **automatic selection** among declared alternatives. Its evidence about Lance batch compatibility is useful independently of whether apps want that convenience.

## Earlier experiment: two operations on the same configuration

- **Create:** collect the declared outputs, taking each mapper's preferred representation. Generate a concrete schema before the first event. A catch-all attribute mapper owns its whole nested field, including the item layout; encountering a new *attribute name* does not require adding a column. Reject colliding output names. A mapper that needs multiple columns to represent one value should offer them as a group so the binder accepts the whole representation together.
- **Bind:** inspect an existing table's logical Arrow fields. Match by name and structure (type, nullability and relevant extension metadata); choose only representations the mapper explicitly offers. Build batches in the table's order, including typed null arrays for otherwise unused nullable outputs. A required table column without a provider, or a required mapper output without a destination, is an error. Report the conflicting path, actual type and allowed representations before claiming a WAL shard. This check can be run without writing. If the table schema changes, bind again before using it.

Binding chooses **one encoder per output for this table**, not a new type per event. A mapper can prefer `UInt64` for `bytes_written` and explicitly accept `Int64` with a checked conversion. An event with `7_u64` fits either; `u64::MAX` fails the signed encoder. Successful binding means the mapper knows *how* to write the target, not that every future input will fit. The default should report an unrepresentable value before WAL submission. A user who wants omission may configure that policy deliberately. Converting `7_u64` into a signed column preserves its value but loses its original visitor kind; a mapper that needs that distinction must keep separate slots or tags.

Read policy is separate. A consumer can choose its decoders and intersect them with the actual stored fields. It can omit unsupported attributes while preserving row identity, order, and the other attributes, as shown in the [cross-build read trial](../../experiments/field-features/README.md#read-results). Unknown application data is different from a missing column needed to interpret the source position.

## Executed example

The [standalone probe](../../experiments/field-features/examples/runtime_mappers.rs) uses an ordered list of `(Arrow Field, encoder closure)` choices per output. It exercises top-level scalar binding, including a caller-supplied text encoder. With **one binary, no numeric Cargo features**, it opened three real Lance 14.0.3 destinations:

| Destination | Result |
|---|---|
| New table, schema generated from the constructors | `WalTailer` read back `UInt64` values `7` and `u64::MAX`. A negative input failed before submission. |
| Existing `Int64` column, different field order and an extra nullable column | The explicitly permitted signed encoder wrote `7` and `-1`; the extra column was all nulls. `u64::MAX` failed before submission. |
| Existing `Float64` column | No configured encoder matched. Binding failed; no writer shard existed afterwards. |

Reproduce from the root using the experiment's locked manifest and disk-backed scratch:

```sh
mkdir -p .test-agent/runtime-mappers
d=$(mktemp -d "$PWD/.test-agent/runtime-mappers/run.XXXXXXXX")
TMPDIR="$d" CARGO_TARGET_DIR="$PWD/target" RUSTFLAGS='-C link-arg=-fuse-ld=lld' \
  cargo run --locked --offline --manifest-path experiments/field-features/Cargo.toml \
  --no-default-features --example runtime_mappers -- "$d"
```

The experiment binds synthetic scalar inputs, not a production `tracing::Visit` implementation. The next useful integration is one real event with two mapped fields, including a checked-mode mismatch on one of them; verify which field was omitted, that the other survived, and that an accepted row did not increment the row-drop counter.
