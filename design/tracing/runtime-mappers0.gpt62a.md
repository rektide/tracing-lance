---
type: DesignNote
title: Construct trace mappers and bind them to a Lance table
description: Runtime output declarations, table compatibility, and checked per-value conversions, with a native MemWAL witness.
resource: /design/tracing/runtime-mappers0.gpt62a.md
status: proposed-with-probe
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Test the user's constructor-selected mappings against different destination schemas }
  - { resource: /experiments/field-features/examples/runtime_mappers.rs, title: Same Rust constructor writing to signed and unsigned native WAL destinations }
  - { resource: /experiments/field-features/README.md, title: Separate evidence for reading optional nested children and native WAL schema checks }
  - { resource: /experiments/jsonb-field-features/README.md, title: Tagged JSONB as another representation of field occurrences }
---

# Construct trace mappers and bind them to a Lance table

**A mapper declares the Arrow fields it can produce and supplies the code to produce them.** The application constructs its set of mappers at startup. For example, a caller might promote `bytes_written` to a queryable column, choose an ordered `List<Struct>` mapper for the remaining attributes, and use a custom mapper for request metadata. A different caller can choose [tagged JSONB](../../experiments/jsonb-field-features/README.md) for its attributes. Selection belongs to the constructor, independent of what other applications using the same binary choose.

## Two operations on the same configuration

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

The experiment binds synthetic scalar inputs, not a production `tracing::Visit` implementation. The next useful integration is one real event mapped into a promoted scalar **and** a catch-all field, with an explicit rule for whether the promoted occurrence is also retained in the catch-all. Keep that mapping separate from the core producer and span identities.
