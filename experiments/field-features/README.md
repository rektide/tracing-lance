---
type: Experiment
title: Feature-width compatibility of tracing fields in Lance 14.0.3
description: Separate Cargo builds omit disabled List<Struct> children on write and read across widths in both directions, via a Lance base scan and retained native WAL.
resource: /experiments/field-features/README.md
status: tested-at-pin
generated: { by: 'model:openai/gpt-6.2-sol', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd5547820ffeNbLu3EH7ipJmU0', title: Run the six feature builds and inspect base projection, retained WAL, and mixed-width appends }
  - { resource: /experiments/field-features/src/main.rs, title: Fixture and assertions }
  - { resource: /experiments/native-memwal-read/Cargo.lock, title: Checked-in dependency graph used to seed this experiment's lockfile }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/scanner.rs#L1842-L1880', title: Native projection by partial schema at the crate pin }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/write/insert.rs#L365-L380', title: Base append allows missing nullable fields in schema comparison }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/write.rs#L1893-L1926', title: Native MemWAL validates live batches against the established table schema }
---

# Feature-width compatibility of tracing fields in Lance 14.0.3

**Reads work in both directions, but compatible reads do not imply compatible
writes to an existing table.** Match supported children by name against the
stored schema. For each list slot, emit an occurrence only when a supported value
is present. Do not drop its parent event row, turn unsupported values into
defaults, or reduce the list to a map.

## Run

From the repository root on Linux, with Rust, a C/C++ toolchain, `protoc`, and lld:

```sh
experiments/field-features/run.sh --offline
```

Omit `--offline` if dependencies are not cached. The runner uses the checked-in
[lockfile](Cargo.lock) with `--locked`, reuses the root `target/`, and preserves
six separately built executables. Builds and table operations use disk-backed
scratch under `.test-agent/field-features/` in this checkout. The scratch run
directory is removed on exit. No product code or SQLite is involved.

## Read results

Observed on 2026-11-30 with `rustc 1.102.0-nightly` (`bdf712ee8`), Linux/Btrfs
`file://`, Arrow 58.4.2 and Lance 14.0.3 (`c7dc014f`, from `.cargo_vcs_info.json`).
Base files were Lance v2.2. Each tier has five rows. The runner checks ordered
vectors of `(row ID, ordered list of (name, typed value))`, not just these counts.

| Narrow build | Actual `attrs.item` children in its new tables | Visible occurrences per row in either direction with wide |
| --- | --- | --- |
| `list-struct` | `name: Utf8`, `text: Utf8` | `3,0,0,0,0` |
| `i64` | baseline + `i64: Int64` | `6,0,1,0,0` |
| `u64` | baseline + `u64: UInt64` | `5,1,0,0,0` |
| `f64` | baseline + `f64: Float64` | `4,0,0,1,0` |
| none | no `attrs` column | `0,0,0,0,0` |

Wide (`i64,u64,f64`, each implying `list-struct`) wrote deliberately reversed
children: `f64: Float64`, `u64: UInt64`, `i64: Int64`, `text: Utf8`, `name: Utf8`.
Wide-to-wide yielded `9,1,1,1,0`. The fixture includes repeated names across
types, exact duplicates, an empty string, negative `i64`, `u64::MAX`, signed and
unsigned zero, two fractional `f64` values, rows with only one numeric kind,
and an intrinsically empty list. Unsupported values are never cast into another
kind. Narrow writers omit the disabled children in the Arrow input, not just
their values. The reader checks the reopened manifest, the base file's
field-to-column mapping, full scan output, and the retained WAL batch schema.

### Where the work happens

- **Base, full read:** `Dataset::scan` loads the full writer layout; the app skips
  unsupported occurrences while decoding. The reader's features do not remove
  Lance's or Arrow's underlying ability to decode the unsupported column types.
- **Base, native projected read:** intersect locally supported names with the
  reopened writer schema, select paths such as `attrs.item.name` using
  `ds.schema().project(...)` and pass that partial schema to
  `scan.project_with_schema(...)`. The result carries only selected children, but
  still has the writer's list offsets. For wide-to-text those offsets remain
  `[0,9,10,11,12,12]`, while the app emits `[3,0,0,0,0]` occurrences per row.
  Native projection does **not** remove slots. A blind wide schema projection
  against the narrow list tables was rejected (`Attempt to project non-existed
  field`); the schema intersection avoids requesting those missing children.
  This used the schema API, not expression-based `scan.project(...)`.
- **Base I/O observation:** On this tiny wide file the Lance scan callback
  reported 3 requests and 5,853 bytes both for full reads and for each narrow
  nested projection. The `id`-only projection reported 3 requests and 2,873
  bytes. These are Lance plan I/O counters, **not** device-byte traces. Child
  selection in the returned Arrow schema did not show byte savings for nested
  projection here; this is not a claim about larger files, remote reads, or cache
  behavior.
- **Native retained WAL:** `ShardWriter::put` acknowledged a durable write;
  `abort()` avoided publishing an SSTable. The separate reader confirmed zero
  SSTables and a zero replay watermark, used `WalTailer::read_entry`, and decoded
  the complete returned WAL batch with the same name-based occurrence logic. No
  native projection or I/O saving is claimed for this path.

## Direct writes to an established table

The append probe used fresh, normally ordered tables distinct from the reversed
read fixture. Both used the same `id` and baseline fields; the only difference
was the three nullable numeric children. No schema migration or manual adapter
was used.

| Incoming build → established table | `Dataset::append` (base) | `ShardWriter::put` (native WAL) |
| --- | --- | --- |
| text → wide | Accepted; appended file omitted numeric columns, which read back as nulls under the unchanged wide schema | Rejected by logical schema validation |
| wide → text | Rejected: input had extra children | Rejected by logical schema validation |

The live WAL validation checks type compatibility against the established
`List<Struct<…>>`, so neither incoming list type matches. No rejected put
produced data in its shard. This is not a blanket ruling on schema evolution,
native SSTable publication, mixed builds sharing the capture root, or appending
after explicitly adapting batches to the established schema.
