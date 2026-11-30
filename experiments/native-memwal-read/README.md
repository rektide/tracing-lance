---
type: Experiment
title: Native Lance MemWAL live-read probe
description: A standalone live writer, LSM scanner, and external WAL-tail read at Lance 14.0.3.
resource: /experiments/native-memwal-read/README.md
status: draft
generated:
  at: 2026-11-30
  by: model:openai/gpt-6.1-terra
sources:
  - resource: "opencode://ses_ddb609eb7ffexO5HCXcqryPASk"
    title: Execute the base-only version and stable row ID control
  - resource: "opencode://ses_dd5f4410effem93Y64Qeq0gmRU"
    title: Implementation and execution of this probe
  - resource: "https://docs.rs/lance/14.0.3/lance/dataset/mem_wal/"
    title: Lance 14.0.3 MemWAL API (also inspected local crate source)
---

# Native MemWAL live-read probe

Standalone Rust experiment, not a product integration. It uses Lance and
`lance-io` exactly 14.0.3, Arrow 58, a local filesystem object store, and a
single shard. The lockfile fixes transitive dependencies. It does not use
SQLite or other experiments.

## Run

From the repository root, with Rust, Cargo, a C/C++ toolchain, `protoc`, and
lld installed (the build can be large):

```sh
mkdir -p .test-agent/native-memwal-read
TMPDIR="$PWD/.test-agent/native-memwal-read" \
CARGO_TARGET_DIR="$PWD/target" \
RUSTFLAGS='-C link-arg=-fuse-ld=lld' CARGO_BUILD_JOBS=2 \
cargo run --locked --manifest-path experiments/native-memwal-read/Cargo.toml
```

The temporary dataset is uniquely created inside `TMPDIR` and removed when the
program exits normally. Target reuse and linker settings are optional; the
disk-backed scratch location is intentional. `--offline` also works when the
locked dependencies are already cached.

## What it checks

Two durable `ShardWriter::put` calls write distinct primary-key occurrences with
equal payloads; no later put or forced freeze precedes the checks. The writer's
manifest must contain no SSTables. A fresh-tier `LsmScanner`, supplied with
the writer's `in_memory_memtable_refs`, filters on the shared payload and must
return both occurrences, including the final put. A separately launched child
process opens the persisted shard manifest and constructs a fresh-tier scanner
without in-memory references: it must return zero rows. The child independently
uses `WalTailer` to read the stored raw WAL entries and must see both puts.
The writer remains alive throughout the child read; the parent calls `abort`
only after the checks.

The manifest-only scan is not an automatic WAL-replaying independent reader.
Raw WAL entries are not a logical LSM query: this probe does not implement
replay, deduplication, deletes, concurrent snapshot consistency, base-table
merge, crash recovery, or production cross-process follow semantics. No base
dataset is created at all; the no-SSTable assertion is the stronger concrete
condition for this fresh-tier scenario, not a measurement of eventual base
materialization. The result is local-filesystem evidence for this configuration,
not a general visibility or durability guarantee for every object store.

## Observed run

On 2026-11-30, Linux, rustc 1.102.0-nightly, with cached dependencies,
the probe completed successfully with `--offline` and printed:

```text
live LSM: [(1, "identical"), (2, "identical")]; SSTables: 0
external process manifest-only LSM: 0; SSTables: 0
external process raw WAL positions 1..3: [(1, "identical"), (2, "identical")]
```

The WAL position range is a run-specific observation, not a promised layout.

## Archive-only control

The [base version example](examples/base_versions.rs) creates an ordinary dataset with stable row IDs enabled and a single user column, `message`. It appends two identical messages in version 2, drops the writer, opens a new dataset handle, pins version 2, and asks for rows created in `(1,2]`. Both messages came back; their native `_rowid` values were 1 and 2 in this run. The schema supplied no occurrence key. The same version applied to both rows: it suffices to mark a whole commit as processed, but by itself it doesn't say which of the two a consumer last handled. This control uses an explicit base append; it does not demonstrate WAL-to-base identity transfer.

Reproduce with `--example base_versions` appended to the Cargo command above. The recorded run linked the example against the existing pinned Lance 14.0.3 dev artifacts with Rust 1.99.0 and lld, using a disk-backed temporary root.
