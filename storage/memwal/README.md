---
type: ImplementationReceipt
title: Local MemWAL port
description: Storage contract, semantic differences from Journallogue, and independent-process qualification of the byte-batch adapter.
resource: /storage/memwal/README.md
status: local-process-kill-qualified
generated: { by: 'model:openai/gpt-6.2-astra#xhigh', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddef207cfffe8OAl0jZktELvGq', title: Port the local writer and tailer, qualify the standalone crate and use it for sealed tracing batches }
  - { resource: 'opencode://ses_dde5b54a0ffefdBmEOPyMVesmK', title: Add check-only single-entry scan for sealed trace history without changing framing }
  - { resource: 'https://github.com/rektide/journallogue/tree/6923abad8f309eaeb40d50ebfeceb22b4d7f7913/storage/memwal', title: Stage 1 source, Rust process harness and receipt }
  - { resource: 'https://github.com/rektide/journallogue/blob/3809ab395e48a0c351961a7eda560c93d1a14c5f/ingest/cli/README.md', title: Stage 2 command and native restart evidence, outside this port }
  - { resource: 'https://github.com/rektide/journallogue/blob/0171fd9f39d4efa7cef5951f1fddccaa05e4c6c2/design/ingest/wal-protocol0.gpt62s.md', title: WAL-first protocol and proposed lifecycle }
  - { resource: 'https://github.com/rektide/journallogue/blob/0171fd9f39d4efa7cef5951f1fddccaa05e4c6c2/design/ingest/memwal-followers0.gpt62a.md', title: Earlier follower research and Python probe }
---

# Local MemWAL port

This receipt describes `tracing-lance-memwal` at the storage boundary. The [application layer](../../capture/README.md) now uses one such shard per sealed tracing batch and owns the separate table, global ordinals and whole-segment reclamation. Those higher-level guarantees do not apply to a bare `Writer` in this crate.

One successful `append` accepts one complete, nonempty batch. Acceptance is the conditional creation of a raw Lance IPC object, not a base-table commit, a trace event, or an update to a second log. Two equal payloads at different ordinals are two rows.

## Use

Call from a blocking thread, outside a Tokio executor. Supply two independently configured, distinct non-nil UUIDs: a generation and its one segment/shard. Initialize a **new** canonical absolute root once under an operator-controlled parent. Never initialize as a fallback when open fails.

```rust
use tracing_lance_memwal::{Error, Feed, Reader, Writer, initialize};
use std::path::Path;

fn round_trip(new_root: &Path, feed: Feed) -> Result<(), Error> {
    initialize(new_root, feed)?;
    let mut writer = Writer::open(new_root, feed)?;
    writer.append(&[b"one", b"\x00\xff"])?;
    let head = Reader::open(new_root, feed)?.scan(|entry| {
        assert_eq!(entry.first_ordinal, 1);
        assert!(entry.rows().eq([b"one".as_slice(), b"\x00\xff"]));
    })?;
    assert_eq!((head.entry_position(), head.ordinal()), (1, 2));
    Ok(())
}
```

`Writer::open` takes an exclusive nonblocking `flock` on the root directory inode **before** scanning and claiming a Lance appender epoch. Epochs aren't lock substitutes. Keep the owner alive until all storage work stops; never fork with a live writer. `Reader::verify` and `scan` don't claim an epoch. A scan enumerates final filenames (bit-reversed positions, not lexical order), verifies the observed prefix from genesis and borrows one decoded entry at a time. Only a successful scan establishes its final head; this is neither a subscription nor an atomic snapshot of an advancing writer.

**Unknown outcome:** `unresolved_write` disables both `head` and `append` on that writer. Drop it on its owner thread or establish the old process has exited. Replacement open verifies the prefix and fsyncs the WAL directory before allowing more writes. While holding the replacement writer lock, compare the expected predecessor, batch boundaries and bytes to `Reader::scan`. If the attempted batch landed, skip it; if proved absent, append only what is missing. If expectations conflict or you lack independent knowledge of the intended input, stop. A position alone does not identify a retry, and nothing here recovers an event the caller never submitted.

`Reader::scan_single` is for callers that already know a shard is sealed and immutable. It refuses any observed final tip other than one **before decoding**; it is not a different envelope or a general subscription. The [history reader](../../reader/README.md) uses it to keep a hot copy to one entry while excluding retirement. Checking final names still requires directory enumeration.

## What crossed the boundary

The source is Journallogue Stage 1 [`c9df3969`](https://github.com/rektide/journallogue/commit/c9df39691637dda4a3a70b4c3d775f94ea6399b3) plus [the root-binding correction `6923abad`](https://github.com/rektide/journallogue/commit/6923abad8f309eaeb40d50ebfeceb22b4d7f7913); the storage subtree was unchanged at integration `0171fd9f`. For the original evidence locally: `git -C ~/src/journallogue show 6923abad:storage/memwal/README.md`. [Local layout and publication](src/local.rs), [guard lifetime, verify-before-open and poisoning](src/lib.rs), and the [test-only PUT barrier and exec harness](src/qualification.rs) derive from those revisions. The lockfile retains their published Lance/lance-io 14.0.3 (defaults off), Arrow 58.4.2 and object_store 0.14.2. Lance still pulls query and HTTP dependencies transitively.

**New private framing:** `tlwal/1` binds the genesis descriptor to both UUIDs, the canonical root path and five directory inodes on one filesystem. [Each storage row](src/envelope.rs) has the two UUIDs, a one-based contiguous `u64` ordinal, and one non-null opaque binary payload. A batch has 1–1,024 rows, at most 1 MiB per row and 4 MiB of payload in total; an empty byte string is a valid row. The fixed columns/offsets fit in the 1 MiB reserve under the 5 MiB IPC cap. Replay checks object size and stream terminator before decoding, then epoch order, schema, row bounds, identities and ordinals. These limits bound the cooperating writer/reader, not hostile IPC. There is no total storage cap.

This framing replaces, rather than generalizes, `jlwal/1` and `journal/1`. It cannot reopen a Journallogue root. There is no scope hash, cursor, end mark, source selection, native clock, field mapping or trace event schema. The [Stage 2 CLI](https://github.com/rektide/journallogue/blob/3809ab395e48a0c351961a7eda560c93d1a14c5f/ingest/cli/README.md) owns exact native restart; its offline journal, origin and CLI tests are **source evidence only**. The earlier Python probe and proposed followers, archive, rotation, compaction, indexing and reclamation are not port qualifications or implemented facilities.

## Publication assumptions

Use only an owner-controlled local Linux tree with protected ancestors. Don't edit, replace, alias, trim or restore the root or bypass the writer. Interrupted genesis is a refusal, not auto-repair. A missing middle entry is detectable; removal of an entire final suffix, including every slot in an otherwise intact directory, is not. There is no external high-water mark.

The [pinned raw appender](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs) uses the generic `file-object-store` dispatch to a rooted `LocalFileSystem::with_fsync(true)`. `PutMode::Create` stages an excluded `#N` name, fsyncs its file, hard-links to the final name **without replacement**, then fsyncs the WAL directory. A separate reader can see the link **before directory sync and before the writer's reply**. The optimized `file` scheme has different staging/position-discovery behavior at this pin; don't substitute it. Process death and lost replies do not qualify power loss, the link-to-directory-sync interval, remote stores, or other filesystems.

## Qualification in this repository

On Btrfs, Linux 7.1.0-debplus.1, Rust 1.99.0, protoc 3.21.12 and Nextest 0.9.122, fmt and all-target Clippy passed. Nextest passed **5/5**; the one ignored function is the exec'd worker entry point. A separate consumer crate ran the public `round_trip` example above against a new disk-backed root with no subscriber.

| Intervention, all with synthetic bytes | Observation here |
| --- | --- |
| Park before conditional PUT; separately park after the synced PUT but before its reply. Check while parked, SIGKILL/reap, check again. | Fresh readers saw seed only in the first case and seed + complete A/B in the second. The rival got `writer_busy`. Neither reader nor rival created a manifest. The replacement compared the actual prefix, appended only missing rows, and left published objects byte-identical. Injected `#1` residue consumed no position. |
| Lose the reply to a successful real PUT. | The original writer refused both head access and another append. Independent replay found A/B exactly once, and the replacement appended C despite B and C having identical bytes. |
| Wrong UUIDs, root aliases, missing/replaced WAL directory, removed middle slot, malformed entries and size boundaries. | Invalid roots/prefixes refused; wrong schema, duplicate ordinal, foreign row identity, multiple batches and oversized payload never reached the callback. A 1,024-row, 4 MiB batch passed; over-limit inputs consumed no slot. Truncated/oversized objects refused recovery. |
| Both publication cuts with TRACE on and off. | The ordinal/byte oracle (including all 70,000 patterned bytes) agreed. No synthetic secret or shard ID in checked logs, including the lost-reply backend error. |

A separate `strace` rerun passed. Both post-visible cuts showed successful `fsync(staged slot 2) → linkat(staged, final) → fsync(wal directory)` and rival `flock` returning `EAGAIN`; four killed producers were reaped. Logs are in project-local `.test-agent/memwal/`. No host journal or service participated.

## Reproduce

From the tracing-lance checkout, on disk-backed Linux with stable Rust, protobuf compiler and lld:

```sh
umask 077
mkdir -p .test-agent/memwal
export TMPDIR="$PWD/.test-agent/memwal"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=4 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
cargo +stable fmt --all -- --check
cargo +stable clippy --locked --workspace --all-targets -- -D warnings
cargo +stable nextest run --locked --workspace
strace -f -qq -yy -s 300 -o "$TMPDIR/syscalls.log" -e trace=flock,link,linkat,fsync,kill,wait4,waitid \
  cargo +stable nextest run --locked -E 'test(=qualification::independent_process_crash_cuts)'
rkt check --okf README.md storage/memwal/README.md
```
