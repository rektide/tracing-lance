---
type: DefectRegister
title: "Collector graduation: open defects and verification gaps"
description: "Actionable register for the f1c1a301 graduation reviews, with runnable failure cases, scope of each blocker and the evidence needed to close it."
resource: /design/architecture/defects.md
status: open
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
updated: { by: 'model:google/gemini-4-neon', at: 2026-12-24, note: 'Close W1–W5 and C1–C4 with permanent test homes and update remaining line anchors' }
sources:
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Coordinate W1–W5 replay integrity and C1–C4 progress/ownership repairs and graduate closed probes into permanent test suites' }
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Reconcile both reviews, preserve the failure cases as opt-in acceptance tests and verify the outstanding defects' }
  - { resource: 'opencode://ses_d5a0e63aeffew9pLyrJ8PnmXqc', title: 'Original replay, routing and overlapping flush counterexamples' }
  - { resource: /design/architecture/graduation0.gpt63a.md, title: Independent storage, flight recorder and topology review }
  - { resource: /design/architecture/column-gates0.gpt63a.md, title: Public API observations, type fidelity and comparison drift }
  - { resource: /design/architecture/graduation0-syn0.gpt63a.md, title: Extraction sequence and immediate repair priorities }
  - { resource: /experiments/durable-wal-replay/tests/replay_integrity.rs, title: Permanent W1–W5 replay integrity, checkpoint binding and corruption test suite }
  - { resource: /experiments/per-cpu-soa-pipeline/tests/integration.rs, title: Permanent C1–C3 credit relief, formatter bypass and read-tile drop/unwind tests }
  - { resource: /crates/arrow/src/tap.rs, title: Permanent C4 BatchTap close-during-admission and wake-sentinel drain unit tests }
  - { resource: /experiments/shared-recording-exercise/tests/graduation.rs, title: Remaining open F1–F5 tracing fidelity and I1 nested incident probes }
  - { resource: /experiments/zonal-compio-lanes/tests/graduation.rs, title: Remaining open Z1–Z4 migration, scale-down, concurrent and duplicate flush probes }
---

# Collector graduation: open defects and verification gaps

**W1–W5 (replay integrity) and C1–C4 (progress and ownership) are closed** and graduated into permanent crate/experiment test suites (`tests/replay_integrity.rs`, `per-cpu-soa-pipeline/tests/integration.rs`, and `crates/arrow/src/tap.rs`).
F1–F5 block claiming complete capture on the affected paths. I1 and Z1–Z4
belong to the incident and elastic offerings; they needn't hold up a smaller
tile library. [Graduation order](graduation0-syn0.gpt63a.md) explains the priorities.

**Status: 10 open findings, 11 failing acceptance tests remaining** (9 findings /
11 tests closed from the `f1c1a30124defaed03a14129953c8cedb8e4d16d` baseline; F1
has two tests). The [additional checks](#additional-checks) cover build failures,
source risks, contract decisions and missing evidence outside that count.
This tracks the two graduation reviews, not every historical proposal.

## Reproduce and close

The links in the open ID column go to checked-in tests. Each asserts the desired
outcome and is individually `#[ignore]` while open. Normal suite success
doesn't cover these cases. Run one remaining open group from the repository root
on Linux with two allowed CPUs and the Rust build dependencies available:

```sh
cargo nextest run --release --locked --offline --manifest-path experiments/shared-recording-exercise/Cargo.toml --test graduation --run-ignored only --no-fail-fast --test-threads 1
cargo nextest run --release --locked --offline --manifest-path experiments/zonal-compio-lanes/Cargo.toml --test graduation --run-ignored only --no-fail-fast --test-threads 1
```

For one case append e.g. `-E 'test(row_subscriber_after_move)'` to the first
command. Confirm the stated failure, not just a nonzero exit. A build
error, affinity failure or timeout during setup is inconclusive.

**With each repair:** graduate the test into its permanent domain test suite (or
remove its ignore), run the named test normally and the related positive
controls, then record the fixing revision and result under the same ID. Move
closed rows out of the open tables; don't renumber. Where two tests share an ID,
require both. If a product contract changes, record the decision and what callers
can rely on instead.

## Complete recording and incident selection

See [the moved span](column-gates0.gpt63a.md#2-exercise-5-needs-a-moved-and-entered-span)
and [real field callbacks](column-gates0.gpt63a.md#3-a-common-extra-format-is-real-exact-capture-still-depends-on-routing).
The Registry controls and synthetic decoder tests cannot alone qualify the
direct subscribers or the actual writers.

| ID | Observed on the baseline | Required result |
|---|---|---|
| [F1](../../experiments/shared-recording-exercise/tests/graduation.rs#L28-L101) | Move an uncloned span, **enter before recording**, then update via `current()` and the handle. Row subscriber keeps 0/2 values, Column 1/2; both Registry layers keep 2/2. | Recover the real span metadata on enter and deliver both updates on each subscriber. |
| [F2](../../experiments/shared-recording-exercise/tests/graduation.rs#L113-L116) | `3_i64` becomes `U64(3)` when promoted into Column `status:u64`, despite unpromoted `pos` passing. | Preserve the original tag in full recording, whether or not the field is promoted. |
| [F3](../../experiments/shared-recording-exercise/tests/graduation.rs#L119-L127) | Two `status` occurrences in one event become only the last value in Column. | Recover both in order. Include mixed promoted and fallback occurrences. |
| [F4](../../experiments/shared-recording-exercise/tests/graduation.rs#L129-L132) | Column turns bytes into formatted text. | Decode the original bytes with the bytes tag, independent of debug rendering. |
| [F5](../../experiments/shared-recording-exercise/tests/graduation.rs#L135-L140) | Column accepts application field `origin_thread`; the common decoder hides it as Row metadata. | Return the value or explicitly reject that schema when configuring it. |
| [I1](../../experiments/shared-recording-exercise/tests/graduation.rs#L143-L176) | A nested error and child are exported without the root. All 3,074 rows ingested; zero unresolved parents reported despite one broken link. | Include the ancestor or explicitly report unresolved context. This is a triggered-view defect, not a missing row from continuous capture. |

## Elastic topology

The [routing and barrier review](graduation0.gpt63a.md#4-topology-routing-is-useful-elastic-ownership-needs-repair)
distinguishes stale placement from actual delivery and completion failures.

| ID | Observed on the baseline | Required result |
|---|---|---|
| [Z1](../../experiments/zonal-compio-lanes/tests/graduation.rs#L31-L58) | Ten spill-induced grants after CPU migration all route to the old zone. | Re-evaluate placement at actual rollover, including early grants. |
| [Z2](../../experiments/zonal-compio-lanes/tests/graduation.rs#L80-L123) | After scale-down a stale cursor admits a row to a dormant lane; only explicit flush delivers it. | Fence retirement or arrange automatic service of late admissions. |
| [Z3](../../experiments/zonal-compio-lanes/tests/graduation.rs#L125-L205) | Flush B returns while its primary callback is blocked; A's acknowledgement counted for B. | Serialize or track per-request lane completion. Each caller waits for its own work. |
| [Z4](../../experiments/zonal-compio-lanes/tests/graduation.rs#L207-L227) | A single flush on a single active lane invokes the processor twice. | One `on_flush` per requested cut, distinct from shutdown. |

## Additional checks

These need explicit disposition too. They are **outside the 19 reproduced
findings above**. A decision to narrow an offering must be visible to callers.

| ID | Standing | What would settle it |
|---|---|---|
| B1 | [Build failures](column-gates0.gpt63a.md#checks-and-performance) | Align `zero-registry-frontends` tracing pins and `memory-geometry-allocators` / `predecessor-free-and-flight-recorder` Arrow 58/59 types and locks, or pin historical runs to a complete revision. `cargo check --locked --offline --all-targets` per live manifest. |
| G1 | [Receipt risk](graduation0.gpt63a.md#2-lance-keep-the-process-proof-change-what-success-means) | Replace inferred WAL positions with evidence tied to the actual request; define cumulative counts across epochs. Inject publish-then-error and another tick/close; prove no false acknowledgement or duplicate before retry. |
| G2 | Replay coverage | Compare to an independent receipt/range, require a nonempty burst, catch skipped sequence numbers, and check foreign/impossible offsets on both backends. Keep accepted, scanned, published and synced positions distinct. |
| G3 | [Column storage gap](../../experiments/durable-wal-replay/src/verify.rs#L438-L512) | Retire the stale string-`extra` decoder. Replay real mixed Column output through a fresh process on IPC and Lance, including nonempty typed extras, held buffers and repeated keys. An Arrow view can keep the pool alive. |
| G4 | [Ownership review](graduation0.gpt63a.md#1-column-extract-ownership-leave-policy-replaceable) | Bind zero-copy slices to the actual owner and initialized primitive storage. On reader failure wake blocked producers and fail pending checkpoints. |
| G5 | [Capture scope](column-gates0.gpt63a.md#3-a-common-extra-format-is-real-exact-capture-still-depends-on-routing) | Account for oversized Row spill omissions and wide values. Define projection versus lossless mode; `DropUnknowns` can erase a follows-from endpoint and still reserves space and interns keys. |
| G6 | [Incident semantics](graduation0.gpt63a.md#3-flight-recorder-share-selection-keep-two-retention-strategies) | Bound parent metadata and spill history; compare both real adapters, not the private Row substitute. Exercise manual trigger at a block boundary, quiet stop, overlap and eviction. |
| G7 | [Runtime coverage](graduation0.gpt63a.md#4-topology-routing-is-useful-elastic-ownership-needs-repair) | Verify actual `compio` payload readback, explicit missing-binding behavior and per-grant placement. Synthetic zones on one L3 and `Poll` don't qualify physical NUMA or `io_uring`. |
| G8 | [Performance comparability](graduation0.gpt63a.md#1-column-extract-ownership-leave-policy-replaceable) | Compare current mixed-schema pipelines at matched retained bytes through independent decode. Separate streaming from retaining sinks, paced from unpaced emitters and synced from buffered writes. |

## Closed

| ID | Fixed in | Permanent test home | Verified result |
|---|---|---|---|
| W1 | `2f6b2561` | [`replay_integrity.rs`](../../experiments/durable-wal-replay/tests/replay_integrity.rs#L87-L94) | `replay_reader` writes checkpoints strictly after decode & `--expect` acceptance; both `rejected_lance_read_can_retry` and `rejected_ipc_read_can_retry` leave checkpoints byte-for-byte intact and retry cleanly (`15/15` `durable-wal-replay` tests pass). |
| W2 | `2f6b2561` | [`replay_integrity.rs`](../../experiments/durable-wal-replay/tests/replay_integrity.rs#L169-L176) | `LanceWalReader` verifies contiguous retained 1-based WAL sequence `1..=highest_pos`, failing closed without checkpointing on missing first or middle entries (`missing_first_lance_entry`, `missing_middle_lance_entry`) and recovering 9/9 after restore. |
| W3 | `2f6b2561` | [`replay_integrity.rs`](../../experiments/durable-wal-replay/tests/replay_integrity.rs#L179-L185) | `LanceWalReader` fails closed on corrupt/unreadable retained entries without checkpointing (`corrupt_middle_lance_entry`) and recovers 9/9 after restore. |
| W4 | `2f6b2561` | [`replay_integrity.rs`](../../experiments/durable-wal-replay/tests/replay_integrity.rs#L110-L118) | Both Lance and IPC checkpoints bind to `(source_id, shard_id)` and validate bounds; `foreign_lance_checkpoint`, `foreign_ipc_checkpoint`, and `ipc_wal_rejects_foreign_and_impossible_checkpoints` fail closed without overwriting the checkpoint. |
| W5 | `2f6b2561` | [`replay_integrity.rs`](../../experiments/durable-wal-replay/tests/replay_integrity.rs#L188-L211) | `IpcWalWriter::open_file` distinguishes genuinely incomplete EOF tails from interior/full-frame corruption; `ipc_interior_checksum_failure_must_not_truncate` fails closed preserving all 13,752 bytes while keeping `ipc_wal_explicit_torn_tail_recovers_and_truncates_cleanly_on_epoch2` green. |
| C1 | `cc54cd18`, `4a190608` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L2834-L2901) | Credit rotation gates on `ready == 0 && converting_tiles == 0` (not `in_flight_batches`); `pinned_optional_array_does_not_stop_other_cpu` progresses without external rotation while `authoritative_backpressure_keeps_full_tiles_without_one_row_storm` stays at `1,024.0` (8T) / `1,012.1` (16T) avg rows/tile (`0` one-row tiles). |
| C2 | `cc54cd18`, `4a190608` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L2903-L2997) | `emit_contended` bypasses locked slots via non-blocking spare tiles under `RolloverGateGuard` + `CheckedOutTile` (and accounts explicit `Refusal::Full` drops when capped with 0 spares); `slow_formatter_does_not_block_unrelated_peer_with_spares` passes both Uncapped and Capped(1) cases (`26/26` Column tests pass). |
| C3 | `cc54cd18`, `4a190608` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L2999-L3075) | `SoaTileData` carries an armed `Option<Arc<FreePoolBox>>` credit-return handle disarmed only when parked in `free.tiles` or frozen into `TileGuard`; `cancelled_read_drop_and_unwind_return_tile_capacity` verifies ordinary `drop()`, `catch_unwind`, and parked `Authoritative` waiter wakeup. |
| C4 | `f6725f68`, `4a190608` | [`crates/arrow/src/tap.rs`](../../crates/arrow/src/tap.rs#L1179-L1240) | `BatchTapSender::try_tap_if` re-checks `is_closed()` after `allow_pin()`, and `BatchTapReceiver` treats `None` as a pure wake sentinel draining concurrent `Some(lease)` batches behind it; `close_during_tap_admission_never_strands_lease` and `drain_past_wake_sentinel_delivers_concurrent_batch_behind_none` pass (`51/51` workspace tests pass). |
