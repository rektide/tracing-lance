---
type: DefectRegister
title: "Collector graduation: open defects and verification gaps"
description: "Post-graduation findings at b784ed44, closure tests, remaining qualification gaps and the history of the original nineteen repairs."
resource: /design/architecture/defects.md
status: open
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
updated: { by: 'model:google/gemini-4-neon', at: 2026-12-24, note: 'Close W6, W7, W8, G1, and G2 in crates/lance (c7887e6a)' }
sources:
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Coordinate W1–W8, C1–C4, Z1–Z4, F1–F5, I1 repairs and graduate crates/{column,lance,flight-recorder,topology}' }
  - { resource: /crates/lance/tests/replay_integrity.rs, title: 'Graduated trace-lance W1–W4, W6–W8, G1 and G2 replay integrity and ownership suite' }
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Preserve the original acceptance cases, run the graduated suites and probe the new ownership, scope, field and lifecycle boundaries' }
  - { resource: /design/architecture/after-graduation0.gpt63a.md, title: 'Observed schedules, source locations, controls and test limits at b784ed44' }
  - { resource: /experiments/shared-recording-exercise/Cargo.toml, title: Current comparison dependencies }
  - { resource: 'opencode://ses_d5a0e63aeffew9pLyrJ8PnmXqc', title: 'Original replay, routing and overlapping flush counterexamples' }
  - { resource: /design/architecture/graduation0.gpt63a.md, title: 'Independent storage, flight recorder and topology review' }
  - { resource: /design/architecture/column-gates0.gpt63a.md, title: 'Public API observations, type fidelity and comparison drift' }
  - { resource: /design/architecture/graduation0-syn0.gpt63a.md, title: Extraction sequence and immediate repair priorities }
  - { resource: /crates/column/tests/column_suite.rs, title: 'Graduated trace-column ownership, policy, credit and fidelity test suite' }
  - { resource: /crates/lance/tests/row_and_column_qualification.rs, title: 'Graduated trace-lance Row and Column SIGKILL, WAL-only and MemTable qualification suite' }
  - { resource: /crates/flight-recorder/tests/flight_recorder_suite.rs, title: Graduated trace-flight-recorder Row and Column incident-selection and budget test suite }
  - { resource: /crates/topology/tests/topology_suite.rs, title: 'Graduated trace-topology placement, Z1–Z4 elastic and panic-failure test suite' }
  - { resource: /crates/topology/tests/compio_suite.rs, title: Graduated trace-topology compio Arrow IPC readback and missing-binding test suite }
  - { resource: /experiments/durable-wal-replay/tests/replay_integrity.rs, title: 'Permanent W1–W5 replay integrity, checkpoint binding and corruption test suite' }
  - { resource: /experiments/per-cpu-soa-pipeline/tests/integration.rs, title: 'Permanent C1–C3, F1–F5 and I1 Column credit, policy and incident tests' }
  - { resource: /crates/arrow/src/tap.rs, title: Permanent C4 BatchTap close-during-admission and wake-sentinel drain unit tests }
  - { resource: /crates/capture/src/subscriber.rs, title: Permanent F1 Row moved-span metadata recovery unit test }
  - { resource: /experiments/shared-recording-exercise/tests/scorecard_tests.rs, title: Permanent cross-assembly F1–F5 and I1 parity tests }
  - { resource: /experiments/zonal-compio-lanes/tests/integration.rs, title: 'Permanent Z1–Z4 migration, scale-down, concurrent and duplicate flush tests' }
---

# Collector graduation: open defects and verification gaps

**The [original nineteen](#closed) plus W6–W8 (`c7887e6a`) are closed for their reported schedules.**
Their 22 probes from `f1c1a301` moved to domain suites. At `b784ed44` all
four crates have permanent homes. The new [assessment](after-graduation0.gpt63a.md)
found additional schedules and limits on what callers can infer from success.
With **W6–W8** closed in `crates/lance`, the next open groups are **F6–F9**
(recording scope & Row field ordering), **I2–I4 / C5** (Column recorder & tap
EOF), and **Z5–Z6** (`compio` local lifecycle).

## Reproduce and close

These are **open**. Each row is a regression test to add to the maintained
crate. The linked review records the observations and parameters. C5 and
F8 used controlled interleavings or counter seeding; the rest used public
APIs. F6 and Z5 describe ambiguous interfaces, not lost storage bytes.

### Complete recording and incident selection

[Run and subscriber evidence](after-graduation0.gpt63a.md#fix-alongside-it-the-recording-needs-a-scope)
· [field evidence](after-graduation0.gpt63a.md#fidelity-ask-whether-two-histories-can-still-be-distinguished)
· [recorder suite](../../crates/flight-recorder/tests/flight_recorder_suite.rs)

| ID | Reproduction | Close when |
|---|---|---|
| F6 | Two processes record the same span callsite on one shard. Both error rows have two matching opens after flat decode. | Preserve run scope across flattening or require scoped joins. Find exactly the correct parent after restart, even across a writer epoch change within one capture. |
| F7 | Enter A's span, install B on the same thread, emit an implicit-parent event. B borrows A's parent on both direct subscribers. | Isolate entered context and `current_span` per subscriber. Exercise A → B → A and verify restoration on exit. |
| F8 | Set the ordinal to 0 and `1 << 36` before identical open/error/close sequences. Each direct subscriber repeats its own exported open ID. | Prevent in-run aliasing across ordinal and thread-prefix reuse. Keep a live span across the boundary and verify its updates, links and close. |
| F9 | Reverse signed/unsigned or text/unsigned `status` occurrences in a Row event. Both orders decode identically. | Return each original typed sequence and the correct last occurrence across inline, spill and promoted fields. Include G5 below. |
| I4 | Set the Column manual trigger flag while the worker is idle with retained history and no max age. Output waited for close. | Wake the worker and deliver once before any more input or shutdown, with and without tile aging. |

### Writer progress and ownership

[Lifecycle controls](after-graduation0.gpt63a.md#lifecycle-the-same-pool-has-different-guarantees-under-different-drivers)
· [tap implementation and tests](../../crates/arrow/src/tap.rs)

| ID | Reproduction | Close when |
|---|---|---|
| I2 | A default Column recorder retains both capped tiles. The next error waits for credit from its own trigger. | Clamp retention, copy or reject the configuration. Require progress with a live reader and no manual trigger. Keep the explicit headroom control. |
| I3 | Panic in the spawned Column recorder's export callback. After join the pool still accepted a row. | Abort the abandoned source, wake blocked writers and refuse new offers. Verify the normal drain path separately. |
| C5 | Reserve a tap slot, pause, close, receive EOF, resume send. The send succeeded and the next receive returned a batch. | Once EOF is delivered no later send can succeed. Force the pause on all send paths, count the disposition once, and recover every credit. |

<a id="elastic-topology"></a>

### Topology and cooperative workers

[Local controls](after-graduation0.gpt63a.md#lifecycle-the-same-pool-has-different-guarantees-under-different-drivers)
· [cooperative suite](../../crates/topology/tests/compio_suite.rs).
These cases use the `compio` path, independent of the elastic Row fixes.

| ID | Reproduction | Close when |
|---|---|---|
| Z5 | Fill the bound local slot and remote slot. The third `try_emit_local` reports success and counts a refusal. | Direct callers can distinguish missing binding, full, closed and admitted. Count each refusal exactly once and compare admitted rows with actual IPC. |
| Z6 | After drain-loop exit the local endpoint accepts a row and a new flush stays pending. | Stop closes both admission paths. Pending and late flushes resolve to a covered boundary or an explicit terminal result on stop and I/O failure. |

## Verify permanent suites

From the repository root on Linux with the offline build cache, run **both**
workspaces. The shared exercise is still a comparison against experimental
implementations (B2). The new schedules above are outside these totals.

```sh
cargo nextest run --workspace --locked --offline --release --all-features --test-threads 1
cargo nextest run --manifest-path crates/lance/Cargo.toml --locked --offline --release --all-features --test-threads 1
cargo nextest run --manifest-path experiments/shared-recording-exercise/Cargo.toml --locked --offline --release --all-features --test-threads 1
```

## Additional checks

Use the [verification notes](after-graduation0.gpt63a.md#verification-and-limits)
to interpret the old experiment results. The graduation commits below
establish the listed properties; the new controls qualify their scope.

| ID | Standing | Resolution / What remains |
|---|---|---|
| B1 | **Open** ([build failures](column-gates0.gpt63a.md#checks-and-performance)) | Align historical experiments `zero-registry-frontends`, `memory-geometry-allocators`, and `predecessor-free-and-flight-recorder` to Arrow `59.3.3` / `tracing 0.1.45` (or mark them archived/pinned to their baseline revision). |
| B2 | **Open** | Exercise graduated Column, recorder and topology directly in the [scorecard](../../experiments/shared-recording-exercise/Cargo.toml). Refresh or freeze old WAL and zonal locks; remove the old Column timing race from correctness criteria. |
| G1 | **Closed (`3d8ca9ba`, `c7887e6a`)** | [`crates/lance/tests/replay_integrity.rs`](../../crates/lance/tests/replay_integrity.rs#L597-L832) enforces single-writer directory ownership (`DirWriterLock` + `create_new` metadata, W8) and pre-await tainting on dropped/cancelled `put` futures with reopen reconciliation (W6), alongside sequential error/fault tainting. |
| G2 | **Closed for local retained WAL (`2f6b2561`, `3d8ca9ba`, `c7887e6a`)** | [`crates/lance/tests/replay_integrity.rs`](../../crates/lance/tests/replay_integrity.rs#L834-L1074) verifies prefix `cumulative_rows` including mid-entry cuts and epoch fences (W7) and checks independent expected receipts via `LanceWalReader::replay_covering`, failing closed with `MissingAcknowledgedSuffix` when an acknowledged suffix is hidden and recovering after restore. |
| G3 | **Closed (`3d8ca9ba`)** | [`crates/lance`](../../crates/lance/tests/row_and_column_qualification.rs) retires the stale string-`extra` decoder and qualifies real mixed `trace-column` output (WAL-only zero-copy, live MemTable via `put_detached_batch`, and multi-process `SIGKILL` + Epoch 2 resume) alongside Row. |
| G4 | **Closed for ordinary consumer (`352b02be`)** | [Owner-bound buffer projections](../../crates/column/src/zero_copy.rs) and the ordinary Arrow consumer's abort guard are in place. I3 covers the separate recorder entry point. |
| G5 | **Partial (`352b02be`)** | [Column](../../crates/column/tests/column_suite.rs) preserves `follows_from` under `DropUnknowns`. Row lost 65,536 bytes of required text with zero drops. Check field and aggregate spill limits on both sides of the cutoff. Preserve the field or report a scoped omission that prevents a complete result. |
| G6 | **Shared engine closed (`f5e24606`)** | [Real Row and Column adapters](../../crates/flight-recorder/tests/flight_recorder_suite.rs) share bounded tracking and selection policy. I2–I4 qualify the Column worker. Test [continuous plus incident selection](after-graduation0.gpt63a.md#the-missing-assembly) on the same input. Check that a latency trigger has its required input: [Column scans promoted `latency_us`](../../crates/flight-recorder/src/column.rs#L223-L246), not arbitrary extras. |
| G7 | **Software extraction closed (`e0e7a9b5`)** | [Topology](../../crates/topology/tests/compio_suite.rs) separates placement, propagates elastic worker failure, reads back Arrow IPC and accounts for missing bindings. The new `IoUring` run verified two IPC rows here; Z5–Z6 qualify local operation. Multi-socket locality and performance remain unmeasured. |
| G8 | **Open** ([perf comparability](graduation0.gpt63a.md#1-column-extract-ownership-leave-policy-replaceable)) | Re-run fresh mixed-schema Row vs. Column benchmarks at matched retained-byte budgets through independent decode (separating streaming vs. retaining sinks, paced vs. unpaced, synced vs. buffered) now that all four crates are graduated. |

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
| Z1 | `e3929297` | [`zonal-compio-lanes/tests/integration.rs`](../../experiments/zonal-compio-lanes/tests/integration.rs#L748-L781) | `ZonalCursor` tracks `spill_remaining` and triggers grant-boundary CPU resampling on spill rollovers as well as slot rollovers; `spill_rollover_after_migration` routes all 10 post-migration grants to zone 1 (`12/12` Zonal tests pass). |
| Z2 | `e3929297` | [`zonal-compio-lanes/tests/integration.rs`](../../experiments/zonal-compio-lanes/tests/integration.rs#L802-L863) | `ZonalPool` checks `cursor.lane_id < active_emitter_lanes` on fast path to reroute stale cursors, and `W0` (`adopt_dormant_pending`) drains any late residual leased blocks on dormant lanes automatically; `stale_cursor_after_shrink` passes without explicit flush. |
| Z3 | `e3929297` | [`zonal-compio-lanes/tests/integration.rs`](../../experiments/zonal-compio-lanes/tests/integration.rs#L901-L962) | `ElasticZonePool` tracks per-request `FlushTicket` entries in FIFO `BTreeMap` order so each `flush_all()` waits strictly for its own lane cuts and `on_flush` callbacks; `overlapping_flushes_wait_for_their_own_callbacks` passes. |
| Z4 | `e3929297` | [`zonal-compio-lanes/tests/integration.rs`](../../experiments/zonal-compio-lanes/tests/integration.rs#L972-L988) | Removed duplicate `bundle.processor.on_flush()` after `Cut::drain_all`; `single_flush_callback` verifies exactly 1 `on_flush` per requested cut. |
| F1 | `464a5482`, `5f43dea5`, `2fdd374f` | [`crates/capture/src/subscriber.rs`](../../crates/capture/src/subscriber.rs#L1186-L1250), [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L3101-L3181), [`scorecard_tests.rs`](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L931-L941) | Both `RingweaveSubscriber` and `SoaTracingSubscriber` register span metadata wait-free in `boxcar::Vec` with a 12-bit `meta_id` packed into `tracing::Id` (plus cold overflow map >4,094 callsites); moved uncloned spans entered before recording recover real metadata and deliver both `via_current` and `via_handle` updates (`52/52` workspace, `32/32` Column, `13/13` Exercise tests pass). |
| F2 | `5f43dea5`, `2fdd374f` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L3183-L3264), [`scorecard_tests.rs`](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L952-L955) | Added zero-cost compile-time `IntPolicy` (`StrictInts` default matching `crates/arrow`, `WidenNonNegativeI64` opt-in); `positive_signed_promotion` preserves `status = I64(3)` by default while `int_policy_strict_preserves_signed_and_widen_promotes_non_negative` verifies both consumer policies. |
| F3 | `5f43dea5`, `2fdd374f` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L3266-L3319), [`scorecard_tests.rs`](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L957-L964) | Per-row `promoted_written` and `promoted_spilled` bitmasks preserve exact arrival order for repeated promoted keys (`[U64(1), U64(2)]`) and mixed promoted/fallback pairs (`[U64(1), I64(-3)]` and `[I64(-3), U64(1)]`). |
| F4 | `5f43dea5`, `2fdd374f` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L3321-L3393), [`scorecard_tests.rs`](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L966-L973) | Added zero-cost compile-time `BytesPolicy` (`CaptureBytes` default encoding `{value:02x?}` + `ExtraValueTag::Bytes`, `DropBytes` opt-out); `bytes_keep_their_tag` recovers exact `TypedValue::Bytes([1, 2, 255])` and `bytes_policy_captures_typed_bytes_and_drop_bytes_opts_out` verifies opt-out drops with zero extra storage. |
| F5 | `5f43dea5`, `2fdd374f` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L3395-L3455), [`scorecard_tests.rs`](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L975-L982) | Column validates reserved envelope/duplicate names while permitting application column `origin_thread`, and `try_normalize_column_batches` decodes it as a user field (`origin_thread_is_an_application_field_in_column` passes). |
| I1 | `5f43dea5`, `2fdd374f` | [`per-cpu-soa-pipeline/tests/integration.rs`](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L3457-L3568), [`scorecard_tests.rs`](../../experiments/shared-recording-exercise/tests/scorecard_tests.rs#L984-L1024) | `SoaFlightRecorder::track_incident_parent_links` tracks missing `related != 0` parents across all exported rows (including child `Open` -> `root`) and drains matching window/late tiles; `nested_incident_reports_missing_context` recovers `root` (`broken == 0`) and `nested_incident_recovers_ancestor_and_reports_evicted_context` verifies `unresolved_parent_links > 0` when an ancestor was genuinely evicted. |
| W6 | `c7887e6a` | [`crates/lance/tests/replay_integrity.rs`](../../crates/lance/tests/replay_integrity.rs#L702-L832) | `LanceWalWriter::put_batches` sets `tainted = true` before `.await` and clears it only after `Ok` + accounting settle; `cancelled_put_future_taints_writer_and_reopen_reconciles_receipts` verifies dropped waits fence further puts and reopen reconciles exact `cumulative_rows` matching replay (`15/15` `trace-lance` tests pass). |
| W7 | `c7887e6a` | [`crates/lance/tests/replay_integrity.rs`](../../crates/lance/tests/replay_integrity.rs#L834-L974) | `LanceWalReader::replay_from` computes verified prefix row counts across `1..=last_entry_seq` (including mid-entry cuts and 0-row epoch fences), rejecting tampered `cumulative_rows` without advancing; `tampered_checkpoint_cumulative_rows_rejected_including_mid_entry_and_fence` passes. |
| W8 | `c7887e6a` | [`crates/lance/tests/replay_integrity.rs`](../../crates/lance/tests/replay_integrity.rs#L597-L700) | `DirWriterLock` (process-local mutex + OS `File::try_lock()` on `.lance_wal.lock`) and `create_new` metadata serialize first open and takeover before prefix scan; `concurrent_first_open_elects_single_shard_identity` confirms single UUID election and clean serialized handover. |
