---
type: DefectRegister
title: "Collector graduation: open defects and verification gaps"
description: "Actionable register for the f1c1a301 graduation reviews, with runnable failure cases, scope of each blocker and the evidence needed to close it."
resource: /design/architecture/defects.md
status: open
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
updated: { by: 'model:google/gemini-4-neon', at: 2026-12-24, note: 'Record graduation of crates/column, crates/lance, crates/flight-recorder, and crates/topology closing G1, G3, G4, G5, G6, and G7' }
sources:
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Coordinate W1–W5, C1–C4, Z1–Z4, F1–F5, I1 repairs and graduate crates/{column,lance,flight-recorder,topology}' }
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Reconcile both reviews, preserve the failure cases as opt-in acceptance tests and verify the outstanding defects' }
  - { resource: 'opencode://ses_d5a0e63aeffew9pLyrJ8PnmXqc', title: 'Original replay, routing and overlapping flush counterexamples' }
  - { resource: /design/architecture/graduation0.gpt63a.md, title: Independent storage, flight recorder and topology review }
  - { resource: /design/architecture/column-gates0.gpt63a.md, title: Public API observations, type fidelity and comparison drift }
  - { resource: /design/architecture/graduation0-syn0.gpt63a.md, title: Extraction sequence and immediate repair priorities }
  - { resource: /crates/column/tests/column_suite.rs, title: Graduated trace-column ownership, policy, credit and fidelity test suite }
  - { resource: /crates/lance/tests/row_and_column_qualification.rs, title: Graduated trace-lance Row and Column SIGKILL, WAL-only and MemTable qualification suite }
  - { resource: /crates/flight-recorder/tests/flight_recorder_suite.rs, title: Graduated trace-flight-recorder Row and Column incident-selection and budget test suite }
  - { resource: /crates/topology/tests/topology_suite.rs, title: Graduated trace-topology placement, Z1–Z4 elastic and panic-failure test suite }
  - { resource: /crates/topology/tests/compio_suite.rs, title: Graduated trace-topology compio Arrow IPC readback and missing-binding test suite }
  - { resource: /experiments/durable-wal-replay/tests/replay_integrity.rs, title: Permanent W1–W5 replay integrity, checkpoint binding and corruption test suite }
  - { resource: /experiments/per-cpu-soa-pipeline/tests/integration.rs, title: Permanent C1–C3, F1–F5 and I1 Column credit, policy and incident tests }
  - { resource: /crates/arrow/src/tap.rs, title: Permanent C4 BatchTap close-during-admission and wake-sentinel drain unit tests }
  - { resource: /crates/capture/src/subscriber.rs, title: Permanent F1 Row moved-span metadata recovery unit test }
  - { resource: /experiments/shared-recording-exercise/tests/scorecard_tests.rs, title: Permanent cross-assembly F1–F5 and I1 parity tests }
  - { resource: /experiments/zonal-compio-lanes/tests/integration.rs, title: Permanent Z1–Z4 migration, scale-down, concurrent and duplicate flush tests }
---

# Collector graduation: open defects and verification gaps

**All 19 reproduced defects (W1–W5, C1–C4, Z1–Z4, F1–F5, I1 — 22 acceptance probes) are closed**, graduated out of the temporary `tests/graduation.rs` files into permanent domain test suites, and passing cleanly under normal release test runs (`0` ignored). All three grab-bag `tests/graduation.rs` files have been retired.

**Status: 0 open reproduced defects** (19/19 closed from the
`f1c1a30124defaed03a14129953c8cedb8e4d16d` baseline). The
[additional checks](#additional-checks) (`B1`, `G1–G8`) remain open for explicit
disposition before graduating new crates into the root workspace.
[Graduation order](graduation0-syn0.gpt63a.md) explains the broader sequence.

## Verify permanent suites

Run the permanent test suites from the repository root on Linux with two allowed
CPUs and the offline build cache:

```sh
cargo test --workspace --offline
cargo test --release --offline --manifest-path experiments/durable-wal-replay/Cargo.toml
cargo test --release --offline --manifest-path experiments/per-cpu-soa-pipeline/Cargo.toml
cargo test --release --offline --manifest-path experiments/shared-recording-exercise/Cargo.toml
cargo test --release --offline --manifest-path experiments/zonal-compio-lanes/Cargo.toml
```

## Additional checks

Outside the 19 closed defects, `G1` and `G3–G7` were closed during the
graduation of `crates/{column,lance,flight-recorder,topology}`; **`B1`, `G2`
(partial), and `G8`** remain open for explicit disposition.

| ID | Standing | Resolution / What remains |
|---|---|---|
| B1 | **Open** ([build failures](column-gates0.gpt63a.md#checks-and-performance)) | Align historical experiments `zero-registry-frontends`, `memory-geometry-allocators`, and `predecessor-free-and-flight-recorder` to Arrow `59.3.3` / `tracing 0.1.45` (or mark them archived/pinned to their baseline revision). |
| G1 | **Closed (`3d8ca9ba`)** | [`crates/lance`](../../crates/lance/tests/replay_integrity.rs) recovers monotonic `cumulative_rows` across epochs, explicitly reports `DurabilityLevel`, and taints the writer fail-closed on `BeforePublish`/`AfterPublish`/put errors without false receipts or duplicate flush on close. |
| G2 | **Partially closed (`2f6b2561`, `3d8ca9ba`)** | Nonempty bursts, contiguous sequence gaps, and foreign/impossible checkpoints are enforced on both IPC and Lance; remaining work is adding an explicit receipt-range vs. replay comparison helper distinguishing accepted/scanned/published/synced positions. |
| G3 | **Closed (`3d8ca9ba`)** | [`crates/lance`](../../crates/lance/tests/row_and_column_qualification.rs) retires the stale string-`extra` decoder and qualifies real mixed `trace-column` output (WAL-only zero-copy, live MemTable via `put_detached_batch`, and multi-process `SIGKILL` + Epoch 2 resume) alongside Row. |
| G4 | **Closed (`352b02be`)** | [`crates/column/src/zero_copy.rs`](../../crates/column/src/zero_copy.rs) binds slices to their owner via higher-ranked `FnOnce(&SoaTileData) -> &[T]` projections (26 code LOC), and `pool.abort()` / `AbortOnUnwind` wake blocked writers on consumer failure. |
| G5 | **Closed (`352b02be`)** | [`crates/column`](../../crates/column/tests/column_suite.rs) preserves `follows_from` graph edges under `DropUnknowns` and documents `DropUnknowns` as a payload projection over a uniform schema; oversized Row spill-omission accounting remains a small follow-up if needed. |
| G6 | **Closed (`f5e24606`)** | [`crates/flight-recorder`](../../crates/flight-recorder/tests/flight_recorder_suite.rs) separates shared `TriggerPolicy`/`RetentionBudget`/`BoundedAncestorTracker` (capped opens + spill byte budget + boundary-safe `trigger_now()`) from real `RowFlightRecorder` and `ColumnFlightRecorder` backends, tested on identical nested/overlap/headroom/continuous controls. |
| G7 | **Closed (`e0e7a9b5`, software scope)** | [`crates/topology`](../../crates/topology/tests/compio_suite.rs) separates `placement` from Row/elastic/`compio`, propagates `TopologyError` on worker panics, reads back real decoded Arrow IPC `RecordBatch`es from `compio` WAL files, and accounts missing local bindings explicitly. Hardware multi-socket NUMA and real `io_uring` (blocked by sandbox `ENOSYS`) remain host-dependent benchmarks. |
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
