//! Deterministic verification tests for the shared adversarial recording harness.
//!
//! These tests verify BOTH:
//! 1. Harness soundness (normalizers, strict typed fidelity checks, forced-gap rejection).
//! 2. Exact baseline behavioral contracts and exposed gaps on the unmodified Row (`crates/*`)
//!    and Column (`experiments/per-cpu-soa-pipeline`) assemblies, with zero panics and zero hangs.

#![deny(unsafe_code)]

use shared_recording_exercise::{
    exercises::{run_exercise_1, run_exercise_2, run_exercise_3, run_exercise_4},
    model::TypedValue,
};

#[test]
fn exercise_1_burst_spread_vs_single_cpu() {
    let r = run_exercise_1();

    // Row 64x64 (4,096 slots) admits all 4,080 rows on first attempt in BOTH spread & 1-CPU modes.
    assert_eq!(r.row_spread.actual_slots, 4_096);
    assert_eq!(r.row_spread.first_attempt_admitted, 4_080);
    assert_eq!(r.row_spread.stopped_reader_drops, 0);
    assert!(r.row_spread.stopped_reader_report.complete);
    assert!(r.row_spread.eventual_report.complete);

    assert_eq!(r.row_concentrated.actual_slots, 4_096);
    assert_eq!(r.row_concentrated.first_attempt_admitted, 4_080);
    assert_eq!(r.row_concentrated.stopped_reader_drops, 0);
    assert!(r.row_concentrated.stopped_reader_report.complete);
    assert!(r.row_concentrated.eventual_report.complete);

    // Column `SoaTilePool::new(4, 4, 4, ...)` enforces exact `Capped(4)` = 4,096 slots
    // (no silent clamp to `P + 2 = 6`) with lazy per-CPU slots stranding 0 idle tiles.
    assert_eq!(r.col_spread.actual_slots, 4_096);
    if r.cpus_used
        .iter()
        .map(|c| c % 4)
        .collect::<std::collections::HashSet<_>>()
        .len()
        == 4
    {
        assert_eq!(r.col_spread.first_attempt_admitted, 4_080);
        assert_eq!(r.col_spread.stopped_reader_drops, 0);
        assert_eq!(r.col_spread.idle_tiles_stranded, 0);
        assert!(r.col_spread.stopped_reader_report.complete);
    }
    assert!(r.col_spread.eventual_report.complete);

    // Concentrated on 1 pinned CPU: lazy CPU slots strand 0 idle tiles, so CPU 0 uses
    // all 4 tiles (4,096 slots) and admits all 4,080/4,080 rows with 0 drops!
    assert_eq!(r.col_concentrated.actual_slots, 4_096);
    assert_eq!(r.col_concentrated.first_attempt_admitted, 4_080);
    assert_eq!(r.col_concentrated.stopped_reader_drops, 0);
    assert_eq!(r.col_concentrated.idle_tiles_stranded, 0);
    assert!(r.col_concentrated.stopped_reader_report.complete);
    assert_eq!(r.col_concentrated.stopped_reader_report.missing_events, 0);
    // With an active reader + Authoritative policy, eventual delivery is 100% lossless.
    assert_eq!(r.col_concentrated.eventual_admitted, 4_080);
    assert_eq!(r.col_concentrated.eventual_drops, 0);
    assert!(r.col_concentrated.eventual_report.complete);
}

#[test]
fn exercise_2_slow_optional_fanout_vs_column_arrayref_pinning() {
    let r = run_exercise_2();

    // Row assembly: synchronous FanOut blocks required consumer completely during the 50 ms stall
    // and backpressures the emitter, while holding an Arrow ArrayRef pins 0 pool blocks.
    assert_eq!(r.row_fanout.required_rows_during_stall, 0);
    assert!(
        r.row_fanout.worst_emitter_delay_ms >= 35.0,
        "expected FanOut stall >= 35 ms, got {:.2} ms",
        r.row_fanout.worst_emitter_delay_ms
    );
    assert_eq!(r.row_fanout.pinned_pool_bytes_by_array_ref, 0);
    assert_eq!(
        r.row_fanout.free_blocks_while_array_held,
        r.row_fanout.total_blocks
    );
    assert!(r.row_fanout.completeness.complete);

    // Column assembly (1 pinned ArrayRef in 4-tile pool): pins 1 whole tile (~185 KiB)
    // while required consumer keeps making progress with the remaining 3 tiles.
    assert_eq!(r.col_partial_pin.optional_pinned_tiles, 1);
    assert!(r.col_partial_pin.peak_in_flight_tiles >= 1);
    assert!(r.col_partial_pin.pinned_tile_bytes > r.col_partial_pin.logical_array_bytes * 10);
    assert!(
        r.col_partial_pin.required_rows_during_hold > 0,
        "expected required consumer to progress while only 1 of 4 tiles is pinned"
    );
    assert!(r.col_partial_pin.completeness.complete);

    // Column assembly (4 pinned ArrayRefs in 4-tile pool, Authoritative): exhausts tile pool
    // and stalls the emitter for ~50 ms (0 new required rows during hold), staying lossless.
    assert_eq!(r.col_exhaust_auth.optional_pinned_tiles, 4);
    assert_eq!(r.col_exhaust_auth.peak_in_flight_tiles, 4);
    assert_eq!(r.col_exhaust_auth.required_rows_during_hold, 0);
    assert!(
        r.col_exhaust_auth.worst_emitter_delay_ms >= 35.0,
        "expected tile-exhaustion backpressure >= 35 ms, got {:.2} ms",
        r.col_exhaust_auth.worst_emitter_delay_ms
    );
    assert_eq!(r.col_exhaust_auth.dropped_events, 0);
    assert!(r.col_exhaust_auth.completeness.complete);

    // Column assembly (4 pinned ArrayRefs in 4-tile pool, Observability): exhausts tile pool
    // and drops events, failing completeness even though required consumer dropped batches immediately.
    assert_eq!(r.col_exhaust_obs.optional_pinned_tiles, 4);
    assert_eq!(r.col_exhaust_obs.peak_in_flight_tiles, 4);
    assert_eq!(r.col_exhaust_obs.required_rows_during_hold, 0);
    assert!(r.col_exhaust_obs.dropped_events > 0);
    assert!(!r.col_exhaust_obs.completeness.complete);
    assert!(r.col_exhaust_obs.recycled_all_after_release);

    // Column assembly opt-in uncapped mode (`new_uncapped`): holding 4 cloned ArrayRefs
    // still pins 4 whole tiles (~759 KiB, 22.9x amplification), but dynamically grows so the
    // required recorder makes full progress with 0 drops and recycles every tile once released.
    assert_eq!(r.col_exhaust_uncapped.optional_pinned_tiles, 4);
    assert!(r.col_exhaust_uncapped.peak_in_flight_tiles >= 4);
    assert!(r.col_exhaust_uncapped.pool_tiles > 4);
    assert!(
        r.col_exhaust_uncapped.pinned_tile_bytes > r.col_exhaust_uncapped.logical_array_bytes * 10
    );
    assert_eq!(r.col_exhaust_uncapped.required_rows_during_hold, 2_048);
    assert!(
        r.col_exhaust_uncapped.worst_emitter_delay_ms < 25.0,
        "uncapped mode should not stall emitter during 50 ms ArrayRef hold, got {:.2} ms",
        r.col_exhaust_uncapped.worst_emitter_delay_ms
    );
    assert_eq!(r.col_exhaust_uncapped.dropped_events, 0);
    assert!(r.col_exhaust_uncapped.completeness.complete);
    assert!(r.col_exhaust_uncapped.recycled_all_after_release);

    // Ex2-Row-Tap1: Row + NonBlockingTap (Seam #1, crates/lease, capacity=2).
    // Required path completes all remaining rows during the 50 ms optional stall with 0 drops,
    // worst emitter delay << 50 ms, 0 B pinned, and exact forwarded + dropped row accounting.
    assert!(
        r.row_tap1.required_rows_during_stall >= 1_900,
        "expected NonBlockingTap required progress >= 1900 rows during 50 ms stall, got {}",
        r.row_tap1.required_rows_during_stall
    );
    assert!(
        r.row_tap1.worst_emitter_delay_ms < 25.0,
        "expected NonBlockingTap worst emit delay << 50 ms, got {:.2} ms",
        r.row_tap1.worst_emitter_delay_ms
    );
    assert_eq!(r.row_tap1.required_drops, 0);
    assert_eq!(r.row_tap1.pinned_pool_bytes, 0);
    assert_eq!(r.row_tap1.free_blocks_while_stalled, r.row_tap1.total_blocks);
    assert!(r.row_tap1.tap_stats.forwarded_rows > 0);
    assert!(r.row_tap1.tap_stats.dropped_rows > 0);
    assert_eq!(
        r.row_tap1.tap_stats.forwarded_rows + r.row_tap1.tap_stats.dropped_rows,
        r.row_tap1.total_emitted as u64
    );
    assert_eq!(
        r.row_tap1.optional_received_rows,
        r.row_tap1.tap_stats.forwarded_rows
    );
    assert!(r.row_tap1.tap_stats.queue_high_water <= r.row_tap1.tap_capacity as u64);
    assert!(r.row_tap1.completeness.complete);

    // Ex2-Row-Tap2: Row + ArrowProcessor + wrap_batch_tap (Seam #2, crates/arrow, capacity=2).
    // Required sink completes all 31 remaining batches (1,984 rows) during the 50 ms stall,
    // pins 0 B of transport ring, and maintains exact batch/row accounting.
    assert_eq!(r.row_tap2.total_batches, 32);
    assert_eq!(r.row_tap2.required_batches_during_stall, 31);
    assert_eq!(r.row_tap2.required_rows_during_stall, 1_984);
    assert!(
        r.row_tap2.worst_emitter_delay_ms < 25.0,
        "expected BatchTap worst emit delay << 50 ms, got {:.2} ms",
        r.row_tap2.worst_emitter_delay_ms
    );
    assert_eq!(r.row_tap2.required_drops, 0);
    assert_eq!(r.row_tap2.pinned_pool_bytes, 0);
    assert_eq!(r.row_tap2.free_blocks_while_stalled, r.row_tap2.total_blocks);
    assert!(r.row_tap2.tap_stats.forwarded_batches > 0);
    assert!(r.row_tap2.tap_stats.dropped_batches > 0);
    assert_eq!(
        r.row_tap2.tap_stats.forwarded_batches + r.row_tap2.tap_stats.dropped_batches,
        r.row_tap2.total_batches as u64
    );
    assert_eq!(
        r.row_tap2.tap_stats.forwarded_rows + r.row_tap2.tap_stats.dropped_rows,
        r.row_tap2.total_emitted as u64
    );
    assert_eq!(
        r.row_tap2.optional_received_batches,
        r.row_tap2.tap_stats.forwarded_batches
    );
    assert_eq!(
        r.row_tap2.optional_received_rows,
        r.row_tap2.tap_stats.forwarded_rows
    );
    assert!(r.row_tap2.tap_stats.queue_high_water <= r.row_tap2.tap_capacity as u64);
    assert!(r.row_tap2.completeness.complete);

    // Ex2-Column-Tap2: Column Capped(4) + headroom_batch_tap(min_write_headroom=2) under BOTH
    // Authoritative and Observability policies. Prevents tile-pool exhaustion during the 50 ms
    // optional stall via headroom drops, delivers 5,120 required rows during the stall with 0 drops,
    // keeps emitter delay << 50 ms, and recycles all 4/4 tiles after join().
    for c in [&r.col_tap2_auth, &r.col_tap2_obs] {
        assert_eq!(c.pool_tiles, 4);
        assert_eq!(c.total_batches, 6);
        assert_eq!(c.required_rows_during_stall, 5_120);
        assert!(
            c.worst_emitter_delay_ms < 25.0,
            "policy={}: expected headroom_batch_tap worst emit delay << 50 ms, got {:.2} ms",
            c.policy,
            c.worst_emitter_delay_ms
        );
        assert_eq!(c.dropped_events, 0, "policy={}: expected 0 pool drops", c.policy);
        assert!(
            c.tap_stats.headroom_drops > 0,
            "policy={}: expected headroom_drops > 0, got {:?}",
            c.policy,
            c.tap_stats
        );
        assert_eq!(
            c.tap_stats.forwarded_batches + c.tap_stats.dropped_batches,
            c.total_batches as u64
        );
        assert_eq!(
            c.tap_stats.forwarded_rows + c.tap_stats.dropped_rows,
            c.total_emitted as u64
        );
        assert_eq!(c.optional_received_batches, c.tap_stats.forwarded_batches);
        assert_eq!(c.optional_received_rows, c.tap_stats.forwarded_rows);
        assert_eq!(c.free_tiles_after_join, 4);
        assert_eq!(c.allocated_tiles_after_join, 4);
        assert!(c.recycled_all_after_join);
        assert!(c.completeness.complete);
    }
}

#[test]
fn exercise_3_stalled_required_consumer_and_value_fidelity() {
    let r = run_exercise_3();

    // 3a: Capped backpressure wakes cleanly and delivers 100% losslessly on both assemblies.
    assert!(
        r.capped_row.producer_elapsed_ms >= 20.0,
        "Row producer should block during 30 ms stall, got {:.2} ms",
        r.capped_row.producer_elapsed_ms
    );
    assert_eq!(r.capped_row.drops, 0);
    assert!(r.capped_row.completeness.complete);

    assert!(
        r.capped_col.producer_elapsed_ms >= 20.0,
        "Column producer should block during 30 ms stall, got {:.2} ms",
        r.capped_col.producer_elapsed_ms
    );
    assert_eq!(r.capped_col.drops, 0);
    assert!(r.capped_col.completeness.complete);

    // 3b: >1,024-block growth stress with spill strings.
    // Bounded control: `max_blocks = 1,024` still enforces its configured cap cleanly
    // (16,384/20,000 rows, 3,616 drops, 1 segment, all blocks recycled after drain),
    // while >1,024 blocks no longer panics.
    assert!(!r.capped_1024_row.rejected_above_1024_blocks);
    assert_eq!(r.capped_1024_row.peak_units_allocated, 1_024);
    assert_eq!(r.capped_1024_row.directory_segments, 1);
    assert_eq!(r.capped_1024_row.admitted_before_resume, 16_384);
    assert_eq!(r.capped_1024_row.drops, 3_616);
    assert!(r.capped_1024_row.recycled_all_after_drain);
    assert!(!r.capped_1024_row.completeness.complete);

    // Parallel Row uncapped mode (`Config::with_uncapped_blocks`): absorbs all 20,000 rows +
    // exact spill bytes across >1,024 blocks (1,250 blocks / 2 directory segments) with 0 drops,
    // recycles all blocks after drain, and reuses both segments cleanly on wave 2 without growth.
    assert!(!r.uncapped_row.rejected_above_1024_blocks);
    assert!(r.uncapped_row.peak_units_allocated > 1_024);
    assert_eq!(r.uncapped_row.peak_units_allocated, 1_250);
    assert_eq!(r.uncapped_row.directory_segments, 2);
    assert_eq!(r.uncapped_row.admitted_before_resume, 20_000);
    assert_eq!(r.uncapped_row.drops, 0);
    assert!(r.uncapped_row.recycled_all_after_drain);
    assert_eq!(r.uncapped_row.second_wave_reused_cleanly, Some(true));
    assert!(r.uncapped_row.completeness.complete);

    // Column capped control (`max=2048`) absorbs all 20,000 events with spill strings
    // without reader credit (in ~20 tiles) and recycles every tile after drain.
    assert_eq!(r.capped_2048_col.admitted_before_resume, 20_000);
    assert_eq!(r.capped_2048_col.drops, 0);
    assert!(r.capped_2048_col.recycled_all_after_drain);
    assert!(r.capped_2048_col.completeness.complete);

    // Column opt-in uncapped mode (`new_uncapped(4, 2)`): starts from just 2 initial tiles
    // with zero upfront `max_tiles`, absorbs all 20,000 rows + spill strings with 0 drops,
    // recycles all tiles after drain, and reuses them cleanly on wave 2 with zero growth.
    assert_eq!(r.uncapped_col.admitted_before_resume, 20_000);
    assert_eq!(r.uncapped_col.drops, 0);
    assert!(r.uncapped_col.peak_units_allocated >= 20);
    assert!(r.uncapped_col.recycled_all_after_drain);
    assert_eq!(r.uncapped_col.second_wave_reused_cleanly, Some(true));
    assert!(r.uncapped_col.completeness.complete);

    // 3c: Strict typed value fidelity!
    // Column now preserves negative `status = -3_i64` losslessly in `extra` JSON
    // while leaving the typed `UInt64` `status` column NULL (0 mismatches, zero clamping!).
    assert!(r.fidelity_col.completeness.complete);
    assert_eq!(r.fidelity_col.completeness.field_mismatches, 0);
    assert_eq!(r.fidelity_col.typed_status_col_null, Some(true));
    assert_eq!(
        r.fidelity_col.observed_fields.get("status"),
        Some(&TypedValue::I64(-3))
    );
    assert_eq!(
        r.fidelity_col.observed_fields.get("custom_neg"),
        Some(&TypedValue::I64(-99))
    );

    // Row with `status: u64` schema routes mismatched `status = -3_i64` and unknown
    // `custom_neg = -99_i64` into untyped `Utf8` `extra` — now properly decoded as
    // `Str("-3")` and `Str("-99")` (fixing the old raw-bits `18446744073709551613` bug,
    // while still failing strict typed `I64` comparison vs the `i64`-typed schema).
    assert!(!r.fidelity_row_matching_soa_schema.completeness.complete);
    assert_eq!(
        r.fidelity_row_matching_soa_schema.completeness.field_mismatches,
        2
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema
            .observed_fields
            .get("status"),
        Some(&TypedValue::Str("-3".to_owned()))
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema
            .observed_fields
            .get("custom_neg"),
        Some(&TypedValue::Str("-99".to_owned()))
    );

    // Row with `i64`-typed schema recovers all 5 fields losslessly (proving `trace-capture`
    // does not coerce at collection time).
    assert!(r.fidelity_row_lossless_schema.completeness.complete);
    assert_eq!(
        r.fidelity_row_lossless_schema.completeness.field_mismatches,
        0
    );
    assert_eq!(
        r.fidelity_row_lossless_schema.observed_fields.get("status"),
        Some(&TypedValue::I64(-3))
    );
    assert_eq!(
        r.fidelity_row_lossless_schema
            .observed_fields
            .get("custom_neg"),
        Some(&TypedValue::I64(-99))
    );
}

#[test]
fn exercise_4_quiet_lane_migration_lone_error_and_forced_gap() {
    let r = run_exercise_4();

    // 4a: Complete recording has all 3,074 rows and intact parent links on BOTH assemblies.
    assert_eq!(r.row_complete.exported_rows, 3_074);
    assert!(r.row_complete.has_open && r.row_complete.has_error && r.row_complete.has_close);
    assert!(r.row_complete.error_parent_found);
    assert_eq!(r.row_complete.broken_parent_links, 0);

    assert_eq!(r.col_complete.exported_rows, 3_074);
    assert!(r.col_complete.has_open && r.col_complete.has_error && r.col_complete.has_close);
    assert!(r.col_complete.error_parent_found);
    assert_eq!(r.col_complete.broken_parent_links, 0);

    // 4a: Triggered flight recorder comparison.
    // Row follows thread cursor FIFO order -> Open arrives with Error!
    assert!(r.row_triggered.error_parent_found);
    assert_eq!(r.row_triggered.broken_parent_links, 0);

    // Column reproduces `quiet-lane0.gpt63a.md` when two distinct mod-2 CPUs are available:
    // ordinary rotation strands Open on CPU B's partial tile, exporting 3,072 rows without Open!
    if r.cpu_a % 2 != r.cpu_b % 2 {
        assert_eq!(r.col_triggered_no_flush.total_ingested, 3_074);
        assert_eq!(r.col_triggered_no_flush.exported_rows, 3_072);
        assert!(!r.col_triggered_no_flush.error_parent_found);
        assert_eq!(r.col_triggered_no_flush.broken_parent_links, 1);

        // Flush-on-move control restores the parent join (3,073 exported, broken=0).
        assert_eq!(r.col_triggered_flush_on_move.total_ingested, 3_074);
        assert_eq!(r.col_triggered_flush_on_move.exported_rows, 3_073);
        assert!(r.col_triggered_flush_on_move.error_parent_found);
        assert_eq!(r.col_triggered_flush_on_move.broken_parent_links, 0);

        // Opt-in `with_trigger_pool_sweep(pool)` recovers the parent join with ZERO manual flushes!
        assert_eq!(r.col_triggered_sweep.total_ingested, 3_074);
        assert_eq!(r.col_triggered_sweep.exported_rows, 3_074);
        assert!(r.col_triggered_sweep.has_open && r.col_triggered_sweep.has_error);
        assert!(r.col_triggered_sweep.error_parent_found);
        assert_eq!(r.col_triggered_sweep.broken_parent_links, 0);
    }

    // 4b: Lone ERROR visibility without explicit flush.
    // Row default (`max_batch_age = None`): transport wakes immediately and delivers the row
    // to Processor::on_batch without flush, while ArrowProcessor[64] waits for on_flush.
    assert!(r.lone_error_row.transport_visible_without_flush);
    assert!(!r.lone_error_row.arrow_batch_visible_without_flush);
    assert_eq!(r.lone_error_row.rows_before_flush, 0);
    assert!(r.lone_error_row.visible_after_explicit_flush);

    // Row opt-in (`max_batch_age = 10ms` driven via DriverHandle / on_idle):
    // materializes the lone ERROR into a 1-row Arrow RecordBatch automatically with zero flush().
    assert!(r.lone_error_row_max_age.transport_visible_without_flush);
    assert!(r.lone_error_row_max_age.arrow_batch_visible_without_flush);
    assert_eq!(r.lone_error_row_max_age.rows_before_flush, 1);
    assert!(r.lone_error_row_max_age.visible_after_explicit_flush);
    let max_age_us = r
        .lone_error_row_max_age
        .arrow_batch_latency_us
        .expect("ArrowProcessor + max_batch_age=10ms must emit batch without flush");
    assert!(
        (10_000..=50_000).contains(&max_age_us),
        "expected lone ERROR Arrow batch latency in [10ms, 50ms], got {max_age_us} us"
    );

    // Column default (no `max_tile_age`) leaves the lone ERROR invisible until `flush_all()`.
    assert!(!r.lone_error_col.transport_visible_without_flush);
    assert!(!r.lone_error_col.arrow_batch_visible_without_flush);
    assert_eq!(r.lone_error_col.rows_before_flush, 0);
    assert!(r.lone_error_col.visible_after_explicit_flush);

    // Column opt-in (`SoaFlightRecorder::with_max_tile_age(10ms).spawn()`):
    // materializes the lone ERROR into a 1-row Arrow RecordBatch automatically with zero flush_all().
    assert!(r.lone_error_col_max_age.transport_visible_without_flush);
    assert!(r.lone_error_col_max_age.arrow_batch_visible_without_flush);
    assert_eq!(r.lone_error_col_max_age.rows_before_flush, 1);
    assert!(r.lone_error_col_max_age.visible_after_explicit_flush);
    let col_max_age_us = r
        .lone_error_col_max_age
        .arrow_batch_latency_us
        .expect("SoaFlightRecorder + max_tile_age=10ms must emit batch without flush_all()");
    assert!(
        (10_000..=50_000).contains(&col_max_age_us),
        "expected Column lone ERROR Arrow batch latency in [10ms, 50ms], got {col_max_age_us} us"
    );

    // 4d: `quiet-lane0` Control #3 — Capped(3), pre_window=8 write-headroom protection.
    // Unmodified default starves the last tile and drops the trailing ERROR.
    assert_eq!(r.col_headroom_default.effective_pre_window, 8);
    assert_eq!(r.col_headroom_default.total_ingested, 3_072);
    assert_eq!(r.col_headroom_default.dropped_events, 1);
    assert_eq!(r.col_headroom_default.triggers_fired, 0);
    assert!(!r.col_headroom_default.error_exported);
    assert!(r.col_headroom_default.recycled_all);

    // Opt-in `with_write_headroom(pool, 1)` reserves 1 writable tile -> 3,073 ingested, 0 drops,
    // 1 trigger, trailing ERROR exported cleanly!
    assert_eq!(r.col_headroom_protected.effective_pre_window, 2);
    assert_eq!(r.col_headroom_protected.total_ingested, 3_073);
    assert_eq!(r.col_headroom_protected.dropped_events, 0);
    assert_eq!(r.col_headroom_protected.triggers_fired, 1);
    assert!(r.col_headroom_protected.headroom_evictions > 0);
    assert_eq!(r.col_headroom_protected.exported_rows, 2_049);
    assert!(r.col_headroom_protected.error_exported);
    assert!(r.col_headroom_protected.recycled_all);

    // 4c: Forced gap MUST make CompletenessReport::complete == false on BOTH assemblies.
    for gap in [&r.forced_gap_row, &r.forced_gap_col] {
        assert!(gap.baseline_complete);
        assert!(!gap.missing_middle_report.complete);
        assert_eq!(gap.missing_middle_report.expected_count, 64);
        assert_eq!(gap.missing_middle_report.observed_count, 63);
        assert_eq!(gap.missing_middle_report.missing_events, 1);

        assert!(!gap.missing_open_report.complete);
        assert!(gap.missing_open_report.broken_parent_links >= 1);
    }
}
