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

    // Column `SoaTilePool::new(4, 4, 4, ...)` clamps `max_tiles` to `P + 2 = 6` (6,144 slots).
    assert_eq!(r.col_spread.actual_slots, 6_144);
    // Spread across 4 distinct CPUs uses 1 tile per CPU -> 4,080/4,080 admitted.
    if r.cpus_used.iter().map(|c| c % 4).collect::<std::collections::HashSet<_>>().len() == 4 {
        assert_eq!(r.col_spread.first_attempt_admitted, 4_080);
        assert_eq!(r.col_spread.stopped_reader_drops, 0);
        assert!(r.col_spread.stopped_reader_report.complete);
    }
    assert!(r.col_spread.eventual_report.complete);

    // Concentrated on 1 pinned CPU: 3 idle CPU slots strand 3 empty tiles (3,072 slots),
    // so CPU 0 only gets 3 tiles (3,072 rows) and drops 1,008 rows even with 6,144 total slots!
    assert_eq!(r.col_concentrated.first_attempt_admitted, 3_072);
    assert_eq!(r.col_concentrated.stopped_reader_drops, 1_008);
    assert!(!r.col_concentrated.stopped_reader_report.complete);
    assert_eq!(r.col_concentrated.stopped_reader_report.missing_events, 1_008);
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
    // Row hits hard MAX_POOL_BLOCKS=1,024 ceiling (panics above 1,024; caps at 16,384/20,000 rows).
    assert!(r.uncapped_row.rejected_above_1024_blocks);
    assert_eq!(r.uncapped_row.peak_units_allocated, 1_024);
    assert_eq!(r.uncapped_row.admitted_before_resume, 16_384);
    assert_eq!(r.uncapped_row.drops, 3_616);
    assert!(r.uncapped_row.recycled_all_after_drain);
    assert!(!r.uncapped_row.completeness.complete);

    // Column absorbs all 20,000 events with spill strings without reader credit (in ~20 tiles)
    // and recycles every tile after drain.
    assert_eq!(r.uncapped_col.admitted_before_resume, 20_000);
    assert_eq!(r.uncapped_col.drops, 0);
    assert!(r.uncapped_col.recycled_all_after_drain);
    assert!(r.uncapped_col.completeness.complete);

    // 3c: Strict typed value fidelity catches exact coercion bugs!
    // Column silently coerces `status = -3_i64` -> `U64(0)`.
    assert!(!r.fidelity_col.completeness.complete);
    assert_eq!(r.fidelity_col.completeness.field_mismatches, 1);
    assert_eq!(
        r.fidelity_col.observed_fields.get("status"),
        Some(&TypedValue::U64(0))
    );
    assert_eq!(
        r.fidelity_col.observed_fields.get("custom_neg"),
        Some(&TypedValue::I64(-99))
    );

    // Row with `status: u64` schema hits `ArrowProcessor` mismatch bit-cast + `extra` stringification.
    assert!(!r.fidelity_row_matching_soa_schema.completeness.complete);
    assert_eq!(
        r.fidelity_row_matching_soa_schema.completeness.field_mismatches,
        2
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema
            .observed_fields
            .get("status"),
        Some(&TypedValue::Str((-3_i64 as u64).to_string()))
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
    }

    // 4b: Lone ERROR visibility without explicit flush.
    // Row transport wakes immediately and delivers the row to Processor::on_batch without flush,
    // while ArrowProcessor[64] holds pending_rows=1 until on_flush (no on_idle flush).
    assert!(r.lone_error_row.transport_visible_without_flush);
    assert!(!r.lone_error_row.arrow_batch_visible_without_flush);
    assert!(r.lone_error_row.visible_after_explicit_flush);

    // Column leaves the lone ERROR invisible in the unrotated partial tile until flush_all().
    assert!(!r.lone_error_col.transport_visible_without_flush);
    assert!(!r.lone_error_col.arrow_batch_visible_without_flush);
    assert!(r.lone_error_col.visible_after_explicit_flush);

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
