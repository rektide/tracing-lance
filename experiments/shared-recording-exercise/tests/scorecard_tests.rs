//! Deterministic verification tests for the shared adversarial recording harness.
//!
//! These tests verify BOTH:
//! 1. Harness soundness (producer-free normalizers, strict typed occurrence fidelity,
//!    hardened symbolic edge verification, negative proofs).
//! 2. Exact behavioral contracts and exposed gaps on the Row (`crates/*`) and Column
//!    (`experiments/per-cpu-soa-pipeline`) assemblies across Exercises 1–5, with zero
//!    panics and zero hangs.

#![deny(unsafe_code)]

use arrow_array::{
    ArrayRef, BooleanArray, DictionaryArray, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt64Array,
    builder::{ListBuilder, StringBuilder, StringDictionaryBuilder, StructBuilder, UInt8Builder},
    types::UInt16Type,
};
use arrow_schema::{DataType, Field, Fields};
use per_cpu_soa_pipeline::{
    CapacityMode, DeliveryPolicy, SoaColumnSpec, SoaFlightRecorder, SoaFlightRecorderConfig,
    SoaTileArrowConverter, SoaTilePool, SoaTracingLayer, SoaTracingSubscriber, TILE_ROWS,
    soa_schema,
};
use shared_recording_exercise::{
    AffinityGuard,
    exercises::{
        run_exercise_1, run_exercise_2, run_exercise_3, run_exercise_4, run_exercise_5,
    },
    model::{
        ExpectedLink, NormalizedKind, NormalizedObservation, SymbolicExpected, TypedValue,
        count_broken_parent_links, normalize_column_batches, normalize_row_batches,
        verify_symbolic_completeness,
    },
};
use std::{sync::Arc, thread};
use trace_arrow::{ArrowProcessor, ExtraValueTag, KnownKey};
use trace_capture::{DeliveryPolicy as RowPolicy, RingweaveSubscriber, TracingLayer};
use trace_event::{ClockCalibration, NoClock};
use trace_lease::{Config, pool};
use tracing::dispatcher::{Dispatch, with_default};
use tracing_subscriber::prelude::*;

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
    // with lazy per-CPU slots stranding 0 idle tiles.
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

    // Concentrated on 1 pinned CPU: lazy CPU slots strand 0 idle tiles -> 4,080/4,080, 0 drops.
    assert_eq!(r.col_concentrated.actual_slots, 4_096);
    assert_eq!(r.col_concentrated.first_attempt_admitted, 4_080);
    assert_eq!(r.col_concentrated.stopped_reader_drops, 0);
    assert_eq!(r.col_concentrated.idle_tiles_stranded, 0);
    assert!(r.col_concentrated.stopped_reader_report.complete);
    assert_eq!(r.col_concentrated.stopped_reader_report.missing_events, 0);
    assert_eq!(r.col_concentrated.eventual_admitted, 4_080);
    assert_eq!(r.col_concentrated.eventual_drops, 0);
    assert!(r.col_concentrated.eventual_report.complete);
}

#[test]
fn exercise_2_slow_optional_fanout_vs_column_arrayref_pinning() {
    let r = run_exercise_2();

    // Row assembly: synchronous FanOut blocks required consumer completely during the 50 ms stall
    // and backpressures the emitter, while barrier-held Arrow ArrayRefs pin 0 pool blocks.
    assert_eq!(r.row_fanout.required_rows_during_stall, 0);
    assert!(
        r.row_fanout.worst_emitter_delay_ms >= 35.0,
        "expected FanOut stall >= 35 ms, got {:.2} ms",
        r.row_fanout.worst_emitter_delay_ms
    );
    assert!(r.row_fanout.optional_lease_held_at_sample);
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

    // Column assembly opt-in uncapped mode (`new_uncapped`): pins 4 whole tiles but grows
    // dynamically so required recording makes full progress with 0 drops.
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

    // Ex2-Row-Tap1: Row + NonBlockingTap (Seam #1, crates/lease, capacity=2) with barrier proof.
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
    assert!(r.row_tap1.optional_lease_held_at_sample);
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

    // Ex2-Row-Tap2: Row + ArrowProcessor + wrap_batch_tap (Seam #2, crates/arrow, capacity=2)
    // with barrier proof.
    assert_eq!(r.row_tap2.total_batches, 32);
    assert_eq!(r.row_tap2.required_batches_during_stall, 31);
    assert_eq!(r.row_tap2.required_rows_during_stall, 1_984);
    assert!(
        r.row_tap2.worst_emitter_delay_ms < 25.0,
        "expected BatchTap worst emit delay << 50 ms, got {:.2} ms",
        r.row_tap2.worst_emitter_delay_ms
    );
    assert_eq!(r.row_tap2.required_drops, 0);
    assert!(r.row_tap2.optional_lease_held_at_sample);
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

    // Ex2-Column-Tap2 (Authoritative & Observability paced 20ms yield):
    // Both prove via barrier that optional worker held BatchTapLease while >=2 write tiles
    // remained available, deliver 5,120 required rows during the stall with 0 drops, and recycle 4/4.
    assert!(!r.col_tap2_auth.paced_yield);
    assert!(r.col_tap2_obs_paced.paced_yield);
    for c in [&r.col_tap2_auth, &r.col_tap2_obs_paced] {
        assert_eq!(c.pool_tiles, 4);
        assert_eq!(c.total_batches, 6);
        assert_eq!(c.required_rows_during_stall, 5_120);
        assert!(
            c.worst_emitter_delay_ms < 25.0,
            "{}: expected headroom_batch_tap worst emit delay << 50 ms, got {:.2} ms",
            c.label,
            c.worst_emitter_delay_ms
        );
        assert_eq!(c.dropped_events, 0, "{}: expected 0 pool drops", c.label);
        assert!(
            c.optional_lease_held_at_sample,
            "{}: barrier must confirm optional lease was actively held at sample",
            c.label
        );
        assert!(
            c.in_flight_tiles_while_held >= 1,
            "{}: expected >=1 pinned in-flight tile while lease held, got {}",
            c.label,
            c.in_flight_tiles_while_held
        );
        assert!(
            c.available_write_tiles_while_held >= c.min_write_headroom,
            "{}: expected >= {} writable tiles while lease held, got {}",
            c.label,
            c.min_write_headroom,
            c.available_write_tiles_while_held
        );
        assert!(
            c.tap_stats.headroom_drops > 0,
            "{}: expected headroom_drops > 0, got {:?}",
            c.label,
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

    // Ex2-Column-Tap2 (Observability unpaced tight loop — honest scheduling-sensitive control):
    // Does not assert 0 drops (unpaced tight-loop drops depend on scheduling), but enforces
    // barrier lease verification, headroom preservation, emitter non-blocking, exact accounting,
    // and full 4/4 tile recycling.
    let u = &r.col_tap2_obs_unpaced;
    assert!(!u.paced_yield);
    assert_eq!(u.pool_tiles, 4);
    assert!(
        u.worst_emitter_delay_ms < 25.0,
        "unpaced Observability must never block emitter for 50 ms stall, got {:.2} ms",
        u.worst_emitter_delay_ms
    );
    assert!(u.optional_lease_held_at_sample);
    assert!(u.in_flight_tiles_while_held >= 1);
    assert!(u.available_write_tiles_while_held >= u.min_write_headroom);
    assert_eq!(
        u.tap_stats.forwarded_batches + u.tap_stats.dropped_batches,
        u.total_batches as u64
    );
    assert_eq!(
        u.completeness.observed_count as u64 + u.dropped_events,
        u.total_emitted as u64
    );
    assert_eq!(u.optional_received_batches, u.tap_stats.forwarded_batches);
    assert_eq!(u.optional_received_rows, u.tap_stats.forwarded_rows);
    assert_eq!(u.free_tiles_after_join, 4);
    assert_eq!(u.allocated_tiles_after_join, 4);
    assert!(u.recycled_all_after_join);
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
    assert!(!r.capped_1024_row.rejected_above_1024_blocks);
    assert_eq!(r.capped_1024_row.peak_units_allocated, 1_024);
    assert_eq!(r.capped_1024_row.directory_segments, 1);
    assert_eq!(r.capped_1024_row.admitted_before_resume, 16_384);
    assert_eq!(r.capped_1024_row.drops, 3_616);
    assert!(r.capped_1024_row.recycled_all_after_drain);
    assert!(!r.capped_1024_row.completeness.complete);

    assert!(!r.uncapped_row.rejected_above_1024_blocks);
    assert!(r.uncapped_row.peak_units_allocated > 1_024);
    assert_eq!(r.uncapped_row.peak_units_allocated, 1_250);
    assert_eq!(r.uncapped_row.directory_segments, 2);
    assert_eq!(r.uncapped_row.admitted_before_resume, 20_000);
    assert_eq!(r.uncapped_row.drops, 0);
    assert!(r.uncapped_row.recycled_all_after_drain);
    assert_eq!(r.uncapped_row.second_wave_reused_cleanly, Some(true));
    assert!(r.uncapped_row.completeness.complete);

    assert_eq!(r.capped_2048_col.admitted_before_resume, 20_000);
    assert_eq!(r.capped_2048_col.drops, 0);
    assert!(r.capped_2048_col.recycled_all_after_drain);
    assert!(r.capped_2048_col.completeness.complete);

    assert_eq!(r.uncapped_col.admitted_before_resume, 20_000);
    assert_eq!(r.uncapped_col.drops, 0);
    assert!(r.uncapped_col.peak_units_allocated >= 20);
    assert!(r.uncapped_col.recycled_all_after_drain);
    assert_eq!(r.uncapped_col.second_wave_reused_cleanly, Some(true));
    assert!(r.uncapped_col.completeness.complete);

    // 3c: Strict typed value fidelity!
    // Column preserves negative `status = -3_i64` AND distinct positive `pos = 3_i64`
    // vs `cnt = 3_u64` losslessly in the unified typed `extra` column while leaving
    // the typed `UInt64` `status` column NULL.
    assert!(r.fidelity_col.completeness.complete);
    assert_eq!(r.fidelity_col.completeness.field_mismatches, 0);
    assert_eq!(r.fidelity_col.typed_status_col_null, Some(true));
    assert_eq!(r.fidelity_col.field("status"), Some(&TypedValue::I64(-3)));
    assert_eq!(
        r.fidelity_col.field("custom_neg"),
        Some(&TypedValue::I64(-99))
    );
    assert_eq!(r.fidelity_col.field("pos"), Some(&TypedValue::I64(3)));
    assert_eq!(r.fidelity_col.field("cnt"), Some(&TypedValue::U64(3)));

    // Row with `status: u64` schema ALSO passes with 0 mismatches and identical
    // `I64(3)` vs `U64(3)` fidelity via the shared `ExtraValueTag` decoder!
    assert!(r.fidelity_row_matching_soa_schema.completeness.complete);
    assert_eq!(
        r.fidelity_row_matching_soa_schema
            .completeness
            .field_mismatches,
        0
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema.typed_status_col_null,
        Some(true)
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema.field("status"),
        Some(&TypedValue::I64(-3))
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema.field("custom_neg"),
        Some(&TypedValue::I64(-99))
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema.field("pos"),
        Some(&TypedValue::I64(3))
    );
    assert_eq!(
        r.fidelity_row_matching_soa_schema.field("cnt"),
        Some(&TypedValue::U64(3))
    );

    // Row with `i64`-typed schema also recovers all 7 fields losslessly.
    assert!(r.fidelity_row_lossless_schema.completeness.complete);
    assert_eq!(
        r.fidelity_row_lossless_schema.completeness.field_mismatches,
        0
    );
    assert_eq!(
        r.fidelity_row_lossless_schema.field("status"),
        Some(&TypedValue::I64(-3))
    );
    assert_eq!(
        r.fidelity_row_lossless_schema.field("custom_neg"),
        Some(&TypedValue::I64(-99))
    );
    assert_eq!(
        r.fidelity_row_lossless_schema.field("pos"),
        Some(&TypedValue::I64(3))
    );
    assert_eq!(
        r.fidelity_row_lossless_schema.field("cnt"),
        Some(&TypedValue::U64(3))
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
    assert!(r.row_triggered.error_parent_found);
    assert_eq!(r.row_triggered.broken_parent_links, 0);

    if r.cpu_a % 2 != r.cpu_b % 2 {
        // Post Step 4 (`0a00c866`): even default `SoaFlightRecorder` tracks unresolved incident
        // parents across queued tiles on `flush_and_close()`, so CPU B's late tile is resolved
        // (`quiet_sweep_tiles == 0`, `resolved_late_parent_tiles >= 1`, `0` broken links).
        assert_eq!(r.col_triggered_no_flush.total_ingested, 3_074);
        assert_eq!(r.col_triggered_no_flush.exported_rows, 3_074);
        assert!(r.col_triggered_no_flush.error_parent_found);
        assert_eq!(r.col_triggered_no_flush.broken_parent_links, 0);
        assert_eq!(r.col_triggered_no_flush.quiet_sweep_tiles, 0);
        assert!(r.col_triggered_no_flush.resolved_late_parent_tiles >= 1);

        assert_eq!(r.col_triggered_flush_on_move.total_ingested, 3_074);
        assert_eq!(r.col_triggered_flush_on_move.exported_rows, 3_073);
        assert!(r.col_triggered_flush_on_move.error_parent_found);
        assert_eq!(r.col_triggered_flush_on_move.broken_parent_links, 0);

        // ALL 3 publication-order controls with `with_pool_trigger_sweep()` MUST export the
        // parent `Open` with 0 broken links!
        for sweep in [
            &r.col_triggered_sweep_process_before_close,
            &r.col_triggered_sweep_close_first,
            &r.col_triggered_sweep_rotate_zero_age_first,
        ] {
            assert_eq!(sweep.total_ingested, 3_074, "{}: ingested", sweep.mode);
            assert_eq!(sweep.exported_rows, 3_074, "{}: exported", sweep.mode);
            assert!(sweep.has_open && sweep.has_error, "{}: open/err", sweep.mode);
            assert!(sweep.error_parent_found, "{}: error_parent_found", sweep.mode);
            assert_eq!(sweep.broken_parent_links, 0, "{}: broken links", sweep.mode);
        }
        assert!(r.col_triggered_sweep_process_before_close.quiet_sweep_tiles >= 1);
        assert!(r.col_triggered_sweep_close_first.resolved_late_parent_tiles >= 1);
        assert!(r.col_triggered_sweep_rotate_zero_age_first.resolved_late_parent_tiles >= 1);
    }

    // 4b: Lone ERROR visibility without explicit flush.
    assert!(r.lone_error_row.transport_visible_without_flush);
    assert!(!r.lone_error_row.arrow_batch_visible_without_flush);
    assert_eq!(r.lone_error_row.rows_before_flush, 0);
    assert!(r.lone_error_row.visible_after_explicit_flush);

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

    assert!(!r.lone_error_col.transport_visible_without_flush);
    assert!(!r.lone_error_col.arrow_batch_visible_without_flush);
    assert_eq!(r.lone_error_col.rows_before_flush, 0);
    assert!(r.lone_error_col.visible_after_explicit_flush);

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
    assert_eq!(r.col_headroom_default.effective_pre_window, 8);
    assert_eq!(r.col_headroom_default.total_ingested, 3_072);
    assert_eq!(r.col_headroom_default.dropped_events, 1);
    assert_eq!(r.col_headroom_default.triggers_fired, 0);
    assert!(!r.col_headroom_default.error_exported);
    assert!(r.col_headroom_default.recycled_all);

    assert_eq!(r.col_headroom_protected.effective_pre_window, 2);
    assert_eq!(r.col_headroom_protected.total_ingested, 3_073);
    assert_eq!(r.col_headroom_protected.dropped_events, 0);
    assert_eq!(r.col_headroom_protected.triggers_fired, 1);
    assert!(r.col_headroom_protected.headroom_evictions > 0);
    assert_eq!(r.col_headroom_protected.exported_rows, 2_049);
    assert!(r.col_headroom_protected.error_exported);
    assert!(r.col_headroom_protected.recycled_all);

    // 4d (combined): Astra's 3-tile combined headroom control (`toolkit-review0` §2):
    // Capped(3), pre_window=8, post=0, headroom=1 on BOTH recorder & tap.
    // All 3 retention modes MUST achieve 2 triggers and 0 drops!
    assert_eq!(
        r.col_combined_headroom_nothing
            .tap_leases_held_before_second_error,
        0
    );
    assert_eq!(
        r.col_combined_headroom_nothing
            .in_flight_tiles_before_second_error,
        0
    );

    assert_eq!(
        r.col_combined_headroom_first_lease
            .tap_leases_held_before_second_error,
        1
    );
    assert_eq!(
        r.col_combined_headroom_first_lease
            .in_flight_tiles_before_second_error,
        1
    );

    assert_eq!(
        r.col_combined_headroom_cloned_column
            .tap_leases_held_before_second_error,
        0
    );
    assert_eq!(
        r.col_combined_headroom_cloned_column
            .in_flight_tiles_before_second_error,
        1
    );

    for comb in [
        &r.col_combined_headroom_nothing,
        &r.col_combined_headroom_first_lease,
        &r.col_combined_headroom_cloned_column,
    ] {
        assert!(
            comb.available_write_tiles_before_second_error >= 1,
            "{}: expected >=1 writable tile before 2nd error",
            comb.mode
        );
        assert_eq!(comb.triggers_fired, 2, "{}: expected 2 triggers", comb.mode);
        assert_eq!(comb.dropped_events, 0, "{}: expected 0 drops", comb.mode);
        assert_eq!(
            comb.required_errors_received, 2,
            "{}: expected 2 required errors",
            comb.mode
        );
        assert!(comb.recycled_all, "{}: expected all tiles recycled", comb.mode);
    }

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

#[test]
fn exercise_5_independent_post_producer_death_reader_and_negative_proofs() {
    let r = run_exercise_5();

    assert!(r.row.producer_dropped_before_decode);
    assert!(r.row_subscriber.producer_dropped_before_decode);
    assert!(r.col.producer_dropped_before_decode);

    // Column, Row (TracingLayer + Registry), AND graduated Row (RingweaveSubscriber,
    // zero-Registry) all pass the full 8/8 symbolic contract (including `follows_from`
    // edge, both `stage` updates across workers, control char `\u{0001}`, and signed
    // `-3_i64`) with ZERO producer handles / `SymbolDict` alive!
    for res in [&r.row, &r.row_subscriber, &r.col] {
        assert!(
            res.full_contract_report.complete,
            "{}: expected full 8/8 contract PASS, got {:?}",
            res.assembly,
            res.full_contract_report
        );
        assert_eq!(res.full_contract_report.expected_count, 8, "{}", res.assembly);
        assert_eq!(res.full_contract_report.observed_count, 8, "{}", res.assembly);
        assert_eq!(res.full_contract_report.missing_events, 0, "{}", res.assembly);
        assert_eq!(res.full_contract_report.wrong_parent_links, 0, "{}", res.assembly);
        assert_eq!(res.full_contract_report.missing_fields, 0, "{}", res.assembly);
        assert_eq!(res.full_contract_report.unexpected_fields, 0, "{}", res.assembly);
        assert!(res.follows_from_observed, "{}", res.assembly);
        assert_eq!(res.stage_updates_observed, vec!["parsed", "routed"], "{}", res.assembly);
        assert_eq!(res.error_status_observed, Some(TypedValue::I64(-3)), "{}", res.assembly);
        assert_eq!(
            res.error_payload_observed,
            Some(TypedValue::Str("a\u{0001}b".to_owned())),
            "{}",
            res.assembly
        );
    }

    // Negative verifier proof #1a: Substituted parent (`req_a` error -> `req_b` stamp).
    let np = &r.negative_proofs;
    for rep in [
        &np.substituted_parent_row,
        &np.substituted_parent_row_subscriber,
        &np.substituted_parent_col,
    ] {
        assert!(!rep.complete, "substituted parent must fail completeness");
        assert!(
            rep.wrong_parent_links >= 1,
            "substituted parent must report wrong_parent_links >= 1, got {rep:?}"
        );
    }

    // Negative verifier proof #1b: Cleared parent (`req_a` error -> `0`).
    for rep in [
        &np.cleared_parent_row,
        &np.cleared_parent_row_subscriber,
        &np.cleared_parent_col,
    ] {
        assert!(!rep.complete, "cleared parent (0) must fail completeness");
        assert!(
            rep.wrong_parent_links >= 1,
            "cleared parent (0) must report wrong_parent_links >= 1, got {rep:?}"
        );
    }

    // Negative verifier proof #2a: Omitted field occurrence.
    for rep in [
        &np.omitted_field_row,
        &np.omitted_field_row_subscriber,
        &np.omitted_field_col,
    ] {
        assert!(!rep.complete, "omitted field must fail completeness");
        assert!(
            rep.missing_fields >= 1,
            "omitted field must report missing_fields >= 1, got {rep:?}"
        );
    }

    // Negative verifier proof #2b: Unexpected injected field occurrence.
    for rep in [
        &np.unexpected_field_row,
        &np.unexpected_field_row_subscriber,
        &np.unexpected_field_col,
    ] {
        assert!(!rep.complete, "unexpected field must fail completeness");
        assert!(
            rep.unexpected_fields >= 1,
            "unexpected field must report unexpected_fields >= 1, got {rep:?}"
        );
    }

    // Negative verifier proof #3: Missing / unbound `extra.key_sym` dictionary (bare `UInt16`).
    assert!(
        np.missing_dictionary_rejected,
        "bare UInt16 extra.key_sym must return Err(DecodeError::MissingExtraDictionary), got: {}",
        np.missing_dictionary_error
    );
    assert!(
        np.missing_dictionary_error.contains("Dictionary(UInt16, Utf8)"),
        "unexpected error message: {}",
        np.missing_dictionary_error
    );

    // Cross-producer symbol isolation (`toolkit-review0` §3).
    assert!(np.cross_producer_symbol_isolation_ok);
}

#[test]
fn repeated_field_occurrences_control_chars_and_i64_vs_u64_preserved() {
    let callsite = DictionaryArray::<UInt16Type>::try_new(
        UInt16Array::from(vec![0u16]),
        Arc::new(StringArray::from(vec!["acme::evt"])),
    )
    .expect("valid callsite dict");

    let extra_struct_fields = Fields::from(vec![
        Field::new(
            "key_sym",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("val", DataType::Utf8, false),
        Field::new("tag", DataType::UInt8, false),
    ]);
    let extra_item_field = Arc::new(Field::new(
        "item",
        DataType::Struct(extra_struct_fields.clone()),
        true,
    ));
    let struct_builder = StructBuilder::new(
        extra_struct_fields,
        vec![
            Box::new(StringDictionaryBuilder::<UInt16Type>::new()),
            Box::new(StringBuilder::new()),
            Box::new(UInt8Builder::new()),
        ],
    );
    let mut list_builder = ListBuilder::new(struct_builder).with_field(extra_item_field);
    {
        let sb = list_builder.values();
        for (k, v, tag) in [
            ("tag", "v1", ExtraValueTag::Utf8),
            ("ctrl", "a\u{0001}b\u{0000}c\u{001f}d", ExtraValueTag::Utf8),
            ("tag", "v2", ExtraValueTag::Utf8),
            ("pos", "3", ExtraValueTag::I64),
            ("cnt", "3", ExtraValueTag::U64),
        ] {
            sb.field_builder::<StringDictionaryBuilder<UInt16Type>>(0)
                .unwrap()
                .append_value(k);
            sb.field_builder::<StringBuilder>(1)
                .unwrap()
                .append_value(v);
            sb.field_builder::<UInt8Builder>(2)
                .unwrap()
                .append_value(tag as u8);
            sb.append(true);
        }
    }
    list_builder.append(true);
    let extra_list = list_builder.finish();

    let batch = RecordBatch::try_new(
        soa_schema(),
        vec![
            Arc::new(UInt64Array::from(vec![1u64])) as ArrayRef,
            Arc::new(UInt64Array::from(vec![42u64])) as ArrayRef,
            Arc::new(UInt64Array::from(vec![0u64])) as ArrayRef,
            Arc::new(UInt8Array::from(vec![4u8])) as ArrayRef,
            Arc::new(UInt8Array::from(vec![2u8])) as ArrayRef,
            Arc::new(callsite) as ArrayRef,
            Arc::new(UInt64Array::from(vec![None::<u64>])) as ArrayRef,
            Arc::new(UInt64Array::from(vec![None::<u64>])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![None::<bool>])) as ArrayRef,
            Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            Arc::new(extra_list) as ArrayRef,
        ],
    )
    .expect("valid column batch");

    let obs = normalize_column_batches(&[batch]);
    assert_eq!(obs.len(), 1);
    assert_eq!(
        obs[0].fields,
        vec![
            ("tag".to_owned(), TypedValue::Str("v1".to_owned())),
            (
                "ctrl".to_owned(),
                TypedValue::Str("a\u{0001}b\u{0000}c\u{001f}d".to_owned())
            ),
            ("tag".to_owned(), TypedValue::Str("v2".to_owned())),
            ("pos".to_owned(), TypedValue::I64(3)),
            ("cnt".to_owned(), TypedValue::U64(3)),
        ]
    );
    assert_eq!(
        obs[0].fields_named("tag"),
        vec![
            &TypedValue::Str("v1".to_owned()),
            &TypedValue::Str("v2".to_owned())
        ]
    );
    assert_eq!(obs[0].field("pos"), Some(&TypedValue::I64(3)));
    assert_eq!(obs[0].field("cnt"), Some(&TypedValue::U64(3)));

    let expected_exact = vec![SymbolicExpected {
        sym_id: None,
        kind: NormalizedKind::Event,
        level: 2,
        name: Some("evt"),
        match_key: None,
        parent_or_subject: ExpectedLink::None,
        follows_from: None,
        fields: vec![
            ("tag".to_owned(), TypedValue::Str("v1".to_owned())),
            (
                "ctrl".to_owned(),
                TypedValue::Str("a\u{0001}b\u{0000}c\u{001f}d".to_owned()),
            ),
            ("tag".to_owned(), TypedValue::Str("v2".to_owned())),
            ("pos".to_owned(), TypedValue::I64(3)),
            ("cnt".to_owned(), TypedValue::U64(3)),
        ],
        reject_unexpected_fields: true,
    }];
    assert!(verify_symbolic_completeness(&expected_exact, &obs, 0).complete);

    // Dropping the second repeated `tag` occurrence MUST fail with `missing_fields == 1`.
    let mut missing_dup = obs.clone();
    missing_dup[0].fields.remove(2);
    let rep_missing = verify_symbolic_completeness(&expected_exact, &missing_dup, 0);
    assert!(!rep_missing.complete);
    assert_eq!(rep_missing.missing_fields, 1);

    // Reversing repeated `tag` order (`v2` before `v1`) MUST fail with `field_mismatches >= 1`.
    let mut swapped_dup = obs.clone();
    swapped_dup[0].fields.swap(0, 2);
    let rep_swapped = verify_symbolic_completeness(&expected_exact, &swapped_dup, 0);
    assert!(!rep_swapped.complete);
    assert!(rep_swapped.field_mismatches >= 1);
}

fn cpus(guard: &AffinityGuard) -> (usize, usize) {
    let [a, b, ..] = guard.available_cpus() else {
        panic!("this probe requires two allowed CPUs");
    };
    (*a, *b)
}

fn moved_span(d: &Dispatch) {
    let s = with_default(d, || tracing::info_span!("checkout", stage = tracing::field::Empty));
    thread::scope(|scope| {
        scope.spawn(move || {
            with_default(d, || {
                let _enter = s.enter();
                tracing::Span::current().record("stage", "via_current");
                s.record("stage", "via_handle");
            })
        });
    });
}

fn row(registry: bool, run: impl FnOnce(&Dispatch)) -> Vec<NormalizedObservation> {
    let (p, mut r) = pool(Config::fixed(8, 64, 2048));
    let d = if registry {
        Dispatch::new(
            tracing_subscriber::registry()
                .with(TracingLayer::single(p, NoClock, RowPolicy::Authoritative, true)),
        )
    } else {
        Dispatch::new(RingweaveSubscriber::new(p, NoClock, RowPolicy::Authoritative).with_render_debug(true))
    };
    run(&d);
    drop(d);
    let mut batches = vec![];
    let mut a = ArrowProcessor::new(&[KnownKey::u64("status")], 64, |b| batches.push(b));
    r.cut().drain_all(64, &mut a);
    drop(a);
    drop(r);
    normalize_row_batches(&batches)
}

fn column(registry: bool, key: &'static str, run: impl FnOnce(&Dispatch)) -> Vec<NormalizedObservation> {
    let p = SoaTilePool::with_columns(
        &[SoaColumnSpec::u64(key)],
        1,
        8,
        CapacityMode::Capped(8),
        DeliveryPolicy::Authoritative,
    );
    let d = if registry {
        Dispatch::new(
            tracing_subscriber::registry().with(SoaTracingLayer::new(p.clone(), NoClock, true)),
        )
    } else {
        Dispatch::new(SoaTracingSubscriber::new(p.clone(), NoClock, true))
    };
    run(&d);
    drop(d);
    p.flush_and_close();
    let mut c = SoaTileArrowConverter::new(p.clone(), ClockCalibration::identity(0));
    let mut batches = vec![];
    while let Some(tile) = p.recv_tile() {
        batches.push(c.convert(tile));
    }
    assert_eq!(p.dropped_events(), 0);
    drop(c);
    drop(p);
    normalize_column_batches(&batches)
}

fn check_updates(obs: Vec<NormalizedObservation>) {
    let stages: Vec<_> = obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Record)
        .filter_map(|o| o.field("stage").cloned())
        .collect();
    assert_eq!(
        stages,
        [
            TypedValue::Str("via_current".into()),
            TypedValue::Str("via_handle".into())
        ]
    );
}

#[test]
fn row_subscriber_after_move() {
    check_updates(row(true, moved_span));
    check_updates(row(false, moved_span));
}

#[test]
fn column_subscriber_after_move() {
    check_updates(column(true, "status", moved_span));
    check_updates(column(false, "status", moved_span));
}

// Feed real callbacks. Constructing Arrow by hand bypasses the bug under test.
fn check_field(emit: fn(), key: &str, expected: &[TypedValue]) {
    let run = |d: &Dispatch| with_default(d, emit);
    for obs in [row(true, run), column(true, "status", run)] {
        assert_eq!(obs.len(), 1);
        assert_eq!(obs[0].fields_named(key), expected.iter().collect::<Vec<_>>());
    }
}

#[test]
fn positive_signed_promotion() {
    check_field(|| tracing::info!(status = 3_i64), "status", &[TypedValue::I64(3)]);
}

#[test]
fn repeated_promoted_key() {
    check_field(
        || tracing::info!(status = 1_u64, status = 2_u64),
        "status",
        &[TypedValue::U64(1), TypedValue::U64(2)],
    );
}

#[test]
fn bytes_keep_their_tag() {
    check_field(
        || tracing::info!(bytes = &[1_u8, 2, 255][..]),
        "bytes",
        &[TypedValue::Bytes(vec![1, 2, 255])],
    );
}

#[test]
fn origin_thread_is_an_application_field_in_column() {
    let obs = column(true, "origin_thread", |d| {
        with_default(d, || tracing::info!(origin_thread = 98_u64))
    });
    assert_eq!(obs.len(), 1);
    assert_eq!(obs[0].field("origin_thread"), Some(&TypedValue::U64(98)));
}

#[test]
fn nested_incident_reports_missing_context() {
    let affinity = AffinityGuard::capture();
    let (a, b) = cpus(&affinity);
    let p = SoaTilePool::new(b + 1, 16, 16, DeliveryPolicy::Authoritative);
    tracing::subscriber::with_default(SoaTracingSubscriber::new(p.clone(), NoClock, true), || {
        affinity.pin_to(b);
        let root = tracing::info_span!(parent: None, "root");
        affinity.pin_to(a);
        let child = tracing::info_span!(parent: &root, "child");
        tracing::error!(parent: &child, status = 503_u64);
        drop(child);
        for _ in 3..3 * TILE_ROWS {
            tracing::info!(parent: None, status = 200_u64);
        }
        affinity.pin_to(b);
        drop(root);
    });
    p.flush_and_close();
    let mut out = Vec::new();
    let mut recorder = SoaFlightRecorder::new(
        p.clone(),
        ClockCalibration::identity(0),
        SoaFlightRecorderConfig::default(),
        |b| out.push(b),
    )
    .with_pool_trigger_sweep();
    while let Some(t) = p.recv_tile() {
        recorder.on_tile(t);
    }
    let stats = recorder.finish();
    let obs = normalize_column_batches(&out);
    assert_eq!(stats.total_rows_ingested, 3074);
    assert_eq!(stats.triggers_fired, 1);
    assert_eq!(p.dropped_events(), 0);
    let broken = count_broken_parent_links(&obs);
    assert!(
        broken == 0 || stats.unresolved_parent_links > 0,
        "{broken} broken links but zero reported"
    );
}
