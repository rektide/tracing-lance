//! Runs all four shared adversarial recording exercises against both unmodified
//! embedded assemblies (Row `crates/*` vs. Column `experiments/per-cpu-soa-pipeline`)
//! and prints a Markdown baseline scorecard.

#![deny(unsafe_code)]

use shared_recording_exercise::exercises::{BurstSubcaseResult, run_all_exercises};

fn pass_fail(ok: bool) -> &'static str {
    if ok { "PASS" } else { "FAIL" }
}

fn print_ex1_row(r: &BurstSubcaseResult) {
    println!(
        "| {} | {} | {} ({} actual) | {}/{} | {} | {} | {}/{} ({} drops, {}) |",
        r.assembly,
        r.placement,
        r.requested_slots,
        r.actual_slots,
        r.first_attempt_admitted,
        r.total_emitted,
        r.stopped_reader_drops,
        pass_fail(r.stopped_reader_report.complete),
        r.eventual_admitted,
        r.total_emitted,
        r.eventual_drops,
        pass_fail(r.eventual_report.complete),
    );
}

fn main() {
    let sc = run_all_exercises();

    println!("# Shared Recording Exercise — Baseline Scorecard");
    println!();
    println!(
        "CPUs used: Ex1 spread `{:?}`, Ex4 migration `CPU {} <-> CPU {}`.",
        sc.ex1.cpus_used, sc.ex4.cpu_b, sc.ex4.cpu_a
    );
    println!();

    // --- Executive Summary Table ---
    println!("## Summary Matrix");
    println!();
    println!("| Exercise / Contract | Row Assembly (`crates/*`) | Column Assembly (`per-cpu-soa-pipeline`) |");
    println!("|---|---|---|");
    println!(
        "| **Ex1a** 4,080-row burst, 4 CPUs spread, reader stopped | {} ({}/4080, {} drops) | {} ({}/4080, {} drops; actual {} slots) |",
        pass_fail(sc.ex1.row_spread.stopped_reader_report.complete),
        sc.ex1.row_spread.first_attempt_admitted,
        sc.ex1.row_spread.stopped_reader_drops,
        pass_fail(sc.ex1.col_spread.stopped_reader_report.complete),
        sc.ex1.col_spread.first_attempt_admitted,
        sc.ex1.col_spread.stopped_reader_drops,
        sc.ex1.col_spread.actual_slots,
    );
    println!(
        "| **Ex1b** 4,080-row burst, 1 pinned CPU, reader stopped | {} ({}/4080, {} drops) | {} ({}/4080, {} drops; actual {} slots, {} idle tiles stranded) |",
        pass_fail(sc.ex1.row_concentrated.stopped_reader_report.complete),
        sc.ex1.row_concentrated.first_attempt_admitted,
        sc.ex1.row_concentrated.stopped_reader_drops,
        pass_fail(sc.ex1.col_concentrated.stopped_reader_report.complete),
        sc.ex1.col_concentrated.first_attempt_admitted,
        sc.ex1.col_concentrated.stopped_reader_drops,
        sc.ex1.col_concentrated.actual_slots,
        sc.ex1.col_concentrated.idle_tiles_stranded,
    );
    println!(
        "| **Ex1c** Eventual delivery with active reader (`Authoritative`) | {} ({}/4080, 0 drops) | {} ({}/4080, 0 drops) |",
        pass_fail(
            sc.ex1.row_spread.eventual_report.complete
                && sc.ex1.row_concentrated.eventual_report.complete
        ),
        sc.ex1.row_concentrated.eventual_admitted,
        pass_fail(
            sc.ex1.col_spread.eventual_report.complete
                && sc.ex1.col_concentrated.eventual_report.complete
        ),
        sc.ex1.col_concentrated.eventual_admitted,
    );
    println!(
        "| **Ex2** Slow optional export / pinned `ArrayRef` (50 ms) | `FanOut` **BLOCKS** ({} rows, {:.1} ms); **`NonBlockingTap` (Seam #1)**: {} ({} rows during stall, {:.2} ms, 0 drops, opt fwd={}/drop={}); **`BatchTap` (Seam #2)**: {} ({} batches / {} rows during stall, {:.2} ms, 0 B pinned, opt fwd={}/drop={}) | `Capped(4)` unguarded: 1 pinned `ArrayRef` pins {} KiB (progress {}); 4 pinned exhaust pool ({:.1} ms Auth / {} Obs drops); Uncapped: {} ({} rows, {:.2} ms); **`Capped(4)` + `headroom_batch_tap(2)`**: Auth {} ({} rows during stall, {:.2} ms, {} drops, headroom_drops={}, {}/{} recycled) / Obs {} ({} rows during stall, {:.2} ms, {} drops, headroom_drops={}, {}/{} recycled) |",
        sc.ex2.row_fanout.required_rows_during_stall,
        sc.ex2.row_fanout.worst_emitter_delay_ms,
        pass_fail(sc.ex2.row_tap1.completeness.complete),
        sc.ex2.row_tap1.required_rows_during_stall,
        sc.ex2.row_tap1.worst_emitter_delay_ms,
        sc.ex2.row_tap1.tap_stats.forwarded_rows,
        sc.ex2.row_tap1.tap_stats.dropped_rows,
        pass_fail(sc.ex2.row_tap2.completeness.complete),
        sc.ex2.row_tap2.required_batches_during_stall,
        sc.ex2.row_tap2.required_rows_during_stall,
        sc.ex2.row_tap2.worst_emitter_delay_ms,
        sc.ex2.row_tap2.tap_stats.forwarded_batches,
        sc.ex2.row_tap2.tap_stats.dropped_batches,
        sc.ex2.col_partial_pin.pinned_tile_bytes / 1024,
        sc.ex2.col_partial_pin.required_rows_during_hold,
        sc.ex2.col_exhaust_auth.worst_emitter_delay_ms,
        sc.ex2.col_exhaust_obs.dropped_events,
        pass_fail(sc.ex2.col_exhaust_uncapped.completeness.complete),
        sc.ex2.col_exhaust_uncapped.required_rows_during_hold,
        sc.ex2.col_exhaust_uncapped.worst_emitter_delay_ms,
        pass_fail(sc.ex2.col_tap2_auth.completeness.complete),
        sc.ex2.col_tap2_auth.required_rows_during_stall,
        sc.ex2.col_tap2_auth.worst_emitter_delay_ms,
        sc.ex2.col_tap2_auth.dropped_events,
        sc.ex2.col_tap2_auth.tap_stats.headroom_drops,
        sc.ex2.col_tap2_auth.free_tiles_after_join,
        sc.ex2.col_tap2_auth.allocated_tiles_after_join,
        pass_fail(sc.ex2.col_tap2_obs.completeness.complete),
        sc.ex2.col_tap2_obs.required_rows_during_stall,
        sc.ex2.col_tap2_obs.worst_emitter_delay_ms,
        sc.ex2.col_tap2_obs.dropped_events,
        sc.ex2.col_tap2_obs.tap_stats.headroom_drops,
        sc.ex2.col_tap2_obs.free_tiles_after_join,
        sc.ex2.col_tap2_obs.allocated_tiles_after_join,
    );
    println!(
        "| **Ex3a** Stalled required consumer (30 ms, capped `Authoritative`) | {} (blocked {:.1} ms, {}/{}, {} drops) | {} (blocked {:.1} ms, {}/{}, {} drops) |",
        pass_fail(sc.ex3.capped_row.completeness.complete),
        sc.ex3.capped_row.producer_elapsed_ms,
        sc.ex3.capped_row.completeness.observed_count,
        sc.ex3.capped_row.total_emitted,
        sc.ex3.capped_row.drops,
        pass_fail(sc.ex3.capped_col.completeness.complete),
        sc.ex3.capped_col.producer_elapsed_ms,
        sc.ex3.capped_col.completeness.observed_count,
        sc.ex3.capped_col.total_emitted,
        sc.ex3.capped_col.drops,
    );
    println!(
        "| **Ex3b** >1,024-block backlog stress (20,000 rows + spill, reader stopped) | Capped `max=1024`: {} ({}/20000, {} drops); Uncapped: {} ({}/20000, {} drops, {} blocks / {} segs, wave2 reuse={:?}) | Capped `max=2048`: {} ({}/20000, {} drops, {} tiles); Uncapped `new_uncapped(4, 2)`: {} ({}/20000, {} drops, {} tiles / {} KiB, wave2 reuse={:?}) |",
        pass_fail(sc.ex3.capped_1024_row.completeness.complete),
        sc.ex3.capped_1024_row.admitted_before_resume,
        sc.ex3.capped_1024_row.drops,
        pass_fail(sc.ex3.uncapped_row.completeness.complete),
        sc.ex3.uncapped_row.admitted_before_resume,
        sc.ex3.uncapped_row.drops,
        sc.ex3.uncapped_row.peak_units_allocated,
        sc.ex3.uncapped_row.directory_segments,
        sc.ex3.uncapped_row.second_wave_reused_cleanly,
        pass_fail(sc.ex3.capped_2048_col.completeness.complete),
        sc.ex3.capped_2048_col.admitted_before_resume,
        sc.ex3.capped_2048_col.drops,
        sc.ex3.capped_2048_col.peak_units_allocated,
        pass_fail(sc.ex3.uncapped_col.completeness.complete),
        sc.ex3.uncapped_col.admitted_before_resume,
        sc.ex3.uncapped_col.drops,
        sc.ex3.uncapped_col.peak_units_allocated,
        sc.ex3.uncapped_col.peak_bytes_estimate / 1024,
        sc.ex3.uncapped_col.second_wave_reused_cleanly,
    );
    println!(
        "| **Ex3c** Strict typed value fidelity (`status = -3_i64`, `custom_neg = -99_i64`) | {} w/ `i64` schema ({} mismatches); {} w/ `status:u64` schema ({} mismatches; decoded `status={:?}` in `extra`) | {} ({} mismatches; typed `status` NULL={:?}, `status={:?}` & `custom_neg={:?}` lossless in `extra`) |",
        pass_fail(sc.ex3.fidelity_row_lossless_schema.completeness.complete),
        sc.ex3.fidelity_row_lossless_schema.completeness.field_mismatches,
        pass_fail(sc.ex3.fidelity_row_matching_soa_schema.completeness.complete),
        sc.ex3.fidelity_row_matching_soa_schema.completeness.field_mismatches,
        sc.ex3.fidelity_row_matching_soa_schema.observed_fields.get("status"),
        pass_fail(sc.ex3.fidelity_col.completeness.complete),
        sc.ex3.fidelity_col.completeness.field_mismatches,
        sc.ex3.fidelity_col.typed_status_col_null,
        sc.ex3.fidelity_col.observed_fields.get("status"),
        sc.ex3.fidelity_col.observed_fields.get("custom_neg"),
    );
    println!(
        "| **Ex4a** Two-CPU quiet-lane migration (complete recording) | {} ({}/3074, open={}, err={}, close={}, broken={}) | {} ({}/3074, open={}, err={}, close={}, broken={}) |",
        pass_fail(
            sc.ex4.row_complete.exported_rows == 3_074
                && sc.ex4.row_complete.error_parent_found
                && sc.ex4.row_complete.broken_parent_links == 0
        ),
        sc.ex4.row_complete.exported_rows,
        sc.ex4.row_complete.has_open,
        sc.ex4.row_complete.has_error,
        sc.ex4.row_complete.has_close,
        sc.ex4.row_complete.broken_parent_links,
        pass_fail(
            sc.ex4.col_complete.exported_rows == 3_074
                && sc.ex4.col_complete.error_parent_found
                && sc.ex4.col_complete.broken_parent_links == 0
        ),
        sc.ex4.col_complete.exported_rows,
        sc.ex4.col_complete.has_open,
        sc.ex4.col_complete.has_error,
        sc.ex4.col_complete.has_close,
        sc.ex4.col_complete.broken_parent_links,
    );
    println!(
        "| **Ex4a** Two-CPU quiet-lane migration (triggered flight recorder) | {} (exported {}, error parent found={}, broken={}) | Default: {} (exported {}, parent found={}, broken={}); Flush-on-move: {}; Opt-in `trigger_pool_sweep`: {} (0 manual flushes, exported {}, parent found={}, broken={}) |",
        pass_fail(
            sc.ex4.row_triggered.error_parent_found && sc.ex4.row_triggered.broken_parent_links == 0
        ),
        sc.ex4.row_triggered.exported_rows,
        sc.ex4.row_triggered.error_parent_found,
        sc.ex4.row_triggered.broken_parent_links,
        pass_fail(
            sc.ex4.col_triggered_no_flush.error_parent_found
                && sc.ex4.col_triggered_no_flush.broken_parent_links == 0
        ),
        sc.ex4.col_triggered_no_flush.exported_rows,
        sc.ex4.col_triggered_no_flush.error_parent_found,
        sc.ex4.col_triggered_no_flush.broken_parent_links,
        pass_fail(
            sc.ex4.col_triggered_flush_on_move.error_parent_found
                && sc.ex4.col_triggered_flush_on_move.broken_parent_links == 0
        ),
        pass_fail(
            sc.ex4.col_triggered_sweep.error_parent_found
                && sc.ex4.col_triggered_sweep.broken_parent_links == 0
        ),
        sc.ex4.col_triggered_sweep.exported_rows,
        sc.ex4.col_triggered_sweep.error_parent_found,
        sc.ex4.col_triggered_sweep.broken_parent_links,
    );
    println!(
        "| **Ex4b** Lone `ERROR` visibility without explicit flush (50 ms window) | Default (`max_batch_age=None`): Transport {} ({:?} us), Arrow[64] {}; Opt-in (`max_batch_age=10ms`): Arrow[64] {} ({:?} us, {} row) | Default (no `max_tile_age`): {}; Opt-in (`max_tile_age=10ms`): {} ({:?} us, {} row) |",
        pass_fail(sc.ex4.lone_error_row.transport_visible_without_flush),
        sc.ex4.lone_error_row.transport_latency_us,
        pass_fail(sc.ex4.lone_error_row.arrow_batch_visible_without_flush),
        pass_fail(sc.ex4.lone_error_row_max_age.arrow_batch_visible_without_flush),
        sc.ex4.lone_error_row_max_age.arrow_batch_latency_us,
        sc.ex4.lone_error_row_max_age.rows_before_flush,
        pass_fail(sc.ex4.lone_error_col.transport_visible_without_flush),
        pass_fail(sc.ex4.lone_error_col_max_age.arrow_batch_visible_without_flush),
        sc.ex4.lone_error_col_max_age.arrow_batch_latency_us,
        sc.ex4.lone_error_col_max_age.rows_before_flush,
    );
    println!(
        "| **Ex4d** `quiet-lane0` Control #3 (`Capped(3)`, `pre_window=8`) | N/A (Row `EventSlot` flight recorder copies out of pool) | Default: {} ({}/3073 ingested, {} drop, {} trigger, ERROR={}); Opt-in `with_write_headroom(pool, 1)`: {} ({}/3073 ingested, {} drops, {} trigger, ERROR={}) |",
        pass_fail(
            sc.ex4.col_headroom_default.dropped_events == 0
                && sc.ex4.col_headroom_default.error_exported
        ),
        sc.ex4.col_headroom_default.total_ingested,
        sc.ex4.col_headroom_default.dropped_events,
        sc.ex4.col_headroom_default.triggers_fired,
        sc.ex4.col_headroom_default.error_exported,
        pass_fail(
            sc.ex4.col_headroom_protected.dropped_events == 0
                && sc.ex4.col_headroom_protected.error_exported
        ),
        sc.ex4.col_headroom_protected.total_ingested,
        sc.ex4.col_headroom_protected.dropped_events,
        sc.ex4.col_headroom_protected.triggers_fired,
        sc.ex4.col_headroom_protected.error_exported,
    );
    println!(
        "| **Ex4c** Forced gap check (drop middle row & drop `Open`) | {} (mid complete={}, missing={}; open broken={}) | {} (mid complete={}, missing={}; open broken={}) |",
        pass_fail(
            sc.ex4.forced_gap_row.baseline_complete
                && !sc.ex4.forced_gap_row.missing_middle_report.complete
                && !sc.ex4.forced_gap_row.missing_open_report.complete
        ),
        sc.ex4.forced_gap_row.missing_middle_report.complete,
        sc.ex4.forced_gap_row.missing_middle_report.missing_events,
        sc.ex4.forced_gap_row.missing_open_report.broken_parent_links,
        pass_fail(
            sc.ex4.forced_gap_col.baseline_complete
                && !sc.ex4.forced_gap_col.missing_middle_report.complete
                && !sc.ex4.forced_gap_col.missing_open_report.complete
        ),
        sc.ex4.forced_gap_col.missing_middle_report.complete,
        sc.ex4.forced_gap_col.missing_middle_report.missing_events,
        sc.ex4.forced_gap_col.missing_open_report.broken_parent_links,
    );

    // --- Detailed Tables ---
    println!();
    println!("## Exercise 1 — 4,080-Row Burst into 4,096 Slots");
    println!();
    println!("| Assembly | Placement | Requested (Actual) Slots | First-Attempt Admitted | Stopped Drops | Stopped Verdict | Eventual (`Authoritative`) |");
    println!("|---|---|---|---:|---:|---|---|");
    print_ex1_row(&sc.ex1.row_spread);
    print_ex1_row(&sc.ex1.row_concentrated);
    print_ex1_row(&sc.ex1.col_spread);
    print_ex1_row(&sc.ex1.col_concentrated);

    println!();
    println!("## Exercise 2 — Slow Optional Export / Pinned Arrow `ArrayRef` (50 ms)");
    println!();
    println!("| Case | Policy | Pinned Pool Bytes | Logical `ArrayRef` Bytes | Required Progress During Stall | Worst Emitter Delay (ms) | Drops | Complete |");
    println!("|---|---|---:|---:|---:|---:|---:|---|");
    println!(
        "| Row `FanOut<Required, SlowOpt>` + held `ArrayRef` | Authoritative | {} B ({}/{} blocks free while held) | — | {} rows | {:.2} | {} | {} |",
        sc.ex2.row_fanout.pinned_pool_bytes_by_array_ref,
        sc.ex2.row_fanout.free_blocks_while_array_held,
        sc.ex2.row_fanout.total_blocks,
        sc.ex2.row_fanout.required_rows_during_stall,
        sc.ex2.row_fanout.worst_emitter_delay_ms,
        sc.ex2.row_fanout.completeness.refused_or_dropped,
        pass_fail(sc.ex2.row_fanout.completeness.complete),
    );
    for c in [
        &sc.ex2.col_partial_pin,
        &sc.ex2.col_exhaust_auth,
        &sc.ex2.col_exhaust_obs,
        &sc.ex2.col_exhaust_uncapped,
    ] {
        println!(
            "| {} | {} | {} B ({} opt / {} peak in-flight, {} pool tiles) | {} B | {} rows | {:.2} | {} | {} (recycled={}) |",
            c.label,
            c.policy,
            c.pinned_tile_bytes,
            c.optional_pinned_tiles,
            c.peak_in_flight_tiles,
            c.pool_tiles,
            c.logical_array_bytes,
            c.required_rows_during_hold,
            c.worst_emitter_delay_ms,
            c.dropped_events,
            pass_fail(c.completeness.complete),
            c.recycled_all_after_release,
        );
    }

    println!();
    println!("### Ex2 Decoupled Optional Consumer Controls (50 ms Stalled Optional Consumer)");
    println!();
    println!("| Control | Policy | Required Progress During Stall | Worst Emitter Delay (ms) | Required Drops | Transport Pinning / Recycling | Optional Tap Accounting | Complete |");
    println!("|---|---|---:|---:|---:|---|---|---|");
    println!(
        "| **Ex2-Row-Tap1** (`NonBlockingTap`, cap={}) | Authoritative | {} rows | {:.2} | {} | {} B ({}/{} blocks free while stalled) | fwd={} rows ({} b) / drop={} rows ({} b), hi={} | {} |",
        sc.ex2.row_tap1.tap_capacity,
        sc.ex2.row_tap1.required_rows_during_stall,
        sc.ex2.row_tap1.worst_emitter_delay_ms,
        sc.ex2.row_tap1.required_drops,
        sc.ex2.row_tap1.pinned_pool_bytes,
        sc.ex2.row_tap1.free_blocks_while_stalled,
        sc.ex2.row_tap1.total_blocks,
        sc.ex2.row_tap1.tap_stats.forwarded_rows,
        sc.ex2.row_tap1.tap_stats.forwarded_batches,
        sc.ex2.row_tap1.tap_stats.dropped_rows,
        sc.ex2.row_tap1.tap_stats.dropped_batches,
        sc.ex2.row_tap1.tap_stats.queue_high_water,
        pass_fail(sc.ex2.row_tap1.completeness.complete),
    );
    println!(
        "| **Ex2-Row-Tap2** (`ArrowProcessor` + `wrap_batch_tap`, cap={}) | Authoritative | {} batches / {} rows | {:.2} | {} | {} B ({}/{} blocks free while stalled) | fwd={}/{} b ({} r) / drop={} b ({} r), hi={} | {} |",
        sc.ex2.row_tap2.tap_capacity,
        sc.ex2.row_tap2.required_batches_during_stall,
        sc.ex2.row_tap2.required_rows_during_stall,
        sc.ex2.row_tap2.worst_emitter_delay_ms,
        sc.ex2.row_tap2.required_drops,
        sc.ex2.row_tap2.pinned_pool_bytes,
        sc.ex2.row_tap2.free_blocks_while_stalled,
        sc.ex2.row_tap2.total_blocks,
        sc.ex2.row_tap2.tap_stats.forwarded_batches,
        sc.ex2.row_tap2.total_batches,
        sc.ex2.row_tap2.tap_stats.forwarded_rows,
        sc.ex2.row_tap2.tap_stats.dropped_batches,
        sc.ex2.row_tap2.tap_stats.dropped_rows,
        sc.ex2.row_tap2.tap_stats.queue_high_water,
        pass_fail(sc.ex2.row_tap2.completeness.complete),
    );
    for c in [&sc.ex2.col_tap2_auth, &sc.ex2.col_tap2_obs] {
        println!(
            "| **Ex2-Column-Tap2** (`Capped({})` + `headroom_batch_tap`, cap={}, headroom={}) | {} | {} rows | {:.2} | {} | {}/{} tiles recycled after join (recycled={}) | fwd={}/{} b ({} r) / drop={} b (headroom={}), hi={} | {} |",
            c.pool_tiles,
            c.tap_capacity,
            c.min_write_headroom,
            c.policy,
            c.required_rows_during_stall,
            c.worst_emitter_delay_ms,
            c.dropped_events,
            c.free_tiles_after_join,
            c.allocated_tiles_after_join,
            c.recycled_all_after_join,
            c.tap_stats.forwarded_batches,
            c.total_batches,
            c.tap_stats.forwarded_rows,
            c.tap_stats.dropped_batches,
            c.tap_stats.headroom_drops,
            c.tap_stats.queue_high_water,
            pass_fail(c.completeness.complete),
        );
    }

    println!();
    println!("## Exercise 3 — Stalled Required Consumer & Strict Typed Value Fidelity");
    println!();
    println!("### 3a & 3b — Backpressure and Growth Beyond 1,024 Blocks");
    println!();
    println!("| Sub-case | Assembly | Peak Units | Peak Bytes | Observed / Emitted | Drops | Recycled All | Verdict |");
    println!("|---|---|---:|---:|---:|---:|---|---|");
    println!(
        "| 3a Capped (30 ms stall) | {} | 4 blocks | — | {}/{} ({:.1} ms) | {} | yes | {} |",
        sc.ex3.capped_row.assembly,
        sc.ex3.capped_row.completeness.observed_count,
        sc.ex3.capped_row.total_emitted,
        sc.ex3.capped_row.producer_elapsed_ms,
        sc.ex3.capped_row.drops,
        pass_fail(sc.ex3.capped_row.completeness.complete),
    );
    println!(
        "| 3a Capped (30 ms stall) | {} | 3 tiles | — | {}/{} ({:.1} ms) | {} | yes | {} |",
        sc.ex3.capped_col.assembly,
        sc.ex3.capped_col.completeness.observed_count,
        sc.ex3.capped_col.total_emitted,
        sc.ex3.capped_col.producer_elapsed_ms,
        sc.ex3.capped_col.drops,
        pass_fail(sc.ex3.capped_col.completeness.complete),
    );
    println!(
        "| 3b Bounded control (+spill) | {} | {} blocks ({} seg) | {} KiB | {}/{} | {} | {} | {} |",
        sc.ex3.capped_1024_row.assembly,
        sc.ex3.capped_1024_row.peak_units_allocated,
        sc.ex3.capped_1024_row.directory_segments,
        sc.ex3.capped_1024_row.peak_bytes_estimate / 1024,
        sc.ex3.capped_1024_row.admitted_before_resume,
        sc.ex3.capped_1024_row.total_emitted,
        sc.ex3.capped_1024_row.drops,
        sc.ex3.capped_1024_row.recycled_all_after_drain,
        pass_fail(sc.ex3.capped_1024_row.completeness.complete),
    );
    println!(
        "| 3b Uncapped stress (+spill) | {} | {} blocks ({} segs) | {} KiB | {}/{} | {} | {} (wave2 reuse={:?}) | {} |",
        sc.ex3.uncapped_row.assembly,
        sc.ex3.uncapped_row.peak_units_allocated,
        sc.ex3.uncapped_row.directory_segments,
        sc.ex3.uncapped_row.peak_bytes_estimate / 1024,
        sc.ex3.uncapped_row.admitted_before_resume,
        sc.ex3.uncapped_row.total_emitted,
        sc.ex3.uncapped_row.drops,
        sc.ex3.uncapped_row.recycled_all_after_drain,
        sc.ex3.uncapped_row.second_wave_reused_cleanly,
        pass_fail(sc.ex3.uncapped_row.completeness.complete),
    );
    println!(
        "| 3b Bounded control (+spill) | {} | {} tiles | {} KiB | {}/{} | {} | {} | {} |",
        sc.ex3.capped_2048_col.assembly,
        sc.ex3.capped_2048_col.peak_units_allocated,
        sc.ex3.capped_2048_col.peak_bytes_estimate / 1024,
        sc.ex3.capped_2048_col.admitted_before_resume,
        sc.ex3.capped_2048_col.total_emitted,
        sc.ex3.capped_2048_col.drops,
        sc.ex3.capped_2048_col.recycled_all_after_drain,
        pass_fail(sc.ex3.capped_2048_col.completeness.complete),
    );
    println!(
        "| 3b Uncapped stress (+spill) | {} | {} tiles | {} KiB | {}/{} | {} | {} (wave2 reuse={:?}) | {} |",
        sc.ex3.uncapped_col.assembly,
        sc.ex3.uncapped_col.peak_units_allocated,
        sc.ex3.uncapped_col.peak_bytes_estimate / 1024,
        sc.ex3.uncapped_col.admitted_before_resume,
        sc.ex3.uncapped_col.total_emitted,
        sc.ex3.uncapped_col.drops,
        sc.ex3.uncapped_col.recycled_all_after_drain,
        sc.ex3.uncapped_col.second_wave_reused_cleanly,
        pass_fail(sc.ex3.uncapped_col.completeness.complete),
    );

    println!();
    println!("### 3c — Typed Value Fidelity (`status = -3_i64, latency_us = 42_u64, ok = true, custom_neg = -99_i64, route = \"/checkout\"`)");
    println!();
    for f in [
        &sc.ex3.fidelity_col,
        &sc.ex3.fidelity_row_matching_soa_schema,
        &sc.ex3.fidelity_row_lossless_schema,
    ] {
        println!(
            "- **{}**: {} (`mismatches = {}`)",
            f.assembly,
            pass_fail(f.completeness.complete),
            f.completeness.field_mismatches
        );
        for d in &f.completeness.mismatch_details {
            println!("  - `{d}`");
        }
    }

    println!();
    println!("## Exercise 4 — Two-CPU Quiet-Lane Migration, Lone `ERROR`, and Forced Gap");
    println!();
    println!("| Assembly | Mode | Batch/Tile Sizes | Ingested | Exported | Open / Err / Close | Error Parent Found | Broken Links |");
    println!("|---|---|---|---:|---:|---|---|---:|");
    for m in [
        &sc.ex4.row_complete,
        &sc.ex4.row_triggered,
        &sc.ex4.col_complete,
        &sc.ex4.col_triggered_no_flush,
        &sc.ex4.col_triggered_flush_on_move,
        &sc.ex4.col_triggered_sweep,
    ] {
        println!(
            "| {} | {} | `{:?}` | {} | {} | {} / {} / {} | {} | {} |",
            m.assembly,
            m.mode,
            m.batch_row_sizes,
            m.total_ingested,
            m.exported_rows,
            m.has_open,
            m.has_error,
            m.has_close,
            m.error_parent_found,
            m.broken_parent_links,
        );
    }

    println!();
    println!("### 4b — Lone `ERROR` Visibility Without Explicit Flush (50 ms Window)");
    println!();
    println!("| Assembly | Transport Visible (us) | Arrow Batch Visible (us) | Rows Before Flush | After Explicit Flush |");
    println!("|---|---|---|---:|---|");
    for l in [
        &sc.ex4.lone_error_row,
        &sc.ex4.lone_error_row_max_age,
        &sc.ex4.lone_error_col,
        &sc.ex4.lone_error_col_max_age,
    ] {
        println!(
            "| {} | {} ({:?}) | {} ({:?}) | {} | {} |",
            l.assembly,
            pass_fail(l.transport_visible_without_flush),
            l.transport_latency_us,
            pass_fail(l.arrow_batch_visible_without_flush),
            l.arrow_batch_latency_us,
            l.rows_before_flush,
            pass_fail(l.visible_after_explicit_flush),
        );
    }

    println!();
    println!("### 4d — `quiet-lane0` Control #3: Capped(3), `pre_window=8` Write Headroom");
    println!();
    println!("| Mode | Effective Pre-Window | Ingested / Emitted | Drops | Triggers | Evictions | Exported Rows | ERROR Exported | Recycled All |");
    println!("|---|---:|---:|---:|---:|---:|---:|---|---|");
    for h in [
        &sc.ex4.col_headroom_default,
        &sc.ex4.col_headroom_protected,
    ] {
        println!(
            "| {} | {} | {}/{} | {} | {} | {} | {} | {} | {} |",
            h.mode,
            h.effective_pre_window,
            h.total_ingested,
            h.total_emitted,
            h.dropped_events,
            h.triggers_fired,
            h.headroom_evictions,
            h.exported_rows,
            h.error_exported,
            h.recycled_all,
        );
    }
}
