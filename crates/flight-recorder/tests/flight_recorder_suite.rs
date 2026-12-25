#![forbid(unsafe_code)]

use arrow_array::{
    Array, ArrayRef, DictionaryArray, RecordBatch, StringArray,
    cast::AsArray,
    types::{UInt8Type, UInt16Type, UInt64Type},
};
use std::{
    cell::RefCell,
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, BatchTapLease, KnownKey, batch_tap};
use trace_capture::{DeliveryPolicy as RowDeliveryPolicy, RingweaveSubscriber};
use trace_column::{
    CapacityMode, DeliveryPolicy as ColumnDeliveryPolicy, Refusal, SoaColumnSpec,
    SoaTileArrowConverter, SoaTilePool, SoaTracingSubscriber, TILE_ROWS, headroom_batch_tap,
    reset_thread_state,
};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{
    ClockCalibration, DirectSite, EventSlot, Kind, NoClock, ScalarTag, SpillTag, direct_event_2,
    next_stamp, push_spill_field,
};
use trace_flight_recorder::{
    ColumnFlightRecorder, ColumnFlightRecorderConfig, LEVEL_DEBUG, LEVEL_ERROR, LEVEL_INFO,
    LEVEL_TRACE, RetentionBudget, RowFlightRecorder, RowFlightRecorderConfig, TriggerPolicy,
};
use trace_lease::{Config as LeaseConfig, Processor, TapEvent, non_blocking_tap, pool as lease_pool};
use tracing::dispatcher;

static SITE_TRACE: DirectSite = DirectSite {
    target: "app::worker",
    name: "step",
    level: LEVEL_TRACE,
    fields: &["seq_id", "latency_us"],
};

static SITE_DEBUG: DirectSite = DirectSite {
    target: "app::worker",
    name: "detail",
    level: LEVEL_DEBUG,
    fields: &["seq_id", "latency_us"],
};

static SITE_ERROR: DirectSite = DirectSite {
    target: "app::worker",
    name: "invariant_failed",
    level: LEVEL_ERROR,
    fields: &["seq_id", "latency_us"],
};

static SITE_SPILL_INFO: DirectSite = DirectSite {
    target: "app::spill",
    name: "request",
    level: LEVEL_INFO,
    fields: &["seq_id", "latency_us", "payload"],
};

static SITE_SPILL_ERROR: DirectSite = DirectSite {
    target: "app::spill",
    name: "request_failed",
    level: LEVEL_ERROR,
    fields: &["seq_id", "latency_us", "payload"],
};

fn make_row_ev(
    site: &'static DirectSite,
    seq_id: u64,
    latency_us: u64,
) -> EventSlot<&'static DirectSite> {
    direct_event_2(
        site,
        &NoClock,
        Kind::Event,
        0,
        (0, ScalarTag::U64, seq_id),
        (1, ScalarTag::U64, latency_us),
    )
}

fn make_row_ev_with_kind(
    site: &'static DirectSite,
    kind: Kind,
    stamp: u64,
    related: u64,
    seq_id: u64,
    latency_us: u64,
) -> EventSlot<&'static DirectSite> {
    EventSlot {
        site,
        timestamp: 0,
        stamp,
        related,
        v0: seq_id,
        v1: latency_us,
        spill_bytes: 0,
        spill_fields: 0,
        kind,
        idx0: 0,
        tag0: ScalarTag::U64,
        idx1: 1,
        tag1: ScalarTag::U64,
        count: 2,
        _pad: [0; 7],
    }
}

fn make_row_ev_with_spill(
    site: &'static DirectSite,
    seq_id: u64,
    latency_us: u64,
    payload: &str,
    spill_out: &mut Vec<u8>,
) -> EventSlot<&'static DirectSite> {
    let before = spill_out.len();
    assert!(push_spill_field(
        spill_out,
        2,
        SpillTag::Utf8,
        payload.as_bytes()
    ));
    let written = u16::try_from(spill_out.len() - before).expect("spill fits u16");
    let mut ev = direct_event_2(
        site,
        &NoClock,
        Kind::Event,
        0,
        (0, ScalarTag::U64, seq_id),
        (1, ScalarTag::U64, latency_us),
    );
    ev.spill_bytes = written;
    ev.spill_fields = 1;
    ev
}

#[derive(Debug, Clone)]
struct EnvelopeRow {
    stamp: u64,
    related: u64,
    kind: u8,
    level: u8,
}

fn decode_envelope(batches: &[RecordBatch]) -> Vec<EnvelopeRow> {
    let mut out = Vec::new();
    for batch in batches {
        let stamps = batch
            .column_by_name("stamp")
            .unwrap()
            .as_primitive::<UInt64Type>();
        let related = batch
            .column_by_name("related")
            .unwrap()
            .as_primitive::<UInt64Type>();
        let kinds = batch
            .column_by_name("kind")
            .unwrap()
            .as_primitive::<UInt8Type>();
        let levels = batch
            .column_by_name("level")
            .unwrap()
            .as_primitive::<UInt8Type>();
        for r in 0..batch.num_rows() {
            out.push(EnvelopeRow {
                stamp: stamps.value(r),
                related: related.value(r),
                kind: kinds.value(r),
                level: levels.value(r),
            });
        }
    }
    out
}

fn count_broken_links(rows: &[EnvelopeRow]) -> usize {
    let open_stamps: HashSet<u64> = rows
        .iter()
        .filter(|r| r.kind == Kind::Open as u8)
        .map(|r| r.stamp)
        .collect();
    rows.iter()
        .filter(|r| r.related != 0 && !open_stamps.contains(&r.related))
        .count()
}

fn extract_u64_column(batches: &[RecordBatch], col_name: &str) -> Vec<u64> {
    let mut out = Vec::new();
    for batch in batches {
        let col = batch
            .column_by_name(col_name)
            .unwrap()
            .as_primitive::<UInt64Type>();
        for r in 0..batch.num_rows() {
            out.push(col.value(r));
        }
    }
    out
}

fn extract_dict_str_column(batches: &[RecordBatch], col_name: &str) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        let dict = batch
            .column_by_name(col_name)
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .expect("dict str column");
        let vals = dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string dict values");
        let keys = dict.keys();
        for r in 0..batch.num_rows() {
            if dict.is_valid(r) {
                out.push(vals.value(usize::from(keys.value(r))).to_owned());
            }
        }
    }
    out
}

#[cfg(target_os = "linux")]
fn allowed_cpus() -> Vec<usize> {
    let Ok(status) = std::fs::read_to_string("/proc/thread-self/status") else {
        return Vec::new();
    };
    let Some(list) = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
    else {
        return Vec::new();
    };
    let mut cpus = Vec::new();
    for part in list.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        match part.split_once('-') {
            Some((lo, hi)) => {
                if let (Ok(lo), Ok(hi)) = (lo.trim().parse::<usize>(), hi.trim().parse::<usize>()) {
                    cpus.extend(lo..=hi);
                }
            }
            None => {
                if let Ok(cpu) = part.parse::<usize>() {
                    cpus.push(cpu);
                }
            }
        }
    }
    cpus.sort_unstable();
    cpus.dedup();
    cpus
}

// ============================================================================
// Test 1: Healthy steady state builds zero batches with Tier-1 metrics (Row + Column)
// ============================================================================
#[test]
fn healthy_steady_state_builds_zero_batches_with_tier1_metrics() {
    // --- Row adapter ---
    {
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(1_024)
            .with_policy(TriggerPolicy::new(LEVEL_ERROR, Some(100_000)))
            .with_budget(RetentionBudget::default().with_window(8, 2));
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let mut batches = Vec::new();
        let mut rec = RowFlightRecorder::new(cfg, &known, 4_096, |b| batches.push(b));
        let initial_cap = rec.current_ring_capacity_bytes();

        let mut chunk = Vec::with_capacity(256);
        for i in 0..50_000u64 {
            let site = if i % 2 == 0 { &SITE_TRACE } else { &SITE_DEBUG };
            chunk.push(make_row_ev(site, i, 40 + (i % 60)));
            if chunk.len() == 256 {
                rec.on_batch(&chunk, &[]);
                chunk.clear();
            }
        }
        if !chunk.is_empty() {
            rec.on_batch(&chunk, &[]);
        }
        rec.on_flush();

        let final_cap = rec.current_ring_capacity_bytes();
        let stats = rec.stats();
        let metrics = rec.metrics();
        drop(rec);

        assert_eq!(batches.len(), 0, "Row healthy traffic must emit 0 batches");
        assert_eq!(stats.batches_exported, 0);
        assert_eq!(stats.rows_exported, 0);
        assert_eq!(stats.triggers_fired, 0);
        assert_eq!(stats.total_rows_ingested, 50_000);
        assert!(stats.units_recycled_healthy >= 40);
        assert_eq!(metrics.total_events, 50_000);
        assert_eq!(metrics.error_events, 0);
        assert_eq!(metrics.latency.samples, 50_000);
        assert_eq!(metrics.latency.min, 40);
        assert_eq!(metrics.latency.max, 99);
        assert_eq!(
            final_cap, initial_cap,
            "Row steady-state ring capacity must stay strictly constant"
        );
    }

    // --- Column adapter (default HTTP schema with latency_us) ---
    {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 16, 16, ColumnDeliveryPolicy::Authoritative);
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::new(LEVEL_ERROR, Some(100_000)),
            RetentionBudget::default().with_window(8, 2),
        );
        let mut batches = Vec::new();
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.push(b),
        );

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        let total_tiles = 20usize;
        dispatcher::with_default(&dispatch, || {
            for t in 0..total_tiles {
                for r in 0..TILE_ROWS {
                    let lat = 50_u64 + ((t * TILE_ROWS + r) as u64 % 50);
                    tracing::info!(status = 200_u64, latency_us = lat);
                }
                while let Some(tile) = pool.try_recv_tile() {
                    rec.on_tile(tile);
                }
            }
        });
        pool.flush_and_close();
        while let Some(tile) = pool.try_recv_tile() {
            rec.on_tile(tile);
        }
        let stats = rec.finish();
        let expected_rows = (total_tiles * TILE_ROWS) as u64;

        assert_eq!(batches.len(), 0, "Column healthy traffic must emit 0 batches");
        assert_eq!(stats.batches_exported, 0);
        assert_eq!(stats.rows_exported, 0);
        assert_eq!(stats.triggers_fired, 0);
        assert_eq!(stats.total_rows_ingested, expected_rows);
        assert_eq!(stats.units_recycled_healthy, total_tiles as u64);
        assert_eq!(stats.metrics.total_events, expected_rows);
        assert_eq!(stats.metrics.error_events, 0);
        assert_eq!(stats.metrics.latency.samples, expected_rows);
        assert_eq!(stats.metrics.latency.min, 50);
        assert_eq!(stats.metrics.latency.max, 99);
        assert_eq!(pool.in_flight_batches(), 0, "0 Arc<TileGuard> in healthy steady state");
        assert_eq!(pool.free_tiles(), 16, "all Column tiles must recycle");
    }

    // --- Column adapter on envelope_only() schema (no latency_us column) ---
    {
        reset_thread_state();
        let pool = SoaTilePool::envelope_only(
            1,
            8,
            CapacityMode::Capped(8),
            ColumnDeliveryPolicy::Authoritative,
        );
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::new(LEVEL_ERROR, Some(10)),
            RetentionBudget::default().with_window(2, 0),
        );
        let mut batches = Vec::new();
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.push(b),
        );
        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        dispatcher::with_default(&dispatch, || {
            for _ in 0..2 * TILE_ROWS {
                tracing::info!(latency_us = 999_u64);
            }
            tracing::error!(latency_us = 1_u64);
        });
        pool.flush_and_close();
        while let Some(tile) = pool.recv_tile() {
            rec.on_tile(tile);
        }
        let stats = rec.finish();
        assert_eq!(
            stats.metrics.latency.samples, 0,
            "envelope_only pool must skip latency_us scan cleanly"
        );
        assert_eq!(stats.triggers_fired, 1);
        assert!(!batches.is_empty());
    }
}

// ============================================================================
// Test 2: Manual trigger at exact block/tile boundary with zero subsequent input
// ============================================================================
#[test]
fn manual_trigger_at_exact_block_boundary_with_no_more_input_exports_pre_window() {
    // --- Row adapter: exact block boundary + zero subsequent input ---
    {
        const BLOCK_CAP: usize = 64;
        const PRE_W: usize = 4;
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(BLOCK_CAP)
            .with_budget(RetentionBudget::default().with_window(PRE_W, 2));
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let batches = RefCell::new(Vec::new());
        let mut rec =
            RowFlightRecorder::new(cfg, &known, 4_096, |b| batches.borrow_mut().push(b));

        // Ingest exact 6 full blocks (384 rows); block 6 seals and `current` is EMPTY.
        let events: Vec<_> = (0..(6 * BLOCK_CAP) as u64)
            .map(|i| make_row_ev(&SITE_TRACE, i, 20))
            .collect();
        rec.on_batch(&events, &[]);
        assert!(batches.borrow().is_empty(), "no batches before manual trigger");
        assert_eq!(rec.retained_history_blocks(), PRE_W);

        // Trigger right at the exact block boundary with ZERO further input!
        rec.trigger_now();

        // Must export immediately even before on_flush()!
        let ids_after_trigger = extract_u64_column(&batches.borrow(), "seq_id");
        let expected: Vec<u64> = ((2 * BLOCK_CAP) as u64..(6 * BLOCK_CAP) as u64).collect();
        assert_eq!(
            ids_after_trigger, expected,
            "Row trigger_now() at exact block boundary must immediately export trailing pre_trigger_units"
        );

        // Subsequent on_flush() with no new input must NOT duplicate anything.
        rec.on_flush();
        let ids_after_flush = extract_u64_column(&batches.borrow(), "seq_id");
        assert_eq!(ids_after_flush, expected);

        let stats = rec.stats();
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(stats.manual_triggers, 1);
        assert_eq!(stats.rows_exported, (PRE_W * BLOCK_CAP) as u64);
    }

    // --- Row adapter: trigger_now() with non-empty current partial block ---
    {
        const BLOCK_CAP: usize = 32;
        const PRE_W: usize = 2;
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(BLOCK_CAP)
            .with_budget(RetentionBudget::default().with_window(PRE_W, 1));
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let batches = RefCell::new(Vec::new());
        let mut rec =
            RowFlightRecorder::new(cfg, &known, 4_096, |b| batches.borrow_mut().push(b));

        // 3 full blocks + 7 partial rows = 103 rows.
        let events: Vec<_> = (0..(3 * BLOCK_CAP + 7) as u64)
            .map(|i| make_row_ev(&SITE_TRACE, i, 15))
            .collect();
        rec.on_batch(&events, &[]);
        assert!(batches.borrow().is_empty());

        rec.trigger_now();
        let ids = extract_u64_column(&batches.borrow(), "seq_id");
        let expected: Vec<u64> = (BLOCK_CAP as u64..(3 * BLOCK_CAP + 7) as u64).collect();
        assert_eq!(
            ids, expected,
            "Row trigger_now() must export pre-window PLUS non-empty current partial block immediately"
        );
    }

    // --- Column adapter: exact tile boundary + zero subsequent input ---
    {
        reset_thread_state();
        const PRE_W: usize = 4;
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("seq_id")],
            1,
            16,
            CapacityMode::Capped(16),
            ColumnDeliveryPolicy::Authoritative,
        );
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default().with_window(PRE_W, 2),
        );
        let batches = RefCell::new(Vec::new());
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.borrow_mut().push(b),
        )
        .with_pool_trigger_sweep();

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        dispatcher::with_default(&dispatch, || {
            for i in 0..(6 * TILE_ROWS) as u64 {
                tracing::info!(seq_id = i);
            }
        });
        while let Some(tile) = pool.try_recv_tile() {
            rec.on_tile(tile);
        }
        assert!(batches.borrow().is_empty(), "no batches before manual trigger");
        assert_eq!(rec.retained_window_tiles(), PRE_W);

        // Trigger right at the exact tile boundary with ZERO further input!
        rec.trigger_now();
        let ids = extract_u64_column(&batches.borrow(), "seq_id");
        let expected: Vec<u64> = ((2 * TILE_ROWS) as u64..(6 * TILE_ROWS) as u64).collect();
        assert_eq!(
            ids, expected,
            "Column trigger_now() at exact tile boundary must immediately export trailing pre_trigger_units"
        );

        // Now add 5 partial rows in quiet lane and call trigger_now() again (sweep picks them up).
        dispatcher::with_default(&dispatch, || {
            for i in 0..5u64 {
                tracing::info!(seq_id = 100_000 + i);
            }
        });
        rec.trigger_now();
        let all_ids = extract_u64_column(&batches.borrow(), "seq_id");
        assert_eq!(all_ids.len(), PRE_W * TILE_ROWS + 5);
        assert_eq!(
            &all_ids[PRE_W * TILE_ROWS..],
            &[100_000, 100_001, 100_002, 100_003, 100_004]
        );

        let stats = rec.finish();
        assert_eq!(stats.triggers_fired, 2);
        assert_eq!(stats.manual_triggers, 2);
        assert_eq!(stats.quiet_sweep_tiles, 1);
    }
}

// ============================================================================
// Test 3: Nested two-CPU / two-lane incident recovers root & reports evicted ancestor
// ============================================================================
#[test]
fn nested_two_cpu_incident_recovers_root_and_reports_evicted_ancestor() {
    // --- Row adapter Part 1: late root on quiet second lane recovered (`broken == 0`) ---
    {
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(64)
            .with_budget(RetentionBudget::default().with_window(2, 1));
        let mut batches = Vec::new();

        // Drive two independent Row lanes into one `RowFlightRecorder`:
        // Lane B (quiet) opens `root` and arrives AFTER Lane A's trigger + post-trigger window closes!
        let root_stamp = next_stamp();
        let child_stamp = next_stamp();
        let root_open = make_row_ev_with_kind(&SITE_DEBUG, Kind::Open, root_stamp, 0, 1, 10);
        let child_open =
            make_row_ev_with_kind(&SITE_DEBUG, Kind::Open, child_stamp, root_stamp, 2, 10);
        let err_ev =
            make_row_ev_with_kind(&SITE_ERROR, Kind::Event, next_stamp(), child_stamp, 3, 50);

        let mut lane_a = Vec::with_capacity(4 * 64 + 2);
        lane_a.push(child_open);
        lane_a.push(err_ev);
        for i in 4..(4 * 64 + 4) as u64 {
            lane_a.push(make_row_ev(&SITE_TRACE, i, 15));
        }

        let mut rec = RowFlightRecorder::new(
            cfg,
            &[KnownKey::u64("seq_id"), KnownKey::u64("latency_us")],
            4_096,
            |b| batches.push(b),
        );
        rec.on_batch(&lane_a, &[]);
        rec.on_flush();
        assert_eq!(rec.stats().triggers_fired, 1);
        assert!(
            rec.stats().unresolved_parent_links >= 1,
            "root must be pending before quiet lane B arrives"
        );

        // Now quiet lane B delivers `root`'s Open block AFTER `post_trigger_units` is exhausted!
        rec.on_batch(std::slice::from_ref(&root_open), &[]);
        let stats = rec.finish();

        assert_eq!(stats.triggers_fired, 1);
        assert!(
            stats.resolved_late_parent_units >= 1,
            "Row recorder must recover late root block, got {stats:?}"
        );
        assert_eq!(stats.unresolved_parent_links, 0);
        let rows = decode_envelope(&batches);
        assert_eq!(
            count_broken_links(&rows),
            0,
            "Row nested incident must have 0 broken links"
        );
    }

    // --- Row adapter Part 2: genuinely evicted root reports `unresolved_parent_links > 0` ---
    {
        let (pool, mut reader) = lease_pool::<EventSlot<trace_capture::TracingSite>>(
            LeaseConfig::fixed(32, 64, 4096),
        );
        let dispatch = dispatcher::Dispatch::new(RingweaveSubscriber::new(
            Arc::clone(&pool),
            NoClock,
            RowDeliveryPolicy::Authoritative,
        ));
        dispatcher::with_default(&dispatch, || {
            let root = tracing::info_span!(parent: None, "evicted_row_root");
            for _ in 0..(4 * 64) {
                tracing::info!(parent: None, status = 200_u64);
            }
            let child = tracing::info_span!(parent: &root, "child_after_eviction");
            tracing::error!(parent: &child, status = 503_u64);
            drop(child);
            drop(root);
        });
        drop(dispatch);
        pool.close();

        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(64)
            .with_budget(RetentionBudget::default().with_window(1, 0));
        let mut batches = Vec::new();
        let mut rec = RowFlightRecorder::new(cfg, &[KnownKey::u64("status")], 4_096, |b| {
            batches.push(b);
        });
        reader.cut().drain_all(64, &mut rec);
        let stats = rec.finish();

        assert_eq!(stats.triggers_fired, 1);
        assert!(
            stats.unresolved_parent_links >= 1,
            "Row genuinely evicted ancestor must be reported via unresolved_parent_links > 0, got {stats:?}"
        );
    }

    // --- Column adapter Part 1: nested 2-CPU incident recovers root (`broken == 0`) ---
    {
        #[cfg(target_os = "linux")]
        let cpus = allowed_cpus();
        #[cfg(not(target_os = "linux"))]
        let cpus: Vec<usize> = Vec::new();

        let slot_count = cpus
            .iter()
            .copied()
            .max()
            .map_or(2, |max_cpu| (max_cpu + 1).max(2));
        let pool = SoaTilePool::new(slot_count, 16, 16, ColumnDeliveryPolicy::Authoritative);
        let pool_tx = Arc::clone(&pool);
        let cpus_for_thread = cpus.clone();

        let emitter = thread::spawn(move || {
            reset_thread_state();
            let dispatch =
                dispatcher::Dispatch::new(SoaTracingSubscriber::new(pool_tx, NoClock, true));
            dispatcher::with_default(&dispatch, || {
                #[cfg(target_os = "linux")]
                let pin_if_two = |idx: usize| {
                    if cpus_for_thread.len() >= 2 {
                        let target = cpus_for_thread[idx];
                        trace_cpu_hint::pin_current_thread(&[target])
                            .expect("pin emitter thread to allowed CPU");
                        assert_eq!(trace_cpu_hint::current_cpu_id(), target);
                    }
                };
                #[cfg(not(target_os = "linux"))]
                let _ = &cpus_for_thread;

                #[cfg(target_os = "linux")]
                pin_if_two(1);
                let root = tracing::info_span!(parent: None, "col_root");

                #[cfg(target_os = "linux")]
                pin_if_two(0);
                let child = tracing::info_span!(parent: &root, "col_child");
                tracing::error!(parent: &child, status = 503_u64);
                drop(child);
                for _ in 3..(3 * TILE_ROWS) {
                    tracing::info!(parent: None, status = 200_u64);
                }

                #[cfg(target_os = "linux")]
                pin_if_two(1);
                drop(root);
            });
        });
        emitter.join().expect("Column emitter thread panicked");

        pool.flush_and_close();
        let mut batches = Vec::new();
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            ColumnFlightRecorderConfig::default(),
            |b| batches.push(b),
        )
        .with_pool_trigger_sweep();
        while let Some(tile) = pool.recv_tile() {
            rec.on_tile(tile);
        }
        let stats = rec.finish();

        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(pool.dropped_events(), 0);
        assert_eq!(stats.unresolved_parent_links, 0);
        let rows = decode_envelope(&batches);
        assert_eq!(
            count_broken_links(&rows),
            0,
            "Column nested incident must recover root ancestor (broken == 0)"
        );
    }

    // --- Column adapter Part 2: genuinely evicted root reports `unresolved_parent_links > 0` ---
    {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 16, 16, ColumnDeliveryPolicy::Authoritative);
        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        dispatcher::with_default(&dispatch, || {
            let root = tracing::info_span!(parent: None, "evicted_col_root");
            for _ in 0..(3 * TILE_ROWS) {
                tracing::info!(parent: None, status = 200_u64);
            }
            let child = tracing::info_span!(parent: &root, "child_after_eviction");
            tracing::error!(parent: &child, status = 503_u64);
            drop(child);
            drop(root);
        });
        drop(dispatch);

        pool.flush_and_close();
        let mut batches = Vec::new();
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default().with_window(1, 0),
        );
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.push(b),
        );
        while let Some(tile) = pool.recv_tile() {
            rec.on_tile(tile);
        }
        let stats = rec.finish();

        assert_eq!(stats.triggers_fired, 1);
        assert!(
            stats.unresolved_parent_links >= 1,
            "Column genuinely evicted ancestor must report unresolved_parent_links > 0, got {stats:?}"
        );
    }
}

// ============================================================================
// Test 4: Quiet stop and lone ERROR visibility (Row DriverHandle + Column max_tile_age)
// ============================================================================
#[test]
fn quiet_stop_and_lone_error_visibility() {
    // --- Row adapter via DriverHandle + on_flush ---
    {
        let (pool, reader) = lease_pool::<EventSlot<trace_capture::TracingSite>>(
            LeaseConfig::fixed(8, 256, 2048),
        );
        let (tx, rx) = mpsc::channel::<RecordBatch>();
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(1_024)
            .with_budget(RetentionBudget::default().with_window(4, 1));
        let rec = RowFlightRecorder::new(cfg, &[KnownKey::u64("status")], 4_096, move |b| {
            let _ = tx.send(b);
        });
        let handle = DriverHandle::spawn(
            reader,
            rec,
            ParkedWake {
                spin_iters: 4,
                max_park: Duration::from_millis(2),
            },
            64,
        );

        let dispatch = dispatcher::Dispatch::new(RingweaveSubscriber::new(
            Arc::clone(&pool),
            NoClock,
            RowDeliveryPolicy::Authoritative,
        ));
        dispatcher::with_default(&dispatch, || {
            tracing::error!(status = 500_u64);
        });

        // Quiet stop: no further traffic, explicit flush delivers the lone ERROR immediately.
        let drained = handle.flush();
        assert_eq!(drained, 1);
        let batch = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Row DriverHandle flush must deliver lone ERROR batch");
        assert_eq!(batch.num_rows(), 1);
        let levels = batch
            .column_by_name("level")
            .unwrap()
            .as_primitive::<UInt8Type>();
        assert_eq!(levels.value(0), LEVEL_ERROR);

        drop(dispatch);
        let rec = handle.shutdown();
        let stats = rec.stats();
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(stats.rows_exported, 1);
    }

    // --- Column adapter via with_max_tile_age(10ms).spawn() (no manual flush!) ---
    {
        reset_thread_state();
        let pool = SoaTilePool::new(2, 8, 8, ColumnDeliveryPolicy::Authoritative);
        let (tx, rx) = mpsc::channel::<RecordBatch>();
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default().with_window(4, 1),
        );
        let handle = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            move |b| {
                let _ = tx.send(b);
            },
        )
        .with_max_tile_age(Duration::from_millis(10))
        .with_poll_interval(Duration::from_millis(2))
        .spawn();

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        let emit_at = Instant::now();
        dispatcher::with_default(&dispatch, || {
            tracing::error!(status = 502_u64);
        });

        // Do NOT call pool.flush_all() — max_tile_age must surface the lone ERROR automatically!
        let batch = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Column with_max_tile_age(10ms) must automatically surface lone ERROR");
        assert_eq!(batch.num_rows(), 1);
        let levels = batch
            .column_by_name("level")
            .unwrap()
            .as_primitive::<UInt8Type>();
        assert_eq!(levels.value(0), LEVEL_ERROR);
        assert!(
            emit_at.elapsed() < Duration::from_secs(2),
            "lone error surfaced promptly"
        );

        drop(dispatch);
        pool.flush_and_close();
        let stats = handle.join().expect("Column recorder thread panicked");
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(stats.rows_exported, 1);
    }
}

// ============================================================================
// Test 5: Overlapping triggers deduplicate without duplicate rows (Row + Column)
// ============================================================================
#[test]
fn overlapping_triggers_deduplicate_without_duplicate_rows() {
    // --- Row adapter ---
    {
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(64)
            .with_policy(TriggerPolicy::new(LEVEL_ERROR, Some(5_000)))
            .with_budget(RetentionBudget::default().with_window(4, 2));
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let mut batches = Vec::new();
        let mut rec = RowFlightRecorder::new(cfg, &known, 256, |b| batches.push(b));

        // 12 blocks of 64 events = 768 events; triggers in blocks 6, 7, and 8 (overlapping!).
        for i in 0..768u64 {
            let (site, lat) = match i {
                400 => (&SITE_TRACE, 12_000),
                470 => (&SITE_ERROR, 30),
                520 => (&SITE_TRACE, 15_000),
                _ => (&SITE_TRACE, 20),
            };
            let ev = make_row_ev(site, i, lat);
            rec.on_batch(std::slice::from_ref(&ev), &[]);
        }
        rec.on_flush();
        let stats = rec.stats();
        let metrics = rec.metrics();
        drop(rec);

        let ids = extract_u64_column(&batches, "seq_id");
        assert!(!ids.is_empty());
        for w in ids.windows(2) {
            assert_eq!(
                w[1],
                w[0] + 1,
                "Row overlapping triggers must preserve exact contiguous order with 0 duplicates"
            );
        }
        assert!(ids.contains(&400));
        assert!(ids.contains(&470));
        assert!(ids.contains(&520));
        assert_eq!(stats.triggers_fired, 3);
        assert_eq!(metrics.latency_anomalies, 2);
        assert_eq!(metrics.error_events, 1);
    }

    // --- Column adapter ---
    {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("seq_id"), SoaColumnSpec::u64("latency_us")],
            1,
            16,
            CapacityMode::Capped(16),
            ColumnDeliveryPolicy::Authoritative,
        );
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::new(LEVEL_ERROR, Some(5_000)),
            RetentionBudget::default().with_window(4, 2),
        );
        let mut batches = Vec::new();
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.push(b),
        );

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        let t5 = 5 * TILE_ROWS as u64 + 10;
        let t6 = 6 * TILE_ROWS as u64 + 20;
        let t7 = 7 * TILE_ROWS as u64 + 30;

        dispatcher::with_default(&dispatch, || {
            for i in 0..(10 * TILE_ROWS) as u64 {
                if i == t5 {
                    tracing::info!(seq_id = i, latency_us = 12_000_u64);
                } else if i == t6 {
                    tracing::error!(seq_id = i, latency_us = 25_u64);
                } else if i == t7 {
                    tracing::info!(seq_id = i, latency_us = 18_000_u64);
                } else {
                    tracing::info!(seq_id = i, latency_us = 20_u64);
                }
                while let Some(tile) = pool.try_recv_tile() {
                    rec.on_tile(tile);
                }
            }
        });
        pool.flush_and_close();
        while let Some(tile) = pool.try_recv_tile() {
            rec.on_tile(tile);
        }
        let stats = rec.finish();

        let ids = extract_u64_column(&batches, "seq_id");
        assert!(!ids.is_empty());
        for w in ids.windows(2) {
            assert_eq!(
                w[1],
                w[0] + 1,
                "Column overlapping triggers must preserve exact contiguous order with 0 duplicates"
            );
        }
        assert!(ids.contains(&t5));
        assert!(ids.contains(&t6));
        assert!(ids.contains(&t7));
        assert_eq!(stats.triggers_fired, 3);
        assert_eq!(stats.metrics.latency_anomalies, 2);
        assert_eq!(stats.metrics.error_events, 1);
    }
}

// ============================================================================
// Test 6: Row spill byte budget strictly enforced and evictions accounted (G6)
// ============================================================================
#[test]
fn row_spill_byte_budget_enforced_and_evictions_accounted() {
    // Part 1: Multi-block spill ceiling evicts oldest history blocks and preserves exact payloads.
    {
        const BLOCK_CAP: usize = 16;
        const SPILL_LIMIT: usize = 1_024;
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(BLOCK_CAP)
            .with_budget(
                RetentionBudget::default()
                    .with_window(8, 0)
                    .with_max_spill_bytes(Some(SPILL_LIMIT)),
            );
        let known = [
            KnownKey::u64("seq_id"),
            KnownKey::u64("latency_us"),
            KnownKey::dict_str("payload"),
        ];
        let mut batches = Vec::new();
        let mut rec = RowFlightRecorder::new(cfg, &known, 4_096, |b| batches.push(b));

        // Each event carries a 28-byte payload + 4-byte spill header = 32 spill bytes.
        // 1 block (16 events) = 512 spill bytes -> at most 2 blocks fit in 1,024 bytes!
        // Ingest 8 full healthy blocks (4,096 total spill bytes) and check budget at every step.
        for block_idx in 0..8u64 {
            let mut evs = Vec::with_capacity(BLOCK_CAP);
            let mut spill = Vec::new();
            for r in 0..BLOCK_CAP as u64 {
                let seq = block_idx * BLOCK_CAP as u64 + r;
                let payload = format!("row-{seq:024}");
                assert_eq!(payload.len(), 28);
                evs.push(make_row_ev_with_spill(
                    &SITE_SPILL_INFO,
                    seq,
                    10,
                    &payload,
                    &mut spill,
                ));
            }
            rec.on_batch(&evs, &spill);
            assert!(
                rec.retained_spill_bytes() <= SPILL_LIMIT,
                "retained_spill_bytes={} exceeded limit={SPILL_LIMIT} after block {block_idx}",
                rec.retained_spill_bytes()
            );
        }

        let pre_stats = rec.stats();
        assert_eq!(pre_stats.batches_exported, 0);
        assert!(
            pre_stats.spill_budget_evictions >= 6,
            "expected >= 6 spill-budget evictions across 8 blocks of 512B under 1024B cap, got {pre_stats:?}"
        );
        assert!(
            rec.retained_history_blocks() <= 2,
            "at most 2 blocks of 512B can survive under 1024B cap, got {}",
            rec.retained_history_blocks()
        );

        // Now inject an error event with spill and flush.
        let mut err_spill = Vec::new();
        let err_ev = make_row_ev_with_spill(
            &SITE_SPILL_ERROR,
            999,
            50,
            "err-000000000000000000000999",
            &mut err_spill,
        );
        rec.on_batch(std::slice::from_ref(&err_ev), &err_spill);
        rec.on_flush();

        let ids = extract_u64_column(&batches, "seq_id");
        let payloads = extract_dict_str_column(&batches, "payload");
        assert!(
            ids.len() <= 2 * BLOCK_CAP + 1,
            "only blocks surviving the spill budget + trigger should export, got {}",
            ids.len()
        );
        assert_eq!(ids.last().copied(), Some(999));
        assert_eq!(
            payloads.last().map(String::as_str),
            Some("err-000000000000000000000999")
        );
    }

    // Part 2: Mid-block spill ceiling seals early rather than overflowing `max_spill_bytes`.
    {
        const SPILL_LIMIT: usize = 256;
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(1_024)
            .with_budget(
                RetentionBudget::default()
                    .with_window(8, 0)
                    .with_max_spill_bytes(Some(SPILL_LIMIT)),
            );
        let known = [
            KnownKey::u64("seq_id"),
            KnownKey::u64("latency_us"),
            KnownKey::dict_str("payload"),
        ];
        let mut batches = Vec::new();
        let mut rec = RowFlightRecorder::new(cfg, &known, 4_096, |b| batches.push(b));

        let mut evs = Vec::new();
        let mut spill = Vec::new();
        for seq in 0..32u64 {
            let payload = format!("midblock-spill-payload-{seq:09}"); // 32B + 4B hdr = 36B
            evs.push(make_row_ev_with_spill(
                &SITE_SPILL_INFO,
                seq,
                5,
                &payload,
                &mut spill,
            ));
        }
        rec.on_batch(&evs, &spill);
        assert!(
            rec.retained_spill_bytes() <= SPILL_LIMIT,
            "mid-block spill budget must never exceed {SPILL_LIMIT}, got {}",
            rec.retained_spill_bytes()
        );
        assert!(
            rec.stats().spill_budget_evictions >= 1,
            "mid-block spill overflow must account evictions"
        );
    }
}

// ============================================================================
// Test 7: Bounded tracked opens & pending ancestors cap memory and count evictions (G6)
// ============================================================================
#[test]
fn bounded_tracked_opens_caps_memory_and_counts_evictions() {
    const MAX_OPENS: usize = 16;
    const MAX_PENDING: usize = 8;

    // --- Row adapter ---
    {
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(16)
            .with_budget(
                RetentionBudget::default()
                    .with_window(2, 0)
                    .with_ancestor_limits(MAX_OPENS, MAX_PENDING),
            );
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let mut batches = Vec::new();
        let mut rec = RowFlightRecorder::new(cfg, &known, 4_096, |b| batches.push(b));

        // 1. Export 64 distinct Open spans (ERROR level so every block triggers export).
        let opens: Vec<_> = (0..64u64)
            .map(|i| {
                make_row_ev_with_kind(&SITE_ERROR, Kind::Open, next_stamp(), 0, i, 10)
            })
            .collect();
        rec.on_batch(&opens, &[]);
        rec.on_flush();

        assert!(
            rec.tracked_opens_len() <= MAX_OPENS,
            "Row tracked_opens_len={} must stay <= {MAX_OPENS}",
            rec.tracked_opens_len()
        );
        assert_eq!(rec.stats().tracked_opens_evicted, (64 - MAX_OPENS) as u64);

        // 2. Export 20 distinct ERROR events referencing 20 missing parent stamps.
        let missing_links: Vec<_> = (0..20u64)
            .map(|i| {
                let fake_parent = 0xDEAD_0000_0000_0000 | (i + 1);
                make_row_ev_with_kind(&SITE_ERROR, Kind::Event, next_stamp(), fake_parent, 100 + i, 10)
            })
            .collect();
        rec.on_batch(&missing_links, &[]);
        rec.on_flush();

        let stats = rec.stats();
        assert!(
            rec.unresolved_parents_len() <= MAX_PENDING,
            "Row unresolved_parents_len={} must stay <= {MAX_PENDING}",
            rec.unresolved_parents_len()
        );
        assert_eq!(stats.unresolved_parent_links, MAX_PENDING as u64);
        assert_eq!(stats.pending_ancestors_evicted, (20 - MAX_PENDING) as u64);
    }

    // --- Column adapter (bounded tracked opens) ---
    {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 16, 16, ColumnDeliveryPolicy::Authoritative);
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default()
                .with_window(2, 0)
                .with_ancestor_limits(MAX_OPENS, MAX_PENDING),
        );
        let mut batches = Vec::new();
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.push(b),
        );

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        let held_spans: Vec<_> = dispatcher::with_default(&dispatch, || {
            (0..64)
                .map(|_| tracing::error_span!(parent: None, "bounded_open"))
                .collect()
        });
        pool.flush_and_close();
        while let Some(tile) = pool.try_recv_tile() {
            rec.on_tile(tile);
        }

        assert!(
            rec.tracked_opens_len() <= MAX_OPENS,
            "Column tracked_opens_len={} must stay <= {MAX_OPENS}",
            rec.tracked_opens_len()
        );
        let stats = rec.finish();
        assert_eq!(stats.tracked_opens_evicted, (64 - MAX_OPENS) as u64);
        drop(held_spans);
    }

    // --- Column adapter (bounded pending ancestors) ---
    {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 16, 16, ColumnDeliveryPolicy::Authoritative);
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default()
                .with_window(2, 0)
                .with_ancestor_limits(MAX_OPENS, MAX_PENDING),
        );
        let mut batches = Vec::new();
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            |b| batches.push(b),
        );

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        // Create 20 distinct root spans, evict them from the 2-tile window, then
        // emit 20 ERROR child events referencing those 20 evicted parents (keeping
        // `roots` alive across flush so Close rows don't re-submit the same links).
        let held_roots: Vec<_> = dispatcher::with_default(&dispatch, || {
            let roots: Vec<_> = (0..20)
                .map(|_| tracing::info_span!(parent: None, "evicted_parent"))
                .collect();
            for _ in 0..(4 * TILE_ROWS) {
                tracing::info!(parent: None, status = 200_u64);
            }
            for root in &roots {
                tracing::error!(parent: root, status = 500_u64);
            }
            roots
        });
        pool.flush_and_close();
        while let Some(tile) = pool.try_recv_tile() {
            rec.on_tile(tile);
        }
        assert!(
            rec.unresolved_parents_len() <= MAX_PENDING,
            "Column unresolved_parents_len={} must stay <= {MAX_PENDING}",
            rec.unresolved_parents_len()
        );
        let stats = rec.finish();
        assert_eq!(stats.unresolved_parent_links, MAX_PENDING as u64);
        assert_eq!(stats.pending_ancestors_evicted, (20 - MAX_PENDING) as u64);
        drop(held_roots);
    }
}

// ============================================================================
// Test 8: Column combined headroom with held array and BatchTap (Capped(3))
// ============================================================================
#[test]
fn column_combined_headroom_with_held_array_and_batch_tap() {
    #[derive(Clone, Copy, Debug)]
    enum OptionalRetention {
        Nothing,
        FirstLease,
        ClonedColumnLeaseDropped,
    }

    let run_case = |mode: OptionalRetention| {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 3, 3, ColumnDeliveryPolicy::Observability);
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default().with_window(8, 0),
        );

        let (tap_tx, tap_rx) = batch_tap(4);
        let required_errors = Arc::new(AtomicUsize::new(0));
        let req_err_bg = Arc::clone(&required_errors);

        let mut recorder = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            headroom_batch_tap(
                Arc::clone(&pool),
                1,
                move |batch: Arc<RecordBatch>| {
                    let rows = decode_envelope(&[(*batch).clone()]);
                    let errs = rows.iter().filter(|r| r.level == LEVEL_ERROR).count();
                    req_err_bg.fetch_add(errs, Ordering::Relaxed);
                },
                tap_tx,
            ),
        )
        .with_pool_write_headroom(1);

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));

        // 1. Flush first error into the tap.
        dispatcher::with_default(&dispatch, || {
            tracing::error!(status = 500_u64, route = "/err1");
        });
        pool.flush_all();
        while let Some(tile) = pool.try_recv_tile() {
            recorder.on_tile(tile);
        }

        let first_lease = tap_rx
            .try_recv()
            .expect("first error batch must be tapped while 2 writable tiles remain");

        let mut held_lease: Option<BatchTapLease> = None;
        let mut held_col: Option<ArrayRef> = None;
        match mode {
            OptionalRetention::Nothing => {
                drop(first_lease);
                assert_eq!(pool.in_flight_batches(), 0);
                assert_eq!(pool.free_tiles(), 3);
            }
            OptionalRetention::FirstLease => {
                held_lease = Some(first_lease);
                assert_eq!(pool.in_flight_batches(), 1);
                assert_eq!(pool.free_tiles(), 2);
            }
            OptionalRetention::ClonedColumnLeaseDropped => {
                let col = Arc::clone(first_lease.column_by_name("stamp").unwrap());
                drop(first_lease);
                held_col = Some(col);
                assert!(tap_rx.try_recv().is_err());
                assert_eq!(pool.in_flight_batches(), 1);
                assert_eq!(pool.free_tiles(), 2);
            }
        }

        // 2. Emit and consume two full healthy tiles.
        dispatcher::with_default(&dispatch, || {
            for _tile_idx in 0..2 {
                for _ in 0..TILE_ROWS {
                    tracing::info!(status = 200_u64);
                }
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }

            assert!(
                pool.available_write_tiles() >= 1,
                "mode={mode:?}: expected >= 1 writable tile before 2nd error, got free={}",
                pool.free_tiles()
            );

            // 3. Emit second error.
            tracing::error!(status = 503_u64, route = "/err2");
        });

        pool.flush_all();
        while let Some(tile) = pool.try_recv_tile() {
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();

        assert_eq!(stats.triggers_fired, 2, "mode={mode:?}: expected 2 triggers");
        assert_eq!(pool.dropped_events(), 0, "mode={mode:?}: expected 0 drops");
        assert_eq!(
            required_errors.load(Ordering::Relaxed),
            2,
            "mode={mode:?}: required callback must receive both errors"
        );

        while tap_rx.try_recv().is_ok() {}
        drop(held_lease);
        drop(held_col);
        drop(tap_rx);

        assert_eq!(pool.in_flight_batches(), 0, "mode={mode:?}: all tiles must unpin");
        assert_eq!(pool.free_tiles(), 3, "mode={mode:?}: all 3 tiles must recycle");
    };

    run_case(OptionalRetention::Nothing);
    run_case(OptionalRetention::FirstLease);
    run_case(OptionalRetention::ClonedColumnLeaseDropped);
}

// ============================================================================
// Test 9: Continuous full capture works independently of optional flight recorder
// ============================================================================
#[test]
fn continuous_full_capture_works_independently_of_optional_flight_recorder() {
    // --- Row adapter: required continuous ArrowProcessor + optional RowFlightRecorder via NonBlockingTap ---
    {
        const TOTAL_EVENTS: usize = 5_000;
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let captured_batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let captured_bg = Arc::clone(&captured_batches);

        let required_arrow = ArrowProcessor::new(&known, 512, move |batch| {
            captured_bg.lock().unwrap().push(batch);
        });
        let (mut tap, tap_rx) =
            non_blocking_tap::<EventSlot<&'static DirectSite>, _>(required_arrow, 16);

        let recorder_thread = thread::spawn(move || {
            let mut incident_batches = Vec::new();
            let mut rec = RowFlightRecorder::new(
                RowFlightRecorderConfig::default().with_block_capacity(256),
                &known,
                512,
                |b| incident_batches.push(b),
            );
            while let Ok(ev) = tap_rx.recv() {
                match ev {
                    TapEvent::Batch(lease) => rec.on_batch(lease.items(), lease.spill()),
                    TapEvent::Flush => rec.on_flush(),
                    TapEvent::Idle => rec.on_idle(),
                }
            }
            let stats = rec.finish();
            (stats, incident_batches.len())
        });

        let mut chunk = Vec::with_capacity(128);
        for i in 0..TOTAL_EVENTS as u64 {
            chunk.push(make_row_ev(&SITE_TRACE, i, 35));
            if chunk.len() == 128 {
                tap.on_batch(&chunk, &[]);
                chunk.clear();
            }
        }
        if !chunk.is_empty() {
            tap.on_batch(&chunk, &[]);
        }
        tap.on_flush();
        let required_arrow = tap.into_inner();
        assert_eq!(required_arrow.total_rows(), TOTAL_EVENTS);

        let (rec_stats, incident_batches) = recorder_thread.join().unwrap();
        assert_eq!(rec_stats.triggers_fired, 0);
        assert_eq!(incident_batches, 0);

        let batches = captured_batches.lock().unwrap();
        let captured_ids = extract_u64_column(&batches, "seq_id");
        let expected: Vec<u64> = (0..TOTAL_EVENTS as u64).collect();
        assert_eq!(
            captured_ids, expected,
            "continuous Row capture must deliver 100% of rows with 0 triggers"
        );
    }

    // --- Column adapter: continuous full capture + BatchTap with 0 triggers / no flight recorder ---
    {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("seq_id")],
            1,
            8,
            CapacityMode::Capped(8),
            ColumnDeliveryPolicy::Authoritative,
        );
        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));

        let total_rows = 4 * TILE_ROWS;
        let (tap_tx, tap_rx) = batch_tap(8);
        let captured_rows = Arc::new(AtomicUsize::new(0));
        let captured_bg = Arc::clone(&captured_rows);
        let tap_seen_rows = Arc::new(AtomicUsize::new(0));
        let tap_seen_bg = Arc::clone(&tap_seen_rows);

        let tap_consumer = thread::spawn(move || {
            while let Ok(lease) = tap_rx.recv() {
                tap_seen_bg.fetch_add(lease.num_rows(), Ordering::Relaxed);
                drop(lease);
            }
        });

        let mut converter =
            SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let mut sink = headroom_batch_tap(
            Arc::clone(&pool),
            1,
            move |batch: Arc<RecordBatch>| {
                captured_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
            },
            tap_tx,
        );

        dispatcher::with_default(&dispatch, || {
            for i in 0..total_rows as u64 {
                tracing::info!(seq_id = i);
                while let Some(tile) = pool.try_recv_tile() {
                    let batch = converter.convert(tile);
                    sink(batch);
                }
            }
        });
        pool.flush_and_close();
        while let Some(tile) = pool.try_recv_tile() {
            let batch = converter.convert(tile);
            sink(batch);
        }
        drop(sink);
        tap_consumer.join().unwrap();

        assert_eq!(
            captured_rows.load(Ordering::Relaxed),
            total_rows,
            "continuous Column full capture must deliver 100% of healthy rows without any trigger"
        );
        assert!(
            tap_seen_rows.load(Ordering::Relaxed) > 0,
            "optional BatchTap observer should receive tapped batches independently"
        );
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 8);
    }

    // --- Bonus: Row external AtomicBool manual trigger works across DriverHandle on quiet boundary ---
    {
        let (pool, reader) = lease_pool::<EventSlot<trace_capture::TracingSite>>(
            LeaseConfig::fixed(8, 64, 1024),
        );
        let trigger_flag = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<RecordBatch>();
        let cfg = RowFlightRecorderConfig::default()
            .with_block_capacity(32)
            .with_budget(RetentionBudget::default().with_window(2, 0));
        let rec = RowFlightRecorder::new(cfg, &[KnownKey::u64("seq_id")], 4_096, move |b| {
            let _ = tx.send(b);
        })
        .with_manual_trigger(Arc::clone(&trigger_flag));
        let handle = DriverHandle::spawn(
            reader,
            rec,
            ParkedWake {
                spin_iters: 4,
                max_park: Duration::from_millis(2),
            },
            64,
        );

        let dispatch = dispatcher::Dispatch::new(RingweaveSubscriber::new(
            Arc::clone(&pool),
            NoClock,
            RowDeliveryPolicy::Authoritative,
        ));
        dispatcher::with_default(&dispatch, || {
            for i in 0..64u64 {
                tracing::info!(seq_id = i);
            }
        });
        handle.flush();
        assert!(rx.try_recv().is_err(), "healthy traffic emits 0 batches");

        // Arm external manual trigger with zero further input and flush.
        trigger_flag.store(true, Ordering::Release);
        handle.flush();
        let batch = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("external manual trigger at block boundary must export pre-window");
        assert_eq!(batch.num_rows(), 64);

        drop(dispatch);
        let rec = handle.shutdown();
        assert_eq!(rec.stats().manual_triggers, 1);
    }
}

// ============================================================================
// Test 10: Default Column recorder preserves write headroom on Capped(2) (I2)
// ============================================================================
#[test]
fn column_default_recorder_preserves_headroom_on_two_capped_tiles() {
    reset_thread_state();
    let pool = SoaTilePool::with_columns(
        &[SoaColumnSpec::u64("seq_id")],
        1,
        2,
        CapacityMode::Capped(2),
        ColumnDeliveryPolicy::Authoritative,
    );
    let (tx, rx) = mpsc::channel::<RecordBatch>();
    let rec = ColumnFlightRecorder::new(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        ColumnFlightRecorderConfig::default(),
        move |b| {
            let _ = tx.send(b);
        },
    );
    assert_eq!(
        rec.effective_pre_trigger_units(),
        1,
        "default Capped(2) recorder must reserve 1 writable tile of headroom"
    );

    let worker = rec.spawn();

    // Emit 2 full healthy tiles and then a triggering ERROR under Authoritative
    // delivery with no manual trigger and no explicit with_pool_write_headroom().
    let pool_tx = Arc::clone(&pool);
    let (emit_done_tx, emit_done_rx) = mpsc::channel::<()>();
    let emitter = thread::spawn(move || {
        reset_thread_state();
        let dispatch = dispatcher::Dispatch::new(SoaTracingSubscriber::new(
            Arc::clone(&pool_tx),
            NoClock,
            true,
        ));
        dispatcher::with_default(&dispatch, || {
            for seq in 0..(2 * TILE_ROWS) as u64 {
                tracing::info!(seq_id = seq);
            }
            // Wait until the live recorder has processed both sealed healthy tiles.
            let deadline = Instant::now() + Duration::from_secs(2);
            while pool_tx.ready_tile_count() > 0 && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            assert!(
                pool_tx.available_write_tiles() >= 1,
                "default Capped(2) recorder must keep at least 1 writable tile free after 2 healthy tiles"
            );
            tracing::error!(seq_id = 999_999_u64);
        });
        pool_tx.flush_all();
        let _ = emit_done_tx.send(());
    });

    if emit_done_rx.recv_timeout(Duration::from_secs(5)).is_err() {
        pool.abort();
        let _ = emitter.join();
        let _ = worker.join();
        panic!("Capped(2) Authoritative emitter deadlocked waiting for write credit");
    }
    emitter.join().expect("emitter thread panicked");

    let mut exported = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        match rx.recv_timeout(remaining) {
            Ok(batch) => {
                let ids = extract_u64_column(std::slice::from_ref(&batch), "seq_id");
                let has_err = ids.contains(&999_999);
                exported.push(batch);
                if has_err {
                    break;
                }
            }
            Err(_) => break,
        }
    }

    pool.flush_and_close();
    let stats = worker.join().expect("Column recorder thread panicked");
    while let Ok(batch) = rx.try_recv() {
        exported.push(batch);
    }

    let exported_ids = extract_u64_column(&exported, "seq_id");
    assert!(
        exported_ids.contains(&999_999),
        "triggering ERROR must export unaided on default Capped(2) recorder"
    );
    drop(exported);
    assert_eq!(stats.triggers_fired, 1);
    assert_eq!(stats.manual_triggers, 0);
    assert!(stats.history_headroom_evictions >= 1);
    assert_eq!(pool.dropped_events(), 0);
    assert!(!pool.is_aborted());
    assert_eq!(pool.free_tiles(), 2);

    // Explicit headroom control can raise the reserve or disable it (0).
    let pool4 = SoaTilePool::with_columns(
        &[SoaColumnSpec::u64("seq_id")],
        1,
        4,
        CapacityMode::Capped(4),
        ColumnDeliveryPolicy::Authoritative,
    );
    let rec_raise = ColumnFlightRecorder::new(
        Arc::clone(&pool4),
        ClockCalibration::identity(0),
        ColumnFlightRecorderConfig::default(),
        drop,
    )
    .with_pool_write_headroom(2);
    assert_eq!(rec_raise.effective_pre_trigger_units(), 2);

    let rec_disable = ColumnFlightRecorder::new(
        Arc::clone(&pool4),
        ClockCalibration::identity(0),
        ColumnFlightRecorderConfig::default(),
        drop,
    )
    .with_pool_write_headroom(0);
    assert_eq!(rec_disable.effective_pre_trigger_units(), 4);
}

// ============================================================================
// Test 11: Spawned Column recorder panic aborts pool & rejects new offers (I3)
// ============================================================================
#[test]
fn spawned_column_recorder_panic_aborts_pool_and_rejects_new_offers() {
    // Part 1: Panic in spawned export callback aborts pool, wakes blocked
    // Authoritative writers, and refuses all post-panic offers.
    {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("seq_id")],
            1,
            2,
            CapacityMode::Capped(2),
            ColumnDeliveryPolicy::Authoritative,
        );
        let err_site = pool.register_direct_site("test::panic", "err", LEVEL_ERROR);
        let ok_site = pool.register_direct_site("test::panic", "ok", LEVEL_INFO);

        let (in_cb_tx, in_cb_rx) = mpsc::channel::<RecordBatch>();
        let (panic_now_tx, panic_now_rx) = mpsc::channel::<()>();

        let worker = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            ColumnFlightRecorderConfig::default(),
            move |batch| {
                // Hand off the zero-copy batch so its tile remains pinned across
                // the panic, ensuring `AbortPoolOnUnwind` (not tile release) is
                // what wakes the blocked Authoritative writer.
                let _ = in_cb_tx.send(batch);
                let _ = panic_now_rx.recv();
                panic!("simulated export callback panic");
            },
        )
        .spawn();

        // Trigger the callback on tile 1 (holds 1 of the 2 capped tiles).
        pool.emit_row(1, next_stamp(), 0, Kind::Event, LEVEL_ERROR, err_site, false, |_| {})
            .expect("trigger error emit");
        pool.flush_all();
        let held_batch = in_cb_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("recorder entered export callback");

        // Saturate the remaining tile and park an Authoritative writer waiting for credit.
        let pool_writer = Arc::clone(&pool);
        let (writer_res_tx, writer_res_rx) = mpsc::channel::<Result<(), Refusal>>();
        let blocked_writer = thread::spawn(move || {
            let mut last = Ok(());
            for i in 0..=(TILE_ROWS as u64) {
                last = pool_writer.emit_row(
                    2 + i,
                    next_stamp(),
                    0,
                    Kind::Event,
                    LEVEL_INFO,
                    ok_site,
                    false,
                    |_| {},
                );
                if last.is_err() {
                    break;
                }
            }
            let _ = writer_res_tx.send(last);
        });

        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while pool.credit_waiter_count() == 0 && Instant::now() < wait_deadline {
            thread::yield_now();
        }
        assert_eq!(
            pool.credit_waiter_count(),
            1,
            "Authoritative writer should be parked waiting for a tile before panic"
        );
        assert!(writer_res_rx.try_recv().is_err());

        // Unblock the callback so it panics and unwinds through AbortPoolOnUnwind.
        panic_now_tx.send(()).expect("release callback panic");
        assert!(
            worker.join().is_err(),
            "spawned ColumnFlightRecorder must surface callback panic on join"
        );
        assert!(pool.is_aborted(), "panic must abort the backing pool");
        assert!(pool.is_closed(), "aborted pool must also be closed");

        let blocked_res = writer_res_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("blocked Authoritative writer must wake immediately on abort");
        assert_eq!(blocked_res, Err(Refusal::Aborted));
        blocked_writer.join().expect("blocked writer thread panicked");

        // Any new offer after join must be refused with Refusal::Aborted (0 accepted rows).
        let post_panic = pool.emit_row(
            999,
            next_stamp(),
            0,
            Kind::Event,
            LEVEL_INFO,
            ok_site,
            false,
            |_| {},
        );
        assert_eq!(post_panic, Err(Refusal::Aborted));
        drop(held_batch);
        assert_eq!(pool.free_tiles(), 2);
    }

    // Part 2: Normal EOF drain leaves pool closed (not aborted) and preserves export.
    {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("seq_id")],
            1,
            4,
            CapacityMode::Capped(4),
            ColumnDeliveryPolicy::Authoritative,
        );
        let err_site = pool.register_direct_site("test::normal", "err", LEVEL_ERROR);
        let ok_site = pool.register_direct_site("test::normal", "ok", LEVEL_INFO);

        let exported_rows = Arc::new(AtomicUsize::new(0));
        let exported_bg = Arc::clone(&exported_rows);
        let worker = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            ColumnFlightRecorderConfig::default(),
            move |batch| {
                exported_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
            },
        )
        .spawn();

        pool.emit_row(1, next_stamp(), 0, Kind::Event, LEVEL_ERROR, err_site, false, |_| {})
            .expect("normal error emit");
        pool.flush_and_close();

        let stats = worker.join().expect("normal recorder drain must not panic");
        assert!(!pool.is_aborted(), "normal drain must not abort pool");
        assert!(pool.is_closed(), "flush_and_close marks pool closed");
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(stats.rows_exported, 1);
        assert_eq!(exported_rows.load(Ordering::Relaxed), 1);

        let post_close = pool.emit_row(
            2,
            next_stamp(),
            0,
            Kind::Event,
            LEVEL_INFO,
            ok_site,
            false,
            |_| {},
        );
        assert_eq!(post_close, Err(Refusal::Closed));
    }
}

// ============================================================================
// Test 12: Manual trigger wakes idle Column worker with and without max_age (I4)
// ============================================================================
#[test]
fn column_manual_trigger_wakes_idle_worker_with_and_without_max_age() {
    let run_case = |max_tile_age: Option<Duration>| {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("seq_id")],
            1,
            8,
            CapacityMode::Capped(8),
            ColumnDeliveryPolicy::Authoritative,
        );
        let trigger_flag = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel::<RecordBatch>();
        let cfg = ColumnFlightRecorderConfig::new(
            TriggerPolicy::default(),
            RetentionBudget::default().with_window(4, 1),
        );
        let mut rec = ColumnFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            move |b| {
                let _ = tx.send(b);
            },
        )
        .with_manual_trigger(Arc::clone(&trigger_flag));
        if let Some(age) = max_tile_age {
            rec = rec.with_max_tile_age(age);
        }
        let worker = rec.spawn();

        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        dispatcher::with_default(&dispatch, || {
            for seq in 0..(2 * TILE_ROWS) as u64 {
                tracing::info!(seq_id = seq);
            }
        });

        // Wait until the spawned worker drains both healthy tiles into its retained window and is idle.
        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while pool.ready_tile_count() > 0 && Instant::now() < wait_deadline {
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(25));
        assert!(
            rx.try_recv().is_err(),
            "max_tile_age={max_tile_age:?}: healthy history must not export before manual trigger"
        );

        // Flip manual trigger while idle with zero additional input and before flush_and_close().
        let triggered_at = Instant::now();
        trigger_flag.store(true, Ordering::Release);

        let mut exported = Vec::new();
        let mut total_rows = 0usize;
        let expected_rows = 2 * TILE_ROWS;
        while total_rows < expected_rows {
            let remaining = Duration::from_millis(250)
                .checked_sub(triggered_at.elapsed())
                .expect("manual trigger did not export retained history within 250ms");
            let batch = rx.recv_timeout(remaining).unwrap_or_else(|err| {
                panic!(
                    "max_tile_age={max_tile_age:?}: manual trigger failed to wake idle worker within 250ms: {err:?}"
                )
            });
            total_rows += batch.num_rows();
            exported.push(batch);
        }
        assert!(
            triggered_at.elapsed() < Duration::from_millis(250),
            "max_tile_age={max_tile_age:?}: retained history exported in {:?}",
            triggered_at.elapsed()
        );

        let ids = extract_u64_column(&exported, "seq_id");
        let expected_ids: Vec<u64> = (0..expected_rows as u64).collect();
        assert_eq!(ids, expected_ids);

        // Confirm it delivered exactly once while still idle (no repeat trigger before close).
        thread::sleep(Duration::from_millis(30));
        assert!(
            rx.try_recv().is_err(),
            "max_tile_age={max_tile_age:?}: manual trigger must fire once while idle"
        );

        drop(dispatch);
        pool.flush_and_close();
        let stats = worker.join().expect("Column recorder thread panicked");
        assert!(
            rx.try_recv().is_err(),
            "max_tile_age={max_tile_age:?}: close must not duplicate manual trigger export"
        );
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(stats.manual_triggers, 1);
        assert_eq!(stats.rows_exported, expected_rows as u64);
        assert!(!trigger_flag.load(Ordering::Acquire));
    };

    run_case(None);
    run_case(Some(Duration::from_millis(20)));
}
