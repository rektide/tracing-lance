//! The four shared adversarial recording exercises from
//! `design/architecture/crossroads0.gpt63a.md#the-next-comparison-i-would-run`
//! and `design/architecture/quiet-lane0.gpt63a.md`, executed identically against
//! both the unmodified Row (`crates/*`) and Column (`experiments/per-cpu-soa-pipeline`)
//! embedded assemblies.

use crate::{
    AffinityGuard,
    model::{
        CompletenessReport, ExpectedObservation, NormalizedKind, NormalizedObservation, TypedValue,
        count_broken_parent_links, normalize_column_batches, normalize_row_batches,
        verify_completeness,
    },
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use per_cpu_soa_pipeline::{
    CapacityMode, DeliveryPolicy as ColPolicy, LEVEL_ERROR, SoaFlightRecorder,
    SoaFlightRecorderConfig, SoaTileArrowConverter, SoaTileData, SoaTilePool,
    SoaTracingSubscriber, TILE_ROWS, current_cpu_id, headroom_batch_tap, reset_thread_state,
    soa_pool::{EXTRA_STR_CAP, ROUTE_STR_CAP, USER_STR_CAP},
    spawn_arrow_consumer,
};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{
    ArrowProcessor, BatchTapLease, BatchTapStatsSnapshot, KnownKey, batch_tap, wrap_batch_tap,
};
use trace_capture::{
    DeliveryPolicy as RowPolicy, TracingLayer, TracingSite, reset_thread_cursor,
};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{ClockCalibration, EventSlot, NoClock, SiteDescriptor};
use trace_lease::{
    Config, FanOut, MAX_POOL_BLOCKS, Processor, TapStatsSnapshot, non_blocking_tap, pool,
};
use tracing_subscriber::prelude::*;

const LEVEL_INFO_U8: u8 = 2;
const LEVEL_ERROR_U8: u8 = 4;

fn soa_tile_resident_bytes() -> usize {
    std::mem::size_of::<SoaTileData>() + ROUTE_STR_CAP + USER_STR_CAP + EXTRA_STR_CAP
}

fn row_known_keys_standard() -> Vec<KnownKey> {
    vec![
        KnownKey::u64("status"),
        KnownKey::u64("latency_us"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
        KnownKey::u64("seq"),
        KnownKey::u64("worker"),
    ]
}

fn make_seq_expected(count: usize, extra_fields: &[(&str, TypedValue)]) -> Vec<ExpectedObservation> {
    (0..count)
        .map(|i| {
            let mut fields = BTreeMap::new();
            fields.insert("seq".to_owned(), TypedValue::U64(i as u64));
            for (k, v) in extra_fields {
                fields.insert((*k).to_owned(), v.clone());
            }
            ExpectedObservation {
                match_key: Some(("seq".to_owned(), TypedValue::U64(i as u64))),
                kind: NormalizedKind::Event,
                level: LEVEL_INFO_U8,
                fields,
            }
        })
        .collect()
}

fn drain_row_reader_to_end<P: Processor<EventSlot<TracingSite>>>(
    reader: &mut trace_lease::Reader<EventSlot<TracingSite>>,
    proc: &mut P,
    quantum: usize,
) {
    while !reader.try_seal() {
        reader.sweep_active(quantum, true, proc);
        thread::yield_now();
    }
    loop {
        let got = reader.sweep_active(quantum, true, proc);
        if got == 0 && reader.pool().free_blocks() == reader.pool().allocated_blocks() {
            break;
        }
        if got == 0 {
            thread::yield_now();
        }
    }
    proc.on_flush();
}

// =============================================================================
// Exercise 1: 4,080-Row Burst into 4,096 Slots (Spread vs. Concentrated on 1 CPU)
// =============================================================================

#[derive(Clone, Debug)]
pub struct BurstSubcaseResult {
    pub assembly: &'static str,
    pub placement: &'static str,
    pub requested_slots: usize,
    pub actual_slots: usize,
    pub total_emitted: usize,
    /// Rows admitted on first attempt with the reader completely stopped.
    pub first_attempt_admitted: usize,
    /// Drops / refusals while the reader is stopped.
    pub stopped_reader_drops: u64,
    /// Idle per-CPU tiles stranded before flush while reader is stopped.
    pub idle_tiles_stranded: usize,
    /// Completeness verdict over what was admitted while the reader was stopped.
    pub stopped_reader_report: CompletenessReport,
    /// Rows delivered with a running reader + retry/backpressure (`Authoritative`).
    pub eventual_admitted: usize,
    pub eventual_drops: u64,
    pub eventual_report: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct Exercise1Report {
    pub row_spread: BurstSubcaseResult,
    pub row_concentrated: BurstSubcaseResult,
    pub col_spread: BurstSubcaseResult,
    pub col_concentrated: BurstSubcaseResult,
    pub cpus_used: Vec<usize>,
}

fn select_spread_cpus(avail: &[usize], count: usize) -> Vec<usize> {
    if avail.is_empty() {
        return vec![0; count];
    }
    // Prefer CPUs with distinct `cpu % count` so Column assembly spreads across distinct slots.
    let mut chosen = Vec::with_capacity(count);
    for slot in 0..count {
        if let Some(&c) = avail.iter().find(|&&c| c % count == slot && !chosen.contains(&c)) {
            chosen.push(c);
        }
    }
    for &c in avail {
        if chosen.len() >= count {
            break;
        }
        if !chosen.contains(&c) {
            chosen.push(c);
        }
    }
    while chosen.len() < count {
        chosen.push(avail[chosen.len() % avail.len()]);
    }
    chosen
}

fn run_row_burst(spread_cpus: &[usize], concentrated: bool) -> BurstSubcaseResult {
    const TOTAL: usize = 4_080;
    const THREADS: usize = 4;
    const PER_THREAD: usize = TOTAL / THREADS; // 1,020
    let expected = make_seq_expected(TOTAL, &[]);
    let known = row_known_keys_standard();

    // --- Phase A: Reader stopped (Observability / non-blocking first-attempt admission) ---
    let (p_stop, mut r_stop) = pool(Config::fixed(64, 64, 0));
    let layer_stop = TracingLayer::single(p_stop.clone(), NoClock, RowPolicy::Observability, false);
    let drops_stop = layer_stop.drop_stats();
    let dispatch_stop = tracing::Dispatch::new(tracing_subscriber::registry().with(layer_stop));

    if concentrated {
        let guard = AffinityGuard::capture();
        guard.pin_to(spread_cpus[0]);
        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch_stop, || {
            for i in 0..TOTAL {
                tracing::info!(parent: None, seq = i as u64, worker = 0_u64);
            }
        });
        reset_thread_cursor();
    } else {
        let barrier = Arc::new(Barrier::new(THREADS));
        thread::scope(|s| {
            for (w, &cpu) in spread_cpus.iter().take(THREADS).enumerate() {
                let d = &dispatch_stop;
                let b = &barrier;
                s.spawn(move || {
                    let guard = AffinityGuard::capture();
                    guard.pin_to(cpu);
                    reset_thread_cursor();
                    b.wait();
                    tracing::dispatcher::with_default(d, || {
                        let base = w * PER_THREAD;
                        for j in 0..PER_THREAD {
                            tracing::info!(parent: None, seq = (base + j) as u64, worker = w as u64);
                        }
                    });
                    reset_thread_cursor();
                });
            }
        });
    }

    let stopped_drops = drops_stop.total_dropped();
    let batches_stop: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches_stop.clone();
    let mut arrow_stop = ArrowProcessor::new(&known, 256, move |b| {
        b_out.lock().unwrap().push(b);
    });
    drain_row_reader_to_end(&mut r_stop, &mut arrow_stop, 64);
    let obs_stop = normalize_row_batches(&batches_stop.lock().unwrap(), arrow_stop.extra_keys());
    let stopped_report = verify_completeness(&expected, &obs_stop, stopped_drops);
    let first_attempt_admitted = obs_stop.len();

    // --- Phase B: Eventual success with active reader + Authoritative retry/backpressure ---
    let (p_ev, r_ev) = pool(Config::fixed(64, 64, 0));
    let layer_ev = TracingLayer::single(p_ev.clone(), NoClock, RowPolicy::Authoritative, false);
    let drops_ev = layer_ev.drop_stats();
    let dispatch_ev = tracing::Dispatch::new(tracing_subscriber::registry().with(layer_ev));

    let batches_ev: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out_ev = batches_ev.clone();
    let arrow_ev = ArrowProcessor::new(&known, 256, move |b| {
        b_out_ev.lock().unwrap().push(b);
    });
    let drv = DriverHandle::spawn(r_ev, arrow_ev, ParkedWake::default(), 64);

    if concentrated {
        let guard = AffinityGuard::capture();
        guard.pin_to(spread_cpus[0]);
        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch_ev, || {
            for i in 0..TOTAL {
                tracing::info!(parent: None, seq = i as u64, worker = 0_u64);
            }
        });
        reset_thread_cursor();
    } else {
        let barrier = Arc::new(Barrier::new(THREADS));
        thread::scope(|s| {
            for (w, &cpu) in spread_cpus.iter().take(THREADS).enumerate() {
                let d = &dispatch_ev;
                let b = &barrier;
                s.spawn(move || {
                    let guard = AffinityGuard::capture();
                    guard.pin_to(cpu);
                    reset_thread_cursor();
                    b.wait();
                    tracing::dispatcher::with_default(d, || {
                        let base = w * PER_THREAD;
                        for j in 0..PER_THREAD {
                            tracing::info!(parent: None, seq = (base + j) as u64, worker = w as u64);
                        }
                    });
                    reset_thread_cursor();
                });
            }
        });
    }

    let arrow_done = drv.shutdown();
    let ev_drops = drops_ev.total_dropped();
    let obs_ev = normalize_row_batches(&batches_ev.lock().unwrap(), arrow_done.extra_keys());
    let eventual_report = verify_completeness(&expected, &obs_ev, ev_drops);

    BurstSubcaseResult {
        assembly: "Row (64x64)",
        placement: if concentrated { "1 CPU" } else { "4 CPUs spread" },
        requested_slots: 4_096,
        actual_slots: p_stop.config().max_blocks * p_stop.config().depth,
        total_emitted: TOTAL,
        first_attempt_admitted,
        stopped_reader_drops: stopped_drops,
        idle_tiles_stranded: 0,
        stopped_reader_report: stopped_report,
        eventual_admitted: obs_ev.len(),
        eventual_drops: ev_drops,
        eventual_report,
    }
}

fn run_col_burst(spread_cpus: &[usize], concentrated: bool) -> BurstSubcaseResult {
    const TOTAL: usize = 4_080;
    const THREADS: usize = 4;
    const PER_THREAD: usize = TOTAL / THREADS; // 1,020
    let expected = make_seq_expected(TOTAL, &[]);

    // Requesting 4 CPU slots with exact `Capped(4)` tiles (4,096 slots).
    // With lazy CPU-slot claiming, idle CPU slots strand 0 tiles and `max_tiles`
    // stays strictly 4 (4,096 slots) without silent inflation to `P + 2`.
    // --- Phase A: Reader stopped (Observability) ---
    let pool_stop = SoaTilePool::new(THREADS, 4, 4, ColPolicy::Observability);
    let sub_stop = SoaTracingSubscriber::new(Arc::clone(&pool_stop), NoClock, false);
    let dispatch_stop = tracing::Dispatch::new(sub_stop);

    if concentrated {
        let guard = AffinityGuard::capture();
        guard.pin_to(spread_cpus[0]);
        reset_thread_state();
        tracing::dispatcher::with_default(&dispatch_stop, || {
            for i in 0..TOTAL {
                tracing::info!(parent: None, seq = i as u64, worker = 0_u64);
            }
        });
        reset_thread_state();
    } else {
        let barrier = Arc::new(Barrier::new(THREADS));
        thread::scope(|s| {
            for (w, &cpu) in spread_cpus.iter().take(THREADS).enumerate() {
                let d = &dispatch_stop;
                let b = &barrier;
                s.spawn(move || {
                    let guard = AffinityGuard::capture();
                    guard.pin_to(cpu);
                    reset_thread_state();
                    b.wait();
                    tracing::dispatcher::with_default(d, || {
                        let base = w * PER_THREAD;
                        for j in 0..PER_THREAD {
                            tracing::info!(parent: None, seq = (base + j) as u64, worker = w as u64);
                        }
                    });
                    reset_thread_state();
                });
            }
        });
    }

    let stopped_drops = pool_stop.dropped_events();
    let active_slots_expected = if concentrated { 1 } else { THREADS };
    let idle_tiles_stranded = pool_stop
        .active_slot_count()
        .saturating_sub(active_slots_expected);
    let actual_slots = pool_stop
        .max_tiles()
        .unwrap_or_else(|| pool_stop.allocated_tiles())
        * TILE_ROWS;
    pool_stop.flush_and_close();
    let mut conv_stop = SoaTileArrowConverter::new(Arc::clone(&pool_stop), ClockCalibration::identity(0));
    let mut batches_stop = Vec::new();
    while let Some(tile) = pool_stop.recv_tile() {
        batches_stop.push(conv_stop.seal_to_record_batch(tile));
    }
    let obs_stop = normalize_column_batches(&batches_stop);
    let stopped_report = verify_completeness(&expected, &obs_stop, stopped_drops);
    let first_attempt_admitted = obs_stop.len();
    drop(batches_stop);

    // --- Phase B: Eventual success with active consumer + Authoritative backpressure ---
    let pool_ev = SoaTilePool::new(THREADS, 4, 4, ColPolicy::Authoritative);
    let sub_ev = SoaTracingSubscriber::new(Arc::clone(&pool_ev), NoClock, false);
    let dispatch_ev = tracing::Dispatch::new(sub_ev);

    let obs_ev_shared: Arc<Mutex<Vec<NormalizedObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let obs_ev_sink = obs_ev_shared.clone();
    let consumer = spawn_arrow_consumer(
        Arc::clone(&pool_ev),
        ClockCalibration::identity(0),
        move |batch| {
            // Decode and drop `batch` immediately so tiles recycle back to the free pool.
            let decoded = normalize_column_batches(&[batch]);
            obs_ev_sink.lock().unwrap().extend(decoded);
        },
    );

    if concentrated {
        let guard = AffinityGuard::capture();
        guard.pin_to(spread_cpus[0]);
        reset_thread_state();
        tracing::dispatcher::with_default(&dispatch_ev, || {
            for i in 0..TOTAL {
                tracing::info!(parent: None, seq = i as u64, worker = 0_u64);
            }
        });
        reset_thread_state();
    } else {
        let barrier = Arc::new(Barrier::new(THREADS));
        thread::scope(|s| {
            for (w, &cpu) in spread_cpus.iter().take(THREADS).enumerate() {
                let d = &dispatch_ev;
                let b = &barrier;
                s.spawn(move || {
                    let guard = AffinityGuard::capture();
                    guard.pin_to(cpu);
                    reset_thread_state();
                    b.wait();
                    tracing::dispatcher::with_default(d, || {
                        let base = w * PER_THREAD;
                        for j in 0..PER_THREAD {
                            tracing::info!(parent: None, seq = (base + j) as u64, worker = w as u64);
                        }
                    });
                    reset_thread_state();
                });
            }
        });
    }

    pool_ev.flush_and_close();
    let _ = consumer.join().unwrap();
    let ev_drops = pool_ev.dropped_events();
    let obs_ev = obs_ev_shared.lock().unwrap().clone();
    let eventual_report = verify_completeness(&expected, &obs_ev, ev_drops);

    BurstSubcaseResult {
        assembly: "Column (4x1024)",
        placement: if concentrated { "1 CPU" } else { "4 CPUs spread" },
        requested_slots: 4_096,
        actual_slots,
        total_emitted: TOTAL,
        first_attempt_admitted,
        stopped_reader_drops: stopped_drops,
        idle_tiles_stranded,
        stopped_reader_report: stopped_report,
        eventual_admitted: obs_ev.len(),
        eventual_drops: ev_drops,
        eventual_report,
    }
}

pub fn run_exercise_1() -> Exercise1Report {
    let guard = AffinityGuard::capture();
    let cpus = select_spread_cpus(guard.available_cpus(), 4);
    drop(guard);

    let row_spread = run_row_burst(&cpus, false);
    let row_concentrated = run_row_burst(&cpus, true);
    let col_spread = run_col_burst(&cpus, false);
    let col_concentrated = run_col_burst(&cpus, true);

    Exercise1Report {
        row_spread,
        row_concentrated,
        col_spread,
        col_concentrated,
        cpus_used: cpus,
    }
}

// =============================================================================
// Exercise 2: Slow Optional Export / Pinned Arrow ArrayRef vs Required Recording
// =============================================================================

#[derive(Clone, Debug)]
pub struct RowSlowOptionalResult {
    pub stall_ms: u64,
    pub total_emitted: usize,
    pub required_rows_during_stall: usize,
    pub worst_emitter_delay_ms: f64,
    pub pinned_pool_bytes_by_array_ref: usize,
    pub free_blocks_while_array_held: usize,
    pub total_blocks: usize,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct ColPinnedArrayResult {
    pub label: &'static str,
    pub policy: &'static str,
    pub pool_tiles: usize,
    pub optional_pinned_tiles: usize,
    pub peak_in_flight_tiles: usize,
    pub stall_ms: u64,
    pub total_emitted: usize,
    pub logical_array_bytes: usize,
    pub pinned_tile_bytes: usize,
    pub required_rows_during_hold: usize,
    pub worst_emitter_delay_ms: f64,
    pub dropped_events: u64,
    pub recycled_all_after_release: bool,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct RowNonBlockingTapResult {
    pub stall_ms: u64,
    pub tap_capacity: usize,
    pub total_emitted: usize,
    pub required_rows_during_stall: usize,
    pub worst_emitter_delay_ms: f64,
    pub pinned_pool_bytes: usize,
    pub free_blocks_while_stalled: usize,
    pub total_blocks: usize,
    pub required_drops: u64,
    pub optional_received_rows: u64,
    pub tap_stats: TapStatsSnapshot,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct RowBatchTapResult {
    pub stall_ms: u64,
    pub tap_capacity: usize,
    pub total_emitted: usize,
    pub total_batches: usize,
    pub required_batches_during_stall: usize,
    pub required_rows_during_stall: usize,
    pub worst_emitter_delay_ms: f64,
    pub pinned_pool_bytes: usize,
    pub free_blocks_while_stalled: usize,
    pub total_blocks: usize,
    pub required_drops: u64,
    pub optional_received_batches: u64,
    pub optional_received_rows: u64,
    pub tap_stats: BatchTapStatsSnapshot,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct ColHeadroomBatchTapResult {
    pub label: &'static str,
    pub policy: &'static str,
    pub pool_tiles: usize,
    pub tap_capacity: usize,
    pub min_write_headroom: usize,
    pub stall_ms: u64,
    pub total_emitted: usize,
    pub total_batches: usize,
    pub required_rows_during_stall: usize,
    pub worst_emitter_delay_ms: f64,
    pub dropped_events: u64,
    pub free_tiles_after_join: usize,
    pub allocated_tiles_after_join: usize,
    pub recycled_all_after_join: bool,
    pub optional_received_batches: u64,
    pub optional_received_rows: u64,
    pub tap_stats: BatchTapStatsSnapshot,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct Exercise2Report {
    pub row_fanout: RowSlowOptionalResult,
    pub col_partial_pin: ColPinnedArrayResult,
    pub col_exhaust_auth: ColPinnedArrayResult,
    pub col_exhaust_obs: ColPinnedArrayResult,
    pub col_exhaust_uncapped: ColPinnedArrayResult,
    pub row_tap1: RowNonBlockingTapResult,
    pub row_tap2: RowBatchTapResult,
    pub col_tap2_auth: ColHeadroomBatchTapResult,
    pub col_tap2_obs: ColHeadroomBatchTapResult,
}

struct CountingArrowProcessor<F> {
    inner: ArrowProcessor<F>,
    ack_rows: Arc<AtomicUsize>,
}

impl<F: FnMut(RecordBatch)> Processor<EventSlot<TracingSite>> for CountingArrowProcessor<F> {
    fn on_batch(&mut self, items: &[EventSlot<TracingSite>], spill_bytes: &[u8]) {
        self.inner.on_batch(items, spill_bytes);
        self.ack_rows.fetch_add(items.len(), Ordering::Release);
    }

    fn on_flush(&mut self) {
        self.inner.flush();
    }
}

struct SlowOptionalProcessor {
    stall: Duration,
    stalled_once: bool,
    required_ack: Arc<AtomicUsize>,
    required_progress_during_stall: Arc<AtomicUsize>,
}

impl Processor<EventSlot<TracingSite>> for SlowOptionalProcessor {
    fn on_batch(&mut self, items: &[EventSlot<TracingSite>], _spill_bytes: &[u8]) {
        if !self.stalled_once && !items.is_empty() {
            self.stalled_once = true;
            let before = self.required_ack.load(Ordering::Acquire);
            thread::sleep(self.stall);
            let after = self.required_ack.load(Ordering::Acquire);
            self.required_progress_during_stall
                .store(after.saturating_sub(before), Ordering::Release);
        }
    }
}

fn run_row_slow_optional() -> RowSlowOptionalResult {
    const TOTAL: usize = 2_048;
    const STALL_MS: u64 = 50;
    const BLOCKS: usize = 8;
    const DEPTH: usize = 64;

    let (p, r) = pool(Config::fixed(BLOCKS, DEPTH, 2048));
    let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let held_optional_refs: Arc<Mutex<Vec<ArrayRef>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let refs_out = held_optional_refs.clone();
    let known = row_known_keys_standard();

    let required_ack = Arc::new(AtomicUsize::new(0));
    let progress_during_stall = Arc::new(AtomicUsize::new(0));

    let arrow = ArrowProcessor::new(&known, 64, move |b| {
        // Optional Arrow consumer clones an ArrayRef and holds it past shutdown.
        refs_out.lock().unwrap().push(b.column(0).clone());
        b_out.lock().unwrap().push(b);
    });

    let fanout = FanOut {
        first: CountingArrowProcessor {
            inner: arrow,
            ack_rows: required_ack.clone(),
        },
        second: SlowOptionalProcessor {
            stall: Duration::from_millis(STALL_MS),
            stalled_once: false,
            required_ack: required_ack.clone(),
            required_progress_during_stall: progress_during_stall.clone(),
        },
    };

    let drv = DriverHandle::spawn(r, fanout, ParkedWake::default(), 64);

    let mut worst_delay = Duration::ZERO;
    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            let t0 = Instant::now();
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
            let dt = t0.elapsed();
            if dt > worst_delay {
                worst_delay = dt;
            }
        }
    });
    reset_thread_cursor();

    let fanout_done = drv.shutdown();
    // Held optional ArrayRefs are STILL alive right here: check pool block reclamation!
    let free_while_held = p.free_blocks();
    let total_blocks = p.allocated_blocks();
    assert!(!held_optional_refs.lock().unwrap().is_empty());

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = normalize_row_batches(&batches.lock().unwrap(), fanout_done.first.inner.extra_keys());
    let completeness = verify_completeness(&expected, &obs, drops.total_dropped());
    drop(held_optional_refs);

    RowSlowOptionalResult {
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        required_rows_during_stall: progress_during_stall.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        pinned_pool_bytes_by_array_ref: 0,
        free_blocks_while_array_held: free_while_held,
        total_blocks,
        completeness,
    }
}

fn run_col_pinned_array(
    label: &'static str,
    policy: ColPolicy,
    pool_tiles: usize,
    hold_tiles: usize,
) -> ColPinnedArrayResult {
    const TOTAL: usize = 6 * TILE_ROWS; // 6,144 rows (6 full tiles)
    const STALL_MS: u64 = 50;

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    let soa_pool = SoaTilePool::new(1, pool_tiles, pool_tiles, policy);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    let required_rows = Arc::new(AtomicUsize::new(0));
    let progress_during_hold = Arc::new(AtomicUsize::new(0));
    let peak_in_flight = Arc::new(AtomicUsize::new(0));
    let logical_bytes = Arc::new(AtomicUsize::new(0));

    let (opt_tx, opt_rx) = std::sync::mpsc::channel::<ArrayRef>();

    // Optional consumer thread pins `hold_tiles` cloned `ArrayRef`s for 50 ms
    // independently of the required consumer loop.
    let pool_for_opt = Arc::clone(&soa_pool);
    let req_for_opt = required_rows.clone();
    let prog_for_opt = progress_during_hold.clone();
    let peak_for_opt = peak_in_flight.clone();
    let log_for_opt = logical_bytes.clone();
    let opt_thread = thread::spawn(move || {
        let mut held = Vec::with_capacity(hold_tiles);
        while held.len() < hold_tiles {
            match opt_rx.recv() {
                Ok(arr) => {
                    log_for_opt.fetch_add(arr.get_array_memory_size(), Ordering::Relaxed);
                    held.push(arr);
                }
                Err(_) => break,
            }
        }
        let in_flight = pool_for_opt.in_flight_batches();
        peak_for_opt.fetch_max(in_flight, Ordering::AcqRel);
        let before = req_for_opt.load(Ordering::Acquire);
        thread::sleep(Duration::from_millis(STALL_MS));
        let after = req_for_opt.load(Ordering::Acquire);
        prog_for_opt.store(after.saturating_sub(before), Ordering::Release);
        // Release all pinned ArrayRefs so TileGuard recycles tiles!
        drop(held);
    });

    let decoded_all: Arc<Mutex<Vec<NormalizedObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let decoded_sink = decoded_all.clone();
    let req_for_cons = required_rows.clone();
    let mut sent_to_opt = 0usize;
    let consumer = spawn_arrow_consumer(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        move |batch| {
            let opt_col = if sent_to_opt < hold_tiles {
                sent_to_opt += 1;
                Some(batch.column(0).clone())
            } else {
                None
            };
            let rows = batch.num_rows();
            let decoded = normalize_column_batches(&[batch]);
            decoded_sink.lock().unwrap().extend(decoded);
            req_for_cons.fetch_add(rows, Ordering::Release);
            if let Some(col) = opt_col {
                let _ = opt_tx.send(col);
            }
        },
    );

    let mut worst_delay = Duration::ZERO;
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            let t0 = Instant::now();
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
            let dt = t0.elapsed();
            if dt > worst_delay {
                worst_delay = dt;
            }
        }
    });
    reset_thread_state();

    soa_pool.flush_and_close();
    let _ = consumer.join().unwrap();
    opt_thread.join().unwrap();
    drop(guard);

    let drops = soa_pool.dropped_events();
    let recycled_all_after_release =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == soa_pool.allocated_tiles();
    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = decoded_all.lock().unwrap().clone();
    let completeness = verify_completeness(&expected, &obs, drops);
    let pinned = peak_in_flight.load(Ordering::Acquire);

    ColPinnedArrayResult {
        label,
        policy: match policy {
            ColPolicy::Authoritative => "Authoritative",
            ColPolicy::Observability => "Observability",
        },
        pool_tiles: soa_pool.allocated_tiles(),
        optional_pinned_tiles: hold_tiles,
        peak_in_flight_tiles: pinned,
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        logical_array_bytes: logical_bytes.load(Ordering::Relaxed),
        pinned_tile_bytes: hold_tiles * soa_tile_resident_bytes(),
        required_rows_during_hold: progress_during_hold.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        dropped_events: drops,
        recycled_all_after_release,
        completeness,
    }
}

fn run_col_pinned_array_uncapped() -> ColPinnedArrayResult {
    const HOLD_TILES: usize = 4;
    const PHASE1_ROWS: usize = HOLD_TILES * TILE_ROWS; // 4,096 rows -> 4 pinned tiles
    const PHASE2_ROWS: usize = 2 * TILE_ROWS; // 2,048 more rows emitted WHILE 4 tiles stay pinned
    const TOTAL: usize = PHASE1_ROWS + PHASE2_ROWS; // 6,144 rows (matches capped Ex2 cases)
    const STALL_MS: u64 = 50;

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    let soa_pool = SoaTilePool::new_uncapped(1, HOLD_TILES, ColPolicy::Observability);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    let required_rows = Arc::new(AtomicUsize::new(0));
    let progress_during_hold = Arc::new(AtomicUsize::new(0));
    let peak_in_flight = Arc::new(AtomicUsize::new(0));
    let logical_bytes = Arc::new(AtomicUsize::new(0));

    let (opt_tx, opt_rx) = std::sync::mpsc::channel::<ArrayRef>();
    let (pinned_tx, pinned_rx) = std::sync::mpsc::channel::<()>();

    let pool_for_opt = Arc::clone(&soa_pool);
    let req_for_opt = required_rows.clone();
    let prog_for_opt = progress_during_hold.clone();
    let peak_for_opt = peak_in_flight.clone();
    let log_for_opt = logical_bytes.clone();
    let opt_thread = thread::spawn(move || {
        let mut held = Vec::with_capacity(HOLD_TILES);
        while held.len() < HOLD_TILES {
            match opt_rx.recv() {
                Ok(arr) => {
                    log_for_opt.fetch_add(arr.get_array_memory_size(), Ordering::Relaxed);
                    held.push(arr);
                }
                Err(_) => break,
            }
        }
        let in_flight = pool_for_opt.in_flight_batches();
        peak_for_opt.fetch_max(in_flight, Ordering::AcqRel);
        let before = req_for_opt.load(Ordering::Acquire);
        // Signal emitter to send Phase 2 while all 4 ArrayRefs remain actively pinned.
        let _ = pinned_tx.send(());
        thread::sleep(Duration::from_millis(STALL_MS));
        let after = req_for_opt.load(Ordering::Acquire);
        prog_for_opt.store(after.saturating_sub(before), Ordering::Release);
        drop(held);
    });

    let decoded_all: Arc<Mutex<Vec<NormalizedObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let decoded_sink = decoded_all.clone();
    let req_for_cons = required_rows.clone();
    let mut sent_to_opt = 0usize;
    let consumer = spawn_arrow_consumer(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        move |batch| {
            let opt_col = if sent_to_opt < HOLD_TILES {
                sent_to_opt += 1;
                Some(batch.column(0).clone())
            } else {
                None
            };
            let rows = batch.num_rows();
            let decoded = normalize_column_batches(&[batch]);
            decoded_sink.lock().unwrap().extend(decoded);
            req_for_cons.fetch_add(rows, Ordering::Release);
            if let Some(col) = opt_col {
                let _ = opt_tx.send(col);
            }
        },
    );

    let mut worst_delay = Duration::ZERO;
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..PHASE1_ROWS {
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
        }
        // Wait until optional consumer holds all 4 cloned ArrayRefs, then emit Phase 2
        // during the 50 ms hold to prove uncapped mode makes full progress without stall or drops.
        pinned_rx
            .recv()
            .expect("optional consumer must pin all 4 ArrayRefs");
        for i in PHASE1_ROWS..TOTAL {
            let t0 = Instant::now();
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
            let dt = t0.elapsed();
            if dt > worst_delay {
                worst_delay = dt;
            }
        }
    });
    reset_thread_state();

    opt_thread.join().unwrap();
    soa_pool.flush_and_close();
    let _ = consumer.join().unwrap();
    drop(guard);

    let drops = soa_pool.dropped_events();
    let recycled_all_after_release =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == soa_pool.allocated_tiles();
    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = decoded_all.lock().unwrap().clone();
    let completeness = verify_completeness(&expected, &obs, drops);
    let pinned = peak_in_flight.load(Ordering::Acquire);

    ColPinnedArrayResult {
        label: "Column (4 ArrayRefs pinned / uncapped mode)",
        policy: "Observability (uncapped)",
        pool_tiles: soa_pool.allocated_tiles(),
        optional_pinned_tiles: HOLD_TILES,
        peak_in_flight_tiles: pinned,
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        logical_array_bytes: logical_bytes.load(Ordering::Relaxed),
        pinned_tile_bytes: HOLD_TILES * soa_tile_resident_bytes(),
        required_rows_during_hold: progress_during_hold.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        dropped_events: drops,
        recycled_all_after_release,
        completeness,
    }
}

struct SlowOptionalTapProcessor {
    stall: Duration,
    stalled_once: bool,
    stalled_tx: Option<std::sync::mpsc::Sender<()>>,
    required_ack: Arc<AtomicUsize>,
    required_progress_during_stall: Arc<AtomicUsize>,
    received_rows: u64,
}

impl Processor<EventSlot<TracingSite>> for SlowOptionalTapProcessor {
    fn on_batch(&mut self, items: &[EventSlot<TracingSite>], _spill_bytes: &[u8]) {
        if !self.stalled_once && !items.is_empty() {
            self.stalled_once = true;
            let before = self.required_ack.load(Ordering::Acquire);
            if let Some(tx) = self.stalled_tx.take() {
                let _ = tx.send(());
            }
            thread::sleep(self.stall);
            let after = self.required_ack.load(Ordering::Acquire);
            self.required_progress_during_stall
                .store(after.saturating_sub(before), Ordering::Release);
        }
        self.received_rows += items.len() as u64;
    }
}

fn run_row_non_blocking_tap() -> RowNonBlockingTapResult {
    const TOTAL: usize = 2_048;
    const PRIME_ROWS: usize = 64;
    const STALL_MS: u64 = 50;
    const BLOCKS: usize = 8;
    const DEPTH: usize = 64;
    const TAP_CAP: usize = 2;

    let (p, r) = pool(Config::fixed(BLOCKS, DEPTH, 2048));
    let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let known = row_known_keys_standard();

    let required_ack = Arc::new(AtomicUsize::new(0));
    let progress_during_stall = Arc::new(AtomicUsize::new(0));
    let (stalled_tx, stalled_rx) = std::sync::mpsc::channel::<()>();

    let arrow = ArrowProcessor::new(&known, 64, move |b| {
        b_out.lock().unwrap().push(b);
    });
    let required = CountingArrowProcessor {
        inner: arrow,
        ack_rows: required_ack.clone(),
    };
    let (tap, tap_rx) = non_blocking_tap(required, TAP_CAP);
    let tap_stats = tap.stats();

    let opt_handle = tap_rx.spawn(SlowOptionalTapProcessor {
        stall: Duration::from_millis(STALL_MS),
        stalled_once: false,
        stalled_tx: Some(stalled_tx),
        required_ack: required_ack.clone(),
        required_progress_during_stall: progress_during_stall.clone(),
        received_rows: 0,
    });

    let drv = DriverHandle::spawn(r, tap, ParkedWake::default(), 64);

    let mut worst_delay = Duration::ZERO;
    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        // Prime 1 block so the spawned optional worker deterministically enters its 50 ms stall.
        for i in 0..PRIME_ROWS {
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
        }
        stalled_rx
            .recv()
            .expect("optional tap worker must enter 50 ms stall");
        for i in PRIME_ROWS..TOTAL {
            let t0 = Instant::now();
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
            let dt = t0.elapsed();
            if dt > worst_delay {
                worst_delay = dt;
            }
        }
    });
    reset_thread_cursor();

    let tap_done = drv.shutdown();
    // Optional worker is still stalled holding its TapLease: verify 0 pool blocks pinned.
    let free_while_stalled = p.free_blocks();
    let total_blocks = p.allocated_blocks();
    let req_done = tap_done.into_inner();
    let opt_done = opt_handle.join();
    let stats_snap = tap_stats.snapshot();

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = normalize_row_batches(&batches.lock().unwrap(), req_done.inner.extra_keys());
    let req_drops = drops.total_dropped();
    let completeness = verify_completeness(&expected, &obs, req_drops);

    RowNonBlockingTapResult {
        stall_ms: STALL_MS,
        tap_capacity: TAP_CAP,
        total_emitted: TOTAL,
        required_rows_during_stall: progress_during_stall.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        pinned_pool_bytes: 0,
        free_blocks_while_stalled: free_while_stalled,
        total_blocks,
        required_drops: req_drops,
        optional_received_rows: opt_done.received_rows,
        tap_stats: stats_snap,
        completeness,
    }
}

fn run_row_batch_tap() -> RowBatchTapResult {
    const TOTAL: usize = 2_048;
    const BATCH_SIZE: usize = 64;
    const PRIME_ROWS: usize = BATCH_SIZE;
    const STALL_MS: u64 = 50;
    const BLOCKS: usize = 8;
    const DEPTH: usize = 64;
    const TAP_CAP: usize = 2;

    let (p, r) = pool(Config::fixed(BLOCKS, DEPTH, 2048));
    let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let known = row_known_keys_standard();

    let required_batches = Arc::new(AtomicUsize::new(0));
    let required_rows = Arc::new(AtomicUsize::new(0));
    let progress_batches = Arc::new(AtomicUsize::new(0));
    let progress_rows = Arc::new(AtomicUsize::new(0));
    let opt_batches = Arc::new(AtomicU64::new(0));
    let opt_rows = Arc::new(AtomicU64::new(0));
    let (stalled_tx, stalled_rx) = std::sync::mpsc::channel::<()>();

    let (tap_tx, tap_rx) = batch_tap(TAP_CAP);
    let tap_stats = tap_tx.stats();

    let req_b_opt = required_batches.clone();
    let req_r_opt = required_rows.clone();
    let prog_b_opt = progress_batches.clone();
    let prog_r_opt = progress_rows.clone();
    let opt_b_bg = opt_batches.clone();
    let opt_r_bg = opt_rows.clone();
    let mut stalled_tx = Some(stalled_tx);
    let mut stalled_once = false;
    let opt_handle = tap_rx.spawn(move |lease: BatchTapLease| {
        if !stalled_once {
            stalled_once = true;
            let before_b = req_b_opt.load(Ordering::Acquire);
            let before_r = req_r_opt.load(Ordering::Acquire);
            if let Some(tx) = stalled_tx.take() {
                let _ = tx.send(());
            }
            thread::sleep(Duration::from_millis(STALL_MS));
            let after_b = req_b_opt.load(Ordering::Acquire);
            let after_r = req_r_opt.load(Ordering::Acquire);
            prog_b_opt.store(after_b.saturating_sub(before_b), Ordering::Release);
            prog_r_opt.store(after_r.saturating_sub(before_r), Ordering::Release);
        }
        opt_b_bg.fetch_add(1, Ordering::Relaxed);
        opt_r_bg.fetch_add(lease.num_rows() as u64, Ordering::Relaxed);
        drop(lease);
    });

    let req_b_sink = required_batches.clone();
    let req_r_sink = required_rows.clone();
    let required_sink = move |b: RecordBatch| {
        let rows = b.num_rows();
        b_out.lock().unwrap().push(b);
        req_b_sink.fetch_add(1, Ordering::Release);
        req_r_sink.fetch_add(rows, Ordering::Release);
    };

    let arrow = ArrowProcessor::new(&known, BATCH_SIZE, wrap_batch_tap(required_sink, tap_tx));
    let drv = DriverHandle::spawn(r, arrow, ParkedWake::default(), 64);

    let mut worst_delay = Duration::ZERO;
    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        // Prime 1 full Arrow batch (64 rows) so optional worker enters its 50 ms stall.
        for i in 0..PRIME_ROWS {
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
        }
        stalled_rx
            .recv()
            .expect("optional batch tap worker must enter 50 ms stall");
        for i in PRIME_ROWS..TOTAL {
            let t0 = Instant::now();
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
            let dt = t0.elapsed();
            if dt > worst_delay {
                worst_delay = dt;
            }
        }
    });
    reset_thread_cursor();

    let arrow_done = drv.shutdown();
    // Optional worker is still stalled holding BatchTapLease: verify 0 pool blocks pinned.
    let free_while_stalled = p.free_blocks();
    let total_blocks = p.allocated_blocks();
    let total_batches = arrow_done.total_batches();
    let obs = normalize_row_batches(&batches.lock().unwrap(), arrow_done.extra_keys());
    // Drop ArrowProcessor to close tap_tx before joining the optional worker thread.
    drop(arrow_done);

    let _ = opt_handle.join();
    let stats_snap = tap_stats.snapshot();

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let req_drops = drops.total_dropped();
    let completeness = verify_completeness(&expected, &obs, req_drops);

    RowBatchTapResult {
        stall_ms: STALL_MS,
        tap_capacity: TAP_CAP,
        total_emitted: TOTAL,
        total_batches,
        required_batches_during_stall: progress_batches.load(Ordering::Acquire),
        required_rows_during_stall: progress_rows.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        pinned_pool_bytes: 0,
        free_blocks_while_stalled: free_while_stalled,
        total_blocks,
        required_drops: req_drops,
        optional_received_batches: opt_batches.load(Ordering::Relaxed),
        optional_received_rows: opt_rows.load(Ordering::Relaxed),
        tap_stats: stats_snap,
        completeness,
    }
}

fn run_col_headroom_batch_tap(
    label: &'static str,
    policy: ColPolicy,
) -> ColHeadroomBatchTapResult {
    const TOTAL_BATCHES: usize = 6;
    const TOTAL: usize = TOTAL_BATCHES * TILE_ROWS; // 6,144 rows (matches capped Ex2 cases)
    const POOL_TILES: usize = 4;
    const TAP_CAP: usize = 4;
    const MIN_WRITE_HEADROOM: usize = 2;
    const STALL_MS: u64 = 50;

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    let soa_pool = SoaTilePool::new(1, POOL_TILES, POOL_TILES, policy);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    let required_rows = Arc::new(AtomicUsize::new(0));
    let progress_during_stall = Arc::new(AtomicUsize::new(0));
    let opt_batches = Arc::new(AtomicU64::new(0));
    let opt_rows = Arc::new(AtomicU64::new(0));
    let (stalled_tx, stalled_rx) = std::sync::mpsc::channel::<()>();

    // Deliberately set tap capacity == full pool size (4) so ONLY `min_write_headroom = 2`
    // prevents the stalled optional consumer from pinning all 4 tiles.
    let (tap_tx, tap_rx) = batch_tap(TAP_CAP);
    let tap_stats = tap_tx.stats();

    let req_for_opt = required_rows.clone();
    let prog_for_opt = progress_during_stall.clone();
    let opt_b_bg = opt_batches.clone();
    let opt_r_bg = opt_rows.clone();
    let mut stalled_tx = Some(stalled_tx);
    let mut stalled_once = false;
    let opt_handle = tap_rx.spawn(move |lease: BatchTapLease| {
        if !stalled_once {
            stalled_once = true;
            let before = req_for_opt.load(Ordering::Acquire);
            if let Some(tx) = stalled_tx.take() {
                let _ = tx.send(());
            }
            thread::sleep(Duration::from_millis(STALL_MS));
            let after = req_for_opt.load(Ordering::Acquire);
            prog_for_opt.store(after.saturating_sub(before), Ordering::Release);
        }
        opt_b_bg.fetch_add(1, Ordering::Relaxed);
        opt_r_bg.fetch_add(lease.num_rows() as u64, Ordering::Relaxed);
        drop(lease);
    });

    let decoded_all: Arc<Mutex<Vec<NormalizedObservation>>> = Arc::new(Mutex::new(Vec::new()));
    let decoded_sink = decoded_all.clone();
    let req_for_cons = required_rows.clone();
    let consumer = spawn_arrow_consumer(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        headroom_batch_tap(
            Arc::clone(&soa_pool),
            MIN_WRITE_HEADROOM,
            move |batch: Arc<RecordBatch>| {
                let rows = batch.num_rows();
                let decoded = normalize_column_batches(&[(*batch).clone()]);
                decoded_sink.lock().unwrap().extend(decoded);
                req_for_cons.fetch_add(rows, Ordering::Release);
            },
            tap_tx,
        ),
    );

    let mut worst_delay = Duration::ZERO;
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        // Prime batch 0 (1,024 rows) so optional consumer pins 1 tile and enters its 50 ms stall.
        for i in 0..TILE_ROWS {
            tracing::info!(
                parent: None,
                seq = i as u64,
                latency_us = 10_u64,
                route = "/checkout"
            );
        }
        stalled_rx
            .recv()
            .expect("optional headroom batch tap worker must enter 50 ms stall");

        // Emit remaining 5 tiles (5,120 rows) while optional consumer is stalled for 50 ms.
        for batch_idx in 1..TOTAL_BATCHES {
            for r in 0..TILE_ROWS {
                let i = batch_idx * TILE_ROWS + r;
                let t0 = Instant::now();
                if r == 0 && policy == ColPolicy::Observability {
                    // Brief bounded yield (< stall duration) if the required consumer is still
                    // decoding the previous tile; cannot hide a 50 ms pool exhaustion stall.
                    let deadline = Instant::now() + Duration::from_millis(20);
                    while soa_pool.free_tiles() == 0 && Instant::now() < deadline {
                        thread::yield_now();
                    }
                }
                tracing::info!(
                    parent: None,
                    seq = i as u64,
                    latency_us = 10_u64,
                    route = "/checkout"
                );
                let dt = t0.elapsed();
                if dt > worst_delay {
                    worst_delay = dt;
                }
            }
        }
    });
    reset_thread_state();

    soa_pool.flush_and_close();
    let consumer_stats = consumer.join().unwrap();
    let _ = opt_handle.join();
    drop(guard);

    let drops = soa_pool.dropped_events();
    let free_after = soa_pool.free_tiles();
    let alloc_after = soa_pool.allocated_tiles();
    let recycled_all = soa_pool.in_flight_batches() == 0 && free_after == alloc_after;
    let stats_snap = tap_stats.snapshot();

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = decoded_all.lock().unwrap().clone();
    let completeness = verify_completeness(&expected, &obs, drops);

    ColHeadroomBatchTapResult {
        label,
        policy: match policy {
            ColPolicy::Authoritative => "Authoritative",
            ColPolicy::Observability => "Observability",
        },
        pool_tiles: POOL_TILES,
        tap_capacity: TAP_CAP,
        min_write_headroom: MIN_WRITE_HEADROOM,
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        total_batches: consumer_stats.total_batches,
        required_rows_during_stall: progress_during_stall.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        dropped_events: drops,
        free_tiles_after_join: free_after,
        allocated_tiles_after_join: alloc_after,
        recycled_all_after_join: recycled_all,
        optional_received_batches: opt_batches.load(Ordering::Relaxed),
        optional_received_rows: opt_rows.load(Ordering::Relaxed),
        tap_stats: stats_snap,
        completeness,
    }
}

pub fn run_exercise_2() -> Exercise2Report {
    let row_fanout = run_row_slow_optional();
    let col_partial_pin = run_col_pinned_array(
        "Column (1 ArrayRef pinned / 4 tiles)",
        ColPolicy::Authoritative,
        4,
        1,
    );
    let col_exhaust_auth = run_col_pinned_array(
        "Column (4 ArrayRefs pinned / 4 tiles)",
        ColPolicy::Authoritative,
        4,
        4,
    );
    let col_exhaust_obs = run_col_pinned_array(
        "Column (4 ArrayRefs pinned / 4 tiles)",
        ColPolicy::Observability,
        4,
        4,
    );
    let col_exhaust_uncapped = run_col_pinned_array_uncapped();
    let row_tap1 = run_row_non_blocking_tap();
    let row_tap2 = run_row_batch_tap();
    let col_tap2_auth = run_col_headroom_batch_tap(
        "Column Capped(4) + headroom_batch_tap(2)",
        ColPolicy::Authoritative,
    );
    let col_tap2_obs = run_col_headroom_batch_tap(
        "Column Capped(4) + headroom_batch_tap(2)",
        ColPolicy::Observability,
    );

    Exercise2Report {
        row_fanout,
        col_partial_pin,
        col_exhaust_auth,
        col_exhaust_obs,
        col_exhaust_uncapped,
        row_tap1,
        row_tap2,
        col_tap2_auth,
        col_tap2_obs,
    }
}

// =============================================================================
// Exercise 3: Stalled Required Consumer (Capped vs >1,024 Blocks) + Fidelity
// =============================================================================

#[derive(Clone, Debug)]
pub struct CappedBackpressureResult {
    pub assembly: &'static str,
    pub stall_ms: u64,
    pub total_emitted: usize,
    pub producer_elapsed_ms: f64,
    pub drops: u64,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct UncappedGrowthResult {
    pub assembly: &'static str,
    pub total_emitted: usize,
    pub configured_limit: String,
    pub rejected_above_1024_blocks: bool,
    pub peak_units_allocated: usize,
    pub directory_segments: usize,
    pub peak_bytes_estimate: usize,
    pub admitted_before_resume: usize,
    pub drops: u64,
    pub recycled_all_after_drain: bool,
    /// When a second identical wave is run after drain, proves all blocks across
    /// directory segments are reused with zero additional allocations and 100% completeness.
    pub second_wave_reused_cleanly: Option<bool>,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct ValueFidelityResult {
    pub assembly: &'static str,
    pub observed_fields: BTreeMap<String, TypedValue>,
    /// For Column assembly: confirms the typed `UInt64` `status` column stayed NULL
    /// when a negative `i64` was preserved losslessly in `extra` JSON.
    pub typed_status_col_null: Option<bool>,
    pub completeness: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct Exercise3Report {
    pub capped_row: CappedBackpressureResult,
    pub capped_col: CappedBackpressureResult,
    pub capped_1024_row: UncappedGrowthResult,
    pub uncapped_row: UncappedGrowthResult,
    pub capped_2048_col: UncappedGrowthResult,
    pub uncapped_col: UncappedGrowthResult,
    pub fidelity_col: ValueFidelityResult,
    pub fidelity_row_matching_soa_schema: ValueFidelityResult,
    pub fidelity_row_lossless_schema: ValueFidelityResult,
}

fn run_exercise_3a_row() -> CappedBackpressureResult {
    const TOTAL: usize = 1_024;
    const STALL_MS: u64 = 30;
    let known = row_known_keys_standard();

    let (p, mut r) = pool(Config::fixed(4, 64, 2048)); // 256 slots << 1,024 rows
    let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let done_producing = Arc::new(AtomicBool::new(false));
    let done_bg = done_producing.clone();

    let consumer = thread::spawn(move || {
        // Deliberately stall the required consumer for 30 ms before reading anything.
        thread::sleep(Duration::from_millis(STALL_MS));
        let mut arrow = ArrowProcessor::new(&known, 128, move |b| {
            b_out.lock().unwrap().push(b);
        });
        while !done_bg.load(Ordering::Acquire) {
            let got = r.sweep_active(64, false, &mut arrow);
            if got == 0 {
                thread::yield_now();
            }
        }
        drain_row_reader_to_end(&mut r, &mut arrow, 64);
        arrow
    });

    let t0 = Instant::now();
    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = "/orders");
        }
    });
    reset_thread_cursor();
    let elapsed = t0.elapsed();
    done_producing.store(true, Ordering::Release);

    let arrow = consumer.join().unwrap();
    let drop_count = drops.total_dropped();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str("/orders".to_owned()))]);
    let obs = normalize_row_batches(&batches.lock().unwrap(), arrow.extra_keys());
    let completeness = verify_completeness(&expected, &obs, drop_count);

    CappedBackpressureResult {
        assembly: "Row (4x64 fixed)",
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        producer_elapsed_ms: elapsed.as_secs_f64() * 1000.0,
        drops: drop_count,
        completeness,
    }
}

fn run_exercise_3a_col() -> CappedBackpressureResult {
    const TOTAL: usize = 4 * TILE_ROWS; // 4,096 rows > 3 tiles (3,072 slots)
    const STALL_MS: u64 = 30;

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    let soa_pool = SoaTilePool::new(1, 3, 3, ColPolicy::Authoritative);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    let pool_bg = Arc::clone(&soa_pool);
    let consumer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(STALL_MS));
        let mut conv = SoaTileArrowConverter::new(Arc::clone(&pool_bg), ClockCalibration::identity(0));
        let mut all_obs = Vec::with_capacity(TOTAL);
        while let Some(tile) = pool_bg.recv_tile() {
            let batch = conv.seal_to_record_batch(tile);
            all_obs.extend(normalize_column_batches(&[batch]));
        }
        all_obs
    });

    let t0 = Instant::now();
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = "/orders");
        }
    });
    reset_thread_state();
    let elapsed = t0.elapsed();

    soa_pool.flush_and_close();
    let obs = consumer.join().unwrap();
    drop(guard);

    let drop_count = soa_pool.dropped_events();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str("/orders".to_owned()))]);
    let completeness = verify_completeness(&expected, &obs, drop_count);

    CappedBackpressureResult {
        assembly: "Column (3x1024 fixed)",
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        producer_elapsed_ms: elapsed.as_secs_f64() * 1000.0,
        drops: drop_count,
        completeness,
    }
}

fn run_exercise_3b_row_capped() -> UncappedGrowthResult {
    const TOTAL: usize = 20_000;
    const DEPTH: usize = 16;
    const SPILL_PER_BLOCK: usize = 1024;
    const CAPPED_MAX_BLOCKS: usize = 1_024;
    let route_val = "/api/v1/checkout/items";

    // Probe whether `trace_lease::pool` still rejects >1,024 blocks (now false with
    // segmented directories supporting up to `MAX_POOL_BLOCKS = 2^24 - 1`).
    let rejected_above_1024 = std::panic::catch_unwind(|| {
        let _ = pool::<EventSlot<TracingSite>>(Config::growable(
            4,
            CAPPED_MAX_BLOCKS + 1,
            DEPTH,
            SPILL_PER_BLOCK,
        ));
    })
    .is_err();

    // Keep the bounded `max_blocks = 1,024` control (`1,024 * 16 = 16,384` slots)
    // to prove capped defaults still enforce their configured ceiling cleanly.
    let (p, mut r) = pool(Config::growable(4, CAPPED_MAX_BLOCKS, DEPTH, SPILL_PER_BLOCK));
    let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Observability, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = route_val);
        }
    });
    reset_thread_cursor();

    let peak_blocks = p.allocated_blocks();
    let directory_segments = p.directory_segments();
    let drop_count = drops.total_dropped();
    let peak_bytes = peak_blocks
        * (DEPTH * std::mem::size_of::<EventSlot<TracingSite>>() + SPILL_PER_BLOCK);

    // Resume reader and drain everything admitted.
    let known = row_known_keys_standard();
    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let mut arrow = ArrowProcessor::new(&known, 512, move |b| {
        b_out.lock().unwrap().push(b);
    });
    drain_row_reader_to_end(&mut r, &mut arrow, 64);

    let recycled_all = p.free_blocks() == p.allocated_blocks();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str(route_val.to_owned()))]);
    let obs = normalize_row_batches(&batches.lock().unwrap(), arrow.extra_keys());
    let completeness = verify_completeness(&expected, &obs, drop_count);

    UncappedGrowthResult {
        assembly: "Row (capped max=1024, depth=16)",
        total_emitted: TOTAL,
        configured_limit: format!("Capped({CAPPED_MAX_BLOCKS}) (bounded control)"),
        rejected_above_1024_blocks: rejected_above_1024,
        peak_units_allocated: peak_blocks,
        directory_segments,
        peak_bytes_estimate: peak_bytes,
        admitted_before_resume: obs.len(),
        drops: drop_count,
        recycled_all_after_drain: recycled_all,
        second_wave_reused_cleanly: None,
        completeness,
    }
}

fn run_exercise_3b_row_uncapped() -> UncappedGrowthResult {
    const TOTAL: usize = 20_000;
    const DEPTH: usize = 16;
    const SPILL_PER_BLOCK: usize = 1024;
    let route_val = "/api/v1/checkout/items";

    let cfg = Config::growable(4, 4, DEPTH, SPILL_PER_BLOCK).with_uncapped_blocks();
    let (p, mut r) = pool(cfg);
    let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Observability, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    // Wave 1: reader completely stopped; emit 20,000 rows + spill strings across >1,024 blocks.
    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = route_val);
        }
    });
    reset_thread_cursor();

    let peak_blocks = p.allocated_blocks();
    let peak_segments = p.directory_segments();
    let drop_count = drops.total_dropped();
    let peak_bytes = peak_blocks
        * (DEPTH * std::mem::size_of::<EventSlot<TracingSite>>() + SPILL_PER_BLOCK);

    // Resume reader and drain Wave 1 without closing the pool so we can verify segment reuse.
    let known = row_known_keys_standard();
    let batches_w1: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out1 = batches_w1.clone();
    let mut arrow_w1 = ArrowProcessor::new(&known, 512, move |b| {
        b_out1.lock().unwrap().push(b);
    });
    loop {
        let got = r.sweep_active(64, true, &mut arrow_w1);
        if got == 0 && p.free_blocks() == p.allocated_blocks() {
            break;
        }
        if got == 0 {
            thread::yield_now();
        }
    }
    arrow_w1.flush();

    let w1_recycled = p.free_blocks() == p.allocated_blocks();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str(route_val.to_owned()))]);
    let obs_w1 = normalize_row_batches(&batches_w1.lock().unwrap(), arrow_w1.extra_keys());
    let completeness_w1 = verify_completeness(&expected, &obs_w1, drop_count);

    // Wave 2: reader stopped again on the same pool; emit another 20,000 rows + spill strings
    // and prove all blocks across both directory segments are reused with zero extra growth.
    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = route_val);
        }
    });
    reset_thread_cursor();

    let wave2_blocks = p.allocated_blocks();
    let wave2_segments = p.directory_segments();
    let wave2_drops = drops.total_dropped();

    let batches_w2: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out2 = batches_w2.clone();
    let mut arrow_w2 = ArrowProcessor::new(&known, 512, move |b| {
        b_out2.lock().unwrap().push(b);
    });
    drain_row_reader_to_end(&mut r, &mut arrow_w2, 64);

    let recycled_all = w1_recycled && p.free_blocks() == p.allocated_blocks();
    let obs_w2 = normalize_row_batches(&batches_w2.lock().unwrap(), arrow_w2.extra_keys());
    let completeness_w2 = verify_completeness(&expected, &obs_w2, wave2_drops);
    let second_wave_reused_cleanly = wave2_blocks == peak_blocks
        && wave2_segments == peak_segments
        && wave2_drops == 0
        && completeness_w2.complete
        && recycled_all;

    UncappedGrowthResult {
        assembly: "Row (uncapped mode, depth=16)",
        total_emitted: TOTAL,
        configured_limit: format!("Uncapped (segmented up to MAX_POOL_BLOCKS={MAX_POOL_BLOCKS})"),
        rejected_above_1024_blocks: false,
        peak_units_allocated: peak_blocks,
        directory_segments: peak_segments,
        peak_bytes_estimate: peak_bytes,
        admitted_before_resume: obs_w1.len(),
        drops: drop_count,
        recycled_all_after_drain: recycled_all,
        second_wave_reused_cleanly: Some(second_wave_reused_cleanly),
        completeness: completeness_w1,
    }
}

fn run_exercise_3b_col_capped() -> UncappedGrowthResult {
    const TOTAL: usize = 20_000;
    let route_val = "/api/v1/checkout/items";

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    // Bounded control: finite `Capped(2_048)` tile budget.
    let soa_pool = SoaTilePool::new(1, 4, 2_048, ColPolicy::Observability);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = route_val);
        }
    });
    reset_thread_state();
    drop(guard);

    let peak_tiles = soa_pool.allocated_tiles();
    let peak_bytes = soa_pool.allocated_memory_bytes();
    let drop_count = soa_pool.dropped_events();

    // Resume reader after producer completes with zero reader credit.
    soa_pool.flush_and_close();
    let mut conv = SoaTileArrowConverter::new(Arc::clone(&soa_pool), ClockCalibration::identity(0));
    let mut obs = Vec::with_capacity(TOTAL);
    while let Some(tile) = soa_pool.recv_tile() {
        let batch = conv.seal_to_record_batch(tile);
        obs.extend(normalize_column_batches(&[batch]));
    }

    let recycled_all = soa_pool.free_tiles() == soa_pool.allocated_tiles();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str(route_val.to_owned()))]);
    let completeness = verify_completeness(&expected, &obs, drop_count);

    UncappedGrowthResult {
        assembly: "Column (capped max=2048, 1024-row tiles)",
        total_emitted: TOTAL,
        configured_limit: "Capped(2048) (bounded control)".to_owned(),
        rejected_above_1024_blocks: false,
        peak_units_allocated: peak_tiles,
        directory_segments: 0,
        peak_bytes_estimate: peak_bytes,
        admitted_before_resume: obs.len(),
        drops: drop_count,
        recycled_all_after_drain: recycled_all,
        second_wave_reused_cleanly: None,
        completeness,
    }
}

fn run_exercise_3b_col_uncapped() -> UncappedGrowthResult {
    const TOTAL: usize = 20_000;
    let route_val = "/api/v1/checkout/items";

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    // Opt-in uncapped mode starting from just 2 initial tiles with zero upfront `max_tiles`.
    let soa_pool = SoaTilePool::new_uncapped(4, 2, ColPolicy::Observability);
    assert_eq!(soa_pool.capacity_mode(), CapacityMode::Uncapped);
    assert_eq!(soa_pool.max_tiles(), None);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    // Wave 1: reader stopped; emit 20,000 rows + spill strings.
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = route_val);
        }
    });
    reset_thread_state();

    let peak_tiles = soa_pool.allocated_tiles();
    let peak_bytes = soa_pool.allocated_memory_bytes();
    let drop_count = soa_pool.dropped_events();

    // Flush partial tile (without closing) and drain Wave 1 so tiles recycle for Wave 2.
    soa_pool.flush_all();
    let mut conv = SoaTileArrowConverter::new(Arc::clone(&soa_pool), ClockCalibration::identity(0));
    let mut obs_w1 = Vec::with_capacity(TOTAL);
    while let Some(tile) = soa_pool.try_recv_tile() {
        let batch = conv.seal_to_record_batch(tile);
        obs_w1.extend(normalize_column_batches(&[batch]));
    }

    let w1_recycled =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == soa_pool.allocated_tiles();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str(route_val.to_owned()))]);
    let completeness_w1 = verify_completeness(&expected, &obs_w1, drop_count);

    // Wave 2: reader stopped again on the same pool; emit another 20,000 rows + spill strings
    // and prove every recycled tile is reused with zero additional allocations.
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..TOTAL {
            tracing::info!(parent: None, seq = i as u64, route = route_val);
        }
    });
    reset_thread_state();
    drop(guard);

    let wave2_tiles = soa_pool.allocated_tiles();
    let wave2_drops = soa_pool.dropped_events();

    soa_pool.flush_and_close();
    let mut obs_w2 = Vec::with_capacity(TOTAL);
    while let Some(tile) = soa_pool.recv_tile() {
        let batch = conv.seal_to_record_batch(tile);
        obs_w2.extend(normalize_column_batches(&[batch]));
    }

    let recycled_all = w1_recycled
        && soa_pool.in_flight_batches() == 0
        && soa_pool.free_tiles() == soa_pool.allocated_tiles();
    let completeness_w2 = verify_completeness(&expected, &obs_w2, wave2_drops);
    let second_wave_reused_cleanly = wave2_tiles == peak_tiles
        && wave2_drops == 0
        && completeness_w2.complete
        && recycled_all;

    UncappedGrowthResult {
        assembly: "Column (new_uncapped(4, 2), 1024-row tiles)",
        total_emitted: TOTAL,
        configured_limit: "Uncapped (initial=2, zero upfront max_tiles)".to_owned(),
        rejected_above_1024_blocks: false,
        peak_units_allocated: peak_tiles,
        directory_segments: 0,
        peak_bytes_estimate: peak_bytes,
        admitted_before_resume: obs_w1.len(),
        drops: drop_count,
        recycled_all_after_drain: recycled_all,
        second_wave_reused_cleanly: Some(second_wave_reused_cleanly),
        completeness: completeness_w1,
    }
}

fn fidelity_expected() -> Vec<ExpectedObservation> {
    let mut fields = BTreeMap::new();
    fields.insert("status".to_owned(), TypedValue::I64(-3));
    fields.insert("latency_us".to_owned(), TypedValue::U64(42));
    fields.insert("ok".to_owned(), TypedValue::Bool(true));
    fields.insert("custom_neg".to_owned(), TypedValue::I64(-99));
    fields.insert("route".to_owned(), TypedValue::Str("/checkout".to_owned()));
    vec![ExpectedObservation {
        match_key: None,
        kind: NormalizedKind::Event,
        level: LEVEL_INFO_U8,
        fields,
    }]
}

fn emit_fidelity_event() {
    tracing::info!(
        parent: None,
        status = -3_i64,
        latency_us = 42_u64,
        ok = true,
        custom_neg = -99_i64,
        route = "/checkout"
    );
}

fn run_exercise_3c_col() -> ValueFidelityResult {
    let soa_pool = SoaTilePool::new(1, 4, 4, ColPolicy::Authoritative);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);

    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, emit_fidelity_event);
    reset_thread_state();

    soa_pool.flush_and_close();
    let mut conv = SoaTileArrowConverter::new(Arc::clone(&soa_pool), ClockCalibration::identity(0));
    let mut batches = Vec::new();
    while let Some(tile) = soa_pool.recv_tile() {
        batches.push(conv.seal_to_record_batch(tile));
    }
    let typed_status_col_null = batches
        .first()
        .and_then(|b| b.column_by_name("status"))
        .map(|col| col.is_null(0));
    let obs = normalize_column_batches(&batches);
    let observed_fields = obs.first().map(|o| o.fields.clone()).unwrap_or_default();
    let completeness = verify_completeness(&fidelity_expected(), &obs, soa_pool.dropped_events());

    ValueFidelityResult {
        assembly: "Column (SoaTracingSubscriber)",
        observed_fields,
        typed_status_col_null,
        completeness,
    }
}

fn run_exercise_3c_row(label: &'static str, known: &[KnownKey]) -> ValueFidelityResult {
    let (p, mut r) = pool(Config::fixed(2, 16, 1024));
    let layer = TracingLayer::single(p, NoClock, RowPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, emit_fidelity_event);
    reset_thread_cursor();

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let mut arrow = ArrowProcessor::new(known, 16, move |b| {
        b_out.lock().unwrap().push(b);
    });
    drain_row_reader_to_end(&mut r, &mut arrow, 16);

    let obs = normalize_row_batches(&batches.lock().unwrap(), arrow.extra_keys());
    let observed_fields = obs.first().map(|o| o.fields.clone()).unwrap_or_default();
    let completeness = verify_completeness(&fidelity_expected(), &obs, drops.total_dropped());

    ValueFidelityResult {
        assembly: label,
        observed_fields,
        typed_status_col_null: None,
        completeness,
    }
}

pub fn run_exercise_3() -> Exercise3Report {
    let capped_row = run_exercise_3a_row();
    let capped_col = run_exercise_3a_col();
    let capped_1024_row = run_exercise_3b_row_capped();
    let uncapped_row = run_exercise_3b_row_uncapped();
    let capped_2048_col = run_exercise_3b_col_capped();
    let uncapped_col = run_exercise_3b_col_uncapped();

    let fidelity_col = run_exercise_3c_col();
    let fidelity_row_matching_soa_schema = run_exercise_3c_row(
        "Row (ArrowProcessor status:u64 schema)",
        &[
            KnownKey::u64("status"),
            KnownKey::u64("latency_us"),
            KnownKey::bool("ok"),
            KnownKey::dict_str("route"),
        ],
    );
    let fidelity_row_lossless_schema = run_exercise_3c_row(
        "Row (ArrowProcessor i64-typed schema)",
        &[
            KnownKey::i64("status"),
            KnownKey::u64("latency_us"),
            KnownKey::bool("ok"),
            KnownKey::i64("custom_neg"),
            KnownKey::dict_str("route"),
        ],
    );

    Exercise3Report {
        capped_row,
        capped_col,
        capped_1024_row,
        uncapped_row,
        capped_2048_col,
        uncapped_col,
        fidelity_col,
        fidelity_row_matching_soa_schema,
        fidelity_row_lossless_schema,
    }
}

// =============================================================================
// Exercise 4: Two-CPU Quiet-Lane Migration + Lone ERROR + Forced Gap Check
// =============================================================================

#[derive(Clone, Debug)]
pub struct QuietLaneMigrationResult {
    pub assembly: &'static str,
    pub mode: &'static str,
    pub batch_row_sizes: Vec<usize>,
    pub total_ingested: usize,
    pub exported_rows: usize,
    pub drops: u64,
    pub has_open: bool,
    pub has_error: bool,
    pub has_close: bool,
    pub error_parent_found: bool,
    pub broken_parent_links: usize,
}

#[derive(Clone, Debug)]
pub struct LoneErrorVisibilityResult {
    pub assembly: &'static str,
    pub probe_window_ms: u64,
    pub transport_visible_without_flush: bool,
    pub transport_latency_us: Option<u64>,
    pub arrow_batch_visible_without_flush: bool,
    pub arrow_batch_latency_us: Option<u64>,
    pub rows_before_flush: usize,
    pub visible_after_explicit_flush: bool,
}

#[derive(Clone, Debug)]
pub struct ForcedGapResult {
    pub assembly: &'static str,
    pub baseline_complete: bool,
    pub missing_middle_report: CompletenessReport,
    pub missing_open_report: CompletenessReport,
}

#[derive(Clone, Debug)]
pub struct WriteHeadroomResult {
    pub mode: &'static str,
    pub configured_pre_window: usize,
    pub effective_pre_window: usize,
    pub pool_cap: usize,
    pub total_emitted: usize,
    pub total_ingested: usize,
    pub dropped_events: u64,
    pub triggers_fired: u64,
    pub headroom_evictions: u64,
    pub exported_rows: usize,
    pub error_exported: bool,
    pub recycled_all: bool,
}

#[derive(Clone, Debug)]
pub struct Exercise4Report {
    pub cpu_a: usize,
    pub cpu_b: usize,
    pub row_complete: QuietLaneMigrationResult,
    pub row_triggered: QuietLaneMigrationResult,
    pub col_complete: QuietLaneMigrationResult,
    pub col_triggered_no_flush: QuietLaneMigrationResult,
    pub col_triggered_flush_on_move: QuietLaneMigrationResult,
    pub col_triggered_sweep: QuietLaneMigrationResult,
    pub lone_error_row: LoneErrorVisibilityResult,
    pub lone_error_row_max_age: LoneErrorVisibilityResult,
    pub lone_error_col: LoneErrorVisibilityResult,
    pub lone_error_col_max_age: LoneErrorVisibilityResult,
    pub col_headroom_default: WriteHeadroomResult,
    pub col_headroom_protected: WriteHeadroomResult,
    pub forced_gap_row: ForcedGapResult,
    pub forced_gap_col: ForcedGapResult,
}

fn select_two_distinct_mod2_cpus(avail: &[usize]) -> (usize, usize) {
    let even = avail.iter().copied().find(|c| c % 2 == 0);
    let odd = avail.iter().copied().find(|c| c % 2 == 1);
    match (even, odd) {
        (Some(a), Some(b)) => (a, b),
        _ if avail.len() >= 2 => (avail[0], avail[1]),
        _ => (0, 0),
    }
}

fn summarize_migration(
    assembly: &'static str,
    mode: &'static str,
    batch_row_sizes: Vec<usize>,
    total_ingested: usize,
    drops: u64,
    exported_obs: &[NormalizedObservation],
) -> QuietLaneMigrationResult {
    let open_stamps: HashSet<u64> = exported_obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Open && o.name == "request")
        .map(|o| o.stamp)
        .collect();
    let error_obs: Vec<&NormalizedObservation> = exported_obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Event && o.level == LEVEL_ERROR_U8)
        .collect();
    let has_close = exported_obs
        .iter()
        .any(|o| o.kind == NormalizedKind::Close);
    let error_parent_found = !error_obs.is_empty()
        && error_obs
            .iter()
            .all(|e| e.related != 0 && open_stamps.contains(&e.related));
    let broken_parent_links = count_broken_parent_links(exported_obs);

    QuietLaneMigrationResult {
        assembly,
        mode,
        batch_row_sizes,
        total_ingested,
        exported_rows: exported_obs.len(),
        drops,
        has_open: !open_stamps.is_empty(),
        has_error: !error_obs.is_empty(),
        has_close,
        error_parent_found,
        broken_parent_links,
    }
}

/// Rolling-window triggered flight recorder over Row `EventSlot` batches with the
/// same pre/post window contract as `SoaFlightRecorder` (pre=8, post=2, batch=1024).
struct RowRollingFlightRecorder {
    pre_window_max: usize,
    post_trigger_max: usize,
    batch_size: usize,
    pending: Vec<(EventSlot<TracingSite>, Vec<u8>)>,
    window: VecDeque<Vec<(EventSlot<TracingSite>, Vec<u8>)>>,
    post_remaining: usize,
    ingested_rows: usize,
    batch_sizes: Vec<usize>,
    arrow: ArrowProcessor<Box<dyn FnMut(RecordBatch) + Send>>,
}

impl RowRollingFlightRecorder {
    fn new(known: &[KnownKey], out: Arc<Mutex<Vec<RecordBatch>>>) -> Self {
        let arrow = ArrowProcessor::new(
            known,
            TILE_ROWS,
            Box::new(move |b: RecordBatch| {
                out.lock().unwrap().push(b);
            }) as Box<dyn FnMut(RecordBatch) + Send>,
        );
        Self {
            pre_window_max: 8,
            post_trigger_max: 2,
            batch_size: TILE_ROWS,
            pending: Vec::with_capacity(TILE_ROWS),
            window: VecDeque::with_capacity(9),
            post_remaining: 0,
            ingested_rows: 0,
            batch_sizes: Vec::new(),
            arrow,
        }
    }

    fn materialize_chunk(&mut self, chunk: Vec<(EventSlot<TracingSite>, Vec<u8>)>) {
        let mut slots = Vec::with_capacity(chunk.len());
        let mut spill = Vec::new();
        for (slot, bytes) in chunk {
            slots.push(slot);
            spill.extend_from_slice(&bytes);
        }
        self.arrow.on_batch(&slots, &spill);
        self.arrow.flush();
    }

    fn seal_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let chunk = std::mem::replace(&mut self.pending, Vec::with_capacity(self.batch_size));
        self.batch_sizes.push(chunk.len());
        let has_error = chunk.iter().any(|(s, _)| s.site.level_u8() >= LEVEL_ERROR_U8);
        if has_error {
            while let Some(pre) = self.window.pop_front() {
                self.materialize_chunk(pre);
            }
            self.materialize_chunk(chunk);
            self.post_remaining = self.post_remaining.max(self.post_trigger_max);
        } else if self.post_remaining > 0 {
            self.materialize_chunk(chunk);
            self.post_remaining -= 1;
        } else {
            self.window.push_back(chunk);
            if self.window.len() > self.pre_window_max {
                let _ = self.window.pop_front();
            }
        }
    }
}

impl Processor<EventSlot<TracingSite>> for RowRollingFlightRecorder {
    fn on_batch(&mut self, items: &[EventSlot<TracingSite>], spill_bytes: &[u8]) {
        let mut off = 0usize;
        for &slot in items {
            let len = usize::from(slot.spill_bytes);
            let bytes = spill_bytes[off..off + len].to_vec();
            off += len;
            self.pending.push((slot, bytes));
            self.ingested_rows += 1;
            if self.pending.len() >= self.batch_size {
                self.seal_pending();
            }
        }
    }

    fn on_flush(&mut self) {
        self.seal_pending();
    }
}

fn emit_two_cpu_migration_workload(
    guard: &AffinityGuard,
    cpu_a: usize,
    cpu_b: usize,
    on_before_move: impl FnOnce(),
) {
    guard.pin_to(cpu_b);
    let _ = current_cpu_id();
    let request = tracing::info_span!(parent: None, "request", route = "/checkout");
    on_before_move();
    guard.pin_to(cpu_a);
    let _ = current_cpu_id();
    tracing::error!(parent: &request, status = 503_u64);
    for i in 1..(3 * TILE_ROWS) {
        tracing::info!(parent: None, status = 200_u64, seq = i as u64);
    }
    guard.pin_to(cpu_b);
    let _ = current_cpu_id();
    drop(request);
}

fn run_exercise_4a_row(cpu_a: usize, cpu_b: usize) -> (QuietLaneMigrationResult, QuietLaneMigrationResult) {
    let known = row_known_keys_standard();

    // 1. Complete recording on Row assembly
    let (p_full, mut r_full) = pool(Config::growable(16, 256, 64, 2048));
    let layer_full = TracingLayer::single(p_full, NoClock, RowPolicy::Authoritative, false);
    let drops_full = layer_full.drop_stats();
    let dispatch_full = tracing::Dispatch::new(tracing_subscriber::registry().with(layer_full));

    {
        let guard = AffinityGuard::capture();
        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch_full, || {
            emit_two_cpu_migration_workload(&guard, cpu_a, cpu_b, || {});
        });
        reset_thread_cursor();
    }

    let batches_full: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches_full.clone();
    let mut arrow_full = ArrowProcessor::new(&known, TILE_ROWS, move |b| {
        b_out.lock().unwrap().push(b);
    });
    drain_row_reader_to_end(&mut r_full, &mut arrow_full, 64);
    let locked_full = batches_full.lock().unwrap();
    let sizes_full: Vec<usize> = locked_full.iter().map(RecordBatch::num_rows).collect();
    let obs_full = normalize_row_batches(&locked_full, arrow_full.extra_keys());
    let row_complete = summarize_migration(
        "Row",
        "Complete recording",
        sizes_full,
        obs_full.len(),
        drops_full.total_dropped(),
        &obs_full,
    );

    // 2. Triggered flight recorder on Row assembly (pre=8, post=2, 1024-row windows)
    let (p_trig, mut r_trig) = pool(Config::growable(16, 256, 64, 2048));
    let layer_trig = TracingLayer::single(p_trig, NoClock, RowPolicy::Authoritative, false);
    let drops_trig = layer_trig.drop_stats();
    let dispatch_trig = tracing::Dispatch::new(tracing_subscriber::registry().with(layer_trig));

    {
        let guard = AffinityGuard::capture();
        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch_trig, || {
            emit_two_cpu_migration_workload(&guard, cpu_a, cpu_b, || {});
        });
        reset_thread_cursor();
    }

    let batches_trig: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let mut rec = RowRollingFlightRecorder::new(&known, batches_trig.clone());
    drain_row_reader_to_end(&mut r_trig, &mut rec, 64);
    let obs_trig = normalize_row_batches(&batches_trig.lock().unwrap(), rec.arrow.extra_keys());
    let row_triggered = summarize_migration(
        "Row",
        "Triggered flight recorder",
        rec.batch_sizes.clone(),
        rec.ingested_rows,
        drops_trig.total_dropped(),
        &obs_trig,
    );

    (row_complete, row_triggered)
}

fn run_exercise_4a_col(
    cpu_a: usize,
    cpu_b: usize,
) -> (
    QuietLaneMigrationResult,
    QuietLaneMigrationResult,
    QuietLaneMigrationResult,
    QuietLaneMigrationResult,
) {
    // 1. Complete recording on Column assembly
    let pool_full = SoaTilePool::new(2, 16, 16, ColPolicy::Observability);
    let sub_full = SoaTracingSubscriber::new(Arc::clone(&pool_full), NoClock, false);
    let dispatch_full = tracing::Dispatch::new(sub_full);
    {
        let guard = AffinityGuard::capture();
        reset_thread_state();
        tracing::dispatcher::with_default(&dispatch_full, || {
            emit_two_cpu_migration_workload(&guard, cpu_a, cpu_b, || {});
        });
        reset_thread_state();
    }
    pool_full.flush_and_close();
    let mut conv_full =
        SoaTileArrowConverter::new(Arc::clone(&pool_full), ClockCalibration::identity(0));
    let mut batches_full = Vec::new();
    let mut sizes_full = Vec::new();
    while let Some(tile) = pool_full.recv_tile() {
        sizes_full.push(tile.len());
        batches_full.push(conv_full.seal_to_record_batch(tile));
    }
    let obs_full = normalize_column_batches(&batches_full);
    let col_complete = summarize_migration(
        "Column",
        "Complete recording",
        sizes_full,
        obs_full.len(),
        pool_full.dropped_events(),
        &obs_full,
    );

    // 2. Triggered flight recorder (ordinary rotation — exact `quiet-lane0.gpt63a.md` probe)
    let run_col_triggered = |flush_on_move: bool, mode_label: &'static str| {
        let soa_pool = SoaTilePool::new(2, 16, 16, ColPolicy::Observability);
        let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
        let dispatch = tracing::Dispatch::new(sub);
        let pool_for_flush = Arc::clone(&soa_pool);
        {
            let guard = AffinityGuard::capture();
            reset_thread_state();
            tracing::dispatcher::with_default(&dispatch, || {
                emit_two_cpu_migration_workload(&guard, cpu_a, cpu_b, || {
                    if flush_on_move {
                        pool_for_flush.flush_all();
                    }
                });
            });
            reset_thread_state();
        }
        soa_pool.flush_and_close();
        let exported_batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let exp_out = exported_batches.clone();
        let mut recorder = SoaFlightRecorder::new(
            Arc::clone(&soa_pool),
            ClockCalibration::identity(0),
            SoaFlightRecorderConfig {
                pre_trigger_tiles: 8,
                post_trigger_tiles: 2,
                error_level_threshold: LEVEL_ERROR,
                latency_threshold: None,
            },
            move |batch| {
                exp_out.lock().unwrap().push(batch);
            },
        );
        let mut tile_sizes = Vec::new();
        while let Some(tile) = soa_pool.recv_tile() {
            tile_sizes.push(tile.len());
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();
        let obs = normalize_column_batches(&exported_batches.lock().unwrap());
        summarize_migration(
            "Column",
            mode_label,
            tile_sizes,
            stats.total_rows_ingested as usize,
            soa_pool.dropped_events(),
            &obs,
        )
    };

    let col_triggered_no_flush =
        run_col_triggered(false, "Triggered flight recorder (ordinary rotation)");
    let col_triggered_flush_on_move =
        run_col_triggered(true, "Triggered flight recorder (flush on move control)");

    // 3. Opt-in `with_trigger_pool_sweep(pool)`: exact `quiet-lane0` schedule with ZERO manual
    //    flushes; sealed tiles from CPU A are ingested while CPU B's quiet partial tile still sits
    //    in slot B, so the anomaly trigger sweeps CPU B directly into the incident export!
    let col_triggered_sweep = {
        let soa_pool = SoaTilePool::new(2, 16, 16, ColPolicy::Observability);
        let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
        let dispatch = tracing::Dispatch::new(sub);
        {
            let guard = AffinityGuard::capture();
            reset_thread_state();
            tracing::dispatcher::with_default(&dispatch, || {
                emit_two_cpu_migration_workload(&guard, cpu_a, cpu_b, || {});
            });
            reset_thread_state();
        }
        let exported_batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let exp_out = exported_batches.clone();
        let mut recorder = SoaFlightRecorder::new(
            Arc::clone(&soa_pool),
            ClockCalibration::identity(0),
            SoaFlightRecorderConfig {
                pre_trigger_tiles: 8,
                post_trigger_tiles: 2,
                error_level_threshold: LEVEL_ERROR,
                latency_threshold: None,
            },
            move |batch| {
                exp_out.lock().unwrap().push(batch);
            },
        )
        .with_trigger_pool_sweep(Arc::clone(&soa_pool));

        // Process sealed tiles BEFORE `flush_and_close()` so CPU B's quiet partial tile
        // is captured by the trigger-time quiet-lane sweep (zero manual flushes!).
        while let Some(tile) = soa_pool.try_recv_tile() {
            recorder.on_tile(tile);
        }
        soa_pool.flush_and_close();
        while let Some(tile) = soa_pool.try_recv_tile() {
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();
        let locked = exported_batches.lock().unwrap();
        let batch_sizes: Vec<usize> = locked.iter().map(RecordBatch::num_rows).collect();
        let obs = normalize_column_batches(&locked);
        summarize_migration(
            "Column",
            "Triggered flight recorder (trigger_pool_sweep)",
            batch_sizes,
            stats.total_rows_ingested as usize,
            soa_pool.dropped_events(),
            &obs,
        )
    };

    (
        col_complete,
        col_triggered_no_flush,
        col_triggered_flush_on_move,
        col_triggered_sweep,
    )
}

struct LoneErrorRowProbe {
    t_emit: Arc<Mutex<Option<Instant>>>,
    transport_seen_us: Arc<Mutex<Option<u64>>>,
    arrow: ArrowProcessor<Box<dyn FnMut(RecordBatch) + Send>>,
}

impl Processor<EventSlot<TracingSite>> for LoneErrorRowProbe {
    fn on_batch(&mut self, items: &[EventSlot<TracingSite>], spill_bytes: &[u8]) {
        if !items.is_empty() {
            let mut seen = self.transport_seen_us.lock().unwrap();
            if seen.is_none()
                && let Some(t0) = *self.t_emit.lock().unwrap()
            {
                *seen = Some(t0.elapsed().as_micros() as u64);
            }
        }
        self.arrow.on_batch(items, spill_bytes);
    }

    fn on_flush(&mut self) {
        self.arrow.flush();
    }

    fn on_idle(&mut self) {
        Processor::<EventSlot<TracingSite>>::on_idle(&mut self.arrow);
    }
}

fn run_lone_error_row_case(
    assembly: &'static str,
    max_batch_age: Option<Duration>,
) -> LoneErrorVisibilityResult {
    const PROBE_MS: u64 = 50;

    let (p, r) = pool(Config::fixed(4, 64, 512));
    let layer = TracingLayer::single(p, NoClock, RowPolicy::Authoritative, false);
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let t_emit: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let transport_seen_us: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let arrow_seen_us: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let batches_count = Arc::new(AtomicUsize::new(0));

    let t_emit_arrow = t_emit.clone();
    let arrow_seen_cb = arrow_seen_us.clone();
    let b_cnt = batches_count.clone();
    let known = row_known_keys_standard();
    let arrow = ArrowProcessor::new(
        &known,
        64,
        Box::new(move |b: RecordBatch| {
            b_cnt.fetch_add(b.num_rows(), Ordering::Release);
            let mut seen = arrow_seen_cb.lock().unwrap();
            if seen.is_none()
                && let Some(t0) = *t_emit_arrow.lock().unwrap()
            {
                *seen = Some(t0.elapsed().as_micros() as u64);
            }
        }) as Box<dyn FnMut(RecordBatch) + Send>,
    )
    .with_optional_max_batch_age(max_batch_age);

    let probe = LoneErrorRowProbe {
        t_emit: t_emit.clone(),
        transport_seen_us: transport_seen_us.clone(),
        arrow,
    };
    let drv = DriverHandle::spawn(
        r,
        probe,
        ParkedWake {
            spin_iters: 16,
            max_park: Duration::from_millis(2),
        },
        64,
    );

    // Give driver a moment to settle into idle park before emitting the lone ERROR.
    thread::sleep(Duration::from_millis(5));
    reset_thread_cursor();
    *t_emit.lock().unwrap() = Some(Instant::now());
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::error!(parent: None, status = 503_u64);
    });
    reset_thread_cursor();

    // Poll up to PROBE_MS without calling flush()!
    let deadline = Instant::now() + Duration::from_millis(PROBE_MS);
    while Instant::now() < deadline {
        if arrow_seen_us.lock().unwrap().is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }

    let row_transport_us = *transport_seen_us.lock().unwrap();
    let row_arrow_us = *arrow_seen_us.lock().unwrap();
    let rows_before_flush = batches_count.load(Ordering::Acquire);

    // Now call explicit flush() and confirm total materialized rows is exactly 1.
    let _ = drv.flush();
    let row_after_flush = batches_count.load(Ordering::Acquire) == 1;
    let _ = drv.shutdown();

    LoneErrorVisibilityResult {
        assembly,
        probe_window_ms: PROBE_MS,
        transport_visible_without_flush: row_transport_us.is_some(),
        transport_latency_us: row_transport_us,
        arrow_batch_visible_without_flush: row_arrow_us.is_some(),
        arrow_batch_latency_us: row_arrow_us,
        rows_before_flush,
        visible_after_explicit_flush: row_after_flush,
    }
}

fn run_exercise_4b_lone_error() -> (
    LoneErrorVisibilityResult,
    LoneErrorVisibilityResult,
    LoneErrorVisibilityResult,
    LoneErrorVisibilityResult,
) {
    const PROBE_MS: u64 = 50;

    // --- Row Assembly (default max_batch_age = None) ---
    let lone_error_row = run_lone_error_row_case(
        "Row (DriverHandle + ArrowProcessor[64], max_batch_age=None)",
        None,
    );

    // --- Row Assembly (opt-in max_batch_age = 10ms via on_idle) ---
    let lone_error_row_max_age = run_lone_error_row_case(
        "Row (ArrowProcessor[64] + max_batch_age=10ms)",
        Some(Duration::from_millis(10)),
    );

    // --- Column Assembly ---
    let soa_pool = SoaTilePool::new(2, 8, 8, ColPolicy::Observability);
    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch_col = tracing::Dispatch::new(sub);

    let col_seen_us: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let col_t_emit: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let col_rows = Arc::new(AtomicUsize::new(0));

    let col_seen_cb = col_seen_us.clone();
    let col_t_cb = col_t_emit.clone();
    let col_rows_cb = col_rows.clone();
    let consumer = spawn_arrow_consumer(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        move |b| {
            col_rows_cb.fetch_add(b.num_rows(), Ordering::Release);
            let mut seen = col_seen_cb.lock().unwrap();
            if seen.is_none()
                && let Some(t0) = *col_t_cb.lock().unwrap()
            {
                *seen = Some(t0.elapsed().as_micros() as u64);
            }
        },
    );

    thread::sleep(Duration::from_millis(5));
    reset_thread_state();
    *col_t_emit.lock().unwrap() = Some(Instant::now());
    tracing::dispatcher::with_default(&dispatch_col, || {
        tracing::error!(parent: None, status = 503_u64);
    });
    reset_thread_state();

    let deadline = Instant::now() + Duration::from_millis(PROBE_MS);
    while Instant::now() < deadline {
        if col_seen_us.lock().unwrap().is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }

    let col_before_flush = *col_seen_us.lock().unwrap();
    let col_rows_before_flush = col_rows.load(Ordering::Acquire);

    // Now explicitly flush_all() and wait briefly for consumer visibility.
    soa_pool.flush_all();
    let flush_deadline = Instant::now() + Duration::from_millis(200);
    while col_rows.load(Ordering::Acquire) == 0 && Instant::now() < flush_deadline {
        thread::sleep(Duration::from_millis(1));
    }
    let col_after_flush = col_rows.load(Ordering::Acquire) == 1;
    soa_pool.flush_and_close();
    let _ = consumer.join().unwrap();

    let lone_error_col = LoneErrorVisibilityResult {
        assembly: "Column (SoaTilePool + arrow consumer)",
        probe_window_ms: PROBE_MS,
        transport_visible_without_flush: col_before_flush.is_some(),
        transport_latency_us: col_before_flush,
        arrow_batch_visible_without_flush: col_before_flush.is_some(),
        arrow_batch_latency_us: col_before_flush,
        rows_before_flush: col_rows_before_flush,
        visible_after_explicit_flush: col_after_flush,
    };

    // --- Column Assembly (opt-in SoaFlightRecorder::with_max_tile_age(10ms).spawn()) ---
    let soa_pool_age = SoaTilePool::new(2, 8, 8, ColPolicy::Observability);
    let sub_age = SoaTracingSubscriber::new(Arc::clone(&soa_pool_age), NoClock, false);
    let dispatch_col_age = tracing::Dispatch::new(sub_age);

    let col_age_seen_us: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let col_age_t_emit: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let col_age_rows = Arc::new(AtomicUsize::new(0));

    let col_age_seen_cb = col_age_seen_us.clone();
    let col_age_t_cb = col_age_t_emit.clone();
    let col_age_rows_cb = col_age_rows.clone();
    let consumer_age = SoaFlightRecorder::new(
        Arc::clone(&soa_pool_age),
        ClockCalibration::identity(0),
        SoaFlightRecorderConfig::default(),
        move |b| {
            col_age_rows_cb.fetch_add(b.num_rows(), Ordering::Release);
            let mut seen = col_age_seen_cb.lock().unwrap();
            if seen.is_none()
                && let Some(t0) = *col_age_t_cb.lock().unwrap()
            {
                *seen = Some(t0.elapsed().as_micros() as u64);
            }
        },
    )
    .with_max_tile_age(Duration::from_millis(10))
    .spawn();

    thread::sleep(Duration::from_millis(5));
    reset_thread_state();
    *col_age_t_emit.lock().unwrap() = Some(Instant::now());
    tracing::dispatcher::with_default(&dispatch_col_age, || {
        tracing::error!(parent: None, status = 503_u64);
    });
    reset_thread_state();

    let deadline_age = Instant::now() + Duration::from_millis(PROBE_MS);
    while Instant::now() < deadline_age {
        if col_age_seen_us.lock().unwrap().is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }

    let col_age_before_flush = *col_age_seen_us.lock().unwrap();
    let col_age_rows_before_flush = col_age_rows.load(Ordering::Acquire);

    // Explicit flush + shutdown must not produce a duplicate row.
    soa_pool_age.flush_and_close();
    let _ = consumer_age.join().unwrap();
    let col_age_after_flush = col_age_rows.load(Ordering::Acquire) == 1;

    let lone_error_col_max_age = LoneErrorVisibilityResult {
        assembly: "Column (SoaFlightRecorder + max_tile_age=10ms)",
        probe_window_ms: PROBE_MS,
        transport_visible_without_flush: col_age_before_flush.is_some(),
        transport_latency_us: col_age_before_flush,
        arrow_batch_visible_without_flush: col_age_before_flush.is_some(),
        arrow_batch_latency_us: col_age_before_flush,
        rows_before_flush: col_age_rows_before_flush,
        visible_after_explicit_flush: col_age_after_flush,
    };

    (
        lone_error_row,
        lone_error_row_max_age,
        lone_error_col,
        lone_error_col_max_age,
    )
}

fn run_exercise_4d_headroom_case(
    mode: &'static str,
    write_headroom: Option<usize>,
) -> WriteHeadroomResult {
    const POOL_CAP: usize = 3;
    const PRE_WINDOW: usize = 8;
    const TOTAL: usize = 3 * TILE_ROWS + 1; // 3,073 rows

    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    let soa_pool = SoaTilePool::new(1, POOL_CAP, POOL_CAP, ColPolicy::Observability);
    let cfg = SoaFlightRecorderConfig {
        pre_trigger_tiles: PRE_WINDOW,
        post_trigger_tiles: 2,
        error_level_threshold: LEVEL_ERROR,
        latency_threshold: None,
    };

    let exported_batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let exp_out = exported_batches.clone();
    let mut recorder = SoaFlightRecorder::new(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        cfg,
        move |b| exp_out.lock().unwrap().push(b),
    );
    if let Some(min_headroom) = write_headroom {
        recorder = recorder.with_write_headroom(Arc::clone(&soa_pool), min_headroom);
    }
    let effective_pre_window = recorder.effective_pre_trigger_tiles();

    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);
    reset_thread_state();
    tracing::dispatcher::with_default(&dispatch, || {
        for _group in 0..3 {
            for _ in 0..TILE_ROWS {
                tracing::info!(parent: None, status = 200_u64);
            }
            while let Some(tile) = soa_pool.try_recv_tile() {
                recorder.on_tile(tile);
            }
        }
        tracing::error!(parent: None, status = 503_u64);
    });
    reset_thread_state();
    drop(guard);

    soa_pool.flush_all();
    while let Some(tile) = soa_pool.try_recv_tile() {
        recorder.on_tile(tile);
    }
    let stats = recorder.finish();

    let obs = normalize_column_batches(&exported_batches.lock().unwrap());
    let error_exported = obs
        .iter()
        .any(|o| o.kind == NormalizedKind::Event && o.level == LEVEL_ERROR_U8);
    let exported_rows = obs.len();
    exported_batches.lock().unwrap().clear();
    let recycled_all =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == soa_pool.allocated_tiles();

    WriteHeadroomResult {
        mode,
        configured_pre_window: PRE_WINDOW,
        effective_pre_window,
        pool_cap: POOL_CAP,
        total_emitted: TOTAL,
        total_ingested: stats.total_rows_ingested as usize,
        dropped_events: soa_pool.dropped_events(),
        triggers_fired: stats.triggers_fired,
        headroom_evictions: stats.history_headroom_evictions,
        exported_rows,
        error_exported,
        recycled_all,
    }
}

fn run_exercise_4d_headroom() -> (WriteHeadroomResult, WriteHeadroomResult) {
    let col_headroom_default =
        run_exercise_4d_headroom_case("Default (no write headroom, pre_window=8)", None);
    let col_headroom_protected =
        run_exercise_4d_headroom_case("Opt-in with_write_headroom(pool, 1)", Some(1));
    (col_headroom_default, col_headroom_protected)
}

fn run_forced_gap_on_observations(
    assembly: &'static str,
    full_obs: &[NormalizedObservation],
    span_obs: &[NormalizedObservation],
    expected_seq: &[ExpectedObservation],
) -> ForcedGapResult {
    let baseline = verify_completeness(expected_seq, full_obs, 0);

    // 1. Intentionally drop 1 event in the middle (`seq == 32`).
    let mut dropped_mid = full_obs.to_vec();
    let pos = dropped_mid
        .iter()
        .position(|o| o.fields.get("seq") == Some(&TypedValue::U64(32)))
        .expect("seq=32 present in baseline");
    dropped_mid.remove(pos);
    let missing_middle_report = verify_completeness(expected_seq, &dropped_mid, 0);

    // 2. Intentionally drop the `Open` span event while retaining its child `Event` and `Close`.
    let mut dropped_open = span_obs.to_vec();
    let open_pos = dropped_open
        .iter()
        .position(|o| o.kind == NormalizedKind::Open)
        .expect("Open event present in span workload");
    dropped_open.remove(open_pos);
    let expected_span: Vec<ExpectedObservation> = span_obs
        .iter()
        .map(|o| ExpectedObservation {
            match_key: None,
            kind: o.kind,
            level: o.level,
            fields: o.fields.clone(),
        })
        .collect();
    let missing_open_report = verify_completeness(&expected_span, &dropped_open, 0);

    ForcedGapResult {
        assembly,
        baseline_complete: baseline.complete,
        missing_middle_report,
        missing_open_report,
    }
}

fn run_exercise_4c_forced_gap() -> (ForcedGapResult, ForcedGapResult) {
    const N: usize = 64;
    let expected_seq = make_seq_expected(N, &[("status", TypedValue::U64(200))]);
    let known = row_known_keys_standard();

    // --- Row Assembly ---
    let (p1, mut r1) = pool(Config::fixed(4, 64, 512));
    let l1 = TracingLayer::single(p1, NoClock, RowPolicy::Authoritative, false);
    let d1 = tracing::Dispatch::new(tracing_subscriber::registry().with(l1));
    reset_thread_cursor();
    tracing::dispatcher::with_default(&d1, || {
        for i in 0..N {
            tracing::info!(parent: None, seq = i as u64, status = 200_u64);
        }
    });
    reset_thread_cursor();
    let b1: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b1_out = b1.clone();
    let mut a1 = ArrowProcessor::new(&known, 64, move |b| b1_out.lock().unwrap().push(b));
    drain_row_reader_to_end(&mut r1, &mut a1, 64);
    let row_seq_obs = normalize_row_batches(&b1.lock().unwrap(), a1.extra_keys());

    let (p2, mut r2) = pool(Config::fixed(4, 64, 512));
    let l2 = TracingLayer::single(p2, NoClock, RowPolicy::Authoritative, false);
    let d2 = tracing::Dispatch::new(tracing_subscriber::registry().with(l2));
    reset_thread_cursor();
    tracing::dispatcher::with_default(&d2, || {
        let sp = tracing::info_span!(parent: None, "request", route = "/gap");
        tracing::error!(parent: &sp, status = 503_u64);
    });
    reset_thread_cursor();
    let b2: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b2_out = b2.clone();
    let mut a2 = ArrowProcessor::new(&known, 64, move |b| b2_out.lock().unwrap().push(b));
    drain_row_reader_to_end(&mut r2, &mut a2, 64);
    let row_span_obs = normalize_row_batches(&b2.lock().unwrap(), a2.extra_keys());

    let forced_gap_row =
        run_forced_gap_on_observations("Row", &row_seq_obs, &row_span_obs, &expected_seq);

    // --- Column Assembly ---
    let cp1 = SoaTilePool::new(1, 4, 4, ColPolicy::Authoritative);
    let cd1 = tracing::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&cp1), NoClock, false));
    reset_thread_state();
    tracing::dispatcher::with_default(&cd1, || {
        for i in 0..N {
            tracing::info!(parent: None, seq = i as u64, status = 200_u64);
        }
    });
    reset_thread_state();
    cp1.flush_and_close();
    let mut conv1 = SoaTileArrowConverter::new(Arc::clone(&cp1), ClockCalibration::identity(0));
    let mut cb1 = Vec::new();
    while let Some(t) = cp1.recv_tile() {
        cb1.push(conv1.seal_to_record_batch(t));
    }
    let col_seq_obs = normalize_column_batches(&cb1);

    let cp2 = SoaTilePool::new(1, 4, 4, ColPolicy::Authoritative);
    let cd2 = tracing::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&cp2), NoClock, false));
    reset_thread_state();
    tracing::dispatcher::with_default(&cd2, || {
        let sp = tracing::info_span!(parent: None, "request", route = "/gap");
        tracing::error!(parent: &sp, status = 503_u64);
    });
    reset_thread_state();
    cp2.flush_and_close();
    let mut conv2 = SoaTileArrowConverter::new(Arc::clone(&cp2), ClockCalibration::identity(0));
    let mut cb2 = Vec::new();
    while let Some(t) = cp2.recv_tile() {
        cb2.push(conv2.seal_to_record_batch(t));
    }
    let col_span_obs = normalize_column_batches(&cb2);

    let forced_gap_col =
        run_forced_gap_on_observations("Column", &col_seq_obs, &col_span_obs, &expected_seq);

    (forced_gap_row, forced_gap_col)
}

pub fn run_exercise_4() -> Exercise4Report {
    let guard = AffinityGuard::capture();
    let (cpu_a, cpu_b) = select_two_distinct_mod2_cpus(guard.available_cpus());
    drop(guard);

    let (row_complete, row_triggered) = run_exercise_4a_row(cpu_a, cpu_b);
    let (
        col_complete,
        col_triggered_no_flush,
        col_triggered_flush_on_move,
        col_triggered_sweep,
    ) = run_exercise_4a_col(cpu_a, cpu_b);
    let (
        lone_error_row,
        lone_error_row_max_age,
        lone_error_col,
        lone_error_col_max_age,
    ) = run_exercise_4b_lone_error();
    let (col_headroom_default, col_headroom_protected) = run_exercise_4d_headroom();
    let (forced_gap_row, forced_gap_col) = run_exercise_4c_forced_gap();

    Exercise4Report {
        cpu_a,
        cpu_b,
        row_complete,
        row_triggered,
        col_complete,
        col_triggered_no_flush,
        col_triggered_flush_on_move,
        col_triggered_sweep,
        lone_error_row,
        lone_error_row_max_age,
        lone_error_col,
        lone_error_col_max_age,
        col_headroom_default,
        col_headroom_protected,
        forced_gap_row,
        forced_gap_col,
    }
}

/// Complete suite report combining all four exercises.
#[derive(Clone, Debug)]
pub struct FullScorecard {
    pub ex1: Exercise1Report,
    pub ex2: Exercise2Report,
    pub ex3: Exercise3Report,
    pub ex4: Exercise4Report,
}

pub fn run_all_exercises() -> FullScorecard {
    FullScorecard {
        ex1: run_exercise_1(),
        ex2: run_exercise_2(),
        ex3: run_exercise_3(),
        ex4: run_exercise_4(),
    }
}
