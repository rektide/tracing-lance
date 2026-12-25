//! The five shared adversarial recording exercises from
//! `design/architecture/crossroads0.gpt63a.md#the-next-comparison-i-would-run`,
//! `design/architecture/quiet-lane0.gpt63a.md`, and
//! `design/architecture/toolkit-review0.gpt63a.md`, executed identically against
//! both the Row (`crates/{lease,event,capture,arrow,driver,flight-recorder}`)
//! and Column (`crates/{column,flight-recorder,topology,cpu-hint}`) graduated
//! workspace assemblies.

use crate::{
    AffinityGuard,
    model::{
        CompletenessReport, DecodeError, ExpectedLink, ExpectedObservation, NormalizedKind,
        NormalizedObservation, SymbolicExpected, TypedValue, count_broken_parent_links,
        normalize_column_batches, normalize_row_batches, try_normalize_row_batches,
        verify_completeness, verify_symbolic_completeness,
    },
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt64Array,
    builder::{ListBuilder, StringBuilder, StructBuilder, UInt8Builder, UInt16Builder},
    types::UInt16Type,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use std::{
    collections::HashSet,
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
    DeliveryPolicy as RowPolicy, RingweaveSubscriber, TracingLayer, TracingSite,
    reset_thread_cursor,
};
use trace_column::{
    CapacityMode, DeliveryPolicy as ColPolicy, SoaTileArrowConverter, SoaTilePool,
    SoaTracingSubscriber, TILE_ROWS, headroom_batch_tap, reset_thread_state, spawn_arrow_consumer,
};
use trace_cpu_hint::current_cpu_id;
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{ClockCalibration, EventSlot, NoClock};
use trace_flight_recorder::{
    ColumnFlightRecorder, ColumnFlightRecorderConfig, LEVEL_ERROR, RetentionBudget,
    RowFlightRecorder, RowFlightRecorderConfig, TriggerPolicy,
};
use trace_lease::{
    Config, FanOut, MAX_POOL_BLOCKS, Processor, TapStatsSnapshot, non_blocking_tap, pool,
};
use tracing_subscriber::prelude::*;

const LEVEL_INFO_U8: u8 = 2;
const LEVEL_ERROR_U8: u8 = 4;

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
            let mut fields = Vec::with_capacity(1 + extra_fields.len());
            fields.push(("seq".to_owned(), TypedValue::U64(i as u64)));
            for (k, v) in extra_fields {
                fields.push(((*k).to_owned(), v.clone()));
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
    drop(arrow_stop);
    let obs_stop = normalize_row_batches(&batches_stop.lock().unwrap());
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
    drop(arrow_done);
    let ev_drops = drops_ev.total_dropped();
    let obs_ev = normalize_row_batches(&batches_ev.lock().unwrap());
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
    /// Structural proof that the emitter could not finish before the synchronous `FanOut` stall ended.
    pub producer_finished_after_stall: bool,
    pub worst_emitter_delay_ms: f64,
    /// Design inference corroborated by `free_blocks_while_array_held == total_blocks`
    /// while the barrier-gated optional thread actively holds cloned `ArrayRef`s.
    pub pinned_pool_bytes_by_array_ref: usize,
    pub optional_lease_held_at_sample: bool,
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
    /// Structural proof of whether the emitter finished before (`false`) or after (`true`)
    /// the optional consumer released its pinned `ArrayRef`s.
    pub producer_finished_after_release: bool,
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
    /// Design inference corroborated by `free_blocks_while_stalled == total_blocks`
    /// while the barrier-gated optional tap worker actively holds its batch slice.
    pub pinned_pool_bytes: usize,
    pub optional_lease_held_at_sample: bool,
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
    /// Design inference corroborated by `free_blocks_while_stalled == total_blocks`
    /// while the barrier-gated optional worker actively holds `BatchTapLease`.
    pub pinned_pool_bytes: usize,
    pub optional_lease_held_at_sample: bool,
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
    /// Whether the producer performed a cooperative 20 ms yield at tile boundaries.
    pub paced_yield: bool,
    pub pool_tiles: usize,
    pub tap_capacity: usize,
    pub min_write_headroom: usize,
    pub stall_ms: u64,
    pub total_emitted: usize,
    pub total_batches: usize,
    pub required_rows_during_stall: usize,
    pub worst_emitter_delay_ms: f64,
    pub dropped_events: u64,
    /// Barrier-verified proof that the optional worker actively held `BatchTapLease`
    /// at the exact instant pool availability was sampled.
    pub optional_lease_held_at_sample: bool,
    pub available_write_tiles_while_held: usize,
    pub in_flight_tiles_while_held: usize,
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
    pub col_tap2_obs_paced: ColHeadroomBatchTapResult,
    pub col_tap2_obs_unpaced: ColHeadroomBatchTapResult,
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
    stall_completed: Arc<AtomicBool>,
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
            self.stall_completed.store(true, Ordering::Release);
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
    let b_out = batches.clone();
    let known = row_known_keys_standard();

    let required_ack = Arc::new(AtomicUsize::new(0));
    let progress_during_stall = Arc::new(AtomicUsize::new(0));
    let stall_completed = Arc::new(AtomicBool::new(false));

    // Dedicated optional ArrayRef holder thread synchronized via explicit Barriers so
    // `p.free_blocks()` is sampled while the optional thread is provably holding live `ArrayRef`s.
    let (ref_tx, ref_rx) = std::sync::mpsc::channel::<ArrayRef>();
    let sample_barrier = Arc::new(Barrier::new(2));
    let release_barrier = Arc::new(Barrier::new(2));
    let opt_holding = Arc::new(AtomicBool::new(false));
    let sb_opt = sample_barrier.clone();
    let rb_opt = release_barrier.clone();
    let hold_opt = opt_holding.clone();
    let ref_holder = thread::spawn(move || {
        let mut held = Vec::new();
        if let Ok(first) = ref_rx.recv() {
            held.push(first);
            while let Ok(more) = ref_rx.try_recv() {
                held.push(more);
            }
        }
        if !held.is_empty() {
            hold_opt.store(true, Ordering::Release);
        }
        sb_opt.wait();
        rb_opt.wait();
        hold_opt.store(false, Ordering::Release);
        drop(held);
    });

    let arrow = ArrowProcessor::new(&known, 64, move |b| {
        let _ = ref_tx.send(b.column(0).clone());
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
            stall_completed: stall_completed.clone(),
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
    let producer_finished_after_stall = stall_completed.load(Ordering::Acquire);

    let fanout_done = drv.shutdown();
    drop(fanout_done);

    // Synchronize at barrier: optional thread is provably holding cloned ArrayRefs right now.
    sample_barrier.wait();
    let optional_lease_held_at_sample = opt_holding.load(Ordering::Acquire);
    let free_while_held = p.free_blocks();
    let total_blocks = p.allocated_blocks();
    release_barrier.wait();
    ref_holder.join().unwrap();

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = normalize_row_batches(&batches.lock().unwrap());
    let completeness = verify_completeness(&expected, &obs, drops.total_dropped());

    RowSlowOptionalResult {
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        required_rows_during_stall: progress_during_stall.load(Ordering::Acquire),
        producer_finished_after_stall,
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        pinned_pool_bytes_by_array_ref: 0,
        optional_lease_held_at_sample,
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
    let released = Arc::new(AtomicBool::new(false));

    let (opt_tx, opt_rx) = std::sync::mpsc::channel::<ArrayRef>();

    // Optional consumer thread pins `hold_tiles` cloned `ArrayRef`s for 50 ms
    // independently of the required consumer loop.
    let pool_for_opt = Arc::clone(&soa_pool);
    let req_for_opt = required_rows.clone();
    let prog_for_opt = progress_during_hold.clone();
    let peak_for_opt = peak_in_flight.clone();
    let log_for_opt = logical_bytes.clone();
    let rel_for_opt = released.clone();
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
        rel_for_opt.store(true, Ordering::Release);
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
    let producer_finished_after_release = released.load(Ordering::Acquire);

    soa_pool.flush_and_close();
    let _ = consumer.join().unwrap();
    opt_thread.join().unwrap();
    drop(guard);

    let drops = soa_pool.dropped_events();
    let alloc_tiles = soa_pool.allocated_tiles();
    let per_tile_bytes = soa_pool.allocated_memory_bytes() / alloc_tiles.max(1);
    let recycled_all_after_release =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == alloc_tiles;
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
        pool_tiles: alloc_tiles,
        optional_pinned_tiles: hold_tiles,
        peak_in_flight_tiles: pinned,
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        logical_array_bytes: logical_bytes.load(Ordering::Relaxed),
        pinned_tile_bytes: hold_tiles * per_tile_bytes,
        required_rows_during_hold: progress_during_hold.load(Ordering::Acquire),
        producer_finished_after_release,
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
    let released = Arc::new(AtomicBool::new(false));

    let (opt_tx, opt_rx) = std::sync::mpsc::channel::<ArrayRef>();
    let (pinned_tx, pinned_rx) = std::sync::mpsc::channel::<()>();
    let release_barrier = Arc::new(Barrier::new(2));

    let pool_for_opt = Arc::clone(&soa_pool);
    let req_for_opt = required_rows.clone();
    let prog_for_opt = progress_during_hold.clone();
    let peak_for_opt = peak_in_flight.clone();
    let log_for_opt = logical_bytes.clone();
    let rel_for_opt = released.clone();
    let rb_opt = release_barrier.clone();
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
        // Hold all 4 ArrayRefs until the barrier confirms Phase 2 was emitted and decoded.
        rb_opt.wait();
        let after = req_for_opt.load(Ordering::Acquire);
        prog_for_opt.store(after.saturating_sub(before), Ordering::Release);
        rel_for_opt.store(true, Ordering::Release);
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
        // while all 4 tiles remain actively pinned.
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
    let producer_finished_after_release = released.load(Ordering::Acquire);

    // Wait for required consumer to finish decoding all Phase 2 rows BEFORE releasing pinned ArrayRefs.
    soa_pool.flush_all();
    while required_rows.load(Ordering::Acquire) < TOTAL {
        thread::yield_now();
    }
    release_barrier.wait();

    opt_thread.join().unwrap();
    soa_pool.flush_and_close();
    let _ = consumer.join().unwrap();
    drop(guard);

    let drops = soa_pool.dropped_events();
    let alloc_tiles = soa_pool.allocated_tiles();
    let per_tile_bytes = soa_pool.allocated_memory_bytes() / alloc_tiles.max(1);
    let recycled_all_after_release =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == alloc_tiles;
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
        pool_tiles: alloc_tiles,
        optional_pinned_tiles: HOLD_TILES,
        peak_in_flight_tiles: pinned,
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        logical_array_bytes: logical_bytes.load(Ordering::Relaxed),
        pinned_tile_bytes: HOLD_TILES * per_tile_bytes,
        required_rows_during_hold: progress_during_hold.load(Ordering::Acquire),
        producer_finished_after_release,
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
    sample_barrier: Arc<Barrier>,
    release_barrier: Arc<Barrier>,
    opt_holding: Arc<AtomicBool>,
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

            // Hold this borrowed tap slice across the barrier so the caller can
            // deterministically sample `pool.free_blocks()` and required progress
            // while our lease is provably still active (immune to host-load timing races).
            self.opt_holding.store(true, Ordering::Release);
            self.sample_barrier.wait();
            let after = self.required_ack.load(Ordering::Acquire);
            self.required_progress_during_stall
                .store(after.saturating_sub(before), Ordering::Release);
            self.release_barrier.wait();
            self.opt_holding.store(false, Ordering::Release);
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
    let sample_barrier = Arc::new(Barrier::new(2));
    let release_barrier = Arc::new(Barrier::new(2));
    let opt_holding = Arc::new(AtomicBool::new(false));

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
        sample_barrier: sample_barrier.clone(),
        release_barrier: release_barrier.clone(),
        opt_holding: opt_holding.clone(),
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
    // Barrier-synchronized sample: optional worker is provably still inside `on_batch` holding its lease!
    sample_barrier.wait();
    let optional_lease_held_at_sample = opt_holding.load(Ordering::Acquire);
    let free_while_stalled = p.free_blocks();
    let total_blocks = p.allocated_blocks();
    release_barrier.wait();

    let req_done = tap_done.into_inner();
    drop(req_done);
    let opt_done = opt_handle.join();
    let stats_snap = tap_stats.snapshot();

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = normalize_row_batches(&batches.lock().unwrap());
    let req_drops = drops.total_dropped();
    let completeness = verify_completeness(&expected, &obs, req_drops);

    RowNonBlockingTapResult {
        stall_ms: STALL_MS,
        tap_capacity: TAP_CAP,
        total_emitted: TOTAL,
        required_rows_during_stall: progress_during_stall.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        pinned_pool_bytes: 0,
        optional_lease_held_at_sample,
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
    let sample_barrier = Arc::new(Barrier::new(2));
    let release_barrier = Arc::new(Barrier::new(2));
    let opt_holding = Arc::new(AtomicBool::new(false));

    let (tap_tx, tap_rx) = batch_tap(TAP_CAP);
    let tap_stats = tap_tx.stats();

    let req_b_opt = required_batches.clone();
    let req_r_opt = required_rows.clone();
    let prog_b_opt = progress_batches.clone();
    let prog_r_opt = progress_rows.clone();
    let opt_b_bg = opt_batches.clone();
    let opt_r_bg = opt_rows.clone();
    let sb_opt = sample_barrier.clone();
    let rb_opt = release_barrier.clone();
    let hold_opt = opt_holding.clone();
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

            // Keep `lease: BatchTapLease` actively alive across the sampling barrier
            // and sample required progress at the barrier (immune to host-load timing races).
            hold_opt.store(true, Ordering::Release);
            sb_opt.wait();
            let after_b = req_b_opt.load(Ordering::Acquire);
            let after_r = req_r_opt.load(Ordering::Acquire);
            prog_b_opt.store(after_b.saturating_sub(before_b), Ordering::Release);
            prog_r_opt.store(after_r.saturating_sub(before_r), Ordering::Release);
            rb_opt.wait();
            hold_opt.store(false, Ordering::Release);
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
    let total_batches = arrow_done.total_batches();
    // Barrier-synchronized sample: optional worker is provably holding `BatchTapLease` right now!
    sample_barrier.wait();
    let optional_lease_held_at_sample = opt_holding.load(Ordering::Acquire);
    let free_while_stalled = p.free_blocks();
    let total_blocks = p.allocated_blocks();
    release_barrier.wait();

    // Drop ArrowProcessor to close tap_tx before joining the optional worker thread.
    drop(arrow_done);
    let _ = opt_handle.join();
    let stats_snap = tap_stats.snapshot();

    let extra_fields = [
        ("latency_us", TypedValue::U64(10)),
        ("route", TypedValue::Str("/checkout".to_owned())),
    ];
    let expected = make_seq_expected(TOTAL, &extra_fields);
    let obs = normalize_row_batches(&batches.lock().unwrap());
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
        optional_lease_held_at_sample,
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
    paced_yield: bool,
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
    let sample_barrier = Arc::new(Barrier::new(2));
    let release_barrier = Arc::new(Barrier::new(2));
    let opt_holding = Arc::new(AtomicBool::new(false));

    // Deliberately set tap capacity == full pool size (4) so ONLY `min_write_headroom = 2`
    // prevents the stalled optional consumer from pinning all 4 tiles.
    let (tap_tx, tap_rx) = batch_tap(TAP_CAP);
    let tap_stats = tap_tx.stats();

    let req_for_opt = required_rows.clone();
    let prog_for_opt = progress_during_stall.clone();
    let opt_b_bg = opt_batches.clone();
    let opt_r_bg = opt_rows.clone();
    let sb_opt = sample_barrier.clone();
    let rb_opt = release_barrier.clone();
    let hold_opt = opt_holding.clone();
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

            // Keep `lease: BatchTapLease` actively alive across the sampling barrier
            // so `soa_pool.available_write_tiles()`, `in_flight_batches()`, and required
            // progress are sampled live while the optional lease is provably held.
            hold_opt.store(true, Ordering::Release);
            sb_opt.wait();
            let after = req_for_opt.load(Ordering::Acquire);
            prog_for_opt.store(after.saturating_sub(before), Ordering::Release);
            rb_opt.wait();
            hold_opt.store(false, Ordering::Release);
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
                if paced_yield && r == 0 && policy == ColPolicy::Observability {
                    // Explicit cooperative pacing control (< stall duration): yields briefly at
                    // tile boundaries when the required consumer is still decoding the prior tile.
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

    // Barrier-synchronized sample: optional worker is provably STILL holding its `BatchTapLease`!
    sample_barrier.wait();
    let optional_lease_held_at_sample = opt_holding.load(Ordering::Acquire);
    let available_write_tiles_while_held = soa_pool.available_write_tiles();
    let in_flight_tiles_while_held = soa_pool.in_flight_batches();
    release_barrier.wait();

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
        paced_yield,
        pool_tiles: POOL_TILES,
        tap_capacity: TAP_CAP,
        min_write_headroom: MIN_WRITE_HEADROOM,
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        total_batches: consumer_stats.total_batches,
        required_rows_during_stall: progress_during_stall.load(Ordering::Acquire),
        worst_emitter_delay_ms: worst_delay.as_secs_f64() * 1000.0,
        dropped_events: drops,
        optional_lease_held_at_sample,
        available_write_tiles_while_held,
        in_flight_tiles_while_held,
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
        "Column Capped(4) + headroom_batch_tap(2) [Authoritative]",
        ColPolicy::Authoritative,
        false,
    );
    let col_tap2_obs_paced = run_col_headroom_batch_tap(
        "Column Capped(4) + headroom_batch_tap(2) [Observability, paced 20ms yield]",
        ColPolicy::Observability,
        true,
    );
    let col_tap2_obs_unpaced = run_col_headroom_batch_tap(
        "Column Capped(4) + headroom_batch_tap(2) [Observability, unpaced tight loop]",
        ColPolicy::Observability,
        false,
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
        col_tap2_obs_paced,
        col_tap2_obs_unpaced,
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
    /// Structural proof that the producer waited for the stalled consumer to start reading.
    pub producer_waited_for_consumer: bool,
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
    pub observed_fields: Vec<(String, TypedValue)>,
    /// Confirms the typed `UInt64` `status` column stayed NULL when a negative
    /// `i64` was preserved losslessly in `extra`.
    pub typed_status_col_null: Option<bool>,
    pub completeness: CompletenessReport,
}

impl ValueFidelityResult {
    pub fn field(&self, name: &str) -> Option<&TypedValue> {
        self.observed_fields
            .iter()
            .rev()
            .find_map(|(k, v)| (k == name).then_some(v))
    }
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
    let consumer_started = Arc::new(AtomicBool::new(false));
    let started_bg = consumer_started.clone();

    let consumer = thread::spawn(move || {
        // Deliberately stall the required consumer for 30 ms before reading anything.
        thread::sleep(Duration::from_millis(STALL_MS));
        started_bg.store(true, Ordering::Release);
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
    let producer_waited_for_consumer = consumer_started.load(Ordering::Acquire);
    done_producing.store(true, Ordering::Release);

    let arrow = consumer.join().unwrap();
    drop(arrow);
    let drop_count = drops.total_dropped();
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str("/orders".to_owned()))]);
    let obs = normalize_row_batches(&batches.lock().unwrap());
    let completeness = verify_completeness(&expected, &obs, drop_count);

    CappedBackpressureResult {
        assembly: "Row (4x64 fixed)",
        stall_ms: STALL_MS,
        total_emitted: TOTAL,
        producer_elapsed_ms: elapsed.as_secs_f64() * 1000.0,
        producer_waited_for_consumer,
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
    let consumer_started = Arc::new(AtomicBool::new(false));
    let started_bg = consumer_started.clone();
    let consumer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(STALL_MS));
        started_bg.store(true, Ordering::Release);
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
    let producer_waited_for_consumer = consumer_started.load(Ordering::Acquire);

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
        producer_waited_for_consumer,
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
    drop(arrow);
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str(route_val.to_owned()))]);
    let obs = normalize_row_batches(&batches.lock().unwrap());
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
    drop(arrow_w1);
    let expected = make_seq_expected(TOTAL, &[("route", TypedValue::Str(route_val.to_owned()))]);
    let obs_w1 = normalize_row_batches(&batches_w1.lock().unwrap());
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
    drop(arrow_w2);
    let obs_w2 = normalize_row_batches(&batches_w2.lock().unwrap());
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
    vec![ExpectedObservation {
        match_key: None,
        kind: NormalizedKind::Event,
        level: LEVEL_INFO_U8,
        fields: vec![
            ("status".to_owned(), TypedValue::I64(-3)),
            ("latency_us".to_owned(), TypedValue::U64(42)),
            ("ok".to_owned(), TypedValue::Bool(true)),
            ("custom_neg".to_owned(), TypedValue::I64(-99)),
            ("pos".to_owned(), TypedValue::I64(3)),
            ("cnt".to_owned(), TypedValue::U64(3)),
            ("route".to_owned(), TypedValue::Str("/checkout".to_owned())),
        ],
    }]
}

fn emit_fidelity_event() {
    tracing::info!(
        parent: None,
        status = -3_i64,
        latency_us = 42_u64,
        ok = true,
        custom_neg = -99_i64,
        pos = 3_i64,
        cnt = 3_u64,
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
    drop(arrow);
    drop(dispatch);

    let locked_batches = batches.lock().unwrap();
    let typed_status_col_null = locked_batches
        .first()
        .and_then(|b| b.column_by_name("status"))
        .map(|col| col.is_null(0));
    let obs = normalize_row_batches(&locked_batches);
    let observed_fields = obs.first().map(|o| o.fields.clone()).unwrap_or_default();
    let completeness = verify_completeness(&fidelity_expected(), &obs, drops.total_dropped());

    ValueFidelityResult {
        assembly: label,
        observed_fields,
        typed_status_col_null,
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
    pub quiet_sweep_tiles: u64,
    pub resolved_late_parent_units: u64,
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

/// Result for Astra's combined 3-tile headroom control (`toolkit-review0` §2):
/// `Capped(3)`, `pre_window = 8`, `post = 0`, `headroom = 1` on BOTH recorder and tap.
#[derive(Clone, Debug)]
pub struct CombinedHeadroomCaseResult {
    pub mode: &'static str,
    pub tap_leases_held_before_second_error: usize,
    pub in_flight_tiles_before_second_error: usize,
    pub available_write_tiles_before_second_error: usize,
    pub triggers_fired: u64,
    pub dropped_events: u64,
    pub headroom_evictions: u64,
    pub required_errors_received: usize,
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
    pub col_triggered_sweep_process_before_close: QuietLaneMigrationResult,
    pub col_triggered_sweep_close_first: QuietLaneMigrationResult,
    pub col_triggered_sweep_rotate_zero_age_first: QuietLaneMigrationResult,
    pub lone_error_row: LoneErrorVisibilityResult,
    pub lone_error_row_max_age: LoneErrorVisibilityResult,
    pub lone_error_col: LoneErrorVisibilityResult,
    pub lone_error_col_max_age: LoneErrorVisibilityResult,
    pub col_headroom_unprotected: WriteHeadroomResult,
    pub col_headroom_default_protected: WriteHeadroomResult,
    pub col_combined_headroom_nothing: CombinedHeadroomCaseResult,
    pub col_combined_headroom_first_lease: CombinedHeadroomCaseResult,
    pub col_combined_headroom_cloned_column: CombinedHeadroomCaseResult,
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

#[allow(clippy::too_many_arguments)]
fn summarize_migration(
    assembly: &'static str,
    mode: &'static str,
    batch_row_sizes: Vec<usize>,
    total_ingested: usize,
    drops: u64,
    quiet_sweep_tiles: u64,
    resolved_late_parent_units: u64,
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
        quiet_sweep_tiles,
        resolved_late_parent_units,
        has_open: !open_stamps.is_empty(),
        has_error: !error_obs.is_empty(),
        has_close,
        error_parent_found,
        broken_parent_links,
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
    drop(arrow_full);
    let locked_full = batches_full.lock().unwrap();
    let sizes_full: Vec<usize> = locked_full.iter().map(RecordBatch::num_rows).collect();
    let obs_full = normalize_row_batches(&locked_full);
    let row_complete = summarize_migration(
        "Row",
        "Complete recording",
        sizes_full,
        obs_full.len(),
        drops_full.total_dropped(),
        0,
        0,
        &obs_full,
    );

    // 2. Triggered flight recorder on Row assembly (graduated RowFlightRecorder, pre=8, post=2, 1024-row blocks)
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
    let b_trig_out = batches_trig.clone();
    let mut rec = RowFlightRecorder::new(
        RowFlightRecorderConfig::default()
            .with_block_capacity(TILE_ROWS)
            .with_policy(TriggerPolicy::new(LEVEL_ERROR, None))
            .with_budget(RetentionBudget::default().with_window(8, 2)),
        &known,
        TILE_ROWS,
        move |b| {
            b_trig_out.lock().unwrap().push(b);
        },
    );
    drain_row_reader_to_end(&mut r_trig, &mut rec, 64);
    let stats_trig = rec.finish();
    let locked_trig = batches_trig.lock().unwrap();
    let batch_sizes: Vec<usize> = locked_trig.iter().map(RecordBatch::num_rows).collect();
    let obs_trig = normalize_row_batches(&locked_trig);
    let row_triggered = summarize_migration(
        "Row",
        "Triggered flight recorder (RowFlightRecorder)",
        batch_sizes,
        stats_trig.total_rows_ingested as usize,
        drops_trig.total_dropped(),
        0,
        stats_trig.resolved_late_parent_units,
        &obs_trig,
    );

    (row_complete, row_triggered)
}

#[derive(Clone, Copy, Debug)]
enum SweepPublicationOrder {
    ProcessBeforeClose,
    CloseFirst,
    RotateZeroAgeFirst,
}

fn run_exercise_4a_col(
    cpu_a: usize,
    cpu_b: usize,
) -> (
    QuietLaneMigrationResult,
    QuietLaneMigrationResult,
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
        0,
        0,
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
        let mut recorder = ColumnFlightRecorder::new(
            Arc::clone(&soa_pool),
            ClockCalibration::identity(0),
            ColumnFlightRecorderConfig::new(
                TriggerPolicy::new(LEVEL_ERROR, None),
                RetentionBudget::default().with_window(8, 2),
            ),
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
            stats.quiet_sweep_tiles,
            stats.resolved_late_parent_units,
            &obs,
        )
    };

    let col_triggered_no_flush =
        run_col_triggered(false, "Triggered flight recorder (ordinary rotation)");
    let col_triggered_flush_on_move =
        run_col_triggered(true, "Triggered flight recorder (flush on move control)");

    // 3. Opt-in `with_pool_trigger_sweep()` across ALL 3 publication-order controls
    //    (`toolkit-review0` §4): `process_before_close`, `close_first`, `rotate_zero_age_first`.
    let run_col_sweep_order = |order: SweepPublicationOrder, mode_label: &'static str| {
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
        let mut recorder = ColumnFlightRecorder::new(
            Arc::clone(&soa_pool),
            ClockCalibration::identity(0),
            ColumnFlightRecorderConfig::new(
                TriggerPolicy::new(LEVEL_ERROR, None),
                RetentionBudget::default().with_window(8, 2),
            ),
            move |batch| {
                exp_out.lock().unwrap().push(batch);
            },
        )
        .with_pool_trigger_sweep();

        match order {
            SweepPublicationOrder::ProcessBeforeClose => {
                while let Some(tile) = soa_pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
                soa_pool.flush_and_close();
                while let Some(tile) = soa_pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
            SweepPublicationOrder::CloseFirst => {
                soa_pool.flush_and_close();
                while let Some(tile) = soa_pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
            SweepPublicationOrder::RotateZeroAgeFirst => {
                soa_pool.rotate_aged_tiles(Duration::ZERO);
                while let Some(tile) = soa_pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
                soa_pool.flush_and_close();
                while let Some(tile) = soa_pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
        }
        let stats = recorder.finish();
        let locked = exported_batches.lock().unwrap();
        let batch_sizes: Vec<usize> = locked.iter().map(RecordBatch::num_rows).collect();
        let obs = normalize_column_batches(&locked);
        summarize_migration(
            "Column",
            mode_label,
            batch_sizes,
            stats.total_rows_ingested as usize,
            soa_pool.dropped_events(),
            stats.quiet_sweep_tiles,
            stats.resolved_late_parent_units,
            &obs,
        )
    };

    let col_triggered_sweep_process_before_close = run_col_sweep_order(
        SweepPublicationOrder::ProcessBeforeClose,
        "Triggered flight recorder (sweep: process_before_close)",
    );
    let col_triggered_sweep_close_first = run_col_sweep_order(
        SweepPublicationOrder::CloseFirst,
        "Triggered flight recorder (sweep: close_first)",
    );
    let col_triggered_sweep_rotate_zero_age_first = run_col_sweep_order(
        SweepPublicationOrder::RotateZeroAgeFirst,
        "Triggered flight recorder (sweep: rotate_zero_age_first)",
    );

    (
        col_complete,
        col_triggered_no_flush,
        col_triggered_flush_on_move,
        col_triggered_sweep_process_before_close,
        col_triggered_sweep_close_first,
        col_triggered_sweep_rotate_zero_age_first,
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
    let probe_ms: u64 = if max_batch_age.is_some() { 250 } else { 50 };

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

    // Poll up to probe_ms without calling flush()!
    let deadline = Instant::now() + Duration::from_millis(probe_ms);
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
        probe_window_ms: probe_ms,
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

    // --- Column Assembly (opt-in ColumnFlightRecorder::with_max_tile_age(10ms).spawn()) ---
    const MAX_AGE_WATCHDOG_MS: u64 = 250;
    let soa_pool_age = SoaTilePool::new(2, 8, 8, ColPolicy::Observability);
    let sub_age = SoaTracingSubscriber::new(Arc::clone(&soa_pool_age), NoClock, false);
    let dispatch_col_age = tracing::Dispatch::new(sub_age);

    let col_age_seen_us: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
    let col_age_t_emit: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
    let col_age_rows = Arc::new(AtomicUsize::new(0));

    let col_age_seen_cb = col_age_seen_us.clone();
    let col_age_t_cb = col_age_t_emit.clone();
    let col_age_rows_cb = col_age_rows.clone();
    let consumer_age = ColumnFlightRecorder::new(
        Arc::clone(&soa_pool_age),
        ClockCalibration::identity(0),
        ColumnFlightRecorderConfig::default(),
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

    let deadline_age = Instant::now() + Duration::from_millis(MAX_AGE_WATCHDOG_MS);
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
        assembly: "Column (ColumnFlightRecorder + max_tile_age=10ms)",
        probe_window_ms: MAX_AGE_WATCHDOG_MS,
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
    let cfg = ColumnFlightRecorderConfig::new(
        TriggerPolicy::new(LEVEL_ERROR, None),
        RetentionBudget::default().with_window(PRE_WINDOW, 2),
    );

    let exported_batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let exp_out = exported_batches.clone();
    let mut recorder = ColumnFlightRecorder::new(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        cfg,
        move |b| exp_out.lock().unwrap().push(b),
    );
    if let Some(min_headroom) = write_headroom {
        recorder = recorder.with_pool_write_headroom(min_headroom);
    }
    let effective_pre_window = recorder.effective_pre_trigger_units();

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
    // Per I2, `ColumnFlightRecorder::new` defaults capped pools to `min_write_headroom = 1`.
    // Explicitly pass `with_pool_write_headroom(0)` for the unprotected starvation control
    // alongside the default protected recorder (`None`).
    let col_headroom_unprotected = run_exercise_4d_headroom_case(
        "Explicit with_pool_write_headroom(0) (unprotected control, pre_window=8)",
        Some(0),
    );
    let col_headroom_default_protected = run_exercise_4d_headroom_case(
        "Default capped headroom (min_write_headroom=1)",
        None,
    );
    (col_headroom_unprotected, col_headroom_default_protected)
}

#[derive(Clone, Copy, Debug)]
enum CombinedRetentionMode {
    Nothing,
    FirstLease,
    ClonedColumnLeaseDropped,
}

fn run_combined_3tile_headroom_case(
    mode: CombinedRetentionMode,
    label: &'static str,
) -> CombinedHeadroomCaseResult {
    let guard = AffinityGuard::capture();
    let cpu0 = guard.available_cpus().first().copied().unwrap_or(0);
    guard.pin_to(cpu0);

    let soa_pool = SoaTilePool::new(1, 3, 3, ColPolicy::Observability);
    let cfg = ColumnFlightRecorderConfig::new(
        TriggerPolicy::new(LEVEL_ERROR, None),
        RetentionBudget::default().with_window(8, 0),
    );

    let (tap_tx, tap_rx) = batch_tap(4);
    let required_errors = Arc::new(AtomicUsize::new(0));
    let req_err_bg = Arc::clone(&required_errors);

    let mut recorder = ColumnFlightRecorder::new(
        Arc::clone(&soa_pool),
        ClockCalibration::identity(0),
        cfg,
        headroom_batch_tap(
            Arc::clone(&soa_pool),
            1,
            move |batch: Arc<RecordBatch>| {
                let obs = normalize_column_batches(&[(*batch).clone()]);
                let errs = obs
                    .iter()
                    .filter(|o| o.kind == NormalizedKind::Event && o.level == LEVEL_ERROR_U8)
                    .count();
                req_err_bg.fetch_add(errs, Ordering::Relaxed);
                // Required callback immediately releases `batch`.
            },
            tap_tx,
        ),
    )
    .with_pool_write_headroom(1);

    let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
    let dispatch = tracing::Dispatch::new(sub);
    reset_thread_state();

    // 1. Flush first error into the tap.
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::error!(parent: None, status = 500_u64, route = "/err1");
    });
    soa_pool.flush_all();
    while let Some(tile) = soa_pool.try_recv_tile() {
        recorder.on_tile(tile);
    }

    let first_lease = tap_rx
        .try_recv()
        .expect("first error batch must be tapped while writable tiles remain");

    let mut held_lease: Option<BatchTapLease> = None;
    let mut held_col: Option<ArrayRef> = None;
    let tap_leases_held_before_second_error = match mode {
        CombinedRetentionMode::Nothing => {
            drop(first_lease);
            0
        }
        CombinedRetentionMode::FirstLease => {
            held_lease = Some(first_lease);
            1
        }
        CombinedRetentionMode::ClonedColumnLeaseDropped => {
            let col = Arc::clone(first_lease.column_by_name("stamp").unwrap());
            drop(first_lease);
            held_col = Some(col);
            0
        }
    };

    // 2. Emit and consume two full healthy tiles.
    let mut in_flight_before_second = 0usize;
    let mut avail_before_second = 0usize;
    tracing::dispatcher::with_default(&dispatch, || {
        for _tile_idx in 0..2 {
            for _ in 0..TILE_ROWS {
                tracing::info!(parent: None, status = 200_u64);
            }
            while let Some(tile) = soa_pool.try_recv_tile() {
                recorder.on_tile(tile);
            }
        }
        in_flight_before_second = soa_pool.in_flight_batches();
        avail_before_second = soa_pool.available_write_tiles();

        // 3. Emit second error.
        tracing::error!(parent: None, status = 503_u64, route = "/err2");
    });
    reset_thread_state();
    drop(guard);

    soa_pool.flush_all();
    while let Some(tile) = soa_pool.try_recv_tile() {
        recorder.on_tile(tile);
    }
    let stats = recorder.finish();

    while tap_rx.try_recv().is_ok() {}
    drop(held_lease);
    drop(held_col);
    drop(tap_rx);

    let recycled_all =
        soa_pool.in_flight_batches() == 0 && soa_pool.free_tiles() == soa_pool.allocated_tiles();

    CombinedHeadroomCaseResult {
        mode: label,
        tap_leases_held_before_second_error,
        in_flight_tiles_before_second_error: in_flight_before_second,
        available_write_tiles_before_second_error: avail_before_second,
        triggers_fired: stats.triggers_fired,
        dropped_events: soa_pool.dropped_events(),
        headroom_evictions: stats.history_headroom_evictions,
        required_errors_received: required_errors.load(Ordering::Relaxed),
        recycled_all,
    }
}

fn run_exercise_4d_combined_headroom() -> (
    CombinedHeadroomCaseResult,
    CombinedHeadroomCaseResult,
    CombinedHeadroomCaseResult,
) {
    (
        run_combined_3tile_headroom_case(
            CombinedRetentionMode::Nothing,
            "Holding nothing (tap lease dropped)",
        ),
        run_combined_3tile_headroom_case(
            CombinedRetentionMode::FirstLease,
            "Holding first BatchTapLease",
        ),
        run_combined_3tile_headroom_case(
            CombinedRetentionMode::ClonedColumnLeaseDropped,
            "Holding cloned column ArrayRef (lease dropped)",
        ),
    )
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
        .position(|o| o.field("seq") == Some(&TypedValue::U64(32)))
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
    drop(a1);
    let row_seq_obs = normalize_row_batches(&b1.lock().unwrap());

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
    drop(a2);
    let row_span_obs = normalize_row_batches(&b2.lock().unwrap());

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
        col_triggered_sweep_process_before_close,
        col_triggered_sweep_close_first,
        col_triggered_sweep_rotate_zero_age_first,
    ) = run_exercise_4a_col(cpu_a, cpu_b);
    let (
        lone_error_row,
        lone_error_row_max_age,
        lone_error_col,
        lone_error_col_max_age,
    ) = run_exercise_4b_lone_error();
    let (col_headroom_unprotected, col_headroom_default_protected) = run_exercise_4d_headroom();
    let (
        col_combined_headroom_nothing,
        col_combined_headroom_first_lease,
        col_combined_headroom_cloned_column,
    ) = run_exercise_4d_combined_headroom();
    let (forced_gap_row, forced_gap_col) = run_exercise_4c_forced_gap();

    Exercise4Report {
        cpu_a,
        cpu_b,
        row_complete,
        row_triggered,
        col_complete,
        col_triggered_no_flush,
        col_triggered_flush_on_move,
        col_triggered_sweep_process_before_close,
        col_triggered_sweep_close_first,
        col_triggered_sweep_rotate_zero_age_first,
        lone_error_row,
        lone_error_row_max_age,
        lone_error_col,
        lone_error_col_max_age,
        col_headroom_unprotected,
        col_headroom_default_protected,
        col_combined_headroom_nothing,
        col_combined_headroom_first_lease,
        col_combined_headroom_cloned_column,
        forced_gap_row,
        forced_gap_col,
    }
}

// =============================================================================
// Exercise 5: Independent Post-Producer-Death Reader (`toolkit-review0` §Next)
// =============================================================================

#[derive(Clone, Debug)]
pub struct PostProducerDeathAssemblyResult {
    pub assembly: &'static str,
    pub batches_exported: usize,
    pub observations_decoded: usize,
    pub producer_dropped_before_decode: bool,
    /// Hardened symbolic verdict against the full 8-observation contract
    /// (including `req_b.follows_from(&req_a)`).
    pub full_contract_report: CompletenessReport,
    /// Hardened symbolic verdict against the 7-observation core contract
    /// (excluding `follows_from` so cross-worker migration, repeated updates,
    /// control-char escaping, signed negative recovery, and producer-free
    /// decoding are verified separately from the `follows_from` gap).
    pub core_contract_report: CompletenessReport,
    pub follows_from_observed: bool,
    pub stage_updates_observed: Vec<String>,
    pub error_status_observed: Option<TypedValue>,
    pub error_payload_observed: Option<TypedValue>,
    pub native_gap_note: &'static str,
}

#[derive(Clone, Debug)]
pub struct NegativeVerifierProofs {
    /// Proof 1a: Rewrite `req_a`'s error `related` to `req_b`'s `stamp`.
    pub substituted_parent_row: CompletenessReport,
    pub substituted_parent_row_subscriber: CompletenessReport,
    pub substituted_parent_col: CompletenessReport,
    /// Proof 1b: Clear `req_a`'s error `related` to `0`.
    pub cleared_parent_row: CompletenessReport,
    pub cleared_parent_row_subscriber: CompletenessReport,
    pub cleared_parent_col: CompletenessReport,
    /// Proof 2a: Omit one expected field occurrence (`payload` on `req_a`'s error).
    pub omitted_field_row: CompletenessReport,
    pub omitted_field_row_subscriber: CompletenessReport,
    pub omitted_field_col: CompletenessReport,
    /// Proof 2b: Inject an unexpected field occurrence (`injected = 999`).
    pub unexpected_field_row: CompletenessReport,
    pub unexpected_field_row_subscriber: CompletenessReport,
    pub unexpected_field_col: CompletenessReport,
    /// Proof 3: Craft a `RecordBatch` whose `extra.key_sym` is bare `UInt16`
    /// (missing self-contained `Dictionary(UInt16, Utf8)`).
    pub missing_dictionary_rejected: bool,
    pub missing_dictionary_error: String,
    /// Cross-producer independence check (`toolkit-review0` §3): two independent
    /// `ArrowProcessor`s intern key symbol 0 as `cost` vs `count`, both dropped
    /// before decoding; decoded batches retain distinct field names.
    pub cross_producer_symbol_isolation_ok: bool,
}

#[derive(Clone, Debug)]
pub struct Exercise5Report {
    pub cpu_origin: usize,
    pub cpu_worker: usize,
    pub row: PostProducerDeathAssemblyResult,
    pub row_subscriber: PostProducerDeathAssemblyResult,
    pub col: PostProducerDeathAssemblyResult,
    pub negative_proofs: NegativeVerifierProofs,
}

fn ex5_expected_observations(include_follows_from: bool) -> Vec<SymbolicExpected> {
    let mut expected = vec![
        SymbolicExpected {
            sym_id: Some("req_a"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_a".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_a".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: Some("req_b"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_b".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_b".to_owned()))],
            reject_unexpected_fields: true,
        },
    ];

    if include_follows_from {
        expected.push(SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_b"),
            follows_from: Some("req_a"),
            fields: Vec::new(),
            reject_unexpected_fields: true,
        });
    }

    expected.extend([
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: Some(("stage".to_owned(), TypedValue::Str("parsed".to_owned()))),
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![("stage".to_owned(), TypedValue::Str("parsed".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: Some(("stage".to_owned(), TypedValue::Str("routed".to_owned()))),
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![("stage".to_owned(), TypedValue::Str("routed".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Event,
            level: LEVEL_ERROR_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![
                ("status".to_owned(), TypedValue::I64(-3)),
                (
                    "payload".to_owned(),
                    TypedValue::Str("a\u{0001}b".to_owned()),
                ),
            ],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_b"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
    ]);

    expected
}

fn emit_exercise_5_workload(
    dispatch: &tracing::Dispatch,
    cpu_origin: usize,
    cpu_worker: usize,
    reset_tls: fn(),
) {
    let guard = AffinityGuard::capture();
    guard.pin_to(cpu_origin);
    let _ = current_cpu_id();
    reset_tls();

    let (req_a, req_b) = tracing::dispatcher::with_default(dispatch, || {
        let req_a = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_a",
            stage = tracing::field::Empty,
        );
        let req_b = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_b",
        );
        req_b.follows_from(&req_a);
        (req_a, req_b)
    });

    // Move `req_a` to another OS worker thread pinned to `cpu_worker`.
    let d_worker = dispatch.clone();
    let worker = thread::spawn(move || {
        let w_guard = AffinityGuard::capture();
        w_guard.pin_to(cpu_worker);
        let _ = current_cpu_id();
        reset_tls();
        tracing::dispatcher::with_default(&d_worker, || {
            req_a.record("stage", "parsed");
            req_a.record("stage", "routed");
            tracing::error!(
                parent: &req_a,
                status = -3_i64,
                payload = "a\u{0001}b"
            );
            drop(req_a);
        });
        reset_tls();
        drop(w_guard);
    });
    worker.join().expect("exercise 5 worker thread panicked");

    // Close `req_b` on the origin thread/CPU.
    tracing::dispatcher::with_default(dispatch, || {
        drop(req_b);
    });
    reset_tls();
    drop(guard);
}

fn craft_unbound_extra_dictionary_batch() -> RecordBatch {
    // Deliberately construct the legacy schema where `extra.key_sym` is bare `UInt16`
    // (no self-contained `Dictionary(UInt16, Utf8)`).
    let extra_struct_fields = Fields::from(vec![
        Field::new("key_sym", DataType::UInt16, false),
        Field::new("val", DataType::Utf8, false),
        Field::new("tag", DataType::UInt8, false),
    ]);
    let extra_item_field = Arc::new(Field::new(
        "item",
        DataType::Struct(extra_struct_fields.clone()),
        true,
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp", DataType::UInt64, false),
        Field::new("stamp", DataType::UInt64, false),
        Field::new("related", DataType::UInt64, false),
        Field::new("origin_thread", DataType::UInt16, false),
        Field::new("kind", DataType::UInt8, false),
        Field::new(
            "callsite",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("level", DataType::UInt8, false),
        Field::new("extra", DataType::List(extra_item_field.clone()), true),
    ]));

    let callsite = DictionaryArray::<UInt16Type>::try_new(
        UInt16Array::from(vec![0u16]),
        Arc::new(StringArray::from(vec!["acme::update"])),
    )
    .expect("valid callsite dict");
    let struct_builder = StructBuilder::new(
        extra_struct_fields.clone(),
        vec![
            Box::new(UInt16Builder::new()),
            Box::new(StringBuilder::new()),
            Box::new(UInt8Builder::new()),
        ],
    );
    let mut list_builder = ListBuilder::new(struct_builder).with_field(extra_item_field.clone());
    {
        let sb = list_builder.values();
        sb.field_builder::<UInt16Builder>(0)
            .unwrap()
            .append_value(0u16);
        sb.field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("7");
        sb.field_builder::<UInt8Builder>(2)
            .unwrap()
            .append_value(1u8);
        sb.append(true);
    }
    list_builder.append(true);
    let extra_list = list_builder.finish();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![1u64])),
            Arc::new(UInt64Array::from(vec![10u64])),
            Arc::new(UInt64Array::from(vec![0u64])),
            Arc::new(UInt16Array::from(vec![0u16])),
            Arc::new(UInt8Array::from(vec![4u8])),
            Arc::new(callsite),
            Arc::new(UInt8Array::from(vec![2u8])),
            Arc::new(extra_list),
        ],
    )
    .expect("valid legacy batch")
}

fn verify_cross_producer_symbol_isolation() -> bool {
    // Reproduce `toolkit-review0` §3: two independent `ArrowProcessor`s each intern
    // symbol 0 under a different unknown field name (`cost` vs `count`), both are
    // dropped BEFORE decoding, and the independent reader recovers distinct names.
    let batch_cost: Vec<RecordBatch> = {
        let (p, mut r) = pool(Config::fixed(2, 16, 512));
        let layer = TracingLayer::single(p, NoClock, RowPolicy::Authoritative, false);
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::info!(parent: None, cost = 7_u64);
        });
        reset_thread_cursor();
        let out: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let out_cb = out.clone();
        let mut arrow = ArrowProcessor::new(&[], 16, move |b| out_cb.lock().unwrap().push(b));
        drain_row_reader_to_end(&mut r, &mut arrow, 16);
        drop(dispatch);
        drop(arrow);
        Arc::try_unwrap(out).unwrap().into_inner().unwrap()
    };

    let batch_count: Vec<RecordBatch> = {
        let (p, mut r) = pool(Config::fixed(2, 16, 512));
        let layer = TracingLayer::single(p, NoClock, RowPolicy::Authoritative, false);
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::info!(parent: None, count = 7_u64);
        });
        reset_thread_cursor();
        let out: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let out_cb = out.clone();
        let mut arrow = ArrowProcessor::new(&[], 16, move |b| out_cb.lock().unwrap().push(b));
        drain_row_reader_to_end(&mut r, &mut arrow, 16);
        drop(dispatch);
        drop(arrow);
        Arc::try_unwrap(out).unwrap().into_inner().unwrap()
    };

    let obs_cost = try_normalize_row_batches(&batch_cost).expect("decode cost batch");
    let obs_count = try_normalize_row_batches(&batch_count).expect("decode count batch");
    obs_cost.len() == 1
        && obs_count.len() == 1
        && obs_cost[0].fields == vec![("cost".to_owned(), TypedValue::U64(7))]
        && obs_count[0].fields == vec![("count".to_owned(), TypedValue::U64(7))]
}

fn summarize_ex5_assembly(
    assembly: &'static str,
    batches_exported: usize,
    obs: &[NormalizedObservation],
    full_expected: &[SymbolicExpected],
    core_expected: &[SymbolicExpected],
    native_gap_note: &'static str,
) -> PostProducerDeathAssemblyResult {
    let full_contract_report = verify_symbolic_completeness(full_expected, obs, 0);
    let core_contract_report = verify_symbolic_completeness(core_expected, obs, 0);
    let follows_from_observed = obs
        .iter()
        .any(|o| o.field("follows_from").is_some());
    let stage_updates_observed: Vec<String> = obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Record)
        .filter_map(|o| match o.field("stage") {
            Some(TypedValue::Str(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    let error_obs = obs
        .iter()
        .find(|o| o.kind == NormalizedKind::Event && o.level == LEVEL_ERROR_U8);
    let error_status_observed = error_obs.and_then(|o| o.field("status").cloned());
    let error_payload_observed = error_obs.and_then(|o| o.field("payload").cloned());

    PostProducerDeathAssemblyResult {
        assembly,
        batches_exported,
        observations_decoded: obs.len(),
        producer_dropped_before_decode: true,
        full_contract_report,
        core_contract_report,
        follows_from_observed,
        stage_updates_observed,
        error_status_observed,
        error_payload_observed,
        native_gap_note,
    }
}

fn run_negative_mutations(
    obs: &[NormalizedObservation],
    expected: &[SymbolicExpected],
) -> (
    CompletenessReport,
    CompletenessReport,
    CompletenessReport,
    CompletenessReport,
) {
    let req_b_stamp = obs
        .iter()
        .find(|o| {
            o.kind == NormalizedKind::Open
                && o.field("req_id") == Some(&TypedValue::Str("req_b".to_owned()))
        })
        .expect("req_b Open present")
        .stamp;

    // 1a. Substituted parent: rewrite `req_a`'s ERROR `related` to `req_b`'s stamp.
    let mut sub_parent = obs.to_vec();
    let err_idx = sub_parent
        .iter()
        .position(|o| o.kind == NormalizedKind::Event && o.level == LEVEL_ERROR_U8)
        .expect("ERROR event present");
    sub_parent[err_idx].related = req_b_stamp;
    let substituted_parent = verify_symbolic_completeness(expected, &sub_parent, 0);

    // 1b. Cleared parent: rewrite `req_a`'s ERROR `related` to `0`.
    let mut clr_parent = obs.to_vec();
    clr_parent[err_idx].related = 0;
    let cleared_parent = verify_symbolic_completeness(expected, &clr_parent, 0);

    // 2a. Omitted field: remove `payload` occurrence from `req_a`'s ERROR event.
    let mut omit_field = obs.to_vec();
    omit_field[err_idx].fields.retain(|(k, _)| k != "payload");
    let omitted_field = verify_symbolic_completeness(expected, &omit_field, 0);

    // 2b. Unexpected field: inject an extra field occurrence on `req_a`'s ERROR event.
    let mut extra_field = obs.to_vec();
    extra_field[err_idx]
        .fields
        .push(("injected".to_owned(), TypedValue::U64(999)));
    let unexpected_field = verify_symbolic_completeness(expected, &extra_field, 0);

    (
        substituted_parent,
        cleared_parent,
        omitted_field,
        unexpected_field,
    )
}

pub fn run_exercise_5() -> Exercise5Report {
    let guard = AffinityGuard::capture();
    let (cpu_worker, cpu_origin) = select_two_distinct_mod2_cpus(guard.available_cpus());
    drop(guard);

    let full_expected = ex5_expected_observations(true);
    let core_expected = ex5_expected_observations(false);

    // --- Row Assembly (TracingLayer + Registry): drop ALL producers, pools, drivers, subscribers, ArrowProcessors BEFORE decode ---
    let row_batches: Vec<RecordBatch> = {
        let (p, r) = pool(Config::fixed(8, 64, 2048));
        let layer = TracingLayer::single(p.clone(), NoClock, RowPolicy::Authoritative, false);
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        let out: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let out_cb = out.clone();
        let known = row_known_keys_standard();
        let arrow = ArrowProcessor::new(&known, 64, move |b| {
            out_cb.lock().unwrap().push(b);
        });
        let drv = DriverHandle::spawn(r, arrow, ParkedWake::default(), 64);

        emit_exercise_5_workload(&dispatch, cpu_origin, cpu_worker, reset_thread_cursor);

        let arrow_done = drv.shutdown();
        drop(dispatch);
        drop(arrow_done);
        drop(p);
        Arc::try_unwrap(out)
            .expect("sole owner of exported Row batches")
            .into_inner()
            .unwrap()
    };
    let row_batches_exported = row_batches.len();
    let row_obs = try_normalize_row_batches(&row_batches)
        .expect("producer-free Row decode must succeed");
    drop(row_batches);

    // --- Row Assembly (RingweaveSubscriber, zero-Registry): drop ALL producers, pools, drivers, subscribers, ArrowProcessors BEFORE decode ---
    let row_sub_batches: Vec<RecordBatch> = {
        let (p, r) = pool(Config::fixed(8, 64, 2048));
        let sub = RingweaveSubscriber::new(p.clone(), NoClock, RowPolicy::Authoritative);
        let dispatch = tracing::Dispatch::new(sub);
        let out: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let out_cb = out.clone();
        let known = row_known_keys_standard();
        let arrow = ArrowProcessor::new(&known, 64, move |b| {
            out_cb.lock().unwrap().push(b);
        });
        let drv = DriverHandle::spawn(r, arrow, ParkedWake::default(), 64);

        emit_exercise_5_workload(&dispatch, cpu_origin, cpu_worker, reset_thread_cursor);

        let arrow_done = drv.shutdown();
        drop(dispatch);
        drop(arrow_done);
        drop(p);
        Arc::try_unwrap(out)
            .expect("sole owner of exported Row RingweaveSubscriber batches")
            .into_inner()
            .unwrap()
    };
    let row_sub_batches_exported = row_sub_batches.len();
    let row_sub_obs = try_normalize_row_batches(&row_sub_batches)
        .expect("producer-free Row RingweaveSubscriber decode must succeed");
    drop(row_sub_batches);

    // --- Column Assembly: drop ALL producers, pools, subscribers, recorders BEFORE decode ---
    let col_batches: Vec<RecordBatch> = {
        let soa_pool = SoaTilePool::new(2, 8, 8, ColPolicy::Authoritative);
        let sub = SoaTracingSubscriber::new(Arc::clone(&soa_pool), NoClock, false);
        let dispatch = tracing::Dispatch::new(sub);
        let out: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
        let out_cb = out.clone();
        let recorder = ColumnFlightRecorder::new(
            Arc::clone(&soa_pool),
            ClockCalibration::identity(0),
            ColumnFlightRecorderConfig::new(
                TriggerPolicy::new(LEVEL_ERROR, None),
                RetentionBudget::default().with_window(8, 2),
            ),
            move |b| {
                out_cb.lock().unwrap().push(b);
            },
        )
        .with_pool_trigger_sweep();
        let handle = recorder.spawn();

        emit_exercise_5_workload(&dispatch, cpu_origin, cpu_worker, reset_thread_state);

        soa_pool.flush_and_close();
        let _stats = handle.join().unwrap();
        drop(dispatch);
        drop(soa_pool);
        Arc::try_unwrap(out)
            .expect("sole owner of exported Column batches")
            .into_inner()
            .unwrap()
    };
    let col_batches_exported = col_batches.len();
    let col_obs = normalize_column_batches(&col_batches);
    drop(col_batches);

    let row = summarize_ex5_assembly(
        "Row (TracingLayer + Registry)",
        row_batches_exported,
        &row_obs,
        &full_expected,
        &core_expected,
        "Complete 8/8 including follows_from, cross-worker record updates, control-char \\u0001, and signed -3_i64",
    );
    let row_subscriber = summarize_ex5_assembly(
        "Row (RingweaveSubscriber, zero-Registry)",
        row_sub_batches_exported,
        &row_sub_obs,
        &full_expected,
        &core_expected,
        "Complete 8/8 including follows_from, cross-worker record updates, control-char \\u0001, and signed -3_i64",
    );
    let col = summarize_ex5_assembly(
        "Column (trace-column + ColumnFlightRecorder)",
        col_batches_exported,
        &col_obs,
        &full_expected,
        &core_expected,
        "Complete 8/8 including follows_from, cross-worker record updates, control-char \\u0001, and signed -3_i64",
    );

    // Negative verifier proofs against Row (TracingLayer), Row (RingweaveSubscriber),
    // and Column (full 8-obs baseline).
    let (
        substituted_parent_row,
        cleared_parent_row,
        omitted_field_row,
        unexpected_field_row,
    ) = run_negative_mutations(&row_obs, &full_expected);
    let (
        substituted_parent_row_subscriber,
        cleared_parent_row_subscriber,
        omitted_field_row_subscriber,
        unexpected_field_row_subscriber,
    ) = run_negative_mutations(&row_sub_obs, &full_expected);
    let (
        substituted_parent_col,
        cleared_parent_col,
        omitted_field_col,
        unexpected_field_col,
    ) = run_negative_mutations(&col_obs, &full_expected);

    let bad_batch = craft_unbound_extra_dictionary_batch();
    let dict_res = try_normalize_row_batches(&[bad_batch]);
    let (missing_dictionary_rejected, missing_dictionary_error) = match dict_res {
        Err(err @ DecodeError::MissingExtraDictionary { .. }) => (true, err.to_string()),
        Err(other) => (false, format!("unexpected error: {other}")),
        Ok(_) => (false, "unexpectedly succeeded without extra dictionary".to_owned()),
    };

    let cross_producer_symbol_isolation_ok = verify_cross_producer_symbol_isolation();

    Exercise5Report {
        cpu_origin,
        cpu_worker,
        row,
        row_subscriber,
        col,
        negative_proofs: NegativeVerifierProofs {
            substituted_parent_row,
            substituted_parent_row_subscriber,
            substituted_parent_col,
            cleared_parent_row,
            cleared_parent_row_subscriber,
            cleared_parent_col,
            omitted_field_row,
            omitted_field_row_subscriber,
            omitted_field_col,
            unexpected_field_row,
            unexpected_field_row_subscriber,
            unexpected_field_col,
            missing_dictionary_rejected,
            missing_dictionary_error,
            cross_producer_symbol_isolation_ok,
        },
    }
}

/// Complete suite report combining all five exercises.
#[derive(Clone, Debug)]
pub struct FullScorecard {
    pub ex1: Exercise1Report,
    pub ex2: Exercise2Report,
    pub ex3: Exercise3Report,
    pub ex4: Exercise4Report,
    pub ex5: Exercise5Report,
}

pub fn run_all_exercises() -> FullScorecard {
    FullScorecard {
        ex1: run_exercise_1(),
        ex2: run_exercise_2(),
        ex3: run_exercise_3(),
        ex4: run_exercise_4(),
        ex5: run_exercise_5(),
    }
}
