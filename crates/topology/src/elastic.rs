//! Elastic per-zone consumer pool (`1..=V` paired `LaneBundle<T, P>`s per zone).
//!
//! - At quiet/low rate (`active_lanes == 1`), only primary worker `W0` runs,
//!   funneling 100% of zone traffic into Lane 0's single dense `Processor<T>`
//!   and avoiding N× idle small-file WAL flush amplification.
//! - Under burst pressure, `W0` activates Lanes `1..V` and wakes standby OS
//!   workers pinned to the zone's CPU set.
//! - On quiet return, excess lanes quiesce admission, run forced-recall drain +
//!   mandatory `on_flush()`, and park with 0 stranded rows; `W0` periodically
//!   adopts any residual leased blocks on dormant lanes (Z2).
//! - Concurrent flush barriers are tracked strictly per request in FIFO order
//!   (Z3) with exactly one `Processor::on_flush()` callback per cut (Z4).
//! - Every worker thread installs an RAII `WorkerExitGuard` so a worker panic
//!   or premature stop closes zone pools, fails pending flush tickets with
//!   [`TopologyError`], and wakes waiting callers immediately instead of hanging.

use crate::{placement, zonal::ZonalPool};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use trace_lease::{Processor, Reader, SpillSized};

/// Error returned when an elastic zone consumer worker cannot complete a flush
/// or shutdown because a worker thread stopped prematurely or panicked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopologyError {
    /// A zone consumer worker already stopped before completing the request.
    WorkerStopped,
    /// A zone consumer worker panicked while processing, flushing, or idling.
    WorkerPanicked,
}

impl fmt::Display for TopologyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WorkerStopped => f.write_str("elastic zone consumer worker stopped"),
            Self::WorkerPanicked => f.write_str("elastic zone consumer worker panicked"),
        }
    }
}

impl std::error::Error for TopologyError {}

fn combine_error(current: Option<TopologyError>, next: TopologyError) -> Option<TopologyError> {
    match (current, next) {
        (Some(TopologyError::WorkerPanicked), _) => Some(TopologyError::WorkerPanicked),
        (_, TopologyError::WorkerPanicked) => Some(TopologyError::WorkerPanicked),
        (Some(prev), _) => Some(prev),
        (None, err) => Some(err),
    }
}

/// Tuning knobs for per-zone elastic worker scaling.
#[derive(Clone, Copy, Debug)]
pub struct ElasticConfig {
    /// Minimum active workers/lanes per zone (`>= 1`). Default: `1`.
    pub min_workers: usize,
    /// Maximum active workers/lanes per zone (`<= lanes_per_zone`).
    pub max_workers: usize,
    /// Rows per `sweep_active` quantum. Default: `1024`.
    pub quantum: usize,
    /// Leased-block count that triggers pressure-based scale-up.
    pub scale_up_leased_blocks: usize,
    /// Consecutive pressure sweeps required before scaling up.
    pub scale_up_pressure_sweeps: u32,
    /// Consecutive full-quantum sweeps (`got >= quantum`) triggering CPU-saturation scale-up.
    pub scale_up_saturation_sweeps: u32,
    /// Maximum leased blocks on a secondary lane to qualify as quiet for scale-down.
    pub scale_down_leased_blocks: usize,
    /// Continuous quiet duration before stepping down by one lane.
    pub scale_down_cooldown: Duration,
    /// Interval for calling `Processor::on_idle()` on active workers while quiet.
    pub idle_flush_interval: Duration,
    /// Maximum park duration before re-checking control/idle timers.
    pub max_park: Duration,
    /// Pin each zone's consumer threads to `ZoneSpec::cpus` via `sched_setaffinity`.
    pub pin_to_zone: bool,
}

impl ElasticConfig {
    pub fn elastic(max_workers: usize) -> Self {
        let max_workers = max_workers.max(1);
        Self {
            min_workers: 1,
            max_workers,
            quantum: 1024,
            scale_up_leased_blocks: 6,
            scale_up_pressure_sweeps: 2,
            scale_up_saturation_sweeps: 4,
            scale_down_leased_blocks: 1,
            scale_down_cooldown: Duration::from_millis(80),
            idle_flush_interval: Duration::from_millis(20),
            max_park: Duration::from_millis(5),
            pin_to_zone: true,
        }
    }

    pub fn fixed(workers: usize) -> Self {
        let workers = workers.max(1);
        Self {
            min_workers: workers,
            max_workers: workers,
            ..Self::elastic(workers)
        }
    }
}

/// Live atomic metrics for one hardware zone.
#[derive(Default, Debug)]
pub struct ZoneMetrics {
    pub active_lanes: AtomicU16,
    pub scale_ups: AtomicU64,
    pub scale_downs: AtomicU64,
    pub idle_flushes: AtomicU64,
    pub rows_drained: AtomicU64,
}

impl ZoneMetrics {
    pub fn snapshot(&self) -> ZoneMetricsSnapshot {
        ZoneMetricsSnapshot {
            active_lanes: self.active_lanes.load(Ordering::Acquire),
            scale_ups: self.scale_ups.load(Ordering::Relaxed),
            scale_downs: self.scale_downs.load(Ordering::Relaxed),
            idle_flushes: self.idle_flushes.load(Ordering::Relaxed),
            rows_drained: self.rows_drained.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZoneMetricsSnapshot {
    pub active_lanes: u16,
    pub scale_ups: u64,
    pub scale_downs: u64,
    pub idle_flushes: u64,
    pub rows_drained: u64,
}

/// Permanently paired `(Reader<T>, Processor<T>)` for one virtual lane.
struct LaneBundle<T: SpillSized, P: Processor<T>> {
    lane_id: usize,
    reader: Reader<T>,
    processor: P,
}

struct FlushTicket {
    acks: usize,
    drained: usize,
}

struct ZoneVault<T: SpillSized, P: Processor<T>> {
    desired_active: usize,
    last_scale_change: Instant,
    /// Dormant/finished bundles indexed by `lane_id`. `None` while checked out by a worker.
    bundles: Vec<Option<LaneBundle<T, P>>>,
    /// Secondary bundles with residual emitter leases adopted by `W0` during scale-down.
    draining_queue: Vec<LaneBundle<T, P>>,
    /// Completed processors collected at shutdown, indexed by `lane_id`.
    finished: Vec<Option<P>>,
    next_flush_id: u64,
    pending_flushes: BTreeMap<u64, FlushTicket>,
    /// Set if any worker in this zone panics or exits unexpectedly.
    worker_error: Option<TopologyError>,
}

struct ZoneShared<T: SpillSized, P: Processor<T>> {
    zone_id: usize,
    cpus: Vec<usize>,
    zonal_pool: Arc<ZonalPool<T>>,
    config: ElasticConfig,
    metrics: Arc<ZoneMetrics>,
    shutdown: AtomicBool,
    flush_seq: AtomicU64,
    vault: Mutex<ZoneVault<T, P>>,
    vault_cv: Condvar,
    flush_cv: Condvar,
}

/// RAII exit guard installed inside every elastic worker thread.
///
/// If a worker unwinds via panic or exits without marking `clean_exit = true`,
/// this guard records [`TopologyError`] in `ZoneVault`, closes the zone's lane
/// pools so blocked producers/readers wake immediately, and notifies both
/// `flush_cv` and `vault_cv` so pending [`ElasticZonePool::try_flush_all`]
/// callers fail cleanly instead of hanging.
struct WorkerExitGuard<T: SpillSized, P: Processor<T>> {
    sh: Arc<ZoneShared<T, P>>,
    clean_exit: bool,
}

impl<T: SpillSized, P: Processor<T>> Drop for WorkerExitGuard<T, P> {
    fn drop(&mut self) {
        let abnormal = if thread::panicking() {
            Some(TopologyError::WorkerPanicked)
        } else if !self.clean_exit {
            Some(TopologyError::WorkerStopped)
        } else {
            None
        };

        if let Some(err) = abnormal {
            for l in 0..self.sh.zonal_pool.lanes_per_zone() {
                let lp = self.sh.zonal_pool.lane_pool(self.sh.zone_id, l);
                lp.close();
                lp.wake_reader_if_parked();
            }
            let mut vault = self.sh.vault.lock().unwrap_or_else(|e| e.into_inner());
            vault.worker_error = combine_error(vault.worker_error, err);
            self.sh.flush_cv.notify_all();
            self.sh.vault_cv.notify_all();
        } else {
            self.sh.flush_cv.notify_all();
            self.sh.vault_cv.notify_all();
        }
    }
}

struct ZoneRuntime<T: SpillSized, P: Processor<T>> {
    shared: Arc<ZoneShared<T, P>>,
    workers: Vec<JoinHandle<()>>,
}

/// Multi-zone elastic consumer cluster driving `Z` zones × `1..=V` virtual lanes.
pub struct ElasticZonePool<T: SpillSized, P: Processor<T>> {
    zones: Vec<ZoneRuntime<T, P>>,
}

impl<T, P> ElasticZonePool<T, P>
where
    T: SpillSized + Send + 'static,
    P: Processor<T> + Send + 'static,
{
    /// Spawn elastic worker pools for every zone in `zonal_pool`.
    ///
    /// `make_processor(zone_id, lane_id)` constructs the stateful [`Processor<T>`]
    /// paired 1:1 with each virtual lane.
    pub fn spawn(
        zonal_pool: Arc<ZonalPool<T>>,
        readers: Vec<Vec<Reader<T>>>,
        config: ElasticConfig,
        mut make_processor: impl FnMut(usize, usize) -> P,
    ) -> Self {
        assert_eq!(readers.len(), zonal_pool.zone_count());
        let lanes_per_zone = zonal_pool.lanes_per_zone();
        let min_workers = config.min_workers.clamp(1, lanes_per_zone);
        let max_workers = config.max_workers.clamp(min_workers, lanes_per_zone);
        let config = ElasticConfig {
            min_workers,
            max_workers,
            ..config
        };

        let mut zones = Vec::with_capacity(readers.len());

        for (zone_id, zone_readers) in readers.into_iter().enumerate() {
            assert_eq!(zone_readers.len(), lanes_per_zone);
            zonal_pool.set_active_emitter_lanes(zone_id, min_workers as u16);

            let metrics = Arc::new(ZoneMetrics::default());
            metrics
                .active_lanes
                .store(min_workers as u16, Ordering::Release);

            let mut bundles: Vec<Option<LaneBundle<T, P>>> = Vec::with_capacity(lanes_per_zone);
            for (lane_id, reader) in zone_readers.into_iter().enumerate() {
                let processor = make_processor(zone_id, lane_id);
                bundles.push(Some(LaneBundle {
                    lane_id,
                    reader,
                    processor,
                }));
            }

            let finished = (0..lanes_per_zone).map(|_| None).collect();
            let shared = Arc::new(ZoneShared {
                zone_id,
                cpus: zonal_pool.zone_spec(zone_id).cpus.clone(),
                zonal_pool: zonal_pool.clone(),
                config,
                metrics,
                shutdown: AtomicBool::new(false),
                flush_seq: AtomicU64::new(0),
                vault: Mutex::new(ZoneVault {
                    desired_active: min_workers,
                    last_scale_change: Instant::now() - config.scale_down_cooldown,
                    bundles,
                    draining_queue: Vec::new(),
                    finished,
                    next_flush_id: 0,
                    pending_flushes: BTreeMap::new(),
                    worker_error: None,
                }),
                vault_cv: Condvar::new(),
                flush_cv: Condvar::new(),
            });

            let mut workers = Vec::with_capacity(max_workers);
            for worker_idx in 0..max_workers {
                let sh = shared.clone();
                let handle = thread::Builder::new()
                    .name(format!("zonal-z{zone_id}-w{worker_idx}"))
                    .spawn(move || {
                        if sh.config.pin_to_zone {
                            let _ = placement::pin_current_thread(&sh.cpus);
                        }
                        if worker_idx == 0 {
                            run_primary_worker(sh);
                        } else {
                            run_elastic_worker(sh, worker_idx);
                        }
                    })
                    .expect("spawn zonal elastic worker");
                workers.push(handle);
            }

            zones.push(ZoneRuntime { shared, workers });
        }

        Self { zones }
    }

    pub fn zone_count(&self) -> usize {
        self.zones.len()
    }

    pub fn zone_metrics(&self, zone_id: usize) -> ZoneMetricsSnapshot {
        self.zones[zone_id].shared.metrics.snapshot()
    }

    pub fn total_active_lanes(&self) -> usize {
        self.zones
            .iter()
            .map(|z| usize::from(z.shared.metrics.active_lanes.load(Ordering::Acquire)))
            .sum()
    }

    pub fn total_idle_flushes(&self) -> u64 {
        self.zones
            .iter()
            .map(|z| z.shared.metrics.idle_flushes.load(Ordering::Relaxed))
            .sum()
    }

    /// Manually force a zone's desired active lane count (useful in tests/benches).
    pub fn force_active_lanes(&self, zone_id: usize, count: usize) {
        let sh = &self.zones[zone_id].shared;
        let clamped = count.clamp(sh.config.min_workers, sh.config.max_workers);
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        let prev = vault.desired_active;
        if clamped != prev {
            vault.desired_active = clamped;
            vault.last_scale_change = Instant::now();
            sh.zonal_pool
                .set_active_emitter_lanes(zone_id, clamped as u16);
            sh.metrics
                .active_lanes
                .store(clamped as u16, Ordering::Release);
            if clamped > prev {
                sh.metrics.scale_ups.fetch_add(1, Ordering::Relaxed);
            } else {
                sh.metrics.scale_downs.fetch_add(1, Ordering::Relaxed);
            }
            sh.vault_cv.notify_all();
            for l in 0..sh.zonal_pool.lanes_per_zone() {
                sh.zonal_pool.lane_pool(zone_id, l).wake_reader_if_parked();
            }
        }
    }

    /// Parallel finite-`cut()` flush barrier across all zones and lanes,
    /// returning the total rows drained in the cut or [`TopologyError`] if any
    /// worker stopped or panicked.
    pub fn try_flush_all(&self) -> Result<usize, TopologyError> {
        let mut first_err: Option<TopologyError> = None;
        let mut targets: Vec<Option<u64>> = Vec::with_capacity(self.zones.len());

        for z in &self.zones {
            let sh = &z.shared;
            let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(err) = vault.worker_error {
                first_err = combine_error(first_err, err);
                targets.push(None);
                continue;
            }
            if sh.shutdown.load(Ordering::Acquire) {
                first_err = combine_error(first_err, TopologyError::WorkerStopped);
                targets.push(None);
                continue;
            }
            vault.next_flush_id += 1;
            let target = vault.next_flush_id;
            vault.pending_flushes.insert(
                target,
                FlushTicket {
                    acks: 0,
                    drained: 0,
                },
            );
            sh.flush_seq.store(target, Ordering::Release);
            sh.vault_cv.notify_all();
            drop(vault);
            for l in 0..sh.zonal_pool.lanes_per_zone() {
                sh.zonal_pool.lane_pool(sh.zone_id, l).wake_reader_if_parked();
            }
            targets.push(Some(target));
        }

        let mut total = 0;
        for (z, maybe_target) in self.zones.iter().zip(targets) {
            let Some(target) = maybe_target else {
                continue;
            };
            let sh = &z.shared;
            let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(err) = vault.worker_error {
                    vault.pending_flushes.remove(&target);
                    first_err = combine_error(first_err, err);
                    break;
                }
                let done = vault
                    .pending_flushes
                    .get(&target)
                    .is_some_and(|t| t.acks >= sh.config.max_workers);
                if done {
                    if let Some(ticket) = vault.pending_flushes.remove(&target) {
                        total += ticket.drained;
                    }
                    break;
                }
                if sh.shutdown.load(Ordering::Acquire) {
                    vault.pending_flushes.remove(&target);
                    first_err = combine_error(first_err, TopologyError::WorkerStopped);
                    break;
                }
                vault = sh.flush_cv.wait(vault).unwrap_or_else(|e| e.into_inner());
            }
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(total),
        }
    }

    /// Parallel finite-`cut()` flush barrier across all zones and lanes.
    ///
    /// Panics if any zone worker stopped or panicked instead of hanging.
    pub fn flush_all(&self) -> usize {
        self.try_flush_all()
            .unwrap_or_else(|err| panic!("elastic zone pool flush_all failed: {err}"))
    }

    /// Parallel graceful shutdown: closes admission, seals every lane, drains
    /// every pending row, invokes `Processor::on_flush()`, joins all OS threads,
    /// and returns `processors[zone][lane]` or [`TopologyError`] if any worker
    /// stopped or panicked.
    pub fn try_shutdown_all(self) -> Result<Vec<Vec<P>>, TopologyError> {
        // Phase 1: Broadcast shutdown, close lane pools, and wake every parked worker/reader.
        for z in &self.zones {
            let sh = &z.shared;
            sh.shutdown.store(true, Ordering::Release);
            sh.vault_cv.notify_all();
            sh.flush_cv.notify_all();
            for l in 0..sh.zonal_pool.lanes_per_zone() {
                let lp = sh.zonal_pool.lane_pool(sh.zone_id, l);
                lp.close();
                lp.wake_reader_if_parked();
            }
        }

        // Phase 2: Join ALL workers across ALL zones before returning any error.
        let mut first_err: Option<TopologyError> = None;
        let mut out = Vec::with_capacity(self.zones.len());
        for z in self.zones {
            for handle in z.workers {
                if handle.join().is_err() {
                    first_err = combine_error(first_err, TopologyError::WorkerPanicked);
                }
            }
            let mut vault = z.shared.vault.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(err) = vault.worker_error {
                first_err = combine_error(first_err, err);
            }
            if first_err.is_none() {
                let mut procs = Vec::with_capacity(vault.finished.len());
                for slot in &mut vault.finished {
                    match slot.take() {
                        Some(p) => procs.push(p),
                        None => {
                            first_err = combine_error(first_err, TopologyError::WorkerStopped);
                            break;
                        }
                    }
                }
                if first_err.is_none() {
                    out.push(procs);
                }
            }
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(out),
        }
    }

    /// Parallel graceful shutdown returning `processors[zone][lane]`.
    ///
    /// Panics if any zone worker panicked or stopped unexpectedly.
    pub fn shutdown_all(self) -> Vec<Vec<P>> {
        self.try_shutdown_all()
            .unwrap_or_else(|err| panic!("elastic zone pool shutdown_all failed: {err}"))
    }
}

fn drain_cut_and_flush<T: SpillSized, P: Processor<T>>(
    bundle: &mut LaneBundle<T, P>,
    quantum: usize,
) -> usize {
    let mut cut = bundle.reader.cut();
    // `Cut::drain_all` invokes `Processor::on_flush()` exactly once upon completion.
    cut.drain_all(quantum, &mut bundle.processor)
}

fn ack_flush_locked<T: SpillSized, P: Processor<T>>(
    sh: &ZoneShared<T, P>,
    vault: &mut ZoneVault<T, P>,
    ticket_id: u64,
    drained: usize,
) {
    if let Some(ticket) = vault.pending_flushes.get_mut(&ticket_id) {
        ticket.drained += drained;
        ticket.acks += 1;
        if ticket.acks >= sh.config.max_workers {
            sh.flush_cv.notify_all();
        }
    }
}

fn adopt_dormant_pending<T: SpillSized, P: Processor<T>>(
    sh: &ZoneShared<T, P>,
    adopted_draining: &mut Vec<LaneBundle<T, P>>,
) {
    let active_now = usize::from(sh.metrics.active_lanes.load(Ordering::Acquire));
    let lanes = sh.zonal_pool.lanes_per_zone();
    let mut any_pending = false;
    for l in active_now..lanes {
        let lp = sh.zonal_pool.lane_pool(sh.zone_id, l);
        if lp.free_blocks() < lp.allocated_blocks() {
            any_pending = true;
            break;
        }
    }
    if !any_pending {
        return;
    }
    let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
    if !vault.draining_queue.is_empty() {
        adopted_draining.append(&mut vault.draining_queue);
    }
    let desired = vault.desired_active;
    for (l, slot) in vault
        .bundles
        .iter_mut()
        .enumerate()
        .take(lanes)
        .skip(desired)
    {
        let lp = sh.zonal_pool.lane_pool(sh.zone_id, l);
        if lp.free_blocks() < lp.allocated_blocks()
            && let Some(b) = slot.take()
        {
            adopted_draining.push(b);
        }
    }
}

fn seal_and_finish_bundle<T: SpillSized, P: Processor<T>>(
    bundle: &mut LaneBundle<T, P>,
    quantum: usize,
    metrics: &ZoneMetrics,
) {
    while !bundle.reader.try_seal() {
        let got = bundle
            .reader
            .sweep_active(quantum, true, &mut bundle.processor);
        if got > 0 {
            metrics.rows_drained.fetch_add(got as u64, Ordering::Relaxed);
        } else {
            thread::yield_now();
        }
    }
    loop {
        let got = bundle
            .reader
            .sweep_active(quantum, true, &mut bundle.processor);
        if got > 0 {
            metrics.rows_drained.fetch_add(got as u64, Ordering::Relaxed);
        }
        if got == 0
            && !bundle.reader.has_pending_data()
            && bundle.reader.pool().free_blocks() == bundle.reader.pool().allocated_blocks()
        {
            break;
        }
        if got == 0 {
            thread::yield_now();
        }
    }
    bundle.processor.on_flush();
}

fn maybe_scale_up<T: SpillSized, P: Processor<T>>(
    sh: &ZoneShared<T, P>,
    leased_blocks: usize,
    got: usize,
    sat_streak: &mut u32,
    pressure_streak: &mut u32,
) {
    if got >= sh.config.quantum {
        *sat_streak = sat_streak.saturating_add(1);
    } else {
        *sat_streak = 0;
    }
    if got > 0 && leased_blocks >= sh.config.scale_up_leased_blocks {
        *pressure_streak = pressure_streak.saturating_add(1);
    } else {
        *pressure_streak = 0;
    }

    if (*sat_streak >= sh.config.scale_up_saturation_sweeps
        || *pressure_streak >= sh.config.scale_up_pressure_sweeps)
        && usize::from(sh.metrics.active_lanes.load(Ordering::Relaxed)) < sh.config.max_workers
    {
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        if vault.desired_active < sh.config.max_workers {
            vault.desired_active += 1;
            let new_active = vault.desired_active as u16;
            vault.last_scale_change = Instant::now();
            sh.zonal_pool
                .set_active_emitter_lanes(sh.zone_id, new_active);
            sh.metrics.active_lanes.store(new_active, Ordering::Release);
            sh.metrics.scale_ups.fetch_add(1, Ordering::Relaxed);
            sh.vault_cv.notify_all();
        }
        *sat_streak = 0;
        *pressure_streak = 0;
    }
}

fn run_primary_worker<T: SpillSized, P: Processor<T>>(sh: Arc<ZoneShared<T, P>>) {
    let mut exit_guard = WorkerExitGuard {
        sh: sh.clone(),
        clean_exit: false,
    };

    let mut lane0 = {
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        vault.bundles[0].take().expect("lane 0 must exist")
    };
    let mut adopted_draining: Vec<LaneBundle<T, P>> = Vec::new();
    let mut my_flush_id = 0u64;
    let mut empty_streak = 0u32;
    let mut busy_sweeps = 0u32;
    let mut sat_streak = 0u32;
    let mut pressure_streak = 0u32;
    let mut last_idle_flush = Instant::now();
    let quantum = sh.config.quantum;

    while !sh.shutdown.load(Ordering::Acquire) {
        // 1. Handle any pending flush barriers strictly per-ticket in FIFO order.
        while sh.flush_seq.load(Ordering::Acquire) > my_flush_id {
            let ticket_id = my_flush_id + 1;
            {
                let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                if !vault.draining_queue.is_empty() {
                    adopted_draining.append(&mut vault.draining_queue);
                }
            }
            let mut drained = drain_cut_and_flush(&mut lane0, quantum);
            for b in &mut adopted_draining {
                drained += drain_cut_and_flush(b, quantum);
            }
            if drained > 0 {
                sh.metrics
                    .rows_drained
                    .fetch_add(drained as u64, Ordering::Relaxed);
            }
            let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
            ack_flush_locked(&sh, &mut vault, ticket_id, drained);
            my_flush_id = ticket_id;
        }

        // 2. Adopt any draining bundles handed off by parked secondary workers,
        //    plus periodically check dormant lanes for raced residual leases.
        {
            if let Ok(mut vault) = sh.vault.try_lock()
                && !vault.draining_queue.is_empty()
            {
                adopted_draining.append(&mut vault.draining_queue);
            }
        }
        if busy_sweeps.is_multiple_of(64) {
            adopt_dormant_pending(&sh, &mut adopted_draining);
        }

        // 3. Sweep Lane 0.
        let mut got = lane0.reader.sweep_active(quantum, false, &mut lane0.processor);
        if got > 0 {
            sh.metrics
                .rows_drained
                .fetch_add(got as u64, Ordering::Relaxed);
        }

        // 4. Sweep any adopted draining secondary bundles with forced recall until empty.
        let active_now = usize::from(sh.metrics.active_lanes.load(Ordering::Acquire));
        let mut idx = 0;
        while idx < adopted_draining.len() {
            if adopted_draining[idx].lane_id < active_now {
                let reactivated = adopted_draining.swap_remove(idx);
                let lane_id = reactivated.lane_id;
                let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                vault.bundles[lane_id] = Some(reactivated);
                sh.vault_cv.notify_all();
                continue;
            }
            let b = &mut adopted_draining[idx];
            let g = b.reader.sweep_active(quantum, true, &mut b.processor);
            got += g;
            if g > 0 {
                sh.metrics
                    .rows_drained
                    .fetch_add(g as u64, Ordering::Relaxed);
            }
            if g == 0
                && !b.reader.has_pending_data()
                && b.reader.pool().free_blocks() == b.reader.pool().allocated_blocks()
            {
                let mut finished_bundle = adopted_draining.swap_remove(idx);
                finished_bundle.processor.on_flush();
                let lane_id = finished_bundle.lane_id;
                let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                vault.bundles[lane_id] = Some(finished_bundle);
                sh.vault_cv.notify_all();
            } else {
                idx += 1;
            }
        }

        // 5. Evaluate elastic scale-up triggers on Lane 0.
        let pool0 = lane0.reader.pool();
        let leased0 = pool0.allocated_blocks().saturating_sub(pool0.free_blocks());
        maybe_scale_up(&sh, leased0, got, &mut sat_streak, &mut pressure_streak);

        // 6. Idle park + periodic `on_idle` on Lane 0 ONLY.
        if got > 0 {
            empty_streak = 0;
            busy_sweeps = busy_sweeps.wrapping_add(1);
        } else {
            empty_streak = empty_streak.saturating_add(1);
            busy_sweeps = 0;
            adopt_dormant_pending(&sh, &mut adopted_draining);
            if !adopted_draining.is_empty() {
                continue;
            }
            if empty_streak <= 16 {
                std::hint::spin_loop();
            } else {
                if last_idle_flush.elapsed() >= sh.config.idle_flush_interval {
                    lane0.processor.on_idle();
                    sh.metrics.idle_flushes.fetch_add(1, Ordering::Relaxed);
                    last_idle_flush = Instant::now();
                }
                if sh.flush_seq.load(Ordering::Acquire) == my_flush_id
                    && !sh.shutdown.load(Ordering::Acquire)
                {
                    let park_dur = sh.config.max_park.min(sh.config.idle_flush_interval);
                    lane0.reader.park_until_data(park_dur);
                }
            }
        }
    }

    // Shutdown: seal & drain Lane 0, adopted draining lanes, any queued draining lanes, and any extra lanes >= max_workers.
    seal_and_finish_bundle(&mut lane0, quantum, &sh.metrics);
    {
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        adopted_draining.append(&mut vault.draining_queue);
    }
    for mut b in adopted_draining {
        seal_and_finish_bundle(&mut b, quantum, &sh.metrics);
        let id = b.lane_id;
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        vault.finished[id] = Some(b.processor);
    }

    let mut extra_lanes = Vec::new();
    {
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        vault.finished[0] = Some(lane0.processor);
        for l in sh.config.max_workers..vault.bundles.len() {
            if let Some(b) = vault.bundles[l].take() {
                extra_lanes.push(b);
            }
        }
    }
    for mut b in extra_lanes {
        seal_and_finish_bundle(&mut b, quantum, &sh.metrics);
        let id = b.lane_id;
        let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
        vault.finished[id] = Some(b.processor);
    }

    exit_guard.clean_exit = true;
}

fn run_elastic_worker<T: SpillSized, P: Processor<T>>(
    sh: Arc<ZoneShared<T, P>>,
    worker_idx: usize,
) {
    let mut exit_guard = WorkerExitGuard {
        sh: sh.clone(),
        clean_exit: false,
    };

    let mut my_flush_id = 0u64;
    let quantum = sh.config.quantum;

    loop {
        // Phase A: Dormant — park on `vault_cv` until activated, flushed, or shut down.
        let mut bundle = {
            let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if sh.shutdown.load(Ordering::Acquire) {
                    if let Some(mut b) = vault.bundles[worker_idx].take() {
                        drop(vault);
                        seal_and_finish_bundle(&mut b, quantum, &sh.metrics);
                        let mut v2 = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                        v2.finished[worker_idx] = Some(b.processor);
                    }
                    exit_guard.clean_exit = true;
                    return;
                }

                // Activate before handling dormant flush skips so an active
                // lane always services flush barriers through Phase B's
                // `drain_cut_and_flush` (running `Processor::on_flush`).
                if worker_idx < vault.desired_active
                    && let Some(b) = vault.bundles[worker_idx].take()
                {
                    break b;
                }

                while sh.flush_seq.load(Ordering::Acquire) > my_flush_id {
                    let ticket_id = my_flush_id + 1;
                    let needs_drain = vault.bundles[worker_idx]
                        .as_mut()
                        .is_some_and(|b| b.reader.has_pending_data());
                    let drained = if needs_drain {
                        let mut b = vault.bundles[worker_idx].take().unwrap();
                        drop(vault);
                        let d = drain_cut_and_flush(&mut b, quantum);
                        vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                        vault.bundles[worker_idx] = Some(b);
                        sh.vault_cv.notify_all();
                        d
                    } else {
                        0
                    };
                    if drained > 0 {
                        sh.metrics
                            .rows_drained
                            .fetch_add(drained as u64, Ordering::Relaxed);
                    }
                    ack_flush_locked(&sh, &mut vault, ticket_id, drained);
                    my_flush_id = ticket_id;
                }

                if sh.shutdown.load(Ordering::Acquire) {
                    if let Some(mut b) = vault.bundles[worker_idx].take() {
                        drop(vault);
                        seal_and_finish_bundle(&mut b, quantum, &sh.metrics);
                        let mut v2 = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                        v2.finished[worker_idx] = Some(b.processor);
                    }
                    exit_guard.clean_exit = true;
                    return;
                }

                if worker_idx < vault.desired_active
                    && let Some(b) = vault.bundles[worker_idx].take()
                {
                    break b;
                }
                vault = sh.vault_cv.wait(vault).unwrap_or_else(|e| e.into_inner());
            }
        };

        // Phase B: Active — sweep our paired LaneBundle until scaled down or shut down.
        let mut empty_streak = 0u32;
        let mut sat_streak = 0u32;
        let mut pressure_streak = 0u32;
        let mut quiet_since: Option<Instant> = None;
        let mut last_idle_flush = Instant::now();

        loop {
            if sh.shutdown.load(Ordering::Acquire) {
                seal_and_finish_bundle(&mut bundle, quantum, &sh.metrics);
                let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                vault.finished[worker_idx] = Some(bundle.processor);
                exit_guard.clean_exit = true;
                return;
            }

            while sh.flush_seq.load(Ordering::Acquire) > my_flush_id {
                let ticket_id = my_flush_id + 1;
                let drained = drain_cut_and_flush(&mut bundle, quantum);
                if drained > 0 {
                    sh.metrics
                        .rows_drained
                        .fetch_add(drained as u64, Ordering::Relaxed);
                }
                let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                ack_flush_locked(&sh, &mut vault, ticket_id, drained);
                my_flush_id = ticket_id;
            }

            let got = bundle
                .reader
                .sweep_active(quantum, false, &mut bundle.processor);
            if got > 0 {
                sh.metrics
                    .rows_drained
                    .fetch_add(got as u64, Ordering::Relaxed);
                empty_streak = 0;
                quiet_since = None;
            } else {
                empty_streak = empty_streak.saturating_add(1);
            }

            let pool = bundle.reader.pool();
            let leased = pool.allocated_blocks().saturating_sub(pool.free_blocks());
            maybe_scale_up(&sh, leased, got, &mut sat_streak, &mut pressure_streak);

            // Check if externally scaled down below us, or if we are the top active lane and quiet.
            let active_now = usize::from(sh.metrics.active_lanes.load(Ordering::Acquire));
            let mut should_scale_down = worker_idx >= active_now;

            if !should_scale_down
                && worker_idx >= sh.config.min_workers
                && worker_idx + 1 == active_now
            {
                if got == 0 && leased <= sh.config.scale_down_leased_blocks {
                    let start = *quiet_since.get_or_insert_with(Instant::now);
                    if start.elapsed() >= sh.config.scale_down_cooldown {
                        let pool0 = sh.zonal_pool.lane_pool(sh.zone_id, 0);
                        let leased0 = pool0.allocated_blocks().saturating_sub(pool0.free_blocks());
                        if leased0 <= sh.config.scale_up_leased_blocks {
                            let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                            if vault.desired_active == worker_idx + 1
                                && vault.desired_active > sh.config.min_workers
                                && vault.last_scale_change.elapsed()
                                    >= sh.config.scale_down_cooldown
                            {
                                vault.desired_active = worker_idx;
                                vault.last_scale_change = Instant::now();
                                sh.zonal_pool
                                    .set_active_emitter_lanes(sh.zone_id, worker_idx as u16);
                                sh.metrics
                                    .active_lanes
                                    .store(worker_idx as u16, Ordering::Release);
                                sh.metrics.scale_downs.fetch_add(1, Ordering::Relaxed);
                                should_scale_down = true;
                            }
                        }
                    }
                } else {
                    quiet_since = None;
                }
            }

            if should_scale_down {
                // Phase C: Draining -> forced-recall sweep + mandatory `on_flush()`.
                let mut drained_clean = false;
                for _ in 0..32 {
                    let g = bundle
                        .reader
                        .sweep_active(quantum, true, &mut bundle.processor);
                    if g > 0 {
                        sh.metrics
                            .rows_drained
                            .fetch_add(g as u64, Ordering::Relaxed);
                    }
                    if g == 0
                        && !bundle.reader.has_pending_data()
                        && bundle.reader.pool().free_blocks()
                            == bundle.reader.pool().allocated_blocks()
                    {
                        drained_clean = true;
                        break;
                    }
                    thread::yield_now();
                }
                bundle.processor.on_flush();
                let mut vault = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                if sh.shutdown.load(Ordering::Acquire) {
                    drop(vault);
                    seal_and_finish_bundle(&mut bundle, quantum, &sh.metrics);
                    let mut v2 = sh.vault.lock().unwrap_or_else(|e| e.into_inner());
                    v2.finished[worker_idx] = Some(bundle.processor);
                    exit_guard.clean_exit = true;
                    return;
                }
                if drained_clean {
                    vault.bundles[worker_idx] = Some(bundle);
                } else {
                    // Hand residual lease to W0 so we never strand rows or hang!
                    vault.draining_queue.push(bundle);
                    sh.zonal_pool.lane_pool(sh.zone_id, 0).wake_reader_if_parked();
                }
                break;
            }

            if got == 0 {
                if empty_streak <= 16 {
                    std::hint::spin_loop();
                } else {
                    if last_idle_flush.elapsed() >= sh.config.idle_flush_interval {
                        bundle.processor.on_idle();
                        sh.metrics.idle_flushes.fetch_add(1, Ordering::Relaxed);
                        last_idle_flush = Instant::now();
                    }
                    if sh.flush_seq.load(Ordering::Acquire) == my_flush_id
                        && !sh.shutdown.load(Ordering::Acquire)
                    {
                        let park_dur = sh.config.max_park.min(sh.config.idle_flush_interval);
                        bundle.reader.park_until_data(park_dur);
                    }
                }
            }
        }
    }
}
