//! Zero-Copy SoA Circular `FlightRecorder` (`100% safe Rust`).
//!
//! # Two-Tier Architecture over Sealed [`SoaTileData`] Tiles
//! - **Tier 1 (steady state):** Scans contiguous `&tile.levels[..len]` and
//!   `&tile.col_latency_us[..len]` directly in place (SIMD-friendly, zero
//!   allocations, zero callsite lookups) to update live counts and a 32-bucket
//!   log2 latency histogram. Retains the trailing `W` (`pre_trigger_tiles`)
//!   sealed tiles in a bounded circular `VecDeque` and recycles older healthy
//!   tiles directly back to [`SoaTilePool`] via [`SoaTilePool::return_healthy_tile`]
//!   with **0 Arrow `RecordBatch`es and 0 `Arc<TileGuard>` allocations**.
//! - **Tier 2 (anomaly trigger):** When any row has `level >= error_level_threshold`,
//!   `latency_us > latency_threshold`, or manual trigger is armed, drains the
//!   trailing `W` pre-error tiles + trigger tile + `post_trigger_tiles` tail
//!   directly through [`SoaTileArrowConverter::seal_to_record_batch`] into
//!   **zero-copy Arrow `RecordBatch`es**. Every materialized tile automatically
//!   recycles back to [`SoaTilePool`] when its Arrow `Buffer`s drop.

use crate::soa_pool::{
    CapacityMode, RecvTileResult, SoaTileArrowConverter, SoaTileData, SoaTilePool,
};
use arrow_array::RecordBatch;
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use trace_event::{ClockCalibration, Kind};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub const LEVEL_TRACE: u8 = 0;
pub const LEVEL_DEBUG: u8 = 1;
pub const LEVEL_INFO: u8 = 2;
pub const LEVEL_WARN: u8 = 3;
pub const LEVEL_ERROR: u8 = 4;

/// Configuration for [`SoaFlightRecorder`].
#[derive(Clone, Copy, Debug)]
pub struct SoaFlightRecorderConfig {
    /// Trailing healthy tiles (`W`) retained in the circular ring before an anomaly.
    pub pre_trigger_tiles: usize,
    /// Sealed tiles materialized immediately after an anomaly tile.
    pub post_trigger_tiles: usize,
    /// Trigger when any row in a tile has `level >= error_level_threshold`.
    pub error_level_threshold: u8,
    /// Optional latency anomaly trigger (`latency_us > threshold`).
    pub latency_threshold: Option<u64>,
}

impl Default for SoaFlightRecorderConfig {
    fn default() -> Self {
        Self {
            pre_trigger_tiles: 8,
            post_trigger_tiles: 2,
            error_level_threshold: LEVEL_ERROR,
            latency_threshold: None,
        }
    }
}

/// Zero-allocation Tier-1 live metrics & 32-bucket log2 latency histogram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tier1Metrics {
    pub total_events: u64,
    pub error_events: u64,
    pub latency_samples: u64,
    pub latency_anomalies: u64,
    pub latency_sum: u64,
    pub latency_min: u64,
    pub latency_max: u64,
    /// Log2 histogram: bucket `b = (64 - v.leading_zeros()).min(31)`.
    pub log2_buckets: [u64; 32],
}

impl Default for Tier1Metrics {
    fn default() -> Self {
        Self {
            total_events: 0,
            error_events: 0,
            latency_samples: 0,
            latency_anomalies: 0,
            latency_sum: 0,
            latency_min: u64::MAX,
            latency_max: 0,
            log2_buckets: [0; 32],
        }
    }
}

impl Tier1Metrics {
    #[inline(always)]
    fn record_latency(&mut self, v: u64) {
        self.latency_samples += 1;
        self.latency_sum = self.latency_sum.wrapping_add(v);
        if v < self.latency_min {
            self.latency_min = v;
        }
        if v > self.latency_max {
            self.latency_max = v;
        }
        let bucket = (64 - v.leading_zeros()).min(31) as usize;
        self.log2_buckets[bucket] += 1;
    }

    pub fn snapshot(&self) -> Self {
        let mut s = *self;
        if s.latency_samples == 0 {
            s.latency_min = 0;
        }
        s
    }
}

/// Operational statistics returned by [`SoaFlightRecorder`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SoaFlightRecorderStats {
    pub total_rows_ingested: u64,
    pub tiles_ingested: u64,
    pub tiles_recycled_healthy: u64,
    pub triggers_fired: u64,
    pub tiles_materialized: u64,
    pub rows_materialized: u64,
    pub arrow_batches_emitted: u64,
    pub quiet_sweep_tiles: u64,
    pub quiet_sweep_busy_slots: u64,
    pub history_headroom_evictions: u64,
    pub resolved_late_parent_tiles: u64,
    pub unresolved_parent_links: u64,
    pub metrics: Tier1Metrics,
}

/// Zero-copy SoA Circular Flight-Recorder consumer.
pub struct SoaFlightRecorder<F: FnMut(RecordBatch)> {
    config: SoaFlightRecorderConfig,
    effective_pre_trigger_tiles: usize,
    min_write_headroom: Option<usize>,
    pool: Arc<SoaTilePool>,
    converter: SoaTileArrowConverter,
    on_batch: F,
    window: VecDeque<Box<SoaTileData>>,
    post_tail_remaining: usize,
    manual_trigger: Option<Arc<AtomicBool>>,
    max_tile_age: Option<Duration>,
    poll_interval: Duration,
    trigger_pool_sweep: bool,
    exported_open_stamps: HashSet<u64>,
    unresolved_parents: HashSet<u64>,
    metrics: Tier1Metrics,
    total_rows_ingested: u64,
    tiles_ingested: u64,
    tiles_recycled_healthy: u64,
    triggers_fired: u64,
    tiles_materialized: u64,
    rows_materialized: u64,
    quiet_sweep_tiles: u64,
    quiet_sweep_busy_slots: u64,
    history_headroom_evictions: u64,
    resolved_late_parent_tiles: u64,
}

impl<F: FnMut(RecordBatch)> SoaFlightRecorder<F> {
    pub fn new(
        pool: Arc<SoaTilePool>,
        calibration: ClockCalibration,
        config: SoaFlightRecorderConfig,
        on_batch: F,
    ) -> Self {
        let converter = SoaTileArrowConverter::new(Arc::clone(&pool), calibration);
        Self {
            config,
            effective_pre_trigger_tiles: config.pre_trigger_tiles,
            min_write_headroom: None,
            pool,
            converter,
            on_batch,
            window: VecDeque::with_capacity(config.pre_trigger_tiles + 1),
            post_tail_remaining: 0,
            manual_trigger: None,
            max_tile_age: None,
            poll_interval: DEFAULT_POLL_INTERVAL,
            trigger_pool_sweep: false,
            exported_open_stamps: HashSet::new(),
            unresolved_parents: HashSet::new(),
            metrics: Tier1Metrics::default(),
            total_rows_ingested: 0,
            tiles_ingested: 0,
            tiles_recycled_healthy: 0,
            triggers_fired: 0,
            tiles_materialized: 0,
            rows_materialized: 0,
            quiet_sweep_tiles: 0,
            quiet_sweep_busy_slots: 0,
            history_headroom_evictions: 0,
            resolved_late_parent_tiles: 0,
        }
    }

    /// Attach an external `AtomicBool` that arms a manual Tier-2 pin on the next tile.
    pub fn with_manual_trigger(mut self, flag: Arc<AtomicBool>) -> Self {
        self.manual_trigger = Some(flag);
        self
    }

    /// Opt in to a non-sliding maximum age for partial per-CPU tiles in the
    /// background consumer loop ([`Self::run`] / [`Self::spawn`]).
    ///
    /// When set, idle ticks call [`SoaTilePool::rotate_aged_tiles`] at least
    /// every `min(poll_interval, max_age / 2)` so quiet lanes (such as a lone
    /// `ERROR` with no subsequent traffic) become visible automatically without
    /// manual `flush_all()`.
    pub fn with_max_tile_age(mut self, max_age: Duration) -> Self {
        self.max_tile_age = Some(max_age);
        self
    }

    /// Override the maximum idle poll interval used when [`Self::with_max_tile_age`]
    /// is enabled (default `50ms`).
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Opt in to trigger-time quiet-lane sweeping over this recorder's own bound
    /// [`SoaTilePool`].
    ///
    /// Whenever an anomaly triggers Tier-2 export, the recorder immediately
    /// calls [`SoaTilePool::take_quiet_partial_tiles`], records any contended
    /// lanes in [`SoaFlightRecorderStats::quiet_sweep_busy_slots`], and exports
    /// the swept partial tiles directly inside the triggered window before
    /// `post_trigger_tiles` from hot CPUs can crowd them out.
    pub fn with_pool_trigger_sweep(mut self) -> Self {
        self.trigger_pool_sweep = true;
        self
    }

    /// Opt in to trigger-time quiet-lane sweeping over `pool`.
    ///
    /// # Panics
    /// Panics if `pool` does not match the [`SoaTilePool`] bound to this recorder.
    pub fn with_trigger_pool_sweep(self, pool: Arc<SoaTilePool>) -> Self {
        assert_eq!(
            pool.pool_id(),
            self.pool.pool_id(),
            "with_trigger_pool_sweep pool_id {} does not match recorder pool_id {}",
            pool.pool_id(),
            self.pool.pool_id(),
        );
        self.with_pool_trigger_sweep()
    }

    /// Opt in to dynamic capped-pool write-headroom protection derived directly
    /// from this recorder's bound [`SoaTilePool`].
    ///
    /// Uses [`SoaTilePool::available_write_tiles`] as the single ground truth
    /// across active CPU slots, ready queue, retained history, and Arrow
    /// `Arc<TileGuard>` pins (including cloned columns whose tap lease dropped).
    /// Whenever healthy retention would leave fewer than `min_write_headroom`
    /// writable tiles available, oldest healthy history tiles are evicted back
    /// to the pool and counted in [`SoaFlightRecorderStats::history_headroom_evictions`].
    pub fn with_pool_write_headroom(mut self, min_write_headroom: usize) -> Self {
        self.min_write_headroom = Some(min_write_headroom);
        self.effective_pre_trigger_tiles = match self.pool.capacity_mode() {
            CapacityMode::Capped(cap) => self
                .config
                .pre_trigger_tiles
                .min(cap.saturating_sub(min_write_headroom)),
            CapacityMode::Uncapped => self.config.pre_trigger_tiles,
        };
        self
    }

    /// Opt in to dynamic capped-pool write-headroom protection over `pool`.
    ///
    /// # Panics
    /// Panics if `pool` does not match the [`SoaTilePool`] bound to this recorder.
    pub fn with_write_headroom(self, pool: Arc<SoaTilePool>, min_write_headroom: usize) -> Self {
        assert_eq!(
            pool.pool_id(),
            self.pool.pool_id(),
            "with_write_headroom pool_id {} does not match recorder pool_id {}",
            pool.pool_id(),
            self.pool.pool_id(),
        );
        self.with_pool_write_headroom(min_write_headroom)
    }

    /// Effective healthy pre-trigger tile retention limit after any write-headroom clamping.
    pub fn effective_pre_trigger_tiles(&self) -> usize {
        self.effective_pre_trigger_tiles
    }

    /// Configured non-sliding maximum partial tile age, if any.
    pub fn max_tile_age(&self) -> Option<Duration> {
        self.max_tile_age
    }

    /// Manually trigger immediate materialization of the currently buffered pre-error window.
    pub fn trigger_now(&mut self) {
        self.triggers_fired += 1;
        while let Some(pre) = self.window.pop_front() {
            self.materialize_tile(pre);
        }
        self.sweep_quiet_lanes();
        self.post_tail_remaining = self
            .post_tail_remaining
            .max(self.config.post_trigger_tiles);
    }

    pub fn stats(&self) -> SoaFlightRecorderStats {
        SoaFlightRecorderStats {
            total_rows_ingested: self.total_rows_ingested,
            tiles_ingested: self.tiles_ingested,
            tiles_recycled_healthy: self.tiles_recycled_healthy,
            triggers_fired: self.triggers_fired,
            tiles_materialized: self.tiles_materialized,
            rows_materialized: self.rows_materialized,
            arrow_batches_emitted: self.converter.total_batches() as u64,
            quiet_sweep_tiles: self.quiet_sweep_tiles,
            quiet_sweep_busy_slots: self.quiet_sweep_busy_slots,
            history_headroom_evictions: self.history_headroom_evictions,
            resolved_late_parent_tiles: self.resolved_late_parent_tiles,
            unresolved_parent_links: self.unresolved_parents.len() as u64,
            metrics: self.metrics.snapshot(),
        }
    }

    /// Contiguous in-place Tier-1 scan over `&tile.levels[..len]` and `&tile.col_latency_us[..len]`.
    #[inline]
    fn scan_tier1_rows(&mut self, tile: &SoaTileData) -> bool {
        let len = tile.len();
        self.metrics.total_events += len as u64;

        // 1. Contiguous branchless scan of `&levels[..len]` (auto-vectorizable!).
        let err_thresh = self.config.error_level_threshold;
        let mut errs = 0u64;
        for &lvl in tile.levels() {
            errs += u64::from(lvl >= err_thresh);
        }
        self.metrics.error_events += errs;
        let mut anomaly = errs > 0;

        // 2. Contiguous scan of `&col_latency_us[..len]` when populated.
        let (lat_vals, lat_valid, lat_count) = tile.latency_us_slice();
        if lat_count > 0 {
            let lat_thresh = self.config.latency_threshold;
            if lat_count == len {
                for &v in lat_vals {
                    self.metrics.record_latency(v);
                    if let Some(t) = lat_thresh
                        && v > t
                    {
                        self.metrics.latency_anomalies += 1;
                        anomaly = true;
                    }
                }
            } else {
                for (r, &v) in lat_vals.iter().enumerate() {
                    if (lat_valid[r >> 3] & (1u8 << (r & 7))) != 0 {
                        self.metrics.record_latency(v);
                        if let Some(t) = lat_thresh
                            && v > t
                        {
                            self.metrics.latency_anomalies += 1;
                            anomaly = true;
                        }
                    }
                }
            }
        }

        anomaly
    }

    #[inline]
    fn scan_tier1(&mut self, tile: &SoaTileData) -> bool {
        let mut anomaly = self.scan_tier1_rows(tile);
        if let Some(flag) = &self.manual_trigger
            && flag.swap(false, Ordering::AcqRel)
        {
            anomaly = true;
        }
        anomaly
    }

    #[inline]
    fn tile_resolves_unresolved_parent(&self, tile: &SoaTileData) -> bool {
        if self.unresolved_parents.is_empty() {
            return false;
        }
        let open_kind = Kind::Open as u8;
        let kinds = tile.kinds();
        let stamps = tile.stamps();
        for i in 0..tile.len() {
            if kinds[i] == open_kind && self.unresolved_parents.contains(&stamps[i]) {
                return true;
            }
        }
        false
    }

    #[cold]
    fn track_incident_parent_links(&mut self, tile: &SoaTileData) {
        let len = tile.len();
        let open_kind = Kind::Open as u8;
        let err_thresh = self.config.error_level_threshold;
        let lat_thresh = self.config.latency_threshold;
        let stamps = tile.stamps();
        let related = tile.related();
        let kinds = tile.kinds();
        let levels = tile.levels();
        let (lat_vals, lat_valid, lat_count) = tile.latency_us_slice();

        // Pass 1: record exported Open stamps and resolve any pending parents
        // (propagating transitively if the resolved parent itself has an unexported parent).
        for i in 0..len {
            if kinds[i] == open_kind {
                let s = stamps[i];
                self.exported_open_stamps.insert(s);
                if self.unresolved_parents.remove(&s) {
                    let parent_rel = related[i];
                    if parent_rel != 0 && !self.exported_open_stamps.contains(&parent_rel) {
                        self.unresolved_parents.insert(parent_rel);
                    }
                }
            }
        }

        // Pass 2: record any anomalous row's parent `related != 0` that has not
        // yet appeared as an exported Open stamp.
        for i in 0..len {
            let is_err = levels[i] >= err_thresh;
            let is_lat = lat_thresh.is_some_and(|t| {
                lat_count > 0
                    && (lat_count == len || (lat_valid[i >> 3] & (1u8 << (i & 7))) != 0)
                    && lat_vals[i] > t
            });
            if is_err || is_lat {
                let rel = related[i];
                if rel != 0 && !self.exported_open_stamps.contains(&rel) {
                    self.unresolved_parents.insert(rel);
                }
            }
        }
    }

    #[cold]
    fn materialize_tile(&mut self, tile: Box<SoaTileData>) {
        self.track_incident_parent_links(&tile);
        let rows = tile.len() as u64;
        let batch = self.converter.convert(tile);
        self.tiles_materialized += 1;
        self.rows_materialized += rows;
        (self.on_batch)(batch);
    }

    #[cold]
    fn sweep_quiet_lanes(&mut self) {
        if !self.trigger_pool_sweep {
            return;
        }
        let sweep = self.pool.take_quiet_partial_tiles();
        self.quiet_sweep_busy_slots += sweep.busy_slots as u64;
        for tile in sweep.tiles {
            if tile.is_empty() {
                self.pool.return_healthy_tile(tile);
                continue;
            }
            self.quiet_sweep_tiles += 1;
            self.tiles_ingested += 1;
            self.total_rows_ingested += tile.len() as u64;
            let _ = self.scan_tier1_rows(&tile);
            self.materialize_tile(tile);
        }
    }

    #[inline]
    fn enforce_dynamic_write_headroom(&mut self) {
        let Some(min_headroom) = self.min_write_headroom else {
            return;
        };
        while !self.window.is_empty() && self.pool.available_write_tiles() < min_headroom {
            if let Some(old) = self.window.pop_front() {
                self.pool.return_healthy_tile(old);
                self.tiles_recycled_healthy += 1;
                self.history_headroom_evictions += 1;
            }
        }
    }

    /// Ingest one sealed tile from [`SoaTilePool`].
    #[inline]
    pub fn on_tile(&mut self, tile: Box<SoaTileData>) {
        assert_eq!(
            tile.pool_id(),
            self.pool.pool_id(),
            "SoaTileData originated from pool_id {}, expected recorder pool_id {}",
            tile.pool_id(),
            self.pool.pool_id(),
        );
        if tile.is_empty() {
            self.pool.return_healthy_tile(tile);
            return;
        }

        self.tiles_ingested += 1;
        self.total_rows_ingested += tile.len() as u64;

        let anomaly = self.scan_tier1(&tile);

        if anomaly {
            self.triggers_fired += 1;
            // Drain trailing pre-error tiles chronologically (zero duplicates).
            while let Some(pre) = self.window.pop_front() {
                self.materialize_tile(pre);
            }
            self.materialize_tile(tile);
            self.sweep_quiet_lanes();
            self.post_tail_remaining = self
                .post_tail_remaining
                .max(self.config.post_trigger_tiles);
            return;
        }

        if self.post_tail_remaining > 0 {
            self.materialize_tile(tile);
            self.post_tail_remaining -= 1;
            return;
        }

        if self.tile_resolves_unresolved_parent(&tile) {
            self.resolved_late_parent_tiles += 1;
            self.materialize_tile(tile);
            return;
        }

        // Steady-state healthy path: 0 Arrow RecordBatches, 0 Arc<TileGuard>!
        let max_w = self.config.pre_trigger_tiles;
        if max_w == 0 {
            self.pool.return_healthy_tile(tile);
            self.tiles_recycled_healthy += 1;
            return;
        }

        self.enforce_dynamic_write_headroom();
        self.window.push_back(tile);
        while self.window.len() > max_w {
            if let Some(old) = self.window.pop_front() {
                self.pool.return_healthy_tile(old);
                self.tiles_recycled_healthy += 1;
            }
        }
        self.enforce_dynamic_write_headroom();
    }

    /// Drive this flight recorder synchronously until its backing [`SoaTilePool`]
    /// is closed and drained.
    ///
    /// When [`Self::with_max_tile_age`] is configured, idle ticks (and periodic
    /// intervals under load) call [`SoaTilePool::rotate_aged_tiles`] so quiet
    /// partial tiles become visible automatically without manual `flush_all()`.
    pub fn run(mut self) -> SoaFlightRecorderStats {
        if let Some(max_age) = self.max_tile_age {
            let half_age = (max_age / 2).max(Duration::from_micros(500));
            let wait_step = self.poll_interval.min(half_age);
            let mut last_age_check = Instant::now();
            loop {
                match self.pool.recv_tile_timeout(wait_step) {
                    RecvTileResult::Tile(tile) => {
                        self.on_tile(tile);
                        if last_age_check.elapsed() >= wait_step {
                            self.pool.rotate_aged_tiles(max_age);
                            last_age_check = Instant::now();
                        }
                    }
                    RecvTileResult::Timeout => {
                        self.pool.rotate_aged_tiles(max_age);
                        last_age_check = Instant::now();
                        while let Some(tile) = self.pool.try_recv_tile() {
                            self.on_tile(tile);
                        }
                    }
                    RecvTileResult::Closed => break,
                }
            }
        } else {
            while let Some(tile) = self.pool.recv_tile() {
                self.on_tile(tile);
            }
        }
        self.finish()
    }

    /// Recycle any unpinned healthy tiles remaining in the trailing window at shutdown
    /// and clear pending unresolved parent tracking after snapshotting stats.
    pub fn finish(mut self) -> SoaFlightRecorderStats {
        while let Some(tile) = self.window.pop_front() {
            self.pool.return_healthy_tile(tile);
            self.tiles_recycled_healthy += 1;
        }
        let stats = self.stats();
        self.unresolved_parents.clear();
        stats
    }
}

impl<F: FnMut(RecordBatch) + Send + 'static> SoaFlightRecorder<F> {
    /// Spawn a dedicated 1-core OS consumer thread driving this configured
    /// [`SoaFlightRecorder`] over sealed tiles from its backing [`SoaTilePool`].
    pub fn spawn(self) -> JoinHandle<SoaFlightRecorderStats> {
        thread::spawn(move || self.run())
    }
}

impl<F: FnMut(RecordBatch)> Drop for SoaFlightRecorder<F> {
    fn drop(&mut self) {
        while let Some(tile) = self.window.pop_front() {
            self.pool.return_healthy_tile(tile);
        }
    }
}

/// Spawn a dedicated 1-core OS consumer thread driving a [`SoaFlightRecorder`]
/// over sealed tiles from `pool`.
pub fn spawn_flight_recorder_consumer<F>(
    pool: Arc<SoaTilePool>,
    calibration: ClockCalibration,
    config: SoaFlightRecorderConfig,
    on_batch: F,
) -> JoinHandle<SoaFlightRecorderStats>
where
    F: FnMut(RecordBatch) + Send + 'static,
{
    SoaFlightRecorder::new(pool, calibration, config, on_batch).spawn()
}
