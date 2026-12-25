//! Zero-copy Column Flight Recorder over graduated [`trace_column`] micro-tiles.
//!
//! # Two-Tier Architecture
//! - **Tier 1 (steady state):** Scans contiguous `&tile.levels()[..len]` and
//!   optional `&tile.latency_us_slice()` directly in place to maintain
//!   [`crate::Tier1Metrics`]. Retains the trailing `budget.pre_trigger_units`
//!   leased `Box<SoaTileData>` tiles in a bounded circular `VecDeque` and
//!   recycles older healthy tiles directly back to [`SoaTilePool`] via
//!   [`SoaTilePool::return_healthy_tile`] with **0 Arrow `RecordBatch`es and
//!   0 `Arc<TileGuard>` allocations**.
//! - **Tier 2 (incident export):** On level/latency anomaly or explicit
//!   [`ColumnFlightRecorder::trigger_now`], materializes the retained
//!   pre-trigger tiles, the trigger tile, optional quiet-lane swept partials,
//!   and `budget.post_trigger_units` tail tiles through
//!   [`SoaTileArrowConverter::convert`] into zero-copy Arrow `RecordBatch`es,
//!   with strictly bounded causal ancestor tracking via
//!   [`crate::BoundedAncestorTracker`].

use crate::policy::{
    BoundedAncestorTracker, IncidentStats, RetentionBudget, Tier1Metrics, TriggerPolicy,
};
use arrow_array::RecordBatch;
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use trace_column::{
    CapacityMode, RecvTileResult, SoaTileArrowConverter, SoaTileData, SoaTilePool,
};
use trace_event::{ClockCalibration, Kind};

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(5);

struct AbortPoolOnUnwind {
    pool: Arc<SoaTilePool>,
    armed: bool,
}

impl Drop for AbortPoolOnUnwind {
    fn drop(&mut self) {
        if self.armed {
            self.pool.abort();
        }
    }
}

/// Configuration for [`ColumnFlightRecorder`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColumnFlightRecorderConfig {
    /// Shared anomaly trigger thresholds.
    pub policy: TriggerPolicy,
    /// Shared retention window and bounded ancestor metadata limits.
    pub budget: RetentionBudget,
}

impl ColumnFlightRecorderConfig {
    pub const fn new(policy: TriggerPolicy, budget: RetentionBudget) -> Self {
        Self { policy, budget }
    }

    pub const fn with_policy(mut self, policy: TriggerPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub const fn with_budget(mut self, budget: RetentionBudget) -> Self {
        self.budget = budget;
        self
    }
}

/// Zero-copy Column Flight Recorder over [`SoaTilePool`].
pub struct ColumnFlightRecorder<F: FnMut(RecordBatch)> {
    config: ColumnFlightRecorderConfig,
    effective_pre_trigger_units: usize,
    min_write_headroom: Option<usize>,
    pool: Arc<SoaTilePool>,
    converter: SoaTileArrowConverter,
    on_batch: F,
    window: VecDeque<Box<SoaTileData>>,
    post_remaining: usize,
    manual_trigger: Option<Arc<AtomicBool>>,
    max_tile_age: Option<Duration>,
    poll_interval: Duration,
    trigger_pool_sweep: bool,
    ancestors: BoundedAncestorTracker,
    metrics: Tier1Metrics,
    stats: IncidentStats,
}

impl<F: FnMut(RecordBatch)> ColumnFlightRecorder<F> {
    /// Create a [`ColumnFlightRecorder`] over `pool`.
    ///
    /// For [`CapacityMode::Capped`] pools, write headroom defaults to `1` free
    /// writable tile so a live recorder retains pre-trigger history without
    /// starving the pool of credit needed to emit a triggering anomaly. Call
    /// [`Self::with_pool_write_headroom`] to raise that reserve or pass `0` to
    /// disable headroom eviction explicitly.
    pub fn new(
        pool: Arc<SoaTilePool>,
        calibration: ClockCalibration,
        config: ColumnFlightRecorderConfig,
        on_batch: F,
    ) -> Self {
        let (min_write_headroom, effective_pre_trigger_units) = match pool.capacity_mode() {
            CapacityMode::Capped(cap) => (
                Some(1),
                config.budget.pre_trigger_units.min(cap.saturating_sub(1)),
            ),
            CapacityMode::Uncapped => (None, config.budget.pre_trigger_units),
        };
        let converter = SoaTileArrowConverter::new(Arc::clone(&pool), calibration);
        Self {
            config,
            effective_pre_trigger_units,
            min_write_headroom,
            pool,
            converter,
            on_batch,
            window: VecDeque::with_capacity(effective_pre_trigger_units + 1),
            post_remaining: 0,
            manual_trigger: None,
            max_tile_age: None,
            poll_interval: DEFAULT_POLL_INTERVAL,
            trigger_pool_sweep: false,
            ancestors: BoundedAncestorTracker::new(
                config.budget.max_tracked_opens,
                config.budget.max_pending_ancestors,
            ),
            metrics: Tier1Metrics::default(),
            stats: IncidentStats::default(),
        }
    }

    /// Attach an external `AtomicBool` that arms a manual Tier-2 trigger.
    pub fn with_manual_trigger(mut self, flag: Arc<AtomicBool>) -> Self {
        self.manual_trigger = Some(flag);
        self
    }

    /// Opt in to a non-sliding maximum age for partial per-CPU tiles in
    /// [`Self::run`] / [`Self::spawn`] so quiet lanes (such as a lone `ERROR`
    /// with no further traffic) become visible automatically.
    pub fn with_max_tile_age(mut self, max_age: Duration) -> Self {
        self.max_tile_age = Some(max_age);
        self
    }

    /// Override the maximum idle poll interval used when [`Self::with_max_tile_age`]
    /// or [`Self::with_manual_trigger`] is enabled (default `5ms`).
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Opt in to trigger-time quiet-lane sweeping over this recorder's bound
    /// [`SoaTilePool`].
    pub fn with_pool_trigger_sweep(mut self) -> Self {
        self.trigger_pool_sweep = true;
        self
    }

    /// Adjust live capped-pool write-headroom protection derived directly from
    /// [`SoaTilePool::available_write_tiles`].
    ///
    /// Capped pools default to `min_write_headroom = 1`; passing `0` disables
    /// headroom eviction explicitly.
    pub fn with_pool_write_headroom(mut self, min_write_headroom: usize) -> Self {
        self.min_write_headroom = (min_write_headroom > 0).then_some(min_write_headroom);
        self.effective_pre_trigger_units = match self.pool.capacity_mode() {
            CapacityMode::Capped(cap) => self
                .config
                .budget
                .pre_trigger_units
                .min(cap.saturating_sub(min_write_headroom)),
            CapacityMode::Uncapped => self.config.budget.pre_trigger_units,
        };
        self
    }

    pub fn config(&self) -> ColumnFlightRecorderConfig {
        self.config
    }

    /// Effective healthy pre-trigger tile retention limit after any write-headroom clamping.
    pub fn effective_pre_trigger_units(&self) -> usize {
        self.effective_pre_trigger_units
    }

    /// Configured non-sliding maximum partial tile age, if any.
    pub fn max_tile_age(&self) -> Option<Duration> {
        self.max_tile_age
    }

    /// Number of healthy sealed tiles currently retained in the pre-trigger window.
    pub fn retained_window_tiles(&self) -> usize {
        self.window.len()
    }

    /// Number of exported `Open` span stamps currently tracked by [`BoundedAncestorTracker`].
    pub fn tracked_opens_len(&self) -> usize {
        self.ancestors.tracked_opens_len()
    }

    /// Number of pending unresolved ancestor stamps currently tracked.
    pub fn unresolved_parents_len(&self) -> usize {
        self.ancestors.unresolved_parents_len()
    }

    pub fn metrics(&self) -> Tier1Metrics {
        self.metrics.snapshot()
    }

    pub fn stats(&self) -> IncidentStats {
        let mut s = self.stats;
        s.batches_exported = self.converter.total_batches() as u64;
        s.unresolved_parent_links = self.ancestors.unresolved_parents_len() as u64;
        s.tracked_opens_evicted = self.ancestors.tracked_opens_evicted();
        s.pending_ancestors_evicted = self.ancestors.pending_ancestors_evicted();
        s.metrics = self.metrics.snapshot();
        s
    }

    /// Immediately materialize the trailing `pre_trigger_units` window and
    /// sweep quiet partial tiles (when [`Self::with_pool_trigger_sweep`] is
    /// enabled), exporting right away even with zero subsequent input.
    pub fn trigger_now(&mut self) {
        self.stats.triggers_fired += 1;
        self.stats.manual_triggers += 1;
        while let Some(pre) = self.window.pop_front() {
            self.materialize_tile(pre);
        }
        self.sweep_quiet_lanes();
        self.post_remaining = self
            .post_remaining
            .max(self.config.budget.post_trigger_units);
    }

    #[inline]
    fn check_manual_trigger(&mut self) {
        if let Some(flag) = &self.manual_trigger
            && flag.load(Ordering::Acquire)
            && flag.swap(false, Ordering::AcqRel)
        {
            self.trigger_now();
        }
    }

    /// Contiguous in-place Tier-1 scan over `&tile.levels()[..len]` and
    /// optional `&tile.latency_us_slice()` (safely skipped when the pool's
    /// schema omits `latency_us`, e.g. `SoaTilePool::envelope_only`).
    #[inline]
    fn scan_tier1_rows(&mut self, tile: &SoaTileData) -> bool {
        let len = tile.len();
        self.metrics.total_events += len as u64;

        let err_thresh = self.config.policy.min_trigger_level;
        let mut errs = 0u64;
        for &lvl in tile.levels() {
            errs += u64::from(lvl >= err_thresh);
        }
        self.metrics.error_events += errs;
        let mut anomaly = errs > 0;

        let (lat_vals, lat_valid, lat_count) = tile.latency_us_slice();
        if lat_count > 0 && !lat_vals.is_empty() {
            let policy = self.config.policy;
            if lat_count == len {
                for &v in lat_vals {
                    self.metrics.record_latency(v);
                    if policy.matches_latency(v) {
                        self.metrics.latency_anomalies += 1;
                        anomaly = true;
                    }
                }
            } else {
                for (r, &v) in lat_vals.iter().enumerate() {
                    if (lat_valid[r >> 3] & (1u8 << (r & 7))) != 0 {
                        self.metrics.record_latency(v);
                        if policy.matches_latency(v) {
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
    fn tile_resolves_pending(&self, tile: &SoaTileData) -> bool {
        if !self.ancestors.has_unresolved_parents() {
            return false;
        }
        let open_kind = Kind::Open as u8;
        let kinds = tile.kinds();
        let stamps = tile.stamps();
        self.ancestors.unit_resolves_pending(
            kinds
                .iter()
                .zip(stamps.iter())
                .filter_map(|(&k, &s)| (k == open_kind).then_some(s)),
        )
    }

    #[cold]
    fn track_tile_ancestors(&mut self, tile: &SoaTileData) {
        let open_kind = Kind::Open as u8;
        let kinds = tile.kinds();
        let stamps = tile.stamps();
        let related = tile.related();
        self.ancestors.note_exported_unit(
            kinds
                .iter()
                .zip(stamps.iter())
                .filter_map(|(&k, &s)| (k == open_kind).then_some(s)),
            related.iter().copied(),
        );
    }

    #[cold]
    fn drain_window_for_unresolved_parents(&mut self) {
        loop {
            if !self.ancestors.has_unresolved_parents() || self.window.is_empty() {
                break;
            }
            let Some(pos) = self
                .window
                .iter()
                .position(|t| self.tile_resolves_pending(t))
            else {
                break;
            };
            if let Some(tile) = self.window.remove(pos) {
                self.stats.resolved_late_parent_units += 1;
                self.materialize_tile(tile);
            }
        }
    }

    #[cold]
    fn materialize_tile(&mut self, tile: Box<SoaTileData>) {
        self.track_tile_ancestors(&tile);
        let rows = tile.len() as u64;
        let batch = self.converter.convert(tile);
        self.stats.rows_exported += rows;
        (self.on_batch)(batch);
    }

    #[cold]
    fn sweep_quiet_lanes(&mut self) {
        if !self.trigger_pool_sweep {
            return;
        }
        let sweep = self.pool.take_quiet_partial_tiles();
        self.stats.quiet_sweep_busy_slots += sweep.busy_slots as u64;
        for tile in sweep.tiles {
            if tile.is_empty() {
                self.pool.return_healthy_tile(tile);
                continue;
            }
            self.stats.quiet_sweep_tiles += 1;
            self.stats.total_rows_ingested += tile.len() as u64;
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
                self.stats.units_recycled_healthy += 1;
                self.stats.history_headroom_evictions += 1;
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

        self.stats.total_rows_ingested += tile.len() as u64;

        let row_anomaly = self.scan_tier1_rows(&tile);
        let manual = self
            .manual_trigger
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire) && flag.swap(false, Ordering::AcqRel));

        if row_anomaly || manual {
            self.stats.triggers_fired += 1;
            if manual {
                self.stats.manual_triggers += 1;
            }
            while let Some(pre) = self.window.pop_front() {
                self.materialize_tile(pre);
            }
            self.materialize_tile(tile);
            self.sweep_quiet_lanes();
            self.post_remaining = self
                .post_remaining
                .max(self.config.budget.post_trigger_units);
            return;
        }

        if self.post_remaining > 0 {
            self.materialize_tile(tile);
            self.post_remaining -= 1;
            return;
        }

        if self.tile_resolves_pending(&tile) {
            self.stats.resolved_late_parent_units += 1;
            self.materialize_tile(tile);
            self.drain_window_for_unresolved_parents();
            return;
        }

        // Steady-state healthy path: 0 Arrow RecordBatches, 0 Arc<TileGuard>.
        if self.config.budget.pre_trigger_units == 0 {
            self.pool.return_healthy_tile(tile);
            self.stats.units_recycled_healthy += 1;
            return;
        }
        if self.effective_pre_trigger_units == 0 {
            self.pool.return_healthy_tile(tile);
            self.stats.units_recycled_healthy += 1;
            self.stats.history_headroom_evictions += 1;
            return;
        }

        let max_w = self.effective_pre_trigger_units;
        self.enforce_dynamic_write_headroom();
        self.window.push_back(tile);
        while self.window.len() > max_w {
            if let Some(old) = self.window.pop_front() {
                self.pool.return_healthy_tile(old);
                self.stats.units_recycled_healthy += 1;
            }
        }
        self.enforce_dynamic_write_headroom();
    }

    /// Drive this flight recorder synchronously until its backing [`SoaTilePool`]
    /// is closed and drained.
    ///
    /// If the export callback panics while running, the pool is aborted during
    /// unwind via [`SoaTilePool::abort`] so blocked
    /// [`trace_column::DeliveryPolicy::Authoritative`] writers wake immediately
    /// and subsequent offers fail with [`trace_column::Refusal::Aborted`].
    pub fn run(mut self) -> IncidentStats {
        let mut abort_guard = AbortPoolOnUnwind {
            pool: Arc::clone(&self.pool),
            armed: true,
        };
        if self.max_tile_age.is_some() || self.manual_trigger.is_some() {
            let base_poll = self.poll_interval.max(Duration::from_micros(500));
            let wait_step = match self.max_tile_age {
                Some(max_age) => {
                    let half_age = (max_age / 2).max(Duration::from_micros(500));
                    base_poll.min(half_age)
                }
                None => base_poll,
            };
            let mut last_age_check = Instant::now();
            loop {
                self.check_manual_trigger();
                match self.pool.recv_tile_timeout(wait_step) {
                    RecvTileResult::Tile(tile) => {
                        self.on_tile(tile);
                        if let Some(max_age) = self.max_tile_age
                            && last_age_check.elapsed() >= wait_step
                        {
                            self.pool.rotate_aged_tiles(max_age);
                            last_age_check = Instant::now();
                        }
                    }
                    RecvTileResult::Timeout => {
                        self.check_manual_trigger();
                        if let Some(max_age) = self.max_tile_age {
                            self.pool.rotate_aged_tiles(max_age);
                            last_age_check = Instant::now();
                            while let Some(tile) = self.pool.try_recv_tile() {
                                self.on_tile(tile);
                            }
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
        let stats = self.finish();
        abort_guard.armed = false;
        stats
    }

    /// Recycle any unpinned healthy tiles remaining in the trailing window and
    /// return the final [`IncidentStats`].
    pub fn finish(mut self) -> IncidentStats {
        self.check_manual_trigger();
        while let Some(tile) = self.window.pop_front() {
            self.pool.return_healthy_tile(tile);
            self.stats.units_recycled_healthy += 1;
        }
        let stats = self.stats();
        self.ancestors.clear_unresolved();
        stats
    }
}

impl<F: FnMut(RecordBatch) + Send + 'static> ColumnFlightRecorder<F> {
    /// Spawn a dedicated OS consumer thread driving this [`ColumnFlightRecorder`]
    /// over sealed tiles from its backing [`SoaTilePool`].
    pub fn spawn(self) -> JoinHandle<IncidentStats> {
        thread::spawn(move || self.run())
    }
}

impl<F: FnMut(RecordBatch)> Drop for ColumnFlightRecorder<F> {
    fn drop(&mut self) {
        while let Some(tile) = self.window.pop_front() {
            self.pool.return_healthy_tile(tile);
        }
    }
}

/// Spawn a dedicated OS consumer thread driving a [`ColumnFlightRecorder`]
/// over sealed tiles from `pool`.
pub fn spawn_column_flight_recorder<F>(
    pool: Arc<SoaTilePool>,
    calibration: ClockCalibration,
    config: ColumnFlightRecorderConfig,
    on_batch: F,
) -> JoinHandle<IncidentStats>
where
    F: FnMut(RecordBatch) + Send + 'static,
{
    ColumnFlightRecorder::new(pool, calibration, config, on_batch).spawn()
}
