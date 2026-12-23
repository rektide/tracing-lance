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

use crate::soa_pool::{SoaTileArrowConverter, SoaTileData, SoaTilePool};
use arrow_array::RecordBatch;
use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
};
use trace_event::ClockCalibration;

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
    pub metrics: Tier1Metrics,
}

/// Zero-copy SoA Circular Flight-Recorder consumer.
pub struct SoaFlightRecorder<F: FnMut(RecordBatch)> {
    config: SoaFlightRecorderConfig,
    pool: Arc<SoaTilePool>,
    converter: SoaTileArrowConverter,
    on_batch: F,
    window: VecDeque<Box<SoaTileData>>,
    post_tail_remaining: usize,
    manual_trigger: Option<Arc<AtomicBool>>,
    metrics: Tier1Metrics,
    total_rows_ingested: u64,
    tiles_ingested: u64,
    tiles_recycled_healthy: u64,
    triggers_fired: u64,
    tiles_materialized: u64,
    rows_materialized: u64,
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
            pool,
            converter,
            on_batch,
            window: VecDeque::with_capacity(config.pre_trigger_tiles + 1),
            post_tail_remaining: 0,
            manual_trigger: None,
            metrics: Tier1Metrics::default(),
            total_rows_ingested: 0,
            tiles_ingested: 0,
            tiles_recycled_healthy: 0,
            triggers_fired: 0,
            tiles_materialized: 0,
            rows_materialized: 0,
        }
    }

    /// Attach an external `AtomicBool` that arms a manual Tier-2 pin on the next tile.
    pub fn with_manual_trigger(mut self, flag: Arc<AtomicBool>) -> Self {
        self.manual_trigger = Some(flag);
        self
    }

    /// Manually trigger immediate materialization of the currently buffered pre-error window.
    pub fn trigger_now(&mut self) {
        self.triggers_fired += 1;
        while let Some(pre) = self.window.pop_front() {
            self.materialize_tile(pre);
        }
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
            metrics: self.metrics.snapshot(),
        }
    }

    /// Contiguous in-place Tier-1 scan over `&tile.levels[..len]` and `&tile.col_latency_us[..len]`.
    #[inline]
    fn scan_tier1(&mut self, tile: &SoaTileData) -> bool {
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

        if let Some(flag) = &self.manual_trigger
            && flag.swap(false, Ordering::AcqRel)
        {
            anomaly = true;
        }

        anomaly
    }

    #[cold]
    fn materialize_tile(&mut self, tile: Box<SoaTileData>) {
        let rows = tile.len() as u64;
        let batch = self.converter.seal_to_record_batch(tile);
        self.tiles_materialized += 1;
        self.rows_materialized += rows;
        (self.on_batch)(batch);
    }

    /// Ingest one sealed tile from [`SoaTilePool`].
    #[inline]
    pub fn on_tile(&mut self, tile: Box<SoaTileData>) {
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

        // Steady-state healthy path: 0 Arrow RecordBatches, 0 Arc<TileGuard>!
        let w = self.config.pre_trigger_tiles;
        if w == 0 {
            self.pool.return_healthy_tile(tile);
            self.tiles_recycled_healthy += 1;
            return;
        }

        self.window.push_back(tile);
        if self.window.len() > w
            && let Some(old) = self.window.pop_front()
        {
            self.pool.return_healthy_tile(old);
            self.tiles_recycled_healthy += 1;
        }
    }

    /// Recycle any unpinned healthy tiles remaining in the trailing window at shutdown.
    pub fn finish(mut self) -> SoaFlightRecorderStats {
        while let Some(tile) = self.window.pop_front() {
            self.pool.return_healthy_tile(tile);
            self.tiles_recycled_healthy += 1;
        }
        self.stats()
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
    thread::spawn(move || {
        let mut recorder = SoaFlightRecorder::new(Arc::clone(&pool), calibration, config, on_batch);
        while let Some(tile) = pool.recv_tile() {
            recorder.on_tile(tile);
        }
        recorder.finish()
    })
}
