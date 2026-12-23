//! Axis 6: Fixed-memory circular Flight-Recorder ring with Tier-1 live metrics
//! scan and Tier-2 anomaly-triggered pinning into [`ArrowProcessor`].
//!
//! # Two-Tier Architecture
//! - **Tier 1 (steady state):** Every incoming `&[EventSlot<S>]` slice is
//!   scanned in place (~1–2 ns/row) by a zero-allocation metrics + log2
//!   histogram pass and copied into a fixed pre-allocated circular ring of `N`
//!   blocks (`N × block_capacity`). Healthy blocks overwrite the oldest
//!   unpinned slot with **zero Arrow building and zero heap allocations**.
//! - **Tier 2 (anomaly trigger):** When any event matches a trigger condition
//!   (`level >= ERROR`, `latency_us > threshold`, or explicit manual
//!   [`FlightRecorder::trigger_now`]), the recorder pins the trailing `W`
//!   completed pre-trigger blocks plus the trigger block and `post_trigger`
//!   tail blocks, materializing ONLY those blocks in chronological order
//!   through [`ArrowProcessor`] into Arrow `RecordBatch`es.

use arrow_array::RecordBatch;
use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_event::{EventSlot, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields};
use trace_lease::Processor;

pub const LEVEL_TRACE: u8 = 0;
pub const LEVEL_DEBUG: u8 = 1;
pub const LEVEL_INFO: u8 = 2;
pub const LEVEL_WARN: u8 = 3;
pub const LEVEL_ERROR: u8 = 4;

#[derive(Default)]
struct PtrHasher(u64);
impl Hasher for PtrHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!()
    }
    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.0 = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    }
}
type PtrMap<V> = HashMap<usize, V, BuildHasherDefault<PtrHasher>>;

/// Configuration for [`FlightRecorder`].
#[derive(Clone, Copy, Debug)]
pub struct FlightRecorderConfig {
    /// Total fixed blocks in the circular ring (e.g., 64 or 128).
    pub ring_blocks: usize,
    /// Events stored per block (e.g., 1,024).
    pub block_capacity: usize,
    /// Pre-allocated spill byte capacity per block (`0` if events carry no spill).
    pub spill_bytes_per_block: usize,
    /// Number of trailing completed blocks (`W`) pinned before an anomaly block.
    pub pre_trigger_blocks: usize,
    /// Number of completed blocks pinned after an anomaly block.
    pub post_trigger_blocks: usize,
    /// Trigger on any event whose `site.level_u8() >= error_level_threshold`.
    pub error_level_threshold: u8,
    /// Optional `u64` field name to track in Tier-1 histogram & anomaly trigger.
    pub latency_field: Option<&'static str>,
    /// Optional anomaly threshold for `latency_field` (trigger when `val > threshold`).
    pub latency_threshold: Option<u64>,
}

impl FlightRecorderConfig {
    pub fn default_with_blocks(ring_blocks: usize, block_capacity: usize) -> Self {
        Self {
            ring_blocks,
            block_capacity,
            spill_bytes_per_block: 0,
            pre_trigger_blocks: 8.min(ring_blocks.saturating_sub(1)),
            post_trigger_blocks: 2,
            error_level_threshold: LEVEL_ERROR,
            latency_field: Some("latency_us"),
            latency_threshold: None,
        }
    }
}

/// Zero-allocation Tier-1 live metrics & log2 latency histogram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tier1Metrics {
    pub total_events: u64,
    pub error_events: u64,
    pub latency_samples: u64,
    pub latency_anomalies: u64,
    pub latency_sum: u64,
    pub latency_min: u64,
    pub latency_max: u64,
    /// Log2 buckets: bucket `b` counts values with `64 - leading_zeros == b` (clamped to 31).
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
    #[inline]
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlightRecorderStats {
    pub total_events_ingested: u64,
    pub blocks_completed: u64,
    pub blocks_overwritten_healthy: u64,
    pub triggers_fired: u64,
    pub blocks_materialized: u64,
    pub rows_materialized: u64,
    pub arrow_batches_emitted: u64,
    pub ring_memory_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
struct SiteScanPlan {
    is_error: bool,
    latency_idx: Option<u8>,
}

struct RecorderBlock<S: Copy> {
    events: Vec<EventSlot<S>>,
    spill: Vec<u8>,
    block_seq: u64,
    has_anomaly: bool,
    pinned: bool,
    materialized: bool,
}

impl<S: Copy> RecorderBlock<S> {
    fn new(block_capacity: usize, spill_capacity: usize) -> Self {
        Self {
            events: Vec::with_capacity(block_capacity),
            spill: Vec::with_capacity(spill_capacity),
            block_seq: 0,
            has_anomaly: false,
            pinned: false,
            materialized: false,
        }
    }

    #[inline]
    fn clear_for_reuse(&mut self) {
        self.events.clear();
        self.spill.clear();
        self.block_seq = 0;
        self.has_anomaly = false;
        self.pinned = false;
        self.materialized = false;
    }
}

/// Circular Flight-Recorder implementing [`Processor<EventSlot<S>>`].
pub struct FlightRecorder<S: SiteDescriptor, F: FnMut(RecordBatch)> {
    config: FlightRecorderConfig,
    blocks: Vec<RecorderBlock<S>>,
    write_idx: usize,
    next_block_seq: u64,
    post_tail_remaining: usize,

    site_plans: PtrMap<SiteScanPlan>,
    mru: (usize, SiteScanPlan),
    metrics: Tier1Metrics,
    stats: FlightRecorderStats,

    arrow: ArrowProcessor<F>,
    /// Pre-allocated scratch list of ring indices sorted chronologically for pinning.
    pin_order: Vec<(u64, usize)>,
}

impl<S: SiteDescriptor, F: FnMut(RecordBatch)> FlightRecorder<S, F> {
    pub fn new(
        config: FlightRecorderConfig,
        known_keys: &[KnownKey],
        arrow_batch_size: usize,
        on_batch: F,
    ) -> Self {
        assert!(config.ring_blocks >= 2, "ring_blocks must be >= 2");
        assert!(config.block_capacity >= 1, "block_capacity must be >= 1");

        let mut blocks = Vec::with_capacity(config.ring_blocks);
        for _ in 0..config.ring_blocks {
            blocks.push(RecorderBlock::new(
                config.block_capacity,
                config.spill_bytes_per_block,
            ));
        }

        let ring_memory_bytes = config.ring_blocks
            * (config.block_capacity * size_of::<EventSlot<S>>() + config.spill_bytes_per_block);

        let stats = FlightRecorderStats {
            ring_memory_bytes,
            ..FlightRecorderStats::default()
        };

        Self {
            config,
            blocks,
            write_idx: 0,
            next_block_seq: 1,
            post_tail_remaining: 0,
            site_plans: PtrMap::default(),
            mru: (
                0,
                SiteScanPlan {
                    is_error: false,
                    latency_idx: None,
                },
            ),
            metrics: Tier1Metrics::default(),
            stats,
            arrow: ArrowProcessor::new(known_keys, arrow_batch_size, on_batch),
            pin_order: Vec::with_capacity(config.ring_blocks),
        }
    }

    pub fn config(&self) -> FlightRecorderConfig {
        self.config
    }

    pub fn metrics(&self) -> Tier1Metrics {
        self.metrics.snapshot()
    }

    pub fn stats(&self) -> FlightRecorderStats {
        let mut s = self.stats;
        s.arrow_batches_emitted = self.arrow.total_batches() as u64;
        s
    }

    /// Current total heap capacity (bytes) reserved by the fixed circular ring.
    /// Must remain constant across arbitrary healthy traffic volumes.
    pub fn current_ring_capacity_bytes(&self) -> usize {
        self.blocks
            .iter()
            .map(|b| b.events.capacity() * size_of::<EventSlot<S>>() + b.spill.capacity())
            .sum()
    }

    /// Explicitly trigger anomaly pinning on the active window (e.g., from
    /// `SIGUSR1`, admin RPC, or invariant check).
    pub fn trigger_now(&mut self) {
        self.stats.triggers_fired += 1;
        self.blocks[self.write_idx].has_anomaly = true;
        self.post_tail_remaining = self.post_tail_remaining.max(self.config.post_trigger_blocks);
    }

    #[cold]
    fn compile_site_plan(&self, site: S) -> SiteScanPlan {
        let is_error = site.level_u8() >= self.config.error_level_threshold;
        let mut latency_idx = None;
        if let Some(target_field) = self.config.latency_field {
            site.for_each_field(|idx, name| {
                if idx < 255 && name == target_field {
                    latency_idx = Some(idx as u8);
                }
            });
        }
        SiteScanPlan {
            is_error,
            latency_idx,
        }
    }

    #[inline]
    fn plan_for(&mut self, site: S) -> SiteScanPlan {
        let addr = site.ptr_key();
        if self.mru.0 == addr {
            return self.mru.1;
        }
        let plan = if let Some(&p) = self.site_plans.get(&addr) {
            p
        } else {
            let compiled = self.compile_site_plan(site);
            self.site_plans.insert(addr, compiled);
            compiled
        };
        self.mru = (addr, plan);
        plan
    }

    /// Fast Tier-1 scan over a slice of events (~1–2 ns/row in steady state).
    /// Returns `true` if any anomaly trigger fired inside this slice.
    #[inline]
    fn scan_tier1(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) -> bool {
        let mut anomaly = false;
        let latency_threshold = self.config.latency_threshold;
        let mut spill_off = 0usize;

        for ev in events {
            let sb_len = usize::from(ev.spill_bytes);
            let spill_slice = if sb_len > 0 {
                let s = &spill_bytes[spill_off..spill_off + sb_len];
                spill_off += sb_len;
                s
            } else {
                &[]
            };

            self.metrics.total_events += 1;
            let plan = self.plan_for(ev.site);
            if plan.is_error {
                self.metrics.error_events += 1;
                anomaly = true;
            }
            if let Some(lat_idx) = plan.latency_idx {
                let mut lat = None;
                if ev.count >= 1 && ev.idx0 == lat_idx && ev.tag0 == ScalarTag::U64 {
                    lat = Some(ev.v0);
                } else if ev.count >= 2 && ev.idx1 == lat_idx && ev.tag1 == ScalarTag::U64 {
                    lat = Some(ev.v1);
                } else if !spill_slice.is_empty() {
                    decode_spill_fields(spill_slice, |fidx, tag, bytes| {
                        if fidx == lat_idx && tag == SpillTag::U64 && bytes.len() == 8 {
                            lat = Some(u64::from_le_bytes(bytes.try_into().unwrap()));
                        }
                    });
                }
                if let Some(v) = lat {
                    self.metrics.record_latency(v);
                    if let Some(thresh) = latency_threshold
                        && v > thresh
                    {
                        self.metrics.latency_anomalies += 1;
                        anomaly = true;
                    }
                }
            }
        }
        anomaly
    }

    /// Pin and materialize the trailing `pre_trigger_blocks` completed blocks
    /// leading up to `trigger_seq` (inclusive), in exact chronological order,
    /// deduplicating any block already materialized by an earlier overlapping trigger.
    #[cold]
    fn pin_and_materialize_window(&mut self, trigger_seq: u64) {
        let min_seq = trigger_seq.saturating_sub(self.config.pre_trigger_blocks as u64);
        self.pin_order.clear();

        for (idx, block) in self.blocks.iter_mut().enumerate() {
            if block.block_seq != 0
                && block.block_seq >= min_seq
                && block.block_seq <= trigger_seq
                && !block.materialized
                && !block.events.is_empty()
            {
                block.pinned = true;
                self.pin_order.push((block.block_seq, idx));
            }
        }
        self.pin_order.sort_unstable_by_key(|&(seq, _)| seq);

        for i in 0..self.pin_order.len() {
            let idx = self.pin_order[i].1;
            self.materialize_block(idx);
        }
    }

    #[cold]
    fn materialize_block(&mut self, idx: usize) {
        let block = &mut self.blocks[idx];
        if block.materialized || block.events.is_empty() {
            block.pinned = false;
            return;
        }
        let rows = block.events.len() as u64;
        self.arrow.on_batch(&block.events, &block.spill);
        block.materialized = true;
        block.pinned = false;
        self.stats.blocks_materialized += 1;
        self.stats.rows_materialized += rows;
    }

    #[inline]
    fn seal_current_block_and_advance(&mut self) {
        let cur_idx = self.write_idx;
        let seq = self.next_block_seq;
        self.next_block_seq += 1;
        self.stats.blocks_completed += 1;

        self.blocks[cur_idx].block_seq = seq;
        let has_anomaly = self.blocks[cur_idx].has_anomaly;

        if has_anomaly {
            self.pin_and_materialize_window(seq);
        } else if self.post_tail_remaining > 0 {
            self.blocks[cur_idx].pinned = true;
            self.materialize_block(cur_idx);
            self.post_tail_remaining -= 1;
        }

        let next_idx = (cur_idx + 1) % self.blocks.len();
        self.write_idx = next_idx;
        let next_block = &mut self.blocks[next_idx];
        if next_block.block_seq != 0 && !next_block.materialized {
            self.stats.blocks_overwritten_healthy += 1;
        }
        next_block.clear_for_reuse();
    }
}

impl<S: SiteDescriptor, F: FnMut(RecordBatch)> Processor<EventSlot<S>> for FlightRecorder<S, F> {
    #[inline]
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) {
        if events.is_empty() {
            return;
        }
        self.stats.total_events_ingested += events.len() as u64;

        let mut ev_off = 0usize;
        let mut sp_off = 0usize;
        let cap = self.config.block_capacity;

        while ev_off < events.len() {
            let space = cap - self.blocks[self.write_idx].events.len();
            let take = (events.len() - ev_off).min(space);
            let sub_events = &events[ev_off..ev_off + take];

            let sub_spill_len: usize = if spill_bytes.is_empty() {
                0
            } else {
                sub_events.iter().map(|e| usize::from(e.spill_bytes)).sum()
            };
            let sub_spill = &spill_bytes[sp_off..sp_off + sub_spill_len];

            // Tier-1 fast scan in place.
            let anomaly = self.scan_tier1(sub_events, sub_spill);

            let block = &mut self.blocks[self.write_idx];
            block.events.extend_from_slice(sub_events);
            if !sub_spill.is_empty() {
                block.spill.extend_from_slice(sub_spill);
            }
            if anomaly {
                if !block.has_anomaly {
                    self.stats.triggers_fired += 1;
                }
                block.has_anomaly = true;
                self.post_tail_remaining = self
                    .post_tail_remaining
                    .max(self.config.post_trigger_blocks);
            }

            ev_off += take;
            sp_off += sub_spill_len;

            if self.blocks[self.write_idx].events.len() == cap {
                self.seal_current_block_and_advance();
            }
        }
        debug_assert_eq!(sp_off, spill_bytes.len());
    }

    fn on_flush(&mut self) {
        let cur_idx = self.write_idx;
        let has_events = !self.blocks[cur_idx].events.is_empty();
        if has_events {
            if self.blocks[cur_idx].has_anomaly {
                let seq = self.next_block_seq;
                self.next_block_seq += 1;
                self.blocks[cur_idx].block_seq = seq;
                self.pin_and_materialize_window(seq);
                // Advance to a fresh slot so a repeated flush never re-processes this partial block.
                self.write_idx = (cur_idx + 1) % self.blocks.len();
                self.blocks[self.write_idx].clear_for_reuse();
            } else if self.post_tail_remaining > 0 {
                let seq = self.next_block_seq;
                self.next_block_seq += 1;
                self.blocks[cur_idx].block_seq = seq;
                self.blocks[cur_idx].pinned = true;
                self.materialize_block(cur_idx);
                self.post_tail_remaining -= 1;
                self.write_idx = (cur_idx + 1) % self.blocks.len();
                self.blocks[self.write_idx].clear_for_reuse();
            }
        }
        if self.stats.rows_materialized > 0 {
            self.arrow.flush();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{UInt8Type, UInt64Type};
    use trace_event::{DirectSite, Kind, NoClock, direct_event_2};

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

    fn make_ev(site: &'static DirectSite, seq_id: u64, latency_us: u64) -> EventSlot<&'static DirectSite> {
        direct_event_2(
            site,
            &NoClock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, seq_id),
            (1, ScalarTag::U64, latency_us),
        )
    }

    #[test]
    fn healthy_traffic_builds_zero_arrow_batches_with_constant_memory() {
        let cfg = FlightRecorderConfig {
            ring_blocks: 32,
            block_capacity: 1024,
            spill_bytes_per_block: 0,
            pre_trigger_blocks: 8,
            post_trigger_blocks: 2,
            error_level_threshold: LEVEL_ERROR,
            latency_field: Some("latency_us"),
            latency_threshold: Some(100_000),
        };
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let mut batches = Vec::new();
        let mut rec = FlightRecorder::new(cfg, &known, 4096, |b| batches.push(b));
        let initial_cap_bytes = rec.current_ring_capacity_bytes();

        // Ingest 100,000 healthy TRACE/DEBUG events (>3 full laps around the 32-block ring).
        let mut chunk = Vec::with_capacity(256);
        for i in 0..100_000u64 {
            let site = if i % 2 == 0 { &SITE_TRACE } else { &SITE_DEBUG };
            chunk.push(make_ev(site, i, 42 + (i % 50)));
            if chunk.len() == 256 {
                rec.on_batch(&chunk, &[]);
                chunk.clear();
            }
        }
        if !chunk.is_empty() {
            rec.on_batch(&chunk, &[]);
        }
        rec.on_flush();

        let stats = rec.stats();
        let metrics = rec.metrics();
        let final_cap_bytes = rec.current_ring_capacity_bytes();
        drop(rec);

        assert_eq!(batches.len(), 0, "healthy traffic must build 0 Arrow batches");
        assert_eq!(stats.arrow_batches_emitted, 0);
        assert_eq!(stats.rows_materialized, 0);
        assert_eq!(stats.triggers_fired, 0);
        assert_eq!(stats.total_events_ingested, 100_000);
        assert!(stats.blocks_overwritten_healthy >= 60);
        assert_eq!(metrics.total_events, 100_000);
        assert_eq!(metrics.latency_samples, 100_000);
        assert_eq!(metrics.error_events, 0);
        assert_eq!(
            final_cap_bytes,
            initial_cap_bytes,
            "ring memory capacity must remain strictly constant"
        );
    }

    #[test]
    fn single_error_after_50k_trace_events_recovers_full_causal_pre_error_window() {
        const BLOCK_CAP: usize = 1024;
        const PRE_W: usize = 8;
        const POST_W: usize = 2;
        const PRE_HEALTHY: u64 = 50_000;
        const POST_TAIL: u64 = 500;

        let cfg = FlightRecorderConfig {
            ring_blocks: 64,
            block_capacity: BLOCK_CAP,
            spill_bytes_per_block: 0,
            pre_trigger_blocks: PRE_W,
            post_trigger_blocks: POST_W,
            error_level_threshold: LEVEL_ERROR,
            latency_field: Some("latency_us"),
            latency_threshold: None,
        };
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut rec = FlightRecorder::new(cfg, &known, 4096, |b| batches.push(b));
        let initial_cap = rec.current_ring_capacity_bytes();

        // 1. Emit 50,000 TRACE/DEBUG events (IDs 0..50_000).
        let mut buf = Vec::with_capacity(128);
        for i in 0..PRE_HEALTHY {
            let site = if i % 3 == 0 { &SITE_DEBUG } else { &SITE_TRACE };
            buf.push(make_ev(site, i, 10 + (i % 20)));
            if buf.len() == 128 {
                rec.on_batch(&buf, &[]);
                buf.clear();
            }
        }
        if !buf.is_empty() {
            rec.on_batch(&buf, &[]);
            buf.clear();
        }
        assert_eq!(
            rec.stats().arrow_batches_emitted,
            0,
            "no Arrow batches before anomaly"
        );

        // 2. Inject 1 single ERROR event (ID 50_000).
        let err_ev = make_ev(&SITE_ERROR, PRE_HEALTHY, 9_999);
        rec.on_batch(std::slice::from_ref(&err_ev), &[]);

        // 3. Emit 500 post-trigger DEBUG events (IDs 50_001..50_501).
        for i in (PRE_HEALTHY + 1)..=(PRE_HEALTHY + POST_TAIL) {
            buf.push(make_ev(&SITE_DEBUG, i, 15));
            if buf.len() == 128 {
                rec.on_batch(&buf, &[]);
                buf.clear();
            }
        }
        if !buf.is_empty() {
            rec.on_batch(&buf, &[]);
        }
        rec.on_flush();

        let final_cap = rec.current_ring_capacity_bytes();
        let final_stats = rec.stats();
        drop(rec);

        // Ring memory stayed strictly constant!
        assert_eq!(final_cap, initial_cap);
        assert!(!batches.is_empty());

        // Extract every (seq_id, level) from materialized Arrow RecordBatches.
        let mut recovered_ids = Vec::new();
        let mut recovered_errors = Vec::new();
        for batch in &batches {
            let seq_col = batch
                .column_by_name("seq_id")
                .unwrap()
                .as_primitive::<UInt64Type>();
            let lvl_col = batch
                .column_by_name("level")
                .unwrap()
                .as_primitive::<UInt8Type>();
            for row in 0..batch.num_rows() {
                let id = seq_col.value(row);
                let lvl = lvl_col.value(row);
                recovered_ids.push(id);
                if lvl == LEVEL_ERROR {
                    recovered_errors.push(id);
                }
            }
        }

        // Trigger landed in block 49 (0-based block 48: events 49_152..50_176).
        // Trailing W = 8 full pre-trigger blocks are blocks 40..48 (events 40_960..49_152).
        // Post-trigger partial block 50 has events 50_176..50_501.
        let trigger_block_start = (PRE_HEALTHY / BLOCK_CAP as u64) * BLOCK_CAP as u64;
        let expected_start = trigger_block_start - (PRE_W as u64) * (BLOCK_CAP as u64);
        let expected_end = PRE_HEALTHY + POST_TAIL;
        let expected_ids: Vec<u64> = (expected_start..=expected_end).collect();

        assert_eq!(recovered_ids, expected_ids);
        assert_eq!(recovered_errors, vec![PRE_HEALTHY]);
        assert!(recovered_ids.len() > PRE_W * BLOCK_CAP);
        assert_eq!(final_stats.triggers_fired, 1);
    }

    #[test]
    fn latency_spike_and_overlapping_triggers_deduplicate_blocks() {
        let cfg = FlightRecorderConfig {
            ring_blocks: 32,
            block_capacity: 64,
            spill_bytes_per_block: 0,
            pre_trigger_blocks: 4,
            post_trigger_blocks: 1,
            error_level_threshold: LEVEL_ERROR,
            latency_field: Some("latency_us"),
            latency_threshold: Some(5_000),
        };
        let known = [KnownKey::u64("seq_id"), KnownKey::u64("latency_us")];
        let mut batches = Vec::new();
        let mut rec = FlightRecorder::new(cfg, &known, 256, |b| batches.push(b));

        // 10 blocks of 64 events = 640 events; inject latency spike in block 6 and block 7 (overlapping pre-windows!).
        for i in 0..640u64 {
            let lat = if i == 400 || i == 470 { 12_000 } else { 20 };
            let ev = make_ev(&SITE_TRACE, i, lat);
            rec.on_batch(std::slice::from_ref(&ev), &[]);
        }
        rec.on_flush();

        let metrics = rec.metrics();
        drop(rec);

        let mut ids = Vec::new();
        for b in &batches {
            let col = b
                .column_by_name("seq_id")
                .unwrap()
                .as_primitive::<UInt64Type>();
            for r in 0..b.num_rows() {
                ids.push(col.value(r));
            }
        }
        // Strictly increasing with zero duplicates despite overlapping windows!
        assert!(!ids.is_empty());
        for w in ids.windows(2) {
            assert_eq!(w[1], w[0] + 1, "overlapping trigger must never duplicate or drop rows");
        }
        assert!(ids.contains(&400));
        assert!(ids.contains(&470));
        assert_eq!(metrics.latency_anomalies, 2);
    }
}
