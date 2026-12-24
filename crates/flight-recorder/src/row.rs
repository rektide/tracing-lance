//! Copied-history Row Flight Recorder implementing [`trace_lease::Processor`].
//!
//! # Two-Tier Architecture
//! - **Tier 1 (steady state):** Scans every incoming `&[EventSlot<S>]` slice in
//!   place (zero allocations) for [`crate::TriggerPolicy`] anomalies and live
//!   [`crate::Tier1Metrics`], copying events and lock-step spill bytes into a
//!   bounded circular ring of reusable [`RowBlock`]s. Healthy blocks recycle
//!   with **0 Arrow `RecordBatch`es** and strictly enforced
//!   `budget.max_spill_bytes`.
//! - **Tier 2 (incident export):** On level/latency anomaly or explicit
//!   [`RowFlightRecorder::trigger_now`], drains retained pre-trigger blocks,
//!   materializes the trigger block and `post_trigger_units` tail blocks in
//!   exact chronological order through [`trace_arrow::ArrowProcessor`], and
//!   tracks nested/late parents via [`crate::BoundedAncestorTracker`].

use crate::policy::{
    BoundedAncestorTracker, IncidentStats, RetentionBudget, Tier1Metrics, TriggerPolicy,
};
use arrow_array::RecordBatch;
use std::{
    collections::{HashMap, VecDeque},
    hash::{BuildHasherDefault, Hasher},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_event::{EventSlot, Kind, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields};
use trace_lease::Processor;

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

/// Configuration for [`RowFlightRecorder`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowFlightRecorderConfig {
    /// Maximum number of events per circular history block (default `1_024`, must be `>= 1`).
    pub block_capacity: usize,
    /// Optional pre-allocated spill byte capacity hint per recycled block (default `0`).
    /// Never allows live retained spill bytes to exceed `budget.max_spill_bytes`.
    pub initial_spill_capacity_per_block: usize,
    /// Optional `u64` field name scanned for Tier-1 latency histogram & threshold
    /// (default `Some("latency_us")`).
    pub latency_field: Option<&'static str>,
    /// Shared anomaly trigger thresholds.
    pub policy: TriggerPolicy,
    /// Shared retention window, ancestor bounds, and Row `max_spill_bytes` ceiling.
    pub budget: RetentionBudget,
}

impl Default for RowFlightRecorderConfig {
    fn default() -> Self {
        Self {
            block_capacity: 1_024,
            initial_spill_capacity_per_block: 0,
            latency_field: Some("latency_us"),
            policy: TriggerPolicy::default(),
            budget: RetentionBudget::default(),
        }
    }
}

impl RowFlightRecorderConfig {
    pub const fn with_block_capacity(mut self, block_capacity: usize) -> Self {
        self.block_capacity = block_capacity;
        self
    }

    pub const fn with_policy(mut self, policy: TriggerPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub const fn with_budget(mut self, budget: RetentionBudget) -> Self {
        self.budget = budget;
        self
    }

    pub const fn with_latency_field(mut self, latency_field: Option<&'static str>) -> Self {
        self.latency_field = latency_field;
        self
    }
}

#[derive(Clone, Copy, Debug)]
struct SiteScanPlan {
    is_error: bool,
    latency_idx: Option<u8>,
}

struct RowBlock<S: Copy> {
    events: Vec<EventSlot<S>>,
    spill: Vec<u8>,
    has_anomaly: bool,
}

impl<S: Copy> RowBlock<S> {
    fn new(block_capacity: usize, spill_capacity: usize) -> Self {
        Self {
            events: Vec::with_capacity(block_capacity),
            spill: Vec::with_capacity(spill_capacity),
            has_anomaly: false,
        }
    }

    #[inline]
    fn clear_for_reuse(&mut self, max_spill_bytes: Option<usize>) {
        self.events.clear();
        self.spill.clear();
        if let Some(limit) = max_spill_bytes
            && self.spill.capacity() > limit
        {
            self.spill = Vec::with_capacity(limit.min(4096));
        }
        self.has_anomaly = false;
    }
}

/// Copied-history circular Row Flight Recorder implementing [`Processor<EventSlot<S>>`].
pub struct RowFlightRecorder<S: SiteDescriptor, F: FnMut(RecordBatch)> {
    config: RowFlightRecorderConfig,
    history: VecDeque<RowBlock<S>>,
    current: RowBlock<S>,
    free_blocks: Vec<RowBlock<S>>,
    retained_spill_bytes: usize,
    post_remaining: usize,
    manual_trigger: Option<Arc<AtomicBool>>,
    max_block_age: Option<Duration>,
    current_first_event_at: Option<Instant>,

    site_plans: PtrMap<SiteScanPlan>,
    mru: (usize, SiteScanPlan),
    metrics: Tier1Metrics,
    ancestors: BoundedAncestorTracker,
    stats: IncidentStats,

    arrow: ArrowProcessor<F>,
}

impl<S: SiteDescriptor, F: FnMut(RecordBatch)> RowFlightRecorder<S, F> {
    pub fn new(
        config: RowFlightRecorderConfig,
        known_keys: &[KnownKey],
        arrow_batch_size: usize,
        on_batch: F,
    ) -> Self {
        assert!(config.block_capacity >= 1, "block_capacity must be >= 1");

        let pre_units = config.budget.pre_trigger_units;
        let per_block_spill = match config.budget.max_spill_bytes {
            Some(limit) => config
                .initial_spill_capacity_per_block
                .min(limit / (pre_units + 2).max(1)),
            None => config.initial_spill_capacity_per_block,
        };

        // Pre-allocate `pre_units + 1` free blocks plus `current` so swapping
        // `current` when `history` is full (`pre_units` blocks) performs zero
        // steady-state heap allocations.
        let mut free_blocks = Vec::with_capacity(pre_units + 1);
        for _ in 0..=pre_units {
            free_blocks.push(RowBlock::new(config.block_capacity, per_block_spill));
        }
        let current = RowBlock::new(config.block_capacity, per_block_spill);

        Self {
            config,
            history: VecDeque::with_capacity(pre_units + 1),
            current,
            free_blocks,
            retained_spill_bytes: 0,
            post_remaining: 0,
            manual_trigger: None,
            max_block_age: None,
            current_first_event_at: None,
            site_plans: PtrMap::default(),
            mru: (
                0,
                SiteScanPlan {
                    is_error: false,
                    latency_idx: None,
                },
            ),
            metrics: Tier1Metrics::default(),
            ancestors: BoundedAncestorTracker::new(
                config.budget.max_tracked_opens,
                config.budget.max_pending_ancestors,
            ),
            stats: IncidentStats::default(),
            arrow: ArrowProcessor::new(known_keys, arrow_batch_size, on_batch),
        }
    }

    /// Attach an external `AtomicBool` that triggers immediate window export on
    /// the next batch, flush, or idle callback.
    pub fn with_manual_trigger(mut self, flag: Arc<AtomicBool>) -> Self {
        self.manual_trigger = Some(flag);
        self
    }

    /// Opt in to a non-sliding maximum age for a triggered/post-trigger partial
    /// block when driven by a [`trace_lease::Processor::on_idle`] loop.
    pub fn with_max_block_age(mut self, max_age: Duration) -> Self {
        self.max_block_age = Some(max_age);
        self
    }

    pub fn config(&self) -> RowFlightRecorderConfig {
        self.config
    }

    pub fn metrics(&self) -> Tier1Metrics {
        self.metrics.snapshot()
    }

    pub fn stats(&self) -> IncidentStats {
        let mut s = self.stats;
        s.batches_exported = self.arrow.total_batches() as u64;
        s.unresolved_parent_links = self.ancestors.unresolved_parents_len() as u64;
        s.tracked_opens_evicted = self.ancestors.tracked_opens_evicted();
        s.pending_ancestors_evicted = self.ancestors.pending_ancestors_evicted();
        s.metrics = self.metrics.snapshot();
        s
    }

    /// Current live copied spill bytes retained across history + active partial block.
    /// Strictly bounded by `config.budget.max_spill_bytes` when configured.
    pub fn retained_spill_bytes(&self) -> usize {
        self.retained_spill_bytes
    }

    /// Number of completed healthy blocks currently retained in the pre-trigger ring.
    pub fn retained_history_blocks(&self) -> usize {
        self.history.len()
    }

    /// Number of exported `Open` span stamps currently tracked by [`BoundedAncestorTracker`].
    pub fn tracked_opens_len(&self) -> usize {
        self.ancestors.tracked_opens_len()
    }

    /// Number of pending unresolved ancestor stamps currently tracked.
    pub fn unresolved_parents_len(&self) -> usize {
        self.ancestors.unresolved_parents_len()
    }

    /// Current total heap capacity (bytes) reserved by retained and recycled Row blocks.
    pub fn current_ring_capacity_bytes(&self) -> usize {
        let block_cap = |b: &RowBlock<S>| {
            b.events.capacity() * size_of::<EventSlot<S>>() + b.spill.capacity()
        };
        block_cap(&self.current)
            + self.history.iter().map(block_cap).sum::<usize>()
            + self.free_blocks.iter().map(block_cap).sum::<usize>()
    }

    /// Immediately materialize the trailing `pre_trigger_units` completed
    /// blocks plus any non-empty current partial block, flushing Arrow batches
    /// right away even with zero subsequent input.
    pub fn trigger_now(&mut self) {
        self.stats.triggers_fired += 1;
        self.stats.manual_triggers += 1;

        self.drain_history_to_arrow();

        if !self.current.events.is_empty() {
            let block = self.take_current_block();
            self.retained_spill_bytes -= block.spill.len();
            self.materialize_block(block);
        }

        self.arrow.flush();
        self.post_remaining = self
            .post_remaining
            .max(self.config.budget.post_trigger_units);
    }

    /// Flush any triggered/post-trigger/late-parent partial block, recycle
    /// remaining healthy history blocks, and return the final [`IncidentStats`].
    pub fn finish(mut self) -> IncidentStats {
        self.on_flush();
        while let Some(old) = self.history.pop_front() {
            self.retained_spill_bytes -= old.spill.len();
            self.recycle_block(old);
            self.stats.units_recycled_healthy += 1;
        }
        if !self.current.events.is_empty() {
            let block = self.take_current_block();
            self.retained_spill_bytes -= block.spill.len();
            self.recycle_block(block);
            self.stats.units_recycled_healthy += 1;
        }
        self.stats()
    }

    #[inline]
    fn take_free_block(&mut self) -> RowBlock<S> {
        self.free_blocks.pop().unwrap_or_else(|| {
            RowBlock::new(
                self.config.block_capacity,
                self.config.initial_spill_capacity_per_block,
            )
        })
    }

    #[inline]
    fn take_current_block(&mut self) -> RowBlock<S> {
        self.current_first_event_at = None;
        let fresh = self.take_free_block();
        std::mem::replace(&mut self.current, fresh)
    }

    #[inline]
    fn recycle_block(&mut self, mut block: RowBlock<S>) {
        block.clear_for_reuse(self.config.budget.max_spill_bytes);
        if self.free_blocks.len() <= self.config.budget.pre_trigger_units + 1 {
            self.free_blocks.push(block);
        }
    }

    #[inline]
    fn poll_manual_trigger(&mut self) {
        if let Some(flag) = &self.manual_trigger
            && flag.swap(false, Ordering::AcqRel)
        {
            self.trigger_now();
        }
    }

    #[cold]
    fn compile_site_plan(&self, site: S) -> SiteScanPlan {
        let is_error = self.config.policy.matches_level(site.level_u8());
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
    #[inline]
    fn scan_tier1(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) -> bool {
        let mut anomaly = false;
        let policy = self.config.policy;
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
                    if policy.matches_latency(v) {
                        self.metrics.latency_anomalies += 1;
                        anomaly = true;
                    }
                }
            }
        }
        anomaly
    }

    #[inline]
    fn slice_resolves_pending(&self, events: &[EventSlot<S>]) -> bool {
        if !self.ancestors.has_unresolved_parents() {
            return false;
        }
        self.ancestors.unit_resolves_pending(
            events
                .iter()
                .filter_map(|ev| (ev.kind == Kind::Open).then_some(ev.stamp)),
        )
    }

    #[cold]
    fn materialize_slice(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) {
        if events.is_empty() {
            return;
        }
        self.ancestors.note_exported_unit(
            events
                .iter()
                .filter_map(|ev| (ev.kind == Kind::Open).then_some(ev.stamp)),
            events.iter().map(|ev| ev.related),
        );
        self.arrow.on_batch(events, spill_bytes);
        self.stats.rows_exported += events.len() as u64;
    }

    #[cold]
    fn materialize_block(&mut self, block: RowBlock<S>) {
        self.materialize_slice(&block.events, &block.spill);
        self.recycle_block(block);
    }

    #[cold]
    fn drain_history_to_arrow(&mut self) {
        while let Some(pre) = self.history.pop_front() {
            self.retained_spill_bytes -= pre.spill.len();
            self.materialize_block(pre);
        }
    }

    #[cold]
    fn drain_history_for_unresolved_parents(&mut self) {
        loop {
            if !self.ancestors.has_unresolved_parents() || self.history.is_empty() {
                break;
            }
            let Some(pos) = self
                .history
                .iter()
                .position(|b| self.slice_resolves_pending(&b.events))
            else {
                break;
            };
            if let Some(block) = self.history.remove(pos) {
                self.retained_spill_bytes -= block.spill.len();
                self.stats.resolved_late_parent_units += 1;
                self.materialize_block(block);
            }
        }
    }

    #[cold]
    fn enforce_spill_budget_for_additional(&mut self, additional: usize, limit: usize) {
        while !self.history.is_empty() && self.retained_spill_bytes + additional > limit {
            if let Some(old) = self.history.pop_front() {
                self.retained_spill_bytes -= old.spill.len();
                self.recycle_block(old);
                self.stats.spill_budget_evictions += 1;
                self.stats.units_recycled_healthy += 1;
            }
        }
    }

    #[cold]
    fn evict_all_history_for_spill(&mut self) {
        while let Some(old) = self.history.pop_front() {
            self.retained_spill_bytes -= old.spill.len();
            self.recycle_block(old);
            self.stats.spill_budget_evictions += 1;
            self.stats.units_recycled_healthy += 1;
        }
    }

    fn seal_current_block(&mut self) {
        if self.current.events.is_empty() {
            return;
        }
        let block = self.take_current_block();
        let block_spill = block.spill.len();

        if block.has_anomaly {
            // History was already drained chronologically when `has_anomaly` armed.
            self.retained_spill_bytes -= block_spill;
            self.materialize_block(block);
            if self.post_remaining == 0 {
                self.arrow.flush();
            }
            return;
        }

        if self.post_remaining > 0 {
            self.retained_spill_bytes -= block_spill;
            self.materialize_block(block);
            self.post_remaining -= 1;
            if self.post_remaining == 0 {
                self.arrow.flush();
            }
            return;
        }

        if self.slice_resolves_pending(&block.events) {
            self.retained_spill_bytes -= block_spill;
            self.stats.resolved_late_parent_units += 1;
            self.materialize_block(block);
            self.drain_history_for_unresolved_parents();
            self.arrow.flush();
            return;
        }

        // Steady-state healthy path: 0 Arrow batches built.
        let max_w = self.config.budget.pre_trigger_units;
        if max_w == 0 {
            self.retained_spill_bytes -= block_spill;
            self.recycle_block(block);
            self.stats.units_recycled_healthy += 1;
            return;
        }

        self.history.push_back(block);
        while self.history.len() > max_w {
            if let Some(old) = self.history.pop_front() {
                self.retained_spill_bytes -= old.spill.len();
                self.recycle_block(old);
                self.stats.units_recycled_healthy += 1;
            }
        }
        if let Some(limit) = self.config.budget.max_spill_bytes {
            while self.retained_spill_bytes > limit {
                if let Some(old) = self.history.pop_front() {
                    self.retained_spill_bytes -= old.spill.len();
                    self.recycle_block(old);
                    self.stats.spill_budget_evictions += 1;
                    self.stats.units_recycled_healthy += 1;
                } else {
                    break;
                }
            }
        }
    }
}

impl<S: SiteDescriptor, F: FnMut(RecordBatch)> Processor<EventSlot<S>>
    for RowFlightRecorder<S, F>
{
    #[inline]
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) {
        if events.is_empty() {
            self.poll_manual_trigger();
            return;
        }
        self.stats.total_rows_ingested += events.len() as u64;

        let mut ev_off = 0usize;
        let mut sp_off = 0usize;
        let cap = self.config.block_capacity;
        let max_spill = self.config.budget.max_spill_bytes;

        while ev_off < events.len() {
            let space = cap - self.current.events.len();
            let max_take = (events.len() - ev_off).min(space);

            let (take, sub_spill_len) = if spill_bytes.is_empty() {
                (max_take, 0usize)
            } else if let Some(limit) = max_spill {
                let cur_spill = self.current.spill.len();
                let mut count = 0usize;
                let mut bytes = 0usize;
                while count < max_take {
                    let ev_spill = usize::from(events[ev_off + count].spill_bytes);
                    if cur_spill + bytes + ev_spill > limit {
                        break;
                    }
                    bytes += ev_spill;
                    count += 1;
                }
                if count == 0 {
                    if !self.current.events.is_empty() {
                        self.seal_current_block();
                        continue;
                    }
                    (1, usize::from(events[ev_off].spill_bytes))
                } else {
                    (count, bytes)
                }
            } else {
                let bytes: usize = events[ev_off..ev_off + max_take]
                    .iter()
                    .map(|e| usize::from(e.spill_bytes))
                    .sum();
                (max_take, bytes)
            };

            let sub_events = &events[ev_off..ev_off + take];
            let sub_spill = &spill_bytes[sp_off..sp_off + sub_spill_len];

            // Fast Tier-1 scan in place.
            let anomaly = self.scan_tier1(sub_events, sub_spill);

            // Handle single event whose own spill payload exceeds `max_spill_bytes`.
            if let Some(limit) = max_spill
                && sub_spill_len > limit
            {
                debug_assert!(self.current.events.is_empty());
                if anomaly {
                    self.stats.triggers_fired += 1;
                    self.drain_history_to_arrow();
                    self.materialize_slice(sub_events, sub_spill);
                    self.post_remaining = self
                        .post_remaining
                        .max(self.config.budget.post_trigger_units);
                    if self.post_remaining == 0 {
                        self.arrow.flush();
                    }
                } else if self.post_remaining > 0 {
                    self.materialize_slice(sub_events, sub_spill);
                    self.post_remaining -= 1;
                    if self.post_remaining == 0 {
                        self.arrow.flush();
                    }
                } else if self.slice_resolves_pending(sub_events) {
                    self.stats.resolved_late_parent_units += 1;
                    self.materialize_slice(sub_events, sub_spill);
                    self.drain_history_for_unresolved_parents();
                    self.arrow.flush();
                } else {
                    self.evict_all_history_for_spill();
                    self.stats.spill_budget_evictions += 1;
                    self.stats.units_recycled_healthy += 1;
                }
                ev_off += take;
                sp_off += sub_spill_len;
                continue;
            }

            if anomaly && !self.current.has_anomaly {
                self.stats.triggers_fired += 1;
                self.current.has_anomaly = true;
                // Drain pre-trigger history immediately in chronological order
                // before `current` accumulates further spill bytes.
                self.drain_history_to_arrow();
                self.post_remaining = self
                    .post_remaining
                    .max(self.config.budget.post_trigger_units);
            }

            if let Some(limit) = max_spill
                && sub_spill_len > 0
            {
                self.enforce_spill_budget_for_additional(sub_spill_len, limit);
            }

            if self.current.events.is_empty() && self.max_block_age.is_some() {
                self.current_first_event_at = Some(Instant::now());
            }
            self.current.events.extend_from_slice(sub_events);
            if !sub_spill.is_empty() {
                self.current.spill.extend_from_slice(sub_spill);
                self.retained_spill_bytes += sub_spill_len;
            }

            if let Some(limit) = max_spill {
                debug_assert!(
                    self.retained_spill_bytes <= limit,
                    "retained_spill_bytes={} exceeded max_spill_bytes={limit}",
                    self.retained_spill_bytes
                );
            }

            ev_off += take;
            sp_off += sub_spill_len;

            if self.current.events.len() == cap {
                self.seal_current_block();
            }
        }
        debug_assert_eq!(sp_off, spill_bytes.len());

        self.poll_manual_trigger();
    }

    fn on_flush(&mut self) {
        self.poll_manual_trigger();
        if !self.current.events.is_empty()
            && (self.current.has_anomaly
                || self.post_remaining > 0
                || self.slice_resolves_pending(&self.current.events))
        {
            self.seal_current_block();
        }
        self.arrow.flush();
    }

    fn on_idle(&mut self) {
        self.poll_manual_trigger();
        if let Some(max_age) = self.max_block_age
            && let Some(first_at) = self.current_first_event_at
            && !self.current.events.is_empty()
            && first_at.elapsed() >= max_age
            && (self.current.has_anomaly
                || self.post_remaining > 0
                || self.slice_resolves_pending(&self.current.events))
        {
            self.seal_current_block();
            self.arrow.flush();
        }
    }
}
