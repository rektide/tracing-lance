//! Shared incident-selection policy, retention budgets, Tier-1 live metrics,
//! operational statistics, and bounded causal ancestor tracking.

use std::collections::{HashSet, VecDeque};

pub const LEVEL_TRACE: u8 = 0;
pub const LEVEL_DEBUG: u8 = 1;
pub const LEVEL_INFO: u8 = 2;
pub const LEVEL_WARN: u8 = 3;
pub const LEVEL_ERROR: u8 = 4;

/// Shared anomaly-trigger thresholds evaluated during the Tier-1 scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TriggerPolicy {
    /// Trigger on any event with `level >= min_trigger_level` (default [`LEVEL_ERROR`] = `4`).
    pub min_trigger_level: u8,
    /// Optional latency anomaly threshold (trigger when `latency_us > threshold`).
    pub latency_us_threshold: Option<u64>,
}

impl Default for TriggerPolicy {
    fn default() -> Self {
        Self {
            min_trigger_level: LEVEL_ERROR,
            latency_us_threshold: None,
        }
    }
}

impl TriggerPolicy {
    pub const fn new(min_trigger_level: u8, latency_us_threshold: Option<u64>) -> Self {
        Self {
            min_trigger_level,
            latency_us_threshold,
        }
    }

    pub const fn with_latency_us_threshold(mut self, threshold: Option<u64>) -> Self {
        self.latency_us_threshold = threshold;
        self
    }

    #[inline]
    pub const fn matches_level(self, level: u8) -> bool {
        level >= self.min_trigger_level
    }

    #[inline]
    pub const fn matches_latency(self, latency_us: u64) -> bool {
        match self.latency_us_threshold {
            Some(threshold) => latency_us > threshold,
            None => false,
        }
    }
}

/// Shared retention window and metadata memory budgets.
///
/// Window units are completed blocks for [`crate::RowFlightRecorder`] and
/// sealed micro-tiles for [`crate::ColumnFlightRecorder`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionBudget {
    /// Trailing healthy units retained in circular history before a trigger (default `8`).
    pub pre_trigger_units: usize,
    /// Units exported after a triggered unit closes (default `2`).
    pub post_trigger_units: usize,
    /// Maximum exported `Open` span stamps retained in [`BoundedAncestorTracker`]
    /// for causal parent matching (default `16_384`).
    pub max_tracked_opens: usize,
    /// Maximum pending unresolved ancestor stamps tracked concurrently (default `4_096`).
    pub max_pending_ancestors: usize,
    /// Strictly enforced spill byte ceiling across retained Row history blocks
    /// (default `Some(4 * 1024 * 1024)`). Ignored by zero-copy Column retention,
    /// which bounds pool memory via [`crate::ColumnFlightRecorder::with_pool_write_headroom`].
    pub max_spill_bytes: Option<usize>,
}

impl Default for RetentionBudget {
    fn default() -> Self {
        Self {
            pre_trigger_units: 8,
            post_trigger_units: 2,
            max_tracked_opens: 16_384,
            max_pending_ancestors: 4_096,
            max_spill_bytes: Some(4 * 1024 * 1024),
        }
    }
}

impl RetentionBudget {
    pub const fn with_window(mut self, pre_trigger_units: usize, post_trigger_units: usize) -> Self {
        self.pre_trigger_units = pre_trigger_units;
        self.post_trigger_units = post_trigger_units;
        self
    }

    pub const fn with_ancestor_limits(
        mut self,
        max_tracked_opens: usize,
        max_pending_ancestors: usize,
    ) -> Self {
        self.max_tracked_opens = max_tracked_opens;
        self.max_pending_ancestors = max_pending_ancestors;
        self
    }

    pub const fn with_max_spill_bytes(mut self, max_spill_bytes: Option<usize>) -> Self {
        self.max_spill_bytes = max_spill_bytes;
        self
    }
}

/// Zero-allocation 32-bucket log2 latency histogram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyHistogram {
    pub samples: u64,
    pub sum: u64,
    pub min: u64,
    pub max: u64,
    /// Log2 buckets: bucket `b = (64 - value.leading_zeros()).min(31)`.
    pub log2_buckets: [u64; 32],
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self {
            samples: 0,
            sum: 0,
            min: u64::MAX,
            max: 0,
            log2_buckets: [0; 32],
        }
    }
}

impl LatencyHistogram {
    #[inline(always)]
    pub fn record(&mut self, value: u64) {
        self.samples += 1;
        self.sum = self.sum.wrapping_add(value);
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        let bucket = (64 - value.leading_zeros()).min(31) as usize;
        self.log2_buckets[bucket] += 1;
    }

    /// Return a copy with `min` normalized to `0` when `samples == 0`.
    pub fn snapshot(&self) -> Self {
        let mut out = *self;
        if out.samples == 0 {
            out.min = 0;
        }
        out
    }
}

/// Zero-allocation Tier-1 live metrics computed on every ingested row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tier1Metrics {
    pub total_events: u64,
    pub error_events: u64,
    pub latency_anomalies: u64,
    pub latency: LatencyHistogram,
}

impl Tier1Metrics {
    #[inline(always)]
    pub fn record_latency(&mut self, value: u64) {
        self.latency.record(value);
    }

    pub fn snapshot(&self) -> Self {
        Self {
            total_events: self.total_events,
            error_events: self.error_events,
            latency_anomalies: self.latency_anomalies,
            latency: self.latency.snapshot(),
        }
    }
}

/// Unified operational statistics reported by both [`crate::RowFlightRecorder`]
/// and [`crate::ColumnFlightRecorder`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IncidentStats {
    pub total_rows_ingested: u64,
    pub triggers_fired: u64,
    pub manual_triggers: u64,
    pub batches_exported: u64,
    pub rows_exported: u64,
    pub units_recycled_healthy: u64,
    pub history_headroom_evictions: u64,
    pub spill_budget_evictions: u64,
    pub quiet_sweep_tiles: u64,
    pub quiet_sweep_busy_slots: u64,
    pub resolved_late_parent_units: u64,
    pub unresolved_parent_links: u64,
    pub tracked_opens_evicted: u64,
    pub pending_ancestors_evicted: u64,
    pub metrics: Tier1Metrics,
}

/// Strictly bounded tracker for exported `Open` span stamps and unresolved
/// parent links across incident exports.
///
/// Both sets enforce FIFO caps (`max_tracked_opens` and `max_pending_ancestors`)
/// so long-lived processes cannot leak unbounded metadata memory while still
/// accounting every eviction explicitly in [`IncidentStats`].
#[derive(Debug)]
pub struct BoundedAncestorTracker {
    max_tracked_opens: usize,
    max_pending_ancestors: usize,
    exported_opens_order: VecDeque<u64>,
    exported_opens: HashSet<u64>,
    unresolved_order: VecDeque<u64>,
    unresolved_parents: HashSet<u64>,
    tracked_opens_evicted: u64,
    pending_ancestors_evicted: u64,
}

impl BoundedAncestorTracker {
    pub fn new(max_tracked_opens: usize, max_pending_ancestors: usize) -> Self {
        Self {
            max_tracked_opens,
            max_pending_ancestors,
            exported_opens_order: VecDeque::new(),
            exported_opens: HashSet::new(),
            unresolved_order: VecDeque::new(),
            unresolved_parents: HashSet::new(),
            tracked_opens_evicted: 0,
            pending_ancestors_evicted: 0,
        }
    }

    #[inline]
    pub fn max_tracked_opens(&self) -> usize {
        self.max_tracked_opens
    }

    #[inline]
    pub fn max_pending_ancestors(&self) -> usize {
        self.max_pending_ancestors
    }

    #[inline]
    pub fn tracked_opens_len(&self) -> usize {
        self.exported_opens.len()
    }

    #[inline]
    pub fn unresolved_parents_len(&self) -> usize {
        self.unresolved_parents.len()
    }

    #[inline]
    pub fn has_unresolved_parents(&self) -> bool {
        !self.unresolved_parents.is_empty()
    }

    #[inline]
    pub fn tracked_opens_evicted(&self) -> u64 {
        self.tracked_opens_evicted
    }

    #[inline]
    pub fn pending_ancestors_evicted(&self) -> u64 {
        self.pending_ancestors_evicted
    }

    #[inline]
    fn record_open(&mut self, stamp: u64) {
        self.unresolved_parents.remove(&stamp);
        if self.max_tracked_opens == 0 {
            self.tracked_opens_evicted += 1;
            return;
        }
        if self.exported_opens.contains(&stamp) {
            return;
        }
        while self.exported_opens.len() >= self.max_tracked_opens {
            if let Some(oldest) = self.exported_opens_order.pop_front() {
                if self.exported_opens.remove(&oldest) {
                    self.tracked_opens_evicted += 1;
                }
            } else {
                break;
            }
        }
        self.exported_opens.insert(stamp);
        self.exported_opens_order.push_back(stamp);
    }

    #[inline]
    fn record_link(&mut self, related: u64) {
        if related == 0
            || self.exported_opens.contains(&related)
            || self.unresolved_parents.contains(&related)
        {
            return;
        }
        if self.max_pending_ancestors == 0 {
            self.pending_ancestors_evicted += 1;
            return;
        }
        while self.unresolved_parents.len() >= self.max_pending_ancestors {
            if let Some(oldest) = self.unresolved_order.pop_front() {
                if self.unresolved_parents.remove(&oldest) {
                    self.pending_ancestors_evicted += 1;
                }
            } else {
                break;
            }
        }
        self.unresolved_parents.insert(related);
        self.unresolved_order.push_back(related);

        let compact_threshold = self.max_pending_ancestors.saturating_mul(2).saturating_add(64);
        if self.unresolved_order.len() > compact_threshold {
            self.unresolved_order
                .retain(|stamp| self.unresolved_parents.contains(stamp));
        }
    }

    /// Record all exported `Open` stamps and all non-zero `related` parent
    /// links from a materialized unit.
    ///
    /// Pass 1 registers every exported `Open` stamp and resolves any pending
    /// link waiting on it; Pass 2 records every missing `related != 0` link
    /// across all exported rows (including nested `child Open -> root` links)
    /// into the bounded pending-ancestor set.
    #[cold]
    pub fn note_exported_unit(
        &mut self,
        opens: impl Iterator<Item = u64>,
        links: impl Iterator<Item = u64>,
    ) {
        for stamp in opens {
            self.record_open(stamp);
        }
        for rel in links {
            self.record_link(rel);
        }
    }

    /// Returns `true` if any `Open` stamp in a candidate unit resolves a
    /// currently pending unresolved ancestor.
    #[inline]
    pub fn unit_resolves_pending(&self, mut opens: impl Iterator<Item = u64>) -> bool {
        if self.unresolved_parents.is_empty() {
            return false;
        }
        opens.any(|stamp| self.unresolved_parents.contains(&stamp))
    }

    /// Clear pending unresolved parent state without altering eviction counters.
    pub fn clear_unresolved(&mut self) {
        self.unresolved_parents.clear();
        self.unresolved_order.clear();
    }
}
