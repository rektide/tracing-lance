//! Bounded, two-tier incident flight recorder (`#![forbid(unsafe_code)]`) with
//! one shared incident-selection engine and two distinct retention strategies:
//!
//! - [`policy`]: shared [`TriggerPolicy`], [`RetentionBudget`], zero-allocation
//!   Tier-1 [`Tier1Metrics`] + 32-bucket log2 [`LatencyHistogram`], unified
//!   [`IncidentStats`], and strictly bounded [`BoundedAncestorTracker`].
//! - [`row`]: [`RowFlightRecorder`] implementing [`trace_lease::Processor`] over
//!   copied circular [`trace_event::EventSlot`] history blocks with strictly
//!   enforced `max_spill_bytes` accounting and immediate block-boundary
//!   [`RowFlightRecorder::trigger_now`] export.
//! - [`column`]: [`ColumnFlightRecorder`] retaining leased
//!   [`trace_column::SoaTileData`] micro-tiles with zero Arrow conversion and
//!   zero `Arc<TileGuard>` allocations in steady state, live capped-pool write
//!   headroom protection, trigger-time quiet-lane sweeping, and non-sliding
//!   partial tile age rotation.

#![forbid(unsafe_code)]

pub mod column;
pub mod policy;
pub mod row;

pub use column::{
    ColumnFlightRecorder, ColumnFlightRecorderConfig, spawn_column_flight_recorder,
};
pub use policy::{
    BoundedAncestorTracker, IncidentStats, LEVEL_DEBUG, LEVEL_ERROR, LEVEL_INFO, LEVEL_TRACE,
    LEVEL_WARN, LatencyHistogram, RetentionBudget, Tier1Metrics, TriggerPolicy,
};
pub use row::{RowFlightRecorder, RowFlightRecorderConfig};
