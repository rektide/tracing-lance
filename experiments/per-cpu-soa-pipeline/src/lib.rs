//! Wave 2 Experiment 2: End-to-End Per-CPU Direct SoA Micro-Tile Pipeline.
//!
//! Synthesizes Wave 1's highest-impact winners into one cohesive architecture
//! where real, unmodified `tracing::info_span!` / `tracing::info!` macros
//! (with both known-key typed fields and arbitrary dynamic/unknown fields)
//! affix cleanly onto:
//!
//! 1. **Per-CPU Direct SoA Micro-Tiles** (`soa_pool`): `P` cache-line-isolated
//!    `TryLock<Option<Box<SoaTileData>>>` slots indexed by glibc `rseq.cpu_id`
//!    (~0.5 ns probe) -> strictly $O(\text{CPUs})$ active tiles, zero parked-thread
//!    stranding, 1-pass columnar writes directly into 64B-aligned arrays and
//!    contiguous UTF-8 string arenas.
//! 2. **All Three Front-Ends** (`frontends`):
//!    - `SoaTracingSubscriber`: zero-`Registry` `tracing::Subscriber`
//!    - `SoaTracingLayer`: `tracing_subscriber::Layer` for `Registry` composition
//!    - `SoaWeaveSpan` + direct typed emitters: 16B stack span ceiling reference
//! 3. **Zero-Copy Arrow `RecordBatch` Materialization** (`zero_copy`):
//!    in-place `ClockCalibration` timestamp scaling + `Buffer::from_custom_allocation`
//!    backed by `Arc<TileGuard>` so tiles recycle automatically and safely when
//!    the final Arrow `Buffer` drops.
//! 4. **Zero-Copy SoA Circular `FlightRecorder`** (`flight_recorder`):
//!    Tier-1 contiguous slice scan (`&levels[..len]`, `&latency_us[..len]`) with
//!    0 Arrow batches in steady state and Tier-2 zero-copy pre-error window pinning.
//!
//! # Unsafe Isolation
//! `#![deny(unsafe_code)]` is enforced across the entire crate except for one
//! tiny, audited module:
//! - `zero_copy`: `arrow_buffer::Buffer::from_custom_allocation` over `Arc<TileGuard>` (~15 LOC)
//!
//! Low-level CPU-hint probing (`rseq` / `sched_getcpu` / affinity) is delegated
//! to the shared workspace leaf crate `trace-cpu-hint` via `cpu_probe`.

#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod zero_copy;

pub mod cpu_probe;
pub mod flight_recorder;
pub mod frontends;
pub mod soa_pool;

pub use cpu_probe::{
    CpuProbe, HintBackend, RseqProbeInfo, current_cpu_and_node, current_cpu_id, num_logical_cpus,
    pin_current_thread, possible_cpus, probe, probe_rseq,
};
pub use flight_recorder::{
    LEVEL_DEBUG, LEVEL_ERROR, LEVEL_INFO, LEVEL_TRACE, LEVEL_WARN, SoaFlightRecorder,
    SoaFlightRecorderConfig, SoaFlightRecorderStats, Tier1Metrics,
    spawn_flight_recorder_consumer,
};
pub use frontends::{
    BytesPolicy, CaptureBytes, DropBytes, DropUnknowns, ExtraPolicy, IntPolicy, LosslessTypedExtra,
    SoaDirectSink, SoaTracingLayer, SoaTracingSubscriber, SoaWeaveSpan, StrictInts,
    WidenNonNegativeI64, emit_direct_http, emit_direct_mixed, emit_direct_poll, emit_direct_scalar,
    reset_thread_state, set_global_soa_direct, with_local_soa_direct,
};
pub use soa_pool::{
    CallsitePlan, CapacityMode, DeliveryPolicy, FieldTarget, QuietSweep, RecvTileResult, Refusal,
    SoaColumnSpec, SoaColumnType, SoaConsumerStats, SoaTileArrowConverter, SoaTileData,
    SoaTilePool, TILE_ROWS, TileOriginMismatch, headroom_batch_tap, headroom_owned_batch_tap,
    soa_schema, soa_schema_for, spawn_arrow_consumer,
};
pub use trace_arrow::{
    BatchTap, BatchTapHandle, BatchTapLease, BatchTapReceiver, BatchTapSender, BatchTapStats,
    BatchTapStatsSnapshot, ExtraValueTag, batch_tap, decode_extra_row,
};
