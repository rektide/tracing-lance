//! Per-CPU Direct SoA Micro-Tile Engine, Zero-Copy Arrow Conversion, and
//! `tracing` / Direct Front-Ends.
//!
//! # Architecture
//! 1. **Per-CPU Direct SoA Micro-Tiles (`pool`)**: `P` cache-line-isolated
//!    (`#[repr(align(128))]`) `TryLock<Option<Box<SoaTileData>>>` slots indexed by
//!    `trace_cpu_hint::current_cpu_id()` (~0.5 ns glibc `rseq` probe). Active
//!    tiles stay strictly bounded by `P` regardless of thread count, with lazy
//!    slot claiming, origin-bound `pool_id` verification, rollover-only 32-stripe
//!    CAS close fencing, explicit [`SoaTilePool::abort`] reader-failure wakeup,
//!    and armed `Drop` credit recovery.
//! 2. **Zero-Copy Arrow `RecordBatch` Materialization (`convert` + `zero_copy`)**:
//!    in-place `ClockCalibration` timestamp scaling and owner-projected
//!    `Buffer::from_custom_allocation` over immutable `Arc<TileGuard>`, plus
//!    zero-`unsafe` [`detach_record_batch`] for retaining sinks (e.g. Lance
//!    `MemTable`) and headroom-gated optional [`BatchTapSender`] adapters.
//! 3. **Front-Ends (`frontends`)**:
//!    - [`SoaTracingSubscriber`]: zero-`Registry` `tracing::Subscriber`
//!    - [`SoaTracingLayer`]: `tracing_subscriber::Layer` for `Registry` composition
//!    - [`SoaWeaveSpan`] + [`SoaDirectSink`]: 16-byte stack-only native span and
//!      direct typed emitters
//!
//! # Unsafe Isolation
//! `#![deny(unsafe_code)]` is enforced across the entire crate except for one
//! tiny, audited module:
//! - `zero_copy`: owner-projected `arrow_buffer::Buffer::from_custom_allocation`
//!   over `Arc<TileGuard>` (~25 LOC).

#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod zero_copy;

pub mod convert;
pub mod frontends;
pub mod pool;

pub use convert::{
    ArrowConsumerHandle, ArrowConsumerStats, SoaConsumerStats, SoaTileArrowConverter,
    detach_record_batch, headroom_batch_tap, headroom_owned_batch_tap, soa_schema, soa_schema_for,
    spawn_arrow_consumer,
};
pub use frontends::{
    BytesPolicy, CaptureBytes, DropBytes, DropUnknowns, ExtraPolicy, IntPolicy, LosslessTypedExtra,
    SoaDirectSink, SoaTracingLayer, SoaTracingSubscriber, SoaWeaveSpan, StrictInts,
    WidenNonNegativeI64, emit_direct_event, emit_direct_http, emit_direct_mixed, emit_direct_poll,
    emit_direct_scalar, reset_thread_state, set_global_soa_direct, with_local_soa_direct,
};
pub use pool::{
    CallsitePlan, CapacityMode, DeliveryPolicy, EXTRA_STR_CAP, FieldTarget, LEVEL_DEBUG,
    LEVEL_ERROR, LEVEL_INFO, LEVEL_TRACE, LEVEL_WARN, PROMOTED_STR_CAP, QuietSweep, RecvTileResult,
    Refusal, RowWriter, SoaColumnSpec, SoaColumnType, SoaTileData, SoaTilePool, StringCol,
    TILE_ROWS, TileOriginMismatch,
};
pub use trace_arrow::{
    BatchTap, BatchTapHandle, BatchTapLease, BatchTapReceiver, BatchTapSender, BatchTapStats,
    BatchTapStatsSnapshot, CAPTURE_RUN_METADATA_KEY, ExtraValueTag, batch_tap, decode_extra_row,
};
