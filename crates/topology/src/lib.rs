//! Hardware-aware placement maps, zonal virtual-lane routing, elastic consumer
//! pools, affixed `tracing` front-ends, and an opt-in thread-per-core `compio`
//! proactor adapter.
//!
//! # Architecture
//! The crate keeps its layers cleanly decoupled:
//! 1. [`placement`] — Independent hardware CPU-to-zone mapping (`HardwareTopology`,
//!    `ZoneId`, `ZoneSpec`, `RoutingMode`) and safe affinity/probe wrappers
//!    delegating to `trace-cpu-hint`. Has **zero** dependency on `trace-lease`,
//!    elastic workers, or `compio`, so both Row (`trace-lease`) and Column
//!    (`trace-column`) engines can share it directly.
//! 2. [`zonal`] — Zonal virtual-lane producer routing (`ZonalPool<T>`,
//!    `ZonalCursor`) above `trace_lease::Pool<T>`, resampling CPU locality on
//!    both slot and spill block-grant rollovers and rerouting stale cursors off
//!    retired lanes.
//! 3. [`elastic`] — Per-zone elastic consumer pool (`ElasticZonePool`,
//!    `ElasticConfig`, `TopologyError`) with low-rate lane consolidation,
//!    dormant-lane residual draining, FIFO per-request flush barriers, and RAII
//!    worker panic/stop propagation so flush/shutdown callers never hang.
//! 4. [`frontend`] — Zero-copy-paste [`trace_capture::EmitSink`] integration
//!    (`ZonalEmitSink`, `ZonalTracingSubscriber`, `ZonalTracingLayer`) with
//!    explicit dispositions and accounting (`LocalEmitError`,
//!    `missing_local_binding_drops`, `DropStats`).
//! 5. `compio_core` (`#[cfg(feature = "compio")]`) — Opt-in `!Send`
//!    thread-per-core `compio` cooperative proactor adapter with 0-atomic
//!    `LocalBypass<T>`, cross-core mailbox, reusable `IoBuf` framing, and real
//!    FNV-1a64-checksummed Arrow IPC `RecordBatch` WAL write/readback.
//!
//! Enforces `#![forbid(unsafe_code)]` across the entire crate.

#![forbid(unsafe_code)]

pub mod elastic;
pub mod frontend;
pub mod placement;
pub mod zonal;

#[cfg(feature = "compio")]
pub mod compio_core;

pub use elastic::{
    ElasticConfig, ElasticZonePool, TopologyError, ZoneMetrics, ZoneMetricsSnapshot,
};
pub use frontend::{
    LocalEmitError, MissingLocalBinding, ZonalEmitSink, ZonalTracingLayer, ZonalTracingSubscriber,
    reset_thread_state,
};
pub use placement::{
    HardwareTopology, MAX_CPUS, RoutingMode, RseqInfo, ZoneId, ZoneSpec, allowed_cpus,
    allowed_cpus_bounded, current_cpu_and_node, current_cpu_id, pin_current_thread, possible_cpus,
    probe_rseq,
};
pub use zonal::{ZonalCursor, ZonalPool, zonal_pool};

#[cfg(feature = "compio")]
pub use compio_core::{
    CompioArrowWalProcessor, CompioCoreBundle, CompioCoreControl, CompioCoreStats,
    CompioFlushError, CompioFlushFuture, CompioLocalEndpoint, CompioRawWalProcessor,
    CompioWalWriter, LocalBypass, LocalWalQueue, PollBudget, WAL_FRAME_MAGIC, WAL_HEADER_LEN,
    create_compio_runtime, create_compio_runtime_with_diag, new_compio_core, read_compio_arrow_wal,
    run_compio_drain_loop, run_compio_drain_loop_with_writer, verify_wal_file, yield_now,
};
#[cfg(feature = "compio")]
pub use frontend::{CompioLocalSinkGuard, enter_compio_local_sink, is_compio_local_sink_bound};
