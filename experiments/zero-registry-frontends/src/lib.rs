//! Wave 1 Experiment 2: Zero-`Registry` Front-Ends (Axes 4A, 4B, 4C) and
//! Global Allocator Impact (`glibc` vs `mimalloc` vs `tikv-jemallocator`).
//!
//! - [`subscriber::RingweaveSubscriber`] (Axis 4B): direct `tracing::Subscriber`
//!   encoding `trace_event::next_stamp()` straight into `tracing::Id` — zero
//!   `Registry`, zero `sharded-slab`, zero per-span `RwLock`, zero `Box<Tracked>`.
//! - [`native::WeaveSpan`] & [`native::TapSite`] (Axes 4A & 4C): 16-byte stack
//!   span handle, typed scalar/spill direct emitters, and `AtomicU8` dormant probes.
//! - [`bench_harness`]: shared benchmark harness executed identically across
//!   `bench_glibc`, `bench_mimalloc`, and `bench_jemalloc` using isolated
//!   subprocess workers for true `tracing::subscriber::set_global_default`.

#![forbid(unsafe_code)]

pub mod bench_harness;
pub mod native;
pub mod subscriber;
