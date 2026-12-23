//! End-to-end 100% safe-Rust (`#![forbid(unsafe_code)]`) prototype combining:
//! - `pool`: Growable `boxcar::Vec` leasing service over `rtrb` blocks with
//!   cache-isolated `TryLock`, zero-copy `visit_slices`, active-bitmask skip,
//!   and emitter-pressure + reader-age recall.
//! - `event`: Deferred-work 64-byte `CompactEvent` storing ONLY the static
//!   `&'static Metadata` pointer + `field.index()` bytes (zero key matching
//!   or schema work at capture time).
//! - `arrow_proc`: Lazy `CallsitePlan` Arrow `RecordBatch` processor encoding
//!   callsites and known keys to compact symbols & typed Arrow columns.
//! - `metrics_proc`: Second independent processor running on the exact same
//!   `visit_slices` pass, skipping irrelevant callsites via `Plan::Skip`.

pub mod arrow_proc;
pub mod event;
pub mod metrics_proc;
pub mod pool;

#[cfg(test)]
mod tests;
