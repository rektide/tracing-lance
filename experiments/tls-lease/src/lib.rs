//! Experiments on cache-respecting block-lease transport over `rtrb`:
//! - `safe_grants`: 100% safe Rust fix to `tls-grants` (cache-line separation,
//!   reader-cached predecessor, zero-copy slice drain, active-bitmask skip).
//! - `hazard_lease`: Zero-RMW emitter hot path via Linux `membarrier` hazard
//!   leases over `rtrb` blocks, backed by a zero-copy growable `boxcar::Vec`
//!   block store with emitter-signaled pressure recall and reader age recall.
//! - `compact`: 64-byte (1-cache-line) compact tracing event with out-of-line
//!   spill vs. 336-byte inline `Observation`.

pub mod compact;
pub mod hazard_lease;
pub mod safe_grants;

#[cfg(test)]
mod tests;
