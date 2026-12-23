//! Option 2 probing crate (`#![forbid(unsafe_code)]`) investigating:
//! - `clock`: Pluggable clock trait (`NoClock`, `InstantClock`, `WallClock`)
//! - `pool`: Growable `boxcar::Vec` leasing service over paired `(rtrb<EventSlot>, rtrb<u8>)`
//!   blocks (zero-alloc spill!), dual delivery (`try_emit` vs `emit_blocking`),
//!   `reader_parked` futex/condvar wakeup, and finite `cut()` flush barriers.
//! - `event`: 64-byte `EventSlot` (with timestamp + paired spill length) supporting
//!   both a `tracing::Layer` and a direct non-`tracing` typed emitter.
//! - `driver`: Pluggable OS-thread driver strategies (`FixedPoll`, `AdaptiveBackoff`,
//!   `ParkedWake`) with synchronous `flush()` cut receipts and `shutdown()`.
//! - `arrow`: Zero-copy Arrow `RecordBatch` builder decoding paired `rtrb<u8>`
//!   spill slices directly into typed/dictionary columns, plus multi-shard scaling.

pub mod arrow;
pub mod clock;
pub mod driver;
pub mod event;
pub mod pool;

#[cfg(test)]
mod tests;
