//! Pluggable clock abstraction for event timestamping.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub trait Clock: Send + Sync + 'static {
    /// Sample a timestamp in clock-defined units (nanoseconds for `InstantClock`,
    /// microseconds since Unix epoch for `WallClock`, 0 for `NoClock`).
    fn now(&self) -> u64;
}

/// Zero-overhead disabled clock (useful as a control baseline).
#[derive(Clone, Copy, Debug, Default)]
pub struct NoClock;

impl Clock for NoClock {
    #[inline]
    fn now(&self) -> u64 {
        0
    }
}

/// Monotonic nanosecond clock anchored at construction time (clean portable default).
#[derive(Clone, Copy, Debug)]
pub struct InstantClock {
    epoch: Instant,
}

impl Default for InstantClock {
    fn default() -> Self {
        Self::new()
    }
}

impl InstantClock {
    pub fn new() -> Self {
        Self {
            epoch: Instant::now(),
        }
    }
}

impl Clock for InstantClock {
    #[inline]
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }
}

/// Wall-clock microseconds since Unix epoch.
#[derive(Clone, Copy, Debug, Default)]
pub struct WallClock;

impl Clock for WallClock {
    #[inline]
    fn now(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_micros() as u64)
    }
}
