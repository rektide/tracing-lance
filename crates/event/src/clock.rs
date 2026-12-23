//! Pluggable clock trait and fixed-point hardware counter calibration.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Unit carried in `EventSlot::timestamp`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockUnit {
    /// Disabled clock (`NoClock`, always `0`).
    Disabled,
    /// Monotonic nanoseconds since an arbitrary epoch (`InstantClock`, `CalibratedRdtscClock`).
    MonotonicNanos,
    /// Wall-clock microseconds since Unix epoch (`WallClock`).
    WallMicros,
    /// Raw hardware counter ticks requiring [`ClockCalibration`] to convert to nanoseconds.
    RawTicks,
}

/// Immutable, `Copy`, fixed-point calibration parameters converting raw counter
/// ticks into monotonic or Unix epoch nanoseconds.
///
/// Conversion uses overflow-free `u128` fixed-point arithmetic (zero floating-point):
/// `elapsed_ns = ((u128::from(raw.saturating_sub(tsc_base)) * u128::from(mul)) >> shift) as u64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockCalibration {
    pub unit: ClockUnit,
    pub tsc_base: u64,
    pub mono_ns_base: u64,
    /// Unix epoch nanoseconds corresponding to `tsc_base`.
    pub wall_ns_base: u64,
    /// Fixed-point multiplier: `round((1_000_000_000 * 2^shift) / freq_hz)`.
    pub mul: u64,
    /// Fixed-point right shift (normally [`Self::DEFAULT_SHIFT`] = `32`).
    pub shift: u32,
    /// Calibrated nominal counter frequency in Hz (`0` if [`ClockUnit::Disabled`]).
    pub freq_hz: u64,
    /// Minimum observed back-to-back tick delta (counter resolution).
    pub resolution_ticks: u64,
    /// Upper-bound calibration uncertainty in parts per million (`0` for exact hardware registers).
    pub error_ppm: u32,
}

impl ClockCalibration {
    /// Default fixed-point right shift (`32` bits, yielding `< 1 ppb` quantization error
    /// across all standard hardware counter frequencies while keeping `u128` products
    /// mathematically overflow-free for all `u64` inputs).
    pub const DEFAULT_SHIFT: u32 = 32;

    /// Identity 1:1 monotonic nanosecond calibration (for [`InstantClock`] or
    /// monotonic fallbacks).
    #[inline]
    pub const fn identity(wall_ns_base: u64) -> Self {
        Self {
            unit: ClockUnit::MonotonicNanos,
            tsc_base: 0,
            mono_ns_base: 0,
            wall_ns_base,
            mul: 1_u64 << Self::DEFAULT_SHIFT,
            shift: Self::DEFAULT_SHIFT,
            freq_hz: 1_000_000_000,
            resolution_ticks: 1,
            error_ppm: 0,
        }
    }

    /// Construct a `RawTicks` calibration from an exact counter frequency in Hz.
    ///
    /// Falls back to [`Self::identity`] if `freq_hz == 0`.
    pub const fn from_freq_hz(
        freq_hz: u64,
        tsc_base: u64,
        mono_ns_base: u64,
        wall_ns_base: u64,
        resolution_ticks: u64,
        error_ppm: u32,
    ) -> Self {
        if freq_hz == 0 {
            return Self::identity(wall_ns_base);
        }
        Self::from_ratio(
            1_000_000_000,
            freq_hz,
            tsc_base,
            mono_ns_base,
            wall_ns_base,
            resolution_ticks,
            error_ppm,
        )
    }

    /// Construct a `RawTicks` calibration directly from a measured `(dt_ns, dr_ticks)`
    /// pair in `u128` without intermediate floating-point rounding.
    ///
    /// Falls back to [`Self::identity`] if either `dt_ns == 0` or `dr_ticks == 0`.
    pub const fn from_ratio(
        dt_ns: u64,
        dr_ticks: u64,
        tsc_base: u64,
        mono_ns_base: u64,
        wall_ns_base: u64,
        resolution_ticks: u64,
        error_ppm: u32,
    ) -> Self {
        if dt_ns == 0 || dr_ticks == 0 {
            return Self::identity(wall_ns_base);
        }

        let mut shift = Self::DEFAULT_SHIFT;
        let dr = dr_ticks as u128;
        let dt = dt_ns as u128;

        let mul = loop {
            // dt <= u64::MAX and shift <= 32 => (dt << shift) < 2^96, so adding dr/2 never overflows u128.
            let m = ((dt << shift) + (dr / 2)) / dr;
            if m <= u64::MAX as u128 || shift == 0 {
                break if m > u64::MAX as u128 {
                    u64::MAX
                } else {
                    m as u64
                };
            }
            shift -= 1;
        };

        let freq_128 = ((dr * 1_000_000_000_u128) + (dt / 2)) / dt;
        let freq_hz = if freq_128 > u64::MAX as u128 {
            u64::MAX
        } else {
            freq_128 as u64
        };

        Self {
            unit: ClockUnit::RawTicks,
            tsc_base,
            mono_ns_base,
            wall_ns_base,
            mul,
            shift,
            freq_hz,
            resolution_ticks: if resolution_ticks == 0 {
                1
            } else {
                resolution_ticks
            },
            error_ppm,
        }
    }

    /// Returns `true` when monotonic nanosecond conversion is a 1:1 identity no-op.
    #[inline]
    pub const fn is_identity_mono_ns(&self) -> bool {
        matches!(self.unit, ClockUnit::MonotonicNanos | ClockUnit::Disabled)
            && self.tsc_base == 0
            && self.mono_ns_base == 0
            && self.shift < 64
            && self.mul == (1_u64 << self.shift)
    }

    /// Convert a raw counter reading to monotonic nanoseconds since calibration epoch.
    ///
    /// Readings slightly earlier than `tsc_base` clamp cleanly to `mono_ns_base`.
    #[inline]
    pub const fn ticks_to_mono_ns(&self, raw_ticks: u64) -> u64 {
        let delta = raw_ticks.saturating_sub(self.tsc_base);
        let elapsed = ((delta as u128 * self.mul as u128) >> self.shift) as u64;
        self.mono_ns_base.saturating_add(elapsed)
    }

    /// Convert a raw counter reading to Unix epoch nanoseconds (`u64`).
    ///
    /// Supports readings slightly earlier than `tsc_base` by subtracting the
    /// scaled offset from `wall_ns_base` (saturating at `0`).
    #[inline]
    pub const fn ticks_to_unix_ns(&self, raw_ticks: u64) -> u64 {
        if raw_ticks >= self.tsc_base {
            let delta = raw_ticks - self.tsc_base;
            let elapsed = ((delta as u128 * self.mul as u128) >> self.shift) as u64;
            self.wall_ns_base.saturating_add(elapsed)
        } else {
            let delta = self.tsc_base - raw_ticks;
            let before = ((delta as u128 * self.mul as u128) >> self.shift) as u64;
            self.wall_ns_base.saturating_sub(before)
        }
    }

    /// Convert a raw counter reading to signed Unix epoch nanoseconds (`i64`),
    /// suitable for Arrow `Timestamp(Nanosecond, Some("UTC"))`.
    #[inline]
    pub const fn to_wall_ns(&self, raw_ticks: u64) -> i64 {
        let base = self.wall_ns_base as i128;
        let scaled = if raw_ticks >= self.tsc_base {
            let delta = (raw_ticks - self.tsc_base) as u128;
            ((delta * self.mul as u128) >> self.shift) as i128
        } else {
            let delta = (self.tsc_base - raw_ticks) as u128;
            -(((delta * self.mul as u128) >> self.shift) as i128)
        };
        let sum = base + scaled;
        if sum > i64::MAX as i128 {
            i64::MAX
        } else if sum < i64::MIN as i128 {
            i64::MIN
        } else {
            sum as i64
        }
    }

    /// Cross-core safe elapsed duration in nanoseconds between two raw counter readings.
    ///
    /// Uses `saturating_sub` so minor inter-core skew (`end_ticks < start_ticks`)
    /// clamps cleanly to `0` instead of underflowing.
    #[inline]
    pub const fn duration_ns(&self, start_ticks: u64, end_ticks: u64) -> u64 {
        let delta = end_ticks.saturating_sub(start_ticks);
        ((delta as u128 * self.mul as u128) >> self.shift) as u64
    }

    /// Auto-vectorizable batch conversion from raw ticks into monotonic nanoseconds.
    ///
    /// # Panics
    /// Panics if `ticks.len() != out.len()`.
    #[inline]
    pub fn convert_slice_to_mono_ns(&self, ticks: &[u64], out: &mut [u64]) {
        assert_eq!(ticks.len(), out.len());
        if self.is_identity_mono_ns() {
            out.copy_from_slice(ticks);
            return;
        }
        let base = self.tsc_base;
        let mul = u128::from(self.mul);
        let ns_base = self.mono_ns_base;
        if self.shift == Self::DEFAULT_SHIFT {
            if ns_base == 0 {
                for (&raw, dst) in ticks.iter().zip(out.iter_mut()) {
                    let delta = raw.saturating_sub(base);
                    *dst = ((u128::from(delta) * mul) >> 32) as u64;
                }
            } else {
                for (&raw, dst) in ticks.iter().zip(out.iter_mut()) {
                    let delta = raw.saturating_sub(base);
                    *dst = (((u128::from(delta) * mul) >> 32) as u64).saturating_add(ns_base);
                }
            }
        } else {
            let shift = self.shift;
            for (&raw, dst) in ticks.iter().zip(out.iter_mut()) {
                let delta = raw.saturating_sub(base);
                *dst = (((u128::from(delta) * mul) >> shift) as u64).saturating_add(ns_base);
            }
        }
    }

    /// Auto-vectorizable in-place batch conversion from raw ticks into monotonic nanoseconds.
    #[inline]
    pub fn convert_in_place_mono_ns(&self, buf: &mut [u64]) {
        if self.is_identity_mono_ns() {
            return;
        }
        let base = self.tsc_base;
        let mul = u128::from(self.mul);
        let ns_base = self.mono_ns_base;
        if self.shift == Self::DEFAULT_SHIFT {
            if ns_base == 0 {
                for t in buf.iter_mut() {
                    let delta = t.saturating_sub(base);
                    *t = ((u128::from(delta) * mul) >> 32) as u64;
                }
            } else {
                for t in buf.iter_mut() {
                    let delta = t.saturating_sub(base);
                    *t = (((u128::from(delta) * mul) >> 32) as u64).saturating_add(ns_base);
                }
            }
        } else {
            let shift = self.shift;
            for t in buf.iter_mut() {
                let delta = t.saturating_sub(base);
                *t = (((u128::from(delta) * mul) >> shift) as u64).saturating_add(ns_base);
            }
        }
    }

    /// Convert a slice of raw ticks into signed Unix epoch nanosecond (`i64`) timestamps.
    ///
    /// # Panics
    /// Panics if `ticks.len() != out.len()`.
    #[inline]
    pub fn convert_slice_wall_ns(&self, ticks: &[u64], out: &mut [i64]) {
        assert_eq!(ticks.len(), out.len());
        for (&raw, dst) in ticks.iter().zip(out.iter_mut()) {
            *dst = self.to_wall_ns(raw);
        }
    }

    /// Deterministic string metadata pairs for Arrow `Schema::metadata` / Parquet / Lance.
    pub fn to_metadata_pairs(&self) -> [(&'static str, String); 8] {
        [
            ("trace.clock.unit", format!("{:?}", self.unit)),
            ("trace.clock.tsc_base", self.tsc_base.to_string()),
            ("trace.clock.mono_ns_base", self.mono_ns_base.to_string()),
            ("trace.clock.wall_ns_base", self.wall_ns_base.to_string()),
            ("trace.clock.mul", self.mul.to_string()),
            ("trace.clock.shift", self.shift.to_string()),
            ("trace.clock.freq_hz", self.freq_hz.to_string()),
            ("trace.clock.error_ppm", self.error_ppm.to_string()),
        ]
    }
}

pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> u64;

    /// Optional calibration metadata describing how [`Clock::now`] readings
    /// convert to monotonic or Unix epoch nanoseconds.
    #[inline]
    fn calibration(&self) -> Option<ClockCalibration> {
        None
    }
}

/// Zero-overhead disabled clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoClock;

impl Clock for NoClock {
    #[inline]
    fn now(&self) -> u64 {
        0
    }
}

/// Monotonic nanosecond clock anchored at construction time (portable default).
#[derive(Clone, Copy, Debug)]
pub struct InstantClock {
    epoch: Instant,
    wall_ns_base: u64,
}

impl Default for InstantClock {
    fn default() -> Self {
        Self::new()
    }
}

impl InstantClock {
    pub fn new() -> Self {
        let epoch = Instant::now();
        let wall_ns_base = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos().min(u128::from(u64::MAX)) as u64);
        Self {
            epoch,
            wall_ns_base,
        }
    }
}

impl Clock for InstantClock {
    #[inline]
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    #[inline]
    fn calibration(&self) -> Option<ClockCalibration> {
        Some(ClockCalibration::identity(self.wall_ns_base))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_calibration_is_noop() {
        let cal = ClockCalibration::identity(1_700_000_000_000_000_000);
        assert!(cal.is_identity_mono_ns());
        assert_eq!(cal.ticks_to_mono_ns(123_456_789), 123_456_789);
        assert_eq!(
            cal.ticks_to_unix_ns(1_000),
            1_700_000_000_000_001_000
        );
        assert_eq!(cal.duration_ns(100, 250), 150);
        assert_eq!(cal.duration_ns(250, 100), 0);

        let mut buf = [0u64, 42, 999_999];
        cal.convert_in_place_mono_ns(&mut buf);
        assert_eq!(buf, [0, 42, 999_999]);
    }

    #[test]
    fn instant_clock_exposes_identity_calibration() {
        let c = InstantClock::new();
        let cal = c.calibration().expect("InstantClock has calibration");
        assert!(cal.is_identity_mono_ns());
        assert_eq!(cal.unit, ClockUnit::MonotonicNanos);
        assert_eq!(cal.freq_hz, 1_000_000_000);
        assert!(NoClock.calibration().is_none());
        assert!(WallClock.calibration().is_none());
    }

    #[test]
    fn fixed_point_accuracy_and_100_year_overflow_safety() {
        let freqs = [
            24_000_000_u64,
            54_000_000,
            100_000_000,
            1_000_000_000,
            2_400_000_000,
            3_799_998_000,
            5_800_000_000,
        ];
        // 100 years in seconds = 3_155_760_000 s (~3.15576e18 ns < u64::MAX = 1.844e19 ns)
        let hundred_years_s: u128 = 100 * 365 * 86_400 + 25 * 86_400;

        for freq in freqs {
            let cal = ClockCalibration::from_freq_hz(freq, 1_000_000, 0, 1_750_000_000_000_000_000, 1, 0);
            assert_eq!(cal.shift, 32);

            // 1 second check (< 1 ppb = < 1 ns error over 1e9 ns)
            let ns_1s = cal.duration_ns(0, freq);
            assert!(
                ns_1s.abs_diff(1_000_000_000) <= 1,
                "freq={freq}: 1s -> {ns_1s}"
            );

            // 100 year overflow-free check (only when 100y ticks fit in u64; for 5.8 GHz
            // 100y = 1.83e19 ticks < u64::MAX = 1.844e19!)
            let ticks_100y = (hundred_years_s * u128::from(freq)) as u64;
            let expected_ns = (hundred_years_s * 1_000_000_000) as f64;
            let actual_ns = cal.duration_ns(0, ticks_100y) as f64;
            let rel_err = (actual_ns - expected_ns).abs() / expected_ns;
            assert!(
                rel_err < 1e-9,
                "freq={freq}: 100y rel_err={rel_err:.3e} (actual={actual_ns}, expected={expected_ns})"
            );

            // Extreme u64::MAX must never panic
            let _ = cal.ticks_to_mono_ns(u64::MAX);
            let _ = cal.duration_ns(0, u64::MAX);
            let _ = cal.ticks_to_unix_ns(0);
            let _ = cal.ticks_to_unix_ns(u64::MAX);
        }
    }

    #[test]
    fn batch_conversion_matches_scalar_bit_for_bit() {
        let cal = ClockCalibration::from_freq_hz(
            3_800_000_000,
            10_000,
            500,
            1_750_000_000_000_000_000,
            20,
            2,
        );
        let ticks: Vec<u64> = (0..1024u64)
            .map(|i| 9_990u64.saturating_add(i * 123_456))
            .collect();
        let expected: Vec<u64> = ticks.iter().map(|&t| cal.ticks_to_mono_ns(t)).collect();

        let mut out = vec![0u64; ticks.len()];
        cal.convert_slice_to_mono_ns(&ticks, &mut out);
        assert_eq!(out, expected);

        let mut in_place = ticks.clone();
        cal.convert_in_place_mono_ns(&mut in_place);
        assert_eq!(in_place, expected);
    }
}
