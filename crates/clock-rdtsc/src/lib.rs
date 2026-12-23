//! Calibrated hardware-counter (`RDTSC` / `CNTVCT_EL0`) clock crate for `trace-event`.
//!
//! # Architecture
//! - **Isolated `unsafe` boundary**: This crate sets `#![deny(unsafe_code)]` and
//!   isolates all ~90 lines of platform intrinsics strictly inside
//!   `#[allow(unsafe_code)] mod arch`. All calibration, fixed-point scaling,
//!   fallback selection, and tests are 100% safe Rust.
//! - **Two hot-path modes**:
//!   - [`RdtscClock`] (and [`StrictRdtscClock`] / [`FastHwClock`]): emit raw `u64`
//!     hardware ticks on producer threads (~4–8 ns) and defer fixed-point scaling
//!     to consumer batches via [`ClockCalibration::convert_in_place_mono_ns`].
//!   - [`CalibratedRdtscClock`]: drop-in replacement for [`InstantClock`] performing
//!     inline `u128` fixed-point scaling (~6–10 ns).
//! - **Zero-panic automatic fallback**: Missing Invariant TSC, unstable Linux
//!   clocksource (`hpet`/`acpi_pm`), trapped VM `RDTSC` (> 250 ns/call), or
//!   unsupported architectures silently fall back to [`InstantClock`].

#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod arch;
mod calibrate;

use std::time::Duration;
pub use trace_event::{Clock, ClockCalibration, ClockUnit, InstantClock};

/// Active hardware or fallback backend chosen at clock construction time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockBackend {
    /// Unserialized `rdtsc` on x86-64 with verified Invariant TSC.
    X86Rdtsc,
    /// Serialized `lfence; rdtsc` on x86-64 (prevents prior-instruction reordering).
    X86RdtscSerialized,
    /// Unserialized `mrs cntvct_el0` on AArch64.
    ArmCntvct,
    /// Serialized `isb; mrs cntvct_el0` on AArch64.
    ArmCntvctSerialized,
    /// Portable [`InstantClock`] fallback with the recorded reason.
    MonotonicFallback(FallbackReason),
}

/// Reason why hardware counter selection fell back to [`InstantClock`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FallbackReason {
    /// Target architecture or OS has no supported EL0 invariant counter.
    UnsupportedArch,
    /// CPUID reports missing TSC or missing Invariant TSC (`0x8000_0007` EDX bit 8).
    NoInvariantTsc,
    /// Startup latency probe exceeded `max_probe_latency_ns` (e.g., VM-trapped `RDTSC`).
    HighLatencyProbe { measured_ns: u64 },
    /// Linux kernel clocksource was demoted to `hpet` or `acpi_pm`.
    KernelClocksourceUnstable,
    /// Paired sampling observed zero elapsed ticks or time.
    CalibrationFailed,
    /// Caller explicitly forced portable fallback via [`RdtscBuilder::force_fallback`].
    ForcedByConfig,
}

/// Builder configuring hardware probing, ordering mode, and calibration window.
#[derive(Clone, Copy, Debug)]
pub struct RdtscBuilder {
    calibration_window: Duration,
    serialized: bool,
    max_probe_latency_ns: u64,
    check_kernel_clocksource: bool,
    force_fallback: bool,
}

impl Default for RdtscBuilder {
    fn default() -> Self {
        Self {
            calibration_window: Duration::from_millis(10),
            serialized: false,
            max_probe_latency_ns: 250,
            check_kernel_clocksource: true,
            force_fallback: false,
        }
    }
}

impl RdtscBuilder {
    /// Set the sleep window used for dual-bracketed calibration when no exact
    /// hardware frequency register (`CNTFRQ_EL0` / CPUID `0x15`) is available.
    ///
    /// Default: `10 ms`.
    pub const fn calibration_window(mut self, window: Duration) -> Self {
        self.calibration_window = window;
        self
    }

    /// Enable serialized reads (`lfence; rdtsc` on x86-64, `isb; mrs cntvct_el0`
    /// on AArch64) to prevent prior instructions from reordering across the read.
    ///
    /// Default: `false` (unserialized `rdtsc` / `cntvct_el0`).
    pub const fn serialized(mut self, serialized: bool) -> Self {
        self.serialized = serialized;
        self
    }

    /// Set the maximum tolerated average per-call probe latency (in nanoseconds)
    /// before assuming a VM-trapped counter and falling back to [`InstantClock`].
    ///
    /// Default: `250 ns`.
    pub const fn max_probe_latency_ns(mut self, max_ns: u64) -> Self {
        self.max_probe_latency_ns = max_ns;
        self
    }

    /// Enable or disable checking `/sys/devices/system/clocksource/clocksource0/current_clocksource`
    /// on Linux.
    ///
    /// Default: `true`.
    pub const fn check_kernel_clocksource(mut self, check: bool) -> Self {
        self.check_kernel_clocksource = check;
        self
    }

    /// Force the portable [`InstantClock`] fallback backend regardless of hardware.
    pub const fn force_fallback(mut self, force: bool) -> Self {
        self.force_fallback = force;
        self
    }

    /// Probe hardware, calibrate, and build an [`RdtscClock`] (never panics).
    pub fn build(self) -> RdtscClock {
        let make_fallback = |reason: FallbackReason| {
            let fallback = InstantClock::new();
            let calibration = fallback
                .calibration()
                .unwrap_or_else(|| ClockCalibration::identity(0));
            RdtscClock {
                backend: ClockBackend::MonotonicFallback(reason),
                fallback,
                calibration,
                probe_latency_ns: 0,
            }
        };

        if self.force_fallback {
            return make_fallback(FallbackReason::ForcedByConfig);
        }

        if arch::KIND == arch::ArchKind::Unsupported {
            return make_fallback(FallbackReason::UnsupportedArch);
        }

        if !arch::has_invariant_counter() {
            return make_fallback(FallbackReason::NoInvariantTsc);
        }

        if self.check_kernel_clocksource
            && let Err(reason) = calibrate::check_kernel_clocksource()
        {
            return make_fallback(reason);
        }

        let read_fn: fn() -> u64 = if self.serialized {
            arch::read_raw_serialized
        } else {
            arch::read_raw_fast
        };

        let probe = match calibrate::probe_counter(read_fn, self.max_probe_latency_ns) {
            Ok(stats) => stats,
            Err(reason) => return make_fallback(reason),
        };

        let calibration = match calibrate::calibrate_counter(
            arch::hardware_freq_hz(),
            self.calibration_window,
            probe.resolution_ticks,
            read_fn,
        ) {
            Ok(cal) => cal,
            Err(reason) => return make_fallback(reason),
        };

        let backend = match (arch::KIND, self.serialized) {
            (arch::ArchKind::X86, false) => ClockBackend::X86Rdtsc,
            (arch::ArchKind::X86, true) => ClockBackend::X86RdtscSerialized,
            (arch::ArchKind::Arm, false) => ClockBackend::ArmCntvct,
            (arch::ArchKind::Arm, true) => ClockBackend::ArmCntvctSerialized,
            (arch::ArchKind::Unsupported, _) => {
                return make_fallback(FallbackReason::UnsupportedArch);
            }
        };

        RdtscClock {
            backend,
            fallback: InstantClock::new(),
            calibration,
            probe_latency_ns: probe.avg_ns_per_call,
        }
    }

    /// Probe hardware, calibrate, and build a drop-in [`CalibratedRdtscClock`].
    pub fn build_calibrated(self) -> CalibratedRdtscClock {
        self.build().into_calibrated()
    }
}

/// Raw hardware-counter clock implementing [`trace_event::Clock`].
///
/// Hot-path [`Clock::now`] returns raw `u64` hardware ticks (~4–8 ns) for
/// deferred consumer batch conversion via [`ClockCalibration::convert_in_place_mono_ns`].
/// Automatically falls back to [`InstantClock`] if hardware TSC is unavailable or trapped.
#[derive(Clone, Copy, Debug)]
pub struct RdtscClock {
    backend: ClockBackend,
    fallback: InstantClock,
    calibration: ClockCalibration,
    probe_latency_ns: u64,
}

impl Default for RdtscClock {
    fn default() -> Self {
        Self::new()
    }
}

impl RdtscClock {
    /// Probe and calibrate with default settings (`10 ms` window, unserialized `rdtsc`,
    /// `250 ns` trap ceiling).
    pub fn new() -> Self {
        RdtscBuilder::default().build()
    }

    /// Construct a serialized hardware clock (`lfence; rdtsc` on x86-64,
    /// `isb; mrs cntvct_el0` on AArch64).
    pub fn new_strict() -> Self {
        RdtscBuilder::default().serialized(true).build()
    }

    /// Return a builder to customize calibration window, serialization, or trap guard.
    pub fn builder() -> RdtscBuilder {
        RdtscBuilder::default()
    }

    /// Selected backend (hardware counter or [`ClockBackend::MonotonicFallback`]).
    #[inline]
    pub const fn backend(&self) -> ClockBackend {
        self.backend
    }

    /// Returns `true` if backed directly by a verified invariant hardware counter.
    #[inline]
    pub const fn is_hardware_tsc(&self) -> bool {
        !matches!(self.backend, ClockBackend::MonotonicFallback(_))
    }

    /// Fixed-point calibration parameters converting raw ticks to monotonic or Unix ns.
    #[inline]
    pub const fn calibration(&self) -> ClockCalibration {
        self.calibration
    }

    /// Average per-call probe latency measured at startup (in nanoseconds; `0` on fallback).
    #[inline]
    pub const fn probe_latency_ns(&self) -> u64 {
        self.probe_latency_ns
    }

    /// Wrap into a drop-in inline nanosecond clock ([`CalibratedRdtscClock`]).
    #[inline]
    pub const fn into_calibrated(self) -> CalibratedRdtscClock {
        CalibratedRdtscClock { inner: self }
    }
}

impl Clock for RdtscClock {
    #[inline]
    fn now(&self) -> u64 {
        match self.backend {
            ClockBackend::X86Rdtsc | ClockBackend::ArmCntvct => arch::read_raw_fast(),
            ClockBackend::X86RdtscSerialized | ClockBackend::ArmCntvctSerialized => {
                arch::read_raw_serialized()
            }
            ClockBackend::MonotonicFallback(_) => self.fallback.now(),
        }
    }

    #[inline]
    fn calibration(&self) -> Option<ClockCalibration> {
        Some(self.calibration)
    }
}

/// Serialized hardware-counter clock (`lfence; rdtsc` on x86-64, `isb; mrs cntvct_el0`
/// on AArch64) with automatic [`InstantClock`] fallback.
///
/// Prevents prior instructions from reordering past the timestamp read, ideal for
/// sub-100 ns micro-spans at a small extra cost (~2–4 ns) over [`RdtscClock`].
#[derive(Clone, Copy, Debug)]
pub struct StrictRdtscClock(RdtscClock);

impl Default for StrictRdtscClock {
    fn default() -> Self {
        Self::new()
    }
}

impl StrictRdtscClock {
    pub fn new() -> Self {
        Self(RdtscBuilder::default().serialized(true).build())
    }

    pub fn builder() -> RdtscBuilder {
        RdtscBuilder::default().serialized(true)
    }

    #[inline]
    pub const fn backend(&self) -> ClockBackend {
        self.0.backend()
    }

    #[inline]
    pub const fn is_hardware_tsc(&self) -> bool {
        self.0.is_hardware_tsc()
    }

    #[inline]
    pub const fn calibration(&self) -> ClockCalibration {
        self.0.calibration()
    }

    #[inline]
    pub const fn into_calibrated(self) -> CalibratedRdtscClock {
        self.0.into_calibrated()
    }
}

impl Clock for StrictRdtscClock {
    #[inline]
    fn now(&self) -> u64 {
        self.0.now()
    }

    #[inline]
    fn calibration(&self) -> Option<ClockCalibration> {
        Some(self.0.calibration())
    }
}

/// Zero-branch monomorphized raw hardware clock when hardware support has been
/// verified at startup via [`FastHwClock::try_new`].
#[derive(Clone, Copy, Debug)]
pub struct FastHwClock {
    calibration: ClockCalibration,
}

impl FastHwClock {
    /// Construct a zero-branch hardware clock if the host supports fast,
    /// unserialized invariant hardware counters; returns `None` otherwise.
    pub fn try_new() -> Option<Self> {
        Self::try_from_rdtsc(RdtscClock::new())
    }

    /// Convert an already-calibrated [`RdtscClock`] into a zero-branch [`FastHwClock`]
    /// if its backend is unserialized hardware (`X86Rdtsc` or `ArmCntvct`).
    pub const fn try_from_rdtsc(clock: RdtscClock) -> Option<Self> {
        match clock.backend() {
            ClockBackend::X86Rdtsc | ClockBackend::ArmCntvct => Some(Self {
                calibration: clock.calibration(),
            }),
            _ => None,
        }
    }

    #[inline]
    pub const fn calibration(&self) -> ClockCalibration {
        self.calibration
    }
}

impl Clock for FastHwClock {
    #[inline]
    fn now(&self) -> u64 {
        arch::read_raw_fast()
    }

    #[inline]
    fn calibration(&self) -> Option<ClockCalibration> {
        Some(self.calibration)
    }
}

/// Drop-in replacement for [`InstantClock`] returning calibrated monotonic
/// nanoseconds inline on [`Clock::now`].
#[derive(Clone, Copy, Debug)]
pub struct CalibratedRdtscClock {
    inner: RdtscClock,
}

impl Default for CalibratedRdtscClock {
    fn default() -> Self {
        Self::new()
    }
}

impl CalibratedRdtscClock {
    /// Probe and calibrate with default settings.
    pub fn new() -> Self {
        RdtscClock::new().into_calibrated()
    }

    /// Return a builder to customize calibration window, serialization, or trap guard.
    pub fn builder() -> RdtscBuilder {
        RdtscBuilder::default()
    }

    #[inline]
    pub const fn backend(&self) -> ClockBackend {
        self.inner.backend()
    }

    #[inline]
    pub const fn is_hardware_tsc(&self) -> bool {
        self.inner.is_hardware_tsc()
    }

    /// Underlying raw hardware-tick calibration parameters.
    #[inline]
    pub const fn raw_calibration(&self) -> ClockCalibration {
        self.inner.calibration()
    }

    /// Calibration describing the already-converted `MonotonicNanos` output of
    /// [`CalibratedRdtscClock::now`] (identity 1:1 scaling with preserved wall-clock anchor
    /// so consumer batch converters never double-scale).
    #[inline]
    pub const fn calibration(&self) -> ClockCalibration {
        let raw = self.inner.calibration;
        let mut cal =
            ClockCalibration::identity(raw.wall_ns_base.saturating_sub(raw.mono_ns_base));
        cal.error_ppm = raw.error_ppm;
        cal
    }

    /// Access the underlying raw [`RdtscClock`].
    #[inline]
    pub const fn inner(&self) -> &RdtscClock {
        &self.inner
    }
}

impl Clock for CalibratedRdtscClock {
    #[inline]
    fn now(&self) -> u64 {
        match self.inner.backend {
            ClockBackend::X86Rdtsc | ClockBackend::ArmCntvct => {
                self.inner.calibration.ticks_to_mono_ns(arch::read_raw_fast())
            }
            ClockBackend::X86RdtscSerialized | ClockBackend::ArmCntvctSerialized => self
                .inner
                .calibration
                .ticks_to_mono_ns(arch::read_raw_serialized()),
            ClockBackend::MonotonicFallback(_) => self.inner.fallback.now(),
        }
    }

    #[inline]
    fn calibration(&self) -> Option<ClockCalibration> {
        Some(self.calibration())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::atomic::{AtomicU64, Ordering},
        thread,
        time::{Instant, SystemTime, UNIX_EPOCH},
    };

    #[test]
    fn hardware_detection_and_calibration_sanity() {
        let clock = RdtscClock::new();
        let cal = clock.calibration();
        assert_eq!(Clock::calibration(&clock), Some(cal));

        // Plausible frequency range: 1 MHz ..= 20 GHz (covers AArch64 24 MHz, fallback 1 GHz, x86 6+ GHz).
        assert!(
            (1_000_000..=20_000_000_000).contains(&cal.freq_hz),
            "unexpected freq_hz: {}",
            cal.freq_hz
        );
        assert_eq!(cal.shift, ClockCalibration::DEFAULT_SHIFT);

        if clock.is_hardware_tsc() {
            assert_eq!(cal.unit, ClockUnit::RawTicks);
            assert!(clock.probe_latency_ns() <= 250);
            assert!(FastHwClock::try_from_rdtsc(clock).is_some());
        } else {
            assert_eq!(cal.unit, ClockUnit::MonotonicNanos);
        }

        // Same-thread monotonicity over 10,000 back-to-back reads.
        let mut prev = clock.now();
        for _ in 0..10_000 {
            let cur = clock.now();
            assert!(cur >= prev, "non-monotonic reading: {cur} < {prev}");
            prev = cur;
        }
    }

    #[test]
    fn duration_ns_matches_sleep_10ms() {
        let clock = RdtscClock::new();
        let cal = clock.calibration();

        let r0 = clock.now();
        let i0 = Instant::now();
        thread::sleep(Duration::from_millis(10));
        let r1 = clock.now();
        let instant_ns = i0.elapsed().as_nanos() as u64;

        let rdtsc_ns = cal.duration_ns(r0, r1);
        assert!(
            (5_000_000..=50_000_000).contains(&rdtsc_ns),
            "expected 5..=50 ms, got {rdtsc_ns} ns (Instant={instant_ns} ns, freq_hz={})",
            cal.freq_hz
        );

        // Cross-check against Instant within generous +/-5% tolerance for scheduler jitter.
        let diff = rdtsc_ns.abs_diff(instant_ns);
        let limit = (instant_ns / 20).max(500_000);
        assert!(
            diff <= limit,
            "rdtsc_ns={rdtsc_ns} diverged from instant_ns={instant_ns} by {diff} ns (limit={limit})"
        );
    }

    #[test]
    fn calibrated_clock_and_unix_anchor_work_inline() {
        let cal_clock = CalibratedRdtscClock::new();
        let t0 = cal_clock.now();
        thread::sleep(Duration::from_millis(10));
        let t1 = cal_clock.now();
        assert!(t1 >= t0);
        let elapsed_ns = t1 - t0;
        assert!(
            (5_000_000..=50_000_000).contains(&elapsed_ns),
            "CalibratedRdtscClock 10ms sleep measured {elapsed_ns} ns"
        );

        // Consumer calling convert_in_place_mono_ns on CalibratedRdtscClock::calibration()
        // must be a 1:1 no-op (no double scaling).
        let out_cal = cal_clock.calibration();
        assert!(out_cal.is_identity_mono_ns());
        let mut buf = [t0, t1];
        out_cal.convert_in_place_mono_ns(&mut buf);
        assert_eq!(buf, [t0, t1]);

        // Unix wall-clock anchor agrees with SystemTime within 1 second.
        let raw_now = cal_clock.inner().now();
        let unix_from_tsc = cal_clock.raw_calibration().ticks_to_unix_ns(raw_now);
        let sys_now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        assert!(
            unix_from_tsc.abs_diff(sys_now) < 1_000_000_000,
            "unix_from_tsc={unix_from_tsc} vs sys_now={sys_now}"
        );
    }

    #[test]
    fn strict_serialized_clock_is_monotonic() {
        let strict = StrictRdtscClock::new();
        if strict.is_hardware_tsc() {
            assert!(matches!(
                strict.backend(),
                ClockBackend::X86RdtscSerialized | ClockBackend::ArmCntvctSerialized
            ));
        }
        let mut prev = strict.now();
        for _ in 0..1_000 {
            let cur = strict.now();
            assert!(cur >= prev);
            prev = cur;
        }
    }

    #[test]
    fn fixed_point_accuracy_below_1_ppb_and_100_year_overflow_safe() {
        let synthetic_freqs = [
            24_000_000_u64,
            54_000_000,
            100_000_000,
            1_000_000_000,
            2_400_000_000,
            3_799_998_000,
            5_800_000_000,
        ];
        // 100 years in seconds = 3_155_760_000 s.
        let secs_100y: u128 = 3_155_760_000;

        for freq in synthetic_freqs {
            let cal = ClockCalibration::from_freq_hz(
                freq,
                500_000,
                0,
                1_750_000_000_000_000_000,
                1,
                0,
            );
            assert_eq!(cal.shift, 32);

            // 1 second: exact to within 1 ns integer floor truncation.
            let ns_1s = cal.duration_ns(0, freq);
            assert!(
                ns_1s.abs_diff(1_000_000_000) <= 1,
                "freq={freq}: 1s -> {ns_1s} ns"
            );

            // Multi-second to 100-year durations: strictly < 1 ppb vs f64, zero u128 overflow.
            for &secs in &[10_u128, 3_600, 86_400, secs_100y] {
                let ticks = (secs * u128::from(freq)) as u64;
                let expected = (secs as f64) * 1e9;
                let actual = cal.duration_ns(0, ticks) as f64;
                let rel_err = (actual - expected).abs() / expected;
                assert!(
                    rel_err < 1e-9,
                    "freq={freq}, secs={secs}: rel_err={rel_err:.3e} >= 1 ppb"
                );
            }

            // Cross-core negative skew clamps to 0.
            assert_eq!(cal.duration_ns(1_000_000, 999_500), 0);
            // Pre-epoch raw ticks clamp mono to mono_ns_base and step unix backward cleanly.
            assert_eq!(cal.ticks_to_mono_ns(499_000), 0);
            assert!(cal.ticks_to_unix_ns(499_000) < cal.wall_ns_base);
        }
    }

    #[test]
    fn convert_in_place_and_slice_match_scalar() {
        let clock = RdtscClock::new();
        let cal = clock.calibration();

        let mut samples = Vec::with_capacity(512);
        samples.push(cal.tsc_base.saturating_sub(100)); // pre-epoch clamp case
        for _ in 0..511 {
            samples.push(clock.now());
        }

        let expected: Vec<u64> = samples.iter().map(|&r| cal.ticks_to_mono_ns(r)).collect();

        let mut out = vec![0u64; samples.len()];
        cal.convert_slice_to_mono_ns(&samples, &mut out);
        assert_eq!(out, expected);

        let mut in_place = samples;
        cal.convert_in_place_mono_ns(&mut in_place);
        assert_eq!(in_place, expected);
    }

    #[test]
    fn forced_fallback_and_high_latency_probe_reject_trapped_counter() {
        let fb = RdtscClock::builder().force_fallback(true).build();
        assert!(!fb.is_hardware_tsc());
        assert_eq!(
            fb.backend(),
            ClockBackend::MonotonicFallback(FallbackReason::ForcedByConfig)
        );
        let t0 = fb.now();
        thread::sleep(Duration::from_millis(5));
        let t1 = fb.now();
        assert!(t1 > t0);
        assert!(fb.calibration().is_identity_mono_ns());

        // Synthetic slow counter simulating a trapped VMEXIT (> 250 ns/call).
        let ctr = AtomicU64::new(1);
        let err = calibrate::probe_counter(
            || {
                let target = Instant::now() + Duration::from_micros(2);
                while Instant::now() < target {
                    std::hint::spin_loop();
                }
                ctr.fetch_add(10, Ordering::Relaxed)
            },
            250,
        )
        .expect_err("slow trapped counter must fail probe");
        match err {
            FallbackReason::HighLatencyProbe { measured_ns } => {
                assert!(measured_ns > 250, "measured_ns={measured_ns}");
            }
            other => panic!("expected HighLatencyProbe, got {other:?}"),
        }
    }
}
