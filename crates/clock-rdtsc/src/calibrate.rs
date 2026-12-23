//! Safe hardware-counter probing, VM-trap rejection, and dual-bracketed
//! fixed-point calibration against `std::time::Instant` / `SystemTime`.

use crate::FallbackReason;
use std::{
    hint::black_box,
    sync::atomic::{Ordering, compiler_fence},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use trace_event::ClockCalibration;

const PROBE_WARMUP: usize = 16;
const PROBE_ITERS: u64 = 256;
const PROBE_TRIALS: usize = 3;
const BRACKET_SAMPLES: usize = 8;

#[derive(Clone, Copy, Debug)]
pub(crate) struct ProbeStats {
    pub avg_ns_per_call: u64,
    pub resolution_ticks: u64,
}

/// On Linux, reject known kernel-demoted unstable clocksources (`hpet`, `acpi_pm`).
///
/// Silently returns `Ok(())` on non-Linux OSes or when sysfs is unavailable.
pub(crate) fn check_kernel_clocksource() -> Result<(), FallbackReason> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(raw) =
            std::fs::read_to_string("/sys/devices/system/clocksource/clocksource0/current_clocksource")
        {
            let name = raw.trim();
            if matches!(name, "hpet" | "acpi_pm") {
                return Err(FallbackReason::KernelClocksourceUnstable);
            }
        }
    }
    Ok(())
}

/// Measure average call latency and minimum non-zero back-to-back tick resolution.
///
/// Takes the minimum average latency across [`PROBE_TRIALS`] bursts so a single
/// OS scheduler preemption does not falsely reject native hardware TSC, while a
/// genuinely VM-trapped `RDTSC` (> 250 ns/call) is deterministically rejected.
pub(crate) fn probe_counter(
    read_fn: impl Fn() -> u64,
    max_probe_latency_ns: u64,
) -> Result<ProbeStats, FallbackReason> {
    for _ in 0..PROBE_WARMUP {
        black_box(read_fn());
    }

    let mut best_avg_ns = u64::MAX;
    let mut min_nonzero_delta = u64::MAX;

    for _ in 0..PROBE_TRIALS {
        let mut prev = read_fn();
        let start = Instant::now();
        for _ in 0..PROBE_ITERS {
            let cur = read_fn();
            black_box(cur);
            let d = cur.wrapping_sub(prev);
            if d > 0 && d < min_nonzero_delta {
                min_nonzero_delta = d;
            }
            prev = cur;
        }
        let elapsed_ns = start.elapsed().as_nanos();
        let avg_ns = (elapsed_ns / u128::from(PROBE_ITERS)).min(u128::from(u64::MAX)) as u64;
        if avg_ns < best_avg_ns {
            best_avg_ns = avg_ns;
        }
    }

    if best_avg_ns > max_probe_latency_ns {
        return Err(FallbackReason::HighLatencyProbe {
            measured_ns: best_avg_ns,
        });
    }

    let resolution_ticks = if min_nonzero_delta == u64::MAX {
        1
    } else {
        min_nonzero_delta
    };

    Ok(ProbeStats {
        avg_ns_per_call: best_avg_ns,
        resolution_ticks,
    })
}

#[inline]
fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos().min(u128::from(u64::MAX)) as u64)
}

/// Take [`BRACKET_SAMPLES`] paired `(counter_mid, mono_ns, bracket_width)` observations
/// and return the narrowest bracket, rejecting samples interrupted by preemption/SMIs.
fn sample_mono_pair(epoch: Instant, read_fn: &impl Fn() -> u64) -> (u64, u64, u64) {
    let mut best = (0u64, 0u64, u64::MAX);
    for _ in 0..BRACKET_SAMPLES {
        compiler_fence(Ordering::AcqRel);
        let r_a = read_fn();
        let t = epoch.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let r_b = read_fn();
        compiler_fence(Ordering::AcqRel);
        let width = r_b.wrapping_sub(r_a);
        if width < best.2 {
            best = (r_a.wrapping_add(width / 2), t, width);
        }
    }
    best
}

/// Take [`BRACKET_SAMPLES`] paired `(counter_mid, unix_ns)` observations and return
/// the narrowest bracket for accurate wall-clock anchoring.
pub(crate) fn sample_wall_pair(read_fn: &impl Fn() -> u64) -> (u64, u64) {
    let mut best = (0u64, 0u64, u64::MAX);
    for _ in 0..BRACKET_SAMPLES {
        compiler_fence(Ordering::AcqRel);
        let r_a = read_fn();
        let wall = unix_now_ns();
        let r_b = read_fn();
        compiler_fence(Ordering::AcqRel);
        let width = r_b.wrapping_sub(r_a);
        if width < best.2 {
            best = (r_a.wrapping_add(width / 2), wall, width);
        }
    }
    (best.0, best.1)
}

/// Calibrate a verified hardware counter using either an exact architectural
/// frequency (`CNTFRQ_EL0` / CPUID `0x15`, 0 ms sleep) or dual-bracketed
/// paired sampling against `Instant` over `calibration_window` (default 10 ms).
pub(crate) fn calibrate_counter(
    known_freq_hz: Option<u64>,
    calibration_window: Duration,
    resolution_ticks: u64,
    read_fn: impl Fn() -> u64,
) -> Result<ClockCalibration, FallbackReason> {
    if let Some(freq_hz) = known_freq_hz.filter(|&f| f > 0) {
        let (tsc_base, wall_ns_base) = sample_wall_pair(&read_fn);
        return Ok(ClockCalibration::from_freq_hz(
            freq_hz,
            tsc_base,
            0,
            wall_ns_base,
            resolution_ticks,
            0,
        ));
    }

    let window = if calibration_window.is_zero() {
        Duration::from_millis(1)
    } else {
        calibration_window
    };

    let epoch = Instant::now();
    let (r0, t0, w0) = sample_mono_pair(epoch, &read_fn);
    thread::sleep(window);
    let (r1, t1, w1) = sample_mono_pair(epoch, &read_fn);

    let dt_ns = t1.saturating_sub(t0);
    let dr_ticks = r1.saturating_sub(r0);
    if dt_ns == 0 || dr_ticks == 0 {
        return Err(FallbackReason::CalibrationFailed);
    }

    // Upper-bound ppm uncertainty from total midpoint bracket width `(w0 + w1) / 2`.
    let error_ppm = (((u128::from(w0) + u128::from(w1)) * 500_000) / u128::from(dr_ticks))
        .min(u128::from(u32::MAX)) as u32;
    let error_ppm = if w0.saturating_add(w1) > 0 && error_ppm == 0 {
        1
    } else {
        error_ppm
    };

    // Anchor at the end of calibration so `ticks_to_mono_ns(clock.now())` starts near 0.
    let (tsc_base, wall_ns_base) = sample_wall_pair(&read_fn);

    Ok(ClockCalibration::from_ratio(
        dt_ns,
        dr_ticks,
        tsc_base,
        0,
        wall_ns_base,
        resolution_ticks,
        error_ppm,
    ))
}
