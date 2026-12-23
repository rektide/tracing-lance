//! 16-thread direct emitter head-to-head clock benchmark & deferred batch
//! conversion benchmark (`NoClock` vs `FastHwClock` vs `RdtscClock` vs
//! `StrictRdtscClock` vs `CalibratedRdtscClock` vs `InstantClock` vs `WallClock`).
//!
//! Run with:
//! `cargo run --release --offline -p trace-clock-rdtsc --example bench_clock`

use std::{hint::black_box, sync::Barrier, thread, time::Instant};
use trace_clock_rdtsc::{
    Clock, ClockCalibration, FastHwClock, RdtscClock, StrictRdtscClock,
};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{
    DirectSite, EventSlot, InstantClock, Kind, NoClock, ScalarTag, WallClock, direct_event_2,
};
use trace_lease::{Config, Cursor, Processor, pool};

const THREADS: usize = 16;
const PER_THREAD: usize = 200_000;

static DIRECT_REQ_SITE: DirectSite = DirectSite {
    target: "bench::clock",
    name: "request",
    level: 2,
    fields: &["worker", "seq"],
};

struct NoopProcessor(usize);

impl<S: Copy> Processor<EventSlot<S>> for NoopProcessor {
    #[inline]
    fn on_batch(&mut self, events: &[EventSlot<S>], spill: &[u8]) {
        black_box(events);
        black_box(spill);
        self.0 += events.len();
    }
}

fn bench_direct_once<C: Clock + Clone>(clock: C) -> (f64, f64) {
    let total = THREADS * PER_THREAD;
    let (p, r) = pool(Config::growable(64, 128, 2048, 64));
    let drv = DriverHandle::spawn(r, NoopProcessor(0), ParkedWake::default(), 512);
    let go = Barrier::new(THREADS + 1);

    let (elapsed_s, sum_thread_ns) = thread::scope(|s| {
        let hs: Vec<_> = (0..THREADS)
            .map(|tid| {
                let (p, go, clock) = (p.clone(), &go, clock.clone());
                s.spawn(move || {
                    let mut cur = Cursor::default();
                    go.wait();
                    let t0 = Instant::now();
                    for seq in 0..PER_THREAD as u64 {
                        let ev = direct_event_2(
                            &DIRECT_REQ_SITE,
                            &clock,
                            Kind::Event,
                            0,
                            (0, ScalarTag::U64, tid as u64),
                            (1, ScalarTag::U64, seq),
                        );
                        p.emit_blocking(&mut cur, ev, &[]).unwrap();
                    }
                    t0.elapsed().as_nanos()
                })
            })
            .collect();

        go.wait();
        let start = Instant::now();
        let thread_ns: u128 = hs.into_iter().map(|h| h.join().unwrap()).sum();
        let proc = drv.shutdown();
        assert_eq!(proc.0, total);
        (start.elapsed().as_secs_f64(), thread_ns)
    });

    (
        total as f64 / elapsed_s / 1e6,
        sum_thread_ns as f64 / total as f64,
    )
}

fn bench_direct_clock<C: Clock + Clone>(label: &str, clock: C) -> (f64, f64) {
    // 1 warmup + median of 3 runs for stable multi-core measurements.
    let _ = bench_direct_once(clock.clone());
    let mut samples = [
        bench_direct_once(clock.clone()),
        bench_direct_once(clock.clone()),
        bench_direct_once(clock),
    ];
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    let (mrows_s, ns_per_row) = samples[1];
    println!("{label:<38} | {mrows_s:>10.2} | {ns_per_row:>11.1}");
    (mrows_s, ns_per_row)
}

fn bench_single_thread_clock<C: Clock>(label: &str, clock: &C) {
    const ITERS: u64 = 10_000_000;
    let start = Instant::now();
    let mut acc = 0u64;
    for _ in 0..ITERS {
        acc = acc.wrapping_add(black_box(clock.now()));
    }
    black_box(acc);
    let ns = start.elapsed().as_nanos() as f64 / ITERS as f64;
    println!("{label:<38} | {ns:>10.2} ns/call");
}

fn bench_batch_conversion(cal: ClockCalibration) {
    const BATCH: usize = 4_096;
    const ROUNDS: usize = 50_000;
    let base = cal.tsc_base;
    let template: Vec<u64> = (0..BATCH as u64)
        .map(|i| base.wrapping_add(i.wrapping_mul(137)))
        .collect();
    let mut buf = template.clone();

    // Warmup
    for _ in 0..200 {
        buf.copy_from_slice(&template);
        cal.convert_in_place_mono_ns(&mut buf);
        black_box(&buf);
    }

    let start = Instant::now();
    for _ in 0..ROUNDS {
        // Note: re-seeding from L1-resident template keeps raw values realistic each round;
        // measure pure conversion separately below too.
        cal.convert_in_place_mono_ns(black_box(&mut buf));
    }
    let elapsed = start.elapsed().as_secs_f64();
    let total_ts = (BATCH * ROUNDS) as f64;
    let mts_s = total_ts / elapsed / 1e6;
    let ns_per_ts = elapsed * 1e9 / total_ts;
    println!(
        "convert_in_place_mono_ns (4096-row)    | {mts_s:>10.1} M ts/s | {ns_per_ts:>8.3} ns/ts"
    );

    let mut out = vec![0u64; BATCH];
    let start2 = Instant::now();
    for _ in 0..ROUNDS {
        cal.convert_slice_to_mono_ns(black_box(&template), black_box(&mut out));
    }
    let elapsed2 = start2.elapsed().as_secs_f64();
    let mts_s2 = total_ts / elapsed2 / 1e6;
    let ns_per_ts2 = elapsed2 * 1e9 / total_ts;
    println!(
        "convert_slice_to_mono_ns (4096-row)    | {mts_s2:>10.1} M ts/s | {ns_per_ts2:>8.3} ns/ts"
    );
}

fn main() {
    let rdtsc = RdtscClock::new();
    let strict = StrictRdtscClock::new();
    let calibrated = rdtsc.into_calibrated();
    let instant = InstantClock::new();
    let cal = rdtsc.calibration();

    println!(
        "Clock info: backend={:?}, is_hardware_tsc={}, freq_hz={}, mul={}, shift={}, res={} ticks, probe={} ns, err<={} ppm",
        rdtsc.backend(),
        rdtsc.is_hardware_tsc(),
        cal.freq_hz,
        cal.mul,
        cal.shift,
        cal.resolution_ticks,
        rdtsc.probe_latency_ns(),
        cal.error_ppm,
    );
    println!();

    println!("=== 1. Single-Thread Clock::now() Microbenchmark (10M calls) ===");
    bench_single_thread_clock("NoClock", &NoClock);
    if let Some(fast) = FastHwClock::try_from_rdtsc(rdtsc) {
        bench_single_thread_clock("FastHwClock (zero-branch rdtsc)", &fast);
    }
    bench_single_thread_clock("RdtscClock (raw ticks)", &rdtsc);
    bench_single_thread_clock("StrictRdtscClock (lfence; rdtsc)", &strict);
    bench_single_thread_clock("CalibratedRdtscClock (inline ns)", &calibrated);
    bench_single_thread_clock("InstantClock (vDSO CLOCK_MONOTONIC)", &instant);
    bench_single_thread_clock("WallClock (SystemTime micros)", &WallClock);
    println!();

    println!(
        "=== 2. 16-Thread Direct Emitter Throughput (16T x 200K = 3.2M lossless rows) ==="
    );
    println!("{:<38} | {:>10} | {:>11}", "Clock Variant", "M rows/s", "Emit ns/row");
    println!("{}", "-".repeat(66));
    let _ = bench_direct_clock("Direct + NoClock", NoClock);
    if let Some(fast) = FastHwClock::try_from_rdtsc(rdtsc) {
        let _ = bench_direct_clock("Direct + FastHwClock (raw ticks)", fast);
    }
    let _ = bench_direct_clock("Direct + RdtscClock (raw ticks)", rdtsc);
    let _ = bench_direct_clock("Direct + StrictRdtscClock (strict)", strict);
    let _ = bench_direct_clock("Direct + CalibratedRdtscClock (ns)", calibrated);
    let _ = bench_direct_clock("Direct + InstantClock", instant);
    let _ = bench_direct_clock("Direct + WallClock", WallClock);
    println!();

    println!("=== 3. Deferred Consumer Batch Conversion (50,000 x 4,096 = 204.8M timestamps) ===");
    bench_batch_conversion(cal);
}
