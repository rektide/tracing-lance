//! Head-to-head benchmarks for the four "miracle" experiments:
//! 1. Exact size breakdown of 336 B `Observation` vs. 64 B `CompactEvent`
//! 2. Raw transport per-event cost (1, 8, 16 emitters): `tls_grants` vs `safe_grants`
//!    vs `hazard_lease` (zero-RMW `membarrier`), at 336 B and 64 B, small & large blocks
//! 3. Real `tracing` workload (16 threads × 80,000 triples, parity with `tls-grants/examples/compare.rs`)
//! 4. Fragmentation & growable store: 12 quiet parked writers + 4 hot bursty writers

use arrayvec::{ArrayString, ArrayVec};
use cpu_time::ThreadTime;
use std::{
    cell::{Cell, RefCell},
    hint::black_box,
    sync::{
        Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
};
use tls_batch::{Capture, Observation, Opaque, Value};
use tls_lease::{
    compact::{CompactCapture, CompactEvent, Pod64},
    hazard_lease, safe_grants,
};
use tracing_subscriber::prelude::*;

#[repr(C, align(8))]
#[derive(Clone, Copy, Debug)]
struct Pod336([u64; 42]);
impl Default for Pod336 {
    fn default() -> Self {
        Self([0; 42])
    }
}
const _: () = assert!(size_of::<Pod336>() == 336);

fn print_size_anatomy() {
    println!("=== 0. Payload Size Anatomy ===");
    println!("  tls_batch::Observation          = {:>3} B ({:.2} cache lines)", size_of::<Observation>(), size_of::<Observation>() as f64 / 64.0);
    println!("    - Value enum                  = {:>3} B", size_of::<Value>());
    println!("    - ArrayString<32>             = {:>3} B", size_of::<ArrayString<32>>());
    println!("    - (&'static str, Value)       = {:>3} B", size_of::<(&'static str, Value)>());
    println!("    - ArrayVec<(&str, Value), 4>  = {:>3} B  <-- 4 inline 32B strings/bytes!", size_of::<ArrayVec<(&'static str, Value), 4>>());
    println!("    - Stamp                       = {:>3} B", size_of::<tls_batch::Stamp>());
    println!("    - Option<Stamp>               = {:>3} B", size_of::<Option<tls_batch::Stamp>>());
    println!("  tls_lease::CompactEvent         = {:>3} B ({:.2} cache lines)", size_of::<CompactEvent>(), size_of::<CompactEvent>() as f64 / 64.0);
    println!();
}

#[derive(Clone, Copy)]
enum Transport {
    TlsGrants,
    SafeGrants,
    HazardLease,
}

impl Transport {
    fn name(self) -> &'static str {
        match self {
            Self::TlsGrants => "tls_grants (baseline)",
            Self::SafeGrants => "safe_grants (CL+slice)",
            Self::HazardLease => "hazard_lease (0-RMW)",
        }
    }
}

fn bench_pure_offer_ns<T: Copy + Default + std::fmt::Debug>() {
    const N: usize = 65_536;
    const ROUNDS: usize = 40;
    let payload = T::default();

    // 1. tls_grants
    let (p1, mut r1) = tls_grants::pool::<T>(2, N);
    let mut c1 = tls_grants::Cursor::default();
    let mut out = Vec::with_capacity(N);
    let mut t1 = 0u128;
    for _ in 0..ROUNDS {
        let start = Instant::now();
        for _ in 0..N {
            p1.offer(&mut c1, payload).unwrap();
        }
        t1 += start.elapsed().as_nanos();
        for _ in 0..2 {
            r1.visit(&mut out, N, true);
            out.clear();
        }
    }

    // 2. safe_grants (TryLock, cache-line fixed)
    let (p2, mut r2) = safe_grants::pool::<T>(2, N);
    let mut c2 = safe_grants::Cursor::default();
    let mut t2 = 0u128;
    for _ in 0..ROUNDS {
        let start = Instant::now();
        for _ in 0..N {
            p2.offer(&mut c2, payload).unwrap();
        }
        t2 += start.elapsed().as_nanos();
        r2.sweep_active(N, true, |s1, s2| {
            black_box(s1);
            black_box(s2);
        });
    }

    // 3. hazard_lease (0-RMW membarrier)
    let (p3, mut r3) = hazard_lease::pool::<T>(hazard_lease::Config::fixed(2, N));
    let mut c3 = hazard_lease::Cursor::default();
    // Warm pin slot
    p3.offer(&mut c3, payload).unwrap();
    r3.sweep_active(N, true, |_, _| {});
    let mut t3 = 0u128;
    for _ in 0..ROUNDS {
        let start = Instant::now();
        for _ in 0..N {
            p3.offer(&mut c3, payload).unwrap();
        }
        t3 += start.elapsed().as_nanos();
        r3.sweep_active(N, true, |s1, s2| {
            black_box(s1);
            black_box(s2);
        });
    }

    // 4. hazard_lease direct (0-RMW, cached Block & PinSlot ptrs — no TLS/boxcar lookup on hot path)
    let (p4, mut r4) = hazard_lease::pool::<T>(hazard_lease::Config::fixed(2, N));
    let mut c4 = hazard_lease::DirectCursor::default();
    let pin4 = p4.thread_pin();
    p4.offer_direct(&mut c4, &pin4, payload).unwrap();
    r4.sweep_active(N, true, |_, _| {});
    let mut t4 = 0u128;
    for _ in 0..ROUNDS {
        let start = Instant::now();
        for _ in 0..N {
            p4.offer_direct(&mut c4, &pin4, payload).unwrap();
        }
        t4 += start.elapsed().as_nanos();
        r4.sweep_active(N, true, |s1, s2| {
            black_box(s1);
            black_box(s2);
        });
    }

    let total = (N * ROUNDS) as f64;
    println!(
        "  Row {:>3}B | tls_grants: {:>5.2} ns | safe_grants (TryLock): {:>5.2} ns | hazard_lease (TLS): {:>5.2} ns | hazard_direct (0-RMW): {:>5.2} ns",
        size_of::<T>(),
        t1 as f64 / total,
        t2 as f64 / total,
        t3 as f64 / total,
        t4 as f64 / total,
    );
}

fn bench_raw_one<T: Copy + Default + Send + 'static>(
    kind: Transport,
    threads: usize,
    blocks: usize,
    depth: usize,
    quantum: usize,
    per_thread: usize,
) -> (f64, f64, f64, usize) {
    let warm = Barrier::new(threads + 1);
    let go = Barrier::new(threads + 1);
    let finished = AtomicUsize::new(0);
    let total_inputs = threads * per_thread;

    let (elapsed_s, emit_cpu_ns, reader_cpu_ns, drained) = match kind {
        Transport::TlsGrants => {
            let (pool, mut reader) = tls_grants::pool::<T>(blocks, depth);
            let mut out = Vec::with_capacity(quantum);
            thread::scope(|s| {
                let handles: Vec<_> = (0..threads)
                    .map(|_| {
                        let (pool, warm, go, finished) = (&pool, &warm, &go, &finished);
                        s.spawn(move || {
                            let mut cursor = tls_grants::Cursor::default();
                            warm.wait();
                            go.wait();
                            let cpu = ThreadTime::now();
                            let payload = T::default();
                            for _ in 0..per_thread {
                                let mut row = payload;
                                while let Err((_, r)) = pool.offer(&mut cursor, row) {
                                    row = r;
                                    thread::yield_now();
                                }
                            }
                            let ns = cpu.elapsed().as_nanos();
                            finished.fetch_add(1, Ordering::Release);
                            ns
                        })
                    })
                    .collect();
                warm.wait();
                let start = Instant::now();
                let rcpu = ThreadTime::now();
                go.wait();
                let mut drained = 0usize;
                let mut sweeps = 0usize;
                loop {
                    let done = finished.load(Ordering::Acquire) == threads;
                    let before = drained;
                    sweeps += 1;
                    let recall = done || sweeps.is_multiple_of(256);
                    for _ in 0..blocks {
                        reader.visit(&mut out, quantum, recall);
                        drained += black_box(out.as_slice()).len();
                        out.clear();
                    }
                    if before == drained {
                        if done && pool.free_blocks() as usize == blocks {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                let rns = rcpu.elapsed().as_nanos();
                let elapsed = start.elapsed().as_secs_f64();
                let ens: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
                (elapsed, ens, rns, drained)
            })
        }
        Transport::SafeGrants => {
            let (pool, mut reader) = safe_grants::pool::<T>(blocks, depth);
            thread::scope(|s| {
                let handles: Vec<_> = (0..threads)
                    .map(|_| {
                        let (pool, warm, go, finished) = (&pool, &warm, &go, &finished);
                        s.spawn(move || {
                            let mut cursor = safe_grants::Cursor::default();
                            warm.wait();
                            go.wait();
                            let cpu = ThreadTime::now();
                            let payload = T::default();
                            for _ in 0..per_thread {
                                let mut row = payload;
                                while let Err((_, r)) = pool.offer(&mut cursor, row) {
                                    row = r;
                                    thread::yield_now();
                                }
                            }
                            let ns = cpu.elapsed().as_nanos();
                            finished.fetch_add(1, Ordering::Release);
                            ns
                        })
                    })
                    .collect();
                warm.wait();
                let start = Instant::now();
                let rcpu = ThreadTime::now();
                go.wait();
                let mut drained = 0usize;
                let mut sweeps = 0usize;
                loop {
                    let done = finished.load(Ordering::Acquire) == threads;
                    let before = drained;
                    sweeps += 1;
                    let recall = done || sweeps.is_multiple_of(256);
                    drained += reader.sweep_active(quantum, recall, |s1, s2| {
                        black_box(s1);
                        black_box(s2);
                    });
                    if before == drained {
                        if done && pool.free_blocks() as usize == blocks {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                let rns = rcpu.elapsed().as_nanos();
                let elapsed = start.elapsed().as_secs_f64();
                let ens: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
                (elapsed, ens, rns, drained)
            })
        }
        Transport::HazardLease => {
            let cfg = hazard_lease::Config {
                initial_blocks: blocks,
                max_blocks: blocks,
                depth,
                pressure_watermark: (blocks / 8).max(1),
                idle_recall_sweeps: 64,
            };
            let (pool, mut reader) = hazard_lease::pool::<T>(cfg);
            thread::scope(|s| {
                let handles: Vec<_> = (0..threads)
                    .map(|_| {
                        let (pool, warm, go, finished) = (&pool, &warm, &go, &finished);
                        s.spawn(move || {
                            let mut cursor = hazard_lease::Cursor::default();
                            // Warm TLS pin slot before timing
                            let _ = pool.offer(&mut cursor, T::default());
                            warm.wait();
                            go.wait();
                            let cpu = ThreadTime::now();
                            let payload = T::default();
                            for _ in 0..per_thread {
                                let mut row = payload;
                                while let Err((_, r)) = pool.offer(&mut cursor, row) {
                                    row = r;
                                    thread::yield_now();
                                }
                            }
                            let ns = cpu.elapsed().as_nanos();
                            finished.fetch_add(1, Ordering::Release);
                            ns
                        })
                    })
                    .collect();
                warm.wait();
                // Drain all warmup rows cleanly before timing
                while pool.free_blocks() < pool.allocated_blocks() {
                    reader.sweep_active(depth, true, |_, _| {});
                }
                let start = Instant::now();
                let rcpu = ThreadTime::now();
                go.wait();
                let mut drained = 0usize;
                loop {
                    let done = finished.load(Ordering::Acquire) == threads;
                    let before = drained;
                    drained += reader.sweep_active(quantum, done, |s1, s2| {
                        black_box(s1);
                        black_box(s2);
                    });
                    if before == drained {
                        if done && pool.free_blocks() == pool.allocated_blocks() {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                let rns = rcpu.elapsed().as_nanos();
                let elapsed = start.elapsed().as_secs_f64();
                let ens: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
                (elapsed, ens, rns, drained)
            })
        }
    };

    assert_eq!(drained, total_inputs);
    let m_rows_s = drained as f64 / elapsed_s / 1e6;
    let emit_ns = emit_cpu_ns as f64 / total_inputs as f64;
    let reader_ns = reader_cpu_ns as f64 / drained as f64;
    (m_rows_s, emit_ns, reader_ns, drained)
}

fn run_raw_suite() {
    println!("=== 1A. Pure Uncontended `offer()` Instruction Cost (65,536-slot block, no reader interference) ===");
    bench_pure_offer_ns::<u64>();
    bench_pure_offer_ns::<Pod64>();
    bench_pure_offer_ns::<Pod336>();
    println!();

    println!("=== 1B. Raw Multi-Core Transport (Lossless Retry, No Tracing Overhead) ===");
    println!(
        "{:<24} | {:>4} | {:>3}T | {:>9} | {:>10} | {:>11} | {:>11}",
        "Variant", "Row", "Thr", "Geometry", "M rows/s", "Emit ns/row", "Read ns/row"
    );
    println!("{}", "-".repeat(92));

    let cases: &[(usize, usize, usize, usize, usize)] = &[
        // (threads, blocks, depth, quantum, per_thread)
        (1, 64, 64, 32, 1_000_000),
        (8, 64, 64, 32, 300_000),
        (16, 64, 64, 32, 200_000),
        (1, 64, 1024, 512, 2_000_000),
        (16, 64, 1024, 512, 300_000),
    ];

    for &(thr, blocks, depth, quantum, per_thr) in cases {
        let geom = format!("{blocks}x{depth}");
        for kind in [Transport::TlsGrants, Transport::SafeGrants, Transport::HazardLease] {
            let (mr, ens, rns, _) = bench_raw_one::<Pod336>(kind, thr, blocks, depth, quantum, per_thr);
            println!(
                "{:<24} | {:>3}B | {:>3}T | {:>9} | {:>10.2} | {:>11.1} | {:>11.1}",
                kind.name(), 336, thr, geom, mr, ens, rns
            );
        }
        for kind in [Transport::TlsGrants, Transport::SafeGrants, Transport::HazardLease] {
            let (mr, ens, rns, _) = bench_raw_one::<Pod64>(kind, thr, blocks, depth, quantum, per_thr);
            println!(
                "{:<24} | {:>3}B | {:>3}T | {:>9} | {:>10.2} | {:>11.1} | {:>11.1}",
                kind.name(), 64, thr, geom, mr, ens, rns
            );
        }
        println!("{}", "-".repeat(92));
    }
    println!();
}

// --- Section 2: Real `tracing` workload (compare.rs parity) ---

fn tracing_cycle(id: usize, n: usize) {
    let _span = tracing::info_span!(parent: None, "request", worker = id, item = n);
    tracing::info!(parent: &_span, ok = true, length = 64_u64);
}

thread_local! {
    static T_TIMED: Cell<bool> = const { Cell::new(false) };
    static T_G_CURSOR: RefCell<tls_grants::Cursor> = RefCell::default();
    static T_S_CURSOR: RefCell<safe_grants::Cursor> = RefCell::default();
    static T_H_CURSOR: RefCell<hazard_lease::Cursor> = RefCell::default();
}

fn bench_tracing_obs(label: &str, kind: Transport, blocks: usize, depth: usize, quantum: usize) {
    const THREADS: usize = 16;
    const CYCLES: usize = 80_000;
    let attempts = THREADS * CYCLES * 3;
    let warm = Barrier::new(THREADS + 1);
    let go = Barrier::new(THREADS + 1);
    let finished = AtomicUsize::new(0);

    let (m_rows_s, emit_ns, read_ns, drained) = match kind {
        Transport::TlsGrants => {
            let (pool, mut reader) = tls_grants::pool::<Observation>(blocks, depth);
            let pool_tx = pool.clone();
            let capture = Capture::new(Opaque::Omit, move |mut row| {
                if T_TIMED.get() {
                    T_G_CURSOR.with_borrow_mut(|c| {
                        while let Err((_, r)) = pool_tx.offer(c, row) {
                            row = r;
                            thread::yield_now();
                        }
                    });
                }
            });
            let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
            let mut out = Vec::with_capacity(quantum);
            thread::scope(|s| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|id| {
                        let (warm, go, finished, dispatch) = (&warm, &go, &finished, &dispatch);
                        s.spawn(move || {
                            tracing::dispatcher::with_default(dispatch, || {
                                for n in 0..128 {
                                    tracing_cycle(id, n);
                                }
                                T_TIMED.set(true);
                                warm.wait();
                                go.wait();
                                let cpu = ThreadTime::now();
                                for n in 0..CYCLES {
                                    tracing_cycle(id, n);
                                }
                                let ns = cpu.elapsed().as_nanos();
                                T_TIMED.set(false);
                                T_G_CURSOR.take();
                                finished.fetch_add(1, Ordering::Release);
                                ns
                            })
                        })
                    })
                    .collect();
                warm.wait();
                let start = Instant::now();
                let rcpu = ThreadTime::now();
                go.wait();
                let mut drained = 0usize;
                let mut sweeps = 0usize;
                loop {
                    let done = finished.load(Ordering::Acquire) == THREADS;
                    let before = drained;
                    sweeps += 1;
                    for _ in 0..blocks {
                        reader.visit(&mut out, quantum, done || sweeps.is_multiple_of(256));
                        drained += black_box(out.as_slice()).len();
                        out.clear();
                    }
                    if before == drained {
                        if done && pool.free_blocks() as usize == blocks {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                let rns = rcpu.elapsed().as_nanos();
                let elapsed = start.elapsed().as_secs_f64();
                let ens: u128 = writers.into_iter().map(|h| h.join().unwrap()).sum();
                (
                    drained as f64 / elapsed / 1e6,
                    ens as f64 / attempts as f64,
                    rns as f64 / drained as f64,
                    drained,
                )
            })
        }
        Transport::SafeGrants => {
            let (pool, mut reader) = safe_grants::pool::<Observation>(blocks, depth);
            let pool_tx = pool.clone();
            let capture = Capture::new(Opaque::Omit, move |mut row| {
                if T_TIMED.get() {
                    T_S_CURSOR.with_borrow_mut(|c| {
                        while let Err((_, r)) = pool_tx.offer(c, row) {
                            row = r;
                            thread::yield_now();
                        }
                    });
                }
            });
            let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
            thread::scope(|s| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|id| {
                        let (warm, go, finished, dispatch) = (&warm, &go, &finished, &dispatch);
                        s.spawn(move || {
                            tracing::dispatcher::with_default(dispatch, || {
                                for n in 0..128 {
                                    tracing_cycle(id, n);
                                }
                                T_TIMED.set(true);
                                warm.wait();
                                go.wait();
                                let cpu = ThreadTime::now();
                                for n in 0..CYCLES {
                                    tracing_cycle(id, n);
                                }
                                let ns = cpu.elapsed().as_nanos();
                                T_TIMED.set(false);
                                T_S_CURSOR.take();
                                finished.fetch_add(1, Ordering::Release);
                                ns
                            })
                        })
                    })
                    .collect();
                warm.wait();
                let start = Instant::now();
                let rcpu = ThreadTime::now();
                go.wait();
                let mut drained = 0usize;
                let mut sweeps = 0usize;
                loop {
                    let done = finished.load(Ordering::Acquire) == THREADS;
                    let before = drained;
                    sweeps += 1;
                    drained += reader.sweep_active(quantum, done || sweeps.is_multiple_of(256), |s1, s2| {
                        black_box(s1);
                        black_box(s2);
                    });
                    if before == drained {
                        if done && pool.free_blocks() as usize == blocks {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                let rns = rcpu.elapsed().as_nanos();
                let elapsed = start.elapsed().as_secs_f64();
                let ens: u128 = writers.into_iter().map(|h| h.join().unwrap()).sum();
                (
                    drained as f64 / elapsed / 1e6,
                    ens as f64 / attempts as f64,
                    rns as f64 / drained as f64,
                    drained,
                )
            })
        }
        Transport::HazardLease => {
            let cfg = hazard_lease::Config::fixed(blocks, depth);
            let (pool, mut reader) = hazard_lease::pool::<Observation>(cfg);
            let pool_tx = pool.clone();
            let capture = Capture::new(Opaque::Omit, move |mut row| {
                if T_TIMED.get() {
                    T_H_CURSOR.with_borrow_mut(|c| {
                        while let Err((_, r)) = pool_tx.offer(c, row) {
                            row = r;
                            thread::yield_now();
                        }
                    });
                }
            });
            let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
            thread::scope(|s| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|id| {
                        let (warm, go, finished, dispatch) = (&warm, &go, &finished, &dispatch);
                        s.spawn(move || {
                            tracing::dispatcher::with_default(dispatch, || {
                                for n in 0..128 {
                                    tracing_cycle(id, n);
                                }
                                T_TIMED.set(true);
                                warm.wait();
                                go.wait();
                                let cpu = ThreadTime::now();
                                for n in 0..CYCLES {
                                    tracing_cycle(id, n);
                                }
                                let ns = cpu.elapsed().as_nanos();
                                T_TIMED.set(false);
                                T_H_CURSOR.take();
                                finished.fetch_add(1, Ordering::Release);
                                ns
                            })
                        })
                    })
                    .collect();
                warm.wait();
                let start = Instant::now();
                let rcpu = ThreadTime::now();
                go.wait();
                let mut drained = 0usize;
                loop {
                    let done = finished.load(Ordering::Acquire) == THREADS;
                    let before = drained;
                    drained += reader.sweep_active(quantum, done, |s1, s2| {
                        black_box(s1);
                        black_box(s2);
                    });
                    if before == drained {
                        if done && pool.free_blocks() == pool.allocated_blocks() {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                let rns = rcpu.elapsed().as_nanos();
                let elapsed = start.elapsed().as_secs_f64();
                let ens: u128 = writers.into_iter().map(|h| h.join().unwrap()).sum();
                (
                    drained as f64 / elapsed / 1e6,
                    ens as f64 / attempts as f64,
                    rns as f64 / drained as f64,
                    drained,
                )
            })
        }
    };
    assert_eq!(drained, attempts);
    println!(
        "{:<42} | {:>10.2} | {:>11.1} | {:>11.1}",
        label, m_rows_s, emit_ns, read_ns
    );
}

fn bench_tracing_compact(
    label: &str,
    blocks: usize,
    max_blocks: usize,
    depth: usize,
    quantum: usize,
    use_static_dispatch: bool,
) {
    const THREADS: usize = 16;
    const CYCLES: usize = 80_000;
    let attempts = THREADS * CYCLES * 3;
    let warm = Barrier::new(THREADS + 1);
    let go = Barrier::new(THREADS + 1);
    let finished = AtomicUsize::new(0);

    let cfg = hazard_lease::Config {
        initial_blocks: blocks,
        max_blocks,
        depth,
        pressure_watermark: (blocks / 4).max(1),
        idle_recall_sweeps: 32,
    };
    let (pool, mut reader) = hazard_lease::pool::<CompactEvent>(cfg);
    let pool_tx = pool.clone();
    let capture = CompactCapture::new(false, move |mut row| {
        if T_TIMED.get() {
            T_H_CURSOR.with_borrow_mut(|c| {
                while let Err((_, r)) = pool_tx.offer(c, row) {
                    row = r;
                    thread::yield_now();
                }
            });
        }
    });
    let subscriber = tracing_subscriber::registry().with(capture);
    let dispatch = if use_static_dispatch {
        let _ = tracing::subscriber::set_global_default(subscriber);
        tracing::dispatcher::get_default(|d| d.clone())
    } else {
        tracing::Dispatch::new(subscriber)
    };

    let (m_rows_s, emit_ns, read_ns, drained) = thread::scope(|s| {
        let writers: Vec<_> = (0..THREADS)
            .map(|id| {
                let (warm, go, finished, dispatch) = (&warm, &go, &finished, &dispatch);
                s.spawn(move || {
                    tracing::dispatcher::with_default(dispatch, || {
                        for n in 0..128 {
                            tracing_cycle(id, n);
                        }
                        T_TIMED.set(true);
                        warm.wait();
                        go.wait();
                        let cpu = ThreadTime::now();
                        for n in 0..CYCLES {
                            tracing_cycle(id, n);
                        }
                        let ns = cpu.elapsed().as_nanos();
                        T_TIMED.set(false);
                        T_H_CURSOR.take();
                        finished.fetch_add(1, Ordering::Release);
                        ns
                    })
                })
            })
            .collect();
        warm.wait();
        let start = Instant::now();
        let rcpu = ThreadTime::now();
        go.wait();
        let mut drained = 0usize;
        loop {
            let done = finished.load(Ordering::Acquire) == THREADS;
            let before = drained;
            drained += reader.sweep_active(quantum, done, |s1, s2| {
                black_box(s1);
                black_box(s2);
            });
            if before == drained {
                if done && pool.free_blocks() == pool.allocated_blocks() {
                    break;
                }
                thread::yield_now();
            }
        }
        let rns = rcpu.elapsed().as_nanos();
        let elapsed = start.elapsed().as_secs_f64();
        let ens: u128 = writers.into_iter().map(|h| h.join().unwrap()).sum();
        (
            drained as f64 / elapsed / 1e6,
            ens as f64 / attempts as f64,
            rns as f64 / drained as f64,
            drained,
        )
    });
    assert_eq!(drained, attempts);
    println!(
        "{:<42} | {:>10.2} | {:>11.1} | {:>11.1}",
        label, m_rows_s, emit_ns, read_ns
    );
}

fn run_tracing_suite() {
    println!("=== 2. Real `tracing` Workload (16 Threads x 80,000 Triples = 3,840,000 Rows, Lossless) ===");
    println!(
        "{:<42} | {:>10} | {:>11} | {:>11}",
        "Mode", "M rows/s", "Emit ns/row", "Read ns/row"
    );
    println!("{}", "-".repeat(82));
    bench_tracing_obs("tls_grants   336B  64x64   (Arc)", Transport::TlsGrants, 64, 64, 32);
    bench_tracing_obs("safe_grants  336B  64x64   (Arc)", Transport::SafeGrants, 64, 64, 32);
    bench_tracing_obs("hazard_lease 336B  64x64   (Arc)", Transport::HazardLease, 64, 64, 32);
    // Equal payload bytes (~1.38 MiB): 64 * 336 slots of 64 B vs 64 * 64 slots of 336 B!
    bench_tracing_compact("hazard_lease  64B  64x336  (Arc, =bytes)", 64, 64, 336, 168, false);
    bench_tracing_compact("hazard_lease  64B  64x2048 (Arc, prod)", 64, 128, 2048, 512, false);
    // Static dispatch MUST be last because global default can only be installed once per process.
    bench_tracing_compact("hazard_lease  64B  64x2048 (Static, prod)", 64, 128, 2048, 512, true);
    println!();
}

// --- Section 3: Fragmentation (12 quiet parked writers + 4 hot bursty writers) ---

fn run_fragmentation_case(
    label: &str,
    initial_blocks: usize,
    max_blocks: usize,
    depth: usize,
    pressure_watermark: usize,
    idle_recall_sweeps: u32,
    periodic_recall: usize,
) {
    const QUIET: usize = 12;
    const HOT: usize = 4;
    const HOT_ROWS: usize = 400_000;
    let cfg = hazard_lease::Config {
        initial_blocks,
        max_blocks,
        depth,
        pressure_watermark,
        idle_recall_sweeps,
    };
    let (pool, mut reader) = hazard_lease::pool::<Pod64>(cfg);
    let quiet_parked = Barrier::new(QUIET + 1);
    let release_quiet = AtomicBool::new(false);
    let hot_done = AtomicUsize::new(0);
    let refills = AtomicUsize::new(0);

    let (m_rows_s, stalls, alloc_end, stats) = thread::scope(|s| {
        // 12 quiet threads each emit 1 row, then sit parked holding their partial blocks!
        for _ in 0..QUIET {
            let (pool, quiet_parked, release_quiet) = (&pool, &quiet_parked, &release_quiet);
            s.spawn(move || {
                let mut c = hazard_lease::Cursor::default();
                let _ = pool.offer(&mut c, Pod64::default());
                quiet_parked.wait();
                while !release_quiet.load(Ordering::Acquire) {
                    thread::sleep(std::time::Duration::from_millis(2));
                }
                // Wake up and emit 1 final row after being recalled!
                let mut row = Pod64::default();
                while let Err((_, r)) = pool.offer(&mut c, row) {
                    row = r;
                    thread::yield_now();
                }
            });
        }
        quiet_parked.wait();

        let start = Instant::now();
        for _ in 0..HOT {
            let (pool, hot_done, refills) = (&pool, &hot_done, &refills);
            s.spawn(move || {
                let mut c = hazard_lease::Cursor::default();
                let mut local_stalls = 0usize;
                for _ in 0..HOT_ROWS {
                    let mut row = Pod64::default();
                    while let Err((_, r)) = pool.offer(&mut c, row) {
                        local_stalls += 1;
                        row = r;
                        thread::yield_now();
                    }
                }
                refills.fetch_add(local_stalls, Ordering::Relaxed);
                hot_done.fetch_add(1, Ordering::Release);
            });
        }

        let mut drained = 0usize;
        let mut sweeps = 0usize;
        let mut released = false;
        loop {
            let done = hot_done.load(Ordering::Acquire) == HOT;
            if done && !released {
                release_quiet.store(true, Ordering::Release);
                released = true;
            }
            sweeps += 1;
            let force = (periodic_recall > 0 && sweeps.is_multiple_of(periodic_recall)) || done;
            let got = reader.sweep_active(depth / 2, force, |s1, s2| {
                black_box(s1);
                black_box(s2);
            });
            drained += got;
            if done && drained >= QUIET * 2 + HOT * HOT_ROWS {
                break;
            }
            if got == 0 {
                thread::yield_now();
            }
        }
        let elapsed = start.elapsed().as_secs_f64();
        (
            drained as f64 / elapsed / 1e6,
            refills.load(Ordering::Relaxed),
            pool.allocated_blocks(),
            reader.stats(),
        )
    });

    println!(
        "{:<34} | {:>7.2} | {:>8} | {:>5} | {:>5} | {:>7} | {:>8}",
        label,
        m_rows_s,
        stalls,
        alloc_end,
        stats.membarriers,
        stats.partial_recalls,
        stats.full_retires
    );
}

fn run_fragmentation_suite() {
    println!("=== 3. Fragmentation: 12 Parked Partial Writers + 4 Hot Writers (1.6M rows, 64B, depth=512) ===");
    println!(
        "{:<34} | {:>7} | {:>8} | {:>5} | {:>5} | {:>7} | {:>8}",
        "Policy (16 init blocks)", "M/s", "NoGrant", "Blks", "MBarr", "PRecall", "FRetire"
    );
    println!("{}", "-".repeat(86));
    run_fragmentation_case("Fixed 16, periodic-only (256)", 16, 16, 512, 0, 0, 256);
    run_fragmentation_case("Fixed 16, pressure + age(16)", 16, 16, 512, 4, 16, 0);
    run_fragmentation_case("Grow 16->64, pressure + age(16)", 16, 64, 512, 4, 16, 0);
    println!();
}

fn main() {
    print_size_anatomy();
    run_raw_suite();
    run_tracing_suite();
    run_fragmentation_suite();
}
