#![deny(unsafe_code)]

use per_cpu_soa_pipeline::{
    DeliveryPolicy, LEVEL_ERROR, LEVEL_INFO, SoaDirectSink, SoaFlightRecorderConfig, SoaTilePool,
    SoaTracingLayer, SoaTracingSubscriber, SoaWeaveSpan, emit_direct_http, emit_direct_mixed,
    emit_direct_scalar, num_logical_cpus, probe_rseq, reset_thread_state, spawn_arrow_consumer,
    spawn_flight_recorder_consumer, with_local_soa_direct,
};
use std::{
    hint::black_box,
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{
    DeliveryPolicy as CapturePolicy, TracingLayer, TracingSite, reset_thread_cursor,
};
use trace_clock_rdtsc::{Clock, RdtscClock, StrictRdtscClock};
use trace_driver::{AdaptiveBackoff, DriverHandle};
use trace_event::EventSlot;
use trace_lease::{Config as LeaseConfig, pool as lease_pool};
use tracing::dispatcher;
use tracing_subscriber::layer::SubscriberExt;

const ROUTES: [&str; 4] = [
    "/api/v1/orders",
    "/api/v1/payments/authorize",
    "/api/v1/inventory/reserve",
    "/api/v1/users/profile",
];
const USERS: [&str; 4] = ["user_10492", "user_88421", "user_55019", "user_33104"];
const REGIONS: [&str; 4] = ["us-east", "us-west", "eu-central", "ap-northeast"];

fn baseline_known_keys() -> [KnownKey; 5] {
    [
        KnownKey::u64("status"),
        KnownKey::u64("latency_us"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
        KnownKey::dict_str("user"),
    ]
}

#[derive(Clone, Copy)]
enum Workload {
    /// Scalar + known-string HTTP span + event (known keys only).
    KnownHttp,
    /// Mixed known keys + arbitrary dynamic unknown fields (`region`, `retries`, `msg`).
    MixedDynamic,
}

impl Workload {
    fn label(self) -> &'static str {
        match self {
            Self::KnownHttp => "Workload 1A: Known-Key HTTP Trace (span + event)",
            Self::MixedDynamic => "Workload 1B: Mixed Known + Dynamic Unknown Fields (span + event)",
        }
    }
}

#[derive(Debug)]
struct Bench1Row {
    name: &'static str,
    threads: usize,
    requests: usize,
    rows: usize,
    batches: usize,
    emit_ms: f64,
    e2e_ms: f64,
    fallbacks: u64,
}

impl Bench1Row {
    fn print(&self) {
        let req_m_s = (self.requests as f64) / (self.e2e_ms * 1_000.0);
        let row_m_s = (self.rows as f64) / (self.e2e_ms * 1_000.0);
        let emit_ns_req = (self.emit_ms * 1_000_000.0 * self.threads as f64) / self.requests as f64;
        let e2e_ns_row = (self.e2e_ms * 1_000_000.0) / self.rows as f64;
        println!(
            "| {:<46} | {:>2}T | {:>7.2} | {:>7.2} | {:>8.1} | {:>6.1} | {:>6} | {:>6} |",
            self.name,
            self.threads,
            req_m_s,
            row_m_s,
            emit_ns_req,
            e2e_ns_row,
            self.batches,
            self.fallbacks
        );
    }
}

fn run_tracing_workload(iters: usize, workload: Workload) {
    match workload {
        Workload::KnownHttp => {
            for i in 0..iters {
                let route = ROUTES[i & 3];
                let user = USERS[(i >> 2) & 3];
                let lat = 15 + ((i as u64) & 511);
                let span = tracing::info_span!("http_req", route = route, status = 200_u64);
                let _g = span.enter();
                tracing::info!(
                    status = 200_u64,
                    latency_us = lat,
                    ok = true,
                    route = route,
                    user = user,
                );
            }
        }
        Workload::MixedDynamic => {
            for i in 0..iters {
                let route = ROUTES[i & 3];
                let user = USERS[(i >> 2) & 3];
                let region = REGIONS[(i >> 4) & 3];
                let lat = 15 + ((i as u64) & 511);
                let retries = (i & 3) as u64;
                let span = tracing::info_span!(
                    "http_req_mix",
                    route = route,
                    status = 200_u64,
                    region = region,
                );
                let _g = span.enter();
                tracing::info!(
                    status = 200_u64,
                    latency_us = lat,
                    ok = true,
                    route = route,
                    user = user,
                    region = region,
                    retries = retries,
                    msg = "handled",
                );
            }
        }
    }
}

fn bench1_baseline(
    clock: RdtscClock,
    threads: usize,
    reqs_per_thread: usize,
    workload: Workload,
) -> Bench1Row {
    let cfg = LeaseConfig {
        initial_blocks: 64,
        max_blocks: 256,
        depth: 1024,
        spill_bytes_per_block: 128 * 1024,
        pressure_watermark: 2,
        idle_recall_sweeps: 32,
    };
    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
    let rows_out = Arc::new(AtomicUsize::new(0));
    let batches_out = Arc::new(AtomicUsize::new(0));
    let rows_bg = Arc::clone(&rows_out);
    let batches_bg = Arc::clone(&batches_out);
    let known = baseline_known_keys();

    let proc = ArrowProcessor::new(&known, 1024, move |batch| {
        rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
        batches_bg.fetch_add(1, Ordering::Relaxed);
    });

    let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1024);

    let layer = TracingLayer::single(Arc::clone(&pool), clock, CapturePolicy::Authoritative, true);
    let sub = tracing_subscriber::registry().with(layer);
    let dispatch = dispatcher::Dispatch::new(sub);

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_cursor();
            b.wait();
            dispatcher::with_default(&d, || run_tracing_workload(reqs_per_thread, workload));
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let emit_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    let _proc = driver.shutdown();
    let e2e_ms = t0.elapsed().as_secs_f64() * 1_000.0;

    Bench1Row {
        name: "Baseline (Registry+TracingLayer+Pool+Arrow)",
        threads,
        requests: threads * reqs_per_thread,
        rows: rows_out.load(Ordering::Relaxed),
        batches: batches_out.load(Ordering::Relaxed),
        emit_ms,
        e2e_ms,
        fallbacks: 0,
    }
}

fn bench1_soa_layer(
    clock: RdtscClock,
    threads: usize,
    reqs_per_thread: usize,
    workload: Workload,
) -> Bench1Row {
    let cpus = num_logical_cpus();
    let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |batch| {
        black_box(batch.num_rows());
    });

    let sub = tracing_subscriber::registry().with(SoaTracingLayer::new(
        Arc::clone(&pool),
        clock,
        true,
    ));
    let dispatch = dispatcher::Dispatch::new(sub);

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_state();
            b.wait();
            dispatcher::with_default(&d, || run_tracing_workload(reqs_per_thread, workload));
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let emit_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    pool.flush_and_close();
    let stats = consumer.join().unwrap();
    let e2e_ms = t0.elapsed().as_secs_f64() * 1_000.0;

    Bench1Row {
        name: "SoaTracingLayer + Registry -> Per-CPU SoA",
        threads,
        requests: threads * reqs_per_thread,
        rows: stats.total_rows,
        batches: stats.total_batches,
        emit_ms,
        e2e_ms,
        fallbacks: pool.slot_contention_fallbacks(),
    }
}

fn bench1_soa_subscriber(
    clock: RdtscClock,
    threads: usize,
    reqs_per_thread: usize,
    workload: Workload,
) -> Bench1Row {
    let cpus = num_logical_cpus();
    let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |batch| {
        black_box(batch.num_rows());
    });

    let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
    let dispatch = dispatcher::Dispatch::new(sub);

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_state();
            b.wait();
            dispatcher::with_default(&d, || run_tracing_workload(reqs_per_thread, workload));
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let emit_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    pool.flush_and_close();
    let stats = consumer.join().unwrap();
    let e2e_ms = t0.elapsed().as_secs_f64() * 1_000.0;

    Bench1Row {
        name: "SoaTracingSubscriber (zero-Reg) -> Per-CPU SoA",
        threads,
        requests: threads * reqs_per_thread,
        rows: stats.total_rows,
        batches: stats.total_batches,
        emit_ms,
        e2e_ms,
        fallbacks: pool.slot_contention_fallbacks(),
    }
}

fn bench1_soa_weave(
    clock: RdtscClock,
    threads: usize,
    reqs_per_thread: usize,
    workload: Workload,
) -> Bench1Row {
    let cpus = num_logical_cpus();
    let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
    let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), clock));
    let span_site = sink.register_site("app::http", "http_req", LEVEL_INFO);
    let ev_site = sink.register_site("app::http", "http_event", LEVEL_INFO);

    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |batch| {
        black_box(batch.num_rows());
    });

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let s = Arc::clone(&sink);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            with_local_soa_direct(s, || {
                b.wait();
                match workload {
                    Workload::KnownHttp => {
                        for i in 0..reqs_per_thread {
                            let route = ROUTES[i & 3];
                            let user = USERS[(i >> 2) & 3];
                            let lat = 15 + ((i as u64) & 511);
                            let _span = SoaWeaveSpan::open_http(span_site, LEVEL_INFO, route, 200);
                            emit_direct_http(ev_site, LEVEL_INFO, 200, lat, true, route, user);
                        }
                    }
                    Workload::MixedDynamic => {
                        for i in 0..reqs_per_thread {
                            let route = ROUTES[i & 3];
                            let user = USERS[(i >> 2) & 3];
                            let region = REGIONS[(i >> 4) & 3];
                            let lat = 15 + ((i as u64) & 511);
                            let retries = (i & 3) as u64;
                            let _span = SoaWeaveSpan::open_mixed(
                                span_site,
                                LEVEL_INFO,
                                route,
                                200,
                                region,
                            );
                            emit_direct_mixed(
                                ev_site,
                                LEVEL_INFO,
                                200,
                                lat,
                                true,
                                route,
                                user,
                                region,
                                retries,
                                "handled",
                            );
                        }
                    }
                }
            });
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let emit_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    pool.flush_and_close();
    let stats = consumer.join().unwrap();
    let e2e_ms = t0.elapsed().as_secs_f64() * 1_000.0;

    Bench1Row {
        name: "SoaWeaveSpan (native 16B) -> Per-CPU SoA",
        threads,
        requests: threads * reqs_per_thread,
        rows: stats.total_rows,
        batches: stats.total_batches,
        emit_ms,
        e2e_ms,
        fallbacks: pool.slot_contention_fallbacks(),
    }
}

fn run_bench1(clock: RdtscClock) {
    println!("\n===============================================================================");
    println!("BENCH 1: End-to-End `tracing` Front-Ends -> Zero-Copy Arrow (1 Arrow Core)");
    println!("===============================================================================");

    for workload in [Workload::KnownHttp, Workload::MixedDynamic] {
        println!("\n### {}", workload.label());
        println!(
            "| {:<46} | {:>3} | {:>7} | {:>7} | {:>8} | {:>6} | {:>6} | {:>6} |",
            "Pipeline", "Thr", "Mreq/s", "Mrow/s", "ns/req*", "ns/row", "Batch", "Retry"
        );
        println!(
            "|{:-<48}|{:->5}|{:->9}|{:->9}|{:->10}|{:->8}|{:->8}|{:->8}|",
            "", "", "", "", "", "", "", ""
        );

        for (threads, reqs_per_thread) in [(1usize, 150_000usize), (16usize, 60_000usize)] {
            bench1_baseline(clock, threads, reqs_per_thread, workload).print();
            bench1_soa_layer(clock, threads, reqs_per_thread, workload).print();
            bench1_soa_subscriber(clock, threads, reqs_per_thread, workload).print();
            bench1_soa_weave(clock, threads, reqs_per_thread, workload).print();
        }
        println!("*ns/req = per-thread producer wall time / req; ns/row = E2E wall time / total rows");
    }
}

// =============================================================================
// BENCH 2: Burst vs Parked-Stranding vs Sparse L1-Thrashing Cache-Line Trade-off
// =============================================================================

/// Evicts the 32 KiB L1D cache by striding 64B across a 64 KiB buffer `rounds` times.
#[inline(never)]
fn l1_thrash_work(buf: &mut [u8], rounds: usize, seed: usize) -> u64 {
    let mut acc = seed as u64;
    let mask = buf.len() - 1;
    let mut idx = (seed.wrapping_mul(2654435761)) & mask;
    for _ in 0..rounds {
        // Touch 64 bytes stride across 64 KiB = 1,024 cache lines (2x 32 KiB L1D!)
        let v = buf[idx];
        acc = acc.wrapping_add(u64::from(v)).rotate_left(7);
        buf[idx] = acc as u8;
        idx = (idx + 64) & mask;
    }
    black_box(acc)
}

fn calibrate_l1_rounds(target_ns: f64) -> usize {
    let mut buf = vec![1u8; 64 * 1024];
    // Start with 1,024 steps (one full 64 KiB L1D sweep = 1,024 cache lines).
    let probe_rounds = 1024usize;
    let probe_iters = 5_000usize;
    let t0 = Instant::now();
    let mut acc = 0u64;
    for i in 0..probe_iters {
        acc ^= l1_thrash_work(&mut buf, probe_rounds, i);
    }
    black_box(acc);
    let ns_per_sweep = t0.elapsed().as_nanos() as f64 / probe_iters as f64;
    let scaled = ((target_ns / ns_per_sweep) * probe_rounds as f64).round() as usize;
    // Always touch at least 512 distinct cache lines (32 KiB = full L1D eviction).
    scaled.max(512)
}

fn measure_sparse(
    strict: StrictRdtscClock,
    bracket_overhead_ns: u64,
    label: &str,
    iters: usize,
    rounds: usize,
    scratch: &mut [u8],
    mut emit_fn: impl FnMut(usize),
) {
    let cal = strict.calibration();
    let mut samples = Vec::with_capacity(iters);
    let mut acc = 0u64;
    // Warmup 512 iters so callsite plans and initial tile/block are ready.
    for i in 0..512 {
        acc ^= l1_thrash_work(scratch, rounds, i);
        emit_fn(i);
    }
    for i in 0..iters {
        acc ^= l1_thrash_work(scratch, rounds, i + 512);
        let t0 = strict.now();
        emit_fn(i);
        let t1 = strict.now();
        samples.push(cal.duration_ns(t0, t1).saturating_sub(bracket_overhead_ns));
    }
    black_box(acc);
    let sum: u64 = samples.iter().sum();
    let mean = sum as f64 / samples.len() as f64;
    samples.sort_unstable();
    let p50 = samples[samples.len() / 2];
    let p99 = samples[(samples.len() * 99) / 100];
    println!("| {:<48} | {:>8.1} | {:>7} | {:>7} |", label, mean, p50, p99);
}

fn run_bench2(clock: RdtscClock) {
    println!("\n===============================================================================");
    println!("BENCH 2: Burst vs 256T Parked-Stranding vs Sparse L1-Cold Cache-Line Trade-off");
    println!("===============================================================================");

    // --- 2(i) 16T Tight Burst (single `tracing::info!` per iter) ---
    const BURST_THREADS: usize = 16;
    const BURST_PER_T: usize = 100_000;
    const BURST_TOTAL: usize = BURST_THREADS * BURST_PER_T;

    println!("\n### 2(i) 16T Tight Burst (1.6M `tracing::info!` HTTP events, 1 Arrow Core)");
    println!(
        "| {:<44} | {:>8} | {:>8} | {:>10} | {:>8} |",
        "Architecture", "Emit ns", "E2E M/s", "Mem (MiB)", "Retries"
    );
    println!(
        "|{:-<46}|{:->10}|{:->10}|{:->12}|{:->10}|",
        "", "", "", "", ""
    );

    // 2(i) AoS Pool + TracingLayer
    {
        let cfg = LeaseConfig {
            initial_blocks: 64,
            max_blocks: 256,
            depth: 1024,
            spill_bytes_per_block: 128 * 1024,
            pressure_watermark: 2,
            idle_recall_sweeps: 32,
        };
        let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
        let known = baseline_known_keys();
        let proc = ArrowProcessor::new(&known, 1024, |b| {
            black_box(b.num_rows());
        });
        let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1024);

        let sub = tracing_subscriber::registry().with(TracingLayer::single(
            Arc::clone(&pool),
            clock,
            CapturePolicy::Authoritative,
            false,
        ));
        let dispatch = dispatcher::Dispatch::new(sub);
        let barrier = Arc::new(Barrier::new(BURST_THREADS + 1));
        let mut hs = Vec::new();
        for _ in 0..BURST_THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            hs.push(thread::spawn(move || {
                reset_thread_cursor();
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..BURST_PER_T {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in hs {
            h.join().unwrap();
        }
        let emit_ns = (t0.elapsed().as_nanos() as f64 * BURST_THREADS as f64) / BURST_TOTAL as f64;
        let _ = driver.shutdown();
        let e2e_s = t0.elapsed().as_secs_f64();
        let blocks = pool.allocated_blocks();
        let mem_mib = (blocks * (1024 * 64 + 128 * 1024)) as f64 / (1024.0 * 1024.0);
        println!(
            "| {:<44} | {:>8.1} | {:>8.2} | {:>10.2} | {:>8} |",
            "AoS (Registry + TracingLayer + LeasePool)",
            emit_ns,
            (BURST_TOTAL as f64 / 1e6) / e2e_s,
            mem_mib,
            0
        );
    }

    // 2(i) Per-CPU SoA + SoaTracingLayer
    {
        let cpus = num_logical_cpus();
        let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
            black_box(b.num_rows());
        });
        let sub = tracing_subscriber::registry().with(SoaTracingLayer::new(
            Arc::clone(&pool),
            clock,
            false,
        ));
        let dispatch = dispatcher::Dispatch::new(sub);
        let barrier = Arc::new(Barrier::new(BURST_THREADS + 1));
        let mut hs = Vec::new();
        for _ in 0..BURST_THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            hs.push(thread::spawn(move || {
                reset_thread_state();
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..BURST_PER_T {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in hs {
            h.join().unwrap();
        }
        let emit_ns = (t0.elapsed().as_nanos() as f64 * BURST_THREADS as f64) / BURST_TOTAL as f64;
        pool.flush_and_close();
        let _ = consumer.join().unwrap();
        let e2e_s = t0.elapsed().as_secs_f64();
        let mem_mib = pool.allocated_memory_bytes() as f64 / (1024.0 * 1024.0);
        println!(
            "| {:<44} | {:>8.1} | {:>8.2} | {:>10.2} | {:>8} |",
            "Per-CPU SoA (Registry + SoaTracingLayer)",
            emit_ns,
            (BURST_TOTAL as f64 / 1e6) / e2e_s,
            mem_mib,
            pool.slot_contention_fallbacks()
        );
    }

    // 2(i) Per-CPU SoA + SoaTracingSubscriber (zero-Registry)
    {
        let cpus = num_logical_cpus();
        let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
            black_box(b.num_rows());
        });
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(sub);
        let barrier = Arc::new(Barrier::new(BURST_THREADS + 1));
        let mut hs = Vec::new();
        for _ in 0..BURST_THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            hs.push(thread::spawn(move || {
                reset_thread_state();
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..BURST_PER_T {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in hs {
            h.join().unwrap();
        }
        let emit_ns = (t0.elapsed().as_nanos() as f64 * BURST_THREADS as f64) / BURST_TOTAL as f64;
        pool.flush_and_close();
        let _ = consumer.join().unwrap();
        let e2e_s = t0.elapsed().as_secs_f64();
        let mem_mib = pool.allocated_memory_bytes() as f64 / (1024.0 * 1024.0);
        println!(
            "| {:<44} | {:>8.1} | {:>8.2} | {:>10.2} | {:>8} |",
            "Per-CPU SoA (SoaTracingSubscriber zero-Reg)",
            emit_ns,
            (BURST_TOTAL as f64 / 1e6) / e2e_s,
            mem_mib,
            pool.slot_contention_fallbacks()
        );
    }

    // --- 2(ii) 256T Parked-Stranding (240 parked + 16 active emitting 1.6M) ---
    println!("\n### 2(ii) 256T Parked-Stranding (240 parked + 16 active = 1,600,240 `tracing::info!`)");
    println!(
        "| {:<42} | {:>10} | {:>9} | {:>10} | {:>8} | {:>8} |",
        "Architecture", "Blocks/T", "Mem (MiB)", "Rows Out", "E2E M/s", "Lossless"
    );
    println!(
        "|{:-<44}|{:->12}|{:->11}|{:->12}|{:->10}|{:->10}|",
        "", "", "", "", "", ""
    );

    const PARKED: usize = 240;
    const EXPECTED_256: usize = PARKED + BURST_TOTAL;

    // 2(ii) AoS LeasePool under 240 parked threads
    {
        let cfg = LeaseConfig {
            initial_blocks: 64,
            max_blocks: 320,
            depth: 1024,
            spill_bytes_per_block: 128 * 1024,
            pressure_watermark: 2,
            idle_recall_sweeps: 32,
        };
        let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
        let rows_out = Arc::new(AtomicUsize::new(0));
        let rows_bg = Arc::clone(&rows_out);
        let known = baseline_known_keys();
        let proc = ArrowProcessor::new(&known, 1024, move |b| {
            rows_bg.fetch_add(b.num_rows(), Ordering::Relaxed);
        });
        let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1024);

        let sub = tracing_subscriber::registry().with(TracingLayer::single(
            Arc::clone(&pool),
            clock,
            CapturePolicy::Authoritative,
            false,
        ));
        let dispatch = dispatcher::Dispatch::new(sub);
        let parked_done = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let mut parked_hs = Vec::with_capacity(PARKED);
        for tid in 0..PARKED {
            let d = dispatch.clone();
            let done = Arc::clone(&parked_done);
            let g = Arc::clone(&gate);
            parked_hs.push(thread::spawn(move || {
                dispatcher::with_default(&d, || {
                    tracing::info!(
                        status = 200_u64,
                        latency_us = tid as u64,
                        ok = true,
                        route = "/parked",
                        user = "sleeper"
                    );
                });
                done.fetch_add(1, Ordering::Release);
                let (mu, cv) = &*g;
                let mut rel = mu.lock().unwrap();
                while !*rel {
                    rel = cv.wait(rel).unwrap();
                }
            }));
        }
        while parked_done.load(Ordering::Acquire) < PARKED {
            thread::yield_now();
        }

        let barrier = Arc::new(Barrier::new(BURST_THREADS + 1));
        let mut active_hs = Vec::with_capacity(BURST_THREADS);
        for _ in 0..BURST_THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            active_hs.push(thread::spawn(move || {
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..BURST_PER_T {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in active_hs {
            h.join().unwrap();
        }
        let peak_blocks = pool.allocated_blocks();
        let _ = driver.flush();
        let e2e_s = t0.elapsed().as_secs_f64();
        let rows = rows_out.load(Ordering::Relaxed);
        let mem_mib = (peak_blocks * (1024 * 64 + 128 * 1024)) as f64 / (1024.0 * 1024.0);
        println!(
            "| {:<42} | {:>10} | {:>9.2} | {:>10} | {:>8.2} | {:>8} |",
            "AoS LeasePool (age-recall, 320 max)",
            format!("{peak_blocks} blks"),
            mem_mib,
            rows,
            (rows as f64 / 1e6) / e2e_s,
            if rows == EXPECTED_256 { "YES" } else { "NO" }
        );

        let _ = driver.shutdown();
        {
            let (mu, cv) = &*gate;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }
        for h in parked_hs {
            h.join().unwrap();
        }
    }

    // 2(ii) Per-CPU SoA TilePool under 240 parked threads
    {
        let cpus = num_logical_cpus();
        let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 32, DeliveryPolicy::Authoritative);
        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
            black_box(b.num_rows());
        });
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(sub);
        let parked_done = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let mut parked_hs = Vec::with_capacity(PARKED);
        for tid in 0..PARKED {
            let d = dispatch.clone();
            let done = Arc::clone(&parked_done);
            let g = Arc::clone(&gate);
            parked_hs.push(thread::spawn(move || {
                dispatcher::with_default(&d, || {
                    tracing::info!(
                        status = 200_u64,
                        latency_us = tid as u64,
                        ok = true,
                        route = "/parked",
                        user = "sleeper"
                    );
                });
                done.fetch_add(1, Ordering::Release);
                let (mu, cv) = &*g;
                let mut rel = mu.lock().unwrap();
                while !*rel {
                    rel = cv.wait(rel).unwrap();
                }
            }));
        }
        while parked_done.load(Ordering::Acquire) < PARKED {
            thread::yield_now();
        }

        let barrier = Arc::new(Barrier::new(BURST_THREADS + 1));
        let mut active_hs = Vec::with_capacity(BURST_THREADS);
        for _ in 0..BURST_THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            active_hs.push(thread::spawn(move || {
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..BURST_PER_T {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in active_hs {
            h.join().unwrap();
        }
        let active_slots = pool.active_slot_count();
        let alloc_tiles = pool.allocated_tiles();
        let mem_mib = pool.allocated_memory_bytes() as f64 / (1024.0 * 1024.0);
        pool.flush_and_close();
        let stats = consumer.join().unwrap();
        let e2e_s = t0.elapsed().as_secs_f64();

        println!(
            "| {:<42} | {:>10} | {:>9.2} | {:>10} | {:>8.2} | {:>8} |",
            "Per-CPU SoA (O(P=16) active, 48 max)",
            format!("{active_slots}/{alloc_tiles} tls"),
            mem_mib,
            stats.total_rows,
            (stats.total_rows as f64 / 1e6) / e2e_s,
            if stats.total_rows == EXPECTED_256 {
                "YES"
            } else {
                "NO"
            }
        );

        {
            let (mu, cv) = &*gate;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }
        for h in parked_hs {
            h.join().unwrap();
        }
    }

    // --- 2(iii) Sparse Emitters with Synthetic L1-Thrashing (~500 ns & ~5 us) ---
    println!("\n### 2(iii) Sparse Emitters with L1D-Evicting Work Between Every `tracing::info!`");
    println!("(64 KiB stride-64B sweep evicts 32 KiB L1D cache before EVERY emit — testing options0 §3B)");
    println!("(Measured directly via serialized `lfence; rdtsc` around each emit after L1 eviction, minus empty bracket overhead)");

    let strict = StrictRdtscClock::new();
    let cal = strict.calibration();
    // Calibrate empty `lfence; rdtsc` bracket overhead (median of 10,000 samples).
    let mut bracket_samples = Vec::with_capacity(10_000);
    for _ in 0..10_000 {
        let a = strict.now();
        let b = strict.now();
        bracket_samples.push(cal.duration_ns(a, b));
    }
    bracket_samples.sort_unstable();
    let bracket_overhead_ns = bracket_samples[bracket_samples.len() / 2];

    for (label, target_ns, iters) in [
        ("~500 ns L1-thrash between emits", 500.0_f64, 50_000usize),
        ("~5 us L1-thrash between emits", 5_000.0_f64, 20_000usize),
    ] {
        let rounds = calibrate_l1_rounds(target_ns);
        let mut scratch = vec![1u8; 64 * 1024];

        let t0 = Instant::now();
        let mut acc = 0u64;
        for i in 0..iters {
            acc ^= l1_thrash_work(&mut scratch, rounds, i);
        }
        black_box(acc);
        let work_ns = t0.elapsed().as_nanos() as f64 / iters as f64;

        println!(
            "\n#### {label} (rounds={rounds}, work={work_ns:.0} ns/iter, bracket={bracket_overhead_ns} ns, N={iters})"
        );
        println!(
            "| {:<48} | {:>8} | {:>7} | {:>7} |",
            "Emitter + Backend (L1D-cold on every emit)", "Mean ns", "p50 ns", "p99 ns"
        );
        println!("|{:-<50}|{:->10}|{:->9}|{:->9}|", "", "", "", "");

        // 1. AoS (Registry + TracingLayer + Pool) - HTTP (5 fields: 3 scalar + 2 strings)
        {
            let cfg = LeaseConfig {
                initial_blocks: 32,
                max_blocks: 128,
                depth: 1024,
                spill_bytes_per_block: 128 * 1024,
                pressure_watermark: 2,
                idle_recall_sweeps: 32,
            };
            let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
            let known = baseline_known_keys();
            let proc = ArrowProcessor::new(&known, 1024, |b| {
                black_box(b.num_rows());
            });
            let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1024);
            let sub = tracing_subscriber::registry().with(TracingLayer::single(
                Arc::clone(&pool),
                clock,
                CapturePolicy::Authoritative,
                false,
            ));
            let dispatch = dispatcher::Dispatch::new(sub);
            reset_thread_cursor();
            dispatcher::with_default(&dispatch, || {
                measure_sparse(
                    strict,
                    bracket_overhead_ns,
                    "AoS (Registry + TracingLayer) [HTTP 5-field]",
                    iters,
                    rounds,
                    &mut scratch,
                    |i| {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    },
                );
            });
            let _ = driver.shutdown();
        }

        // 2. AoS (Registry + TracingLayer + Pool) - Scalar-only (3 fields)
        {
            let cfg = LeaseConfig {
                initial_blocks: 32,
                max_blocks: 128,
                depth: 1024,
                spill_bytes_per_block: 128 * 1024,
                pressure_watermark: 2,
                idle_recall_sweeps: 32,
            };
            let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
            let known = baseline_known_keys();
            let proc = ArrowProcessor::new(&known, 1024, |b| {
                black_box(b.num_rows());
            });
            let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1024);
            let sub = tracing_subscriber::registry().with(TracingLayer::single(
                Arc::clone(&pool),
                clock,
                CapturePolicy::Authoritative,
                false,
            ));
            let dispatch = dispatcher::Dispatch::new(sub);
            reset_thread_cursor();
            dispatcher::with_default(&dispatch, || {
                measure_sparse(
                    strict,
                    bracket_overhead_ns,
                    "AoS (Registry + TracingLayer) [Scalar 3-fld]",
                    iters,
                    rounds,
                    &mut scratch,
                    |i| {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                        );
                    },
                );
            });
            let _ = driver.shutdown();
        }

        // 3. Per-CPU SoA (Registry + SoaTracingLayer) - HTTP (5 fields)
        {
            let cpus = num_logical_cpus();
            let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 64, DeliveryPolicy::Authoritative);
            let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
                black_box(b.num_rows());
            });
            let sub = tracing_subscriber::registry().with(SoaTracingLayer::new(
                Arc::clone(&pool),
                clock,
                false,
            ));
            let dispatch = dispatcher::Dispatch::new(sub);
            reset_thread_state();
            dispatcher::with_default(&dispatch, || {
                measure_sparse(
                    strict,
                    bracket_overhead_ns,
                    "SoA (Registry + SoaTracingLayer) [HTTP 5-fld]",
                    iters,
                    rounds,
                    &mut scratch,
                    |i| {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    },
                );
            });
            pool.flush_and_close();
            let _ = consumer.join().unwrap();
        }

        // 4. Per-CPU SoA (SoaTracingSubscriber zero-Reg) - HTTP (5 fields)
        {
            let cpus = num_logical_cpus();
            let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 64, DeliveryPolicy::Authoritative);
            let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
                black_box(b.num_rows());
            });
            let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
            let dispatch = dispatcher::Dispatch::new(sub);
            reset_thread_state();
            dispatcher::with_default(&dispatch, || {
                measure_sparse(
                    strict,
                    bracket_overhead_ns,
                    "SoA (SoaTracingSubscriber zero-Reg) [HTTP]",
                    iters,
                    rounds,
                    &mut scratch,
                    |i| {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                            route = ROUTES[i & 3],
                            user = USERS[(i >> 2) & 3],
                        );
                    },
                );
            });
            pool.flush_and_close();
            let _ = consumer.join().unwrap();
        }

        // 5. Per-CPU SoA (SoaTracingSubscriber zero-Reg) - Scalar-only (3 fields)
        {
            let cpus = num_logical_cpus();
            let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 64, DeliveryPolicy::Authoritative);
            let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
                black_box(b.num_rows());
            });
            let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
            let dispatch = dispatcher::Dispatch::new(sub);
            reset_thread_state();
            dispatcher::with_default(&dispatch, || {
                measure_sparse(
                    strict,
                    bracket_overhead_ns,
                    "SoA (SoaTracingSubscriber zero-Reg) [Scalar]",
                    iters,
                    rounds,
                    &mut scratch,
                    |i| {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = (i & 1023) as u64,
                            ok = true,
                        );
                    },
                );
            });
            pool.flush_and_close();
            let _ = consumer.join().unwrap();
        }

        // 6. Per-CPU SoA Direct Typed (emit_direct_scalar) - Scalar-only
        {
            let cpus = num_logical_cpus();
            let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 64, DeliveryPolicy::Authoritative);
            let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), clock));
            let site_id = sink.register_site("app::sparse", "tick", LEVEL_INFO);
            let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
                black_box(b.num_rows());
            });
            with_local_soa_direct(sink, || {
                measure_sparse(
                    strict,
                    bracket_overhead_ns,
                    "SoA (Direct emit_direct_scalar) [Scalar]",
                    iters,
                    rounds,
                    &mut scratch,
                    |i| {
                        emit_direct_scalar(site_id, LEVEL_INFO, 200, (i & 1023) as u64, true);
                    },
                );
            });
            pool.flush_and_close();
            let _ = consumer.join().unwrap();
        }
    }
}

// =============================================================================
// BENCH 3: SoA Zero-Copy Continuous Arrow vs SoA `FlightRecorder` (0%, 0.1%, 1.0%)
// =============================================================================

fn run_bench3(clock: RdtscClock) {
    println!("\n===============================================================================");
    println!("BENCH 3: SoA Zero-Copy Continuous Arrow vs SoA FlightRecorder (16T -> 1 Core)");
    println!("===============================================================================");

    const THREADS: usize = 16;
    const EVENTS_PER_T: usize = 256_000; // 4,096,000 rows = 4,000 full 1024-row tiles!
    const TOTAL_EVENTS: usize = THREADS * EVENTS_PER_T;

    println!(
        "\n### 16T `SoaTracingSubscriber` ({TOTAL_EVENTS} events, 1 Consumer Core, W=8 pre-window, post=1)"
    );
    println!(
        "| {:<42} | {:>8} | {:>9} | {:>10} | {:>9} | {:>9} |",
        "Consumer Mode", "E2E M/s", "Batches", "Mat. Rows", "Triggers", "Mem (MiB)"
    );
    println!(
        "|{:-<44}|{:->10}|{:->11}|{:->12}|{:->11}|{:->11}|",
        "", "", "", "", "", ""
    );

    // 1. 100% Continuous Zero-Copy Arrow
    {
        let cpus = num_logical_cpus();
        let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), |b| {
            black_box(b.num_rows());
        });
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(sub);
        let barrier = Arc::new(Barrier::new(THREADS + 1));
        let mut hs = Vec::new();
        for _ in 0..THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            hs.push(thread::spawn(move || {
                reset_thread_state();
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..EVENTS_PER_T {
                        tracing::trace!(
                            status = 200_u64,
                            latency_us = 20 + ((i & 255) as u64),
                            ok = true,
                            route = ROUTES[i & 3],
                        );
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in hs {
            h.join().unwrap();
        }
        pool.flush_and_close();
        let stats = consumer.join().unwrap();
        let e2e_s = t0.elapsed().as_secs_f64();
        let mem_mib = pool.allocated_memory_bytes() as f64 / (1024.0 * 1024.0);
        println!(
            "| {:<42} | {:>8.2} | {:>9} | {:>10} | {:>9} | {:>9.2} |",
            "Continuous Zero-Copy Arrow (100%)",
            (stats.total_rows as f64 / 1e6) / e2e_s,
            stats.total_batches,
            stats.total_rows,
            "-",
            mem_mib
        );
    }

    // 2. SoA FlightRecorder at 0%, 0.1% (1 in 1000 tiles), 1.0% (1 in 100 tiles) error triggers!
    // Note: error_tile_period controls fraction of tiles containing an ERROR event:
    //   None      -> 0.0% error tiles
    //   Some(1000)-> ~0.1% of tiles trigger (1 ERROR per 1,024,000 rows -> ~4 triggers)
    //   Some(100) -> ~1.0% of tiles trigger (1 ERROR per 102,400 rows -> ~40 triggers)
    for (label, err_every_rows) in [
        ("SoA FlightRecorder (0.0% error triggers)", None),
        ("SoA FlightRecorder (0.1% tile triggers)", Some(1_024_000usize)),
        ("SoA FlightRecorder (1.0% tile triggers)", Some(102_400usize)),
    ] {
        let cpus = num_logical_cpus();
        let pool = SoaTilePool::new(cpus, cpus + 32, cpus + 128, DeliveryPolicy::Authoritative);
        let cfg = SoaFlightRecorderConfig {
            pre_trigger_tiles: 8,
            post_trigger_tiles: 1,
            error_level_threshold: LEVEL_ERROR,
            latency_threshold: None,
        };
        let consumer =
            spawn_flight_recorder_consumer(Arc::clone(&pool), clock.calibration(), cfg, |b| {
                black_box(b.num_rows());
            });
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(sub);
        let barrier = Arc::new(Barrier::new(THREADS + 1));
        let mut hs = Vec::new();
        for tid in 0..THREADS {
            let d = dispatch.clone();
            let b = Arc::clone(&barrier);
            hs.push(thread::spawn(move || {
                reset_thread_state();
                b.wait();
                dispatcher::with_default(&d, || {
                    for i in 0..EVENTS_PER_T {
                        let global_idx = tid * EVENTS_PER_T + i;
                        if let Some(period) = err_every_rows
                            && global_idx > 0
                            && global_idx.is_multiple_of(period)
                        {
                            tracing::error!(
                                status = 500_u64,
                                latency_us = 9500_u64,
                                ok = false,
                                route = ROUTES[i & 3],
                            );
                        } else {
                            tracing::trace!(
                                status = 200_u64,
                                latency_us = 20 + ((i & 255) as u64),
                                ok = true,
                                route = ROUTES[i & 3],
                            );
                        }
                    }
                });
            }));
        }
        barrier.wait();
        let t0 = Instant::now();
        for h in hs {
            h.join().unwrap();
        }
        pool.flush_and_close();
        let stats = consumer.join().unwrap();
        let e2e_s = t0.elapsed().as_secs_f64();
        let mem_mib = pool.allocated_memory_bytes() as f64 / (1024.0 * 1024.0);
        println!(
            "| {:<42} | {:>8.2} | {:>9} | {:>10} | {:>9} | {:>9.2} |",
            label,
            (stats.total_rows_ingested as f64 / 1e6) / e2e_s,
            stats.arrow_batches_emitted,
            stats.rows_materialized,
            stats.triggers_fired,
            mem_mib
        );
    }

    // 3. Pure 1-Core Consumer Ceiling (pre-sealed 4,000 tiles = 4,096,000 rows, zero producer overhead)
    println!("\n### Pure 1-Core Consumer Ceiling (4,000 pre-sealed tiles = 4,096,000 rows)");
    println!(
        "| {:<42} | {:>9} | {:>8} | {:>9} | {:>10} |",
        "Consumer Mode (1 Core, Pre-Sealed Tiles)", "Mrow/s", "ns/row", "Batches", "Mat. Rows"
    );
    println!(
        "|{:-<44}|{:->11}|{:->10}|{:->11}|{:->12}|",
        "", "", "", "", ""
    );

    const CEILING_TILES: usize = 4_000;
    const CEILING_ROWS: usize = CEILING_TILES * 1024;

    // 3a. Continuous Zero-Copy Arrow converter ceiling
    {
        let pool = SoaTilePool::new(1, CEILING_TILES + 4, CEILING_TILES + 8, DeliveryPolicy::Authoritative);
        let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), clock));
        let site = sink.register_site("app::ceil", "ev", 0);
        with_local_soa_direct(sink, || {
            for i in 0..CEILING_ROWS {
                emit_direct_scalar(site, 0, 200, 20 + ((i & 255) as u64), true);
            }
        });
        pool.flush_and_close();

        let t0 = Instant::now();
        let mut conv = per_cpu_soa_pipeline::SoaTileArrowConverter::new(
            Arc::clone(&pool),
            clock.calibration(),
        );
        while let Some(tile) = pool.recv_tile() {
            let b = conv.seal_to_record_batch(tile);
            black_box(b.num_rows());
        }
        let elapsed = t0.elapsed();
        let mrow_s = (conv.total_rows() as f64 / 1e6) / elapsed.as_secs_f64();
        let ns_row = elapsed.as_nanos() as f64 / conv.total_rows() as f64;
        println!(
            "| {:<42} | {:>9.2} | {:>8.2} | {:>9} | {:>10} |",
            "Continuous Zero-Copy Arrow (100%)",
            mrow_s,
            ns_row,
            conv.total_batches(),
            conv.total_rows()
        );
    }

    // 3b. SoA FlightRecorder ceiling at 0%, 0.1%, 1.0% tile trigger rates
    for (label, err_tile_period) in [
        ("SoA FlightRecorder (0.0% triggers)", None),
        ("SoA FlightRecorder (0.1% tile triggers)", Some(1000usize)),
        ("SoA FlightRecorder (1.0% tile triggers)", Some(100usize)),
    ] {
        let pool = SoaTilePool::new(1, CEILING_TILES + 4, CEILING_TILES + 8, DeliveryPolicy::Authoritative);
        let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), clock));
        let ok_site = sink.register_site("app::ceil", "trace", 0);
        let err_site = sink.register_site("app::ceil", "err", LEVEL_ERROR);
        with_local_soa_direct(sink, || {
            for t in 0..CEILING_TILES {
                let is_err_tile = err_tile_period.is_some_and(|p| t > 0 && t.is_multiple_of(p));
                for r in 0..1024 {
                    if is_err_tile && r == 512 {
                        emit_direct_scalar(err_site, LEVEL_ERROR, 500, 9500, false);
                    } else {
                        emit_direct_scalar(ok_site, 0, 200, 20 + ((r & 255) as u64), true);
                    }
                }
            }
        });
        pool.flush_and_close();

        let cfg = SoaFlightRecorderConfig {
            pre_trigger_tiles: 8,
            post_trigger_tiles: 1,
            error_level_threshold: LEVEL_ERROR,
            latency_threshold: None,
        };
        let t0 = Instant::now();
        let mut rec = per_cpu_soa_pipeline::SoaFlightRecorder::new(
            Arc::clone(&pool),
            clock.calibration(),
            cfg,
            |b| {
                black_box(b.num_rows());
            },
        );
        while let Some(tile) = pool.recv_tile() {
            rec.on_tile(tile);
        }
        let stats = rec.finish();
        let elapsed = t0.elapsed();
        let mrow_s = (stats.total_rows_ingested as f64 / 1e6) / elapsed.as_secs_f64();
        let ns_row = elapsed.as_nanos() as f64 / stats.total_rows_ingested as f64;
        println!(
            "| {:<42} | {:>9.2} | {:>8.2} | {:>9} | {:>10} |",
            label, mrow_s, ns_row, stats.arrow_batches_emitted, stats.rows_materialized
        );
    }
}

fn main() {
    let probe = probe_rseq();
    let cpus = num_logical_cpus();
    let clock = RdtscClock::new();
    println!("===============================================================================");
    println!("Wave 2 Experiment 2: Per-CPU Direct SoA Micro-Tile Pipeline Benchmarks");
    println!(
        "Host: {} logical CPUs | rseq active={} (size={}, offset={}) | clock={:?}",
        cpus,
        probe.active,
        probe.rseq_size,
        probe.rseq_offset,
        clock.backend()
    );
    println!("===============================================================================");

    run_bench1(clock);
    run_bench2(clock);
    run_bench3(clock);
}
