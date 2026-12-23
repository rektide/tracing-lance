//! Shared CLI benchmark harness for `bench_glibc`, `bench_mimalloc`, and `bench_jemalloc`.
//!
//! Measures:
//! 1. End-to-end multi-threaded ingestion + Arrow `RecordBatch` construction
//!    across all 3 geometries (Baseline `EventSlot`+`rtrb<u8>`, Axis 3A Unified
//!    64 KiB Byte-Slab, Axis 3B Direct SoA Columnar Micro-Tile) on Workloads A, B, C.
//! 2. Isolated single-core Arrow `RecordBatch` consumer throughput (highlighting
//!    AoS->SoA transpose vs zero-copy `Buffer::from_custom_allocation` and
//!    `glibc` vs `mimalloc` vs `jemalloc` allocator sensitivity).
//! 3. Rust 1.101+ mainline `std::alloc::Allocator` & `bumpalo` string-staging probe.

use crate::{
    SAMPLE_METHODS, SAMPLE_ROUTES, SAMPLE_USER_AGENTS, Workload,
    alloc_probe::run_staging_probe,
    baseline::{self, CalibratedArrowProcessor},
    byte_slab::{self, ByteSlabArrowDecoder, ByteSlabPool},
    soa_tile::{self, SoaTileArrowConverter, SoaTilePool, TILE_ROWS},
};
use arrow_array::RecordBatch;
use std::{
    hint::black_box,
    sync::{
        Arc, Barrier,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
};
use trace_clock_rdtsc::RdtscClock;
use trace_event::{Clock, ClockCalibration, Kind};
use trace_lease::{Cursor, Processor};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Suite {
    All,
    Geometry,
    Consumer,
    Alloc,
    Smoke,
}

struct CliArgs {
    suite: Suite,
    threads: usize,
    events_per_thread: usize,
    workloads: Vec<Workload>,
    iters: usize,
    batch_size: usize,
}

fn parse_args() -> CliArgs {
    let mut suite = Suite::All;
    let mut threads: Option<usize> = None;
    let mut events_per_thread: Option<usize> = None;
    let mut workloads = Workload::ALL.to_vec();
    let mut iters: Option<usize> = None;
    let mut batch_size = TILE_ROWS;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--suite" => {
                let v = args.next().expect("--suite requires a value");
                suite = match v.as_str() {
                    "all" => Suite::All,
                    "geometry" => Suite::Geometry,
                    "consumer" => Suite::Consumer,
                    "alloc" => Suite::Alloc,
                    "smoke" => Suite::Smoke,
                    other => panic!("unknown --suite {other} (expected all|geometry|consumer|alloc|smoke)"),
                };
            }
            "--threads" => {
                threads = Some(
                    args.next()
                        .expect("--threads requires a number")
                        .parse()
                        .expect("invalid --threads"),
                );
            }
            "--events" => {
                events_per_thread = Some(
                    args.next()
                        .expect("--events requires a number")
                        .parse()
                        .expect("invalid --events"),
                );
            }
            "--workload" => {
                let v = args.next().expect("--workload requires a value");
                workloads = match v.as_str() {
                    "all" => Workload::ALL.to_vec(),
                    "a" | "A" => vec![Workload::AsyncPoll],
                    "b" | "B" => vec![Workload::TwoScalar],
                    "c" | "C" => vec![Workload::ThreeStringHttp],
                    other => panic!("unknown --workload {other} (expected all|a|b|c)"),
                };
            }
            "--iters" => {
                iters = Some(
                    args.next()
                        .expect("--iters requires a number")
                        .parse()
                        .expect("invalid --iters"),
                );
            }
            "--batch-size" => {
                batch_size = args
                    .next()
                    .expect("--batch-size requires a number")
                    .parse()
                    .expect("invalid --batch-size");
            }
            "--help" | "-h" => {
                println!(
                    "Usage: bench_<allocator> [--suite all|geometry|consumer|alloc|smoke] \
                     [--threads N] [--events N] [--workload all|a|b|c] [--iters N] [--batch-size N]"
                );
                std::process::exit(0);
            }
            other => panic!("unknown argument: {other}"),
        }
    }

    let is_smoke = suite == Suite::Smoke;
    CliArgs {
        suite,
        threads: threads.unwrap_or(if is_smoke { 4 } else { 16 }),
        events_per_thread: events_per_thread.unwrap_or(if is_smoke { 10_000 } else { 200_000 }),
        workloads,
        iters: iters.unwrap_or(if is_smoke { 1 } else { 3 }),
        batch_size,
    }
}

#[derive(Clone, Debug)]
struct BenchRun {
    geometry: &'static str,
    total_rows: usize,
    total_batches: usize,
    wire_bytes: usize,
    wall_ms: f64,
    e2e_mrows_s: f64,
    emit_ns_per_row: f64,
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(|a, b| a.total_cmp(b));
    vals[vals.len() / 2]
}

fn run_e2e_baseline(
    workload: Workload,
    threads: usize,
    events_per_thread: usize,
    batch_size: usize,
    clock: RdtscClock,
    cal: ClockCalibration,
) -> BenchRun {
    // Size pool so 16 threads stay lossless with equal ~16-32 MiB budget ceiling.
    let spill_per_block = match workload {
        Workload::ThreeStringHttp => 128 * 1024,
        _ => 0,
    };
    let (pool, reader) = baseline::create_pool((threads * 2).max(16), (threads * 8).max(64), 1024, spill_per_block);

    let batch_rows = Arc::new(AtomicUsize::new(0));
    let batch_rows_c = Arc::clone(&batch_rows);
    let driver = baseline::spawn_driver(reader, cal, batch_size, move |batch: RecordBatch| {
        batch_rows_c.fetch_add(black_box(batch.num_rows()), Ordering::Relaxed);
    });

    let barrier = Arc::new(Barrier::new(threads + 1));
    let emit_ns_sum = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let pool = Arc::clone(&pool);
        let barrier = Arc::clone(&barrier);
        let emit_ns_sum = Arc::clone(&emit_ns_sum);
        handles.push(thread::spawn(move || {
            let mut cursor = Cursor::default();
            let thread_prefix = ((tid as u64) + 1) << 48;
            barrier.wait();
            let t0 = Instant::now();
            match workload {
                Workload::AsyncPoll => {
                    for i in 0..events_per_thread {
                        let kind = match i % 3 {
                            0 => Kind::Enter,
                            1 => Kind::Exit,
                            _ => Kind::Close,
                        };
                        let span_stamp = thread_prefix | ((i as u64 / 3) + 1);
                        baseline::emit_poll(&pool, &mut cursor, clock.now(), span_stamp, kind);
                    }
                }
                Workload::TwoScalar => {
                    for i in 0..events_per_thread {
                        let stamp = thread_prefix | ((i as u64) + 1);
                        let status = if i % 16 == 0 { 500 } else { 200 };
                        let ok = status == 200;
                        baseline::emit_scalar(&pool, &mut cursor, clock.now(), stamp, 0, status, ok);
                    }
                }
                Workload::ThreeStringHttp => {
                    for i in 0..events_per_thread {
                        let stamp = thread_prefix | ((i as u64) + 1);
                        let route = SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)];
                        let method = SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)];
                        let ua = SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)];
                        baseline::emit_http(&pool, &mut cursor, clock.now(), stamp, 0, route, method, ua);
                    }
                }
            }
            emit_ns_sum.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }));
    }

    barrier.wait();
    let wall_start = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let proc = driver.shutdown();
    let wall = wall_start.elapsed();

    let total_rows = proc.total_rows();
    assert_eq!(total_rows, threads * events_per_thread);
    assert_eq!(batch_rows.load(Ordering::Relaxed), total_rows);

    let wall_s = wall.as_secs_f64();
    BenchRun {
        geometry: "Baseline (EventSlot+rtrb)",
        total_rows,
        total_batches: proc.total_batches(),
        wire_bytes: proc.wire_bytes(),
        wall_ms: wall_s * 1_000.0,
        e2e_mrows_s: (total_rows as f64 / wall_s) / 1e6,
        emit_ns_per_row: emit_ns_sum.load(Ordering::Relaxed) as f64 / total_rows as f64,
    }
}

fn run_e2e_byte_slab(
    workload: Workload,
    threads: usize,
    events_per_thread: usize,
    batch_size: usize,
    clock: RdtscClock,
    cal: ClockCalibration,
) -> BenchRun {
    let pool = ByteSlabPool::new((threads * 2).max(16), (threads * 8).max(64));
    let batch_rows = Arc::new(AtomicUsize::new(0));
    let batch_rows_c = Arc::clone(&batch_rows);

    let consumer = byte_slab::spawn_consumer(Arc::clone(&pool), cal, batch_size, move |batch| {
        batch_rows_c.fetch_add(black_box(batch.num_rows()), Ordering::Relaxed);
    });

    let barrier = Arc::new(Barrier::new(threads + 1));
    let emit_ns_sum = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let pool = Arc::clone(&pool);
        let barrier = Arc::clone(&barrier);
        let emit_ns_sum = Arc::clone(&emit_ns_sum);
        handles.push(thread::spawn(move || {
            let mut cursor = pool.cursor();
            let thread_prefix = ((tid as u64) + 1) << 48;
            barrier.wait();
            let t0 = Instant::now();
            match workload {
                Workload::AsyncPoll => {
                    for i in 0..events_per_thread {
                        let kind = match i % 3 {
                            0 => Kind::Enter,
                            1 => Kind::Exit,
                            _ => Kind::Close,
                        };
                        let span_stamp = thread_prefix | ((i as u64 / 3) + 1);
                        cursor.emit_poll(clock.now(), span_stamp, kind);
                    }
                }
                Workload::TwoScalar => {
                    for i in 0..events_per_thread {
                        let stamp = thread_prefix | ((i as u64) + 1);
                        let status = if i % 16 == 0 { 500 } else { 200 };
                        let ok = status == 200;
                        cursor.emit_scalar(clock.now(), stamp, 0, status, ok);
                    }
                }
                Workload::ThreeStringHttp => {
                    for i in 0..events_per_thread {
                        let stamp = thread_prefix | ((i as u64) + 1);
                        let route = SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)];
                        let method = SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)];
                        let ua = SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)];
                        cursor.emit_http(clock.now(), stamp, 0, route, method, ua);
                    }
                }
            }
            cursor.flush();
            emit_ns_sum.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }));
    }

    barrier.wait();
    let wall_start = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    pool.close();
    let stats = consumer.join().unwrap();
    let wall = wall_start.elapsed();

    assert_eq!(stats.total_rows, threads * events_per_thread);
    assert_eq!(batch_rows.load(Ordering::Relaxed), stats.total_rows);

    let wall_s = wall.as_secs_f64();
    BenchRun {
        geometry: "Axis 3A (64KiB Byte-Slab)",
        total_rows: stats.total_rows,
        total_batches: stats.total_batches,
        wire_bytes: stats.wire_bytes,
        wall_ms: wall_s * 1_000.0,
        e2e_mrows_s: (stats.total_rows as f64 / wall_s) / 1e6,
        emit_ns_per_row: emit_ns_sum.load(Ordering::Relaxed) as f64 / stats.total_rows as f64,
    }
}

fn run_e2e_soa_tile(
    workload: Workload,
    threads: usize,
    events_per_thread: usize,
    clock: RdtscClock,
    cal: ClockCalibration,
) -> BenchRun {
    let pool = SoaTilePool::new((threads * 2).max(16), (threads * 8).max(64));
    let batch_rows = Arc::new(AtomicUsize::new(0));
    let batch_rows_c = Arc::clone(&batch_rows);

    let consumer = soa_tile::spawn_consumer(Arc::clone(&pool), cal, move |batch| {
        batch_rows_c.fetch_add(black_box(batch.num_rows()), Ordering::Relaxed);
        // `batch` drops right here, returning the tile to `SoaTilePool` immediately.
    });

    let barrier = Arc::new(Barrier::new(threads + 1));
    let emit_ns_sum = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(threads);
    for tid in 0..threads {
        let pool = Arc::clone(&pool);
        let barrier = Arc::clone(&barrier);
        let emit_ns_sum = Arc::clone(&emit_ns_sum);
        handles.push(thread::spawn(move || {
            let mut cursor = pool.cursor();
            let thread_prefix = ((tid as u64) + 1) << 48;
            barrier.wait();
            let t0 = Instant::now();
            match workload {
                Workload::AsyncPoll => {
                    for i in 0..events_per_thread {
                        let kind = match i % 3 {
                            0 => Kind::Enter,
                            1 => Kind::Exit,
                            _ => Kind::Close,
                        };
                        let span_stamp = thread_prefix | ((i as u64 / 3) + 1);
                        cursor.emit_poll(clock.now(), span_stamp, kind);
                    }
                }
                Workload::TwoScalar => {
                    for i in 0..events_per_thread {
                        let stamp = thread_prefix | ((i as u64) + 1);
                        let status = if i % 16 == 0 { 500 } else { 200 };
                        let ok = status == 200;
                        cursor.emit_scalar(clock.now(), stamp, 0, status, ok);
                    }
                }
                Workload::ThreeStringHttp => {
                    for i in 0..events_per_thread {
                        let stamp = thread_prefix | ((i as u64) + 1);
                        let route = SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)];
                        let method = SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)];
                        let ua = SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)];
                        cursor.emit_http(clock.now(), stamp, 0, route, method, ua);
                    }
                }
            }
            cursor.flush();
            emit_ns_sum.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }));
    }

    barrier.wait();
    let wall_start = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    pool.close();
    let stats = consumer.join().unwrap();
    let wall = wall_start.elapsed();

    assert_eq!(stats.total_rows, threads * events_per_thread);
    assert_eq!(batch_rows.load(Ordering::Relaxed), stats.total_rows);

    let wall_s = wall.as_secs_f64();
    BenchRun {
        geometry: "Axis 3B (SoA Micro-Tile)",
        total_rows: stats.total_rows,
        total_batches: stats.total_batches,
        wire_bytes: stats.active_wire_bytes,
        wall_ms: wall_s * 1_000.0,
        e2e_mrows_s: (stats.total_rows as f64 / wall_s) / 1e6,
        emit_ns_per_row: emit_ns_sum.load(Ordering::Relaxed) as f64 / stats.total_rows as f64,
    }
}

/// Isolated single-core Arrow `RecordBatch` construction benchmark comparing
/// AoS `ArrowProcessor` vs `ByteSlabArrowDecoder` vs zero-copy `SoaTileArrowConverter`
/// (critical for isolating `glibc` vs `mimalloc` vs `jemalloc` impact on Arrow!).
fn run_isolated_consumer_bench(
    workload: Workload,
    total_rows: usize,
    batch_size: usize,
    cal: ClockCalibration,
) -> Vec<(&'static str, f64, f64, usize)> {
    let mut out = Vec::with_capacity(3);
    let base_tsc = cal.tsc_base.wrapping_add(10_000);

    // 1. Baseline ArrowProcessor (pre-built EventSlot + spill bytes)
    {
        let mut slots = Vec::with_capacity(total_rows);
        let mut spill = Vec::new();
        for i in 0..total_rows {
            let tsc = base_tsc + (i as u64) * 32;
            let stamp = (1u64 << 48) | ((i as u64) + 1);
            match workload {
                Workload::AsyncPoll => {
                    let kind = match i % 3 {
                        0 => Kind::Enter,
                        1 => Kind::Exit,
                        _ => Kind::Close,
                    };
                    slots.push(trace_event::EventSlot {
                        site: &crate::SITE_POLL,
                        timestamp: tsc,
                        stamp,
                        related: stamp,
                        v0: 0,
                        v1: 0,
                        spill_bytes: 0,
                        spill_fields: 0,
                        kind,
                        idx0: 0,
                        tag0: trace_event::ScalarTag::Empty,
                        idx1: 0,
                        tag1: trace_event::ScalarTag::Empty,
                        count: 0,
                        _pad: [0; 7],
                    });
                }
                Workload::TwoScalar => {
                    let status = if i % 16 == 0 { 500 } else { 200 };
                    slots.push(trace_event::EventSlot {
                        site: &crate::SITE_RPC,
                        timestamp: tsc,
                        stamp,
                        related: 0,
                        v0: status,
                        v1: u64::from(status == 200),
                        spill_bytes: 0,
                        spill_fields: 0,
                        kind: Kind::Event,
                        idx0: 0,
                        tag0: trace_event::ScalarTag::U64,
                        idx1: 1,
                        tag1: trace_event::ScalarTag::Bool,
                        count: 2,
                        _pad: [0; 7],
                    });
                }
                Workload::ThreeStringHttp => {
                    let start_len = spill.len();
                    let route = SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)];
                    let method = SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)];
                    let ua = SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)];
                    trace_event::push_spill_field(&mut spill, 0, trace_event::SpillTag::Utf8, route.as_bytes());
                    trace_event::push_spill_field(&mut spill, 1, trace_event::SpillTag::Utf8, method.as_bytes());
                    trace_event::push_spill_field(&mut spill, 2, trace_event::SpillTag::Utf8, ua.as_bytes());
                    let sb_len = (spill.len() - start_len) as u16;
                    slots.push(trace_event::EventSlot {
                        site: &crate::SITE_HTTP,
                        timestamp: tsc,
                        stamp,
                        related: 0,
                        v0: 0,
                        v1: 0,
                        spill_bytes: sb_len,
                        spill_fields: 3,
                        kind: Kind::Event,
                        idx0: 0,
                        tag0: trace_event::ScalarTag::Empty,
                        idx1: 0,
                        tag1: trace_event::ScalarTag::Empty,
                        count: 0,
                        _pad: [0; 7],
                    });
                }
            }
        }

        let mut batches = 0usize;
        let mut proc = CalibratedArrowProcessor::new(cal, batch_size, |b| {
            black_box(b.num_rows());
            batches += 1;
        });
        let t0 = Instant::now();
        proc.on_batch(&slots, &spill);
        proc.on_flush();
        let elapsed = t0.elapsed();
        let mrows = (total_rows as f64 / elapsed.as_secs_f64()) / 1e6;
        let ns_row = elapsed.as_nanos() as f64 / total_rows as f64;
        out.push(("Baseline ArrowProcessor", mrows, ns_row, batches));
    }

    // 2. Axis 3A ByteSlabArrowDecoder (pre-filled slabs)
    {
        let max_slabs = (total_rows / 256).max(64);
        let pool = ByteSlabPool::new(max_slabs, max_slabs);
        {
            let mut cursor = pool.cursor();
            for i in 0..total_rows {
                let tsc = base_tsc + (i as u64) * 32;
                let stamp = (1u64 << 48) | ((i as u64) + 1);
                match workload {
                    Workload::AsyncPoll => {
                        let kind = match i % 3 {
                            0 => Kind::Enter,
                            1 => Kind::Exit,
                            _ => Kind::Close,
                        };
                        cursor.emit_poll(tsc, stamp, kind);
                    }
                    Workload::TwoScalar => {
                        let status = if i % 16 == 0 { 500 } else { 200 };
                        cursor.emit_scalar(tsc, stamp, 0, status, status == 200);
                    }
                    Workload::ThreeStringHttp => {
                        let route = SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)];
                        let method = SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)];
                        let ua = SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)];
                        cursor.emit_http(tsc, stamp, 0, route, method, ua);
                    }
                }
            }
            cursor.flush();
        }
        let mut slabs = Vec::new();
        while let Some(s) = pool.try_recv_slab() {
            slabs.push(s);
        }

        let mut batches = 0usize;
        let mut dec = ByteSlabArrowDecoder::new(cal, batch_size, |b| {
            black_box(b.num_rows());
            batches += 1;
        });
        let t0 = Instant::now();
        for s in &slabs {
            dec.decode_slab(s);
        }
        dec.flush();
        let elapsed = t0.elapsed();
        let mrows = (total_rows as f64 / elapsed.as_secs_f64()) / 1e6;
        let ns_row = elapsed.as_nanos() as f64 / total_rows as f64;
        out.push(("Axis 3A ByteSlabDecoder", mrows, ns_row, batches));
    }

    // 3. Axis 3B SoaTileArrowConverter (pre-filled tiles -> zero-copy RecordBatch)
    {
        let needed_tiles = total_rows.div_ceil(TILE_ROWS) + 8;
        let pool = SoaTilePool::new(needed_tiles, needed_tiles);
        {
            let mut cursor = pool.cursor();
            for i in 0..total_rows {
                let tsc = base_tsc + (i as u64) * 32;
                let stamp = (1u64 << 48) | ((i as u64) + 1);
                match workload {
                    Workload::AsyncPoll => {
                        let kind = match i % 3 {
                            0 => Kind::Enter,
                            1 => Kind::Exit,
                            _ => Kind::Close,
                        };
                        cursor.emit_poll(tsc, stamp, kind);
                    }
                    Workload::TwoScalar => {
                        let status = if i % 16 == 0 { 500 } else { 200 };
                        cursor.emit_scalar(tsc, stamp, 0, status, status == 200);
                    }
                    Workload::ThreeStringHttp => {
                        let route = SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)];
                        let method = SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)];
                        let ua = SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)];
                        cursor.emit_http(tsc, stamp, 0, route, method, ua);
                    }
                }
            }
            cursor.flush();
        }
        let mut tiles = Vec::new();
        while let Some(t) = pool.try_recv_tile() {
            tiles.push(t);
        }

        let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), cal);
        let mut batches = 0usize;
        let t0 = Instant::now();
        for t in tiles {
            let batch = converter.seal_to_record_batch(t);
            black_box(batch.num_rows());
            batches += 1;
            // batch drops -> TileGuard recycles tile into pool
        }
        let elapsed = t0.elapsed();
        let mrows = (total_rows as f64 / elapsed.as_secs_f64()) / 1e6;
        let ns_row = elapsed.as_nanos() as f64 / total_rows as f64;
        out.push(("Axis 3B SoA Zero-Copy", mrows, ns_row, batches));
    }

    out
}

/// Entrypoint called by `bench_glibc`, `bench_mimalloc`, and `bench_jemalloc`.
pub fn run_cli(allocator_name: &str) {
    let args = parse_args();
    let clock = RdtscClock::new();
    let cal = clock.calibration();

    println!("=== Memory Geometry & Allocators Benchmark ===");
    println!(
        "allocator={allocator_name}  clock={:?} ({:.3} GHz)  threads={}  events/thread={}  batch_size={}  iters={}",
        clock.backend(),
        cal.freq_hz as f64 / 1e9,
        args.threads,
        args.events_per_thread,
        args.batch_size,
        args.iters,
    );

    if matches!(args.suite, Suite::All | Suite::Geometry | Suite::Smoke) {
        println!("\n--- 1. End-to-End Multi-Threaded Ingestion + Arrow RecordBatch ({}T -> 1 Arrow Core) ---", args.threads);
        println!(
            "| {:<24} | {:<26} | {:>10} | {:>10} | {:>10} | {:>10} | {:>8} |",
            "Workload", "Geometry", "E2E Mrow/s", "Emit ns/ev", "Wall ms", "Wire B/row", "Batches"
        );
        println!(
            "|{:-<26}|{:-<28}|{:-<12}|{:-<12}|{:-<12}|{:-<12}|{:-<10}|",
            "", "", "", "", "", "", ""
        );

        for &w in &args.workloads {
            // Warmup + timed iterations, reporting median E2E Mrow/s.
            for geom_idx in 0..3 {
                let mut mrows_samples = Vec::with_capacity(args.iters);
                let mut emit_samples = Vec::with_capacity(args.iters);
                let mut wall_samples = Vec::with_capacity(args.iters);
                let mut last = None;
                for _ in 0..args.iters {
                    let r = match geom_idx {
                        0 => run_e2e_baseline(
                            w,
                            args.threads,
                            args.events_per_thread,
                            args.batch_size,
                            clock,
                            cal,
                        ),
                        1 => run_e2e_byte_slab(
                            w,
                            args.threads,
                            args.events_per_thread,
                            args.batch_size,
                            clock,
                            cal,
                        ),
                        _ => run_e2e_soa_tile(w, args.threads, args.events_per_thread, clock, cal),
                    };
                    mrows_samples.push(r.e2e_mrows_s);
                    emit_samples.push(r.emit_ns_per_row);
                    wall_samples.push(r.wall_ms);
                    last = Some(r);
                }
                let r = last.unwrap();
                let med_mrows = median_f64(&mut mrows_samples);
                let med_emit = median_f64(&mut emit_samples);
                let med_wall = median_f64(&mut wall_samples);
                let bytes_per_row = r.wire_bytes as f64 / r.total_rows as f64;
                println!(
                    "| {:<24} | {:<26} | {:>10.2} | {:>10.2} | {:>10.2} | {:>10.1} | {:>8} |",
                    w.label(),
                    r.geometry,
                    med_mrows,
                    med_emit,
                    med_wall,
                    bytes_per_row,
                    r.total_batches,
                );
            }
        }
    }

    if matches!(args.suite, Suite::All | Suite::Consumer | Suite::Smoke) {
        let consumer_rows = if args.suite == Suite::Smoke {
            32_768
        } else {
            (args.events_per_thread * 2).min(524_288)
        };
        println!(
            "\n--- 2. Isolated Single-Core Arrow RecordBatch Construction ({consumer_rows} rows, allocator={allocator_name}) ---"
        );
        println!(
            "| {:<24} | {:<24} | {:>12} | {:>10} | {:>8} |",
            "Workload", "Consumer Path", "Arrow Mrow/s", "ns / row", "Batches"
        );
        println!(
            "|{:-<26}|{:-<26}|{:-<14}|{:-<12}|{:-<10}|",
            "", "", "", "", ""
        );
        for &w in &args.workloads {
            let mut per_path: [Vec<f64>; 3] = [Vec::new(), Vec::new(), Vec::new()];
            let mut per_ns: [Vec<f64>; 3] = [Vec::new(), Vec::new(), Vec::new()];
            let mut names = [""; 3];
            let mut batch_counts = [0usize; 3];
            for _ in 0..args.iters {
                let res = run_isolated_consumer_bench(w, consumer_rows, args.batch_size, cal);
                for (i, (name, mrows, ns, batches)) in res.into_iter().enumerate() {
                    names[i] = name;
                    per_path[i].push(mrows);
                    per_ns[i].push(ns);
                    batch_counts[i] = batches;
                }
            }
            for i in 0..3 {
                println!(
                    "| {:<24} | {:<24} | {:>12.2} | {:>10.2} | {:>8} |",
                    w.label(),
                    names[i],
                    median_f64(&mut per_path[i]),
                    median_f64(&mut per_ns[i]),
                    batch_counts[i],
                );
            }
        }
    }

    if matches!(args.suite, Suite::All | Suite::Alloc | Suite::Smoke) {
        let probe_events = if args.suite == Suite::Smoke {
            50_000
        } else {
            500_000
        };
        println!(
            "\n--- 3. Rust 1.101+ std::alloc::Allocator & bumpalo String-Staging Probe ({probe_events} Workload C events, allocator={allocator_name}) ---"
        );
        println!(
            "| {:<36} | {:>10} | {:>12} | {:<36} |",
            "Staging Strategy", "ns / event", "Total Bytes", "Notes"
        );
        println!("|{:-<38}|{:-<12}|{:-<14}|{:-<38}|", "", "", "", "");
        let res = run_staging_probe(probe_events);
        for r in res {
            println!(
                "| {:<36} | {:>10.2} | {:>12} | {:<36} |",
                r.name, r.ns_per_event, r.total_bytes, r.note
            );
        }
    }
}
