//! Shared benchmark harness for comparing global allocators (`glibc`,
//! `mimalloc`, `tikv-jemallocator`) and front-ends (`Registry + TracingLayer`,
//! `RingweaveSubscriber`, native `WeaveSpan`, and `TapSite` dormant probes).
//!
//! By default, the harness spawns isolated child worker processes via
//! `std::env::current_exe()` so every `tracing` front-end runs under true
//! `tracing::subscriber::set_global_default` (zero scoped `Arc` dispatch tax!)
//! and every native front-end runs under `set_global_direct`.

use crate::{
    native::{
        DirectSink, TapSite, WeaveSpan, emit_event_2, emit_event_str2, set_global_direct,
        tap_event_2_lazy,
    },
    subscriber::RingweaveSubscriber,
};
use std::{
    hint::black_box,
    process::Command,
    sync::Barrier,
    thread,
    time::Instant,
};
use trace_capture::{DeliveryPolicy, TracingLayer, TracingSite};
use trace_clock_rdtsc::RdtscClock;
use trace_driver::{ParkedWake, ShardedDriver};
use trace_event::{DirectSite, EventSlot, ScalarTag};
use trace_lease::{Config, Processor, ShardedPool};
use tracing::level_filters::LevelFilter;
use tracing_subscriber::prelude::*;

const SHARDS: usize = 4;
const INITIAL_BLOCKS: usize = 32;
const MAX_BLOCKS: usize = 128;
const BLOCK_DEPTH: usize = 2048;
const SPILL_BYTES_PER_BLOCK: usize = 64 * 1024;
const DRAIN_QUANTUM: usize = 512;

const DEFAULT_CYCLES: usize = 100_000;
const DEFAULT_WARMUP_CYCLES: usize = 1_000;
const DEFAULT_DORMANT_ITERS: usize = 5_000_000;

static SCALAR_SPAN_SITE: DirectSite = DirectSite {
    target: "bench::weave",
    name: "req",
    level: 2,
    fields: &["id", "ok"],
};

static SCALAR_EVENT_SITE: DirectSite = DirectSite {
    target: "bench::weave",
    name: "req_event",
    level: 2,
    fields: &["bytes", "delta"],
};

static SPILL_SPAN_SITE: DirectSite = DirectSite {
    target: "bench::weave",
    name: "http",
    level: 2,
    fields: &["route", "status"],
};

static SPILL_EVENT_SITE: DirectSite = DirectSite {
    target: "bench::weave",
    name: "http_event",
    level: 2,
    fields: &["user", "msg"],
};

static DORMANT_TAP_SITE: TapSite = TapSite::new(
    "bench::tap",
    "dormant_trace",
    0,
    &["id", "ok"],
    0,
);

#[derive(Default)]
struct CountingProcessor {
    rows: usize,
    spill_bytes: usize,
}

impl<S: Copy> Processor<EventSlot<S>> for CountingProcessor {
    #[inline]
    fn on_batch(&mut self, items: &[EventSlot<S>], spill_bytes: &[u8]) {
        self.rows += items.len();
        self.spill_bytes += spill_bytes.len();
        black_box(items.len());
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Registry,
    Ringweave,
    Weave,
    Tap,
}

impl Mode {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "registry" => Ok(Self::Registry),
            "ringweave" => Ok(Self::Ringweave),
            "weave" => Ok(Self::Weave),
            "tap" => Ok(Self::Tap),
            other => Err(format!(
                "unknown --mode '{other}' (expected registry|ringweave|weave|tap)"
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Registry => "registry",
            Self::Ringweave => "ringweave",
            Self::Weave => "weave",
            Self::Tap => "tap",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Registry => "Registry + TracingLayer",
            Self::Ringweave => "RingweaveSubscriber (4B)",
            Self::Weave => "WeaveSpan native (4A)",
            Self::Tap => "TapSite AtomicU8 (4C)",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    Scalar,
    Spill,
    Dormant,
}

impl Workload {
    fn parse(s: &str) -> Result<Self, String> {
        match s {
            "scalar" => Ok(Self::Scalar),
            "spill" => Ok(Self::Spill),
            "dormant" => Ok(Self::Dormant),
            other => Err(format!(
                "unknown --workload '{other}' (expected scalar|spill|dormant)"
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Scalar => "scalar",
            Self::Spill => "spill",
            Self::Dormant => "dormant",
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchResult {
    pub allocator: String,
    pub workload: Workload,
    pub mode: Mode,
    pub threads: usize,
    pub ops: usize,
    pub wall_s: f64,
    pub m_ops_s: f64,
    pub emit_ns: f64,
    pub drops: u64,
}

impl BenchResult {
    fn to_worker_line(&self) -> String {
        format!(
            "RESULT\t{}\t{}\t{}\t{}\t{}\t{:.9}\t{:.4}\t{:.3}\t{}",
            self.allocator,
            self.workload.as_str(),
            self.mode.as_str(),
            self.threads,
            self.ops,
            self.wall_s,
            self.m_ops_s,
            self.emit_ns,
            self.drops
        )
    }

    fn parse_worker_line(line: &str) -> Option<Self> {
        let parts: Vec<&str> = line.trim().split('\t').collect();
        if parts.len() != 10 || parts[0] != "RESULT" {
            return None;
        }
        Some(Self {
            allocator: parts[1].to_owned(),
            workload: Workload::parse(parts[2]).ok()?,
            mode: Mode::parse(parts[3]).ok()?,
            threads: parts[4].parse().ok()?,
            ops: parts[5].parse().ok()?,
            wall_s: parts[6].parse().ok()?,
            m_ops_s: parts[7].parse().ok()?,
            emit_ns: parts[8].parse().ok()?,
            drops: parts[9].parse().ok()?,
        })
    }
}

fn pool_config() -> Config {
    Config::growable(
        INITIAL_BLOCKS,
        MAX_BLOCKS,
        BLOCK_DEPTH,
        SPILL_BYTES_PER_BLOCK,
    )
}

fn run_single_worker(
    allocator: &str,
    workload: Workload,
    mode: Mode,
    threads: usize,
    cycles: usize,
    dormant_iters: usize,
) -> Result<BenchResult, String> {
    let clock = RdtscClock::new();

    match (workload, mode) {
        (Workload::Scalar, Mode::Registry) => {
            run_tracing_registry(allocator, Workload::Scalar, threads, cycles, clock)
        }
        (Workload::Spill, Mode::Registry) => {
            run_tracing_registry(allocator, Workload::Spill, threads, cycles, clock)
        }
        (Workload::Dormant, Mode::Registry) => {
            run_dormant_registry(allocator, threads, dormant_iters, clock)
        }
        (Workload::Scalar, Mode::Ringweave) => {
            run_tracing_ringweave(allocator, Workload::Scalar, threads, cycles, clock)
        }
        (Workload::Spill, Mode::Ringweave) => {
            run_tracing_ringweave(allocator, Workload::Spill, threads, cycles, clock)
        }
        (Workload::Dormant, Mode::Ringweave) => {
            run_dormant_ringweave(allocator, threads, dormant_iters, clock)
        }
        (Workload::Scalar, Mode::Weave) => {
            run_native_weave(allocator, Workload::Scalar, threads, cycles, clock)
        }
        (Workload::Spill, Mode::Weave) => {
            run_native_weave(allocator, Workload::Spill, threads, cycles, clock)
        }
        (Workload::Dormant, Mode::Tap) => {
            run_dormant_tap(allocator, threads, dormant_iters, clock)
        }
        (w, m) => Err(format!(
            "unsupported combination: workload={} mode={}",
            w.as_str(),
            m.as_str()
        )),
    }
}

#[inline(never)]
fn tracing_scalar_triple(seq: u64) {
    let span = tracing::info_span!(parent: None, "req", id = seq, ok = true);
    tracing::info!(parent: &span, bytes = seq, delta = -1_i64);
    drop(span);
}

#[inline(never)]
fn tracing_spill_triple() {
    let span = tracing::info_span!(parent: None, "http", route = "/v1/pay", status = 200_u64);
    tracing::info!(parent: &span, user = "u_12345", msg = "ok");
    drop(span);
}

#[inline(never)]
fn weave_scalar_triple(seq: u64) {
    let _span = WeaveSpan::open_2(
        &SCALAR_SPAN_SITE,
        (0, ScalarTag::U64, seq),
        (1, ScalarTag::Bool, 1),
    );
    emit_event_2(
        &SCALAR_EVENT_SITE,
        (0, ScalarTag::U64, seq),
        (1, ScalarTag::I64, (-1_i64) as u64),
    );
}

#[inline(never)]
fn weave_spill_triple() {
    let _span = WeaveSpan::open_str_u64(&SPILL_SPAN_SITE, (0, "/v1/pay"), (1, 200_u64));
    emit_event_str2(&SPILL_EVENT_SITE, (0, "u_12345"), (1, "ok"));
}

fn run_tracing_loop(
    allocator: &str,
    workload: Workload,
    mode: Mode,
    threads: usize,
    cycles: usize,
    driver: ShardedDriver<CountingProcessor>,
    drops: std::sync::Arc<trace_capture::DropStats>,
) -> BenchResult {
    let warmup = DEFAULT_WARMUP_CYCLES.min(cycles);
    let timed_rows = threads * cycles * 3;
    let total_expected_rows = threads * (warmup + cycles) * 3;
    // Spill workload emits 11 B ("/v1/pay") on open + 17 B ("u_12345" + "ok") on event = 28 B/triple.
    let expected_spill_bytes = match workload {
        Workload::Spill => threads * (warmup + cycles) * 28,
        _ => 0,
    };

    let go = Barrier::new(threads + 1);
    let done = Barrier::new(threads + 1);

    let (wall_s, total_thread_ns) = thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let go = &go;
                let done = &done;
                s.spawn(move || {
                    for i in 0..warmup as u64 {
                        match workload {
                            Workload::Scalar => tracing_scalar_triple(black_box(i)),
                            Workload::Spill => tracing_spill_triple(),
                            Workload::Dormant => unreachable!(),
                        }
                    }
                    go.wait();
                    let t0 = Instant::now();
                    for i in 0..cycles as u64 {
                        match workload {
                            Workload::Scalar => tracing_scalar_triple(black_box(i)),
                            Workload::Spill => tracing_spill_triple(),
                            Workload::Dormant => unreachable!(),
                        }
                    }
                    let dt = t0.elapsed().as_nanos();
                    done.wait();
                    dt
                })
            })
            .collect();

        go.wait();
        let wall_start = Instant::now();
        done.wait();
        let wall_s = wall_start.elapsed().as_secs_f64();
        let sum_ns: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        (wall_s, sum_ns)
    });

    let procs = driver.shutdown_all();
    let total_rows: usize = procs.iter().map(|p| p.rows).sum();
    let total_spill: usize = procs.iter().map(|p| p.spill_bytes).sum();
    let drop_count = drops.total_dropped();

    assert_eq!(drop_count, 0, "expected 0 drops in authoritative bench");
    assert_eq!(
        total_rows, total_expected_rows,
        "row conservation mismatch for {:?}/{:?}",
        workload, mode
    );
    assert_eq!(
        total_spill, expected_spill_bytes,
        "spill byte mismatch for {:?}/{:?}",
        workload, mode
    );

    BenchResult {
        allocator: allocator.to_owned(),
        workload,
        mode,
        threads,
        ops: timed_rows,
        wall_s,
        m_ops_s: timed_rows as f64 / wall_s / 1e6,
        emit_ns: total_thread_ns as f64 / timed_rows as f64,
        drops: drop_count,
    }
}

fn run_tracing_registry(
    allocator: &str,
    workload: Workload,
    threads: usize,
    cycles: usize,
    clock: RdtscClock,
) -> Result<BenchResult, String> {
    let (pool, readers) = ShardedPool::<EventSlot<TracingSite>>::new(SHARDS, pool_config());
    let driver = ShardedDriver::spawn(
        readers,
        |_| CountingProcessor::default(),
        ParkedWake::default(),
        DRAIN_QUANTUM,
    );
    let layer = TracingLayer::sharded(pool, clock, DeliveryPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let subscriber = tracing_subscriber::registry()
        .with(LevelFilter::INFO)
        .with(layer);
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| format!("set_global_default failed: {e}"))?;

    Ok(run_tracing_loop(
        allocator,
        workload,
        Mode::Registry,
        threads,
        cycles,
        driver,
        drops,
    ))
}

fn run_tracing_ringweave(
    allocator: &str,
    workload: Workload,
    threads: usize,
    cycles: usize,
    clock: RdtscClock,
) -> Result<BenchResult, String> {
    let (pool, readers) = ShardedPool::<EventSlot<TracingSite>>::new(SHARDS, pool_config());
    let driver = ShardedDriver::spawn(
        readers,
        |_| CountingProcessor::default(),
        ParkedWake::default(),
        DRAIN_QUANTUM,
    );
    let subscriber = RingweaveSubscriber::sharded(pool, clock, DeliveryPolicy::Authoritative, false)
        .with_max_level(LevelFilter::INFO);
    let drops = subscriber.drop_stats();
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| format!("set_global_default failed: {e}"))?;

    Ok(run_tracing_loop(
        allocator,
        workload,
        Mode::Ringweave,
        threads,
        cycles,
        driver,
        drops,
    ))
}

fn run_native_weave(
    allocator: &str,
    workload: Workload,
    threads: usize,
    cycles: usize,
    clock: RdtscClock,
) -> Result<BenchResult, String> {
    let (pool, readers) =
        ShardedPool::<EventSlot<&'static DirectSite>>::new(SHARDS, pool_config());
    let driver = ShardedDriver::spawn(
        readers,
        |_| CountingProcessor::default(),
        ParkedWake::default(),
        DRAIN_QUANTUM,
    );
    let sink = DirectSink::sharded(pool, clock, DeliveryPolicy::Authoritative);
    let drops = sink.drop_stats();
    set_global_direct(sink).map_err(|_| "set_global_direct already initialized".to_owned())?;

    let warmup = DEFAULT_WARMUP_CYCLES.min(cycles);
    let timed_rows = threads * cycles * 3;
    let total_expected_rows = threads * (warmup + cycles) * 3;
    let expected_spill_bytes = match workload {
        Workload::Spill => threads * (warmup + cycles) * 28,
        _ => 0,
    };

    let go = Barrier::new(threads + 1);
    let done = Barrier::new(threads + 1);

    let (wall_s, total_thread_ns) = thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let go = &go;
                let done = &done;
                s.spawn(move || {
                    for i in 0..warmup as u64 {
                        match workload {
                            Workload::Scalar => weave_scalar_triple(black_box(i)),
                            Workload::Spill => weave_spill_triple(),
                            Workload::Dormant => unreachable!(),
                        }
                    }
                    go.wait();
                    let t0 = Instant::now();
                    for i in 0..cycles as u64 {
                        match workload {
                            Workload::Scalar => weave_scalar_triple(black_box(i)),
                            Workload::Spill => weave_spill_triple(),
                            Workload::Dormant => unreachable!(),
                        }
                    }
                    let dt = t0.elapsed().as_nanos();
                    done.wait();
                    dt
                })
            })
            .collect();

        go.wait();
        let wall_start = Instant::now();
        done.wait();
        let wall_s = wall_start.elapsed().as_secs_f64();
        let sum_ns: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        (wall_s, sum_ns)
    });

    let procs = driver.shutdown_all();
    let total_rows: usize = procs.iter().map(|p| p.rows).sum();
    let total_spill: usize = procs.iter().map(|p| p.spill_bytes).sum();
    let drop_count = drops.total_dropped();

    assert_eq!(drop_count, 0, "expected 0 drops in native weave bench");
    assert_eq!(total_rows, total_expected_rows, "native weave row mismatch");
    assert_eq!(
        total_spill, expected_spill_bytes,
        "native weave spill byte mismatch"
    );

    Ok(BenchResult {
        allocator: allocator.to_owned(),
        workload,
        mode: Mode::Weave,
        threads,
        ops: timed_rows,
        wall_s,
        m_ops_s: timed_rows as f64 / wall_s / 1e6,
        emit_ns: total_thread_ns as f64 / timed_rows as f64,
        drops: drop_count,
    })
}

fn run_dormant_tracing_loop(
    allocator: &str,
    mode: Mode,
    threads: usize,
    iters: usize,
    driver: ShardedDriver<CountingProcessor>,
    drops: std::sync::Arc<trace_capture::DropStats>,
) -> BenchResult {
    let go = Barrier::new(threads + 1);
    let done = Barrier::new(threads + 1);
    let total_probes = threads * iters;

    let (wall_s, total_thread_ns) = thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let go = &go;
                let done = &done;
                s.spawn(move || {
                    for i in 0..100_u64 {
                        tracing::trace!(id = black_box(i), ok = true);
                    }
                    go.wait();
                    let t0 = Instant::now();
                    for i in 0..iters as u64 {
                        tracing::trace!(id = black_box(i), ok = true);
                    }
                    let dt = t0.elapsed().as_nanos();
                    done.wait();
                    dt
                })
            })
            .collect();

        go.wait();
        let wall_start = Instant::now();
        done.wait();
        let wall_s = wall_start.elapsed().as_secs_f64();
        let sum_ns: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        (wall_s, sum_ns)
    });

    let procs = driver.shutdown_all();
    let total_rows: usize = procs.iter().map(|p| p.rows).sum();
    let drop_count = drops.total_dropped();
    assert_eq!(total_rows, 0, "dormant tracing probe must emit 0 rows");
    assert_eq!(drop_count, 0);

    BenchResult {
        allocator: allocator.to_owned(),
        workload: Workload::Dormant,
        mode,
        threads,
        ops: total_probes,
        wall_s,
        m_ops_s: total_probes as f64 / wall_s / 1e6,
        emit_ns: total_thread_ns as f64 / total_probes as f64,
        drops: drop_count,
    }
}

fn run_dormant_registry(
    allocator: &str,
    threads: usize,
    iters: usize,
    clock: RdtscClock,
) -> Result<BenchResult, String> {
    let (pool, readers) = ShardedPool::<EventSlot<TracingSite>>::new(SHARDS, pool_config());
    let driver = ShardedDriver::spawn(
        readers,
        |_| CountingProcessor::default(),
        ParkedWake::default(),
        DRAIN_QUANTUM,
    );
    let layer = TracingLayer::sharded(pool, clock, DeliveryPolicy::Authoritative, false);
    let drops = layer.drop_stats();
    let subscriber = tracing_subscriber::registry()
        .with(LevelFilter::INFO)
        .with(layer);
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| format!("set_global_default failed: {e}"))?;

    Ok(run_dormant_tracing_loop(
        allocator,
        Mode::Registry,
        threads,
        iters,
        driver,
        drops,
    ))
}

fn run_dormant_ringweave(
    allocator: &str,
    threads: usize,
    iters: usize,
    clock: RdtscClock,
) -> Result<BenchResult, String> {
    let (pool, readers) = ShardedPool::<EventSlot<TracingSite>>::new(SHARDS, pool_config());
    let driver = ShardedDriver::spawn(
        readers,
        |_| CountingProcessor::default(),
        ParkedWake::default(),
        DRAIN_QUANTUM,
    );
    let subscriber = RingweaveSubscriber::sharded(pool, clock, DeliveryPolicy::Authoritative, false)
        .with_max_level(LevelFilter::INFO);
    let drops = subscriber.drop_stats();
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| format!("set_global_default failed: {e}"))?;

    Ok(run_dormant_tracing_loop(
        allocator,
        Mode::Ringweave,
        threads,
        iters,
        driver,
        drops,
    ))
}

fn run_dormant_tap(
    allocator: &str,
    threads: usize,
    iters: usize,
    clock: RdtscClock,
) -> Result<BenchResult, String> {
    let (pool, readers) =
        ShardedPool::<EventSlot<&'static DirectSite>>::new(SHARDS, pool_config());
    let driver = ShardedDriver::spawn(
        readers,
        |_| CountingProcessor::default(),
        ParkedWake::default(),
        DRAIN_QUANTUM,
    );
    let sink = DirectSink::sharded(pool, clock, DeliveryPolicy::Authoritative);
    let drops = sink.drop_stats();
    set_global_direct(sink).map_err(|_| "set_global_direct already initialized".to_owned())?;
    DORMANT_TAP_SITE.set_mask(0);

    let go = Barrier::new(threads + 1);
    let done = Barrier::new(threads + 1);
    let total_probes = threads * iters;

    let (wall_s, total_thread_ns) = thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let go = &go;
                let done = &done;
                s.spawn(move || {
                    for i in 0..100_u64 {
                        tap_event_2_lazy(&DORMANT_TAP_SITE, || {
                            ((0, ScalarTag::U64, black_box(i)), (1, ScalarTag::Bool, 1))
                        });
                    }
                    go.wait();
                    let t0 = Instant::now();
                    for i in 0..iters as u64 {
                        tap_event_2_lazy(&DORMANT_TAP_SITE, || {
                            ((0, ScalarTag::U64, black_box(i)), (1, ScalarTag::Bool, 1))
                        });
                    }
                    let dt = t0.elapsed().as_nanos();
                    done.wait();
                    dt
                })
            })
            .collect();

        go.wait();
        let wall_start = Instant::now();
        done.wait();
        let wall_s = wall_start.elapsed().as_secs_f64();
        let sum_ns: u128 = handles.into_iter().map(|h| h.join().unwrap()).sum();
        (wall_s, sum_ns)
    });

    let procs = driver.shutdown_all();
    let total_rows: usize = procs.iter().map(|p| p.rows).sum();
    let drop_count = drops.total_dropped();
    assert_eq!(total_rows, 0, "dormant TapSite must emit 0 rows");
    assert_eq!(drop_count, 0);

    Ok(BenchResult {
        allocator: allocator.to_owned(),
        workload: Workload::Dormant,
        mode: Mode::Tap,
        threads,
        ops: total_probes,
        wall_s,
        m_ops_s: total_probes as f64 / wall_s / 1e6,
        emit_ns: total_thread_ns as f64 / total_probes as f64,
        drops: drop_count,
    })
}

fn print_table_header(allocator: &str, clock_backend: &str, cycles: usize, dormant_iters: usize) {
    println!(
        "=== Zero-Registry Front-Ends Benchmark (allocator={allocator}, clock={clock_backend}, shards={SHARDS}, cycles/T={cycles}, dormant/T={dormant_iters}) ==="
    );
    println!(
        "{:<8} | {:<25} | {:>3} | {:>10} | {:>10} | {:>11} | {:>11} | {:>5}",
        "Workload", "Front-End", "Thr", "Rows/Probe", "M ops/s", "emit ns/op", "ns/triple", "Drops"
    );
    println!("{}", "-".repeat(103));
}

fn print_result_row(r: &BenchResult) {
    let triple_str = match r.workload {
        Workload::Dormant => "-".to_owned(),
        Workload::Scalar | Workload::Spill => format!("{:.1}", r.emit_ns * 3.0),
    };
    println!(
        "{:<8} | {:<25} | {:>3} | {:>10} | {:>10.2} | {:>11.2} | {:>11} | {:>5}",
        r.workload.as_str(),
        r.mode.label(),
        r.threads,
        r.ops,
        r.m_ops_s,
        r.emit_ns,
        triple_str,
        r.drops
    );
}

fn spawn_worker(
    workload: Workload,
    mode: Mode,
    threads: usize,
    cycles: usize,
    dormant_iters: usize,
) -> Result<BenchResult, String> {
    let exe = std::env::current_exe().map_err(|e| format!("current_exe failed: {e}"))?;
    let output = Command::new(exe)
        .args([
            "--worker",
            "--workload",
            workload.as_str(),
            "--mode",
            mode.as_str(),
            "--threads",
            &threads.to_string(),
            "--cycles",
            &cycles.to_string(),
            "--dormant-iters",
            &dormant_iters.to_string(),
        ])
        .output()
        .map_err(|e| format!("failed to spawn worker: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        return Err(format!(
            "worker {}/{} {}T failed (status={}): stdout={} stderr={}",
            workload.as_str(),
            mode.as_str(),
            threads,
            output.status,
            stdout.trim(),
            stderr.trim()
        ));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(BenchResult::parse_worker_line)
        .ok_or_else(|| format!("missing RESULT line in worker stdout: {stdout}"))
}

/// Shared CLI entrypoint invoked by `examples/bench_{glibc,mimalloc,jemalloc}.rs`.
pub fn run_cli(allocator: &str) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut worker = false;
    let mut mode: Option<Mode> = None;
    let mut workload_filter: Option<Workload> = None;
    let mut thread_filter: Option<usize> = None;
    let mut cycles = DEFAULT_CYCLES;
    let mut dormant_iters = DEFAULT_DORMANT_ITERS;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--worker" => {
                worker = true;
            }
            "--quick" => {
                cycles = 2_000;
                dormant_iters = 200_000;
            }
            "--mode" => {
                i += 1;
                let v = args.get(i).expect("--mode requires a value");
                mode = Some(Mode::parse(v).expect("invalid --mode"));
            }
            "--workload" => {
                i += 1;
                let v = args.get(i).expect("--workload requires a value");
                if v != "all" {
                    workload_filter = Some(Workload::parse(v).expect("invalid --workload"));
                }
            }
            "--threads" => {
                i += 1;
                let v = args.get(i).expect("--threads requires a value");
                if v != "all" {
                    thread_filter = Some(v.parse().expect("invalid --threads integer"));
                }
            }
            "--cycles" => {
                i += 1;
                let v = args.get(i).expect("--cycles requires a value");
                cycles = v.parse().expect("invalid --cycles integer");
            }
            "--dormant-iters" => {
                i += 1;
                let v = args.get(i).expect("--dormant-iters requires a value");
                dormant_iters = v.parse().expect("invalid --dormant-iters integer");
            }
            "--help" | "-h" => {
                println!(
                    "Usage: bench_{allocator} [--quick] [--mode registry|ringweave|weave|tap] \
                     [--workload scalar|spill|dormant|all] [--threads 1|16|all] \
                     [--cycles N] [--dormant-iters N]"
                );
                return;
            }
            other => {
                panic!("unknown argument '{other}' (use --help)");
            }
        }
        i += 1;
    }

    // Worker or single-mode direct execution (runs in-process with global dispatch).
    if worker || mode.is_some() {
        let m = mode.expect("--worker requires --mode");
        let w = workload_filter.unwrap_or(if m == Mode::Tap {
            Workload::Dormant
        } else {
            Workload::Scalar
        });
        let t = thread_filter.unwrap_or(16);
        let res = run_single_worker(allocator, w, m, t, cycles, dormant_iters)
            .unwrap_or_else(|e| panic!("{e}"));
        if worker {
            println!("{}", res.to_worker_line());
        } else {
            let clock = RdtscClock::new();
            print_table_header(
                allocator,
                &format!("{:?}", clock.backend()),
                cycles,
                dormant_iters,
            );
            print_result_row(&res);
        }
        return;
    }

    // Orchestrator mode: spawn clean isolated child processes so every tracing
    // variant uses true `set_global_default` with zero scoped-Arc overhead.
    let workloads: Vec<Workload> = match workload_filter {
        Some(w) => vec![w],
        None => vec![Workload::Scalar, Workload::Spill, Workload::Dormant],
    };
    let thread_counts: Vec<usize> = match thread_filter {
        Some(t) => vec![t],
        None => vec![1, 16],
    };

    let clock = RdtscClock::new();
    print_table_header(
        allocator,
        &format!("{:?}", clock.backend()),
        cycles,
        dormant_iters,
    );
    for (w_idx, &w) in workloads.iter().enumerate() {
        let modes: &[Mode] = match w {
            Workload::Scalar | Workload::Spill => &[Mode::Registry, Mode::Ringweave, Mode::Weave],
            Workload::Dormant => &[Mode::Registry, Mode::Ringweave, Mode::Tap],
        };
        for &t in &thread_counts {
            for &m in modes {
                let res = spawn_worker(w, m, t, cycles, dormant_iters)
                    .unwrap_or_else(|e| panic!("{e}"));
                print_result_row(&res);
            }
        }
        if w_idx + 1 < workloads.len() {
            println!("{}", "-".repeat(103));
        }
    }
}
