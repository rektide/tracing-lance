//! Clean release benchmark suite for Wave 2 Experiment 3 (`rseq-shm-sidecar`):
//!
//! - **Bench 1 (Raw SHM Per-CPU Producer Throughput vs In-Process `trace-lease::Pool`)**:
//!   1T, 16T, 64T (4x oversubscribed), and 256T (240 parked + 16 active) comparing
//!   `MAP_SHARED RseqCpu (P=16)` vs `MAP_SHARED AtomicCpu (P=16)` vs in-process
//!   `trace-lease::Pool`, reporting M ev/s, ns/ev, real `rseq` aborts, and fixed SHM MiB.
//!
//! - **Bench 2 (Affixed `tracing` Front-End -> Single `MAP_SHARED` P-CPU Arena ->
//!   Real Out-of-Process Arrow `sidecar` Process)**:
//!   1T and 16T unmodified `tracing::info_span!` + `tracing::info!` through
//!   `ShmTracingLayer + Registry`, `ShmTracingSubscriber (zero-Registry)`, and
//!   direct `ShmEvent` feeding a real live out-of-process `sidecar` OS process
//!   building typed Arrow `RecordBatch`es!

#![deny(unsafe_code)]

use rseq_shm_sidecar::{
    ArenaMode, ShmArenaProducer, ShmConfig, ShmEmitInput, ShmSidecarReader, num_possible_cpus,
    rseq_probe,
};
use std::{
    collections::HashMap,
    fs,
    hint::black_box,
    path::PathBuf,
    process::{Command, Stdio},
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
};
use trace_event::{DirectSite, EventSlot, Kind, ScalarTag};
use trace_lease::{Config as LeaseConfig, Cursor, pool as lease_pool};

static BENCH_SITE: DirectSite = DirectSite {
    target: "rseq_shm_bench::hot",
    name: "emit_64b",
    level: 2,
    fields: &["tid", "seq"],
};

const SHM_SLOTS_PER_CPU: usize = 8192;
const SHM_SPILL_PER_CPU: usize = 256 * 1024;
const LEASE_DEPTH: usize = 1024;
const SWEEP_QUANTUM: usize = 1024;

fn scratch_dir() -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(".test-agent")
        .join("rseq-shm-sidecar");
    fs::create_dir_all(&dir).expect("create scratch dir");
    dir
}

struct TempShmGuard(PathBuf);
impl Drop for TempShmGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn scratch_shm_path(tag: &str) -> PathBuf {
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    scratch_dir().join(format!("bench-{tag}-{pid}-{nanos}.shm"))
}

fn sibling_bin(name: &str) -> PathBuf {
    let exe = std::env::current_exe().expect("current_exe");
    // `target/release/examples/bench` -> `target/release/<name>`
    let bin = exe
        .parent()
        .and_then(|p| p.parent())
        .expect("target profile dir")
        .join(name);
    assert!(
        bin.exists(),
        "expected compiled binary at {} (build with `cargo build --release --offline --bins --example bench`)",
        bin.display()
    );
    bin
}

#[inline(always)]
fn make_lease_slot(tid: u64, seq: u64) -> EventSlot<&'static DirectSite> {
    EventSlot {
        site: &BENCH_SITE,
        timestamp: seq,
        stamp: (tid << 48) | (seq & 0x0000_FFFF_FFFF_FFFF),
        related: 0,
        v0: tid,
        v1: seq,
        spill_bytes: 0,
        spill_fields: 0,
        kind: Kind::Event,
        idx0: 0,
        tag0: ScalarTag::U64,
        idx1: 1,
        tag1: ScalarTag::U64,
        count: 2,
        _pad: [0; 7],
    }
}

#[inline(always)]
fn make_shm_input(site_id: u32, tid: u64, seq: u64) -> ShmEmitInput {
    ShmEmitInput {
        timestamp: seq,
        stamp: (tid << 48) | (seq & 0x0000_FFFF_FFFF_FFFF),
        related: 0,
        v0: tid,
        v1: seq,
        site_id,
        kind: Kind::Event as u8,
        level: 2,
        tag0: ScalarTag::U64 as u8,
        tag1: ScalarTag::U64 as u8,
        idx0: 0,
        idx1: 1,
        count: 2,
    }
}

struct Bench1Row {
    backend: &'static str,
    total_events: u64,
    elapsed_secs: f64,
    aborts: u64,
    memory_bytes: usize,
    notes: String,
}

impl Bench1Row {
    fn m_ev_s(&self) -> f64 {
        (self.total_events as f64) / self.elapsed_secs / 1e6
    }
    fn agg_ns(&self) -> f64 {
        (self.elapsed_secs * 1e9) / (self.total_events as f64)
    }
    fn per_emitter_ns(&self, active: usize) -> f64 {
        self.agg_ns() * (active as f64)
    }
    fn abort_pct(&self) -> f64 {
        if self.total_events == 0 {
            0.0
        } else {
            (self.aborts as f64) * 100.0 / (self.total_events as f64)
        }
    }
    fn mib(&self) -> f64 {
        (self.memory_bytes as f64) / (1024.0 * 1024.0)
    }
}

fn bench1_shm(
    label: &'static str,
    mode: ArenaMode,
    consumers: usize,
    threads: usize,
    per_thread: usize,
) -> Bench1Row {
    let path = scratch_shm_path("raw");
    let _guard = TempShmGuard(path.clone());
    let p_cpus = num_possible_cpus();
    let cfg = ShmConfig {
        num_cpus: p_cpus,
        slots_per_cpu: SHM_SLOTS_PER_CPU,
        spill_bytes_per_cpu: SHM_SPILL_PER_CPU,
        sym_max_sites: 64,
        sym_arena_capacity: 16 * 1024,
    };
    let producer = Arc::new(ShmArenaProducer::create_file(&path, cfg, mode).expect("create shm"));
    let site_id = producer
        .register_site(2, "rseq_shm_bench::hot", "emit_64b", "bench.rs", 1, &["tid", "seq"])
        .expect("register site");
    {
        let mut warm_reader = ShmSidecarReader::open_file(&path).expect("open reader");
        for i in 0..2048u64 {
            producer.emit_blocking(&make_shm_input(site_id, 0, i), &[]);
        }
        let _ = warm_reader.drain_live(4096, |ev, _, _| {
            black_box(ev.stamp);
        });
    }
    let stats_before = producer.stats();

    let actual_consumers = consumers.min(p_cpus).max(1);
    let mut ranges = Vec::with_capacity(actual_consumers);
    let base = p_cpus / actual_consumers;
    let rem = p_cpus % actual_consumers;
    let mut start = 0usize;
    for i in 0..actual_consumers {
        let len = base + usize::from(i < rem);
        ranges.push(start..start + len);
        start += len;
    }

    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let done_producers = Arc::new(AtomicUsize::new(0));
    let total_expected = (threads * per_thread) as u64;

    let elapsed = thread::scope(|s| {
        let mut ch = Vec::with_capacity(actual_consumers);
        for range in ranges {
            let p = &path;
            let done = done_producers.clone();
            ch.push(s.spawn(move || {
                let mut reader =
                    ShmSidecarReader::open_file_range(p, range).expect("open range reader");
                let mut drained = 0u64;
                let mut acc = 0u64;
                loop {
                    let rep = reader.drain_live(1024, |ev, _, _| {
                        acc = acc.wrapping_add(ev.stamp);
                    });
                    drained += rep.committed_rows;
                    if rep.committed_rows == 0 {
                        if done.load(Ordering::Acquire) == threads {
                            let fin = reader.drain_after_host_exit(|ev, _, _| {
                                acc = acc.wrapping_add(ev.stamp);
                            });
                            drained += fin.committed_rows;
                            break;
                        }
                        thread::yield_now();
                    }
                }
                black_box(acc);
                drained
            }));
        }

        for tid in 0..threads {
            let prod = producer.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                barrier.wait();
                for seq in 0..per_thread {
                    prod.emit_blocking(&make_shm_input(site_id, tid as u64, seq as u64), &[]);
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        start_barrier.wait();
        let t0 = Instant::now();
        let mut total_drained = 0u64;
        for h in ch {
            total_drained += h.join().unwrap();
        }
        let dt = t0.elapsed();
        assert_eq!(
            total_drained, total_expected,
            "{label}: drained {total_drained} != expected {total_expected}"
        );
        dt
    });

    let stats_after = producer.stats();
    let aborts = stats_after
        .total_rseq_aborts
        .saturating_sub(stats_before.total_rseq_aborts);
    let fulls = stats_after
        .total_full_retries
        .saturating_sub(stats_before.total_full_retries);
    Bench1Row {
        backend: label,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts,
        memory_bytes: stats_after.total_bytes,
        notes: format!("{p_cpus} SHM arenas ({actual_consumers}C), {fulls} full"),
    }
}

fn bench1_parked_shm(
    label: &'static str,
    mode: ArenaMode,
    consumers: usize,
    parked_threads: usize,
    active_threads: usize,
    active_per_thread: usize,
) -> Bench1Row {
    let path = scratch_shm_path("parked");
    let _guard = TempShmGuard(path.clone());
    let p_cpus = num_possible_cpus();
    let cfg = ShmConfig {
        num_cpus: p_cpus,
        slots_per_cpu: SHM_SLOTS_PER_CPU,
        spill_bytes_per_cpu: SHM_SPILL_PER_CPU,
        sym_max_sites: 64,
        sym_arena_capacity: 16 * 1024,
    };
    let producer = Arc::new(ShmArenaProducer::create_file(&path, cfg, mode).expect("create shm"));
    let site_id = producer
        .register_site(2, "rseq_shm_bench::hot", "emit_64b", "bench.rs", 1, &["tid", "seq"])
        .expect("register site");

    let actual_consumers = consumers.min(p_cpus).max(1);
    let mut ranges = Vec::with_capacity(actual_consumers);
    let base = p_cpus / actual_consumers;
    let rem = p_cpus % actual_consumers;
    let mut start = 0usize;
    for i in 0..actual_consumers {
        let len = base + usize::from(i < rem);
        ranges.push(start..start + len);
        start += len;
    }

    let parked_emitted = Arc::new(AtomicUsize::new(0));
    let active_done = Arc::new(AtomicUsize::new(0));
    let active_start = Arc::new(Barrier::new(active_threads + 1));
    let release_parked = Arc::new((Mutex::new(false), Condvar::new()));
    let total_expected = (parked_threads + active_threads * active_per_thread) as u64;

    let elapsed = thread::scope(|s| {
        for pid in 0..parked_threads {
            let prod = producer.clone();
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            s.spawn(move || {
                prod.emit_blocking(&make_shm_input(site_id, 0x8000 + pid as u64, 0), &[]);
                emitted.fetch_add(1, Ordering::Release);
                let (mu, cv) = &*gate;
                let mut done = mu.lock().unwrap();
                while !*done {
                    done = cv.wait(done).unwrap();
                }
            });
        }
        while parked_emitted.load(Ordering::Acquire) < parked_threads {
            thread::yield_now();
        }

        let mut ch = Vec::with_capacity(actual_consumers);
        for range in ranges {
            let p = &path;
            let done = active_done.clone();
            ch.push(s.spawn(move || {
                let mut reader =
                    ShmSidecarReader::open_file_range(p, range).expect("open range reader");
                let mut drained = 0u64;
                let mut acc = 0u64;
                loop {
                    let rep = reader.drain_live(1024, |ev, _, _| {
                        acc = acc.wrapping_add(ev.stamp);
                    });
                    drained += rep.committed_rows;
                    if rep.committed_rows == 0 {
                        if done.load(Ordering::Acquire) == active_threads {
                            let fin = reader.drain_after_host_exit(|ev, _, _| {
                                acc = acc.wrapping_add(ev.stamp);
                            });
                            drained += fin.committed_rows;
                            break;
                        }
                        thread::yield_now();
                    }
                }
                black_box(acc);
                drained
            }));
        }

        for aid in 0..active_threads {
            let prod = producer.clone();
            let barrier = active_start.clone();
            let done = active_done.clone();
            s.spawn(move || {
                barrier.wait();
                for seq in 0..active_per_thread {
                    prod.emit_blocking(&make_shm_input(site_id, aid as u64, seq as u64), &[]);
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        active_start.wait();
        let t0 = Instant::now();
        let mut total_drained = 0u64;
        for h in ch {
            total_drained += h.join().unwrap();
        }
        let dt = t0.elapsed();
        assert_eq!(total_drained, total_expected);

        let (mu, cv) = &*release_parked;
        *mu.lock().unwrap() = true;
        cv.notify_all();
        dt
    });

    let stats = producer.stats();
    Bench1Row {
        backend: label,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: stats.total_rseq_aborts,
        memory_bytes: stats.total_bytes,
        notes: format!("{p_cpus} SHM arenas ({actual_consumers}C), 0 recalls"),
    }
}

fn bench1_lease(threads: usize, per_thread: usize, max_blocks: usize) -> Bench1Row {
    let initial_blocks = 32.min(max_blocks);
    let (pool, mut reader) = lease_pool::<EventSlot<&'static DirectSite>>(LeaseConfig::growable(
        initial_blocks,
        max_blocks,
        LEASE_DEPTH,
        0,
    ));

    // Pre-warm
    {
        let mut wc = Cursor::default();
        for i in 0..(LEASE_DEPTH * 2) {
            pool.emit_blocking(&mut wc, make_lease_slot(0, i as u64), &[])
                .expect("warmup");
        }
        loop {
            let got = reader.sweep_active(
                SWEEP_QUANTUM,
                true,
                &mut |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                    black_box(items.len());
                },
            );
            if got == 0 && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
        }
    }
    let recalls_before = reader.stats().partial_recalls;

    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let done_producers = Arc::new(AtomicUsize::new(0));
    let total_expected = (threads * per_thread) as u64;

    let (elapsed, rstats) = thread::scope(|s| {
        for tid in 0..threads {
            let pool = pool.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                let mut cursor = Cursor::default();
                barrier.wait();
                for seq in 0..per_thread {
                    pool.emit_blocking(&mut cursor, make_lease_slot(tid as u64, seq as u64), &[])
                        .expect("reader alive");
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        start_barrier.wait();
        let t0 = Instant::now();
        let mut drained = 0u64;
        let mut acc = 0u64;
        loop {
            let fin = done_producers.load(Ordering::Acquire) == threads;
            let got = reader.sweep_active(
                SWEEP_QUANTUM,
                fin,
                &mut |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                    for row in items {
                        acc = acc.wrapping_add(row.stamp);
                    }
                    drained += items.len() as u64;
                },
            );
            if got == 0 && fin && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
            if got == 0 {
                thread::yield_now();
            }
        }
        let dt = t0.elapsed();
        black_box(acc);
        assert_eq!(drained, total_expected);
        (dt, reader.stats())
    });

    let alloc_blocks = pool.allocated_blocks();
    let mem_bytes = alloc_blocks * (LEASE_DEPTH * size_of::<EventSlot<&'static DirectSite>>() + 384);
    let recalls = rstats.partial_recalls.saturating_sub(recalls_before);
    Bench1Row {
        backend: "in-proc trace-lease::Pool",
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: 0,
        memory_bytes: mem_bytes,
        notes: format!("{alloc_blocks} blk, {recalls} recalls"),
    }
}

fn bench1_parked_lease(
    parked_threads: usize,
    active_threads: usize,
    active_per_thread: usize,
) -> Bench1Row {
    let (pool, mut reader) = lease_pool::<EventSlot<&'static DirectSite>>(LeaseConfig::growable(
        32,
        320,
        LEASE_DEPTH,
        0,
    ));

    let parked_emitted = Arc::new(AtomicUsize::new(0));
    let active_done = Arc::new(AtomicUsize::new(0));
    let active_start = Arc::new(Barrier::new(active_threads + 1));
    let release_parked = Arc::new((Mutex::new(false), Condvar::new()));
    let total_expected = (parked_threads + active_threads * active_per_thread) as u64;

    let (elapsed, rstats) = thread::scope(|s| {
        for pid in 0..parked_threads {
            let pool = pool.clone();
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            s.spawn(move || {
                let mut cursor = Cursor::default();
                pool.emit_blocking(
                    &mut cursor,
                    make_lease_slot(0x8000 + pid as u64, 0),
                    &[],
                )
                .expect("reader alive");
                emitted.fetch_add(1, Ordering::Release);
                let (mu, cv) = &*gate;
                let mut done = mu.lock().unwrap();
                while !*done {
                    done = cv.wait(done).unwrap();
                }
            });
        }
        while parked_emitted.load(Ordering::Acquire) < parked_threads {
            thread::yield_now();
        }

        for aid in 0..active_threads {
            let pool = pool.clone();
            let barrier = active_start.clone();
            let done = active_done.clone();
            s.spawn(move || {
                let mut cursor = Cursor::default();
                barrier.wait();
                for seq in 0..active_per_thread {
                    pool.emit_blocking(&mut cursor, make_lease_slot(aid as u64, seq as u64), &[])
                        .expect("reader alive");
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        active_start.wait();
        let t0 = Instant::now();
        let mut drained = 0u64;
        let mut acc = 0u64;
        loop {
            let fin = active_done.load(Ordering::Acquire) == active_threads;
            let got = reader.sweep_active(
                SWEEP_QUANTUM,
                fin,
                &mut |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                    for row in items {
                        acc = acc.wrapping_add(row.stamp);
                    }
                    drained += items.len() as u64;
                },
            );
            if got == 0 && fin && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
            if got == 0 {
                thread::yield_now();
            }
        }
        let dt = t0.elapsed();
        black_box(acc);
        assert_eq!(drained, total_expected);

        let (mu, cv) = &*release_parked;
        *mu.lock().unwrap() = true;
        cv.notify_all();
        (dt, reader.stats())
    });

    let alloc_blocks = pool.allocated_blocks();
    let mem_bytes = alloc_blocks * (LEASE_DEPTH * size_of::<EventSlot<&'static DirectSite>>() + 384);
    Bench1Row {
        backend: "in-proc trace-lease::Pool",
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: 0,
        memory_bytes: mem_bytes,
        notes: format!("{alloc_blocks} blk, {} recalls", rstats.partial_recalls),
    }
}

fn print_bench1_table(title: &str, active_emitters: usize, rows: &[Bench1Row]) {
    println!("\n### {title}\n");
    println!(
        "| Backend | Throughput (M ev/s) | Agg ns/ev | Per-Emitter ns/ev | rseq Aborts | Abort % | Memory (MiB) | Notes |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---|");
    for r in rows {
        println!(
            "| {} | {:.2} | {:.2} | {:.2} | {} | {:.5}% | {:.2} | {} |",
            r.backend,
            r.m_ev_s(),
            r.agg_ns(),
            r.per_emitter_ns(active_emitters),
            r.aborts,
            r.abort_pct(),
            r.mib(),
            r.notes,
        );
    }
}

fn parse_kv(output: &str, prefix: &str) -> HashMap<String, String> {
    let line = output
        .lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("missing {prefix} in:\n{output}"));
    let mut map = HashMap::new();
    for tok in line.split_whitespace().skip(1) {
        if let Some((k, v)) = tok.split_once('=') {
            map.insert(k.to_owned(), v.to_owned());
        }
    }
    map
}

struct Bench2Row {
    label: &'static str,
    threads: usize,
    iterations: u64,
    arrow_rows: u64,
    arrow_batches: u64,
    host_elapsed_ms: f64,
    e2e_elapsed_ms: f64,
    aborts: u64,
    shm_mib: f64,
}

fn bench2_multiprocess(
    label: &'static str,
    frontend: &str,
    mode: &str,
    sidecar_workers: usize,
    threads: usize,
    iters_per_thread: u64,
) -> Bench2Row {
    let path = scratch_shm_path(&format!("e2e-{frontend}-{mode}-{sidecar_workers}w-{threads}t"));
    let _guard = TempShmGuard(path.clone());

    let p_cpus = num_possible_cpus();
    let cfg = ShmConfig {
        num_cpus: p_cpus,
        slots_per_cpu: SHM_SLOTS_PER_CPU,
        spill_bytes_per_cpu: SHM_SPILL_PER_CPU,
        sym_max_sites: 256,
        sym_arena_capacity: 64 * 1024,
    };
    let layout = ShmArenaProducer::init_file(&path, cfg).expect("init shm file");

    let host_bin = sibling_bin("host_app");
    let sidecar_bin = sibling_bin("sidecar");

    // Start real out-of-process Arrow sidecar first
    let sidecar = Command::new(&sidecar_bin)
        .arg(&path)
        .arg("--batch-size")
        .arg("4096")
        .arg("--workers")
        .arg(sidecar_workers.to_string())
        .arg("--poll-us")
        .arg("0") // busy-yield for peak throughput
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sidecar");

    // Start real host_app process
    let host_out = Command::new(&host_bin)
        .arg(&path)
        .arg("--mode")
        .arg(mode)
        .arg("--frontend")
        .arg(frontend)
        .arg("--threads")
        .arg(threads.to_string())
        .arg("--events-per-thread")
        .arg(iters_per_thread.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run host_app");
    assert!(
        host_out.status.success(),
        "host_app failed: {}",
        String::from_utf8_lossy(&host_out.stderr)
    );

    let sidecar_out = sidecar.wait_with_output().expect("wait sidecar");
    assert!(
        sidecar_out.status.success(),
        "sidecar failed: {}",
        String::from_utf8_lossy(&sidecar_out.stderr)
    );

    let host_kv = parse_kv(&String::from_utf8_lossy(&host_out.stdout), "HOST_DONE");
    let sc_kv = parse_kv(
        &String::from_utf8_lossy(&sidecar_out.stdout),
        "SIDECAR_SUMMARY",
    );

    assert_eq!(sc_kv["checksum_errors"], "0");
    assert_eq!(sc_kv["site_errors"], "0");
    assert_eq!(sc_kv["torn_reads"], "0");
    assert_eq!(sc_kv["uncommitted_mid_kill"], "0");

    let total_iters = (threads as u64) * iters_per_thread;
    let expected_rows = if frontend == "direct" {
        total_iters
    } else {
        // Each `info_span!` + `info!` emits 5 rows: Open + Enter + Event + Exit + Close
        total_iters * 5
    };
    let arrow_rows: u64 = sc_kv["arrow_rows"].parse().unwrap();
    assert_eq!(
        arrow_rows, expected_rows,
        "{label}: arrow_rows={arrow_rows} != expected={expected_rows}"
    );

    Bench2Row {
        label,
        threads,
        iterations: total_iters,
        arrow_rows,
        arrow_batches: sc_kv["arrow_batches"].parse().unwrap(),
        host_elapsed_ms: host_kv["elapsed_ms"].parse().unwrap(),
        e2e_elapsed_ms: sc_kv["elapsed_ms"].parse().unwrap(),
        aborts: sc_kv["rseq_aborts"].parse().unwrap(),
        shm_mib: (layout.total_size as f64) / (1024.0 * 1024.0),
    }
}

fn print_bench2_table(title: &str, rows: &[Bench2Row]) {
    println!("\n### {title}\n");
    println!(
        "| Front-End & Mode | T | Arrow Rows | E2E Arrow Throughput (M rows/s) | E2E ns/row | Host ns/iter (span+ev) | Arrow Batches | rseq Aborts | SHM (MiB) |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|");
    for r in rows {
        let e2e_secs = r.e2e_elapsed_ms / 1000.0;
        let m_rows_s = (r.arrow_rows as f64) / e2e_secs / 1e6;
        let e2e_ns_row = (e2e_secs * 1e9) / (r.arrow_rows as f64);
        let host_ns_iter = (r.host_elapsed_ms * 1e6 * (r.threads as f64)) / (r.iterations as f64);
        println!(
            "| {} | {} | {} | {:.2} | {:.1} | {:.1} | {} | {} | {:.2} |",
            r.label,
            r.threads,
            r.arrow_rows,
            m_rows_s,
            e2e_ns_row,
            host_ns_iter,
            r.arrow_batches,
            r.aborts,
            r.shm_mib,
        );
    }
}

fn main() {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--smoke");
    let scale = if quick { 4usize } else { 1usize };

    let probe = rseq_probe();
    let p_cpus = num_possible_cpus();
    println!("# Wave 2 Experiment 3: `rseq` Per-CPU `MAP_SHARED` Arena + Arrow Sidecar + Affixed `tracing`");
    println!(
        "- Host CPUs (P): {} | glibc `__rseq_size`={} `__rseq_offset`={} | SHM slots/cpu={} spill/cpu={} KiB | mode={}",
        p_cpus,
        probe.rseq_size,
        probe.rseq_offset,
        SHM_SLOTS_PER_CPU,
        SHM_SPILL_PER_CPU / 1024,
        if quick { "quick" } else { "full" }
    );
    assert!(probe.active, "Linux rseq(2) must be active");

    // =========================================================================
    // Bench 1: Raw SHM Per-CPU Producer Throughput vs In-Process trace-lease::Pool
    // =========================================================================
    println!("\n## Bench 1: Raw SHM Per-CPU Producer Throughput vs In-Process `trace-lease::Pool`");

    let scenarios: &[(&str, usize, usize, usize)] = &[
        ("1T Uncontended", 1, 2_000_000 / scale, 128),
        ("16T Saturated", 16, 500_000 / scale, 128),
        ("64T Oversubscribed (4x)", 64, 125_000 / scale, 128),
    ];

    for &(name, threads, per_thread, max_blk) in scenarios {
        let mut rows = vec![
            bench1_shm("MAP_SHARED RseqCpu (P=16, 1C)", ArenaMode::RseqCpu, 1, threads, per_thread),
            bench1_shm("MAP_SHARED AtomicCpu (P=16, 1C)", ArenaMode::AtomicCpu, 1, threads, per_thread),
        ];
        if threads > 1 {
            rows.push(bench1_shm("MAP_SHARED RseqCpu (P=16, 4C)", ArenaMode::RseqCpu, 4, threads, per_thread));
            rows.push(bench1_shm("MAP_SHARED AtomicCpu (P=16, 4C)", ArenaMode::AtomicCpu, 4, threads, per_thread));
        }
        rows.push(bench1_lease(threads, per_thread, max_blk));
        print_bench1_table(
            &format!("{name} ({threads}T x {per_thread} = {} events)", threads * per_thread),
            threads,
            &rows,
        );
    }

    let parked_per = 250_000 / scale;
    let parked_rows = vec![
        bench1_parked_shm("MAP_SHARED RseqCpu (P=16, 1C)", ArenaMode::RseqCpu, 1, 240, 16, parked_per),
        bench1_parked_shm("MAP_SHARED AtomicCpu (P=16, 1C)", ArenaMode::AtomicCpu, 1, 240, 16, parked_per),
        bench1_parked_shm("MAP_SHARED RseqCpu (P=16, 4C)", ArenaMode::RseqCpu, 4, 240, 16, parked_per),
        bench1_parked_shm("MAP_SHARED AtomicCpu (P=16, 4C)", ArenaMode::AtomicCpu, 4, 240, 16, parked_per),
        bench1_parked_lease(240, 16, parked_per),
    ];
    print_bench1_table(
        &format!("256T Parked-Thread Stranding (240 parked + 16 active x {parked_per})"),
        16,
        &parked_rows,
    );

    // =========================================================================
    // Bench 2: Affixed `tracing` Front-End -> Single MAP_SHARED -> Real Out-of-Process Arrow Sidecar
    // =========================================================================
    println!(
        "\n## Bench 2: Affixed `tracing` Front-End -> Single `MAP_SHARED` P-CPU Arena -> Out-of-Process Arrow `sidecar`"
    );

    let iters_1t = (100_000 / scale) as u64;
    let rows_1t = vec![
        bench2_multiprocess("ShmTracingLayer + Registry (RseqCpu, 1W)", "layer", "rseq", 1, 1, iters_1t),
        bench2_multiprocess("ShmTracingSubscriber zero-Reg (RseqCpu, 1W)", "subscriber", "rseq", 1, 1, iters_1t),
        bench2_multiprocess("ShmTracingSubscriber zero-Reg (AtomicCpu, 1W)", "subscriber", "atomic", 1, 1, iters_1t),
        bench2_multiprocess("Direct ShmEvent + strings (RseqCpu, 1W)", "direct", "rseq", 1, 1, iters_1t * 5),
    ];
    print_bench2_table(
        &format!("1T Live Out-of-Process Arrow Sidecar ({} tracing span+event pairs = {} Arrow rows)", iters_1t, iters_1t * 5),
        &rows_1t,
    );

    let iters_16t = (25_000 / scale) as u64;
    let rows_16t = vec![
        bench2_multiprocess("ShmTracingLayer + Registry (RseqCpu, 1W)", "layer", "rseq", 1, 16, iters_16t),
        bench2_multiprocess("ShmTracingSubscriber zero-Reg (RseqCpu, 1W)", "subscriber", "rseq", 1, 16, iters_16t),
        bench2_multiprocess("ShmTracingSubscriber zero-Reg (RseqCpu, 4W)", "subscriber", "rseq", 4, 16, iters_16t),
        bench2_multiprocess("ShmTracingLayer + Registry (RseqCpu, 4W)", "layer", "rseq", 4, 16, iters_16t),
        bench2_multiprocess("ShmTracingSubscriber zero-Reg (AtomicCpu, 4W)", "subscriber", "atomic", 4, 16, iters_16t),
        bench2_multiprocess("Direct ShmEvent + strings (RseqCpu, 4W)", "direct", "rseq", 4, 16, iters_16t * 5),
    ];
    print_bench2_table(
        &format!("16T Live Out-of-Process Arrow Sidecar (16T x {} span+event pairs = {} Arrow rows)", iters_16t, 16 * iters_16t * 5),
        &rows_16t,
    );
}
