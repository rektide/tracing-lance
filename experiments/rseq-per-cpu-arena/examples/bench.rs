#![deny(unsafe_code)]

use rseq_per_cpu_arena::{
    ArenaConfig, ArenaMode, num_possible_cpus, per_cpu_arena, probe_rseq,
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
use trace_event::{DirectSite, EventSlot, Kind, ScalarTag};
use trace_lease::{Config as LeaseConfig, Cursor, ShardedPool, pool as lease_pool};

static BENCH_SITE: DirectSite = DirectSite {
    target: "rseq_bench::hot",
    name: "emit_64b",
    level: 2,
    fields: &["tid", "seq"],
};

const RING_CAP: usize = 8192;
const LEASE_DEPTH: usize = 1024;
const SWEEP_QUANTUM: usize = 1024;

#[inline(always)]
fn make_slot(tid: u64, seq: u64) -> EventSlot<&'static DirectSite> {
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

#[derive(Clone, Debug)]
struct BenchResult {
    backend: &'static str,
    consumers: usize,
    total_events: u64,
    elapsed_secs: f64,
    aborts: u64,
    extra_note: String,
    memory_bytes: usize,
}

impl BenchResult {
    fn m_events_per_sec(&self) -> f64 {
        (self.total_events as f64) / self.elapsed_secs / 1e6
    }

    fn aggregate_ns_per_event(&self) -> f64 {
        (self.elapsed_secs * 1e9) / (self.total_events as f64)
    }

    fn per_emitter_ns(&self, active_emitters: usize) -> f64 {
        self.aggregate_ns_per_event() * (active_emitters as f64)
    }

    fn abort_rate_pct(&self) -> f64 {
        if self.total_events == 0 {
            0.0
        } else {
            (self.aborts as f64) * 100.0 / (self.total_events as f64)
        }
    }

    fn memory_mib(&self) -> f64 {
        (self.memory_bytes as f64) / (1024.0 * 1024.0)
    }
}

fn bench_rseq(
    label: &'static str,
    mode: ArenaMode,
    consumers_count: usize,
    threads: usize,
    per_thread: usize,
) -> BenchResult {
    let (arena, mut consumer) =
        per_cpu_arena::<EventSlot<&'static DirectSite>>(ArenaConfig::with_capacity_and_mode(
            RING_CAP, mode,
        ))
        .expect("rseq arena creation must succeed");

    // Pre-warm pages & I-cache so cold minor page faults don't skew timing.
    for i in 0..(RING_CAP / 2) {
        arena.emit_blocking(make_slot(0, i as u64)).expect("warmup");
    }
    consumer.drain_until_quiescent(SWEEP_QUANTUM, |slice| {
        black_box(slice.len());
    });
    let stats_before = arena.stats();

    let consumers = consumer.split(consumers_count);
    let actual_consumers = consumers.len();
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let done_producers = Arc::new(AtomicUsize::new(0));
    let total_expected = (threads * per_thread) as u64;

    let elapsed = thread::scope(|s| {
        let mut ch = Vec::with_capacity(actual_consumers);
        for mut cons in consumers {
            let done = done_producers.clone();
            ch.push(s.spawn(move || {
                let mut drained = 0u64;
                let mut acc = 0u64;
                loop {
                    let got = cons.sweep(SWEEP_QUANTUM, |slice| {
                        for row in slice {
                            acc = acc.wrapping_add(row.stamp);
                        }
                        drained += slice.len() as u64;
                    });
                    if got == 0 {
                        if done.load(Ordering::Acquire) == threads {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                cons.drain_until_quiescent(SWEEP_QUANTUM, |slice| {
                    for row in slice {
                        acc = acc.wrapping_add(row.stamp);
                    }
                    drained += slice.len() as u64;
                });
                black_box(acc);
                drained
            }));
        }

        for tid in 0..threads {
            let arena = arena.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                barrier.wait();
                for seq in 0..per_thread {
                    arena
                        .emit_blocking(make_slot(tid as u64, seq as u64))
                        .expect("consumer alive");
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

    let stats = arena.stats();
    let aborts = stats.total_rseq_aborts.saturating_sub(stats_before.total_rseq_aborts);
    let fulls = stats.total_full_retries.saturating_sub(stats_before.total_full_retries);
    BenchResult {
        backend: label,
        consumers: actual_consumers,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts,
        extra_note: format!("{} arenas, {fulls} full", stats.num_arenas),
        memory_bytes: stats.memory_bytes,
    }
}

fn bench_lease_single(threads: usize, per_thread: usize, max_blocks: usize) -> BenchResult {
    let initial_blocks = 32.min(max_blocks);
    let (pool, mut reader) = lease_pool::<EventSlot<&'static DirectSite>>(LeaseConfig::growable(
        initial_blocks,
        max_blocks,
        LEASE_DEPTH,
        0,
    ));

    // Pre-warm initial blocks before timing.
    {
        let mut wc = Cursor::default();
        for i in 0..(LEASE_DEPTH * 4) {
            pool.emit_blocking(&mut wc, make_slot(0, i as u64), &[])
                .expect("warmup");
        }
        loop {
            let got = reader.sweep_active(SWEEP_QUANTUM, true, &mut |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                black_box(items.len());
            });
            if got == 0 && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
        }
    }
    let recalls_before = reader.stats().partial_recalls;

    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let done_producers = Arc::new(AtomicUsize::new(0));
    let total_expected = (threads * per_thread) as u64;

    let (elapsed, reader_stats) = thread::scope(|s| {
        for tid in 0..threads {
            let pool = pool.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                let mut cursor = Cursor::default();
                barrier.wait();
                for seq in 0..per_thread {
                    pool.emit_blocking(&mut cursor, make_slot(tid as u64, seq as u64), &[])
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
            let got = reader.sweep_active(SWEEP_QUANTUM, fin, &mut |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                for row in items {
                    acc = acc.wrapping_add(row.stamp);
                }
                drained += items.len() as u64;
            });
            if got == 0 && fin && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
            if got == 0 {
                thread::yield_now();
            }
        }
        let dt = t0.elapsed();
        black_box(acc);
        assert_eq!(
            drained, total_expected,
            "trace-lease::Pool drained {drained} != expected {total_expected}"
        );
        (dt, reader.stats())
    });

    let alloc_blocks = pool.allocated_blocks();
    let mem_bytes = alloc_blocks * (LEASE_DEPTH * size_of::<EventSlot<&'static DirectSite>>() + 384);
    let recalls = reader_stats.partial_recalls.saturating_sub(recalls_before);
    BenchResult {
        backend: "trace-lease::Pool (1C)",
        consumers: 1,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: 0,
        extra_note: format!("{alloc_blocks} blk, {recalls} recalls"),
        memory_bytes: mem_bytes,
    }
}

fn bench_lease_sharded(
    shards: usize,
    threads: usize,
    per_thread: usize,
    max_blocks_per_shard: usize,
) -> BenchResult {
    let initial_per_shard = 16.min(max_blocks_per_shard);
    let (sharded, readers) = ShardedPool::<EventSlot<&'static DirectSite>>::new(
        shards,
        LeaseConfig::growable(initial_per_shard, max_blocks_per_shard, LEASE_DEPTH, 0),
    );

    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let done_producers = Arc::new(AtomicUsize::new(0));
    let total_expected = (threads * per_thread) as u64;

    let (elapsed, total_recalls) = thread::scope(|s| {
        let mut rh = Vec::with_capacity(shards);
        for mut reader in readers {
            let done = done_producers.clone();
            rh.push(s.spawn(move || {
                let mut drained = 0u64;
                let mut acc = 0u64;
                let p = reader.pool().clone();
                loop {
                    let fin = done.load(Ordering::Acquire) == threads;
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
                    if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                        break;
                    }
                    if got == 0 {
                        thread::yield_now();
                    }
                }
                black_box(acc);
                (drained, reader.stats().partial_recalls)
            }));
        }

        for tid in 0..threads {
            let sharded = sharded.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                let pool = sharded.shard(tid).clone();
                let mut cursor = Cursor::default();
                barrier.wait();
                for seq in 0..per_thread {
                    pool.emit_blocking(&mut cursor, make_slot(tid as u64, seq as u64), &[])
                        .expect("reader alive");
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        start_barrier.wait();
        let t0 = Instant::now();
        let mut total_drained = 0u64;
        let mut recalls = 0u64;
        for h in rh {
            let (d, r) = h.join().unwrap();
            total_drained += d;
            recalls += r;
        }
        let dt = t0.elapsed();
        assert_eq!(
            total_drained, total_expected,
            "ShardedPool drained {total_drained} != expected {total_expected}"
        );
        (dt, recalls)
    });

    let alloc_blocks: usize = (0..shards).map(|i| sharded.shard(i).allocated_blocks()).sum();
    let mem_bytes = alloc_blocks * (LEASE_DEPTH * size_of::<EventSlot<&'static DirectSite>>() + 384);
    BenchResult {
        backend: "trace-lease::Sharded(4C)",
        consumers: shards,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: 0,
        extra_note: format!("{alloc_blocks} blk, {total_recalls} recalls"),
        memory_bytes: mem_bytes,
    }
}

fn bench_parked_rseq(
    label: &'static str,
    mode: ArenaMode,
    consumers_count: usize,
    parked_threads: usize,
    active_threads: usize,
    active_per_thread: usize,
) -> BenchResult {
    let (arena, consumer) =
        per_cpu_arena::<EventSlot<&'static DirectSite>>(ArenaConfig::with_capacity_and_mode(
            RING_CAP, mode,
        ))
        .expect("rseq arena creation must succeed");

    let consumers = consumer.split(consumers_count);
    let actual_consumers = consumers.len();
    let parked_emitted = Arc::new(AtomicUsize::new(0));
    let active_done = Arc::new(AtomicUsize::new(0));
    let active_start = Arc::new(Barrier::new(active_threads + 1));
    let release_parked = Arc::new((Mutex::new(false), Condvar::new()));
    let total_expected = (parked_threads + active_threads * active_per_thread) as u64;

    let elapsed = thread::scope(|s| {
        for pid in 0..parked_threads {
            let arena = arena.clone();
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            s.spawn(move || {
                arena
                    .emit_blocking(make_slot(0x8000 + pid as u64, 0))
                    .expect("consumer alive");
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
        for mut cons in consumers {
            let done = active_done.clone();
            ch.push(s.spawn(move || {
                let mut drained = 0u64;
                let mut acc = 0u64;
                loop {
                    let got = cons.sweep(SWEEP_QUANTUM, |slice| {
                        for row in slice {
                            acc = acc.wrapping_add(row.stamp);
                        }
                        drained += slice.len() as u64;
                    });
                    if got == 0 {
                        if done.load(Ordering::Acquire) == active_threads {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                cons.drain_until_quiescent(SWEEP_QUANTUM, |slice| {
                    for row in slice {
                        acc = acc.wrapping_add(row.stamp);
                    }
                    drained += slice.len() as u64;
                });
                black_box(acc);
                drained
            }));
        }

        for aid in 0..active_threads {
            let arena = arena.clone();
            let barrier = active_start.clone();
            let done = active_done.clone();
            s.spawn(move || {
                barrier.wait();
                for seq in 0..active_per_thread {
                    arena
                        .emit_blocking(make_slot(aid as u64, seq as u64))
                        .expect("consumer alive");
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

    let stats = arena.stats();
    BenchResult {
        backend: label,
        consumers: actual_consumers,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: stats.total_rseq_aborts,
        extra_note: format!("{} arenas, 0 recalls", stats.num_arenas),
        memory_bytes: stats.memory_bytes,
    }
}

fn bench_parked_lease_single(
    parked_threads: usize,
    active_threads: usize,
    active_per_thread: usize,
) -> BenchResult {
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

    let (elapsed, reader_stats) = thread::scope(|s| {
        for pid in 0..parked_threads {
            let pool = pool.clone();
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            s.spawn(move || {
                let mut cursor = Cursor::default();
                pool.emit_blocking(&mut cursor, make_slot(0x8000 + pid as u64, 0), &[])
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
                    pool.emit_blocking(&mut cursor, make_slot(aid as u64, seq as u64), &[])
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
    BenchResult {
        backend: "trace-lease::Pool (1C)",
        consumers: 1,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: 0,
        extra_note: format!("{alloc_blocks} blk, {} recalls", reader_stats.partial_recalls),
        memory_bytes: mem_bytes,
    }
}

fn bench_parked_lease_sharded(
    shards: usize,
    parked_threads: usize,
    active_threads: usize,
    active_per_thread: usize,
) -> BenchResult {
    let (sharded, readers) = ShardedPool::<EventSlot<&'static DirectSite>>::new(
        shards,
        LeaseConfig::growable(16, 96, LEASE_DEPTH, 0),
    );

    let parked_emitted = Arc::new(AtomicUsize::new(0));
    let active_done = Arc::new(AtomicUsize::new(0));
    let active_start = Arc::new(Barrier::new(active_threads + 1));
    let release_parked = Arc::new((Mutex::new(false), Condvar::new()));
    let total_expected = (parked_threads + active_threads * active_per_thread) as u64;

    let (elapsed, total_recalls) = thread::scope(|s| {
        for pid in 0..parked_threads {
            let sharded = sharded.clone();
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            s.spawn(move || {
                let pool = sharded.shard(pid).clone();
                let mut cursor = Cursor::default();
                pool.emit_blocking(&mut cursor, make_slot(0x8000 + pid as u64, 0), &[])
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

        let mut rh = Vec::with_capacity(shards);
        for mut reader in readers {
            let done = active_done.clone();
            rh.push(s.spawn(move || {
                let mut drained = 0u64;
                let mut acc = 0u64;
                let p = reader.pool().clone();
                loop {
                    let fin = done.load(Ordering::Acquire) == active_threads;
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
                    if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                        break;
                    }
                    if got == 0 {
                        thread::yield_now();
                    }
                }
                black_box(acc);
                (drained, reader.stats().partial_recalls)
            }));
        }

        for aid in 0..active_threads {
            let sharded = sharded.clone();
            let barrier = active_start.clone();
            let done = active_done.clone();
            s.spawn(move || {
                let pool = sharded.shard(aid).clone();
                let mut cursor = Cursor::default();
                barrier.wait();
                for seq in 0..active_per_thread {
                    pool.emit_blocking(&mut cursor, make_slot(aid as u64, seq as u64), &[])
                        .expect("reader alive");
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        active_start.wait();
        let t0 = Instant::now();
        let mut total_drained = 0u64;
        let mut recalls = 0u64;
        for h in rh {
            let (d, r) = h.join().unwrap();
            total_drained += d;
            recalls += r;
        }
        let dt = t0.elapsed();
        assert_eq!(total_drained, total_expected);

        let (mu, cv) = &*release_parked;
        *mu.lock().unwrap() = true;
        cv.notify_all();
        (dt, recalls)
    });

    let alloc_blocks: usize = (0..shards).map(|i| sharded.shard(i).allocated_blocks()).sum();
    let mem_bytes = alloc_blocks * (LEASE_DEPTH * size_of::<EventSlot<&'static DirectSite>>() + 384);
    BenchResult {
        backend: "trace-lease::Sharded(4C)",
        consumers: shards,
        total_events: total_expected,
        elapsed_secs: elapsed.as_secs_f64(),
        aborts: 0,
        extra_note: format!("{alloc_blocks} blk, {total_recalls} recalls"),
        memory_bytes: mem_bytes,
    }
}

fn print_table(title: &str, active_emitters: usize, results: &[BenchResult]) {
    println!("\n### {title}\n");
    println!(
        "| Backend | Cons | Throughput (M ev/s) | Agg ns/ev | Per-Emitter ns/ev | rseq Aborts | Abort % | Memory (MiB) | Notes |"
    );
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---|");
    for r in results {
        println!(
            "| {} | {} | {:.2} | {:.2} | {:.2} | {} | {:.5}% | {:.2} | {} |",
            r.backend,
            r.consumers,
            r.m_events_per_sec(),
            r.aggregate_ns_per_event(),
            r.per_emitter_ns(active_emitters),
            r.aborts,
            r.abort_rate_pct(),
            r.memory_mib(),
            r.extra_note,
        );
    }
}

fn main() {
    let quick = std::env::args().any(|a| a == "--quick" || a == "--smoke");
    let scale = if quick { 4usize } else { 1usize };

    let probe = probe_rseq();
    println!("# Linux `rseq` Per-CPU Arena Benchmark (64B `EventSlot<&'static DirectSite>`)");
    println!(
        "- Host CPUs: {} | glibc `__rseq_size`={} `__rseq_offset`={} `mm_cid_supported`={} | mode={}",
        num_possible_cpus(),
        probe.rseq_size,
        probe.rseq_offset,
        probe.mm_cid_supported,
        if quick { "quick/smoke" } else { "full" }
    );
    assert!(probe.active, "glibc rseq must be active");

    let scenarios: &[(&str, usize, usize, usize, usize)] = &[
        ("1T Uncontended", 1, 4_000_000 / scale, 128, 64),
        ("8T Multi-Core", 8, 1_000_000 / scale, 128, 64),
        ("16T Saturated", 16, 1_000_000 / scale, 128, 64),
        ("64T Oversubscribed (4x)", 64, 250_000 / scale, 128, 64),
    ];

    for &(name, threads, per_thread, single_max_blk, shard_max_blk) in scenarios {
        let results = vec![
            bench_rseq("rseq-cpu (1C)", ArenaMode::RseqCpu, 1, threads, per_thread),
            bench_rseq("rseq-mm_cid (1C)", ArenaMode::RseqMmCid, 1, threads, per_thread),
            bench_rseq("atomic-cpu (1C)", ArenaMode::AtomicCpu, 1, threads, per_thread),
            bench_lease_single(threads, per_thread, single_max_blk),
            bench_rseq("rseq-cpu (4C)", ArenaMode::RseqCpu, 4, threads, per_thread),
            bench_lease_sharded(4, threads, per_thread, shard_max_blk),
        ];
        print_table(
            &format!("{name} ({threads}T x {per_thread} = {} events)", threads * per_thread),
            threads,
            &results,
        );
    }

    // Parked-thread stranding scenario: 256 threads (240 parked + 16 active)
    let parked_active_per = 500_000 / scale;
    let parked_results = vec![
        bench_parked_rseq("rseq-cpu (1C)", ArenaMode::RseqCpu, 1, 240, 16, parked_active_per),
        bench_parked_rseq("rseq-mm_cid (1C)", ArenaMode::RseqMmCid, 1, 240, 16, parked_active_per),
        bench_parked_rseq("atomic-cpu (1C)", ArenaMode::AtomicCpu, 1, 240, 16, parked_active_per),
        bench_parked_lease_single(240, 16, parked_active_per),
        bench_parked_rseq("rseq-cpu (4C)", ArenaMode::RseqCpu, 4, 240, 16, parked_active_per),
        bench_parked_lease_sharded(4, 240, 16, parked_active_per),
    ];
    print_table(
        &format!(
            "256T Parked-Thread Stranding (240 parked x 1 + 16 active x {parked_active_per})"
        ),
        16,
        &parked_results,
    );
}
