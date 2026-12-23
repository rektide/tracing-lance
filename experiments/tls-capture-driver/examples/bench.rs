//! Option 2 benchmark suite measuring:
//! 1. Paired `rtrb<u8>` zero-alloc spill vs. `Box<String>` heap spill on string-heavy tracing events
//! 2. Pluggable clock overhead (`NoClock` vs `InstantClock` vs `WallClock`)
//! 3. Front-end comparison: `tracing::Layer` vs. Direct non-`tracing` emitter
//! 4. Driver sparse wake latency from idle: `FixedPoll(1ms)` vs `AdaptiveBackoff` vs `ParkedWake`
//! 5. Multi-shard Arrow scaling: 1, 2, 4 parallel OS Arrow consumer threads

use cpu_time::ThreadTime;
use std::{
    cell::{Cell, RefCell},
    hint::black_box,
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tls_capture_driver::{
    arrow::{ArrowSpillProcessor, KnownKey},
    clock::{Clock, InstantClock, NoClock, WallClock},
    driver::{AdaptiveBackoff, DriverHandle, FixedPoll, ParkedWake, WaitStrategy},
    event::{DirectSite, EventSlot, Kind, ScalarTag, TracingCapture, direct_event_2},
    pool::{self, Config, Cursor, SpillProcessor},
};
use tracing_subscriber::prelude::*;

const THREADS: usize = 16;

static DIRECT_REQ_SITE: DirectSite = DirectSite {
    target: "bench::direct",
    name: "request",
    level: 2,
    fields: &["worker", "length"],
};

thread_local! {
    static TIMED: Cell<bool> = const { Cell::new(false) };
    static CUR: RefCell<Cursor> = RefCell::default();
}

struct NoopSpill(usize);
impl<S: Copy> SpillProcessor<S> for NoopSpill {
    #[inline]
    fn on_batch(&mut self, events: &[EventSlot<S>], spill: &[u8]) {
        black_box(events);
        black_box(spill);
        self.0 += events.len();
    }
}

// --- 1. Clock & Direct Emitter Comparison (16 threads x 200,000 events = 3.2M rows) ---

fn bench_direct_clock<C: Clock + Clone>(label: &str, clock: C) {
    const PER_THREAD: usize = 200_000;
    let total = THREADS * PER_THREAD;
    let (p, r) = pool::pool(Config::growable(64, 128, 2048, 64));
    let drv = DriverHandle::spawn(r, NoopSpill(0), ParkedWake::default(), 512);
    let go = Barrier::new(THREADS + 1);

    let (elapsed_s, emit_ns) = thread::scope(|s| {
        let hs: Vec<_> = (0..THREADS)
            .map(|tid| {
                let (p, go, clock) = (p.clone(), &go, clock.clone());
                s.spawn(move || {
                    let mut cur = Cursor::default();
                    go.wait();
                    let cpu = ThreadTime::now();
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
                    cpu.elapsed().as_nanos()
                })
            })
            .collect();
        let start = Instant::now();
        go.wait();
        let ens: u128 = hs.into_iter().map(|h| h.join().unwrap()).sum();
        let proc = drv.shutdown();
        assert_eq!(proc.0, total);
        (start.elapsed().as_secs_f64(), ens)
    });

    println!(
        "{:<42} | {:>9.2} | {:>11.1}",
        label,
        total as f64 / elapsed_s / 1e6,
        emit_ns as f64 / total as f64
    );
}

// --- 2. Paired rtrb<u8> Spill vs Heap String Allocation (string-heavy tracing events) ---

fn bench_string_spill_paired(label: &str) {
    const PER_THREAD: usize = 60_000;
    let total = THREADS * PER_THREAD;
    let (p, r) = pool::pool(Config::growable(64, 128, 1024, 64 * 1024));
    let known = [
        KnownKey::u64("worker"),
        KnownKey::u64("length"),
        KnownKey::dict_str("route"),
        KnownKey::dict_str("user"),
    ];
    let arrow = ArrowSpillProcessor::new(&known, 4096, |b| {
        black_box(b);
    });
    let drv = DriverHandle::spawn(r, arrow, ParkedWake::default(), 512);
    let p_tx = p.clone();
    let capture = TracingCapture::new(InstantClock::new(), false, move |slot, spill| {
        if TIMED.get() {
            CUR.with_borrow_mut(|c| {
                p_tx.emit_blocking(c, slot, spill).unwrap();
            });
        }
    });
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
    let go = Barrier::new(THREADS + 1);

    let (elapsed_s, emit_ns) = thread::scope(|s| {
        let hs: Vec<_> = (0..THREADS)
            .map(|tid| {
                let (go, dispatch) = (&go, &dispatch);
                s.spawn(move || {
                    tracing::dispatcher::with_default(dispatch, || {
                        let routes = ["/api/v1/items", "/api/v1/orders", "/api/v1/search", "/healthz"];
                        let users = ["alice", "bob", "charlie", "dana"];
                        TIMED.set(true);
                        go.wait();
                        let cpu = ThreadTime::now();
                        for i in 0..PER_THREAD {
                            tracing::info!(
                                worker = tid as u64,
                                length = (i & 1023) as u64,
                                route = routes[i & 3],
                                user = users[(i >> 2) & 3]
                            );
                        }
                        let ns = cpu.elapsed().as_nanos();
                        TIMED.set(false);
                        CUR.take();
                        ns
                    })
                })
            })
            .collect();
        let start = Instant::now();
        go.wait();
        let ens: u128 = hs.into_iter().map(|h| h.join().unwrap()).sum();
        let proc = drv.shutdown();
        assert_eq!(proc.total_rows(), total);
        (start.elapsed().as_secs_f64(), ens)
    });

    println!(
        "{:<42} | {:>9.2} | {:>11.1}",
        label,
        total as f64 / elapsed_s / 1e6,
        emit_ns as f64 / total as f64
    );
}

fn bench_string_spill_boxed_control(label: &str) {
    // Control: allocate Box<(String, String)> on every string-heavy tracing event (what Box<Spill> pays)
    const PER_THREAD: usize = 60_000;
    let total = THREADS * PER_THREAD;
    let (p, r) = pool::pool(Config::growable(64, 128, 1024, 64));
    let drv = DriverHandle::spawn(r, NoopSpill(0), ParkedWake::default(), 512);
    let p_tx = p.clone();
    let capture = TracingCapture::new(InstantClock::new(), false, move |mut slot, spill| {
        if TIMED.get() {
            // Simulate heap-allocating the spill payload into a Box<Vec<u8>>
            let boxed = black_box(Box::new(spill.to_vec()));
            slot.spill_bytes = 0;
            CUR.with_borrow_mut(|c| {
                p_tx.emit_blocking(c, slot, &[]).unwrap();
            });
            drop(boxed);
        }
    });
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
    let go = Barrier::new(THREADS + 1);

    let (elapsed_s, emit_ns) = thread::scope(|s| {
        let hs: Vec<_> = (0..THREADS)
            .map(|tid| {
                let (go, dispatch) = (&go, &dispatch);
                s.spawn(move || {
                    tracing::dispatcher::with_default(dispatch, || {
                        let routes = ["/api/v1/items", "/api/v1/orders", "/api/v1/search", "/healthz"];
                        let users = ["alice", "bob", "charlie", "dana"];
                        TIMED.set(true);
                        go.wait();
                        let cpu = ThreadTime::now();
                        for i in 0..PER_THREAD {
                            tracing::info!(
                                worker = tid as u64,
                                length = (i & 1023) as u64,
                                route = routes[i & 3],
                                user = users[(i >> 2) & 3]
                            );
                        }
                        let ns = cpu.elapsed().as_nanos();
                        TIMED.set(false);
                        CUR.take();
                        ns
                    })
                })
            })
            .collect();
        let start = Instant::now();
        go.wait();
        let ens: u128 = hs.into_iter().map(|h| h.join().unwrap()).sum();
        let proc = drv.shutdown();
        assert_eq!(proc.0, total);
        (start.elapsed().as_secs_f64(), ens)
    });

    println!(
        "{:<42} | {:>9.2} | {:>11.1}",
        label,
        total as f64 / elapsed_s / 1e6,
        emit_ns as f64 / total as f64
    );
}

// --- 3. Driver Sparse Idle Wake Latency (single row emitted after idle pause) ---

fn bench_wake_latency<W: WaitStrategy>(label: &str, strategy: W) {
    let (p, r) = pool::pool(Config::growable(4, 8, 64, 64));
    let clock = InstantClock::new();
    let seen = std::sync::Arc::new(AtomicUsize::new(0));
    let seen_bg = seen.clone();

    struct WakeCounter(std::sync::Arc<AtomicUsize>);
    impl SpillProcessor<&'static DirectSite> for WakeCounter {
        fn on_batch(&mut self, events: &[EventSlot<&'static DirectSite>], _: &[u8]) {
            self.0.fetch_add(events.len(), Ordering::Release);
        }
    }

    let drv = DriverHandle::spawn(r, WakeCounter(seen_bg), strategy, 64);
    let mut cur = Cursor::default();
    let mut samples_us = Vec::with_capacity(40);

    for i in 0..40usize {
        // Ensure driver is completely idle/asleep before emitting 1 sparse row
        thread::sleep(Duration::from_millis(3));
        let target = i + 1;
        let ev = direct_event_2(
            &DIRECT_REQ_SITE,
            &clock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, 0),
            (1, ScalarTag::U64, i as u64),
        );
        let t0 = Instant::now();
        p.emit_blocking(&mut cur, ev, &[]).unwrap();
        while seen.load(Ordering::Acquire) < target {
            std::hint::spin_loop();
        }
        samples_us.push(t0.elapsed().as_nanos() as f64 / 1000.0);
    }
    let _ = drv.shutdown();
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let p50 = samples_us[samples_us.len() / 2];
    let p95 = samples_us[(samples_us.len() * 95) / 100];
    println!("{:<32} | p50: {:>7.1} us | p95: {:>7.1} us", label, p50, p95);
}

// --- 4. Multi-Shard Arrow Scaling (1, 2, 4 parallel OS Arrow consumer threads) ---

fn bench_sharded_arrow(shards: usize) {
    const PER_THREAD: usize = 200_000;
    let total = THREADS * PER_THREAD;
    let clock = InstantClock::new();
    let known = [KnownKey::u64("worker"), KnownKey::u64("length")];

    let mut pools = Vec::with_capacity(shards);
    let mut drivers = Vec::with_capacity(shards);
    for _ in 0..shards {
        let (p, r) = pool::pool(Config::growable(32, 64, 2048, 64));
        let arrow = ArrowSpillProcessor::new(&known, 4096, |b| {
            black_box(b);
        });
        let drv = DriverHandle::spawn(r, arrow, ParkedWake::default(), 512);
        pools.push(p);
        drivers.push(drv);
    }

    let go = Barrier::new(THREADS + 1);
    let (elapsed_s, emit_ns) = thread::scope(|s| {
        let hs: Vec<_> = (0..THREADS)
            .map(|tid| {
                let (p, go) = (pools[tid % shards].clone(), &go);
                s.spawn(move || {
                    let mut cur = Cursor::default();
                    go.wait();
                    let cpu = ThreadTime::now();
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
                    cpu.elapsed().as_nanos()
                })
            })
            .collect();
        let start = Instant::now();
        go.wait();
        let ens: u128 = hs.into_iter().map(|h| h.join().unwrap()).sum();
        let drained: usize = drivers.into_iter().map(|d| d.shutdown().total_rows()).sum();
        assert_eq!(drained, total);
        (start.elapsed().as_secs_f64(), ens)
    });

    println!(
        "  {:>1} Arrow shard(s) (16 direct emitters)    | {:>9.2} | {:>11.1}",
        shards,
        total as f64 / elapsed_s / 1e6,
        emit_ns as f64 / total as f64
    );
}

fn main() {
    println!("=== 1. Direct Non-`tracing` Emitter & Pluggable Clock Cost (16T x 200K = 3.2M rows) ===");
    println!("{:<42} | {:>9} | {:>11}", "Variant", "M rows/s", "Emit ns/row");
    println!("{}", "-".repeat(68));
    bench_direct_clock("Direct emitter + NoClock", NoClock);
    bench_direct_clock("Direct emitter + InstantClock", InstantClock::new());
    bench_direct_clock("Direct emitter + WallClock", WallClock);
    println!();

    println!("=== 2. String-Heavy `tracing` Events: Paired `rtrb<u8>` Spill vs Heap Box (16T x 60K = 960K) ===");
    println!("{:<42} | {:>9} | {:>11}", "Variant (2 scalars + 2 strings/event)", "M rows/s", "Emit ns/row");
    println!("{}", "-".repeat(68));
    bench_string_spill_paired("Paired rtrb<u8> (0 allocs) -> Arrow",);
    bench_string_spill_boxed_control("Heap Box<Vec<u8>> control -> Noop");
    println!();

    println!("=== 3. Driver Sparse Idle Wake Latency (1 row emitted after 3ms idle, 40 trials) ===");
    bench_wake_latency("FixedPoll(1ms)", FixedPoll { sleep: Duration::from_millis(1) });
    bench_wake_latency("AdaptiveBackoff(250us)", AdaptiveBackoff::default());
    bench_wake_latency("ParkedWake (reader_parked CV)", ParkedWake::default());
    println!();

    println!("=== 4. Multi-Shard Parallel Arrow Consumers (16 direct emitters -> K OS Arrow threads, 3.2M rows) ===");
    println!("{:<42} | {:>9} | {:>11}", "Topology", "M rows/s", "Emit ns/row");
    println!("{}", "-".repeat(68));
    for shards in [1, 2, 4] {
        bench_sharded_arrow(shards);
    }
}
