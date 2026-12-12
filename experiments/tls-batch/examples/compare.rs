//! Descriptive, open-loop offer comparison. Run in release, not under nextest.
use cpu_time::{ProcessTime, ThreadTime};
use std::{
    cell::RefCell,
    collections::VecDeque,
    hint::black_box,
    sync::{
        Arc, Barrier, Mutex, TryLockError,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tls_batch::{Capture, Geometry, Kind, Observation, Opaque, Reject, pool};
use tracing_subscriber::prelude::*;

const CONFIG: Geometry = Geometry {
    blocks: 64,
    rows_per_block: 64,
    probes: 4,
    quantum: 32,
};
const SLOTS: usize = CONFIG.blocks * CONFIG.rows_per_block;
const SAMPLE: usize = 257;

// One independent open, event with an explicit parent, final release.
fn cycle(worker: usize, item: usize) {
    let span = tracing::info_span!(parent: None, "request", worker, item);
    tracing::info!(parent: &span, ok = true, length = 64_u64);
}

#[derive(Default)]
struct Tally {
    attempts: usize,
    delivered: usize,
    whole: usize,
    busy: usize,
    full: usize,
    window: usize,
    intact: bool,
    cpu: Duration,
    hit_ns: Vec<u64>,
    miss_ns: Vec<u64>,
}

// Measurement only. No shared increment on either the success or reject path.
thread_local! { static TALLY: RefCell<Tally> = RefCell::default(); }

impl Tally {
    fn record(&mut self, row: Observation, offer: &impl Fn(Observation) -> Result<(), Reject>) {
        let kind = row.kind;
        let start = self.attempts.is_multiple_of(SAMPLE).then(Instant::now);
        let result = offer(row);
        if let Some(start) = start {
            let ns = start.elapsed().as_nanos() as u64;
            if result.is_ok() { self.hit_ns.push(ns) } else { self.miss_ns.push(ns) }
        }
        self.attempts += 1;
        match result {
            Ok(()) => self.delivered += 1,
            Err(Reject::Busy) => self.busy += 1,
            Err(Reject::FullPass) => self.full += 1,
            Err(Reject::FullWindow) => self.window += 1,
            other => panic!("unexpected result {other:?}"),
        }
        if kind == Kind::Open {
            self.intact = true;
        }
        self.intact &= result.is_ok();
        self.whole += usize::from(kind == Kind::Close && self.intact);
    }

    fn merge(&mut self, other: Self) {
        self.attempts += other.attempts;
        self.delivered += other.delivered;
        self.whole += other.whole;
        self.busy += other.busy;
        self.full += other.full;
        self.window += other.window;
        self.cpu += other.cpu;
        self.hit_ns.extend(other.hit_ns);
        self.miss_ns.extend(other.miss_ns);
    }
}

struct Run {
    threads: usize,
    cycles: usize,
    trial: usize,
    hold_reader: bool,
}

impl Run {
    fn compare(&self, name: &str) {
        let budget = CONFIG.heap_bytes::<Observation>();
        if name == "pool" || name == "one-ring" {
            // Control for the shared queue's reader/writer exclusion: use the
            // exact same loan + independent reader with a single write head.
            let config = if name == "one-ring" {
                Geometry {
                    blocks: 1,
                    rows_per_block: SLOTS,
                    probes: 1,
                    ..CONFIG
                }
            } else {
                CONFIG
            };
            let (tx, mut rx) = pool(config);
            self.measure(
                name,
                SLOTS,
                config.heap_bytes::<Observation>(),
                config.blocks,
                move |row| tx.offer(row),
                move |out| {
                    rx.visit(out);
                },
            );
            return;
        }
        // Same inline T, no boxing, no wake syscall, batch under one lock.
        // Give the FIFO extra slots in the equal-byte comparison.
        type Fifo = Mutex<VecDeque<Observation>>;
        let overhead = size_of::<Fifo>() + 2 * size_of::<usize>();
        let slots = if name == "fifo" {
            SLOTS
        } else {
            (budget - overhead) / size_of::<Observation>()
        };
        let bytes = overhead + slots * size_of::<Observation>();
        let queue = Arc::new(Mutex::new(VecDeque::with_capacity(slots)));
        assert_eq!(queue.lock().unwrap().capacity(), slots);
        let tx = queue.clone();
        self.measure(
            name,
            slots,
            bytes,
            1,
            move |row| {
                let mut q = match tx.try_lock() {
                    Ok(guard) => guard,
                    Err(TryLockError::WouldBlock) => return Err(Reject::Busy),
                    Err(TryLockError::Poisoned(e)) => panic!("{e}"),
                };
                if q.len() == slots {
                    return Err(Reject::FullPass);
                }
                q.push_back(row);
                Ok(())
            },
            move |out| {
                let mut q = queue.lock().unwrap();
                let take = CONFIG.quantum.min(q.len());
                out.extend(q.drain(..take));
            },
        );
    }

    fn measure(
        &self,
        name: &str,
        slots: usize,
        bytes: usize,
        blocks: usize,
        offer: impl Fn(Observation) -> Result<(), Reject> + Send + Sync + 'static,
        mut visit: impl FnMut(&mut Vec<Observation>),
    ) {
        let layer = Capture::new(Opaque::Omit, move |row| TALLY.with_borrow_mut(|t| t.record(row, &offer)));
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        let ready = Barrier::new(self.threads + 1);
        let go = Barrier::new(self.threads + 1);
        let release_reader = Barrier::new(self.threads + 1);
        let finished = AtomicUsize::new(0);
        let worker = |id| {
            tracing::dispatcher::with_default(&dispatch, || {
                for i in 0..128 {
                    cycle(id, i);
                }
                let samples = (self.cycles * 3).div_ceil(SAMPLE);
                TALLY.replace(Tally {
                    hit_ns: Vec::with_capacity(samples),
                    miss_ns: Vec::with_capacity(samples),
                    ..Tally::default()
                });
                ready.wait();
                go.wait();
                let cpu = ThreadTime::now();
                for i in 0..self.cycles {
                    cycle(id, i);
                }
                let elapsed = cpu.elapsed();
                finished.fetch_add(1, Ordering::AcqRel);
                if self.hold_reader {
                    release_reader.wait(); // outside the measured emitter loop
                }
                let mut t = TALLY.take();
                t.cpu = elapsed;
                t
            })
        };
        let mut out = Vec::with_capacity(CONFIG.quantum);
        let mut sweep = || {
            let mut rows = 0;
            for _ in 0..blocks {
                visit(&mut out);
                rows += black_box(out.as_slice()).len();
                out.clear();
            }
            rows
        };
        thread::scope(|s| {
            let handles: Vec<_> = (0..self.threads).map(|id| s.spawn(move || worker(id))).collect();
            ready.wait();
            while sweep() != 0 {} // discard warmup before releasing emitters
            let cpu = ProcessTime::now();
            let wall = Instant::now();
            go.wait();
            if self.hold_reader {
                // No capacity can be recycled until every offer returns.
                release_reader.wait();
            }
            let mut rows = 0;
            loop {
                // Require an entire empty sweep *after* all producers finish.
                let done = finished.load(Ordering::Acquire) == self.threads;
                let n = sweep();
                rows += n;
                if n == 0 {
                    if done {
                        break;
                    }
                    thread::yield_now();
                }
            }
            let wall = wall.elapsed();
            let cpu = cpu.elapsed();
            let mut totals = Tally::default();
            let mut worst = 1.0_f64;
            for h in handles {
                let t = h.join().unwrap();
                assert_eq!(t.attempts, self.cycles * 3);
                worst = worst.min(t.delivered as f64 / t.attempts as f64);
                totals.merge(t);
            }
            assert_eq!(totals.delivered, rows);
            assert_eq!(totals.attempts, rows + totals.busy + totals.full + totals.window);
            let p99 = |v: &mut [u64]| {
                v.sort_unstable();
                v.get(v.len() * 99 / 100).copied().unwrap_or(0)
            };
            println!(
                "{},{},{name},{slots},{bytes},{},{rows},{},{},{},{},{:.1},{:.3},{:.3},{:.1},{:.1},{},{},{},{}",
                self.trial,
                self.threads,
                totals.attempts,
                totals.whole,
                totals.busy,
                totals.full,
                totals.window,
                worst * 100.0,
                wall.as_secs_f64() * 1e3,
                rows as f64 / wall.as_secs_f64() / 1e6,
                totals.cpu.as_nanos() as f64 / totals.attempts as f64,
                cpu.as_nanos() as f64 / rows as f64,
                totals.hit_ns.len(),
                p99(&mut totals.hit_ns),
                totals.miss_ns.len(),
                p99(&mut totals.miss_ns)
            );
        });
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let cycles = args.next().map_or(40_000, |v| v.parse().unwrap());
    let trials = args.next().map_or(4, |v| v.parse().unwrap());
    let hold_reader = match args.next().as_deref() {
        Some("--hold-reader") => true,
        None => false,
        _ => panic!("unknown reader setting"),
    };
    assert!(
        cycles > 0 && trials > 0 && args.next().is_none(),
        "compare [cycles/thread] [trials] [--hold-reader]"
    );
    eprintln!(
        "row={} ring={} {CONFIG:?} hold_reader={hold_reader}",
        size_of::<Observation>(),
        size_of::<rtrb::RingBuffer<Observation>>()
    );
    println!(
        "trial,threads,mode,slots,heap_model_B,attempts,drained,triples,busy,full,window,worst_pct,wall_ms,drained_M_s,emit_cpu_ns_attempt,process_cpu_ns_drained,ok_samples,ok_p99_ns,drop_samples,drop_p99_ns"
    );
    for trial in 0..trials {
        for threads in [1, 2, 4, 8, 16] {
            let mut modes = ["fifo", "fifo-bytes", "one-ring", "pool"];
            modes.rotate_left(trial % 4);
            for mode in modes {
                Run {
                    threads,
                    cycles,
                    trial,
                    hold_reader,
                }
                .compare(mode);
            }
        }
    }
}
