//! One fresh process per trial. `instrument.py` runs matched pairs and checks
//! both endpoints against the local ledgers after the timed work is over.
use cpu_time::{ProcessTime, ThreadTime};
use std::{
    cell::RefCell,
    hint::black_box,
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tls_batch::{Capture, Geometry, Ingress, Kind, Observation, Opaque, Probes, Reader, Reject, pool};
use tracing_subscriber::prelude::*;

const SAMPLE: usize = 257;
const IDLE_SWEEPS: usize = 2048;

fn cycle(worker: usize, item: usize) {
    let span = tracing::info_span!(parent: None, "request", worker, item);
    tracing::info!(parent: &span, ok = true, length = 64_u64);
}

// No TLS counters in the library. Only this harness installs an emitter ledger.
thread_local! { static LOCAL: RefCell<Option<Ledger>> = const { RefCell::new(None) }; }

#[derive(Default)]
struct Ledger {
    cpu: Duration,
    attempts: usize,
    accepted: usize,
    intact: bool,
    triples: usize,
    full_miss: usize,
    busy_miss: usize,
    hit_ns: Vec<u64>,
    drop_ns: Vec<u64>,
    // Extra measurements in the on half of the pair only.
    full: usize,
    busy: usize,
    mixed_miss: usize,
    mixed_hit: usize,
    previous: Option<usize>,
    switches: usize,
    hits: Vec<usize>,
    retries: Vec<usize>,
}

impl Ledger {
    fn new<const PROFILE: bool>(g: Geometry, cycles: usize) -> Self {
        let samples = (cycles * 3).div_ceil(SAMPLE);
        Self {
            hit_ns: Vec::with_capacity(samples),
            drop_ns: Vec::with_capacity(samples),
            hits: vec![0; if PROFILE { g.blocks } else { 0 }],
            retries: vec![0; if PROFILE { g.probes } else { 0 }],
            ..Self::default()
        }
    }

    fn record<const PROFILE: bool>(&mut self, row: Observation, tx: &Ingress<Observation>) {
        let kind = row.kind;
        let start = self.attempts.is_multiple_of(SAMPLE).then(Instant::now);
        let (result, probes) = if PROFILE {
            tx.offer_profiled(row)
        } else {
            (tx.offer(row), Probes::default())
        };
        if let Some(start) = start {
            let ns = start.elapsed().as_nanos() as u64;
            if result.is_ok() { self.hit_ns.push(ns) } else { self.drop_ns.push(ns) }
        }
        self.attempts += 1;
        match result {
            Ok(()) => self.accepted += 1,
            Err(Reject::Busy) => self.busy_miss += 1,
            Err(Reject::FullPass | Reject::FullWindow) => self.full_miss += 1,
            other => panic!("unexpected offer {other:?}"),
        }
        if kind == Kind::Open {
            self.intact = true;
        }
        self.intact &= result.is_ok();
        self.triples += usize::from(self.intact && kind == Kind::Close);
        if PROFILE {
            self.full += probes.full;
            self.busy += probes.busy;
            let mixed = usize::from(probes.full != 0 && probes.busy != 0);
            if let Some(block) = probes.accepted {
                self.hits[block] += 1;
                self.retries[probes.full + probes.busy] += 1;
                self.mixed_hit += mixed;
                self.switches += usize::from(self.previous.replace(block).is_some_and(|last| last != block));
            } else {
                self.mixed_miss += mixed;
            }
        }
    }
}

struct Scans {
    sweeps: usize,
    quiet: usize,
    drained: usize,
    sizes: Vec<usize>,
    visible: Vec<usize>,
}

impl Scans {
    fn sweep<const PROFILE: bool>(&mut self, rx: &mut Reader<Observation>, out: &mut Vec<Observation>, blocks: usize) -> bool {
        let mut n = 0;
        for _ in 0..blocks {
            if PROFILE {
                let (turn, visible) = rx.visit_profiled(out);
                self.sizes[turn.rows] += 1;
                self.visible[visible] += 1;
            } else {
                rx.visit(out);
            }
            n += black_box(out.as_slice()).len();
            out.clear();
        }
        self.sweeps += 1;
        self.quiet += usize::from(n == 0);
        self.drained += n;
        n == 0
    }
}

// Fault in the slots and wrap every ring before the timed trial. Only the
// setup thread touches the route here. Emitter seeds will be 1..=threads.
fn touch(g: Geometry, tx: Ingress<Observation>, rx: &mut Reader<Observation>, out: &mut Vec<Observation>) {
    let capacity = g.blocks * g.rows_per_block;
    let layer = Capture::new(Opaque::Omit, move |seed| {
        for _ in 0..capacity {
            tx.offer(seed.clone()).unwrap();
        }
    });
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || tracing::info!(setup = true));
    let mut cut = rx.cut();
    assert_eq!(cut.remaining(), capacity);
    while cut.visit(out).is_some() {
        out.clear();
    }
}

fn histogram(bins: &[usize]) -> String {
    bins.iter()
        .enumerate()
        .filter(|(_, n)| **n > 0)
        .map(|(i, n)| format!("{i}:{n}"))
        .collect::<Vec<_>>()
        .join(";")
}

fn latency(label: &str, mut ns: Vec<u64>) {
    ns.sort_unstable();
    let quantile = |p| ns.get(ns.len() * p / 100).copied().unwrap_or(0);
    print!(" {label}_samples={} {label}_p50_ns={} {label}_p99_ns={}", ns.len(), quantile(50), quantile(99));
}

fn trial<const PROFILE: bool>(threads: usize, cycles: usize, g: Geometry, reader: &str, dispatch: &str) {
    let (tx, mut rx) = pool(g);
    let mut out = Vec::with_capacity(g.quantum);
    touch(g, tx.clone(), &mut rx, &mut out);
    let layer = Capture::new(Opaque::Omit, move |row| {
        LOCAL.with_borrow_mut(|state| {
            if let Some(ledger) = state {
                ledger.record::<PROFILE>(row, &tx);
            }
        })
    });
    // Same Registry, same scoped lookup in both cases. A fresh process makes
    // it possible to compare the two public ways of obtaining its Dispatch.
    let scoped = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    tracing::dispatcher::set_global_default(scoped.clone()).unwrap();
    let dispatch = match dispatch {
        "arc" => scoped,
        "static" => tracing::dispatcher::get_default(Clone::clone),
        _ => panic!("expected arc or static"),
    };
    let mut scans = Scans {
        sweeps: 0,
        quiet: 0,
        drained: 0,
        sizes: vec![0; if PROFILE { g.quantum + 1 } else { 0 }],
        visible: vec![0; if PROFILE { g.rows_per_block + 1 } else { 0 }],
    };
    // Unprofiled, quiescent, hot metadata. Not charged to active service.
    let idle = ThreadTime::now();
    for _ in 0..IDLE_SWEEPS {
        for _ in 0..g.blocks {
            black_box(rx.visit(&mut out));
        }
    }
    let idle_ns = idle.elapsed().as_nanos();
    assert!(out.is_empty());

    let ready = Barrier::new(threads + 1);
    let go = Barrier::new(threads + 1);
    let release = Barrier::new(threads + 1);
    let finished = AtomicUsize::new(0);
    let worker = |id| {
        tracing::dispatcher::with_default(&dispatch, || {
            // Warm the same tracing callsites without changing the measured route.
            for i in 0..128 {
                cycle(id, i);
            }
            LOCAL.set(Some(Ledger::new::<PROFILE>(g, cycles)));
            ready.wait();
            go.wait();
            let cpu = ThreadTime::now();
            for i in 0..cycles {
                cycle(id, i);
            }
            let elapsed = cpu.elapsed();
            finished.fetch_add(1, Ordering::AcqRel);
            if reader == "held" {
                release.wait();
            }
            let mut ledger = LOCAL.take().unwrap();
            ledger.cpu = elapsed;
            ledger
        })
    };
    thread::scope(|scope| {
        let writers: Vec<_> = (0..threads).map(|id| scope.spawn(move || worker(id))).collect();
        ready.wait();
        let cpu = ProcessTime::now();
        let driver = ThreadTime::now();
        let wall = Instant::now();
        go.wait();
        match reader {
            "live" => {}
            "pause" => thread::sleep(Duration::from_millis(2)),
            "held" => {
                release.wait();
            }
            _ => unreachable!(),
        }
        let first_scan_ns = wall.elapsed().as_nanos();
        loop {
            let done = finished.load(Ordering::Acquire) == threads;
            if scans.sweep::<PROFILE>(&mut rx, &mut out, g.blocks) {
                if done {
                    break;
                }
                thread::yield_now();
            }
        }
        let wall_ns = wall.elapsed().as_nanos();
        let driver_ns = driver.elapsed().as_nanos();
        let cpu_ns = cpu.elapsed().as_nanos();
        let mut hits = Vec::new();
        let mut drops = Vec::new();
        let mut drained = 0;
        for (id, writer) in writers.into_iter().enumerate() {
            let w = writer.join().unwrap();
            assert_eq!(w.attempts, cycles * 3);
            assert_eq!(w.attempts, w.accepted + w.busy_miss + w.full_miss);
            drained += w.accepted;
            hits.extend(w.hit_ns);
            drops.extend(w.drop_ns);
            print!(
                "writer id={id} cpu_ns={} attempts={} accepted={} triples={} busy_miss={} full_miss={}",
                w.cpu.as_nanos(),
                w.attempts,
                w.accepted,
                w.triples,
                w.busy_miss,
                w.full_miss
            );
            if PROFILE {
                print!(
                    " busy={} full={} mixed_hit={} mixed_miss={} switches={} retries={} rings={}",
                    w.busy,
                    w.full,
                    w.mixed_hit,
                    w.mixed_miss,
                    w.switches,
                    histogram(&w.retries),
                    histogram(&w.hits)
                );
            }
            println!();
        }
        assert_eq!(drained, scans.drained);
        print!(
            "run heap={} drained={drained} cpu_ns={cpu_ns} driver_ns={driver_ns} wall_ns={wall_ns} first_scan_ns={first_scan_ns} idle_ns={idle_ns} idle_sweeps={IDLE_SWEEPS} sweeps={} quiet={}",
            g.heap_bytes::<Observation>(),
            scans.sweeps,
            scans.quiet
        );
        latency("hit", hits);
        latency("drop", drops);
        if PROFILE {
            print!(" sizes={} visible={}", histogram(&scans.sizes), histogram(&scans.visible));
        }
        println!();
    });
}

fn main() {
    let a: Vec<_> = std::env::args().skip(1).collect();
    assert_eq!(a.len(), 8, "probe THREADS CYCLES HEADS DEPTH PROBES live|pause|held arc|static off|on");
    let n = |i: usize| a[i].parse::<usize>().unwrap();
    let g = Geometry {
        blocks: n(2),
        rows_per_block: n(3),
        probes: n(4),
        quantum: 32,
    };
    assert!(matches!(a[5].as_str(), "live" | "pause" | "held") && n(0) > 0 && n(1) > 0);
    match a[7].as_str() {
        "off" => trial::<false>(n(0), n(1), g, &a[5], &a[6]),
        "on" => trial::<true>(n(0), n(1), g, &a[5], &a[6]),
        _ => panic!("expected off or on"),
    }
}
