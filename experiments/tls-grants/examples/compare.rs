//! Compare short owned tracing rows. The retry arm deliberately applies
//! backpressure to synthetic emitters; it is not a tracing default.
use cpu_time::ThreadTime;
use std::{
    cell::{Cell, RefCell},
    hint::black_box,
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
};
use tls_batch::{Capture, Geometry, Observation, Opaque, Reject};
use tls_grants::{Admission, Cursor, Refusal};
use tracing_subscriber::prelude::*;

const BLOCKS: usize = 64;
const DEPTH: usize = 64;
const QUANTUM: usize = 32;
const THREADS: usize = 16;

#[derive(Default)]
struct Stats {
    cursor: Cursor,
    accepted: usize,
    busy: usize,
    unavailable: usize,
    grants: usize,
    cpu_ns: u128,
}
thread_local! {
    static STATS: RefCell<Stats> = RefCell::default();
    static TIMED: Cell<bool> = const { Cell::new(false) };
}

fn cycle(id: usize, n: usize) {
    let _span = tracing::info_span!(parent: None, "request", worker = id, item = n);
    tracing::info!(parent: &_span, ok = true, length = 64_u64);
}

fn run(trial: usize, mode: &str, held: bool) {
    let cycles = if held { 85 } else { 80_000 };
    let retry = mode == "retry";
    assert!(!held || !retry);
    if mode == "walk" {
        let (tx, mut rx) = tls_batch::pool(Geometry {
            blocks: BLOCKS,
            rows_per_block: DEPTH,
            probes: 4,
            quantum: QUANTUM,
        });
        measure(
            trial,
            mode,
            cycles,
            held,
            move |s, row| match tx.offer(row) {
                Ok(()) => s.accepted += 1,
                Err(Reject::Busy) => s.busy += 1,
                Err(Reject::FullWindow | Reject::FullPass) => s.unavailable += 1,
                Err(e) => panic!("{e:?}"),
            },
            move |out, _| {
                rx.visit(out);
            },
        );
    } else {
        let (tx, mut rx) = tls_grants::pool(BLOCKS, DEPTH);
        measure(
            trial,
            mode,
            cycles,
            held,
            move |s, mut row| loop {
                match tx.offer(&mut s.cursor, row) {
                    Ok(result) => {
                        s.grants += usize::from(matches!(result, Admission::Granted(_)));
                        s.accepted += 1;
                        break;
                    }
                    Err((reason, returned)) => {
                        match reason {
                            Refusal::NoGrant => s.unavailable += 1,
                            Refusal::Busy => s.busy += 1,
                            e => panic!("{e:?}"),
                        }
                        if !retry {
                            break;
                        }
                        row = returned;
                        thread::yield_now();
                    }
                }
            },
            move |out, recall| {
                rx.visit(out, QUANTUM, recall);
            },
        );
    }
}

fn measure(
    trial: usize,
    mode: &str,
    cycles: usize,
    held: bool,
    offer: impl Fn(&mut Stats, Observation) + Send + Sync + 'static,
    mut visit: impl FnMut(&mut Vec<Observation>, bool),
) {
    let capture = Capture::new(Opaque::Omit, move |row| {
        if TIMED.get() {
            STATS.with_borrow_mut(|s| offer(s, row));
        }
    });
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
    let warm = Barrier::new(THREADS + 1);
    let go = Barrier::new(THREADS + 1);
    let stop = Barrier::new(THREADS + 1);
    let finished = AtomicUsize::new(0);
    let mut out = Vec::with_capacity(QUANTUM);
    thread::scope(|scope| {
        let writers: Vec<_> = (0..THREADS)
            .map(|id| {
                scope.spawn({
                    let (warm, go, stop, finished, dispatch) = (&warm, &go, &stop, &finished, &dispatch);
                    move || {
                        tracing::dispatcher::with_default(dispatch, || {
                            for n in 0..128 {
                                cycle(id, n);
                            }
                            TIMED.set(true);
                            warm.wait();
                            go.wait();
                            let cpu = ThreadTime::now();
                            for n in 0..cycles {
                                cycle(id, n);
                            }
                            let elapsed = cpu.elapsed().as_nanos();
                            finished.fetch_add(1, Ordering::Release);
                            if held {
                                stop.wait();
                            }
                            let mut stats = STATS.take();
                            stats.cpu_ns = elapsed;
                            stats
                        })
                    }
                })
            })
            .collect();
        warm.wait();
        let start = Instant::now();
        go.wait();
        if held {
            stop.wait();
        }
        let mut drained = 0;
        let mut sweeps = 0usize;
        loop {
            let done = finished.load(Ordering::Acquire) == THREADS;
            let before = drained;
            sweeps += 1;
            for _ in 0..BLOCKS {
                visit(&mut out, done || sweeps.is_multiple_of(256));
                drained += black_box(out.as_slice()).len();
                out.clear();
            }
            if before == drained {
                // A previously exhausted predecessor can finish retirement
                // at the very end of an empty turn; allow a full further sweep.
                if done {
                    for _ in 0..BLOCKS {
                        visit(&mut out, true);
                        drained += black_box(out.as_slice()).len();
                        out.clear();
                    }
                    if before == drained {
                        break;
                    }
                }
                thread::yield_now();
            }
        }
        let elapsed = start.elapsed().as_secs_f64();
        let mut totals = Stats::default();
        for writer in writers {
            let s = writer.join().unwrap();
            totals.grants += s.grants;
            totals.busy += s.busy;
            totals.unavailable += s.unavailable;
            totals.accepted += s.accepted;
            totals.cpu_ns += s.cpu_ns;
        }
        let attempts = THREADS * cycles * 3;
        assert_eq!(drained, totals.accepted);
        if mode == "retry" {
            assert_eq!(drained, attempts);
        } else {
            assert_eq!(drained + totals.busy + totals.unavailable, attempts);
        }
        println!(
            "{trial},{mode},{held},{attempts},{drained},{},{},{},{},{:.3},{:.1}",
            attempts - drained,
            totals.busy,
            totals.unavailable,
            totals.grants,
            drained as f64 / elapsed / 1e6,
            totals.cpu_ns as f64 / attempts as f64
        );
    });
}

fn main() {
    println!("trial,mode,held,attempts,drained,lost,busy,unavailable,grants,m_rows_s,emit_cpu_ns_per_input");
    for i in 0..4 {
        for j in 0..2 {
            run(i, ["walk", "grant"][(i + j) % 2], true);
        }
        for j in 0..3 {
            run(i, ["walk", "grant", "retry"][(i + j) % 3], false);
        }
    }
}
