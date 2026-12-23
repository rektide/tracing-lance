//! End-to-end 16-thread `tracing` -> growable `rtrb` leasing pool ->
//! zero-copy `visit_slices` -> Arrow `RecordBatch` + Metrics fan-out benchmark.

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
use tls_arrow::{
    arrow_proc::{ArrowProcessor, KnownKey},
    event::{Capture, CompactEvent},
    metrics_proc::MetricsProcessor,
    pool::{self, Config, Cursor, FanOut, Processor},
};
use tracing_subscriber::prelude::*;

const THREADS: usize = 16;
const CYCLES: usize = 80_000;
const TOTAL_ROWS: usize = THREADS * CYCLES * 3; // 3,840,000 rows

thread_local! {
    static TIMED: Cell<bool> = const { Cell::new(false) };
    static CURSOR: RefCell<Cursor> = RefCell::default();
}

#[inline]
fn workload_cycle(id: usize, n: usize) {
    let span = tracing::info_span!(parent: None, "request", worker = id as u64, item = n as u64);
    tracing::info!(parent: &span, ok = true, length = 64_u64);
}

struct NoopProc(usize);
impl Processor<CompactEvent> for NoopProc {
    #[inline]
    fn on_slice(&mut self, slice: &[CompactEvent]) {
        self.0 += black_box(slice).len();
    }
}

fn known_keys() -> Vec<KnownKey> {
    vec![
        KnownKey::u64("worker"),
        KnownKey::u64("item"),
        KnownKey::bool("ok"),
        KnownKey::u64("length"),
    ]
}

fn run_case<P: Processor<CompactEvent>>(
    label: &str,
    use_static_dispatch: bool,
    mut proc: P,
    mut finish: impl FnMut(&mut P) -> (usize, usize),
) {
    let cfg = Config::growable(64, 128, 2048);
    let (pool, mut reader) = pool::pool::<CompactEvent>(cfg);
    let pool_tx = pool.clone();

    let capture = Capture::new(false, move |mut row| {
        if TIMED.get() {
            CURSOR.with_borrow_mut(|c| {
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

    let warm = Barrier::new(THREADS + 1);
    let go = Barrier::new(THREADS + 1);
    let finished = AtomicUsize::new(0);

    let (elapsed_s, emit_ns, read_ns, drained) = thread::scope(|s| {
        let writers: Vec<_> = (0..THREADS)
            .map(|id| {
                let (warm, go, finished, dispatch) = (&warm, &go, &finished, &dispatch);
                s.spawn(move || {
                    tracing::dispatcher::with_default(dispatch, || {
                        for n in 0..128 {
                            workload_cycle(id, n);
                        }
                        TIMED.set(true);
                        warm.wait();
                        go.wait();
                        let cpu = ThreadTime::now();
                        for n in 0..CYCLES {
                            workload_cycle(id, n);
                        }
                        let ns = cpu.elapsed().as_nanos();
                        TIMED.set(false);
                        CURSOR.take();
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
            let got = reader.sweep_active(512, done, &mut proc);
            drained += got;
            if got == 0 {
                if done && pool.free_blocks() == pool.allocated_blocks() {
                    break;
                }
                thread::yield_now();
            }
        }
        let (rows_out, batches) = finish(&mut proc);
        let rns = rcpu.elapsed().as_nanos();
        let elapsed = start.elapsed().as_secs_f64();
        let ens: u128 = writers.into_iter().map(|h| h.join().unwrap()).sum();
        assert_eq!(drained, TOTAL_ROWS);
        assert_eq!(rows_out, TOTAL_ROWS);
        black_box(batches);
        (elapsed, ens, rns, drained)
    });

    let m_rows_s = drained as f64 / elapsed_s / 1e6;
    let emit_per = emit_ns as f64 / TOTAL_ROWS as f64;
    let read_per = read_ns as f64 / drained as f64;
    println!(
        "{:<44} | {:>9.2} | {:>11.1} | {:>11.1} | {:>5}",
        label,
        m_rows_s,
        emit_per,
        read_per,
        pool.allocated_blocks()
    );
}

fn main() {
    println!("=== End-to-End 16T `tracing` -> Safe `rtrb` Lease -> Deferred `CallsitePlan` Processors ===");
    println!("  Workload: 16 threads x 80,000 open/event/close triples = 3,840,000 rows (lossless)");
    println!("  Pool:     64->128 growable `boxcar::Vec` x 2048 slots of 64B `CompactEvent`, Arrow batch=4096");
    println!();
    println!(
        "{:<44} | {:>9} | {:>11} | {:>11} | {:>5}",
        "Pipeline", "M rows/s", "Emit ns/row", "Proc ns/row", "Blks"
    );
    println!("{}", "-".repeat(92));

    run_case("1. Drain only (NoopProc, Arc)", false, NoopProc(0), |p| (p.0, 0));

    run_case(
        "2. Metrics only (Plan::Skip, Arc)",
        false,
        MetricsProcessor::new("length", Some("ok")),
        |p| {
            let s = p.snapshot();
            ((s.matched_events + s.skipped_events) as usize, 0)
        },
    );

    run_case(
        "3. Arrow RecordBatch only (4096/batch, Arc)",
        false,
        ArrowProcessor::new(known_keys(), 4096, |batch| {
            black_box(batch);
        }),
        |p| {
            p.flush();
            (p.total_rows(), p.total_batches())
        },
    );

    run_case(
        "4. FanOut: Arrow + Metrics (Arc)",
        false,
        FanOut {
            first: ArrowProcessor::new(known_keys(), 4096, |batch| {
                black_box(batch);
            }),
            second: MetricsProcessor::new("length", Some("ok")),
        },
        |p| {
            p.first.flush();
            (p.first.total_rows(), p.first.total_batches())
        },
    );

    // Static dispatch MUST be last (global default can only be set once per process).
    run_case(
        "5. FanOut: Arrow + Metrics (Static dispatch)",
        true,
        FanOut {
            first: ArrowProcessor::new(known_keys(), 4096, |batch| {
                black_box(batch);
            }),
            second: MetricsProcessor::new("length", Some("ok")),
        },
        |p| {
            p.first.flush();
            (p.first.total_rows(), p.first.total_batches())
        },
    );
}
