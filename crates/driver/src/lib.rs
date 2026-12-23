//! Composable OS-thread consumer drivers with pluggable [`WaitStrategy`],
//! synchronous finite-`cut()` flush receipts, graceful `try_seal()` shutdown,
//! and multi-shard parallel consumer management ([`ShardedDriver`]).

use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};
use trace_lease::{Processor, Reader, SpillSized};

/// Pluggable idle-wait policy for consumer driver loops.
pub trait WaitStrategy: Send + 'static {
    fn on_empty<T: SpillSized>(&mut self, reader: &mut Reader<T>, empty_streak: u32);

    /// Returns `true` when `on_empty` for this `empty_streak` performs only a
    /// brief CPU spin rather than yielding, sleeping, or parking.
    ///
    /// Drivers skip [`Processor::on_idle`] while spinning so hot micro-bursts
    /// pay zero idle-hook overhead while parked/sleeping consumers still run
    /// `on_idle()` reliably on idle wakeups.
    #[inline]
    fn is_spinning(&self, _empty_streak: u32) -> bool {
        false
    }
}

/// Fixed sleep on empty (Tracy style; zero producer wake overhead).
#[derive(Clone, Copy, Debug)]
pub struct FixedPoll {
    pub sleep: Duration,
}

impl WaitStrategy for FixedPoll {
    #[inline]
    fn on_empty<T: SpillSized>(&mut self, _reader: &mut Reader<T>, _empty_streak: u32) {
        thread::sleep(self.sleep);
    }
}

/// Spin briefly for micro-bursts, yield, then sleep.
#[derive(Clone, Copy, Debug)]
pub struct AdaptiveBackoff {
    pub spin_iters: u32,
    pub yield_iters: u32,
    pub sleep: Duration,
}

impl Default for AdaptiveBackoff {
    fn default() -> Self {
        Self {
            spin_iters: 32,
            yield_iters: 8,
            sleep: Duration::from_micros(250),
        }
    }
}

impl WaitStrategy for AdaptiveBackoff {
    #[inline]
    fn on_empty<T: SpillSized>(&mut self, _reader: &mut Reader<T>, empty_streak: u32) {
        if empty_streak <= self.spin_iters {
            std::hint::spin_loop();
        } else if empty_streak <= self.spin_iters + self.yield_iters {
            thread::yield_now();
        } else {
            thread::sleep(self.sleep);
        }
    }

    #[inline]
    fn is_spinning(&self, empty_streak: u32) -> bool {
        empty_streak <= self.spin_iters
    }
}

/// Spin briefly, then park race-safely on `reader_parked` futex-backed Condvar
/// for sub-10 µs sparse wakeup latency and ~0% idle CPU.
#[derive(Clone, Copy, Debug)]
pub struct ParkedWake {
    pub spin_iters: u32,
    pub max_park: Duration,
}

impl Default for ParkedWake {
    fn default() -> Self {
        Self {
            spin_iters: 16,
            max_park: Duration::from_millis(5),
        }
    }
}

impl WaitStrategy for ParkedWake {
    #[inline]
    fn on_empty<T: SpillSized>(&mut self, reader: &mut Reader<T>, empty_streak: u32) {
        if empty_streak <= self.spin_iters {
            std::hint::spin_loop();
        } else {
            reader.park_until_data(self.max_park);
        }
    }

    #[inline]
    fn is_spinning(&self, empty_streak: u32) -> bool {
        empty_streak <= self.spin_iters
    }
}

enum ControlMsg {
    Flush(Arc<FlushReply>),
    Shutdown,
}

struct FlushReply {
    done: Mutex<Option<usize>>,
    cv: Condvar,
}

impl FlushReply {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            done: Mutex::new(None),
            cv: Condvar::new(),
        })
    }

    fn complete(&self, drained_in_cut: usize) {
        let mut g = self.done.lock().unwrap();
        *g = Some(drained_in_cut);
        self.cv.notify_one();
    }

    fn wait(&self) -> usize {
        let mut g = self.done.lock().unwrap();
        while g.is_none() {
            g = self.cv.wait(g).unwrap();
        }
        g.unwrap()
    }
}

/// Pending receipt for an in-flight finite [`trace_lease::Cut`] flush barrier.
///
/// Created by [`DriverHandle::begin_flush`] so multiple drivers can overlap
/// their cut and `Processor::on_flush` I/O concurrently before awaiting
/// completion via [`FlushTicket::wait`].
#[must_use = "call wait() to await flush completion"]
pub struct FlushTicket {
    reply: Arc<FlushReply>,
}

impl FlushTicket {
    /// Block until the driver finishes draining its finite `Cut` and running
    /// `Processor::on_flush`, returning the number of rows drained in the cut.
    pub fn wait(self) -> usize {
        self.reply.wait()
    }
}

/// Handle to one dedicated OS consumer thread driving a [`Reader`] into `P`.
pub struct DriverHandle<P> {
    tx: mpsc::Sender<ControlMsg>,
    wake_flag: Arc<AtomicBool>,
    wake_pool_fn: Box<dyn Fn() + Send>,
    join: Option<JoinHandle<P>>,
}

impl<P: Send + 'static> DriverHandle<P> {
    pub fn spawn<T, W>(
        mut reader: Reader<T>,
        mut processor: P,
        mut strategy: W,
        quantum: usize,
    ) -> Self
    where
        T: SpillSized + Send + 'static,
        P: Processor<T> + Send + 'static,
        W: WaitStrategy,
    {
        let (tx, rx) = mpsc::channel::<ControlMsg>();
        let wake_flag = Arc::new(AtomicBool::new(false));
        let wake_flag_bg = wake_flag.clone();
        let pool_for_wake = reader.pool().clone();
        let wake_pool_fn = Box::new(move || {
            pool_for_wake.wake_reader_if_parked();
        });

        let join = thread::spawn(move || {
            let mut empty_streak = 0u32;
            let mut shutdown = false;

            while !shutdown {
                if wake_flag_bg.swap(false, Ordering::AcqRel) {
                    while let Ok(msg) = rx.try_recv() {
                        match msg {
                            ControlMsg::Flush(reply) => {
                                let mut cut = reader.cut();
                                let drained = cut.drain_all(quantum, &mut processor);
                                reply.complete(drained);
                            }
                            ControlMsg::Shutdown => {
                                shutdown = true;
                            }
                        }
                    }
                    if shutdown {
                        break;
                    }
                }

                let got = reader.sweep_active(quantum, false, &mut processor);
                if got > 0 {
                    empty_streak = 0;
                } else {
                    empty_streak = empty_streak.saturating_add(1);
                    if !wake_flag_bg.load(Ordering::Acquire) {
                        let spinning = strategy.is_spinning(empty_streak);
                        strategy.on_empty(&mut reader, empty_streak);
                        if !spinning && !wake_flag_bg.load(Ordering::Acquire) {
                            processor.on_idle();
                        }
                    }
                }
            }

            while !reader.try_seal() {
                reader.sweep_active(quantum, true, &mut processor);
                thread::yield_now();
            }
            loop {
                let got = reader.sweep_active(quantum, true, &mut processor);
                if got == 0 && reader.pool().free_blocks() == reader.pool().allocated_blocks() {
                    break;
                }
                if got == 0 {
                    thread::yield_now();
                }
            }
            processor.on_flush();
            processor
        });

        Self {
            tx,
            wake_flag,
            wake_pool_fn,
            join: Some(join),
        }
    }

    /// Initiate a finite [`trace_lease::Cut`] flush barrier without blocking,
    /// returning a [`FlushTicket`] to await completion later.
    pub fn begin_flush(&self) -> FlushTicket {
        let reply = FlushReply::new();
        let _ = self.tx.send(ControlMsg::Flush(reply.clone()));
        self.wake_flag.store(true, Ordering::Release);
        (self.wake_pool_fn)();
        FlushTicket { reply }
    }

    /// Snapshot and drain a finite [`trace_lease::Cut`] flush barrier, then
    /// flush the processor and return the number of rows drained in the cut.
    pub fn flush(&self) -> usize {
        self.begin_flush().wait()
    }

    /// Seal admission, drain all committed rows, flush the processor, join, and return `P`.
    pub fn shutdown(mut self) -> P {
        let _ = self.tx.send(ControlMsg::Shutdown);
        self.wake_flag.store(true, Ordering::Release);
        (self.wake_pool_fn)();
        self.join.take().unwrap().join().unwrap()
    }
}

/// Manages `K` parallel OS consumer threads for a [`trace_lease::ShardedPool`].
pub struct ShardedDriver<P> {
    drivers: Vec<DriverHandle<P>>,
}

impl<P: Send + 'static> ShardedDriver<P> {
    pub fn spawn<T, W, F>(
        readers: Vec<Reader<T>>,
        mut make_processor: F,
        strategy: W,
        quantum: usize,
    ) -> Self
    where
        T: SpillSized + Send + 'static,
        P: Processor<T> + Send + 'static,
        W: WaitStrategy + Clone,
        F: FnMut(usize) -> P,
    {
        let drivers = readers
            .into_iter()
            .enumerate()
            .map(|(shard_idx, reader)| {
                let proc = make_processor(shard_idx);
                DriverHandle::spawn(reader, proc, strategy.clone(), quantum)
            })
            .collect();
        Self { drivers }
    }

    pub fn shard_count(&self) -> usize {
        self.drivers.len()
    }

    /// Execute a finite `cut()` flush concurrently across every shard and
    /// return total rows drained.
    pub fn flush_all(&self) -> usize {
        let tickets: Vec<FlushTicket> = self.drivers.iter().map(DriverHandle::begin_flush).collect();
        tickets.into_iter().map(FlushTicket::wait).sum()
    }

    /// Gracefully seal, drain, and join all shards, returning every shard's processor `P`.
    pub fn shutdown_all(self) -> Vec<P> {
        self.drivers
            .into_iter()
            .map(DriverHandle::shutdown)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Barrier,
            atomic::{AtomicUsize, Ordering},
        },
        time::Instant,
    };
    use trace_lease::{Config, Cursor, FanOut, ShardedPool, pool};

    #[derive(Clone, Copy, Debug)]
    struct Row;
    impl SpillSized for Row {}

    struct IdleCounter {
        rows: Arc<AtomicUsize>,
        idles: Arc<AtomicUsize>,
    }

    impl Processor<Row> for IdleCounter {
        fn on_batch(&mut self, items: &[Row], _spill_bytes: &[u8]) {
            self.rows.fetch_add(items.len(), Ordering::Release);
        }

        fn on_idle(&mut self) {
            self.idles.fetch_add(1, Ordering::Release);
        }
    }

    #[test]
    fn parked_wake_invokes_on_idle_and_fanout_forwards_it() {
        let (p, r) = pool::<Row>(Config::fixed(4, 16, 0));
        let rows_a = Arc::new(AtomicUsize::new(0));
        let rows_b = Arc::new(AtomicUsize::new(0));
        let idles_a = Arc::new(AtomicUsize::new(0));
        let idles_b = Arc::new(AtomicUsize::new(0));

        let drv = DriverHandle::spawn(
            r,
            FanOut {
                first: IdleCounter {
                    rows: rows_a.clone(),
                    idles: idles_a.clone(),
                },
                second: IdleCounter {
                    rows: rows_b.clone(),
                    idles: idles_b.clone(),
                },
            },
            ParkedWake {
                spin_iters: 8,
                max_park: Duration::from_millis(5),
            },
            16,
        );

        let mut cur = Cursor::default();
        p.emit_blocking(&mut cur, Row, &[]).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        while (rows_a.load(Ordering::Acquire) == 0
            || idles_a.load(Ordering::Acquire) < 2
            || idles_b.load(Ordering::Acquire) < 2)
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(2));
        }

        let _ = drv.shutdown();
        assert_eq!(rows_a.load(Ordering::Acquire), 1);
        assert_eq!(rows_b.load(Ordering::Acquire), 1);
        let a = idles_a.load(Ordering::Acquire);
        let b = idles_b.load(Ordering::Acquire);
        assert!(a >= 2, "expected on_idle to fire under ParkedWake, got {a}");
        assert_eq!(a, b, "FanOut must forward every on_idle to both children");
    }

    struct BarrierFlushProcessor {
        rows: usize,
        barrier: Arc<Barrier>,
        barrier_enabled: Arc<AtomicBool>,
        barrier_passes: Arc<AtomicUsize>,
    }

    impl Processor<Row> for BarrierFlushProcessor {
        fn on_batch(&mut self, items: &[Row], _spill_bytes: &[u8]) {
            self.rows += items.len();
        }

        fn on_flush(&mut self) {
            if self.barrier_enabled.load(Ordering::Acquire) {
                self.barrier.wait();
                self.barrier_passes.fetch_add(1, Ordering::AcqRel);
            }
        }
    }

    #[test]
    fn sharded_flush_all_runs_shard_flushes_in_parallel() {
        let (sharded, readers) = ShardedPool::<Row>::new(2, Config::fixed(4, 16, 0));
        let barrier = Arc::new(Barrier::new(2));
        let barrier_enabled = Arc::new(AtomicBool::new(false));
        let barrier_passes = Arc::new(AtomicUsize::new(0));

        let drv = ShardedDriver::spawn(
            readers,
            |_shard_idx| BarrierFlushProcessor {
                rows: 0,
                barrier: barrier.clone(),
                barrier_enabled: barrier_enabled.clone(),
                barrier_passes: barrier_passes.clone(),
            },
            ParkedWake::default(),
            16,
        );

        let mut c0 = Cursor::default();
        let mut c1 = Cursor::default();
        sharded.shard(0).emit_blocking(&mut c0, Row, &[]).unwrap();
        sharded.shard(1).emit_blocking(&mut c1, Row, &[]).unwrap();

        // A sequential flush_all() would deadlock on Barrier::new(2) because
        // shard 0 would block inside on_flush() before shard 1 was flushed.
        barrier_enabled.store(true, Ordering::Release);
        let _ = drv.flush_all();
        barrier_enabled.store(false, Ordering::Release);

        assert_eq!(barrier_passes.load(Ordering::Acquire), 2);
        let procs = drv.shutdown_all();
        let total_rows: usize = procs.iter().map(|p| p.rows).sum();
        assert_eq!(total_rows, 2);
    }
}
