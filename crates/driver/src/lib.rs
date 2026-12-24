#![forbid(unsafe_code)]

//! Composable OS-thread consumer drivers with pluggable [`WaitStrategy`],
//! synchronous finite-`cut()` flush receipts, graceful `try_seal()` shutdown,
//! and multi-shard parallel consumer management ([`ShardedDriver`]).

use std::{
    fmt,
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

/// Error returned when a consumer driver thread cannot complete a flush or
/// shutdown because it already stopped or panicked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverError {
    /// The driver thread already stopped or its control channel closed.
    Stopped,
    /// The driver thread panicked while processing, flushing, or idling.
    Panicked,
}

impl fmt::Display for DriverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped => f.write_str("consumer driver thread has stopped"),
            Self::Panicked => f.write_str("consumer driver thread panicked"),
        }
    }
}

impl std::error::Error for DriverError {}

enum ControlMsg {
    Flush(PendingFlush),
    Shutdown,
}

struct PendingFlush {
    reply: Arc<FlushReply>,
    panicked: Arc<AtomicBool>,
}

impl PendingFlush {
    fn complete(self, drained_in_cut: usize) {
        self.reply.complete(drained_in_cut);
    }

    fn fail(self, err: DriverError) {
        self.reply.fail(err);
    }
}

impl Drop for PendingFlush {
    fn drop(&mut self) {
        // Covers any message left inside `mpsc::Receiver` if it arrives in the
        // window between the final `try_recv` drain and `drop(rx)`.
        let err = if self.panicked.load(Ordering::Acquire) {
            DriverError::Panicked
        } else {
            DriverError::Stopped
        };
        self.reply.fail(err);
    }
}

struct FlushReply {
    done: Mutex<Option<Result<usize, DriverError>>>,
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
        let mut g = self.done.lock().unwrap_or_else(|e| e.into_inner());
        if g.is_none() {
            *g = Some(Ok(drained_in_cut));
        }
        self.cv.notify_all();
    }

    fn fail(&self, err: DriverError) {
        let mut g = self.done.lock().unwrap_or_else(|e| e.into_inner());
        if g.is_none() {
            *g = Some(Err(err));
        }
        self.cv.notify_all();
    }

    fn try_wait(&self) -> Result<usize, DriverError> {
        let mut g = self.done.lock().unwrap_or_else(|e| e.into_inner());
        while g.is_none() {
            g = self.cv.wait(g).unwrap_or_else(|e| e.into_inner());
        }
        g.unwrap()
    }
}

struct ExitGuard {
    rx: mpsc::Receiver<ControlMsg>,
    active_flush: Option<PendingFlush>,
    panicked: Arc<AtomicBool>,
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        let err = if thread::panicking() {
            self.panicked.store(true, Ordering::Release);
            DriverError::Panicked
        } else {
            DriverError::Stopped
        };
        if let Some(active) = self.active_flush.take() {
            active.fail(err);
        }
        while let Ok(msg) = self.rx.try_recv() {
            if let ControlMsg::Flush(pending) = msg {
                pending.fail(err);
            }
        }
        // `self.rx` drops immediately after this body; any late `Flush` arriving
        // concurrently is failed by `PendingFlush::drop` using `self.panicked`.
    }
}

/// Pending receipt for an in-flight finite [`trace_lease::Cut`] flush barrier.
///
/// Created by [`DriverHandle::begin_flush`] so multiple drivers can overlap
/// their cut and `Processor::on_flush` I/O concurrently before awaiting
/// completion via [`FlushTicket::try_wait`] or [`FlushTicket::wait`].
///
/// The `usize` returned on completion counts **only** the rows drained from the
/// lease ring during that `Cut` barrier; rows already swept into `Processor` by
/// the background consumer thread beforehand are not included (so `0` is normal
/// even immediately after emitting events).
#[must_use = "call try_wait() or wait() to await flush completion"]
pub struct FlushTicket {
    reply: Arc<FlushReply>,
}

impl FlushTicket {
    /// Block until the driver finishes draining its finite `Cut` and running
    /// `Processor::on_flush`, returning the number of rows drained in the cut
    /// or [`DriverError`] if the driver stopped or panicked.
    ///
    /// Note that the returned `usize` counts **only rows drained from the lease
    /// ring during this `Cut` barrier**. Because the background consumer thread
    /// continuously sweeps rows into `Processor` in parallel, returning `0` is
    /// normal even immediately after emitting events. Callers needing
    /// cumulative row counts or durable write totals should inspect processor
    /// or sink receipts directly.
    pub fn try_wait(self) -> Result<usize, DriverError> {
        self.reply.try_wait()
    }

    /// Block until the driver finishes draining its finite `Cut` and running
    /// `Processor::on_flush`, returning the number of rows drained in the cut.
    ///
    /// Note that the returned `usize` counts **only rows drained from the lease
    /// ring during this `Cut` barrier**. Because the background consumer thread
    /// continuously sweeps rows into `Processor` in parallel, returning `0` is
    /// normal even immediately after emitting events. Callers needing
    /// cumulative row counts or durable write totals should inspect processor
    /// or sink receipts directly.
    ///
    /// Panics if the driver thread stopped or panicked instead of hanging.
    pub fn wait(self) -> usize {
        self.try_wait()
            .unwrap_or_else(|err| panic!("driver flush failed: {err}"))
    }
}

/// Handle to one dedicated OS consumer thread driving a [`Reader`] into `P`.
pub struct DriverHandle<P> {
    tx: mpsc::Sender<ControlMsg>,
    wake_flag: Arc<AtomicBool>,
    panicked: Arc<AtomicBool>,
    wake_pool_fn: Box<dyn Fn() + Send>,
    close_pool_fn: Box<dyn Fn() + Send>,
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
        let panicked = Arc::new(AtomicBool::new(false));
        let panicked_bg = panicked.clone();
        let pool_for_wake = reader.pool().clone();
        let pool_for_close = reader.pool().clone();
        let wake_pool_fn = Box::new(move || {
            pool_for_wake.wake_reader_if_parked();
        });
        let close_pool_fn = Box::new(move || {
            pool_for_close.close();
        });

        let join = thread::spawn(move || {
            let mut exit_guard = ExitGuard {
                rx,
                active_flush: None,
                panicked: panicked_bg,
            };
            let mut empty_streak = 0u32;
            let mut shutdown = false;

            while !shutdown {
                if wake_flag_bg.swap(false, Ordering::AcqRel) {
                    while let Ok(msg) = exit_guard.rx.try_recv() {
                        match msg {
                            ControlMsg::Flush(pending) => {
                                exit_guard.active_flush = Some(pending);
                                let mut cut = reader.cut();
                                let drained = cut.drain_all(quantum, &mut processor);
                                if let Some(pending) = exit_guard.active_flush.take() {
                                    pending.complete(drained);
                                }
                            }
                            ControlMsg::Shutdown => {
                                shutdown = true;
                                break;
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
            panicked,
            wake_pool_fn,
            close_pool_fn,
            join: Some(join),
        }
    }

    /// Initiate a finite [`trace_lease::Cut`] flush barrier without blocking,
    /// returning a [`FlushTicket`] to await completion later.
    ///
    /// The `usize` yielded by the returned [`FlushTicket`] counts **only rows
    /// drained from the lease ring during this `Cut` barrier**. Because the
    /// background consumer thread continuously sweeps rows into `Processor` in
    /// parallel, `0` is normal even immediately after emitting events; callers
    /// needing cumulative or durable totals should inspect processor/sink
    /// receipts.
    pub fn begin_flush(&self) -> FlushTicket {
        let reply = FlushReply::new();
        let pending = PendingFlush {
            reply: reply.clone(),
            panicked: self.panicked.clone(),
        };
        if self.tx.send(ControlMsg::Flush(pending)).is_err() {
            let err = if self.panicked.load(Ordering::Acquire) {
                DriverError::Panicked
            } else {
                DriverError::Stopped
            };
            reply.fail(err);
            return FlushTicket { reply };
        }
        self.wake_flag.store(true, Ordering::Release);
        (self.wake_pool_fn)();
        FlushTicket { reply }
    }

    /// Snapshot and drain a finite [`trace_lease::Cut`] flush barrier, then
    /// flush the processor and return the number of rows drained in the cut
    /// or [`DriverError`] if the driver stopped or panicked.
    ///
    /// The returned `usize` counts **only rows drained from the lease ring
    /// during this `Cut` barrier**. Because the background consumer thread
    /// continuously sweeps rows into `Processor` in parallel, `0` is normal
    /// even immediately after emitting events; callers needing cumulative or
    /// durable totals should inspect processor/sink receipts.
    pub fn try_flush(&self) -> Result<usize, DriverError> {
        self.begin_flush().try_wait()
    }

    /// Snapshot and drain a finite [`trace_lease::Cut`] flush barrier, then
    /// flush the processor and return the number of rows drained in the cut.
    ///
    /// The returned `usize` counts **only rows drained from the lease ring
    /// during this `Cut` barrier**. Because the background consumer thread
    /// continuously sweeps rows into `Processor` in parallel, `0` is normal
    /// even immediately after emitting events; callers needing cumulative or
    /// durable totals should inspect processor/sink receipts.
    ///
    /// Panics if the driver thread stopped or panicked instead of hanging.
    pub fn flush(&self) -> usize {
        self.try_flush()
            .unwrap_or_else(|err| panic!("driver flush failed: {err}"))
    }

    /// Initiate graceful shutdown without joining: closes the underlying pool's
    /// admission gates (waking any blocked emitters and parked reader) and
    /// signals the consumer thread to seal, drain, flush, and exit.
    pub fn begin_shutdown(&self) {
        (self.close_pool_fn)();
        let _ = self.tx.send(ControlMsg::Shutdown);
        self.wake_flag.store(true, Ordering::Release);
        (self.wake_pool_fn)();
    }

    fn join_only(&mut self) -> Result<P, DriverError> {
        let Some(join) = self.join.take() else {
            return Err(DriverError::Stopped);
        };
        join.join().map_err(|_| DriverError::Panicked)
    }

    /// Seal admission, drain all committed rows, flush the processor, join, and
    /// return `P`, or [`DriverError`] if the driver thread panicked or was
    /// already joined.
    pub fn try_shutdown(mut self) -> Result<P, DriverError> {
        self.begin_shutdown();
        self.join_only()
    }

    /// Seal admission, drain all committed rows, flush the processor, join, and return `P`.
    ///
    /// Panics if the driver thread panicked instead of silently swallowing the failure.
    pub fn shutdown(self) -> P {
        self.try_shutdown()
            .unwrap_or_else(|err| panic!("driver shutdown failed: {err}"))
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
    /// return the total rows drained during those cuts, or the first
    /// [`DriverError`] if any shard stopped or panicked.
    ///
    /// The returned `usize` counts **only rows drained from the lease rings
    /// during this `Cut` barrier**. Because each shard's background consumer
    /// thread continuously sweeps rows into its `Processor` in parallel, `0` is
    /// normal even immediately after emitting events; callers needing
    /// cumulative or durable totals should inspect processor/sink receipts.
    pub fn try_flush_all(&self) -> Result<usize, DriverError> {
        let tickets: Vec<FlushTicket> = self.drivers.iter().map(DriverHandle::begin_flush).collect();
        let mut total = 0usize;
        let mut first_err: Option<DriverError> = None;
        for ticket in tickets {
            match ticket.try_wait() {
                Ok(n) => total += n,
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(total),
        }
    }

    /// Execute a finite `cut()` flush concurrently across every shard and
    /// return the total rows drained during those cuts.
    ///
    /// The returned `usize` counts **only rows drained from the lease rings
    /// during this `Cut` barrier**. Because each shard's background consumer
    /// thread continuously sweeps rows into its `Processor` in parallel, `0` is
    /// normal even immediately after emitting events; callers needing
    /// cumulative or durable totals should inspect processor/sink receipts.
    ///
    /// Panics if any shard driver stopped or panicked instead of hanging.
    pub fn flush_all(&self) -> usize {
        self.try_flush_all()
            .unwrap_or_else(|err| panic!("sharded driver flush_all failed: {err}"))
    }

    /// Gracefully close admission and signal shutdown on **every** shard before
    /// joining any shard thread, returning every shard's processor `P` or the
    /// first [`DriverError`] if any shard panicked.
    pub fn try_shutdown_all(mut self) -> Result<Vec<P>, DriverError> {
        for driver in &self.drivers {
            driver.begin_shutdown();
        }
        let mut processors = Vec::with_capacity(self.drivers.len());
        let mut first_err: Option<DriverError> = None;
        for driver in &mut self.drivers {
            match driver.join_only() {
                Ok(proc) => processors.push(proc),
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(processors),
        }
    }

    /// Gracefully seal, drain, and join all shards, returning every shard's processor `P`.
    ///
    /// Closes every shard's pool before joining the first shard thread.
    pub fn shutdown_all(self) -> Vec<P> {
        self.try_shutdown_all()
            .unwrap_or_else(|err| panic!("sharded driver shutdown_all failed: {err}"))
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

    #[derive(Clone, Copy, Debug)]
    struct TriggerRow {
        panic_now: bool,
    }
    impl SpillSized for TriggerRow {}

    #[derive(Debug, PartialEq, Eq)]
    struct PanickingProcessor {
        panic_on_flush: bool,
    }

    impl Processor<TriggerRow> for PanickingProcessor {
        fn on_batch(&mut self, items: &[TriggerRow], _spill_bytes: &[u8]) {
            if items.iter().any(|r| r.panic_now) {
                panic!("intentional processor batch panic");
            }
        }

        fn on_flush(&mut self) {
            if self.panic_on_flush {
                panic!("intentional processor flush panic");
            }
        }
    }

    #[test]
    fn panicking_processor_fails_pending_and_subsequent_flushes_without_hanging() {
        // 1. Panic triggered during on_batch on a trigger row fails pending and
        //    subsequent try_flush() calls as well as try_shutdown().
        {
            let (p, r) = pool::<TriggerRow>(Config::fixed(4, 16, 0));
            let drv = DriverHandle::spawn(
                r,
                PanickingProcessor {
                    panic_on_flush: false,
                },
                ParkedWake::default(),
                16,
            );

            let mut cur = Cursor::default();
            p.emit_blocking(&mut cur, TriggerRow { panic_now: true }, &[])
                .unwrap();

            let first = drv.try_flush();
            assert!(
                matches!(first, Err(DriverError::Panicked | DriverError::Stopped)),
                "expected pending/concurrent try_flush to fail cleanly, got {first:?}"
            );

            let second = drv.try_flush();
            assert!(
                matches!(second, Err(DriverError::Panicked | DriverError::Stopped)),
                "expected subsequent try_flush after panic to fail cleanly, got {second:?}"
            );

            assert_eq!(drv.try_shutdown(), Err(DriverError::Panicked));
            assert!(p.is_aborted());
            assert!(!p.is_sealed());
        }

        // 2. Panic inside Processor::on_flush during an active Flush fails the
        //    in-flight ticket with DriverError::Panicked directly.
        {
            let (p, r) = pool::<TriggerRow>(Config::fixed(4, 16, 0));
            let drv = DriverHandle::spawn(
                r,
                PanickingProcessor {
                    panic_on_flush: true,
                },
                ParkedWake::default(),
                16,
            );

            let mut cur = Cursor::default();
            p.emit_blocking(&mut cur, TriggerRow { panic_now: false }, &[])
                .unwrap();

            assert_eq!(drv.try_flush(), Err(DriverError::Panicked));
            assert!(matches!(
                drv.try_flush(),
                Err(DriverError::Panicked | DriverError::Stopped)
            ));
            assert_eq!(drv.try_shutdown(), Err(DriverError::Panicked));
        }
    }

    struct WaitForPeerCloseProcessor {
        peer_pool: Option<Arc<trace_lease::Pool<Row>>>,
        observed_peer_closed: Arc<AtomicBool>,
    }

    impl Processor<Row> for WaitForPeerCloseProcessor {
        fn on_batch(&mut self, _items: &[Row], _spill_bytes: &[u8]) {}

        fn on_flush(&mut self) {
            if let Some(peer) = &self.peer_pool {
                let deadline = Instant::now() + Duration::from_secs(2);
                while !peer.is_closed() && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(1));
                }
                self.observed_peer_closed
                    .store(peer.is_closed(), Ordering::Release);
            }
        }
    }

    #[test]
    fn sharded_shutdown_closes_all_pools_before_joining_first_shard() {
        let (sharded, readers) = ShardedPool::<Row>::new(2, Config::fixed(4, 16, 0));
        let shard1_pool = sharded.shard(1).clone();
        let observed_peer_closed = Arc::new(AtomicBool::new(false));

        let drv = ShardedDriver::spawn(
            readers,
            |shard_idx| WaitForPeerCloseProcessor {
                peer_pool: (shard_idx == 0).then(|| shard1_pool.clone()),
                observed_peer_closed: observed_peer_closed.clone(),
            },
            ParkedWake::default(),
            16,
        );

        let procs = drv.try_shutdown_all().expect("sharded shutdown succeeds");
        assert_eq!(procs.len(), 2);
        assert!(
            observed_peer_closed.load(Ordering::Acquire),
            "shard 0 must observe shard 1's pool closed during shutdown before shard 0 is joined"
        );
        assert!(sharded.shard(0).is_sealed());
        assert!(sharded.shard(1).is_sealed());
    }
}
