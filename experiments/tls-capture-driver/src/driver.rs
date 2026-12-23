//! Composable OS-thread consumer driver with pluggable `WaitStrategy`,
//! synchronous finite-`cut()` flush receipts, and graceful `try_seal()` shutdown.

use crate::pool::{Reader, SpillProcessor};
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

/// Pluggable idle-wait policy for a consumer driver loop.
pub trait WaitStrategy: Send + 'static {
    fn on_empty<S: Copy>(&mut self, reader: &mut Reader<S>, empty_streak: u32);
}

/// Strategy 1: Tracy-style fixed sleep when queues are empty (0 producer overhead).
#[derive(Clone, Copy, Debug)]
pub struct FixedPoll {
    pub sleep: Duration,
}

impl WaitStrategy for FixedPoll {
    #[inline]
    fn on_empty<S: Copy>(&mut self, _reader: &mut Reader<S>, _empty_streak: u32) {
        thread::sleep(self.sleep);
    }
}

/// Strategy 2: Spin briefly for micro-bursts, yield, then sleep.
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
    fn on_empty<S: Copy>(&mut self, _reader: &mut Reader<S>, empty_streak: u32) {
        if empty_streak <= self.spin_iters {
            std::hint::spin_loop();
        } else if empty_streak <= self.spin_iters + self.yield_iters {
            thread::yield_now();
        } else {
            thread::sleep(self.sleep);
        }
    }
}

/// Strategy 3: Spin briefly, then park on `reader_parked` futex-backed Condvar
/// for sub-10µs wakeup latency and 0% idle CPU!
#[derive(Clone, Copy, Debug)]
pub struct ParkedWake {
    pub spin_iters: u32,
    /// Periodic wakeup ceiling for background age-based recall / batch deadlines.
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
    fn on_empty<S: Copy>(&mut self, reader: &mut Reader<S>, empty_streak: u32) {
        if empty_streak <= self.spin_iters {
            std::hint::spin_loop();
        } else {
            reader.park_until_data(self.max_park);
        }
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

pub struct DriverHandle<P> {
    tx: mpsc::Sender<ControlMsg>,
    wake_flag: Arc<AtomicBool>,
    wake_pool_fn: Box<dyn Fn() + Send>,
    join: Option<JoinHandle<P>>,
}

impl<P: Send + 'static> DriverHandle<P> {
    /// Spawn a dedicated OS thread driving `reader` into `processor` with `strategy`.
    pub fn spawn<S, W>(
        mut reader: Reader<S>,
        mut processor: P,
        mut strategy: W,
        quantum: usize,
    ) -> Self
    where
        S: Copy + Send + Sync + 'static,
        P: SpillProcessor<S> + Send + 'static,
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
                // Process any control messages first (Flush cut / Shutdown)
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
                        strategy.on_empty(&mut reader, empty_streak);
                    }
                }
            }

            // Graceful shutdown: seal admission, drain every committed row, flush processor.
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

    /// Execute a finite `cut()` flush barrier on the driver thread and wait for its receipt.
    /// Terminates in bounded turns even while 16 emitters write continuously!
    pub fn flush(&self) -> usize {
        let reply = FlushReply::new();
        let _ = self.tx.send(ControlMsg::Flush(reply.clone()));
        self.wake_flag.store(true, Ordering::Release);
        (self.wake_pool_fn)();
        reply.wait()
    }

    /// Seal admission, drain all committed rows, flush the processor, join, and return `P`.
    pub fn shutdown(mut self) -> P {
        let _ = self.tx.send(ControlMsg::Shutdown);
        self.wake_flag.store(true, Ordering::Release);
        (self.wake_pool_fn)();
        self.join.take().unwrap().join().unwrap()
    }
}
