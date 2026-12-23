//! 100% safe-Rust improvement over `tls-grants`:
//! 1. Separates `loan` (writer-hot) and `previous` (grant-metadata) onto distinct
//!    128-byte aligned cache lines so reader sweeps never invalidate the writer's
//!    `TryLock` + `rtrb::Producer` cache line.
//! 2. Caches `previous` on `Head<T>` after observing a grant start.
//! 3. Drains rows zero-copy via `ReadChunk::as_slices()` instead of copying into `Vec<T>`.
//! 4. Iterates only leased blocks via an active bitmask (`trailing_zeros()`).
#![forbid(unsafe_code)]

use rtrb::{Consumer, Producer, RingBuffer};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use try_lock::TryLock;

const FREE: u64 = 0;
const ROOT: u64 = 1;
const MAX_GENERATION: u64 = u64::MAX >> 6;
static RUN: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
pub struct Cursor {
    run: u64,
    last: u64,
    left: usize,
}

impl Cursor {
    pub fn block(&self) -> Option<usize> {
        (self.last != 0).then_some((self.last & 63) as usize)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Refusal {
    NoGrant,
    Busy,
    Closed,
    WrongRun,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Admission {
    Granted(usize),
    Continued(usize),
}

struct WriteEnd<T> {
    generation: u64,
    tx: Producer<T>,
}

/// Writer-hot cache line: exclusively owned by the active emitter during steady state.
/// Reader NEVER touches this line unless retiring a full block or performing a recall.
#[repr(align(128))]
struct WriterLine<T> {
    loan: TryLock<WriteEnd<T>>,
}

/// Grant-metadata cache line: written once on grant and once on retire.
#[repr(align(128))]
struct MetaLine {
    previous: AtomicU64,
}

#[repr(align(128))]
struct Directory(AtomicU64);

pub struct Pool<T> {
    free: Directory,
    writers: Box<[WriterLine<T>]>,
    meta: Box<[MetaLine]>,
    run: u64,
    depth: usize,
    all_mask: u64,
    closed: AtomicBool,
}

struct Head<T> {
    rx: Consumer<T>,
    /// Cached `previous` for the currently active grant (0 = inactive).
    cached_prev: u64,
    completed: u64,
    extracted: usize,
    idle_sweeps: u32,
}

pub struct Reader<T> {
    pool: Arc<Pool<T>>,
    heads: Box<[Head<T>]>,
    next: usize,
}

pub fn pool<T>(blocks: usize, depth: usize) -> (Arc<Pool<T>>, Reader<T>) {
    assert!((1..=64).contains(&blocks) && depth > 0);
    let mut writers = Vec::with_capacity(blocks);
    let mut meta = Vec::with_capacity(blocks);
    let mut heads = Vec::with_capacity(blocks);
    for _ in 0..blocks {
        let (tx, rx) = RingBuffer::new(depth);
        writers.push(WriterLine {
            loan: TryLock::new(WriteEnd { generation: 0, tx }),
        });
        meta.push(MetaLine {
            previous: AtomicU64::new(FREE),
        });
        heads.push(Head {
            rx,
            cached_prev: FREE,
            completed: 0,
            extracted: 0,
            idle_sweeps: 0,
        });
    }
    let run = RUN
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("run exhausted")
        + 1;
    let all_mask = u64::MAX >> (64 - blocks);
    let pool = Arc::new(Pool {
        free: Directory(AtomicU64::new(all_mask)),
        writers: writers.into_boxed_slice(),
        meta: meta.into_boxed_slice(),
        run,
        depth,
        all_mask,
        closed: AtomicBool::new(false),
    });
    let reader = Reader {
        pool: pool.clone(),
        heads: heads.into_boxed_slice(),
        next: 0,
    };
    (pool, reader)
}

impl<T> Pool<T> {
    pub fn free_blocks(&self) -> u32 {
        self.free.0.load(Ordering::Acquire).count_ones()
    }

    #[inline]
    fn grant(&self) -> Result<usize, Refusal> {
        let mut bits = self.free.0.load(Ordering::Acquire);
        for _ in 0..64 {
            if bits == 0 {
                return Err(Refusal::NoGrant);
            }
            match self.free.0.compare_exchange_weak(
                bits,
                bits & (bits - 1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(bits.trailing_zeros() as usize),
                Err(new) => bits = new,
            }
        }
        Err(Refusal::Busy)
    }

    #[inline]
    fn release(&self, id: usize) {
        let bit = 1_u64 << id;
        let old = self.free.0.fetch_or(bit, Ordering::Release);
        debug_assert_eq!(old & bit, 0, "double return");
    }

    #[inline]
    pub fn offer(&self, cursor: &mut Cursor, row: T) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Relaxed) {
            return Err((Refusal::Closed, row));
        }
        if cursor.run != 0 && cursor.run != self.run {
            return Err((Refusal::WrongRun, row));
        }
        if cursor.left > 0 {
            let id = (cursor.last & 63) as usize;
            let Some(mut end) = self.writers[id].loan.try_lock() else {
                return Err((Refusal::Busy, row));
            };
            if end.generation == cursor.last >> 6 && self.meta[id].previous.load(Ordering::Acquire) != FREE {
                let pushed = end.tx.push(row);
                debug_assert!(pushed.is_ok());
                cursor.left -= 1;
                return Ok(Admission::Continued(id));
            }
            cursor.left = 0;
        }
        self.offer_grant(cursor, row)
    }

    #[cold]
    fn offer_grant(&self, cursor: &mut Cursor, row: T) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((Refusal::Closed, row));
        }
        let id = match self.grant() {
            Ok(id) => id,
            Err(e) => return Err((e, row)),
        };
        let Some(mut end) = self.writers[id].loan.try_lock() else {
            self.release(id);
            return Err((Refusal::Busy, row));
        };
        debug_assert_eq!(self.meta[id].previous.load(Ordering::Relaxed), FREE);
        end.generation += 1;
        let ticket = (end.generation << 6) | id as u64;
        self.meta[id].previous.store(cursor.last.max(ROOT), Ordering::Release);
        let pushed = end.tx.push(row);
        debug_assert!(pushed.is_ok());
        *cursor = Cursor {
            run: self.run,
            last: ticket,
            left: self.depth - 1,
        };
        Ok(Admission::Granted(id))
    }
}

#[derive(Debug, PartialEq, Eq, Default)]
pub struct Turn {
    pub block: usize,
    pub rows: usize,
    pub waiting_for_prior: bool,
    pub retired: bool,
}

impl<T> Reader<T> {
    /// Visit a specific block zero-copy via `f(first_slice, second_slice)`.
    #[inline]
    pub fn visit_block_slices<F>(&mut self, id: usize, quantum: usize, recall: bool, mut f: F) -> Turn
    where
        F: FnMut(&[T], &[T]),
    {
        let mut turn = Turn {
            block: id,
            rows: 0,
            waiting_for_prior: false,
            retired: false,
        };
        let prev = if self.heads[id].cached_prev != FREE {
            self.heads[id].cached_prev
        } else {
            let p = self.pool.meta[id].previous.load(Ordering::Acquire);
            if p == FREE {
                return turn;
            }
            self.heads[id].cached_prev = p;
            p
        };

        if prev != ROOT {
            let earlier = &self.heads[(prev & 63) as usize];
            let through = earlier.completed + u64::from(earlier.extracted == self.pool.depth);
            if through < prev >> 6 {
                turn.waiting_for_prior = true;
                return turn;
            }
        }

        let head = &mut self.heads[id];
        let take = head.rx.slots().min(quantum);
        if take != 0 {
            let chunk = head.rx.read_chunk(take).expect("sole reader");
            let (s1, s2) = chunk.as_slices();
            f(s1, s2);
            chunk.commit_all();
            head.extracted += take;
            head.idle_sweeps = 0;
            turn.rows = take;
        } else {
            head.idle_sweeps = head.idle_sweeps.saturating_add(1);
        }

        if (head.extracted == self.pool.depth || recall)
            && head.rx.is_empty()
            && let Some(end) = self.pool.writers[id].loan.try_lock()
            && head.rx.is_empty()
        {
            head.completed = end.generation;
            head.extracted = 0;
            head.cached_prev = FREE;
            head.idle_sweeps = 0;
            self.pool.meta[id].previous.store(FREE, Ordering::Release);
            drop(end);
            if head.completed < MAX_GENERATION {
                self.pool.release(id);
            }
            turn.retired = true;
        }
        turn
    }

    /// Round-robin visit of one block (API-compatible with `tls-grants::Reader::visit`).
    #[inline]
    pub fn visit_slices<F>(&mut self, quantum: usize, recall: bool, f: F) -> Turn
    where
        F: FnMut(&[T], &[T]),
    {
        let id = self.next;
        self.next = (id + 1) % self.heads.len();
        self.visit_block_slices(id, quantum, recall, f)
    }

    /// Sweep ONLY currently leased blocks using `trailing_zeros()` on the active bitmask.
    /// Completely free blocks are skipped in ~1 cycle without touching their cache lines.
    pub fn sweep_active<F>(&mut self, quantum: usize, recall: bool, mut f: F) -> usize
    where
        F: FnMut(&[T], &[T]),
    {
        let mut active = self.pool.all_mask & !self.pool.free.0.load(Ordering::Acquire);
        let mut total = 0;
        while active != 0 {
            let id = active.trailing_zeros() as usize;
            active &= active - 1;
            total += self.visit_block_slices(id, quantum, recall, &mut f).rows;
        }
        total
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
    }
}
