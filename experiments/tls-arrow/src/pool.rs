//! 100% safe-Rust growable leasing service over `rtrb` blocks backed by `boxcar::Vec`.
//!
//! Combines the winning findings from `tls-grants` and `tls-lease`:
//! - Cache-line separation between `WriterLine` (`TryLock<WriteEnd<T>>`) and
//!   `MetaLine` (`previous: AtomicU64`), plus reader-cached `previous` on `Head<T>`.
//! - Zero-copy, address-stable dynamic growth up to `max_blocks` via `boxcar::Vec`.
//! - Sharded `AtomicU64` free directory (`DIR_WORDS * 64` = up to 1,024 blocks)
//!   with O(active) bitmask skipping via `trailing_zeros()`.
//! - Emitter-signaled pressure recall + reader age-based recall for quiet partial blocks.
//! - Zero-copy `visit_slices` / `Processor<T>` consumer interface over `ReadChunk::as_slices()`.

use rtrb::{Consumer, Producer, RingBuffer};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use try_lock::TryLock;

const BLOCK_BITS: u32 = 16;
const BLOCK_MASK: u64 = (1 << BLOCK_BITS) - 1;
const MAX_GENERATION: u64 = u64::MAX >> BLOCK_BITS;
const FREE: u64 = 0;
const ROOT: u64 = 1;
const DIR_WORDS: usize = 16;
pub const MAX_POOL_BLOCKS: usize = DIR_WORDS * 64;

static RUN: AtomicU64 = AtomicU64::new(0);

/// Consumer-side processor invoked directly on contiguous slices inside `rtrb`
/// blocks without copying rows into an intermediate `Vec<T>`.
pub trait Processor<T> {
    fn on_slice(&mut self, slice: &[T]);
}

impl<T, F: FnMut(&[T])> Processor<T> for F {
    #[inline]
    fn on_slice(&mut self, slice: &[T]) {
        self(slice);
    }
}

/// Fan-out combinator: runs two processors over the same cache-hot slice in one pass.
pub struct FanOut<A, B> {
    pub first: A,
    pub second: B,
}

impl<T, A: Processor<T>, B: Processor<T>> Processor<T> for FanOut<A, B> {
    #[inline]
    fn on_slice(&mut self, slice: &[T]) {
        self.first.on_slice(slice);
        self.second.on_slice(slice);
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub initial_blocks: usize,
    pub max_blocks: usize,
    pub depth: usize,
    /// Free-bit watermark per directory word below which emitters signal `pressure`.
    pub pressure_watermark: usize,
    /// Consecutive empty sweeps on a leased block before age-based recall.
    pub idle_recall_sweeps: u32,
}

impl Config {
    pub fn fixed(blocks: usize, depth: usize) -> Self {
        Self {
            initial_blocks: blocks,
            max_blocks: blocks,
            depth,
            pressure_watermark: (blocks / 4).max(1),
            idle_recall_sweeps: 32,
        }
    }

    pub fn growable(initial_blocks: usize, max_blocks: usize, depth: usize) -> Self {
        Self {
            initial_blocks,
            max_blocks,
            depth,
            pressure_watermark: (initial_blocks / 4).max(1),
            idle_recall_sweeps: 32,
        }
    }
}

/// Moveable per-stream cursor (store in TLS or move with a stream owner).
#[derive(Default)]
pub struct Cursor {
    run: u64,
    last: u64,
    left: usize,
}

impl Cursor {
    pub fn block(&self) -> Option<usize> {
        (self.last != 0).then_some((self.last & BLOCK_MASK) as usize)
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

/// Writer-hot cache line: exclusively accessed by the leased emitter in steady state.
#[repr(align(128))]
struct WriterLine<T> {
    loan: TryLock<WriteEnd<T>>,
}

/// Grant-metadata cache line: separated from `WriterLine` so reader grant discovery
/// never invalidates the emitter's `TryLock` + `Producer` line.
#[repr(align(128))]
struct MetaLine {
    previous: AtomicU64,
}

struct Block<T> {
    writer: WriterLine<T>,
    meta: MetaLine,
}

#[repr(align(128))]
struct DirWord(AtomicU64);

struct FreeDirectory {
    words: [DirWord; DIR_WORDS],
    allocated: [AtomicU64; DIR_WORDS],
}

impl FreeDirectory {
    fn new() -> Self {
        Self {
            words: std::array::from_fn(|_| DirWord(AtomicU64::new(0))),
            allocated: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    fn mark_allocated_and_free(&self, id: usize) {
        let w = id >> 6;
        let bit = 1_u64 << (id & 63);
        self.allocated[w].fetch_or(bit, Ordering::Release);
        self.words[w].0.fetch_or(bit, Ordering::Release);
    }

    fn mark_allocated_leased(&self, id: usize) {
        let w = id >> 6;
        let bit = 1_u64 << (id & 63);
        self.allocated[w].fetch_or(bit, Ordering::Release);
    }

    #[inline]
    fn try_claim(&self, start_word: usize, active_words: usize) -> Option<(usize, u32)> {
        let count = active_words.min(DIR_WORDS);
        for offset in 0..count {
            let w = (start_word + offset) % count;
            let mut bits = self.words[w].0.load(Ordering::Acquire);
            while bits != 0 {
                let next = bits & (bits - 1);
                match self.words[w].0.compare_exchange_weak(
                    bits,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Some(((w << 6) | bits.trailing_zeros() as usize, next.count_ones()));
                    }
                    Err(new) => bits = new,
                }
            }
        }
        None
    }

    #[inline]
    fn release(&self, id: usize) {
        let w = id >> 6;
        let bit = 1_u64 << (id & 63);
        let old = self.words[w].0.fetch_or(bit, Ordering::Release);
        debug_assert_eq!(old & bit, 0, "double return of block {id}");
    }

    fn free_count(&self) -> usize {
        let mut sum = 0;
        for w in &self.words {
            sum += w.0.load(Ordering::Acquire).count_ones() as usize;
        }
        sum
    }
}

struct Head<T> {
    rx: Consumer<T>,
    cached_prev: u64,
    completed: u64,
    extracted: usize,
    idle_sweeps: u32,
}

pub struct Pool<T> {
    config: Config,
    run: u64,
    free: FreeDirectory,
    blocks: boxcar::Vec<Block<T>>,
    allocated_count: AtomicUsize,
    grow_lock: Mutex<()>,
    pending_heads: Mutex<Vec<(usize, Head<T>)>>,
    pressure: AtomicBool,
    closed: AtomicBool,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ReaderStats {
    pub full_retires: u64,
    pub partial_recalls: u64,
    pub pressure_sweeps: u64,
}

pub struct Reader<T> {
    pool: Arc<Pool<T>>,
    heads: Vec<Head<T>>,
    stats: ReaderStats,
}

pub fn pool<T>(config: Config) -> (Arc<Pool<T>>, Reader<T>) {
    assert!(config.initial_blocks >= 1 && config.initial_blocks <= config.max_blocks);
    assert!(config.max_blocks <= MAX_POOL_BLOCKS && config.depth > 0);

    let run = RUN
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("run exhausted")
        + 1;

    let blocks = boxcar::Vec::with_capacity(config.initial_blocks);
    let free = FreeDirectory::new();
    let mut heads = Vec::with_capacity(config.max_blocks);

    for _ in 0..config.initial_blocks {
        let (tx, rx) = RingBuffer::new(config.depth);
        let id = blocks.push(Block {
            writer: WriterLine {
                loan: TryLock::new(WriteEnd { generation: 0, tx }),
            },
            meta: MetaLine {
                previous: AtomicU64::new(FREE),
            },
        });
        free.mark_allocated_and_free(id);
        heads.push(Head {
            rx,
            cached_prev: FREE,
            completed: 0,
            extracted: 0,
            idle_sweeps: 0,
        });
    }

    let pool = Arc::new(Pool {
        config,
        run,
        free,
        blocks,
        allocated_count: AtomicUsize::new(config.initial_blocks),
        grow_lock: Mutex::new(()),
        pending_heads: Mutex::new(Vec::new()),
        pressure: AtomicBool::new(false),
        closed: AtomicBool::new(false),
    });

    let reader = Reader {
        pool: pool.clone(),
        heads,
        stats: ReaderStats::default(),
    };

    (pool, reader)
}

impl<T> Pool<T> {
    pub fn free_blocks(&self) -> usize {
        self.free.free_count()
    }

    pub fn allocated_blocks(&self) -> usize {
        self.allocated_count.load(Ordering::Acquire)
    }

    #[cold]
    fn try_grow_one(&self) -> Option<usize> {
        if self.allocated_count.load(Ordering::Acquire) >= self.config.max_blocks {
            return None;
        }
        let _guard = self.grow_lock.lock().ok()?;
        let current = self.allocated_count.load(Ordering::Relaxed);
        if current >= self.config.max_blocks {
            return None;
        }
        let (tx, rx) = RingBuffer::new(self.config.depth);
        let id = self.blocks.push(Block {
            writer: WriterLine {
                loan: TryLock::new(WriteEnd { generation: 0, tx }),
            },
            meta: MetaLine {
                previous: AtomicU64::new(FREE),
            },
        });
        debug_assert_eq!(id, current);
        {
            let mut pending = self.pending_heads.lock().unwrap();
            pending.push((
                id,
                Head {
                    rx,
                    cached_prev: FREE,
                    completed: 0,
                    extracted: 0,
                    idle_sweeps: 0,
                },
            ));
        }
        self.free.mark_allocated_leased(id);
        self.allocated_count.store(id + 1, Ordering::Release);
        Some(id)
    }

    fn claim_or_grow(&self, hint_word: usize) -> Option<usize> {
        let active_words = self.allocated_count.load(Ordering::Acquire).div_ceil(64).max(1);
        if let Some((id, rem_in_word)) = self.free.try_claim(hint_word, active_words) {
            if self.config.pressure_watermark > 0
                && (rem_in_word as usize) <= self.config.pressure_watermark
            {
                self.pressure.store(true, Ordering::Release);
            }
            return Some(id);
        }
        if self.config.pressure_watermark > 0 {
            self.pressure.store(true, Ordering::Release);
        }
        self.try_grow_one()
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
            let id = (cursor.last & BLOCK_MASK) as usize;
            let block = &self.blocks[id];
            let Some(mut end) = block.writer.loan.try_lock() else {
                return Err((Refusal::Busy, row));
            };
            if end.generation == cursor.last >> BLOCK_BITS
                && block.meta.previous.load(Ordering::Acquire) != FREE
            {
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
        let hint_word = ((cursor.last & BLOCK_MASK) as usize) >> 6;
        let Some(id) = self.claim_or_grow(hint_word) else {
            return Err((Refusal::NoGrant, row));
        };
        let block = &self.blocks[id];
        let Some(mut end) = block.writer.loan.try_lock() else {
            self.free.release(id);
            return Err((Refusal::Busy, row));
        };
        debug_assert_eq!(block.meta.previous.load(Ordering::Relaxed), FREE);
        end.generation += 1;
        let ticket = (end.generation << BLOCK_BITS) | id as u64;
        block
            .meta
            .previous
            .store(cursor.last.max(ROOT), Ordering::Release);
        let pushed = end.tx.push(row);
        debug_assert!(pushed.is_ok());
        *cursor = Cursor {
            run: self.run,
            last: ticket,
            left: self.config.depth - 1,
        };
        Ok(Admission::Granted(id))
    }
}

impl<T> Reader<T> {
    pub fn stats(&self) -> ReaderStats {
        self.stats
    }

    #[inline]
    fn adopt_grown_heads(&mut self) {
        if self.pool.allocated_count.load(Ordering::Acquire) > self.heads.len() {
            self.adopt_grown_heads_slow();
        }
    }

    #[cold]
    fn adopt_grown_heads_slow(&mut self) {
        let mut pending = self.pool.pending_heads.lock().unwrap();
        if pending.is_empty() {
            return;
        }
        pending.sort_unstable_by_key(|(id, _)| *id);
        for (id, head) in pending.drain(..) {
            debug_assert_eq!(id, self.heads.len());
            self.heads.push(head);
        }
    }

    /// Sweep all currently leased blocks zero-copy, invoking `proc.on_slice(...)`
    /// on contiguous slices straight inside each `rtrb` block.
    pub fn sweep_active<P: Processor<T>>(
        &mut self,
        quantum: usize,
        force_recall: bool,
        proc: &mut P,
    ) -> usize {
        self.adopt_grown_heads();

        let pressure_flag = self.pool.pressure.swap(false, Ordering::AcqRel);
        let pressure = pressure_flag
            || (self.pool.config.pressure_watermark > 0
                && self.pool.free_blocks() <= self.pool.config.pressure_watermark);
        if pressure {
            self.stats.pressure_sweeps += 1;
        }
        let idle_limit = self.pool.config.idle_recall_sweeps;
        let active_words = self.heads.len().div_ceil(64);
        let depth = self.pool.config.depth;
        let mut total = 0;

        for w in 0..active_words {
            let alloc = self.pool.free.allocated[w].load(Ordering::Acquire);
            let free = self.pool.free.words[w].0.load(Ordering::Acquire);
            let mut leased = alloc & !free;

            while leased != 0 {
                let bit = leased.trailing_zeros() as usize;
                leased &= leased - 1;
                let id = (w << 6) | bit;
                if id >= self.heads.len() {
                    continue;
                }

                let prev = if self.heads[id].cached_prev != FREE {
                    self.heads[id].cached_prev
                } else {
                    let p = self.pool.blocks[id].meta.previous.load(Ordering::Acquire);
                    if p == FREE {
                        continue;
                    }
                    self.heads[id].cached_prev = p;
                    p
                };

                if prev != ROOT {
                    let prior_id = (prev & BLOCK_MASK) as usize;
                    if prior_id >= self.heads.len() {
                        continue;
                    }
                    let earlier = &self.heads[prior_id];
                    let through = earlier.completed + u64::from(earlier.extracted == depth);
                    if through < prev >> BLOCK_BITS {
                        continue;
                    }
                }

                let head = &mut self.heads[id];
                let take = head.rx.slots().min(quantum);
                if take != 0 {
                    let chunk = head.rx.read_chunk(take).expect("sole reader");
                    let (s1, s2) = chunk.as_slices();
                    if !s1.is_empty() {
                        proc.on_slice(s1);
                    }
                    if !s2.is_empty() {
                        proc.on_slice(s2);
                    }
                    chunk.commit_all();
                    head.extracted += take;
                    head.idle_sweeps = 0;
                    total += take;
                } else {
                    head.idle_sweeps = head.idle_sweeps.saturating_add(1);
                }

                let is_full = head.extracted == depth;
                let want_recall = force_recall
                    || (pressure && head.idle_sweeps >= 1)
                    || (idle_limit > 0 && head.idle_sweeps >= idle_limit);

                if (is_full || want_recall)
                    && head.rx.is_empty()
                    && let Some(end) = self.pool.blocks[id].writer.loan.try_lock()
                    && head.rx.is_empty()
                {
                    head.completed = end.generation;
                    head.extracted = 0;
                    head.cached_prev = FREE;
                    head.idle_sweeps = 0;
                    self.pool.blocks[id]
                        .meta
                        .previous
                        .store(FREE, Ordering::Release);
                    drop(end);
                    if is_full {
                        self.stats.full_retires += 1;
                    } else {
                        self.stats.partial_recalls += 1;
                    }
                    if head.completed < MAX_GENERATION {
                        self.pool.free.release(id);
                    }
                }
            }
        }

        total
    }

    /// Close admission and verify all currently leased blocks are fenced.
    /// Returns `true` once no in-flight writer can still push new rows.
    pub fn try_seal(&mut self) -> bool {
        self.pool.closed.store(true, Ordering::Release);
        self.adopt_grown_heads();
        let active_words = self.heads.len().div_ceil(64);
        let mut all_fenced = true;
        for w in 0..active_words {
            let alloc = self.pool.free.allocated[w].load(Ordering::Acquire);
            let free = self.pool.free.words[w].0.load(Ordering::Acquire);
            let mut leased = alloc & !free;
            while leased != 0 {
                let bit = leased.trailing_zeros() as usize;
                leased &= leased - 1;
                let id = (w << 6) | bit;
                if id < self.heads.len() && self.pool.blocks[id].writer.loan.try_lock().is_none() {
                    all_fenced = false;
                }
            }
        }
        all_fenced
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
    }
}
