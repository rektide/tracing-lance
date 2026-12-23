//! Cache-isolated, zero-copy growable leasing service over paired `rtrb` blocks.
//!
//! # Architecture
//! - **Growable block store (`boxcar::Vec`):** Allocates fixed-size `rtrb` block
//!   pairs `(RingBuffer<T>, RingBuffer<u8>)` up to `Config::max_blocks` without
//!   copying or moving existing blocks.
//! - **Cache-line isolation:** `WriterLine` (`TryLock<WriteEnd<T>>`) and
//!   `MetaLine` (`previous: AtomicU64`) sit on distinct 128-byte aligned lines so
//!   reader sweeps never invalidate an active emitter's L1-Modified lock line.
//! - **Per-cursor ordering:** Each non-cloneable [`Cursor`] links every new grant
//!   to its preceding `(generation, block_id)`, preserving strict per-stream FIFO
//!   order across block spills and cross-thread cursor moves.
//! - **Parked-emitter reclamation:** Combines emitter-signaled pressure recall
//!   with reader age-based recall (`idle_recall_sweeps`) to recover quiet partial
//!   blocks without waiting for thread exit.
//! - **Dual delivery contracts:** [`Pool::offer`] returns `Err((Refusal, T))`
//!   intact; [`Pool::try_emit`] provides non-blocking observability shedding, and
//!   [`Pool::emit_blocking`] provides authoritative credit-condvar backpressure.
//! - **Lifecycle primitives:** Race-safe `reader_parked` wakeup (`park_until_data`),
//!   finite [`Cut`] flush barriers under continuous load, and [`Reader::try_seal`]
//!   shutdown fencing.

use rtrb::{Consumer, Producer, RingBuffer};
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use try_lock::TryLock;

const BLOCK_BITS: u32 = 16;
const BLOCK_MASK: u64 = (1 << BLOCK_BITS) - 1;
const MAX_GENERATION: u64 = u64::MAX >> BLOCK_BITS;
const FREE: u64 = 0;
const ROOT: u64 = 1;
const DIR_WORDS: usize = 16;

/// Maximum number of blocks addressable by a single [`Pool`] (`16 * 64 = 1,024`).
pub const MAX_POOL_BLOCKS: usize = DIR_WORDS * 64;

static RUN: AtomicU64 = AtomicU64::new(0);
static SHARD_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_SHARD_SEED: usize = SHARD_SEED.fetch_add(1, Ordering::Relaxed);
}

/// Trait implemented by payloads transported through [`Pool<T>`].
///
/// Return `0` (the default) if `T` does not attach bytes to the paired `rtrb<u8>`
/// spill ring.
pub trait SpillSized {
    #[inline]
    fn spill_bytes(&self) -> usize {
        0
    }
}

/// Zero-copy consumer processor invoked directly on contiguous slices inside
/// leased `rtrb` blocks alongside their lock-step spill bytes.
pub trait Processor<T> {
    fn on_batch(&mut self, items: &[T], spill_bytes: &[u8]);
    #[inline]
    fn on_flush(&mut self) {}
    /// Invoked by consumer drivers when the ring is idle (after yielding,
    /// sleeping, or waking from an idle park) to drive time-based batch flushes
    /// or TTL expiration without hot-path polling.
    #[inline]
    fn on_idle(&mut self) {}
}

impl<T, F: FnMut(&[T], &[u8])> Processor<T> for F {
    #[inline]
    fn on_batch(&mut self, items: &[T], spill_bytes: &[u8]) {
        self(items, spill_bytes);
    }
}

/// Combinator that fans out one cache-hot slice pass to two processors.
pub struct FanOut<A, B> {
    pub first: A,
    pub second: B,
}

impl<T, A: Processor<T>, B: Processor<T>> Processor<T> for FanOut<A, B> {
    #[inline]
    fn on_batch(&mut self, items: &[T], spill_bytes: &[u8]) {
        self.first.on_batch(items, spill_bytes);
        self.second.on_batch(items, spill_bytes);
    }

    #[inline]
    fn on_flush(&mut self) {
        self.first.on_flush();
        self.second.on_flush();
    }

    #[inline]
    fn on_idle(&mut self) {
        self.first.on_idle();
        self.second.on_idle();
    }
}

/// Pool sizing and reclamation policy.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub initial_blocks: usize,
    pub max_blocks: usize,
    pub depth: usize,
    /// Capacity in bytes of the paired `rtrb<u8>` spill ring per block (`0` disables spill).
    pub spill_bytes_per_block: usize,
    /// Remaining free-bit threshold per directory word that triggers emitter pressure.
    pub pressure_watermark: usize,
    /// Consecutive empty sweeps before recalling a quiet partial block (`0` disables age recall).
    pub idle_recall_sweeps: u32,
}

impl Config {
    pub fn fixed(blocks: usize, depth: usize, spill_bytes_per_block: usize) -> Self {
        Self {
            initial_blocks: blocks,
            max_blocks: blocks,
            depth,
            spill_bytes_per_block,
            pressure_watermark: (blocks / 4).max(1),
            idle_recall_sweeps: 32,
        }
    }

    pub fn growable(
        initial_blocks: usize,
        max_blocks: usize,
        depth: usize,
        spill_bytes_per_block: usize,
    ) -> Self {
        Self {
            initial_blocks,
            max_blocks,
            depth,
            spill_bytes_per_block,
            pressure_watermark: (initial_blocks / 4).max(1),
            idle_recall_sweeps: 32,
        }
    }
}

/// Non-cloneable stream cursor. Store in TLS for per-thread ordering or move
/// with an application stream owner to preserve order across threads.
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
    SpillTooLarge,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Admission {
    Granted(usize),
    Continued(usize),
}

struct WriteEnd<T> {
    generation: u64,
    tx: Producer<T>,
    spill_tx: Option<Producer<u8>>,
}

#[repr(align(128))]
struct WriterLine<T> {
    loan: TryLock<WriteEnd<T>>,
}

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
    spill_rx: Option<Consumer<u8>>,
    cached_prev: u64,
    completed: u64,
    extracted: usize,
    owed: usize,
    idle_sweeps: u32,
}

/// Shared multi-producer handle to a leased `rtrb` block pool.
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

    reader_parked: AtomicBool,
    reader_wake_mu: Mutex<()>,
    reader_wake_cv: Condvar,

    credit_waiters: AtomicUsize,
    credit_mu: Mutex<()>,
    credit_cv: Condvar,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ReaderStats {
    pub full_retires: u64,
    pub partial_recalls: u64,
    pub parks: u64,
}

/// Exclusive single-consumer handle owning all `rtrb::Consumer` endpoints.
pub struct Reader<T> {
    pool: Arc<Pool<T>>,
    heads: Vec<Head<T>>,
    spill_scratch: Vec<u8>,
    stats: ReaderStats,
}

/// Create a paired `(Arc<Pool<T>>, Reader<T>)`.
pub fn pool<T: SpillSized>(config: Config) -> (Arc<Pool<T>>, Reader<T>) {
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
        let (spill_tx, spill_rx) = if config.spill_bytes_per_block > 0 {
            let (stx, srx) = RingBuffer::new(config.spill_bytes_per_block);
            (Some(stx), Some(srx))
        } else {
            (None, None)
        };
        let id = blocks.push(Block {
            writer: WriterLine {
                loan: TryLock::new(WriteEnd {
                    generation: 0,
                    tx,
                    spill_tx,
                }),
            },
            meta: MetaLine {
                previous: AtomicU64::new(FREE),
            },
        });
        free.mark_allocated_and_free(id);
        heads.push(Head {
            rx,
            spill_rx,
            cached_prev: FREE,
            completed: 0,
            extracted: 0,
            owed: 0,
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
        reader_parked: AtomicBool::new(false),
        reader_wake_mu: Mutex::new(()),
        reader_wake_cv: Condvar::new(),
        credit_waiters: AtomicUsize::new(0),
        credit_mu: Mutex::new(()),
        credit_cv: Condvar::new(),
    });

    let reader = Reader {
        pool: pool.clone(),
        heads,
        spill_scratch: Vec::with_capacity(4096),
        stats: ReaderStats::default(),
    };

    (pool, reader)
}

#[inline]
fn write_spill_bytes(spill_tx: &mut Option<Producer<u8>>, bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return true;
    }
    let Some(tx) = spill_tx.as_mut() else {
        return false;
    };
    let Ok(chunk) = tx.write_chunk_uninit(bytes.len()) else {
        return false;
    };
    chunk.fill_from_iter(bytes.iter().copied());
    true
}

impl<T: SpillSized> Pool<T> {
    pub fn config(&self) -> Config {
        self.config
    }

    pub fn free_blocks(&self) -> usize {
        self.free.free_count()
    }

    pub fn allocated_blocks(&self) -> usize {
        self.allocated_count.load(Ordering::Acquire)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    pub fn wake_reader_if_parked(&self) {
        if self.reader_parked.load(Ordering::Acquire) {
            self.wake_reader_slow();
        }
    }

    #[cold]
    fn wake_reader_slow(&self) {
        if self
            .reader_parked
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            let _g = self.reader_wake_mu.lock().unwrap();
            self.reader_wake_cv.notify_one();
        }
    }

    fn notify_credit_waiters(&self) {
        if self.credit_waiters.load(Ordering::Acquire) > 0 {
            let _g = self.credit_mu.lock().unwrap();
            self.credit_cv.notify_all();
        }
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
        let (spill_tx, spill_rx) = if self.config.spill_bytes_per_block > 0 {
            let (stx, srx) = RingBuffer::new(self.config.spill_bytes_per_block);
            (Some(stx), Some(srx))
        } else {
            (None, None)
        };
        let id = self.blocks.push(Block {
            writer: WriterLine {
                loan: TryLock::new(WriteEnd {
                    generation: 0,
                    tx,
                    spill_tx,
                }),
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
                    spill_rx,
                    cached_prev: FREE,
                    completed: 0,
                    extracted: 0,
                    owed: 0,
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

    /// Core fallible API returning `(Refusal, row)` intact on failure.
    #[inline]
    pub fn offer(
        &self,
        cursor: &mut Cursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Relaxed) {
            return Err((Refusal::Closed, row));
        }
        if cursor.run != 0 && cursor.run != self.run {
            return Err((Refusal::WrongRun, row));
        }
        debug_assert_eq!(row.spill_bytes(), spill_bytes.len());
        if spill_bytes.len() > self.config.spill_bytes_per_block {
            return Err((Refusal::SpillTooLarge, row));
        }

        if cursor.left > 0 {
            let id = (cursor.last & BLOCK_MASK) as usize;
            let block = &self.blocks[id];
            let Some(mut end) = block.writer.loan.try_lock() else {
                return Err((Refusal::Busy, row));
            };
            if end.generation == cursor.last >> BLOCK_BITS
                && block.meta.previous.load(Ordering::Acquire) != FREE
                && write_spill_bytes(&mut end.spill_tx, spill_bytes)
            {
                let pushed = end.tx.push(row);
                debug_assert!(pushed.is_ok());
                cursor.left -= 1;
                drop(end);
                self.wake_reader_if_parked();
                return Ok(Admission::Continued(id));
            }
            // Either recalled or paired spill ring exhausted -> request a fresh grant.
            cursor.left = 0;
        }

        self.offer_grant(cursor, row, spill_bytes)
    }

    #[cold]
    fn offer_grant(
        &self,
        cursor: &mut Cursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((Refusal::Closed, row));
        }
        let hint_word = ((cursor.last & BLOCK_MASK) as usize) >> 6;
        let Some(id) = self.claim_or_grow(hint_word) else {
            self.wake_reader_if_parked();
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
        let ok_spill = write_spill_bytes(&mut end.spill_tx, spill_bytes);
        debug_assert!(ok_spill);
        let pushed = end.tx.push(row);
        debug_assert!(pushed.is_ok());
        drop(end);
        *cursor = Cursor {
            run: self.run,
            last: ticket,
            left: self.config.depth - 1,
        };
        self.wake_reader_if_parked();
        Ok(Admission::Granted(id))
    }

    /// **Observability contract:** non-blocking; drops on saturation and returns `Refusal`.
    #[inline]
    pub fn try_emit(
        &self,
        cursor: &mut Cursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, Refusal> {
        self.offer(cursor, row, spill_bytes).map_err(|(e, _)| e)
    }

    /// **Authoritative event-sourcing contract:** blocks on credit condvar when at
    /// `max_blocks` capacity and retries the exact same owned `row` until admitted.
    pub fn emit_blocking(
        &self,
        cursor: &mut Cursor,
        mut row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, Refusal> {
        loop {
            match self.offer(cursor, row, spill_bytes) {
                Ok(adm) => return Ok(adm),
                Err((Refusal::Busy, r)) => {
                    row = r;
                    std::thread::yield_now();
                }
                Err((Refusal::NoGrant, r)) => {
                    row = r;
                    self.pressure.store(true, Ordering::Release);
                    self.wake_reader_if_parked();
                    self.credit_waiters.fetch_add(1, Ordering::AcqRel);
                    let guard = self.credit_mu.lock().unwrap();
                    if !self.closed.load(Ordering::Acquire) && self.free.free_count() == 0 {
                        let _ = self
                            .credit_cv
                            .wait_timeout(guard, Duration::from_micros(200))
                            .unwrap();
                    }
                    self.credit_waiters.fetch_sub(1, Ordering::Release);
                }
                Err((e, _)) => return Err(e),
            }
        }
    }
}

impl<T: SpillSized> Reader<T> {
    pub fn stats(&self) -> ReaderStats {
        self.stats
    }

    pub fn pool(&self) -> &Arc<Pool<T>> {
        &self.pool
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

    pub fn has_pending_data(&mut self) -> bool {
        self.adopt_grown_heads();
        let active_words = self.heads.len().div_ceil(64);
        for w in 0..active_words {
            let alloc = self.pool.free.allocated[w].load(Ordering::Acquire);
            let free = self.pool.free.words[w].0.load(Ordering::Acquire);
            let mut leased = alloc & !free;
            while leased != 0 {
                let bit = leased.trailing_zeros() as usize;
                leased &= leased - 1;
                let id = (w << 6) | bit;
                if id < self.heads.len() && self.heads[id].rx.slots() > 0 {
                    return true;
                }
            }
        }
        false
    }

    /// Race-safe park: sets `reader_parked = true`, rechecks all leased blocks, and
    /// sleeps on the futex-backed Condvar only if truly idle (or until `timeout`).
    pub fn park_until_data(&mut self, timeout: Duration) {
        self.adopt_grown_heads();
        let pool = self.pool.clone();
        let guard = pool.reader_wake_mu.lock().unwrap();
        pool.reader_parked.store(true, Ordering::SeqCst);
        if self.has_pending_data() || pool.closed.load(Ordering::Acquire) {
            pool.reader_parked.store(false, Ordering::Release);
            return;
        }
        self.stats.parks += 1;
        let _ = pool.reader_wake_cv.wait_timeout(guard, timeout).unwrap();
        pool.reader_parked.store(false, Ordering::Release);
    }

    #[inline]
    fn drain_slice<P: Processor<T>>(
        head: &mut Head<T>,
        spill_scratch: &mut Vec<u8>,
        take: usize,
        proc: &mut P,
    ) {
        let chunk = head.rx.read_chunk(take).expect("sole reader");
        let (s1, s2) = chunk.as_slices();
        let mut dispatch = |slice: &[T]| {
            if slice.is_empty() {
                return;
            }
            let total_spill: usize = slice.iter().map(SpillSized::spill_bytes).sum();
            if total_spill == 0 {
                proc.on_batch(slice, &[]);
                return;
            }
            let spill_rx = head
                .spill_rx
                .as_mut()
                .expect("spill ring exists when spill_bytes > 0");
            let bchunk = spill_rx
                .read_chunk(total_spill)
                .expect("spill committed before event");
            let (b1, b2) = bchunk.as_slices();
            if b2.is_empty() {
                proc.on_batch(slice, b1);
            } else {
                spill_scratch.clear();
                spill_scratch.extend_from_slice(b1);
                spill_scratch.extend_from_slice(b2);
                proc.on_batch(slice, spill_scratch.as_slice());
            }
            bchunk.commit_all();
        };
        dispatch(s1);
        dispatch(s2);
        chunk.commit_all();
    }

    /// Sweep all leased blocks zero-copy.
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
        let idle_limit = self.pool.config.idle_recall_sweeps;
        let active_words = self.heads.len().div_ceil(64);
        let depth = self.pool.config.depth;
        let mut total = 0;
        let mut retired_any = false;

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
                    Self::drain_slice(head, &mut self.spill_scratch, take, proc);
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
                    if let Some(ref srx) = head.spill_rx {
                        debug_assert!(srx.is_empty(), "spill bytes must stay in lock-step");
                    }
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
                        retired_any = true;
                    }
                }
            }
        }

        if retired_any {
            self.pool.notify_credit_waiters();
        }
        total
    }

    /// Snapshot a finite flush cut across all leased blocks.
    pub fn cut(&mut self) -> Cut<'_, T> {
        self.adopt_grown_heads();
        let mut remaining = 0;
        for head in &mut self.heads {
            head.owed = head.rx.slots();
            remaining += head.owed;
        }
        Cut {
            reader: self,
            remaining,
        }
    }

    /// Close admission and verify all currently leased blocks are fenced.
    pub fn try_seal(&mut self) -> bool {
        self.pool.closed.store(true, Ordering::Release);
        self.pool.notify_credit_waiters();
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

/// Finite flush cut draining at most the snapshotted `owed` rows per block.
pub struct Cut<'a, T: SpillSized> {
    reader: &'a mut Reader<T>,
    remaining: usize,
}

impl<T: SpillSized> Cut<'_, T> {
    pub fn remaining(&self) -> usize {
        self.remaining
    }

    pub fn drain_all<P: Processor<T>>(&mut self, quantum: usize, proc: &mut P) -> usize {
        let mut drained = 0;
        let depth = self.reader.pool.config.depth;
        while self.remaining > 0 {
            let mut progressed = false;
            for id in 0..self.reader.heads.len() {
                if self.reader.heads[id].owed == 0 {
                    continue;
                }
                let prev = if self.reader.heads[id].cached_prev != FREE {
                    self.reader.heads[id].cached_prev
                } else {
                    let p = self.reader.pool.blocks[id]
                        .meta
                        .previous
                        .load(Ordering::Acquire);
                    if p == FREE {
                        self.remaining -= self.reader.heads[id].owed;
                        self.reader.heads[id].owed = 0;
                        continue;
                    }
                    self.reader.heads[id].cached_prev = p;
                    p
                };
                if prev != ROOT {
                    let prior_id = (prev & BLOCK_MASK) as usize;
                    if prior_id < self.reader.heads.len() {
                        let earlier = &self.reader.heads[prior_id];
                        let through = earlier.completed + u64::from(earlier.extracted == depth);
                        if through < prev >> BLOCK_BITS {
                            if earlier.rx.is_empty()
                                && let Some(end) =
                                    self.reader.pool.blocks[prior_id].writer.loan.try_lock()
                                && self.reader.heads[prior_id].rx.is_empty()
                            {
                                let eh = &mut self.reader.heads[prior_id];
                                eh.completed = end.generation;
                                eh.extracted = 0;
                                eh.cached_prev = FREE;
                                eh.idle_sweeps = 0;
                                self.reader.pool.blocks[prior_id]
                                    .meta
                                    .previous
                                    .store(FREE, Ordering::Release);
                                drop(end);
                                self.reader.pool.free.release(prior_id);
                                progressed = true;
                            }
                            continue;
                        }
                    }
                }
                let head = &mut self.reader.heads[id];
                let take = head.owed.min(head.rx.slots()).min(quantum);
                if take != 0 {
                    Reader::drain_slice(head, &mut self.reader.spill_scratch, take, proc);
                    head.extracted += take;
                    head.owed -= take;
                    self.remaining -= take;
                    drained += take;
                    progressed = true;
                }
            }
            if !progressed {
                std::thread::yield_now();
            }
        }
        proc.on_flush();
        drained
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
        if self.pool.credit_waiters.load(Ordering::Acquire) > 0 {
            let _g = self.pool.credit_mu.lock().unwrap();
            self.pool.credit_cv.notify_all();
        }
    }
}

/// Multi-shard pool routing each emitting thread stably to `seed % shards`.
pub struct ShardedPool<T> {
    shards: Box<[Arc<Pool<T>>]>,
}

impl<T: SpillSized> ShardedPool<T> {
    pub fn new(shard_count: usize, per_shard: Config) -> (Arc<Self>, Vec<Reader<T>>) {
        assert!(shard_count >= 1);
        let mut shards = Vec::with_capacity(shard_count);
        let mut readers = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            let (p, r) = pool(per_shard);
            shards.push(p);
            readers.push(r);
        }
        (
            Arc::new(Self {
                shards: shards.into_boxed_slice(),
            }),
            readers,
        )
    }

    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    pub fn shard(&self, idx: usize) -> &Arc<Pool<T>> {
        &self.shards[idx % self.shards.len()]
    }

    /// Stable shard for the current OS thread (preserves per-thread FIFO order).
    #[inline]
    pub fn current_thread_shard(&self) -> &Arc<Pool<T>> {
        let seed = THREAD_SHARD_SEED.with(|s| *s);
        &self.shards[seed % self.shards.len()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct Item(usize, usize);
    impl SpillSized for Item {}

    #[test]
    fn order_and_growth_under_16_threads() {
        const THREADS: usize = 16;
        const PER: usize = 2_000;
        let (p, mut r) = pool::<Item>(Config::growable(4, 24, 16, 0));
        let done = AtomicUsize::new(0);
        let mut expected = [0usize; THREADS];
        let mut seen = 0usize;

        thread::scope(|s| {
            for tid in 0..THREADS {
                let (p, done) = (&p, &done);
                s.spawn(move || {
                    let mut c = Cursor::default();
                    for seq in 0..PER {
                        p.emit_blocking(&mut c, Item(tid, seq), &[]).unwrap();
                    }
                    done.fetch_add(1, Ordering::Release);
                });
            }

            loop {
                let fin = done.load(Ordering::Acquire) == THREADS;
                let got = r.sweep_active(16, fin, &mut |items: &[Item], _: &[u8]| {
                    for &Item(tid, seq) in items {
                        assert_eq!(seq, expected[tid]);
                        expected[tid] += 1;
                        seen += 1;
                    }
                });
                if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                    break;
                }
                if got == 0 {
                    thread::yield_now();
                }
            }
        });

        assert_eq!(seen, THREADS * PER);
        assert_eq!(expected, [PER; THREADS]);
    }
}
