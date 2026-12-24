#![forbid(unsafe_code)]

//! Cache-isolated, zero-copy growable leasing service over paired `rtrb` blocks.
//!
//! # Architecture
//! - **Growable block store (`boxcar::Vec`):** Allocates fixed-size `rtrb` block
//!   pairs `(RingBuffer<T>, RingBuffer<u8>)` up to `Config::max_blocks` (or
//!   unbounded segmented growth via [`Config::with_uncapped_blocks`]) without
//!   copying or moving existing blocks.
//! - **Segmented free directory (`boxcar::Vec<DirSegment>`):** Allocates
//!   1,024-block bitmap segments on demand, reusing free blocks across existing
//!   segments before growing.
//! - **Cache-line isolation:** `WriterLine` (`TryLock<WriteEnd<T>>`) and
//!   `MetaLine` (`previous`, `finalized_gen`) sit on distinct 128-byte aligned lines so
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
//!   predecessor-closed deadlock-free [`Cut`] flush barriers under continuous load,
//!   and striped admission-gated [`Pool::close`] / [`Reader::try_seal`] shutdown
//!   fencing.

pub mod tap;
pub use tap::{
    NonBlockingTap, OwnedBatch, TapEvent, TapHandle, TapLease, TapReceiver, TapStats,
    TapStatsSnapshot, non_blocking_tap,
};

use rtrb::{Consumer, Producer, RingBuffer};
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use try_lock::TryLock;

const BLOCK_BITS: u32 = 24;
const BLOCK_MASK: u64 = (1 << BLOCK_BITS) - 1;
const MAX_GENERATION: u64 = u64::MAX >> BLOCK_BITS;
const FREE: u64 = 0;
const ROOT: u64 = 1;
const DIR_WORDS_PER_SEGMENT: usize = 16;
const BLOCKS_PER_SEGMENT: usize = DIR_WORDS_PER_SEGMENT * 64;

const GATE_STRIPES: usize = 32;
const CLOSED_BIT: usize = 1usize << (usize::BITS - 1);
const ACTIVE_MASK: usize = CLOSED_BIT - 1;

/// Maximum number of blocks addressable by a single [`Pool`] (`2^24 - 1 = 16,777,215`).
pub const MAX_POOL_BLOCKS: usize = (1 << BLOCK_BITS) - 1;

/// Sentinel value for [`Config::max_blocks`] enabling unbounded segmented growth
/// up to [`MAX_POOL_BLOCKS`].
pub const UNBOUNDED_BLOCKS: usize = usize::MAX;

/// Capacity limit mode derived from [`Config::max_blocks`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapacityLimit {
    /// Bounded pool capacity (default): enforces `max_blocks` with `Refusal::NoGrant`
    /// on `try_emit` and credit-condvar backpressure on `emit_blocking`.
    Capped(usize),
    /// Uncapped segmented growth: allocates 1,024-block directory segments on demand
    /// up to [`MAX_POOL_BLOCKS`].
    Uncapped,
}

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

    /// Enable uncapped segmented growth (`max_blocks = UNBOUNDED_BLOCKS`).
    pub const fn with_uncapped_blocks(mut self) -> Self {
        self.max_blocks = UNBOUNDED_BLOCKS;
        self
    }

    /// Inspect whether this configuration uses a finite cap or uncapped growth.
    pub const fn capacity_limit(&self) -> CapacityLimit {
        if self.max_blocks == UNBOUNDED_BLOCKS {
            CapacityLimit::Uncapped
        } else {
            CapacityLimit::Capped(self.max_blocks)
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
    finalized_gen: AtomicU64,
}

struct Block<T> {
    writer: WriterLine<T>,
    meta: MetaLine,
}

#[repr(align(128))]
struct DirWord(AtomicU64);

#[repr(align(128))]
struct GateStripe(AtomicUsize);

#[repr(align(128))]
struct ShutdownFlags {
    closed: AtomicBool,
    sealed: AtomicBool,
    aborted: AtomicBool,
}

struct RolloverGateGuard<'a> {
    stripe: &'a GateStripe,
}

impl Drop for RolloverGateGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.stripe.0.fetch_sub(1, Ordering::Release);
    }
}

struct DirSegment {
    words: [DirWord; DIR_WORDS_PER_SEGMENT],
    allocated: [AtomicU64; DIR_WORDS_PER_SEGMENT],
}

impl DirSegment {
    fn new() -> Self {
        Self {
            words: std::array::from_fn(|_| DirWord(AtomicU64::new(0))),
            allocated: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

struct FreeDirectory {
    segments: boxcar::Vec<DirSegment>,
    segment_count: AtomicUsize,
}

impl FreeDirectory {
    fn new() -> Self {
        Self {
            segments: boxcar::Vec::new(),
            segment_count: AtomicUsize::new(0),
        }
    }

    /// Must only be called during pool initialization or while holding `Pool::grow_lock`.
    fn ensure_segment_for(&self, id: usize) {
        let seg_idx = id / BLOCKS_PER_SEGMENT;
        while self.segment_count.load(Ordering::Acquire) <= seg_idx {
            let pushed_idx = self.segments.push(DirSegment::new());
            self.segment_count.store(pushed_idx + 1, Ordering::Release);
        }
    }

    fn mark_allocated_and_free(&self, id: usize) {
        self.ensure_segment_for(id);
        let seg = &self.segments[id / BLOCKS_PER_SEGMENT];
        let local_w = (id >> 6) % DIR_WORDS_PER_SEGMENT;
        let bit = 1_u64 << (id & 63);
        seg.allocated[local_w].fetch_or(bit, Ordering::Release);
        seg.words[local_w].0.fetch_or(bit, Ordering::Release);
    }

    fn mark_allocated_leased(&self, id: usize) {
        self.ensure_segment_for(id);
        let seg = &self.segments[id / BLOCKS_PER_SEGMENT];
        let local_w = (id >> 6) % DIR_WORDS_PER_SEGMENT;
        let bit = 1_u64 << (id & 63);
        seg.allocated[local_w].fetch_or(bit, Ordering::Release);
    }

    #[inline]
    fn try_claim(&self, start_word: usize, active_words: usize) -> Option<(usize, u32)> {
        let segs = self.segment_count.load(Ordering::Acquire);
        let count = active_words.min(segs * DIR_WORDS_PER_SEGMENT);
        if count == 0 {
            return None;
        }
        let start = start_word % count;
        for offset in 0..count {
            let w = (start + offset) % count;
            let seg = &self.segments[w / DIR_WORDS_PER_SEGMENT];
            let word = &seg.words[w % DIR_WORDS_PER_SEGMENT].0;
            let mut bits = word.load(Ordering::Acquire);
            while bits != 0 {
                let next = bits & (bits - 1);
                match word.compare_exchange_weak(bits, next, Ordering::AcqRel, Ordering::Acquire) {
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
        let seg = &self.segments[id / BLOCKS_PER_SEGMENT];
        let local_w = (id >> 6) % DIR_WORDS_PER_SEGMENT;
        let bit = 1_u64 << (id & 63);
        let old = seg.words[local_w].0.fetch_or(bit, Ordering::Release);
        debug_assert_eq!(old & bit, 0, "double return of block {id}");
    }

    #[inline]
    fn leased_mask(&self, global_word: usize) -> u64 {
        let seg_idx = global_word / DIR_WORDS_PER_SEGMENT;
        if seg_idx >= self.segment_count.load(Ordering::Acquire) {
            return 0;
        }
        let seg = &self.segments[seg_idx];
        let local_w = global_word % DIR_WORDS_PER_SEGMENT;
        let alloc = seg.allocated[local_w].load(Ordering::Acquire);
        let free = seg.words[local_w].0.load(Ordering::Acquire);
        alloc & !free
    }

    fn free_count(&self) -> usize {
        let segs = self.segment_count.load(Ordering::Acquire);
        let mut sum = 0;
        for s in 0..segs {
            let seg = &self.segments[s];
            for w in &seg.words {
                sum += w.0.load(Ordering::Acquire).count_ones() as usize;
            }
        }
        sum
    }

    fn segment_count(&self) -> usize {
        self.segment_count.load(Ordering::Acquire)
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
    shutdown: ShutdownFlags,
    gates: [GateStripe; GATE_STRIPES],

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
    assert!(
        config.initial_blocks <= MAX_POOL_BLOCKS
            && (config.max_blocks == UNBOUNDED_BLOCKS || config.max_blocks <= MAX_POOL_BLOCKS)
            && config.depth > 0
    );

    let run = RUN
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("run exhausted")
        + 1;

    let blocks = boxcar::Vec::with_capacity(config.initial_blocks);
    let free = FreeDirectory::new();
    let mut heads = Vec::with_capacity(config.initial_blocks);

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
                finalized_gen: AtomicU64::new(FREE),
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
        shutdown: ShutdownFlags {
            closed: AtomicBool::new(false),
            sealed: AtomicBool::new(false),
            aborted: AtomicBool::new(false),
        },
        gates: std::array::from_fn(|_| GateStripe(AtomicUsize::new(0))),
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

impl<T> Pool<T> {
    pub fn config(&self) -> Config {
        self.config
    }

    pub fn free_blocks(&self) -> usize {
        self.free.free_count()
    }

    pub fn allocated_blocks(&self) -> usize {
        self.allocated_count.load(Ordering::Acquire)
    }

    pub fn directory_segments(&self) -> usize {
        self.free.segment_count()
    }

    /// Returns `true` once admission has been closed (via [`Pool::close`],
    /// [`Reader::try_seal`], or dropping the [`Reader`]).
    pub fn is_closed(&self) -> bool {
        self.shutdown.closed.load(Ordering::Acquire)
    }

    /// Returns `true` once [`Reader::try_seal`] has succeeded: admission is
    /// closed, all in-flight offers have settled, and the reader has committed
    /// to draining every acknowledged row before exit.
    ///
    /// Distinct from [`Pool::is_aborted`], which marks a bare [`Reader`] drop
    /// without a completed graceful seal.
    pub fn is_sealed(&self) -> bool {
        self.shutdown.sealed.load(Ordering::Acquire)
    }

    /// Returns `true` if the sole [`Reader`] was dropped without first
    /// completing a graceful [`Reader::try_seal`].
    ///
    /// An abort immediately closes admission without waiting for in-flight
    /// offers to settle or draining buffered rows, so any previously
    /// acknowledged rows (and any in-flight offer that raced the drop) are
    /// unconfirmed and will not be delivered.
    pub fn is_aborted(&self) -> bool {
        self.shutdown.aborted.load(Ordering::Acquire)
    }

    /// Close admission across all 32 rollover stripes and wake any blocked
    /// credit waiters or parked reader.
    pub fn close(&self) {
        self.shutdown.closed.store(true, Ordering::Release);
        for stripe in &self.gates {
            stripe.0.fetch_or(CLOSED_BIT, Ordering::SeqCst);
        }
        {
            let _g = self.credit_mu.lock().unwrap();
            self.credit_cv.notify_all();
        }
        self.wake_reader_if_parked();
    }

    #[inline]
    fn enter_rollover_gate(&self) -> Option<RolloverGateGuard<'_>> {
        let idx = THREAD_SHARD_SEED.with(|s| *s) & (GATE_STRIPES - 1);
        let stripe = &self.gates[idx];
        stripe
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if (cur & CLOSED_BIT) != 0 {
                    None
                } else {
                    Some(cur + 1)
                }
            })
            .ok()?;
        Some(RolloverGateGuard { stripe })
    }

    #[inline]
    fn effective_max_blocks(&self) -> usize {
        match self.config.capacity_limit() {
            CapacityLimit::Capped(max) => max,
            CapacityLimit::Uncapped => MAX_POOL_BLOCKS,
        }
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
}

impl<T: SpillSized> Pool<T> {
    #[cold]
    fn try_grow_one(&self) -> Option<usize> {
        if self.is_aborted() {
            return None;
        }
        let max_blocks = self.effective_max_blocks();
        if self.allocated_count.load(Ordering::Acquire) >= max_blocks {
            return None;
        }
        let _guard = self.grow_lock.lock().ok()?;
        if self.is_aborted() {
            return None;
        }
        let current = self.allocated_count.load(Ordering::Relaxed);
        let active_words = current.div_ceil(64).max(1);
        if let Some((id, _)) = self.free.try_claim(0, active_words) {
            return Some(id);
        }
        if current >= max_blocks {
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
                finalized_gen: AtomicU64::new(FREE),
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
        if self.is_aborted() {
            return None;
        }
        let active_words = self
            .allocated_count
            .load(Ordering::Acquire)
            .div_ceil(64)
            .max(1);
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
    ///
    /// Refuses with [`Refusal::Closed`] once admission is closed via
    /// [`Pool::close`], [`Reader::try_seal`], or an aborted [`Reader`] drop.
    /// Callers can inspect [`Pool::is_sealed`] vs. [`Pool::is_aborted`] to
    /// distinguish graceful shutdown from an unsealed reader abort.
    #[inline]
    pub fn offer(
        &self,
        cursor: &mut Cursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, (Refusal, T)> {
        self.offer_inner(cursor, row, spill_bytes, || {}, || {})
    }

    #[inline]
    fn offer_inner(
        &self,
        cursor: &mut Cursor,
        row: T,
        spill_bytes: &[u8],
        pre_fast_lock_hook: impl FnOnce(),
        pre_claim_hook: impl FnOnce(),
    ) -> Result<Admission, (Refusal, T)> {
        if self.shutdown.closed.load(Ordering::Relaxed)
            || self.shutdown.aborted.load(Ordering::Relaxed)
        {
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
            pre_fast_lock_hook();
            let id = (cursor.last & BLOCK_MASK) as usize;
            let block = &self.blocks[id];
            let Some(mut end) = block.writer.loan.try_lock() else {
                if self.shutdown.closed.load(Ordering::Acquire)
                    || self.shutdown.aborted.load(Ordering::Acquire)
                {
                    return Err((Refusal::Closed, row));
                }
                return Err((Refusal::Busy, row));
            };
            // Linearization check inside `loan`: `Reader::try_seal()` sets
            // `closed = true` (Release) before fencing every leased block's
            // `loan` lock, so any fast-path continuation acquiring `loan`
            // afterward is guaranteed to observe `closed == true` here.
            if self.shutdown.closed.load(Ordering::Acquire)
                || self.shutdown.aborted.load(Ordering::Acquire)
            {
                drop(end);
                return Err((Refusal::Closed, row));
            }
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
            // Either recalled or paired spill ring exhausted -> release the
            // writer loan and request a fresh grant (which finalizes the old grant).
            drop(end);
            cursor.left = 0;
        }

        self.offer_grant(cursor, row, spill_bytes, pre_claim_hook)
    }

    #[cold]
    fn offer_grant(
        &self,
        cursor: &mut Cursor,
        row: T,
        spill_bytes: &[u8],
        pre_claim_hook: impl FnOnce(),
    ) -> Result<Admission, (Refusal, T)> {
        let Some(_gate_guard) = self.enter_rollover_gate() else {
            return Err((Refusal::Closed, row));
        };
        if self.is_aborted() {
            return Err((Refusal::Closed, row));
        }
        // Signal grant finalization for the predecessor block after releasing
        // its WriterLine::loan so the reader can retire partial blocks on
        // rollover (whether slot-full or spill-full) even when recall policies
        // are disabled. Use fetch_max so a stale cursor can never regress a
        // later generation's finalization mark.
        if cursor.last != 0 {
            let old_id = (cursor.last & BLOCK_MASK) as usize;
            let old_gen = cursor.last >> BLOCK_BITS;
            self.blocks[old_id]
                .meta
                .finalized_gen
                .fetch_max(old_gen, Ordering::Release);
        }
        pre_claim_hook();
        if self.is_aborted() {
            return Err((Refusal::Closed, row));
        }
        let hint_word = ((cursor.last & BLOCK_MASK) as usize) >> 6;
        let Some(id) = self.claim_or_grow(hint_word) else {
            if self.is_aborted() {
                return Err((Refusal::Closed, row));
            }
            self.wake_reader_if_parked();
            return Err((Refusal::NoGrant, row));
        };
        let block = &self.blocks[id];
        let Some(mut end) = block.writer.loan.try_lock() else {
            self.free.release(id);
            return Err((Refusal::Busy, row));
        };
        if self.is_aborted() {
            drop(end);
            self.free.release(id);
            return Err((Refusal::Closed, row));
        }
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
                    if !self.shutdown.closed.load(Ordering::Acquire) && self.free.free_count() == 0
                    {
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
            let mut leased = self.pool.free.leased_mask(w);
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
        if self.has_pending_data() || pool.shutdown.closed.load(Ordering::Acquire) {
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

    /// Attempt to retire block `id` if its `rx` ring is empty and its writer
    /// loan is unlocked. Returns `Some((completed_generation, released_to_free))`.
    #[inline]
    fn try_retire_head(&mut self, id: usize, is_full: bool) -> Option<(u64, bool)> {
        if !self.heads[id].rx.is_empty() {
            return None;
        }
        let end = self.pool.blocks[id].writer.loan.try_lock()?;
        if !self.heads[id].rx.is_empty() {
            return None;
        }
        let head = &mut self.heads[id];
        if let Some(ref srx) = head.spill_rx {
            debug_assert!(srx.is_empty(), "spill bytes must stay in lock-step");
        }
        let completed = end.generation;
        head.completed = completed;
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
        let released = if completed < MAX_GENERATION {
            self.pool.free.release(id);
            true
        } else {
            false
        };
        Some((completed, released))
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
            let mut leased = self.pool.free.leased_mask(w);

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
                let current_gen = head.completed + 1;
                let is_finalized = head.rx.slots() == 0
                    && self.pool.blocks[id]
                        .meta
                        .finalized_gen
                        .load(Ordering::Acquire)
                        == current_gen;
                let want_recall = force_recall
                    || (pressure && head.idle_sweeps >= 1)
                    || (idle_limit > 0 && head.idle_sweeps >= idle_limit);

                if (is_full || is_finalized || want_recall)
                    && let Some((_, released)) = self.try_retire_head(id, is_full)
                {
                    retired_any |= released;
                }
            }
        }

        if retired_any {
            self.pool.notify_credit_waiters();
        }
        total
    }

    /// Snapshot a finite flush cut across all leased blocks, closed transitively
    /// over committed predecessors so [`Cut::drain_all`] is deadlock-free while
    /// preserving strict per-[`Cursor`] FIFO order.
    pub fn cut(&mut self) -> Cut<'_, T> {
        self.cut_with_hook(|_, _| {})
    }

    fn cut_with_hook(&mut self, mut on_block_sampled: impl FnMut(usize, usize)) -> Cut<'_, T> {
        self.adopt_grown_heads();
        let mut remaining = 0usize;
        let mut worklist = Vec::new();
        for (id, head) in self.heads.iter_mut().enumerate() {
            let slots = head.rx.slots();
            head.owed = slots;
            remaining += slots;
            if slots > 0 {
                worklist.push(id);
            }
            on_block_sampled(id, slots);
        }

        // Transitive predecessor closure: whenever a snapshotted block `id`
        // points to an active predecessor `(prior_gen, prior_id)`, the cursor
        // has already vacated `prior_id` at `prior_gen`, so no further rows can
        // enter `prior_id` at `prior_gen`. Ensure `prior_id` is adopted and
        // raise `owed[prior_id]` to cover all remaining committed rows in
        // `prior_id`, continuing transitively along `prior_id`'s own chain.
        let depth = self.pool.config.depth;
        let mut expanded = vec![false; self.heads.len()];
        while let Some(id) = worklist.pop() {
            if id >= expanded.len() {
                expanded.resize(self.heads.len(), false);
            }
            if expanded[id] {
                continue;
            }
            expanded[id] = true;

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

            if prev == ROOT {
                continue;
            }

            let prior_id = (prev & BLOCK_MASK) as usize;
            let prior_gen = prev >> BLOCK_BITS;

            if prior_id >= self.heads.len() {
                self.adopt_grown_heads();
                if expanded.len() < self.heads.len() {
                    expanded.resize(self.heads.len(), false);
                }
            }
            debug_assert!(
                prior_id < self.heads.len(),
                "predecessor block {prior_id} must be allocated before successor {id}"
            );
            if prior_id >= self.heads.len() {
                continue;
            }

            let prior = &mut self.heads[prior_id];
            if prior.completed >= prior_gen {
                continue;
            }
            if prior.completed + u64::from(prior.extracted == depth) >= prior_gen {
                continue;
            }

            let avail = prior.rx.slots();
            if avail > prior.owed {
                remaining += avail - prior.owed;
                prior.owed = avail;
            }
            if !expanded[prior_id] {
                worklist.push(prior_id);
            }
        }

        Cut {
            reader: self,
            remaining,
        }
    }

    /// Close admission across all stripes and verify all in-flight offers have
    /// settled, all grown blocks are adopted, and no writer loan is held.
    ///
    /// Once `try_seal()` returns `true`, [`Pool::is_sealed`] becomes `true` and
    /// no in-flight offer can later return `Ok(Admission)` without its row
    /// being visible to the final drain. Dropping a [`Reader`] *without*
    /// completing `try_seal()` instead marks [`Pool::is_aborted`].
    pub fn try_seal(&mut self) -> bool {
        self.pool.close();
        for stripe in &self.pool.gates {
            if (stripe.0.load(Ordering::Acquire) & ACTIVE_MASK) != 0 {
                return false;
            }
        }
        self.adopt_grown_heads();
        let active_words = self.heads.len().div_ceil(64);
        for w in 0..active_words {
            let mut leased = self.pool.free.leased_mask(w);
            while leased != 0 {
                let bit = leased.trailing_zeros() as usize;
                leased &= leased - 1;
                let id = (w << 6) | bit;
                if id < self.heads.len() {
                    // Acquire and release `loan` to fence fast-path
                    // continuations: `close()` (`closed = true`, Release)
                    // happens-before dropping `end`, which synchronizes-with
                    // any subsequent fast-path `loan.try_lock()` (Acquire).
                    let Some(end) = self.pool.blocks[id].writer.loan.try_lock() else {
                        return false;
                    };
                    drop(end);
                }
            }
        }
        self.pool.shutdown.sealed.store(true, Ordering::Release);
        true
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
        let quantum = quantum.max(1);
        while self.remaining > 0 {
            let mut progressed = false;
            let mut retired_any = false;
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
                    if prior_id >= self.reader.heads.len() {
                        self.reader.adopt_grown_heads();
                    }
                    if prior_id < self.reader.heads.len() {
                        let prior_gen = prev >> BLOCK_BITS;
                        let earlier = &self.reader.heads[prior_id];
                        let through = earlier.completed + u64::from(earlier.extracted == depth);
                        if through < prior_gen {
                            let mut unblocked = false;
                            let is_full = earlier.extracted == depth;
                            if let Some((completed, released)) =
                                self.reader.try_retire_head(prior_id, is_full)
                            {
                                retired_any |= released;
                                progressed = true;
                                unblocked = completed >= prior_gen;
                            }
                            if !unblocked {
                                continue;
                            }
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
                let is_full = self.reader.heads[id].extracted == depth;
                let current_gen = self.reader.heads[id].completed + 1;
                let is_finalized = self.reader.heads[id].rx.slots() == 0
                    && self.reader.pool.blocks[id]
                        .meta
                        .finalized_gen
                        .load(Ordering::Acquire)
                        == current_gen;
                if (is_full || is_finalized)
                    && let Some((_, released)) = self.reader.try_retire_head(id, is_full)
                {
                    retired_any |= released;
                }
            }
            if retired_any {
                self.reader.pool.notify_credit_waiters();
            }
            if !progressed {
                std::thread::yield_now();
            }
        }
        proc.on_flush();
        drained
    }
}

/// Dropping a [`Reader`] without first completing [`Reader::try_seal`] aborts
/// the pool: [`Pool::is_aborted`] is set before closing admission so emitters
/// can distinguish an unconfirmed abort from a graceful seal.
impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        if !self.pool.shutdown.sealed.load(Ordering::Acquire) {
            self.pool.shutdown.aborted.store(true, Ordering::Release);
        }
        self.pool.close();
    }
}

/// Multi-shard pool routing each emitting thread stably to `seed % shards`.
pub struct ShardedPool<T> {
    shards: Box<[Arc<Pool<T>>]>,
}

impl<T> ShardedPool<T> {
    /// Close admission across all shards and wake any blocked credit waiters
    /// or parked readers.
    pub fn close_all(&self) {
        for shard in &self.shards {
            shard.close();
        }
    }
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
    use std::sync::Barrier;
    use std::thread;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct Item(usize, usize);
    impl SpillSized for Item {}

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct SpilledItem {
        seq: usize,
        spill_len: usize,
    }

    impl SpillSized for SpilledItem {
        fn spill_bytes(&self) -> usize {
            self.spill_len
        }
    }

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

    #[test]
    fn finding1_cut_predecessor_closure_never_hangs() {
        // 1. Exact lance-review0 Finding #1 schedule:
        //    depth=1, snapshot block 0 at owed=0, cursor emits 11 -> block 0
        //    and 12 -> block 1, snapshot block 1 at owed=1, drain with no
        //    further producers.
        {
            let (p, mut r) = pool::<Item>(Config::fixed(2, 1, 0));
            let mut c = Cursor::default();
            let mut cut = r.cut_with_hook(|id, owed| {
                if id == 0 {
                    assert_eq!(owed, 0);
                    assert_eq!(p.try_emit(&mut c, Item(0, 11), &[]), Ok(Admission::Granted(0)));
                    assert_eq!(p.try_emit(&mut c, Item(0, 12), &[]), Ok(Admission::Granted(1)));
                }
            });
            assert_eq!(cut.remaining(), 2);
            let mut delivered = Vec::new();
            let drained = cut.drain_all(16, &mut |items: &[Item], _: &[u8]| {
                delivered.extend_from_slice(items);
            });
            assert_eq!(drained, 2);
            assert_eq!(delivered, vec![Item(0, 11), Item(0, 12)]);
        }

        // 2. Multi-hop predecessor chain (0 -> 1 -> 2) with partial spill
        //    (depth=4, spill=8 bytes, each item spills 6 bytes -> forces fresh
        //    block grant while leaving predecessor partially filled).
        {
            let (p, mut r) = pool::<SpilledItem>(Config::fixed(3, 4, 8));
            let mut c = Cursor::default();
            let mut cut = r.cut_with_hook(|id, owed| {
                if id == 1 {
                    assert_eq!(owed, 0);
                    for seq in 0..3 {
                        let payload = format!("msg-{seq:02}");
                        assert_eq!(payload.len(), 6);
                        let item = SpilledItem {
                            seq,
                            spill_len: payload.len(),
                        };
                        assert_eq!(
                            p.try_emit(&mut c, item, payload.as_bytes()),
                            Ok(Admission::Granted(seq))
                        );
                    }
                }
            });
            assert_eq!(cut.remaining(), 3);
            let mut delivered = Vec::new();
            let drained = cut.drain_all(1, &mut |items: &[SpilledItem], spill: &[u8]| {
                let mut off = 0;
                for it in items {
                    let s = std::str::from_utf8(&spill[off..off + it.spill_len]).unwrap();
                    delivered.push((it.seq, s.to_owned()));
                    off += it.spill_len;
                }
                assert_eq!(off, spill.len());
            });
            assert_eq!(drained, 3);
            assert_eq!(
                delivered,
                vec![
                    (0, "msg-00".to_owned()),
                    (1, "msg-01".to_owned()),
                    (2, "msg-02".to_owned()),
                ]
            );
        }

        // 3. Partial snapshot of a predecessor before cursor finishes filling it
        //    and spills to the next block (owed[0]=1 -> must rise to 4).
        {
            let (p, mut r) = pool::<Item>(Config::fixed(2, 4, 0));
            let mut c = Cursor::default();
            assert_eq!(p.try_emit(&mut c, Item(0, 0), &[]), Ok(Admission::Granted(0)));
            let mut cut = r.cut_with_hook(|id, owed| {
                if id == 0 {
                    assert_eq!(owed, 1);
                    for seq in 1..4 {
                        assert_eq!(
                            p.try_emit(&mut c, Item(0, seq), &[]),
                            Ok(Admission::Continued(0))
                        );
                    }
                    assert_eq!(p.try_emit(&mut c, Item(0, 4), &[]), Ok(Admission::Granted(1)));
                }
            });
            assert_eq!(cut.remaining(), 5);
            let mut delivered = Vec::new();
            let drained = cut.drain_all(2, &mut |items: &[Item], _: &[u8]| {
                delivered.extend_from_slice(items);
            });
            assert_eq!(drained, 5);
            assert_eq!(
                delivered,
                (0..5).map(|seq| Item(0, seq)).collect::<Vec<_>>()
            );
        }

        // 4. Reversed block IDs (2 -> 1 -> 0) with partial spill:
        //    Verify `Cut::drain_all` drains blocks in strict predecessor order
        //    even when predecessor IDs are strictly greater than successor IDs.
        {
            let (p, mut r) = pool::<Item>(Config::fixed(3, 2, 0));
            let mut h0 = Cursor::default();
            let mut h1 = Cursor::default();
            let mut c = Cursor::default();

            // Fill blocks 0 and 1 (full -> retired on sweep); partially fill block 2 (stays leased).
            assert_eq!(p.try_emit(&mut h0, Item(1, 0), &[]), Ok(Admission::Granted(0)));
            assert_eq!(
                p.try_emit(&mut h0, Item(1, 1), &[]),
                Ok(Admission::Continued(0))
            );
            assert_eq!(p.try_emit(&mut h1, Item(2, 0), &[]), Ok(Admission::Granted(1)));
            assert_eq!(
                p.try_emit(&mut h1, Item(2, 1), &[]),
                Ok(Admission::Continued(1))
            );
            assert_eq!(p.try_emit(&mut c, Item(0, 100), &[]), Ok(Admission::Granted(2)));
            r.sweep_active(2, false, &mut |_: &[Item], _: &[u8]| {});
            // Blocks 0 & 1 are free; block 2 is still leased by `c` with 1 slot left.
            // Have `h0` take block 0 temporarily so `c`'s spill lands on block 1 (2 -> 1).
            assert_eq!(p.try_emit(&mut h0, Item(1, 2), &[]), Ok(Admission::Granted(0)));
            assert_eq!(
                p.try_emit(&mut h0, Item(1, 3), &[]),
                Ok(Admission::Continued(0))
            );
            assert_eq!(
                p.try_emit(&mut c, Item(0, 101), &[]),
                Ok(Admission::Continued(2))
            );
            assert_eq!(p.try_emit(&mut c, Item(0, 102), &[]), Ok(Admission::Granted(1)));

            // Now drain only block 0? Actually let's finish block 1 and retire block 0
            // isn't needed: sweep_active with quantum=2 would drain 0, 1, 2. Instead
            // `cut()` right here has block 2 (item 101) -> block 1 (item 102) in
            // reversed ID order (prior_id = 2 > id = 1)!
            let mut cut = r.cut();
            let mut out = Vec::new();
            cut.drain_all(1, &mut |items: &[Item], _: &[u8]| {
                for &it in items {
                    if it.0 == 0 {
                        out.push(it.1);
                    }
                }
            });
            assert_eq!(out, vec![101, 102]);
        }

        // 5. Generation reuse: block 0 retired at gen 1, reused at gen 2 by
        //    another cursor; block 1 pointing to (gen=1, id=0) must NOT pull in
        //    block 0's gen-2 row when block 0 was sampled at 0 before gen-2 arrived.
        {
            let (p, mut r) = pool::<Item>(Config::fixed(2, 1, 0));
            let mut c1 = Cursor::default();
            let mut c2 = Cursor::default();
            assert_eq!(p.try_emit(&mut c1, Item(1, 0), &[]), Ok(Admission::Granted(0)));
            r.sweep_active(16, true, &mut |_: &[Item], _: &[u8]| {});
            assert_eq!(p.free_blocks(), 2);

            let mut cut = r.cut_with_hook(|id, owed| {
                if id == 0 {
                    assert_eq!(owed, 0);
                    assert_eq!(p.try_emit(&mut c2, Item(2, 99), &[]), Ok(Admission::Granted(0)));
                    assert_eq!(p.try_emit(&mut c1, Item(1, 1), &[]), Ok(Admission::Granted(1)));
                }
            });
            // Closure must see `completed[0] (1) >= prior_gen (1)` and NOT pull
            // in c2's unrelated gen-2 item!
            assert_eq!(cut.remaining(), 1);
            let mut out = Vec::new();
            cut.drain_all(16, &mut |items: &[Item], _: &[u8]| {
                out.extend_from_slice(items);
            });
            assert_eq!(out, vec![Item(1, 1)]);

            // c2's gen-2 item is still intact for the next sweep.
            let mut later = Vec::new();
            r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
                later.extend_from_slice(items);
            });
            assert_eq!(later, vec![Item(2, 99)]);
        }
    }

    #[test]
    fn finding2_paused_offer_cannot_ack_after_try_seal() {
        // 1. Deterministic Finding #2 witness: pause an offer strictly after
        //    entering the striped gate and before `claim_or_grow`.
        {
            let (p, mut r) = pool::<Item>(Config::fixed(1, 4, 0));
            let entered = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));

            let p2 = p.clone();
            let e2 = entered.clone();
            let r2 = release.clone();
            let emitter = thread::spawn(move || {
                let mut c = Cursor::default();
                let first = p2.offer_inner(&mut c, Item(0, 99), &[], || {}, || {
                    e2.wait();
                    r2.wait();
                });
                let second = p2.offer(&mut c, Item(0, 100), &[]);
                (first, second)
            });

            entered.wait();
            assert!(
                !r.try_seal(),
                "try_seal must return false while an offer holds a gate stripe"
            );
            assert!(p.is_closed());

            release.wait();
            let (first, second) = emitter.join().unwrap();
            assert_eq!(first, Ok(Admission::Granted(0)));
            assert_eq!(second, Err((Refusal::Closed, Item(0, 100))));

            assert!(r.try_seal());
            let mut drained = Vec::new();
            r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
                drained.extend_from_slice(items);
            });
            assert_eq!(drained, vec![Item(0, 99)]);
        }

        // 2. Verify ShardedPool::close_all closes every shard.
        {
            let (sp, mut readers) = ShardedPool::<Item>::new(4, Config::fixed(2, 4, 0));
            sp.close_all();
            for (idx, reader) in readers.iter_mut().enumerate() {
                assert!(sp.shard(idx).is_closed());
                assert!(reader.try_seal());
            }
        }

        // 3. 20,000-round multi-threaded stress test with 4 concurrent producer
        //    threads racing offer() against Cut + close() / try_seal().
        const ROUNDS: usize = 20_000;
        const PRODUCERS: usize = 4;

        struct RoundState {
            pool: Arc<Pool<Item>>,
            sealed: AtomicBool,
            acked: AtomicUsize,
            acked_after_seal: AtomicUsize,
        }

        let prep_barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let go_barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let end_barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let stop_workers = Arc::new(AtomicBool::new(false));
        let current_round: Arc<Mutex<Option<Arc<RoundState>>>> = Arc::new(Mutex::new(None));
        let mut failure: Option<String> = None;

        thread::scope(|s| {
            for tid in 0..PRODUCERS {
                let prep = prep_barrier.clone();
                let go = go_barrier.clone();
                let end = end_barrier.clone();
                let stop = stop_workers.clone();
                let slot = current_round.clone();
                s.spawn(move || {
                    loop {
                        prep.wait();
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let state = slot.lock().unwrap().as_ref().unwrap().clone();
                        let mut cursor = Cursor::default();
                        let mut seq = 0usize;
                        go.wait();
                        loop {
                            let already_sealed = state.sealed.load(Ordering::SeqCst);
                            match state.pool.offer(&mut cursor, Item(tid, seq), &[]) {
                                Ok(_) => {
                                    if already_sealed {
                                        state.acked_after_seal.fetch_add(1, Ordering::Relaxed);
                                    }
                                    state.acked.fetch_add(1, Ordering::Relaxed);
                                    seq += 1;
                                }
                                Err((Refusal::Closed, _)) => break,
                                Err((Refusal::NoGrant | Refusal::Busy, _)) => {
                                    thread::yield_now();
                                }
                                Err((other, _)) => panic!("unexpected refusal: {other:?}"),
                            }
                        }
                        end.wait();
                    }
                });
            }

            let mut rng = 0x9E37_79B9_7F4A_7C15_u64;
            let mut next_rand = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };

            for round in 0..ROUNDS {
                let rseed = next_rand();
                let init_blocks = ((rseed & 3) as usize) + 2;
                let depth = (((rseed >> 2) & 3) as usize) + 1;
                let (p, mut r) = pool::<Item>(Config::growable(
                    init_blocks,
                    init_blocks + 4,
                    depth,
                    0,
                ));
                let state = Arc::new(RoundState {
                    pool: p.clone(),
                    sealed: AtomicBool::new(false),
                    acked: AtomicUsize::new(0),
                    acked_after_seal: AtomicUsize::new(0),
                });
                *current_round.lock().unwrap() = Some(state.clone());
                prep_barrier.wait();
                go_barrier.wait();

                let mut drained = 0usize;
                if (rseed & 16) != 0 {
                    let mut cut = r.cut();
                    drained += cut.drain_all(depth, &mut |_: &[Item], _: &[u8]| {});
                } else if (rseed & 32) != 0 {
                    drained += r.sweep_active(depth.max(4), false, &mut |_: &[Item], _: &[u8]| {});
                }

                if round % 2 == 0 {
                    p.close();
                }
                while !r.try_seal() {
                    thread::yield_now();
                }
                state.sealed.store(true, Ordering::SeqCst);

                loop {
                    let got = r.sweep_active(16, true, &mut |_: &[Item], _: &[u8]| {});
                    drained += got;
                    if got == 0 && p.free_blocks() == p.allocated_blocks() {
                        break;
                    }
                }

                end_barrier.wait();

                let acked = state.acked.load(Ordering::Acquire);
                let after = state.acked_after_seal.load(Ordering::Acquire);
                if after != 0 {
                    failure = Some(format!(
                        "round {round}: {after} offers acknowledged after try_seal() returned true"
                    ));
                    break;
                }
                if drained != acked {
                    failure = Some(format!(
                        "round {round}: drained ({drained}) != acknowledged ({acked})"
                    ));
                    break;
                }
                if r.has_pending_data() {
                    failure = Some(format!("round {round}: pending data remained after final drain"));
                    break;
                }
            }

            stop_workers.store(true, Ordering::Release);
            prep_barrier.wait();
        });

        if let Some(msg) = failure {
            panic!("{msg}");
        }
    }

    #[test]
    fn capped_mode_enforces_limit_and_backpressure() {
        let fixed = Config::fixed(2, 4, 0);
        assert_eq!(fixed.capacity_limit(), CapacityLimit::Capped(2));

        let cfg = Config::growable(2, 4, 4, 0);
        assert_eq!(cfg.capacity_limit(), CapacityLimit::Capped(4));

        let (p, mut r) = pool::<Item>(cfg);
        let mut c = Cursor::default();

        // Fill all 4 blocks * depth 4 = 16 slots.
        for seq in 0..16 {
            p.try_emit(&mut c, Item(0, seq), &[]).unwrap();
        }
        assert_eq!(p.allocated_blocks(), 4);
        assert_eq!(p.free_blocks(), 0);

        // 17th non-blocking emit must refuse with NoGrant without growing.
        assert_eq!(p.try_emit(&mut c, Item(0, 16), &[]), Err(Refusal::NoGrant));
        assert_eq!(p.allocated_blocks(), 4);

        // Blocking emit must block on credit_cv until reader drains & frees a block.
        let completed = Arc::new(AtomicBool::new(false));
        let p2 = p.clone();
        let done2 = completed.clone();
        let waiter = thread::spawn(move || {
            let res = p2.emit_blocking(&mut c, Item(0, 16), &[]);
            done2.store(true, Ordering::Release);
            (res, c)
        });

        thread::sleep(Duration::from_millis(15));
        assert!(
            !completed.load(Ordering::Acquire),
            "emit_blocking should remain blocked while pool is at max_blocks"
        );

        let mut delivered = Vec::new();
        r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
            delivered.extend_from_slice(items);
        });
        assert_eq!(delivered.len(), 16);

        let (res, mut c) = waiter.join().unwrap();
        assert!(res.is_ok());

        r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
            delivered.extend_from_slice(items);
        });
        assert_eq!(
            delivered,
            (0..17).map(|seq| Item(0, seq)).collect::<Vec<_>>()
        );

        // Blocking emit also wakes immediately with Closed when pool.close() is called.
        for seq in 0..16 {
            p.try_emit(&mut c, Item(0, 100 + seq), &[]).unwrap();
        }
        assert_eq!(p.free_blocks(), 0);
        let p3 = p.clone();
        let close_waiter = thread::spawn(move || p3.emit_blocking(&mut c, Item(0, 999), &[]));
        thread::sleep(Duration::from_millis(10));
        p.close();
        assert_eq!(close_waiter.join().unwrap(), Err(Refusal::Closed));
    }

    #[test]
    fn uncapped_mode_grows_past_1024_blocks_with_spill_and_reuses() {
        const TOTAL: usize = 20_000;
        const DEPTH: usize = 16;
        const SPILL_PER_BLOCK: usize = 1024;
        const EXPECTED_BLOCKS: usize = TOTAL / DEPTH; // 1,250 > 1,024

        let cfg = Config::growable(4, 4, DEPTH, SPILL_PER_BLOCK).with_uncapped_blocks();
        assert_eq!(cfg.max_blocks, UNBOUNDED_BLOCKS);
        assert_eq!(cfg.capacity_limit(), CapacityLimit::Uncapped);

        let (p, mut r) = pool::<SpilledItem>(cfg);
        assert_eq!(p.allocated_blocks(), 4);
        assert_eq!(p.directory_segments(), 1);

        let mut cursor = Cursor::default();

        // Wave 1: reader completely stopped; emit 20,000 rows + unique spill strings.
        for seq in 0..TOTAL {
            let payload = format!("wave1-row-{seq:06}");
            let item = SpilledItem {
                seq,
                spill_len: payload.len(),
            };
            p.try_emit(&mut cursor, item, payload.as_bytes())
                .expect("uncapped pool must absorb all 20,000 rows with zero drops");
        }

        assert_eq!(p.allocated_blocks(), EXPECTED_BLOCKS);
        assert!(p.allocated_blocks() > 1_024);
        assert_eq!(p.directory_segments(), 2);
        assert_eq!(p.free_blocks(), 0);

        // Resume reader and drain all 20,000 rows + verify exact FIFO and spill bytes.
        let mut seen = 0usize;
        loop {
            let got = r.sweep_active(64, true, &mut |items: &[SpilledItem], spill: &[u8]| {
                let mut off = 0;
                for it in items {
                    assert_eq!(it.seq, seen);
                    let expected = format!("wave1-row-{seen:06}");
                    assert_eq!(&spill[off..off + it.spill_len], expected.as_bytes());
                    off += it.spill_len;
                    seen += 1;
                }
                assert_eq!(off, spill.len());
            });
            if got == 0 && p.free_blocks() == p.allocated_blocks() {
                break;
            }
        }
        assert_eq!(seen, TOTAL);
        assert_eq!(p.free_blocks(), EXPECTED_BLOCKS);

        let peak_blocks = p.allocated_blocks();
        let peak_segments = p.directory_segments();

        // Wave 2: reader stopped again; emit another 20,000 rows + spill strings
        // and verify freed blocks across both directory segments are reused with
        // ZERO additional block or segment allocations!
        for seq in 0..TOTAL {
            let payload = format!("wave2-row-{seq:06}");
            let item = SpilledItem {
                seq,
                spill_len: payload.len(),
            };
            p.try_emit(&mut cursor, item, payload.as_bytes())
                .expect("second wave must reuse freed blocks with zero drops");
        }

        assert_eq!(
            p.allocated_blocks(),
            peak_blocks,
            "second wave must reuse existing freed blocks instead of growing"
        );
        assert_eq!(
            p.directory_segments(),
            peak_segments,
            "second wave must not allocate additional directory segments"
        );

        let mut seen2 = 0usize;
        loop {
            let got = r.sweep_active(64, true, &mut |items: &[SpilledItem], spill: &[u8]| {
                let mut off = 0;
                for it in items {
                    assert_eq!(it.seq, seen2);
                    let expected = format!("wave2-row-{seen2:06}");
                    assert_eq!(&spill[off..off + it.spill_len], expected.as_bytes());
                    off += it.spill_len;
                    seen2 += 1;
                }
                assert_eq!(off, spill.len());
            });
            if got == 0 && p.free_blocks() == p.allocated_blocks() {
                break;
            }
        }
        assert_eq!(seen2, TOTAL);
        assert_eq!(p.free_blocks(), peak_blocks);
    }

    #[test]
    fn spill_rollover_retires_partial_predecessor_even_with_recall_disabled() {
        // Sol's exact reproduction: 2 blocks, depth = 4, spill_bytes_per_block = 1,
        // pressure_watermark = 0, idle_recall_sweeps = 0. Two 1-byte offers must
        // both be delivered in order by normal sweep_active without cut().
        let cfg = Config {
            initial_blocks: 2,
            max_blocks: 2,
            depth: 4,
            spill_bytes_per_block: 1,
            pressure_watermark: 0,
            idle_recall_sweeps: 0,
        };
        let (p, mut r) = pool::<SpilledItem>(cfg);
        let mut cur = Cursor::default();

        assert_eq!(
            p.try_emit(&mut cur, SpilledItem { seq: 0, spill_len: 1 }, b"a"),
            Ok(Admission::Granted(0))
        );
        assert_eq!(
            p.try_emit(&mut cur, SpilledItem { seq: 1, spill_len: 1 }, b"b"),
            Ok(Admission::Granted(1))
        );

        let mut delivered = Vec::new();
        let got = r.sweep_active(16, false, &mut |items: &[SpilledItem], spill: &[u8]| {
            let mut off = 0;
            for it in items {
                delivered.push((it.seq, spill[off..off + it.spill_len].to_vec()));
                off += it.spill_len;
            }
            assert_eq!(off, spill.len());
        });

        assert_eq!(got, 2);
        assert_eq!(delivered, vec![(0, b"a".to_vec()), (1, b"b".to_vec())]);
        assert_eq!(p.free_blocks(), 1);

        // Also verify reversed block order (predecessor at block 1 -> successor at block 0):
        // block 1's spill ring was emptied by the sweep above, so one more 1-byte emit
        // continues block 1, and the next 1-byte emit rolls over from block 1 to block 0.
        assert_eq!(
            p.try_emit(&mut cur, SpilledItem { seq: 2, spill_len: 1 }, b"c"),
            Ok(Admission::Continued(1))
        );
        assert_eq!(
            p.try_emit(&mut cur, SpilledItem { seq: 3, spill_len: 1 }, b"d"),
            Ok(Admission::Granted(0))
        );
        delivered.clear();
        for _ in 0..2 {
            r.sweep_active(16, false, &mut |items: &[SpilledItem], spill: &[u8]| {
                let mut off = 0;
                for it in items {
                    delivered.push((it.seq, spill[off..off + it.spill_len].to_vec()));
                    off += it.spill_len;
                }
                assert_eq!(off, spill.len());
            });
        }
        assert_eq!(delivered, vec![(2, b"c".to_vec()), (3, b"d".to_vec())]);
        assert_eq!(p.free_blocks(), 1);
    }

    #[test]
    fn closed_stripe_refuses_entry_without_bumping_active_count() {
        let (p, mut r) = pool::<Item>(Config::fixed(2, 4, 0));
        p.close();

        for stripe in &p.gates {
            let v = stripe.0.load(Ordering::Acquire);
            assert_ne!(v & CLOSED_BIT, 0);
            assert_eq!(v & ACTIVE_MASK, 0);
        }

        let mut c = Cursor::default();
        assert_eq!(p.offer(&mut c, Item(0, 1), &[]), Err((Refusal::Closed, Item(0, 1))));
        for stripe in &p.gates {
            assert_eq!(stripe.0.load(Ordering::Acquire) & ACTIVE_MASK, 0);
        }

        // Hammer closed stripes from multiple threads while concurrently checking
        // that active counts stay strictly 0 and try_seal() succeeds immediately.
        let stop = Arc::new(AtomicBool::new(false));
        let bumped = Arc::new(AtomicBool::new(false));
        thread::scope(|s| {
            for tid in 0..4 {
                let p = p.clone();
                let stop = stop.clone();
                s.spawn(move || {
                    let mut cur = Cursor::default();
                    let mut seq = 0usize;
                    while !stop.load(Ordering::Relaxed) {
                        assert_eq!(
                            p.offer(&mut cur, Item(tid, seq), &[]),
                            Err((Refusal::Closed, Item(tid, seq)))
                        );
                        seq += 1;
                    }
                });
            }

            for _ in 0..20_000 {
                for stripe in &p.gates {
                    if (stripe.0.load(Ordering::Acquire) & ACTIVE_MASK) != 0 {
                        bumped.store(true, Ordering::Release);
                    }
                }
                assert!(
                    r.try_seal(),
                    "doomed post-close offers must never delay try_seal()"
                );
            }
            stop.store(true, Ordering::Release);
        });

        assert!(
            !bumped.load(Ordering::Acquire),
            "closed gate stripe active count must never rise above 0"
        );
    }

    #[test]
    fn bare_reader_drop_marks_aborted_while_try_seal_marks_sealed() {
        // 1. Graceful seal marks sealed=true, aborted=false (even after Reader drops).
        {
            let (p, mut r) = pool::<Item>(Config::fixed(2, 4, 0));
            let mut c = Cursor::default();
            assert!(!p.is_closed() && !p.is_sealed() && !p.is_aborted());
            assert_eq!(p.try_emit(&mut c, Item(0, 1), &[]), Ok(Admission::Granted(0)));

            assert!(r.try_seal());
            assert!(p.is_closed());
            assert!(p.is_sealed());
            assert!(!p.is_aborted());

            let mut drained = Vec::new();
            r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
                drained.extend_from_slice(items);
            });
            assert_eq!(drained, vec![Item(0, 1)]);

            drop(r);
            assert!(p.is_closed());
            assert!(p.is_sealed());
            assert!(!p.is_aborted());
        }

        // 2. Bare Reader drop without try_seal marks aborted=true, sealed=false, closed=true.
        {
            let (p, r) = pool::<Item>(Config::fixed(2, 4, 0));
            let mut c = Cursor::default();
            assert_eq!(p.try_emit(&mut c, Item(0, 1), &[]), Ok(Admission::Granted(0)));

            drop(r);
            assert!(p.is_closed());
            assert!(!p.is_sealed());
            assert!(p.is_aborted());
            assert_eq!(
                p.offer(&mut c, Item(0, 2), &[]),
                Err((Refusal::Closed, Item(0, 2)))
            );
        }

        // 3. Offer paused after gate entry and before claim_or_grow observes Reader
        //    abort and fails with Refusal::Closed instead of returning Ok(Granted).
        {
            let (p, r) = pool::<Item>(Config::fixed(1, 4, 0));
            let entered = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));

            let p2 = p.clone();
            let e2 = entered.clone();
            let r2 = release.clone();
            let emitter = thread::spawn(move || {
                let mut c = Cursor::default();
                p2.offer_inner(&mut c, Item(0, 42), &[], || {}, || {
                    e2.wait();
                    r2.wait();
                })
            });

            entered.wait();
            drop(r);
            assert!(p.is_closed());
            assert!(p.is_aborted());
            assert!(!p.is_sealed());

            release.wait();
            assert_eq!(
                emitter.join().unwrap(),
                Err((Refusal::Closed, Item(0, 42)))
            );
        }
    }

    #[test]
    fn fast_path_continuation_vs_try_seal_linearizability() {
        // 1. Fast-path continuation paused AFTER relaxed `closed` check and
        //    BEFORE `loan.try_lock()` MUST observe `closed` inside `loan` and
        //    return `Refusal::Closed` once `try_seal()` has returned `true`.
        {
            let (p, mut r) = pool::<Item>(Config::fixed(2, 4, 0));
            let mut c = Cursor::default();
            assert_eq!(
                p.offer(&mut c, Item(0, 1), &[]),
                Ok(Admission::Granted(0))
            );
            assert_eq!(c.left, 3);

            let paused = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));
            let p2 = p.clone();
            let paused2 = paused.clone();
            let release2 = release.clone();
            let emitter = thread::spawn(move || {
                let res = p2.offer_inner(
                    &mut c,
                    Item(0, 2),
                    &[],
                    || {
                        paused2.wait();
                        release2.wait();
                    },
                    || {},
                );
                (res, c)
            });

            paused.wait();
            // `loan` is NOT held yet and no rollover stripe is active -> `try_seal()` succeeds.
            assert!(r.try_seal(), "try_seal must succeed before fast-path acquires loan");
            assert!(p.is_closed());
            assert!(p.is_sealed());

            // Release the paused fast-path continuation: inside `loan`, it MUST see
            // `closed == true` via happens-before from `try_seal`'s `loan` fence.
            release.wait();
            let (res, c) = emitter.join().unwrap();
            assert_eq!(res, Err((Refusal::Closed, Item(0, 2))));
            assert_eq!(c.left, 3, "refused continuation must not decrement cursor.left");

            let mut drained = Vec::new();
            r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
                drained.extend_from_slice(items);
            });
            assert_eq!(drained, vec![Item(0, 1)]);
            assert!(!r.has_pending_data());
        }

        // 2. While a fast-path continuation holds `block.writer.loan`,
        //    `try_seal()` MUST return `false` until `loan` is released, and
        //    must then drain every acknowledged row cleanly.
        {
            let (p, mut r) = pool::<Item>(Config::fixed(2, 4, 0));
            let mut c = Cursor::default();
            assert_eq!(
                p.offer(&mut c, Item(0, 10), &[]),
                Ok(Admission::Granted(0))
            );

            // Hold block 0's writer loan (simulating an in-flight fast-path write).
            let mut held_loan = p.blocks[0]
                .writer
                .loan
                .try_lock()
                .expect("block 0 loan must be free");
            assert!(
                !r.try_seal(),
                "try_seal must return false while a fast-path writer holds block loan"
            );
            assert!(p.is_closed());
            assert!(!p.is_sealed());

            // Commit the in-flight fast-path row and release `loan`.
            held_loan.tx.push(Item(0, 11)).expect("slot available");
            c.left -= 1;
            drop(held_loan);

            assert!(
                r.try_seal(),
                "try_seal must succeed once active fast-path loan drops"
            );
            assert!(p.is_sealed());

            // Subsequent fast-path continuation on the same cursor must refuse immediately.
            assert_eq!(
                p.offer(&mut c, Item(0, 12), &[]),
                Err((Refusal::Closed, Item(0, 12)))
            );
            for stripe in &p.gates {
                assert_eq!(stripe.0.load(Ordering::Acquire) & ACTIVE_MASK, 0);
            }

            let mut drained = Vec::new();
            r.sweep_active(16, true, &mut |items: &[Item], _: &[u8]| {
                drained.extend_from_slice(items);
            });
            assert_eq!(drained, vec![Item(0, 10), Item(0, 11)]);
            assert!(!r.has_pending_data());
        }
    }
}
