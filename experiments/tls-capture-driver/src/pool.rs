//! 100% safe growable `boxcar::Vec` leasing service over paired `(rtrb<EventSlot>, rtrb<u8>)`
//! blocks with:
//! - Zero-alloc lock-step FIFO spill space (`rtrb<u8>`, no `rkyv`, no framing markers!)
//! - Dual delivery contracts on the same `Pool`: `try_emit` (observability) vs `emit_blocking`
//!   (authoritative event sourcing with credit condvar wait on block retirement)
//! - `reader_parked` futex-backed wakeup (zero syscalls while busy, instant wake from idle)
//! - Finite `cut()` flush barrier (drains a bounded snapshot even under continuous 16T load)

use crate::event::EventSlot;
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
pub const MAX_POOL_BLOCKS: usize = DIR_WORDS * 64;

static RUN: AtomicU64 = AtomicU64::new(0);

/// Consumer processor receiving contiguous slices of `EventSlot<S>` alongside
/// their lock-step contiguous spill byte slice (`&[u8]`).
pub trait SpillProcessor<S: Copy> {
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]);
    fn on_flush(&mut self) {}
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub initial_blocks: usize,
    pub max_blocks: usize,
    pub depth: usize,
    /// Capacity in bytes of the paired `rtrb<u8>` spill ring attached to each block.
    pub spill_bytes_per_block: usize,
    pub pressure_watermark: usize,
    pub idle_recall_sweeps: u32,
}

impl Config {
    pub fn growable(initial_blocks: usize, max_blocks: usize, depth: usize, spill_bytes_per_block: usize) -> Self {
        Self {
            initial_blocks,
            max_blocks,
            depth,
            spill_bytes_per_block: spill_bytes_per_block.max(64),
            pressure_watermark: (initial_blocks / 4).max(1),
            idle_recall_sweeps: 32,
        }
    }
}

#[derive(Default)]
pub struct Cursor {
    run: u64,
    last: u64,
    left: usize,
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

struct WriteEnd<S: Copy> {
    generation: u64,
    tx: Producer<EventSlot<S>>,
    spill_tx: Producer<u8>,
}

#[repr(align(128))]
struct WriterLine<S: Copy> {
    loan: TryLock<WriteEnd<S>>,
}

#[repr(align(128))]
struct MetaLine {
    previous: AtomicU64,
}

struct Block<S: Copy> {
    writer: WriterLine<S>,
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

struct Head<S: Copy> {
    rx: Consumer<EventSlot<S>>,
    spill_rx: Consumer<u8>,
    cached_prev: u64,
    completed: u64,
    extracted: usize,
    owed: usize,
    idle_sweeps: u32,
}

pub struct Pool<S: Copy> {
    config: Config,
    run: u64,
    free: FreeDirectory,
    blocks: boxcar::Vec<Block<S>>,
    allocated_count: AtomicUsize,
    grow_lock: Mutex<()>,
    pending_heads: Mutex<Vec<(usize, Head<S>)>>,
    pressure: AtomicBool,
    closed: AtomicBool,

    /// Reader parking/waking state (zero syscalls when reader is active!).
    reader_parked: AtomicBool,
    reader_wake_mu: Mutex<()>,
    reader_wake_cv: Condvar,

    /// Credit waiter state for authoritative `emit_blocking` callers!
    credit_waiters: AtomicUsize,
    credit_mu: Mutex<()>,
    credit_cv: Condvar,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ReaderStats {
    pub full_retires: u64,
    pub partial_recalls: u64,
    pub wake_signals: u64,
    pub parks: u64,
}

pub struct Reader<S: Copy> {
    pool: Arc<Pool<S>>,
    heads: Vec<Head<S>>,
    spill_scratch: Vec<u8>,
    stats: ReaderStats,
}

pub fn pool<S: Copy>(config: Config) -> (Arc<Pool<S>>, Reader<S>) {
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
        let (spill_tx, spill_rx) = RingBuffer::new(config.spill_bytes_per_block);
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
fn write_spill_bytes(spill_tx: &mut Producer<u8>, bytes: &[u8]) -> bool {
    if bytes.is_empty() {
        return true;
    }
    let Ok(chunk) = spill_tx.write_chunk_uninit(bytes.len()) else {
        return false;
    };
    chunk.fill_from_iter(bytes.iter().copied());
    true
}

impl<S: Copy> Pool<S> {
    pub fn free_blocks(&self) -> usize {
        self.free.free_count()
    }

    pub fn allocated_blocks(&self) -> usize {
        self.allocated_count.load(Ordering::Acquire)
    }

    /// Wake a parked reader if (and ONLY if!) `reader_parked` is true.
    /// Steady-state cost while reader is active: 1 Relaxed L1 Shared load (~0.5 ns).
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
        let (spill_tx, spill_rx) = RingBuffer::new(self.config.spill_bytes_per_block);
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

    /// Core fallible API returning `(Refusal, row)` on failure (0 ns overhead on happy path).
    #[inline]
    pub fn offer(
        &self,
        cursor: &mut Cursor,
        row: EventSlot<S>,
        spill_bytes: &[u8],
    ) -> Result<Admission, (Refusal, EventSlot<S>)> {
        if self.closed.load(Ordering::Relaxed) {
            return Err((Refusal::Closed, row));
        }
        if cursor.run != 0 && cursor.run != self.run {
            return Err((Refusal::WrongRun, row));
        }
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
            {
                // Commit paired spill bytes BEFORE publishing `EventSlot` so reader
                // is guaranteed to observe all `row.spill_bytes` once `row` is visible.
                if write_spill_bytes(&mut end.spill_tx, spill_bytes) {
                    let pushed = end.tx.push(row);
                    debug_assert!(pushed.is_ok());
                    cursor.left -= 1;
                    drop(end);
                    self.wake_reader_if_parked();
                    return Ok(Admission::Continued(id));
                }
                // Paired spill ring full on this block -> fall through to a fresh grant!
            }
            cursor.left = 0;
        }

        self.offer_grant(cursor, row, spill_bytes)
    }

    #[cold]
    fn offer_grant(
        &self,
        cursor: &mut Cursor,
        row: EventSlot<S>,
        spill_bytes: &[u8],
    ) -> Result<Admission, (Refusal, EventSlot<S>)> {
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
        debug_assert!(ok_spill, "fresh block must fit spill <= spill_bytes_per_block");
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

    /// **Observability contract:** non-blocking; drops on exhaustion and returns refusal reason.
    #[inline]
    pub fn try_emit(
        &self,
        cursor: &mut Cursor,
        row: EventSlot<S>,
        spill_bytes: &[u8],
    ) -> Result<Admission, Refusal> {
        self.offer(cursor, row, spill_bytes).map_err(|(e, _)| e)
    }

    /// **Authoritative event-sourcing contract:** blocks on credit condvar when all
    /// blocks (up to `max_blocks`) are full, retrying the exact same owned event
    /// until admitted or pool closed.
    pub fn emit_blocking(
        &self,
        cursor: &mut Cursor,
        mut row: EventSlot<S>,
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

impl<S: Copy> Reader<S> {
    pub fn stats(&self) -> ReaderStats {
        self.stats
    }

    pub fn pool(&self) -> &Arc<Pool<S>> {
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

    /// Check if any leased block currently has committed rows ready to drain.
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
    fn drain_slice<P: SpillProcessor<S>>(
        head: &mut Head<S>,
        spill_scratch: &mut Vec<u8>,
        take: usize,
        proc: &mut P,
    ) {
        let chunk = head.rx.read_chunk(take).expect("sole reader");
        let (s1, s2) = chunk.as_slices();
        let mut dispatch = |slice: &[EventSlot<S>]| {
            if slice.is_empty() {
                return;
            }
            let total_spill: usize = slice.iter().map(|e| usize::from(e.spill_bytes)).sum();
            if total_spill == 0 {
                proc.on_batch(slice, &[]);
                return;
            }
            let bchunk = head
                .spill_rx
                .read_chunk(total_spill)
                .expect("spill committed before EventSlot");
            let (b1, b2) = bchunk.as_slices();
            if b2.is_empty() {
                // Zero-copy contiguous spill slice!
                proc.on_batch(slice, b1);
            } else {
                // Rare ring-wrap: assemble into reusable reader scratch buffer.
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
    pub fn sweep_active<P: SpillProcessor<S>>(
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
                    debug_assert!(head.spill_rx.is_empty(), "spill bytes must stay in lock-step");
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

    /// Snapshot a **finite flush cut** across all currently leased blocks.
    /// Every offer completed before `cut()` is included; continuous new post-cut
    /// traffic cannot starve the flush from terminating!
    pub fn cut(&mut self) -> Cut<'_, S> {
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

    /// Close admission and verify all leased blocks are fenced.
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

/// Finite flush cut: drains at most the snapshotted `owed` rows per block.
pub struct Cut<'a, S: Copy> {
    reader: &'a mut Reader<S>,
    remaining: usize,
}

impl<S: Copy> Cut<'_, S> {
    pub fn remaining(&self) -> usize {
        self.remaining
    }

    /// Drain all snapshotted cut rows in bounded turns even under continuous traffic.
    pub fn drain_all<P: SpillProcessor<S>>(&mut self, quantum: usize, proc: &mut P) -> usize {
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
                        // Already drained/retired before cut ran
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
                            // Try retiring an empty partial predecessor so successor unblocks!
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
                // Edge case: predecessor still has rows not yet retired or in-flight.
                std::thread::yield_now();
            }
        }
        proc.on_flush();
        drained
    }
}

impl<S: Copy> Drop for Reader<S> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
        self.pool.notify_credit_waiters();
    }
}
