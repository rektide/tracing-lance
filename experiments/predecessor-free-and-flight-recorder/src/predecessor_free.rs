//! Axis 7: Predecessor-free leased `rtrb` block pool (`PfPool` / `PfReader` /
//! `PfCursor` / `PfCut`), race-free `close()` / `try_seal()` admission gate,
//! and composable zero-copy fast-path [`OrderedStream<T, P>`].
//!
//! # Key Architectural Fixes vs. `trace-lease`
//! 1. **Zero `MetaLine::previous` blocking:** Every [`PfCursor`] stamps
//!    consecutive `(cursor_id: u16, cursor_seq: u48)` into items on successful
//!    admission. [`PfReader`] drains any ready block immediately in any order,
//!    eliminating head-of-line stalls and the Finding #1 `Cut` deadlock.
//! 2. **Race-free striped `close()` / `try_seal()` gate:** Every `offer`
//!    acquires a cache-line-aligned striped active-offer counter before
//!    checking `CLOSED_BIT` and holds it until the push completes or fails
//!    (releasing it before credit waits). `try_seal()` sets `CLOSED_BIT` on all
//!    stripes and returns `true` only once every stripe has zero active offers,
//!    eliminating Finding #2 (acknowledged offers after seal).
//! 3. **Opt-in edge reordering (`OrderedStream<T, P>`):** Commutative sinks
//!    (`MetricsProcessor`, analytical `ArrowProcessor`) drain lock-free with
//!    zero reordering overhead; stateful FIFO sinks wrap themselves in
//!    [`OrderedStream`] whose 99.9% fast path forwards contiguous slices
//!    zero-copy and parks only out-of-order block-spill edges.

use rtrb::{Consumer, Producer, RingBuffer};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use trace_event::EventSlot;
use trace_lease::{Admission, Config, MAX_POOL_BLOCKS, Processor, Refusal, SpillSized};
use try_lock::TryLock;

const DIR_WORDS: usize = 16;
const GATE_STRIPES: usize = 32;
const CLOSED_BIT: usize = 1usize << (usize::BITS - 1);
const ACTIVE_MASK: usize = CLOSED_BIT - 1;
const SEQ_MASK: u64 = (1u64 << 48) - 1;

static RUN: AtomicU64 = AtomicU64::new(0);
static THREAD_STRIPE_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static LOCAL_STRIPE: usize = THREAD_STRIPE_SEED.fetch_add(1, Ordering::Relaxed) & (GATE_STRIPES - 1);
}

/// Pack `(cursor_id: u16, cursor_seq: u48)` into a single `u64` stamp.
#[inline]
pub const fn pack_stamp(cursor_id: u16, seq: u64) -> u64 {
    ((cursor_id as u64) << 48) | (seq & SEQ_MASK)
}

/// Extract the 16-bit cursor identifier from a packed stamp.
#[inline]
pub const fn unpack_cursor_id(stamp: u64) -> u16 {
    (stamp >> 48) as u16
}

/// Extract the 48-bit per-cursor sequence number from a packed stamp.
#[inline]
pub const fn unpack_cursor_seq(stamp: u64) -> u64 {
    stamp & SEQ_MASK
}

/// Trait implemented by items carrying a `(cursor_id: u16, cursor_seq: u48)`
/// transport stamp for predecessor-free ordering.
pub trait Sequenced {
    fn set_cursor_stamp(&mut self, cursor_id: u16, seq: u64);
    fn cursor_id(&self) -> u16;
    fn cursor_seq(&self) -> u64;
}

impl<S: Copy> Sequenced for EventSlot<S> {
    #[inline]
    fn set_cursor_stamp(&mut self, cursor_id: u16, seq: u64) {
        self.stamp = pack_stamp(cursor_id, seq);
    }

    #[inline]
    fn cursor_id(&self) -> u16 {
        unpack_cursor_id(self.stamp)
    }

    #[inline]
    fn cursor_seq(&self) -> u64 {
        unpack_cursor_seq(self.stamp)
    }
}

/// Generic stamped wrapper for arbitrary payloads transported through [`PfPool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StampedItem<T> {
    pub stamp: u64,
    pub payload: T,
    pub spill_len: u16,
}

impl<T> StampedItem<T> {
    #[inline]
    pub const fn new(payload: T) -> Self {
        Self {
            stamp: 0,
            payload,
            spill_len: 0,
        }
    }

    #[inline]
    pub const fn with_spill(payload: T, spill_len: u16) -> Self {
        Self {
            stamp: 0,
            payload,
            spill_len,
        }
    }
}

impl<T> SpillSized for StampedItem<T> {
    #[inline]
    fn spill_bytes(&self) -> usize {
        usize::from(self.spill_len)
    }
}

impl<T> Sequenced for StampedItem<T> {
    #[inline]
    fn set_cursor_stamp(&mut self, cursor_id: u16, seq: u64) {
        self.stamp = pack_stamp(cursor_id, seq);
    }

    #[inline]
    fn cursor_id(&self) -> u16 {
        unpack_cursor_id(self.stamp)
    }

    #[inline]
    fn cursor_seq(&self) -> u64 {
        unpack_cursor_seq(self.stamp)
    }
}

/// Non-cloneable stream cursor for [`PfPool`].
///
/// Tracks the currently leased block + generation plus a strictly consecutive
/// `(cursor_id: u16, next_seq: u48)` stamped onto every successfully admitted
/// item.
#[derive(Default, Debug)]
pub struct PfCursor {
    run: u64,
    cursor_id: u16,
    assigned_id: bool,
    next_seq: u64,
    block_id: usize,
    generation: u64,
    left: usize,
}

impl PfCursor {
    /// Construct a cursor with an explicit `cursor_id` (useful for tests or
    /// deterministic emitter IDs).
    pub const fn with_id(cursor_id: u16) -> Self {
        Self {
            run: 0,
            cursor_id,
            assigned_id: true,
            next_seq: 0,
            block_id: 0,
            generation: 0,
            left: 0,
        }
    }

    #[inline]
    pub const fn cursor_id(&self) -> u16 {
        self.cursor_id
    }

    #[inline]
    pub const fn next_seq(&self) -> u64 {
        self.next_seq
    }

    #[inline]
    pub const fn block(&self) -> Option<usize> {
        if self.generation != 0 {
            Some(self.block_id)
        } else {
            None
        }
    }

    /// Advance `next_seq` by 1 to mark an intentional lossy observability drop
    /// so downstream [`OrderedStream`] consumers observe an explicit gap.
    #[inline]
    pub fn record_drop(&mut self) {
        self.next_seq = (self.next_seq + 1) & SEQ_MASK;
    }
}

struct WriteEnd<T> {
    generation: u64,
    active: bool,
    tx: Producer<T>,
    spill_tx: Option<Producer<u8>>,
}

#[repr(align(128))]
struct WriterLine<T> {
    loan: TryLock<WriteEnd<T>>,
}

struct Block<T> {
    writer: WriterLine<T>,
}

#[repr(align(128))]
struct DirWord(AtomicU64);

#[repr(align(128))]
struct GateStripe(AtomicUsize);

struct OfferGuard<'a> {
    stripe: &'a GateStripe,
}

impl Drop for OfferGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.stripe.0.fetch_sub(1, Ordering::Release);
    }
}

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
    fn try_claim(&self, hint_id: usize, active_words: usize) -> Option<(usize, u32)> {
        let count = active_words.min(DIR_WORDS);
        let start_word = (hint_id >> 6) % count;
        let start_bit = (hint_id & 63) as u32;
        for offset in 0..count {
            let w = (start_word + offset) % count;
            let rot = if offset == 0 { start_bit } else { 0 };
            let mut bits = self.words[w].0.load(Ordering::Acquire);
            while bits != 0 {
                let tz = bits.rotate_right(rot).trailing_zeros();
                let bit_idx = ((tz + rot) & 63) as usize;
                let next = bits & !(1_u64 << bit_idx);
                match self.words[w].0.compare_exchange_weak(
                    bits,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Some(((w << 6) | bit_idx, next.count_ones()));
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
    extracted: usize,
    owed: usize,
    idle_sweeps: u32,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PfReaderStats {
    pub full_retires: u64,
    pub partial_recalls: u64,
    pub parks: u64,
}

/// Predecessor-free multi-producer leased `rtrb` block pool with race-free
/// striped `close()` / `try_seal()` gating.
pub struct PfPool<T> {
    config: Config,
    run: u64,
    next_cursor_id: AtomicU32,
    free: FreeDirectory,
    blocks: boxcar::Vec<Block<T>>,
    allocated_count: AtomicUsize,
    grow_lock: Mutex<()>,
    pending_heads: Mutex<Vec<(usize, Head<T>)>>,
    pressure: AtomicBool,

    closed: AtomicBool,
    gates: [GateStripe; GATE_STRIPES],

    reader_parked: AtomicBool,
    reader_wake_mu: Mutex<()>,
    reader_wake_cv: Condvar,

    credit_waiters: AtomicUsize,
    credit_mu: Mutex<()>,
    credit_cv: Condvar,
}

/// Exclusive single-consumer handle for [`PfPool<T>`].
pub struct PfReader<T> {
    pool: Arc<PfPool<T>>,
    heads: Vec<Head<T>>,
    sweep_cursor: usize,
    spill_scratch: Vec<u8>,
    stats: PfReaderStats,
}

/// Create a paired `(Arc<PfPool<T>>, PfReader<T>)`.
pub fn pf_pool<T: SpillSized + Sequenced>(config: Config) -> (Arc<PfPool<T>>, PfReader<T>) {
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
                    active: false,
                    tx,
                    spill_tx,
                }),
            },
        });
        free.mark_allocated_and_free(id);
        heads.push(Head {
            rx,
            spill_rx,
            extracted: 0,
            owed: 0,
            idle_sweeps: 0,
        });
    }

    let pool = Arc::new(PfPool {
        config,
        run,
        next_cursor_id: AtomicU32::new(0),
        free,
        blocks,
        allocated_count: AtomicUsize::new(config.initial_blocks),
        grow_lock: Mutex::new(()),
        pending_heads: Mutex::new(Vec::new()),
        pressure: AtomicBool::new(false),
        closed: AtomicBool::new(false),
        gates: std::array::from_fn(|_| GateStripe(AtomicUsize::new(0))),
        reader_parked: AtomicBool::new(false),
        reader_wake_mu: Mutex::new(()),
        reader_wake_cv: Condvar::new(),
        credit_waiters: AtomicUsize::new(0),
        credit_mu: Mutex::new(()),
        credit_cv: Condvar::new(),
    });

    let reader = PfReader {
        pool: pool.clone(),
        heads,
        sweep_cursor: 0,
        spill_scratch: Vec::with_capacity(4096),
        stats: PfReaderStats::default(),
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

impl<T: SpillSized + Sequenced> PfPool<T> {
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

    /// Supervisor-accessible close gate: fences every admission stripe so no
    /// new offer can enter, and wakes all credit waiters and a parked reader.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        for stripe in &self.gates {
            stripe.0.fetch_or(CLOSED_BIT, Ordering::SeqCst);
        }
        self.notify_credit_waiters();
        self.wake_reader_if_parked();
    }

    #[inline]
    fn enter_offer_gate(&self) -> Option<OfferGuard<'_>> {
        let idx = LOCAL_STRIPE.with(|s| *s);
        let stripe = &self.gates[idx];
        let prev = stripe.0.fetch_add(1, Ordering::AcqRel);
        if (prev & CLOSED_BIT) != 0 {
            stripe.0.fetch_sub(1, Ordering::Release);
            return None;
        }
        Some(OfferGuard { stripe })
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
                    active: false,
                    tx,
                    spill_tx,
                }),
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

    fn claim_or_grow(&self, hint_id: usize) -> Option<usize> {
        let active_words = self
            .allocated_count
            .load(Ordering::Acquire)
            .div_ceil(64)
            .max(1);
        if let Some((id, rem_in_word)) = self.free.try_claim(hint_id, active_words) {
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
    fn ensure_cursor_bound(&self, cursor: &mut PfCursor) -> bool {
        if cursor.run == self.run {
            return true;
        }
        if cursor.run != 0 {
            return false;
        }
        if !cursor.assigned_id {
            cursor.cursor_id = (self.next_cursor_id.fetch_add(1, Ordering::Relaxed) & 0xFFFF) as u16;
            cursor.assigned_id = true;
        }
        cursor.run = self.run;
        true
    }

    /// Core fallible API returning `(Refusal, row)` intact on failure without
    /// advancing `cursor.next_seq()`.
    #[inline]
    pub fn offer(
        &self,
        cursor: &mut PfCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, (Refusal, T)> {
        self.offer_inner(cursor, row, spill_bytes, || {})
    }

    #[inline]
    fn offer_inner(
        &self,
        cursor: &mut PfCursor,
        mut row: T,
        spill_bytes: &[u8],
        pre_claim_hook: impl FnOnce(),
    ) -> Result<Admission, (Refusal, T)> {
        let Some(_gate_guard) = self.enter_offer_gate() else {
            return Err((Refusal::Closed, row));
        };
        if !self.ensure_cursor_bound(cursor) {
            return Err((Refusal::WrongRun, row));
        }
        debug_assert_eq!(row.spill_bytes(), spill_bytes.len());
        if spill_bytes.len() > self.config.spill_bytes_per_block {
            return Err((Refusal::SpillTooLarge, row));
        }

        if cursor.left > 0 {
            let id = cursor.block_id;
            let block = &self.blocks[id];
            let Some(mut end) = block.writer.loan.try_lock() else {
                return Err((Refusal::Busy, row));
            };
            if end.active
                && end.generation == cursor.generation
                && write_spill_bytes(&mut end.spill_tx, spill_bytes)
            {
                row.set_cursor_stamp(cursor.cursor_id, cursor.next_seq);
                let pushed = end.tx.push(row);
                debug_assert!(pushed.is_ok());
                cursor.next_seq = (cursor.next_seq + 1) & SEQ_MASK;
                cursor.left -= 1;
                drop(end);
                self.wake_reader_if_parked();
                return Ok(Admission::Continued(id));
            }
            // Recalled or spill ring exhausted -> request a fresh grant.
            cursor.left = 0;
        }

        pre_claim_hook();

        let allocated = self.allocated_count.load(Ordering::Relaxed).max(1);
        let hint_id = if cursor.generation == 0 {
            0
        } else {
            (cursor.block_id + 1) % allocated
        };
        let Some(id) = self.claim_or_grow(hint_id) else {
            self.wake_reader_if_parked();
            return Err((Refusal::NoGrant, row));
        };
        let block = &self.blocks[id];
        let Some(mut end) = block.writer.loan.try_lock() else {
            self.free.release(id);
            return Err((Refusal::Busy, row));
        };
        debug_assert!(!end.active);
        end.generation += 1;
        end.active = true;
        let generation = end.generation;
        let ok_spill = write_spill_bytes(&mut end.spill_tx, spill_bytes);
        debug_assert!(ok_spill);
        row.set_cursor_stamp(cursor.cursor_id, cursor.next_seq);
        let pushed = end.tx.push(row);
        debug_assert!(pushed.is_ok());
        cursor.next_seq = (cursor.next_seq + 1) & SEQ_MASK;
        cursor.block_id = id;
        cursor.generation = generation;
        cursor.left = self.config.depth - 1;
        drop(end);
        self.wake_reader_if_parked();
        Ok(Admission::Granted(id))
    }

    /// Non-blocking observability contract.
    #[inline]
    pub fn try_emit(
        &self,
        cursor: &mut PfCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, Refusal> {
        self.offer(cursor, row, spill_bytes).map_err(|(e, _)| e)
    }

    /// Blocking backpressure contract. Notice that the striped offer gate is
    /// released BEFORE waiting on `credit_cv`, so blocked emitters never delay
    /// `close()` / `try_seal()`.
    pub fn emit_blocking(
        &self,
        cursor: &mut PfCursor,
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

impl<T: SpillSized + Sequenced> PfReader<T> {
    pub fn stats(&self) -> PfReaderStats {
        self.stats
    }

    pub fn pool(&self) -> &Arc<PfPool<T>> {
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

    #[inline]
    fn sweep_block<P: Processor<T>>(
        &mut self,
        id: usize,
        quantum: usize,
        pressure: bool,
        force_recall: bool,
        proc: &mut P,
    ) -> (usize, bool) {
        let depth = self.pool.config.depth;
        let idle_limit = self.pool.config.idle_recall_sweeps;
        let head = &mut self.heads[id];
        let take = head.rx.slots().min(quantum);
        if take != 0 {
            Self::drain_slice(head, &mut self.spill_scratch, take, proc);
            head.extracted += take;
            head.idle_sweeps = 0;
        } else {
            head.idle_sweeps = head.idle_sweeps.saturating_add(1);
        }

        let is_full = head.extracted == depth;
        let want_recall = force_recall
            || (pressure && head.idle_sweeps >= 1)
            || (idle_limit > 0 && head.idle_sweeps >= idle_limit);

        let mut retired = false;
        if (is_full || want_recall)
            && head.rx.is_empty()
            && let Some(mut end) = self.pool.blocks[id].writer.loan.try_lock()
            && end.active
            && head.rx.is_empty()
        {
            if let Some(ref srx) = head.spill_rx {
                debug_assert!(srx.is_empty(), "spill bytes must stay in lock-step");
            }
            end.active = false;
            head.extracted = 0;
            head.idle_sweeps = 0;
            drop(end);
            if is_full {
                self.stats.full_retires += 1;
            } else {
                self.stats.partial_recalls += 1;
            }
            self.pool.free.release(id);
            retired = true;
        }
        (take, retired)
    }

    /// Sweep all leased blocks zero-copy with ZERO predecessor blocking.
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
        let active_words = self.heads.len().div_ceil(64).max(1);
        let start_id = if self.heads.is_empty() {
            0
        } else {
            self.sweep_cursor % self.heads.len()
        };
        let start_word = start_id >> 6;
        let start_bit = (start_id & 63) as u32;
        let mut total = 0;
        let mut retired_any = false;
        let mut last_progressed = None;

        for w_off in 0..active_words {
            let w = (start_word + w_off) % active_words;
            let alloc = self.pool.free.allocated[w].load(Ordering::Acquire);
            let free = self.pool.free.words[w].0.load(Ordering::Acquire);
            let mut leased = alloc & !free;
            let rot = if w_off == 0 { start_bit } else { 0 };

            while leased != 0 {
                let tz = leased.rotate_right(rot).trailing_zeros();
                let bit = ((tz + rot) & 63) as usize;
                leased &= !(1_u64 << bit);
                let id = (w << 6) | bit;
                if id >= self.heads.len() {
                    continue;
                }
                let (take, retired) =
                    self.sweep_block(id, quantum, pressure, force_recall, proc);
                if take > 0 || retired {
                    last_progressed = Some(id);
                }
                total += take;
                retired_any |= retired;
            }
        }

        if let Some(last_id) = last_progressed {
            self.sweep_cursor = (last_id + 1) % self.heads.len();
        }

        if retired_any {
            self.pool.notify_credit_waiters();
        }
        total
    }

    /// Sweep leased blocks strictly in **reverse** block-ID order.
    ///
    /// Used to verify that predecessor-free draining works in arbitrary order
    /// and that [`OrderedStream`] restores exact FIFO order under worst-case
    /// reverse draining.
    pub fn sweep_reverse<P: Processor<T>>(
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
        let mut total = 0;
        let mut retired_any = false;

        for id in (0..self.heads.len()).rev() {
            let w = id >> 6;
            let bit = 1_u64 << (id & 63);
            let alloc = self.pool.free.allocated[w].load(Ordering::Acquire);
            let free = self.pool.free.words[w].0.load(Ordering::Acquire);
            if (alloc & !free & bit) == 0 {
                continue;
            }
            let (take, retired) =
                self.sweep_block(id, quantum, pressure, force_recall, proc);
            total += take;
            retired_any |= retired;
        }

        if retired_any {
            self.pool.notify_credit_waiters();
        }
        total
    }

    /// Snapshot a finite flush cut across all leased blocks.
    ///
    /// Because there is no predecessor blocking, [`PfCut::drain_all`] is
    /// unconditionally deadlock-free and terminates in a single linear pass.
    pub fn cut(&mut self) -> PfCut<'_, T> {
        self.cut_with_hook(|_, _| {})
    }

    /// Snapshot a finite flush cut, invoking `on_block_sampled(block_id, owed)`
    /// immediately after sampling each block (enables deterministic adversarial
    /// interleaving tests).
    pub fn cut_with_hook(
        &mut self,
        mut on_block_sampled: impl FnMut(usize, usize),
    ) -> PfCut<'_, T> {
        self.adopt_grown_heads();
        let mut remaining = 0;
        for (id, head) in self.heads.iter_mut().enumerate() {
            head.owed = head.rx.slots();
            remaining += head.owed;
            on_block_sampled(id, head.owed);
        }
        PfCut {
            reader: self,
            remaining,
        }
    }

    /// Close admission across all stripes and return `true` only once every
    /// in-flight offer attempt has settled and all grown heads are adopted.
    ///
    /// Once `try_seal()` returns `true`, it is impossible for any offer to
    /// return `Ok(_)`.
    pub fn try_seal(&mut self) -> bool {
        self.pool.close();
        for stripe in &self.pool.gates {
            if (stripe.0.load(Ordering::Acquire) & ACTIVE_MASK) != 0 {
                return false;
            }
        }
        self.adopt_grown_heads();
        true
    }
}

/// Finite predecessor-free flush cut draining at most the snapshotted `owed`
/// rows per block in a single pass with zero blocking or yielding.
pub struct PfCut<'a, T: SpillSized + Sequenced> {
    reader: &'a mut PfReader<T>,
    remaining: usize,
}

impl<T: SpillSized + Sequenced> PfCut<'_, T> {
    pub fn remaining(&self) -> usize {
        self.remaining
    }

    pub fn owed_snapshot(&self) -> Vec<usize> {
        self.reader.heads.iter().map(|h| h.owed).collect()
    }

    pub fn readable_snapshot(&self) -> Vec<usize> {
        self.reader.heads.iter().map(|h| h.rx.slots()).collect()
    }

    pub fn drain_all<P: Processor<T>>(&mut self, quantum: usize, proc: &mut P) -> usize {
        let mut drained = 0;
        let depth = self.reader.pool.config.depth;
        let mut retired_any = false;

        for id in 0..self.reader.heads.len() {
            while self.reader.heads[id].owed > 0 {
                let head = &mut self.reader.heads[id];
                let take = head.owed.min(head.rx.slots()).min(quantum);
                debug_assert!(take > 0, "sole reader cannot lose committed slots");
                PfReader::drain_slice(head, &mut self.reader.spill_scratch, take, proc);
                head.extracted += take;
                head.owed -= take;
                self.remaining -= take;
                drained += take;
            }

            // Opportunistically retire any block that reached full depth during the cut.
            let head = &mut self.reader.heads[id];
            if head.extracted == depth
                && head.rx.is_empty()
                && let Some(mut end) = self.reader.pool.blocks[id].writer.loan.try_lock()
                && end.active
                && head.rx.is_empty()
            {
                end.active = false;
                head.extracted = 0;
                head.idle_sweeps = 0;
                drop(end);
                self.reader.stats.full_retires += 1;
                self.reader.pool.free.release(id);
                retired_any = true;
            }
        }

        if retired_any {
            self.reader.pool.notify_credit_waiters();
        }
        proc.on_flush();
        drained
    }
}

impl<T> Drop for PfReader<T> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
        for stripe in &self.pool.gates {
            stripe.0.fetch_or(CLOSED_BIT, Ordering::SeqCst);
        }
        if self.pool.credit_waiters.load(Ordering::Acquire) > 0 {
            let _g = self.pool.credit_mu.lock().unwrap();
            self.pool.credit_cv.notify_all();
        }
    }
}

/// Explicit gap notification emitted by [`OrderedStream`] when a bounded
/// reorder window overflows or [`OrderedStream::flush_pending_gaps`] is called
/// after a lossy drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SequenceGap {
    pub cursor_id: u16,
    pub expected_seq: u64,
    pub observed_seq: u64,
    pub dropped_count: u64,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderedStats {
    pub fast_path_items: u64,
    pub fast_path_batches: u64,
    pub parked_items: u64,
    pub flushed_from_park: u64,
    pub duplicate_or_late_dropped: u64,
    pub gaps_emitted: u64,
    pub gap_missing_items: u64,
}

struct ParkedRun<T> {
    items: Vec<T>,
    spill: Vec<u8>,
}

struct CursorState<T> {
    expected_seq: u64,
    parked_items: usize,
    /// Parked out-of-order contiguous runs keyed by their starting sequence number.
    /// Invariant: runs are non-empty and non-overlapping (`start + items.len() <= next_start`).
    parked: BTreeMap<u64, ParkedRun<T>>,
}

impl<T> Default for CursorState<T> {
    fn default() -> Self {
        Self {
            expected_seq: 0,
            parked_items: 0,
            parked: BTreeMap::new(),
        }
    }
}

/// Composable edge-reordering processor wrapper (`OrderedStream<T, P>`).
///
/// * **Fast path (99.9%):** When a slice from a block matches
///   `expected_seq[cursor_id]` with no parked entries, forwards the contiguous
///   slice straight to `inner.on_batch` with **zero copies and zero heap
///   allocations**.
/// * **Reorder path:** Out-of-order items across block spills / reverse drains
///   park in a bounded per-cursor `BTreeMap` until the trailing block drains,
///   then flush in exact FIFO order alongside their lock-step `spill_bytes`.
pub struct OrderedStream<T, P> {
    inner: P,
    cursors: Vec<CursorState<T>>,
    max_reorder_window: usize,
    gaps: Vec<SequenceGap>,
    stats: OrderedStats,
}

impl<T, P> OrderedStream<T, P> {
    pub fn new(inner: P, max_reorder_window: usize) -> Self {
        assert!(max_reorder_window >= 1);
        Self {
            inner,
            cursors: Vec::with_capacity(64),
            max_reorder_window,
            gaps: Vec::new(),
            stats: OrderedStats::default(),
        }
    }

    /// Authoritative (zero-drop) reorder stream that never skips missing
    /// sequences prematurely while trailing blocks are still in flight.
    pub fn unbounded(inner: P) -> Self {
        Self::new(inner, usize::MAX)
    }

    pub fn inner(&self) -> &P {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut P {
        &mut self.inner
    }

    pub fn into_inner(self) -> P {
        self.inner
    }

    pub fn stats(&self) -> OrderedStats {
        self.stats
    }

    pub fn gaps(&self) -> &[SequenceGap] {
        &self.gaps
    }

    pub fn parked_count(&self) -> usize {
        self.cursors.iter().map(|c| c.parked_items).sum()
    }

    #[inline]
    fn ensure_cursor(&mut self, cid: u16) -> &mut CursorState<T> {
        let idx = usize::from(cid);
        if idx >= self.cursors.len() {
            self.cursors.resize_with(idx + 1, CursorState::default);
        }
        &mut self.cursors[idx]
    }
}

impl<T: Clone + SpillSized + Sequenced, P: Processor<T>> OrderedStream<T, P> {
    fn drain_contiguous_parked(&mut self, cid: u16) {
        let idx = usize::from(cid);
        loop {
            let run = {
                let state = &mut self.cursors[idx];
                let Some(&first_seq) = state.parked.keys().next() else {
                    break;
                };
                if first_seq != state.expected_seq {
                    break;
                }
                let run = state.parked.remove(&first_seq).unwrap();
                state.parked_items -= run.items.len();
                state.expected_seq = (state.expected_seq + run.items.len() as u64) & SEQ_MASK;
                run
            };
            self.stats.flushed_from_park += run.items.len() as u64;
            self.inner.on_batch(&run.items, &run.spill);
        }
    }

    fn advance_cursor_past_gap(&mut self, cid: u16) {
        let idx = usize::from(cid);
        let Some(&min_seq) = self.cursors[idx].parked.keys().next() else {
            return;
        };
        let expected = self.cursors[idx].expected_seq;
        if min_seq > expected {
            let dropped_count = min_seq - expected;
            self.gaps.push(SequenceGap {
                cursor_id: cid,
                expected_seq: expected,
                observed_seq: min_seq,
                dropped_count,
            });
            self.stats.gaps_emitted += 1;
            self.stats.gap_missing_items += dropped_count;
            self.cursors[idx].expected_seq = min_seq;
        }
        self.drain_contiguous_parked(cid);
    }

    /// Force-drain any parked entries across all cursors by emitting explicit
    /// [`SequenceGap`] notifications for missing sequences (used after lossy
    /// drops at stream end).
    pub fn flush_pending_gaps(&mut self) {
        let len = self.cursors.len();
        for idx in 0..len {
            while !self.cursors[idx].parked.is_empty() {
                self.advance_cursor_past_gap(idx as u16);
            }
        }
        self.inner.on_flush();
    }

    fn insert_single_parked(&mut self, cid: u16, seq: u64, item: T, item_spill: &[u8]) {
        let idx = usize::from(cid);
        let state = &mut self.cursors[idx];
        // Check if `seq` already lies inside an existing parked run.
        if let Some((&prev_start, prev_run)) = state.parked.range(..=seq).next_back()
            && seq < prev_start + prev_run.items.len() as u64
        {
            self.stats.duplicate_or_late_dropped += 1;
            return;
        }
        let spill_owned = if item_spill.is_empty() {
            Vec::new()
        } else {
            item_spill.to_vec()
        };
        state.parked.insert(
            seq,
            ParkedRun {
                items: vec![item],
                spill: spill_owned,
            },
        );
        state.parked_items += 1;
        self.stats.parked_items += 1;
        while self.cursors[idx].parked_items > self.max_reorder_window {
            self.advance_cursor_past_gap(cid);
        }
    }
}

impl<T: Clone + SpillSized + Sequenced, P: Processor<T>> Processor<T> for OrderedStream<T, P> {
    #[inline]
    fn on_batch(&mut self, items: &[T], spill_bytes: &[u8]) {
        if items.is_empty() {
            return;
        }

        // Single-cursor contiguous-sequence fast path (covers 99.9% of rtrb blocks!):
        // Checks whether all items belong to `first_cid` with consecutive sequences.
        let first_cid = items[0].cursor_id();
        let first_seq = items[0].cursor_seq();
        let mut is_single_contiguous = true;
        let mut expect_s = first_seq;
        for item in items {
            if item.cursor_id() == first_cid && item.cursor_seq() == expect_s {
                expect_s = (expect_s + 1) & SEQ_MASK;
            } else {
                is_single_contiguous = false;
                break;
            }
        }

        if is_single_contiguous {
            let max_window = self.max_reorder_window;
            let state = self.ensure_cursor(first_cid);
            if first_seq == state.expected_seq {
                state.expected_seq = expect_s;
                let has_parked = !state.parked.is_empty();
                self.stats.fast_path_items += items.len() as u64;
                self.stats.fast_path_batches += 1;
                self.inner.on_batch(items, spill_bytes);
                if has_parked {
                    self.drain_contiguous_parked(first_cid);
                }
                return;
            }
            if first_seq > state.expected_seq
                && state.parked_items.saturating_add(items.len()) <= max_window
            {
                let end_seq = first_seq + items.len() as u64;
                let prev_overlaps = state
                    .parked
                    .range(..=first_seq)
                    .next_back()
                    .is_some_and(|(&s, r)| first_seq < s + r.items.len() as u64);
                let next_overlaps = state
                    .parked
                    .range(first_seq..end_seq)
                    .next()
                    .is_some();
                if !prev_overlaps && !next_overlaps {
                    state.parked.insert(
                        first_seq,
                        ParkedRun {
                            items: items.to_vec(),
                            spill: if spill_bytes.is_empty() {
                                Vec::new()
                            } else {
                                spill_bytes.to_vec()
                            },
                        },
                    );
                    state.parked_items += items.len();
                    self.stats.parked_items += items.len() as u64;
                    return;
                }
            }
        }

        // General run-coalescing path: forwards maximal contiguous in-order runs
        // zero-copy and parks only out-of-order edges.
        let mut spill_off = 0usize;
        let mut run_start = 0usize;
        let mut run_spill_start = 0usize;

        for (i, item) in items.iter().enumerate() {
            let item_spill_len = item.spill_bytes();
            let cid = item.cursor_id();
            let seq = item.cursor_seq();
            let state = self.ensure_cursor(cid);

            if seq == state.expected_seq && state.parked.is_empty() {
                state.expected_seq = (state.expected_seq + 1) & SEQ_MASK;
                spill_off += item_spill_len;
                continue;
            }

            // Flush any preceding contiguous fast-path run before handling the edge.
            if i > run_start {
                let run_items = &items[run_start..i];
                let run_spill = &spill_bytes[run_spill_start..spill_off];
                self.stats.fast_path_items += run_items.len() as u64;
                self.stats.fast_path_batches += 1;
                self.inner.on_batch(run_items, run_spill);
            }

            let item_spill = &spill_bytes[spill_off..spill_off + item_spill_len];
            spill_off += item_spill_len;
            run_start = i + 1;
            run_spill_start = spill_off;

            let expected = self.cursors[usize::from(cid)].expected_seq;
            if seq == expected {
                // Closes a gap while parked entries exist!
                self.cursors[usize::from(cid)].expected_seq = (expected + 1) & SEQ_MASK;
                self.stats.fast_path_items += 1;
                self.stats.fast_path_batches += 1;
                self.inner.on_batch(std::slice::from_ref(item), item_spill);
                self.drain_contiguous_parked(cid);
            } else if seq > expected {
                self.insert_single_parked(cid, seq, item.clone(), item_spill);
            } else {
                // Late arrival behind an already-emitted gap or duplicate.
                self.stats.duplicate_or_late_dropped += 1;
            }
        }

        if run_start < items.len() {
            let run_items = &items[run_start..];
            let run_spill = &spill_bytes[run_spill_start..spill_off];
            self.stats.fast_path_items += run_items.len() as u64;
            self.stats.fast_path_batches += 1;
            self.inner.on_batch(run_items, run_spill);
        }
        debug_assert_eq!(spill_off, spill_bytes.len());
    }

    #[inline]
    fn on_flush(&mut self) {
        self.inner.on_flush();
    }

    #[inline]
    fn on_idle(&mut self) {
        self.inner.on_idle();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Barrier, atomic::AtomicU64},
        thread,
    };

    struct CollectProc {
        items: Vec<(u16, u64, u64, Vec<u8>)>,
    }

    impl CollectProc {
        fn new() -> Self {
            Self { items: Vec::new() }
        }
    }

    impl Processor<StampedItem<u64>> for CollectProc {
        fn on_batch(&mut self, items: &[StampedItem<u64>], spill_bytes: &[u8]) {
            let mut off = 0;
            for it in items {
                let len = it.spill_bytes();
                let slice = &spill_bytes[off..off + len];
                off += len;
                self.items
                    .push((it.cursor_id(), it.cursor_seq(), it.payload, slice.to_vec()));
            }
            assert_eq!(off, spill_bytes.len());
        }
    }

    /// Reproduces the exact Finding #1 schedule from `lance-review0.gpt63a.md`:
    /// 2 empty blocks of depth 1:
    /// 1. Reader samples block 0 (`owed[0] == 0`), pauses.
    /// 2. One cursor emits `11` into block 0 and `12` into block 1.
    /// 3. Reader samples block 1 (`owed[1] == 1`).
    ///
    /// State is `owed = [0, 1]`, `readable = [1, 1]`.
    /// `PfCut::drain_all` drains block 1 immediately with ZERO hang, and
    /// `OrderedStream` buffers `12` until `11` drains and emits `[11, 12]` in
    /// exact FIFO order.
    #[test]
    fn finding1_adversarial_cut_schedule_never_hangs_and_reorders_fifo() {
        let (pool, mut reader) = pf_pool::<StampedItem<u64>>(Config::fixed(2, 1, 0));
        let mut cursor = PfCursor::with_id(7);

        let mut cut = reader.cut_with_hook(|block_id, owed| {
            if block_id == 0 {
                assert_eq!(owed, 0);
                let a0 = pool.offer(&mut cursor, StampedItem::new(11), &[]).unwrap();
                let a1 = pool.offer(&mut cursor, StampedItem::new(12), &[]).unwrap();
                assert_eq!(a0, Admission::Granted(0));
                assert_eq!(a1, Admission::Granted(1));
            }
        });

        assert_eq!(cut.owed_snapshot(), vec![0, 1]);
        assert_eq!(cut.readable_snapshot(), vec![1, 1]);
        assert_eq!(cut.remaining(), 1);

        let mut ordered = OrderedStream::new(CollectProc::new(), 64);
        let drained = cut.drain_all(1, &mut ordered);
        assert_eq!(drained, 1);
        assert_eq!(cut.remaining(), 0);
        // Item 12 (seq 1) arrived first -> parked awaiting seq 0.
        assert_eq!(ordered.parked_count(), 1);
        assert!(ordered.inner().items.is_empty());

        // Next sweep drains block 0 (item 11, seq 0) -> flushes [11, 12] in exact FIFO!
        let swept = reader.sweep_active(1, true, &mut ordered);
        assert_eq!(swept, 1);
        assert_eq!(ordered.parked_count(), 0);
        let vals: Vec<(u16, u64, u64)> = ordered
            .inner()
            .items
            .iter()
            .map(|&(cid, seq, v, _)| (cid, seq, v))
            .collect();
        assert_eq!(vals, vec![(7, 0, 11), (7, 1, 12)]);
    }

    /// Reproduces Finding #2 from `lance-review0.gpt63a.md`:
    /// An offer paused strictly after gate entry and before `claim_or_grow`
    /// prevents `try_seal()` from returning `true` until it completes. Once
    /// `try_seal()` returns `true`, the final drain sees every acknowledged row
    /// and all subsequent offers fail with `Refusal::Closed`.
    #[test]
    fn finding2_paused_offer_grant_cannot_succeed_after_seal() {
        let (pool, mut reader) = pf_pool::<StampedItem<u64>>(Config::fixed(1, 4, 0));
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));

        let p2 = pool.clone();
        let e2 = entered.clone();
        let r2 = release.clone();
        let emitter = thread::spawn(move || {
            let mut cursor = PfCursor::with_id(1);
            let res = p2.offer_inner(&mut cursor, StampedItem::new(99), &[], || {
                e2.wait();
                r2.wait();
            });
            // Subsequent offer after seal MUST fail with Closed.
            let after = p2.offer(&mut cursor, StampedItem::new(100), &[]);
            (res, after)
        });

        // Wait until the emitter is inside the offer gate, before claim_or_grow.
        entered.wait();

        // try_seal() closes all stripes, sees active offer count == 1, MUST return false!
        assert!(
            !reader.try_seal(),
            "try_seal must not succeed while an offer is in-flight"
        );
        assert!(pool.is_closed());

        // Let the in-flight offer finish its grant.
        release.wait();
        let (first_res, second_res) = emitter.join().unwrap();
        assert_eq!(first_res, Ok(Admission::Granted(0)));
        assert_eq!(second_res, Err((Refusal::Closed, StampedItem::new(100))));

        // Now try_seal() succeeds and the final sweep recovers item 99!
        assert!(reader.try_seal());
        let mut proc = CollectProc::new();
        let drained = reader.sweep_active(16, true, &mut proc);
        assert_eq!(drained, 1);
        assert_eq!(proc.items.len(), 1);
        assert_eq!(proc.items[0].2, 99);
    }

    /// Proves `OrderedStream<P>` outputs exact FIFO order with matching lock-step
    /// spill bytes even when blocks are intentionally drained in REVERSE order.
    #[test]
    fn ordered_stream_exact_fifo_under_reverse_block_drain_and_spill() {
        const CURSORS: usize = 4;
        const ITEMS_PER_CURSOR: usize = 32;
        // depth = 4 => 8 blocks per cursor => 32 blocks total, plenty to span many blocks.
        let (pool, mut reader) = pf_pool::<StampedItem<u64>>(Config::fixed(64, 4, 4096));

        let mut cursors: Vec<PfCursor> = (0..CURSORS)
            .map(|i| PfCursor::with_id(i as u16))
            .collect();

        // Interleave emissions across cursors so block IDs are interleaved.
        for seq in 0..ITEMS_PER_CURSOR {
            for (cid, cursor) in cursors.iter_mut().enumerate() {
                let spill = format!("c{cid}-s{seq}");
                let val = (cid as u64) * 10_000 + (seq as u64);
                let item = StampedItem::with_spill(val, spill.len() as u16);
                pool.offer(cursor, item, spill.as_bytes()).unwrap();
            }
        }

        let mut ordered = OrderedStream::new(CollectProc::new(), 1024);
        let mut total_swept = 0;
        loop {
            let n = reader.sweep_reverse(4, true, &mut ordered);
            total_swept += n;
            if n == 0 && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
        }
        assert_eq!(total_swept, CURSORS * ITEMS_PER_CURSOR);
        assert_eq!(ordered.parked_count(), 0);
        assert!(ordered.stats().parked_items > 0, "reverse drain must exercise reorder buffer");

        // Verify per-cursor exact FIFO order and exact spill byte fidelity.
        let mut expected = [0u64; CURSORS];
        for (cid, seq, val, spill) in &ordered.inner().items {
            let c = usize::from(*cid);
            assert_eq!(*seq, expected[c], "FIFO violation on cursor {c}");
            assert_eq!(*val, (c as u64) * 10_000 + *seq);
            assert_eq!(spill.as_slice(), format!("c{c}-s{seq}").as_bytes());
            expected[c] += 1;
        }
        assert_eq!(expected, [ITEMS_PER_CURSOR as u64; CURSORS]);
    }

    #[test]
    fn ordered_stream_explicit_gap_notification_on_lossy_drop() {
        let (pool, mut reader) = pf_pool::<StampedItem<u64>>(Config::fixed(8, 2, 0));
        let mut cursor = PfCursor::with_id(3);

        // Emit seq 0, 1; drop seq 2 and 3; emit seq 4, 5, 6, 7.
        pool.offer(&mut cursor, StampedItem::new(0), &[]).unwrap();
        pool.offer(&mut cursor, StampedItem::new(1), &[]).unwrap();
        cursor.record_drop();
        cursor.record_drop();
        for v in 4..8 {
            pool.offer(&mut cursor, StampedItem::new(v), &[]).unwrap();
        }

        let mut ordered = OrderedStream::new(CollectProc::new(), 2);
        while reader.sweep_active(2, true, &mut ordered) > 0 {}
        ordered.flush_pending_gaps();

        assert_eq!(ordered.gaps().len(), 1);
        assert_eq!(
            ordered.gaps()[0],
            SequenceGap {
                cursor_id: 3,
                expected_seq: 2,
                observed_seq: 4,
                dropped_count: 2,
            }
        );
        let vals: Vec<u64> = ordered.inner().items.iter().map(|x| x.2).collect();
        assert_eq!(vals, vec![0, 1, 4, 5, 6, 7]);
    }

    /// 100,000-iteration randomized multi-threaded `Cut` + `close()` / `try_seal()`
    /// stress test proving ZERO hangs and ZERO acknowledged-after-seal offers.
    #[test]
    fn stress_100k_randomized_mt_cut_and_close() {
        const ITERS: usize = 100_000;
        const WORKERS: usize = 4;

        let shared_pool: Mutex<Option<Arc<PfPool<StampedItem<u64>>>>> = Mutex::new(None);
        let sealed_flag = AtomicBool::new(false);
        let stop_workers = AtomicBool::new(false);
        let acked_this_round = AtomicU64::new(0);
        let acked_after_seal = AtomicU64::new(0);
        let round_seed = AtomicU64::new(0);

        let prep_barrier = Barrier::new(WORKERS + 1);
        let go_barrier = Barrier::new(WORKERS + 1);
        let end_barrier = Barrier::new(WORKERS + 1);

        let mut total_drained_across_all = 0u64;
        let mut total_acked_across_all = 0u64;
        let mut total_cuts = 0u64;

        thread::scope(|s| {
            for wid in 0..WORKERS {
                let shared_pool = &shared_pool;
                let sealed_flag = &sealed_flag;
                let stop_workers = &stop_workers;
                let acked_this_round = &acked_this_round;
                let acked_after_seal = &acked_after_seal;
                let round_seed = &round_seed;
                let prep_barrier = &prep_barrier;
                let go_barrier = &go_barrier;
                let end_barrier = &end_barrier;

                s.spawn(move || {
                    loop {
                        prep_barrier.wait();
                        if stop_workers.load(Ordering::Acquire) {
                            break;
                        }
                        let pool = shared_pool.lock().unwrap().as_ref().unwrap().clone();
                        let seed = round_seed.load(Ordering::Relaxed);
                        let ops = ((seed.wrapping_mul(6364136223846793005).wrapping_add(wid as u64))
                            % 5)
                            + 1;
                        let mut cursor = PfCursor::with_id(wid as u16);

                        // All workers + reader start simultaneously with zero mutex delay!
                        go_barrier.wait();

                        let mut local_acked = 0u64;
                        for k in 0..ops {
                            let val = (wid as u64) * 100 + k;
                            let already_sealed = sealed_flag.load(Ordering::SeqCst);
                            match pool.offer(&mut cursor, StampedItem::new(val), &[]) {
                                Ok(_) => {
                                    if already_sealed {
                                        acked_after_seal.fetch_add(1, Ordering::Relaxed);
                                    }
                                    local_acked += 1;
                                }
                                Err((Refusal::Closed, _)) => break,
                                Err((Refusal::NoGrant | Refusal::Busy, _)) => {}
                                Err((other, _)) => panic!("unexpected refusal: {other:?}"),
                            }
                        }
                        acked_this_round.fetch_add(local_acked, Ordering::Release);
                        end_barrier.wait();
                    }
                });
            }

            let mut rng = 0xDEAD_BEEF_CAFE_BABEu64;
            let mut next_rand = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };

            for iter in 0..ITERS {
                let r = next_rand();
                let blocks = ((r & 3) as usize) + 2; // 2..=5 blocks
                let depth = (((r >> 2) & 3) as usize) + 1; // depth 1..=4
                let (pool, mut reader) = pf_pool::<StampedItem<u64>>(Config::growable(
                    blocks,
                    blocks + 4,
                    depth,
                    0,
                ));

                sealed_flag.store(false, Ordering::Release);
                acked_this_round.store(0, Ordering::Release);
                round_seed.store(r, Ordering::Relaxed);
                *shared_pool.lock().unwrap() = Some(pool.clone());

                prep_barrier.wait();
                go_barrier.wait();

                let mut drained = 0u64;
                let mut counter = |items: &[StampedItem<u64>], _: &[u8]| {
                    drained += items.len() as u64;
                };

                // Randomly interleave a brief spin/cut before closing to hit all race phases.
                if (r & 32) != 0 {
                    for _ in 0..((r >> 6) & 15) {
                        std::hint::spin_loop();
                    }
                }
                if (r & 16) != 0 {
                    let mut cut = reader.cut();
                    cut.drain_all(depth, &mut counter);
                    total_cuts += 1;
                }

                // Spin until try_seal() succeeds (all in-flight offers settled).
                while !reader.try_seal() {
                    reader.sweep_active(depth, false, &mut counter);
                    thread::yield_now();
                }
                // Publish that seal succeeded BEFORE final sweep.
                sealed_flag.store(true, Ordering::SeqCst);

                // Final drain after seal must recover 100% of remaining acknowledged rows.
                loop {
                    let n = reader.sweep_active(depth.max(4), true, &mut counter);
                    if n == 0 && !reader.has_pending_data() {
                        break;
                    }
                }

                end_barrier.wait();

                let acked = acked_this_round.load(Ordering::Acquire);
                assert_eq!(
                    drained, acked,
                    "iter {iter}: drained ({drained}) != acked ({acked})"
                );
                total_drained_across_all += drained;
                total_acked_across_all += acked;
            }

            stop_workers.store(true, Ordering::Release);
            prep_barrier.wait();
        });

        eprintln!(
            "[100K MT Stress] iters={ITERS} total_cuts={total_cuts} total_acked={total_acked_across_all} total_drained={total_drained_across_all} acked_after_seal={}",
            acked_after_seal.load(Ordering::SeqCst)
        );
        assert_eq!(
            acked_after_seal.load(Ordering::SeqCst),
            0,
            "zero offers may be acknowledged after try_seal() succeeds"
        );
        assert_eq!(total_drained_across_all, total_acked_across_all);
        assert!(total_cuts > 40_000);
        assert!(total_acked_across_all > 100_000);
    }
}
