//! Zero-RMW asymmetric-barrier hazard-lease over `rtrb` blocks, backed by a
//! zero-copy address-stable growable `boxcar::Vec` block store, with both
//! emitter-signaled pressure recall and reader age-based partial recall.
//!
//! Emitter steady-state hot path (`Continued`):
//! - 0 locks, 0 atomic RMWs (`lock xchg`/`cmpxchg`), 0 hardware fences!
//! - 1 Relaxed store to thread-private `PinSlot.pinned`
//! - 1 `compiler_fence(SeqCst)` (0 CPU instructions)
//! - 1 Relaxed load of `block.live_ticket` (stays L1 Shared until recall)
//! - 1 `rtrb::Producer::push` (pure SPSC: write `T` + Release store of `tail`)
//! - 1 Release store (`0`) to thread-private `PinSlot.pinned`
//!
//! Reader recall cold path:
//! - Full-block retirement (`extracted == depth`): 0 `membarrier` calls! Simply
//!   scans `PinSlot`s (`Acquire`) to verify the final push has unpinned.
//! - Partial-block recall (age or pressure): clears `live_ticket` on a batch of
//!   quiet blocks, issues ONE `membarrier(MEMBARRIER_CMD_PRIVATE_EXPEDITED)`,
//!   and recycles every unpinned empty block immediately.

use rtrb::{Consumer, Producer, RingBuffer};
use std::{
    cell::{Cell, UnsafeCell},
    sync::{
        Arc, Mutex, Once,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, compiler_fence},
    },
};

const BLOCK_BITS: u32 = 16;
const BLOCK_MASK: u64 = (1 << BLOCK_BITS) - 1;
const MAX_GENERATION: u64 = u64::MAX >> BLOCK_BITS;
const FREE: u64 = 0;
const ROOT: u64 = 1;
/// Up to 16 * 64 = 1,024 blocks in the sharded bitmask directory.
const DIR_WORDS: usize = 16;
pub const MAX_POOL_BLOCKS: usize = DIR_WORDS * 64;

static RUN: AtomicU64 = AtomicU64::new(0);
static MEMBARRIER_INIT: Once = Once::new();
static MEMBARRIER_OK: AtomicBool = AtomicBool::new(false);

const MEMBARRIER_CMD_QUERY: libc::c_int = 0;
const MEMBARRIER_CMD_PRIVATE_EXPEDITED: libc::c_int = 1 << 3;
const MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED: libc::c_int = 1 << 4;

fn ensure_membarrier_registered() {
    MEMBARRIER_INIT.call_once(|| {
        // SAFETY: Linux `membarrier(2)` syscall with documented query/register commands.
        let supported = unsafe { libc::syscall(libc::SYS_membarrier, MEMBARRIER_CMD_QUERY, 0) };
        if supported > 0 && (supported as libc::c_int & MEMBARRIER_CMD_PRIVATE_EXPEDITED) != 0 {
            let rc = unsafe {
                libc::syscall(
                    libc::SYS_membarrier,
                    MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED,
                    0,
                )
            };
            if rc == 0 {
                MEMBARRIER_OK.store(true, Ordering::Release);
            }
        }
    });
}

#[inline]
fn process_membarrier() {
    debug_assert!(
        MEMBARRIER_OK.load(Ordering::Relaxed),
        "MEMBARRIER_CMD_PRIVATE_EXPEDITED not available"
    );
    // SAFETY: Registered once via `ensure_membarrier_registered`; issues a
    // process-wide expedited memory barrier across all running threads.
    let rc = unsafe { libc::syscall(libc::SYS_membarrier, MEMBARRIER_CMD_PRIVATE_EXPEDITED, 0) };
    debug_assert_eq!(rc, 0);
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub initial_blocks: usize,
    pub max_blocks: usize,
    pub depth: usize,
    /// Free-block count at or below which emitters signal `pressure` to the reader.
    pub pressure_watermark: usize,
    /// Number of consecutive empty sweeps on a leased block before age-based recall.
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
}

#[derive(Default)]
pub struct Cursor {
    run: u64,
    last: u64,
    left: usize,
}

pub struct DirectCursor<T> {
    inner: Cursor,
    block_ptr: *const Block<T>,
}

impl<T> Default for DirectCursor<T> {
    fn default() -> Self {
        Self {
            inner: Cursor::default(),
            block_ptr: std::ptr::null(),
        }
    }
}

pub struct ThreadPin {
    slot_ptr: *const PinSlot,
}

impl Cursor {
    pub fn block(&self) -> Option<usize> {
        (self.last != 0).then_some((self.last & BLOCK_MASK) as usize)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Refusal {
    NoGrant,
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

/// Cache-padded per-thread hazard pin slot (no payload memory pinned!).
#[repr(align(128))]
struct PinSlot {
    pinned: AtomicU64,
    in_use: AtomicBool,
}

impl PinSlot {
    fn new_claimed() -> Self {
        Self {
            pinned: AtomicU64::new(0),
            in_use: AtomicBool::new(true),
        }
    }
}

struct PinRegistry {
    run: u64,
    slots: boxcar::Vec<PinSlot>,
}

impl PinRegistry {
    fn new(run: u64) -> Self {
        Self {
            run,
            slots: boxcar::Vec::with_capacity(32),
        }
    }

    fn acquire(&self) -> usize {
        for (idx, slot) in self.slots.iter() {
            if !slot.in_use.load(Ordering::Relaxed)
                && slot
                    .in_use
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                return idx;
            }
        }
        self.slots.push(PinSlot::new_claimed())
    }

    #[inline]
    fn any_pinned(&self, ticket: u64) -> bool {
        for (_, slot) in self.slots.iter() {
            if slot.pinned.load(Ordering::Acquire) == ticket {
                return true;
            }
        }
        false
    }
}

struct TlsPin {
    registry: Arc<PinRegistry>,
    idx: usize,
}

impl Drop for TlsPin {
    fn drop(&mut self) {
        if let Some(slot) = self.registry.slots.get(self.idx) {
            slot.pinned.store(0, Ordering::Release);
            slot.in_use.store(false, Ordering::Release);
        }
    }
}

thread_local! {
    /// Fast-path cache for the most recently used pool's pin index.
    static FAST_PIN: Cell<(u64, usize)> = const { Cell::new((0, 0)) };
    /// Ownership list so exiting threads return their `PinSlot` for reuse.
    static OWNED_PINS: std::cell::RefCell<Vec<TlsPin>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// One `rtrb` block in the growable `boxcar::Vec` store.
/// Writer-hot `write_end` is isolated on its own 128-byte aligned line so
/// reader activity on `live_ticket` / `previous` never invalidates it.
#[repr(align(128))]
struct WriterCell<T>(UnsafeCell<WriteEnd<T>>);

#[repr(align(128))]
struct BlockMeta {
    live_ticket: AtomicU64,
    previous: AtomicU64,
}

struct Block<T> {
    writer: WriterCell<T>,
    meta: BlockMeta,
}

// SAFETY: Exclusive mutable access to `Block::writer` is enforced by the
// hazard-lease protocol:
// 1. Only a single non-cloneable `&mut Cursor` holds the active `ticket` for
//    a given `(block, generation)`.
// 2. While `live_ticket == ticket`, the emitter pins `ticket` in its `PinSlot`
//    before touching `writer` and unpins (`Release`) after.
// 3. The sole `Reader` never accesses `Block::writer`; it only returns `block_id`
//    to the free directory AFTER ensuring no thread can enter or remain inside
//    `writer` (via `extracted == depth` + `any_pinned == false`, or via
//    `live_ticket = 0` + `process_membarrier()` + `any_pinned == false`).
unsafe impl<T: Send> Sync for Block<T> {}
unsafe impl<T: Send> Send for Block<T> {}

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

    /// Returns `(claimed_block_id, remaining_free_bits_in_word)`.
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
    active_ticket: u64,
    cached_prev: u64,
    completed: u64,
    extracted: usize,
    idle_sweeps: u32,
    /// True once `live_ticket = 0` + `process_membarrier()` has fenced this generation.
    recalled_fenced: bool,
}

pub struct Pool<T> {
    config: Config,
    run: u64,
    free: FreeDirectory,
    /// Zero-copy, address-stable growable block store!
    blocks: boxcar::Vec<Block<T>>,
    allocated_count: AtomicUsize,
    grow_lock: Mutex<()>,
    pending_heads: Mutex<Vec<(usize, Head<T>)>>,
    pins: Arc<PinRegistry>,
    /// Emitter-signaled pressure flag: tells the reader to recall quiet blocks now.
    pressure: AtomicBool,
    closed: AtomicBool,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ReaderStats {
    pub membarriers: u64,
    pub partial_recalls: u64,
    pub full_retires: u64,
    pub pressure_sweeps: u64,
}

pub struct Reader<T> {
    pool: Arc<Pool<T>>,
    heads: Vec<Head<T>>,
    recall_candidates: Vec<(usize, u64)>,
    stats: ReaderStats,
}

pub fn pool<T>(config: Config) -> (Arc<Pool<T>>, Reader<T>) {
    assert!(config.initial_blocks >= 1 && config.initial_blocks <= config.max_blocks);
    assert!(config.max_blocks <= MAX_POOL_BLOCKS && config.depth > 0);
    ensure_membarrier_registered();
    assert!(
        MEMBARRIER_OK.load(Ordering::Acquire),
        "Linux MEMBARRIER_CMD_PRIVATE_EXPEDITED is required for hazard_lease"
    );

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
            writer: WriterCell(UnsafeCell::new(WriteEnd { generation: 0, tx })),
            meta: BlockMeta {
                live_ticket: AtomicU64::new(0),
                previous: AtomicU64::new(FREE),
            },
        });
        free.mark_allocated_and_free(id);
        heads.push(Head {
            rx,
            active_ticket: 0,
            cached_prev: FREE,
            completed: 0,
            extracted: 0,
            idle_sweeps: 0,
            recalled_fenced: false,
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
        pins: Arc::new(PinRegistry::new(run)),
        pressure: AtomicBool::new(false),
        closed: AtomicBool::new(false),
    });

    let reader = Reader {
        pool: pool.clone(),
        heads,
        recall_candidates: Vec::with_capacity(64),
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

    #[inline]
    fn pin_slot(&self) -> &PinSlot {
        let (cached_run, cached_idx) = FAST_PIN.get();
        let idx = if cached_run == self.run {
            cached_idx
        } else {
            self.pin_index_slow()
        };
        // SAFETY: `idx` was returned by `self.pins.acquire()` for this `self.run`.
        &self.pins.slots[idx]
    }

    #[cold]
    fn pin_index_slow(&self) -> usize {
        let idx = OWNED_PINS.with_borrow_mut(|owned| {
            if let Some(existing) = owned.iter().find(|p| p.registry.run == self.run) {
                return existing.idx;
            }
            let idx = self.pins.acquire();
            owned.push(TlsPin {
                registry: self.pins.clone(),
                idx,
            });
            idx
        });
        FAST_PIN.set((self.run, idx));
        idx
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
            writer: WriterCell(UnsafeCell::new(WriteEnd { generation: 0, tx })),
            meta: BlockMeta {
                live_ticket: AtomicU64::new(0),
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
                    active_ticket: 0,
                    cached_prev: FREE,
                    completed: 0,
                    extracted: 0,
                    idle_sweeps: 0,
                    recalled_fenced: false,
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
        // Signal pressure to reader AND attempt to grow if below max_blocks.
        if self.config.pressure_watermark > 0 {
            self.pressure.store(true, Ordering::Release);
        }
        self.try_grow_one()
    }

    /// Zero-RMW steady-state offer! Returns `(Refusal, row)` on failure without
    /// consuming or re-formatting `row`.
    #[inline]
    pub fn offer(&self, cursor: &mut Cursor, row: T) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Relaxed) {
            return Err((Refusal::Closed, row));
        }
        if cursor.run != 0 && cursor.run != self.run {
            return Err((Refusal::WrongRun, row));
        }

        let pin = self.pin_slot();
        if cursor.left > 0 {
            let ticket = cursor.last;
            let id = (ticket & BLOCK_MASK) as usize;
            let block = &self.blocks[id];

            // 1. Plain Relaxed store to our own cache-private PinSlot (0 RMWs, 0 fences).
            pin.pinned.store(ticket, Ordering::Relaxed);
            compiler_fence(Ordering::SeqCst);

            // 2. Plain Relaxed load of read-mostly live_ticket (L1 Shared until recalled).
            if block.meta.live_ticket.load(Ordering::Relaxed) == ticket {
                // SAFETY: `ticket` is pinned before `live_ticket == ticket` was observed,
                // `&mut Cursor` guarantees sole writer for `ticket`, and the Reader
                // cannot recycle `id` while `pin.pinned == ticket` after `membarrier`.
                let end = unsafe { &mut *block.writer.0.get() };
                let res = end.tx.push(row);
                debug_assert!(res.is_ok());
                cursor.left -= 1;
                pin.pinned.store(0, Ordering::Release);
                return Ok(Admission::Continued(id));
            }

            // Block was recalled while we were quiet. Unpin and request a fresh grant.
            pin.pinned.store(0, Ordering::Relaxed);
            cursor.left = 0;
        }

        self.offer_grant(cursor, pin, row)
    }

    #[cold]
    fn offer_grant(
        &self,
        cursor: &mut Cursor,
        pin: &PinSlot,
        row: T,
    ) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((Refusal::Closed, row));
        }
        let hint_word = ((cursor.last & BLOCK_MASK) as usize) >> 6;
        let Some(id) = self.claim_or_grow(hint_word) else {
            return Err((Refusal::NoGrant, row));
        };

        let block = &self.blocks[id];
        // SAFETY: We won exclusive ownership of free block `id` (or freshly allocated it).
        // `live_ticket` is currently 0, so no stale cursor can enter `writer`.
        let end = unsafe { &mut *block.writer.0.get() };
        end.generation += 1;
        let ticket = (end.generation << BLOCK_BITS) | id as u64;

        // Pin BEFORE publishing `live_ticket` so an immediate reader recall sees us pinned.
        pin.pinned.store(ticket, Ordering::Relaxed);
        compiler_fence(Ordering::SeqCst);

        block
            .meta
            .previous
            .store(cursor.last.max(ROOT), Ordering::Relaxed);
        block.meta.live_ticket.store(ticket, Ordering::Release);

        let res = end.tx.push(row);
        debug_assert!(res.is_ok());

        pin.pinned.store(0, Ordering::Release);

        *cursor = Cursor {
            run: self.run,
            last: ticket,
            left: self.config.depth - 1,
        };
        Ok(Admission::Granted(id))
    }

    /// Same zero-RMW hot path, but passing a pre-resolved `ThreadPin` handle
    /// and caching the address-stable `Block` pointer in `Cursor` — isolates
    /// the true hardware cost of 0-RMW hazard-lease vs. `TryLock` without
    /// TLS or `boxcar::Vec` bucket indexing on the hot path.
    #[inline]
    pub fn offer_direct(&self, cursor: &mut DirectCursor<T>, pin: &ThreadPin, row: T) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Relaxed) {
            return Err((Refusal::Closed, row));
        }
        if cursor.inner.left > 0 {
            let ticket = cursor.inner.last;
            // SAFETY: `block_ptr` and `pin.slot_ptr` came from address-stable `boxcar::Vec`s on `self`.
            let block = unsafe { &*cursor.block_ptr };
            let pin_slot = unsafe { &*pin.slot_ptr };
            pin_slot.pinned.store(ticket, Ordering::Relaxed);
            compiler_fence(Ordering::SeqCst);
            if block.meta.live_ticket.load(Ordering::Relaxed) == ticket {
                let end = unsafe { &mut *block.writer.0.get() };
                let res = end.tx.push(row);
                debug_assert!(res.is_ok());
                cursor.inner.left -= 1;
                pin_slot.pinned.store(0, Ordering::Release);
                return Ok(Admission::Continued((ticket & BLOCK_MASK) as usize));
            }
            pin_slot.pinned.store(0, Ordering::Relaxed);
            cursor.inner.left = 0;
        }
        let res = self.offer(&mut cursor.inner, row);
        if let Ok(Admission::Granted(id) | Admission::Continued(id)) = res {
            cursor.block_ptr = &self.blocks[id] as *const Block<T>;
        }
        res
    }

    pub fn thread_pin(&self) -> ThreadPin {
        let idx = self.pin_index_slow();
        ThreadPin {
            slot_ptr: &self.pins.slots[idx] as *const PinSlot,
        }
    }

    #[cfg(test)]
    pub(crate) fn test_pin_ticket_raw(&self, ticket: u64) {
        let pin = self.pin_slot();
        pin.pinned.store(ticket, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn test_write_end_uncommitted<F>(&self, id: usize, ticket: u64, f: F)
    where
        F: FnOnce(&mut Producer<T>),
    {
        let pin = self.pin_slot();
        pin.pinned.store(ticket, Ordering::Relaxed);
        compiler_fence(Ordering::SeqCst);
        let block = &self.blocks[id];
        assert_eq!(block.meta.live_ticket.load(Ordering::Relaxed), ticket);
        // SAFETY: Test holds valid pinned ticket for sole writer.
        let end = unsafe { &mut *block.writer.0.get() };
        f(&mut end.tx);
        pin.pinned.store(0, Ordering::Release);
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

    fn finish_retire(&mut self, id: usize, ticket: u64, is_full: bool) {
        let head = &mut self.heads[id];
        let generation = ticket >> BLOCK_BITS;
        head.completed = generation;
        head.active_ticket = 0;
        head.cached_prev = FREE;
        head.extracted = 0;
        head.idle_sweeps = 0;
        head.recalled_fenced = false;

        let block = &self.pool.blocks[id];
        block.meta.live_ticket.store(0, Ordering::Release);
        block.meta.previous.store(FREE, Ordering::Release);

        if is_full {
            self.stats.full_retires += 1;
        } else {
            self.stats.partial_recalls += 1;
        }

        if generation < MAX_GENERATION {
            self.pool.free.release(id);
        }
    }

    /// Sweep all leased blocks zero-copy via `f(first_slice, second_slice)`.
    /// Automatically handles:
    /// - active-bitmask skipping (free blocks skipped in ~1 cycle),
    /// - per-cursor predecessor ordering,
    /// - 0-`membarrier` full-block retirement,
    /// - batched 1-`membarrier` partial recall on emitter pressure, age, or `force_recall`.
    pub fn sweep_active<F>(&mut self, quantum: usize, force_recall: bool, mut f: F) -> usize
    where
        F: FnMut(&[T], &[T]),
    {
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

        self.recall_candidates.clear();
        let mut total_rows = 0;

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

                // 1. Discover newly activated grants (only loads `live_ticket` once per grant!).
                let (ticket, prev) = if self.heads[id].active_ticket != 0 {
                    (self.heads[id].active_ticket, self.heads[id].cached_prev)
                } else {
                    let t = self.pool.blocks[id].meta.live_ticket.load(Ordering::Acquire);
                    if t == 0 {
                        continue;
                    }
                    let p = self.pool.blocks[id].meta.previous.load(Ordering::Relaxed);
                    self.heads[id].active_ticket = t;
                    self.heads[id].cached_prev = p;
                    (t, p)
                };

                // 2. Enforce per-cursor predecessor ordering before draining any rows.
                if prev != ROOT {
                    let prior_id = (prev & BLOCK_MASK) as usize;
                    if prior_id >= self.heads.len() {
                        // Predecessor was grown mid-sweep; adopt it on the next sweep.
                        continue;
                    }
                    let earlier = &self.heads[prior_id];
                    let through = earlier.completed + u64::from(earlier.extracted == depth);
                    if through < prev >> BLOCK_BITS {
                        continue;
                    }
                }

                // 3. Drain committed prefix zero-copy via `rtrb::ReadChunk::as_slices()`.
                let head = &mut self.heads[id];
                let take = head.rx.slots().min(quantum);
                if take != 0 {
                    let chunk = head.rx.read_chunk(take).expect("sole reader");
                    let (s1, s2) = chunk.as_slices();
                    f(s1, s2);
                    chunk.commit_all();
                    head.extracted += take;
                    head.idle_sweeps = 0;
                    total_rows += take;
                } else {
                    head.idle_sweeps = head.idle_sweeps.saturating_add(1);
                }

                // 4. Full-block retirement: NO membarrier needed!
                if head.extracted == depth && head.rx.is_empty() {
                    if !self.pool.pins.any_pinned(ticket) {
                        self.finish_retire(id, ticket, true);
                    }
                    continue;
                }

                // 5. Already-fenced recalled block whose writer was paused mid-push:
                //    MUST check `!any_pinned(ticket)` BEFORE `rx.is_empty()` so an
                //    in-flight push cannot commit and unpin between the two checks!
                if head.recalled_fenced {
                    if !self.pool.pins.any_pinned(ticket) && self.heads[id].rx.is_empty() {
                        self.finish_retire(id, ticket, false);
                    }
                    continue;
                }

                // 6. Partial-block recall candidate:
                //    - `force_recall` recalls any empty block (shutdown / explicit flush).
                //    - `pressure` recalls empty blocks that produced 0 rows this sweep
                //      (so we don't yank a block out from under an actively-filling writer).
                //    - `idle_limit` recalls quiet blocks idle for >= N consecutive sweeps.
                if head.rx.is_empty()
                    && (force_recall
                        || (pressure && head.idle_sweeps >= 1)
                        || (idle_limit > 0 && head.idle_sweeps >= idle_limit))
                {
                    self.recall_candidates.push((id, ticket));
                }
            }
        }

        // Batch-recall all quiet partial candidates with ONE single `membarrier()`!
        if !self.recall_candidates.is_empty() {
            for &(id, _) in &self.recall_candidates {
                self.pool.blocks[id]
                    .meta
                    .live_ticket
                    .store(0, Ordering::Relaxed);
                self.heads[id].recalled_fenced = true;
            }
            process_membarrier();
            self.stats.membarriers += 1;

            let count = self.recall_candidates.len();
            for i in 0..count {
                let (id, ticket) = self.recall_candidates[i];
                // MUST check `!any_pinned(ticket)` BEFORE `rx.is_empty()`:
                // `any_pinned == false` (Acquire) happens-after the last writer's
                // `tx.push()` + `pinned.store(0, Release)`, guaranteeing any row
                // pushed before unpin is visible to `rx.is_empty()`.
                if !self.pool.pins.any_pinned(ticket) && self.heads[id].rx.is_empty() {
                    self.finish_retire(id, ticket, false);
                }
            }
        }

        total_rows
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        self.pool.closed.store(true, Ordering::Release);
    }
}
