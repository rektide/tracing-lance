//! Axis 3B: Direct Columnar Micro-Tiles (SoA at Ingress -> Zero-Copy Arrow `Buffer`s).
//!
//! Each leased tile holds up to `TILE_ROWS = 1024` rows laid out directly in
//! 64-byte-aligned Struct-of-Arrays (SoA) columns. When a tile seals:
//! 1. `timestamps[..len]` is converted in place via
//!    [`ClockCalibration::convert_in_place_mono_ns`] (auto-vectorizable).
//! 2. The now-immutable `Box<SoaTileData>` is wrapped in `Arc<TileGuard>`.
//! 3. Every Arrow column (`UInt64Array`, `UInt16Array`, `UInt8Array`,
//!    `BooleanArray`, `DictionaryArray`, and `StringArray` with `i32` offsets +
//!    contiguous UTF-8 bytes) is constructed **zero-copy** over `TileGuard` via
//!    `arrow_buffer::Buffer::from_custom_allocation`.
//!
//! # Critical Safety Invariant (Zero Aliasing / Zero Premature Reuse)
//! - While a producer writes a tile, it holds exclusive ownership of
//!   `Box<SoaTileData>` (no `Arc` exists yet).
//! - Once handed to Arrow inside `Arc<TileGuard>`, `Box<SoaTileData>` is strictly
//!   immutable and **cannot** return to the free pool while any Arrow `Buffer`,
//!   `Array`, or `RecordBatch` (or any downstream clone/slice) still holds an
//!   `Arc<dyn Allocation>` reference.
//! - Only when the **last** Arrow `Buffer` drops does `Arc<TileGuard>` reach
//!   strong count 0, invoking `TileGuard::drop(&mut self)`, which resets the
//!   exclusively owned `Box<SoaTileData>` and pushes it back onto the pool's
//!   free list (waking any credit-blocked producers).

use crate::{
    CALLSITE_LABELS, SITE_ID_HTTP, SITE_ID_POLL, SITE_ID_RPC, SITE_LEVELS, SyntheticEvent,
};
use arrow_array::{
    ArrayRef, BooleanArray, DictionaryArray, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt64Array, new_null_array, types::UInt16Type,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use std::{
    collections::VecDeque,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
};
use trace_event::{ClockCalibration, Kind, stamp_thread_idx};

/// Fixed row capacity of each columnar micro-tile.
pub const TILE_ROWS: usize = 1024;
const BITMAP_BYTES: usize = TILE_ROWS / 8; // 128 bytes = 1,024 bits

/// Contiguous byte-arena capacities per string column per 1,024-row tile.
pub const ROUTE_STR_CAP: usize = 32 * 1024;
pub const METHOD_STR_CAP: usize = 8 * 1024;
pub const UA_STR_CAP: usize = 64 * 1024;

#[repr(C, align(64))]
struct Aligned<T, const N: usize>([T; N]);

/// 64-byte-aligned columnar micro-tile storage (`N = 1024` rows).
#[repr(C, align(64))]
pub struct SoaTileData {
    tile_id: usize,

    // Core envelope columns (64-byte aligned, zero-copy Arrow buffers)
    timestamps: Aligned<u64, TILE_ROWS>,
    stamps: Aligned<u64, TILE_ROWS>,
    related: Aligned<u64, TILE_ROWS>,
    origin_threads: Aligned<u16, TILE_ROWS>,
    kinds: Aligned<u8, TILE_ROWS>,
    site_ids: Aligned<u16, TILE_ROWS>,
    levels: Aligned<u8, TILE_ROWS>,

    // Known-key scalar columns (64-byte aligned, bit-packed bool & validity bitmaps)
    col_status: Aligned<u64, TILE_ROWS>,
    col_status_valid: Aligned<u8, BITMAP_BYTES>,
    col_ok_bits: Aligned<u8, BITMAP_BYTES>,
    col_ok_valid: Aligned<u8, BITMAP_BYTES>,

    // Known-key string columns: i32 offsets ([i32; 1025]) + contiguous UTF-8 bytes
    route_offsets: Aligned<i32, { TILE_ROWS + 1 }>,
    route_valid: Aligned<u8, BITMAP_BYTES>,
    route_bytes: Box<[u8]>,

    method_offsets: Aligned<i32, { TILE_ROWS + 1 }>,
    method_valid: Aligned<u8, BITMAP_BYTES>,
    method_bytes: Box<[u8]>,

    ua_offsets: Aligned<i32, { TILE_ROWS + 1 }>,
    ua_valid: Aligned<u8, BITMAP_BYTES>,
    ua_bytes: Box<[u8]>,

    // Tile row & column occupancy metadata (not exposed to Arrow)
    len: usize,
    status_count: usize,
    ok_count: usize,
    route_count: usize,
    method_count: usize,
    ua_count: usize,
    route_byte_len: usize,
    method_byte_len: usize,
    ua_byte_len: usize,
    route_rows_filled: usize,
    method_rows_filled: usize,
    ua_rows_filled: usize,
    scalar_bitmaps_dirty: bool,
    string_bitmaps_dirty: bool,
}

impl SoaTileData {
    fn new_boxed(tile_id: usize) -> Box<Self> {
        Box::new(Self {
            tile_id,
            timestamps: Aligned([0; TILE_ROWS]),
            stamps: Aligned([0; TILE_ROWS]),
            related: Aligned([0; TILE_ROWS]),
            origin_threads: Aligned([0; TILE_ROWS]),
            kinds: Aligned([0; TILE_ROWS]),
            site_ids: Aligned([0; TILE_ROWS]),
            levels: Aligned([0; TILE_ROWS]),
            col_status: Aligned([0; TILE_ROWS]),
            col_status_valid: Aligned([0; BITMAP_BYTES]),
            col_ok_bits: Aligned([0; BITMAP_BYTES]),
            col_ok_valid: Aligned([0; BITMAP_BYTES]),
            route_offsets: Aligned([0; TILE_ROWS + 1]),
            route_valid: Aligned([0; BITMAP_BYTES]),
            route_bytes: vec![0u8; ROUTE_STR_CAP].into_boxed_slice(),
            method_offsets: Aligned([0; TILE_ROWS + 1]),
            method_valid: Aligned([0; BITMAP_BYTES]),
            method_bytes: vec![0u8; METHOD_STR_CAP].into_boxed_slice(),
            ua_offsets: Aligned([0; TILE_ROWS + 1]),
            ua_valid: Aligned([0; BITMAP_BYTES]),
            ua_bytes: vec![0u8; UA_STR_CAP].into_boxed_slice(),
            len: 0,
            status_count: 0,
            ok_count: 0,
            route_count: 0,
            method_count: 0,
            ua_count: 0,
            route_byte_len: 0,
            method_byte_len: 0,
            ua_byte_len: 0,
            route_rows_filled: 0,
            method_rows_filled: 0,
            ua_rows_filled: 0,
            scalar_bitmaps_dirty: false,
            string_bitmaps_dirty: false,
        })
    }

    /// Unique identifier for this physical tile allocation (for lifecycle tests).
    pub fn tile_id(&self) -> usize {
        self.tile_id
    }

    /// Active written column bytes in this tile (for memory-density reporting).
    pub fn active_bytes(&self) -> usize {
        let env = self.len * (8 + 8 + 8 + 2 + 1 + 2 + 1);
        let scalars = if self.status_count > 0 || self.ok_count > 0 {
            self.len * 8 + BITMAP_BYTES * 3
        } else {
            0
        };
        let strings = if self.route_count > 0 || self.method_count > 0 || self.ua_count > 0 {
            self.route_byte_len
                + self.method_byte_len
                + self.ua_byte_len
                + (self.len + 1) * 4 * 3
                + BITMAP_BYTES * 3
        } else {
            0
        };
        env + scalars + strings
    }

    /// Reset occupancy metadata and only those 128-byte bitmaps that were touched.
    fn reset(&mut self) {
        self.len = 0;
        self.status_count = 0;
        self.ok_count = 0;
        self.route_count = 0;
        self.method_count = 0;
        self.ua_count = 0;
        self.route_byte_len = 0;
        self.method_byte_len = 0;
        self.ua_byte_len = 0;
        self.route_rows_filled = 0;
        self.method_rows_filled = 0;
        self.ua_rows_filled = 0;
        if self.scalar_bitmaps_dirty {
            self.col_status_valid.0.fill(0);
            self.col_ok_bits.0.fill(0);
            self.col_ok_valid.0.fill(0);
            self.scalar_bitmaps_dirty = false;
        }
        if self.string_bitmaps_dirty {
            self.route_valid.0.fill(0);
            self.method_valid.0.fill(0);
            self.ua_valid.0.fill(0);
            self.string_bitmaps_dirty = false;
        }
    }

    /// Finalize trailing string offset slots if the tile contains a mix of
    /// string and non-string rows.
    fn finalize_string_offsets(&mut self) {
        let len = self.len;
        if self.route_count > 0 && self.route_rows_filled < len {
            let cur = self.route_byte_len as i32;
            self.route_offsets.0[self.route_rows_filled + 1..=len].fill(cur);
            self.route_rows_filled = len;
        }
        if self.method_count > 0 && self.method_rows_filled < len {
            let cur = self.method_byte_len as i32;
            self.method_offsets.0[self.method_rows_filled + 1..=len].fill(cur);
            self.method_rows_filled = len;
        }
        if self.ua_count > 0 && self.ua_rows_filled < len {
            let cur = self.ua_byte_len as i32;
            self.ua_offsets.0[self.ua_rows_filled + 1..=len].fill(cur);
            self.ua_rows_filled = len;
        }
    }
}

#[inline]
fn set_bit(bitmap: &mut [u8; BITMAP_BYTES], row: usize) {
    bitmap[row >> 3] |= 1u8 << (row & 7);
}

struct FreePoolState {
    tiles: Vec<Box<SoaTileData>>,
    allocated: usize,
    max_tiles: usize,
}

struct ReadyTileState {
    queue: VecDeque<Box<SoaTileData>>,
    closed: bool,
}

/// Shared pool & safe Arrow-lifecycle recycler for columnar micro-tiles.
pub struct SoaTilePool {
    free_mu: Mutex<FreePoolState>,
    free_cv: Condvar,
    ready_mu: Mutex<ReadyTileState>,
    ready_cv: Condvar,
    in_flight_batches: AtomicUsize,
    recycled_count: AtomicUsize,
}

impl SoaTilePool {
    pub fn new(initial_tiles: usize, max_tiles: usize) -> Arc<Self> {
        let initial = initial_tiles.max(1).min(max_tiles.max(1));
        let max = max_tiles.max(initial);
        let mut tiles = Vec::with_capacity(max);
        for id in 0..initial {
            tiles.push(SoaTileData::new_boxed(id));
        }
        Arc::new(Self {
            free_mu: Mutex::new(FreePoolState {
                tiles,
                allocated: initial,
                max_tiles: max,
            }),
            free_cv: Condvar::new(),
            ready_mu: Mutex::new(ReadyTileState {
                queue: VecDeque::with_capacity(max),
                closed: false,
            }),
            ready_cv: Condvar::new(),
            in_flight_batches: AtomicUsize::new(0),
            recycled_count: AtomicUsize::new(0),
        })
    }

    /// Number of tiles currently pinned alive by active Arrow `RecordBatch`es.
    pub fn in_flight_batches(&self) -> usize {
        self.in_flight_batches.load(Ordering::Acquire)
    }

    /// Total number of tiles safely recycled after all Arrow `Buffer`s dropped.
    pub fn recycled_count(&self) -> usize {
        self.recycled_count.load(Ordering::Acquire)
    }

    /// Current number of free tiles immediately available in the pool.
    pub fn free_count(&self) -> usize {
        self.free_mu.lock().unwrap().tiles.len()
    }

    /// Total number of tiles allocated so far (capped at `max_tiles`).
    pub fn allocated_count(&self) -> usize {
        self.free_mu.lock().unwrap().allocated
    }

    /// Non-blocking tile acquisition (returns `None` if all `max_tiles` are
    /// currently leased by producers or pinned by live Arrow `RecordBatch`es).
    pub fn try_acquire_tile(&self) -> Option<Box<SoaTileData>> {
        let mut guard = self.free_mu.lock().unwrap();
        if let Some(tile) = guard.tiles.pop() {
            return Some(tile);
        }
        if guard.allocated < guard.max_tiles {
            let id = guard.allocated;
            guard.allocated += 1;
            drop(guard);
            return Some(SoaTileData::new_boxed(id));
        }
        None
    }

    /// Blocking tile acquisition with credit-Condvar backpressure.
    fn acquire_tile(&self) -> Box<SoaTileData> {
        let mut guard = self.free_mu.lock().unwrap();
        loop {
            if let Some(tile) = guard.tiles.pop() {
                return tile;
            }
            if guard.allocated < guard.max_tiles {
                let id = guard.allocated;
                guard.allocated += 1;
                drop(guard);
                return SoaTileData::new_boxed(id);
            }
            guard = self.free_cv.wait(guard).unwrap();
        }
    }

    /// Return an exclusively owned, reset tile back to the free pool.
    fn return_recycled_tile(&self, mut tile: Box<SoaTileData>) {
        tile.reset();
        let mut guard = self.free_mu.lock().unwrap();
        guard.tiles.push(tile);
        drop(guard);
        self.recycled_count.fetch_add(1, Ordering::Release);
        self.in_flight_batches.fetch_sub(1, Ordering::Release);
        self.free_cv.notify_one();
    }

    /// Return an unused (empty) tile directly to the free pool (not an in-flight batch).
    fn return_unused_tile(&self, mut tile: Box<SoaTileData>) {
        tile.reset();
        let mut guard = self.free_mu.lock().unwrap();
        guard.tiles.push(tile);
        drop(guard);
        self.free_cv.notify_one();
    }

    fn publish_tile(&self, tile: Box<SoaTileData>) {
        let mut guard = self.ready_mu.lock().unwrap();
        guard.queue.push_back(tile);
        drop(guard);
        self.ready_cv.notify_one();
    }

    /// Signal that all producers have flushed and finished.
    pub fn close(&self) {
        let mut guard = self.ready_mu.lock().unwrap();
        guard.closed = true;
        drop(guard);
        self.ready_cv.notify_all();
    }

    /// Blocking pop of the next sealed tile for consumer conversion.
    pub fn recv_tile(&self) -> Option<Box<SoaTileData>> {
        let mut guard = self.ready_mu.lock().unwrap();
        loop {
            if let Some(tile) = guard.queue.pop_front() {
                return Some(tile);
            }
            if guard.closed {
                return None;
            }
            guard = self.ready_cv.wait(guard).unwrap();
        }
    }

    /// Non-blocking pop of a sealed tile.
    pub fn try_recv_tile(&self) -> Option<Box<SoaTileData>> {
        self.ready_mu.lock().unwrap().queue.pop_front()
    }

    /// Create an exclusive producer write cursor over this tile pool.
    pub fn cursor(self: &Arc<Self>) -> SoaTileCursor {
        SoaTileCursor {
            pool: Arc::clone(self),
            active: None,
        }
    }
}

/// Ownership guard pinned inside every zero-copy Arrow `Buffer` created from a
/// sealed [`SoaTileData`].
///
/// While **any** Arrow `Buffer`, `Array`, or `RecordBatch` clone referencing this
/// tile exists, `Arc<TileGuard>` stays alive and the tile CANNOT be recycled.
/// When the last `Buffer` drops, `TileGuard::drop` runs with exclusive ownership
/// and returns `Box<SoaTileData>` to [`SoaTilePool`].
struct TileGuard {
    tile: Option<Box<SoaTileData>>,
    pool: AssertUnwindSafe<Arc<SoaTilePool>>,
}

impl TileGuard {
    fn new(tile: Box<SoaTileData>, pool: Arc<SoaTilePool>) -> Arc<Self> {
        pool.in_flight_batches.fetch_add(1, Ordering::AcqRel);
        Arc::new(Self {
            tile: Some(tile),
            pool: AssertUnwindSafe(pool),
        })
    }

    #[inline]
    fn tile_ref(&self) -> &SoaTileData {
        self.tile.as_deref().expect("tile present while TileGuard alive")
    }
}

impl Drop for TileGuard {
    fn drop(&mut self) {
        if let Some(tile) = self.tile.take() {
            self.pool.0.return_recycled_tile(tile);
        }
    }
}

#[allow(unsafe_code)]
mod zero_copy {
    use super::TileGuard;
    use arrow_buffer::{Buffer, alloc::Allocation};
    use std::ptr::NonNull;
    use std::sync::Arc;

    /// Construct a zero-copy Arrow [`Buffer`] pointing directly at an immutable
    /// slice owned by `guard`, retaining an `Arc<dyn Allocation>` reference so
    /// the backing [`SoaTileData`] cannot be recycled until this `Buffer` drops.
    #[inline]
    pub(super) fn slice_buffer<T>(guard: &Arc<TileGuard>, slice: &[T]) -> Buffer {
        let byte_len = std::mem::size_of_val(slice);
        let owner: Arc<dyn Allocation> = guard.clone();
        if byte_len == 0 {
            let ptr = NonNull::<u8>::dangling();
            // SAFETY: byte_len == 0; NonNull::dangling() is valid for 0 bytes, and
            // `owner` keeps `TileGuard` lifecycle tracking intact.
            return unsafe { Buffer::from_custom_allocation(ptr, 0, owner) };
        }
        let ptr = NonNull::new(slice.as_ptr().cast::<u8>().cast_mut())
            .expect("non-empty slice has non-null pointer");
        // SAFETY:
        // 1. `slice` points to initialized, immutable memory inside `guard.tile`
        //    spanning `byte_len` bytes, allocated on the heap inside `Box<SoaTileData>`.
        // 2. `guard.tile` is never mutated while `Arc<TileGuard>` exists.
        // 3. `owner` holds a strong `Arc` ref to `TileGuard`, so `TileGuard::drop`
        //    (which resets and recycles the tile) cannot run until every `Buffer`
        //    (and every Arrow clone/slice thereof) has dropped.
        unsafe { Buffer::from_custom_allocation(ptr, byte_len, owner) }
    }
}

/// Exclusive per-thread producer cursor writing directly into SoA micro-tiles.
pub struct SoaTileCursor {
    pool: Arc<SoaTilePool>,
    active: Option<Box<SoaTileData>>,
}

impl SoaTileCursor {
    #[inline]
    fn ensure_row_slot(&mut self) -> &mut SoaTileData {
        let must_rotate = match &self.active {
            Some(t) => t.len >= TILE_ROWS,
            None => true,
        };
        if must_rotate {
            self.rotate();
        }
        self.active.as_mut().unwrap()
    }

    #[inline]
    fn ensure_string_slot(
        &mut self,
        route_len: usize,
        method_len: usize,
        ua_len: usize,
    ) -> &mut SoaTileData {
        debug_assert!(route_len <= ROUTE_STR_CAP);
        debug_assert!(method_len <= METHOD_STR_CAP);
        debug_assert!(ua_len <= UA_STR_CAP);
        let must_rotate = match &self.active {
            Some(t) => {
                t.len >= TILE_ROWS
                    || t.route_byte_len + route_len > t.route_bytes.len()
                    || t.method_byte_len + method_len > t.method_bytes.len()
                    || t.ua_byte_len + ua_len > t.ua_bytes.len()
            }
            None => true,
        };
        if must_rotate {
            self.rotate();
        }
        self.active.as_mut().unwrap()
    }

    #[cold]
    fn rotate(&mut self) {
        if let Some(prev) = self.active.take() {
            if prev.len > 0 {
                self.pool.publish_tile(prev);
            } else {
                self.pool.return_unused_tile(prev);
            }
        }
        self.active = Some(self.pool.acquire_tile());
    }

    /// Seal and publish any non-empty partial tile.
    pub fn flush(&mut self) {
        if let Some(prev) = self.active.take() {
            if prev.len > 0 {
                self.pool.publish_tile(prev);
            } else {
                self.pool.return_unused_tile(prev);
            }
        }
    }

    /// Workload A: Write fieldless `Enter`/`Exit`/`Close` directly into envelope columns.
    #[inline]
    pub fn emit_poll(&mut self, raw_tsc: u64, span_stamp: u64, kind: Kind) {
        let tile = self.ensure_row_slot();
        let r = tile.len;
        tile.timestamps.0[r] = raw_tsc;
        tile.stamps.0[r] = span_stamp;
        tile.related.0[r] = span_stamp;
        tile.origin_threads.0[r] = stamp_thread_idx(span_stamp);
        tile.kinds.0[r] = kind as u8;
        tile.site_ids.0[r] = SITE_ID_POLL;
        tile.levels.0[r] = SITE_LEVELS[usize::from(SITE_ID_POLL)];
        tile.len = r + 1;
    }

    /// Workload B: Write 2-scalar (`status: u64`, `ok: bool`) directly into SoA columns.
    #[inline]
    pub fn emit_scalar(
        &mut self,
        raw_tsc: u64,
        stamp: u64,
        related: u64,
        status: u64,
        ok: bool,
    ) {
        let tile = self.ensure_row_slot();
        let r = tile.len;
        tile.timestamps.0[r] = raw_tsc;
        tile.stamps.0[r] = stamp;
        tile.related.0[r] = related;
        tile.origin_threads.0[r] = stamp_thread_idx(if related != 0 { related } else { stamp });
        tile.kinds.0[r] = Kind::Event as u8;
        tile.site_ids.0[r] = SITE_ID_RPC;
        tile.levels.0[r] = SITE_LEVELS[usize::from(SITE_ID_RPC)];

        tile.col_status.0[r] = status;
        set_bit(&mut tile.col_status_valid.0, r);
        tile.status_count += 1;

        if ok {
            set_bit(&mut tile.col_ok_bits.0, r);
        }
        set_bit(&mut tile.col_ok_valid.0, r);
        tile.ok_count += 1;
        tile.scalar_bitmaps_dirty = true;

        tile.len = r + 1;
    }

    /// Workload C: Write 3-string HTTP event directly into SoA `i32` offsets +
    /// contiguous UTF-8 byte arenas for zero-copy Arrow `StringArray` construction!
    #[inline]
    pub fn emit_http(
        &mut self,
        raw_tsc: u64,
        stamp: u64,
        related: u64,
        route: &str,
        method: &str,
        user_agent: &str,
    ) {
        let rb = route.as_bytes();
        let mb = method.as_bytes();
        let ub = user_agent.as_bytes();
        let tile = self.ensure_string_slot(rb.len(), mb.len(), ub.len());
        let r = tile.len;

        tile.timestamps.0[r] = raw_tsc;
        tile.stamps.0[r] = stamp;
        tile.related.0[r] = related;
        tile.origin_threads.0[r] = stamp_thread_idx(if related != 0 { related } else { stamp });
        tile.kinds.0[r] = Kind::Event as u8;
        tile.site_ids.0[r] = SITE_ID_HTTP;
        tile.levels.0[r] = SITE_LEVELS[usize::from(SITE_ID_HTTP)];

        // Backfill offsets if prior rows in a mixed tile omitted string columns.
        if tile.route_rows_filled < r {
            let cur = tile.route_byte_len as i32;
            tile.route_offsets.0[tile.route_rows_filled + 1..=r].fill(cur);
        }
        let r_start = tile.route_byte_len;
        let r_end = r_start + rb.len();
        tile.route_bytes[r_start..r_end].copy_from_slice(rb);
        tile.route_byte_len = r_end;
        tile.route_offsets.0[r + 1] = r_end as i32;
        tile.route_rows_filled = r + 1;
        set_bit(&mut tile.route_valid.0, r);
        tile.route_count += 1;

        if tile.method_rows_filled < r {
            let cur = tile.method_byte_len as i32;
            tile.method_offsets.0[tile.method_rows_filled + 1..=r].fill(cur);
        }
        let m_start = tile.method_byte_len;
        let m_end = m_start + mb.len();
        tile.method_bytes[m_start..m_end].copy_from_slice(mb);
        tile.method_byte_len = m_end;
        tile.method_offsets.0[r + 1] = m_end as i32;
        tile.method_rows_filled = r + 1;
        set_bit(&mut tile.method_valid.0, r);
        tile.method_count += 1;

        if tile.ua_rows_filled < r {
            let cur = tile.ua_byte_len as i32;
            tile.ua_offsets.0[tile.ua_rows_filled + 1..=r].fill(cur);
        }
        let u_start = tile.ua_byte_len;
        let u_end = u_start + ub.len();
        tile.ua_bytes[u_start..u_end].copy_from_slice(ub);
        tile.ua_byte_len = u_end;
        tile.ua_offsets.0[r + 1] = u_end as i32;
        tile.ua_rows_filled = r + 1;
        set_bit(&mut tile.ua_valid.0, r);
        tile.ua_count += 1;

        tile.string_bitmaps_dirty = true;
        tile.len = r + 1;
    }

    /// Emit any [`SyntheticEvent`] into the SoA micro-tile.
    pub fn emit_synthetic(&mut self, ev: &SyntheticEvent) {
        match *ev {
            SyntheticEvent::Poll {
                raw_tsc,
                span_stamp,
                kind,
            } => self.emit_poll(raw_tsc, span_stamp, kind),
            SyntheticEvent::Scalar {
                raw_tsc,
                stamp,
                related,
                status,
                ok,
            } => self.emit_scalar(raw_tsc, stamp, related, status, ok),
            SyntheticEvent::Http {
                raw_tsc,
                stamp,
                related,
                route,
                method,
                user_agent,
            } => self.emit_http(raw_tsc, stamp, related, route, method, user_agent),
        }
    }
}

impl Drop for SoaTileCursor {
    fn drop(&mut self) {
        self.flush();
    }
}

/// Arrow schema for zero-copy SoA micro-tiles (same column names & order as
/// `ArrowProcessor`, with zero-copy `Utf8` `StringArray` for string columns).
pub fn soa_tile_schema() -> (SchemaRef, DataType) {
    let extra_fields = Fields::from(vec![
        Field::new(
            "key_sym",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("val", DataType::Utf8, false),
        Field::new("tag", DataType::UInt8, false),
    ]);
    let extra_item = Field::new("item", DataType::Struct(extra_fields), true);
    let extra_type = DataType::List(Arc::new(extra_item));

    let fields = vec![
        Field::new("timestamp", DataType::UInt64, false),
        Field::new("stamp", DataType::UInt64, false),
        Field::new("related", DataType::UInt64, false),
        Field::new("origin_thread", DataType::UInt16, false),
        Field::new("kind", DataType::UInt8, false),
        Field::new(
            "callsite",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("level", DataType::UInt8, false),
        Field::new("status", DataType::UInt64, true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("route", DataType::Utf8, true),
        Field::new("method", DataType::Utf8, true),
        Field::new("user_agent", DataType::Utf8, true),
        Field::new("extra", extra_type.clone(), true),
    ];

    (Arc::new(Schema::new(fields)), extra_type)
}

/// Zero-copy consumer converting sealed [`SoaTileData`] directly into Arrow
/// [`RecordBatch`]es without copying any column buffers.
pub struct SoaTileArrowConverter {
    schema: SchemaRef,
    extra_type: DataType,
    callsite_values: Arc<StringArray>,
    calibration: ClockCalibration,
    pool: Arc<SoaTilePool>,
    total_rows: usize,
    total_batches: usize,
    active_wire_bytes: usize,
}

impl SoaTileArrowConverter {
    pub fn new(pool: Arc<SoaTilePool>, calibration: ClockCalibration) -> Self {
        let (schema, extra_type) = soa_tile_schema();
        let callsite_values = Arc::new(StringArray::from_iter_values(CALLSITE_LABELS));
        Self {
            schema,
            extra_type,
            callsite_values,
            calibration,
            pool,
            total_rows: 0,
            total_batches: 0,
            active_wire_bytes: 0,
        }
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn total_batches(&self) -> usize {
        self.total_batches
    }

    pub fn active_wire_bytes(&self) -> usize {
        self.active_wire_bytes
    }

    /// Convert a sealed tile into a zero-copy Arrow [`RecordBatch`].
    ///
    /// Timestamps are converted in place via `ClockCalibration::convert_in_place_mono_ns`
    /// while the tile is still exclusively owned, before wrapping it into an
    /// immutable `Arc<TileGuard>` shared by the resulting Arrow `Buffer`s.
    pub fn seal_to_record_batch(&mut self, mut tile: Box<SoaTileData>) -> RecordBatch {
        let len = tile.len;
        assert!(len > 0 && len <= TILE_ROWS);

        tile.finalize_string_offsets();
        self.active_wire_bytes += tile.active_bytes();

        // In-place auto-vectorizable ticks -> monotonic ns conversion while
        // `tile` is still exclusively owned (`&mut`) and before any Arrow Buffer exists!
        self.calibration
            .convert_in_place_mono_ns(&mut tile.timestamps.0[..len]);

        let status_count = tile.status_count;
        let ok_count = tile.ok_count;
        let route_count = tile.route_count;
        let method_count = tile.method_count;
        let ua_count = tile.ua_count;
        let route_byte_len = tile.route_byte_len;
        let method_byte_len = tile.method_byte_len;
        let ua_byte_len = tile.ua_byte_len;

        // Freeze `tile` inside `Arc<TileGuard>` — immutable until the last Arrow Buffer drops.
        let guard = TileGuard::new(tile, Arc::clone(&self.pool));
        let t = guard.tile_ref();

        let bitmap_byte_len = len.div_ceil(8);

        // 1. Core envelope columns (all 100% zero-copy!)
        let ts_arr = UInt64Array::new(
            ScalarBuffer::new(zero_copy::slice_buffer(&guard, &t.timestamps.0[..len]), 0, len),
            None,
        );
        let stamp_arr = UInt64Array::new(
            ScalarBuffer::new(zero_copy::slice_buffer(&guard, &t.stamps.0[..len]), 0, len),
            None,
        );
        let related_arr = UInt64Array::new(
            ScalarBuffer::new(zero_copy::slice_buffer(&guard, &t.related.0[..len]), 0, len),
            None,
        );
        let origin_arr = UInt16Array::new(
            ScalarBuffer::new(
                zero_copy::slice_buffer(&guard, &t.origin_threads.0[..len]),
                0,
                len,
            ),
            None,
        );
        let kind_arr = UInt8Array::new(
            ScalarBuffer::new(zero_copy::slice_buffer(&guard, &t.kinds.0[..len]), 0, len),
            None,
        );
        let site_keys = UInt16Array::new(
            ScalarBuffer::new(zero_copy::slice_buffer(&guard, &t.site_ids.0[..len]), 0, len),
            None,
        );
        let callsite_arr = DictionaryArray::<UInt16Type>::try_new(
            site_keys,
            Arc::clone(&self.callsite_values) as ArrayRef,
        )
        .expect("valid zero-copy callsite dict");
        let level_arr = UInt8Array::new(
            ScalarBuffer::new(zero_copy::slice_buffer(&guard, &t.levels.0[..len]), 0, len),
            None,
        );

        // 2. Known-key scalar columns (100% zero-copy!)
        let status_col: ArrayRef = if status_count == 0 {
            new_null_array(&DataType::UInt64, len)
        } else {
            let nulls = if status_count == len {
                None
            } else {
                let valid_buf =
                    zero_copy::slice_buffer(&guard, &t.col_status_valid.0[..bitmap_byte_len]);
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            Arc::new(UInt64Array::new(
                ScalarBuffer::new(
                    zero_copy::slice_buffer(&guard, &t.col_status.0[..len]),
                    0,
                    len,
                ),
                nulls,
            ))
        };

        let ok_col: ArrayRef = if ok_count == 0 {
            new_null_array(&DataType::Boolean, len)
        } else {
            let nulls = if ok_count == len {
                None
            } else {
                let valid_buf =
                    zero_copy::slice_buffer(&guard, &t.col_ok_valid.0[..bitmap_byte_len]);
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            let bits_buf = zero_copy::slice_buffer(&guard, &t.col_ok_bits.0[..bitmap_byte_len]);
            Arc::new(BooleanArray::new(BooleanBuffer::new(bits_buf, 0, len), nulls))
        };

        // 3. Known-key string columns (100% zero-copy StringArray over offsets + UTF-8 bytes!)
        let route_col = build_zero_copy_string_col(
            &guard,
            &t.route_offsets.0[..=len],
            &t.route_bytes[..route_byte_len],
            &t.route_valid.0[..bitmap_byte_len],
            len,
            route_count,
        );
        let method_col = build_zero_copy_string_col(
            &guard,
            &t.method_offsets.0[..=len],
            &t.method_bytes[..method_byte_len],
            &t.method_valid.0[..bitmap_byte_len],
            len,
            method_count,
        );
        let ua_col = build_zero_copy_string_col(
            &guard,
            &t.ua_offsets.0[..=len],
            &t.ua_bytes[..ua_byte_len],
            &t.ua_valid.0[..bitmap_byte_len],
            len,
            ua_count,
        );

        let cols: Vec<ArrayRef> = vec![
            Arc::new(ts_arr),
            Arc::new(stamp_arr),
            Arc::new(related_arr),
            Arc::new(origin_arr),
            Arc::new(kind_arr),
            Arc::new(callsite_arr),
            Arc::new(level_arr),
            status_col,
            ok_col,
            route_col,
            method_col,
            ua_col,
            new_null_array(&self.extra_type, len),
        ];

        // Local `guard` drops here; only the Arrow Buffers inside `batch` keep `TileGuard` alive!
        drop(guard);

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("valid zero-copy batch");
        self.total_rows += len;
        self.total_batches += 1;
        batch
    }
}

fn build_zero_copy_string_col(
    guard: &Arc<TileGuard>,
    offsets_slice: &[i32],
    bytes_slice: &[u8],
    valid_slice: &[u8],
    len: usize,
    present_count: usize,
) -> ArrayRef {
    if present_count == 0 {
        return new_null_array(&DataType::Utf8, len);
    }
    let off_buf = zero_copy::slice_buffer(guard, offsets_slice);
    let offsets = OffsetBuffer::new(ScalarBuffer::<i32>::new(off_buf, 0, len + 1));
    let values = zero_copy::slice_buffer(guard, bytes_slice);
    let nulls = if present_count == len {
        None
    } else {
        let valid_buf = zero_copy::slice_buffer(guard, valid_slice);
        Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
    };
    Arc::new(StringArray::try_new(offsets, values, nulls).expect("valid zero-copy StringArray"))
}

/// Statistics returned when the background SoA micro-tile consumer finishes.
#[derive(Clone, Copy, Debug)]
pub struct SoaConsumerStats {
    pub total_rows: usize,
    pub total_batches: usize,
    pub active_wire_bytes: usize,
    pub recycled_tiles: usize,
}

/// Spawn a dedicated OS consumer thread converting sealed [`SoaTileData`] tiles
/// zero-copy into Arrow [`RecordBatch`]es.
pub fn spawn_consumer<F>(
    pool: Arc<SoaTilePool>,
    calibration: ClockCalibration,
    mut on_batch: F,
) -> JoinHandle<SoaConsumerStats>
where
    F: FnMut(RecordBatch) + Send + 'static,
{
    thread::spawn(move || {
        let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), calibration);
        while let Some(tile) = pool.recv_tile() {
            let batch = converter.seal_to_record_batch(tile);
            on_batch(batch);
        }
        SoaConsumerStats {
            total_rows: converter.total_rows(),
            total_batches: converter.total_batches(),
            active_wire_bytes: converter.active_wire_bytes(),
            recycled_tiles: pool.recycled_count(),
        }
    })
}
