//! Opt-in thread-per-core `!Send` `compio` proactor adapter (`feature = "compio"`).
//!
//! # Components
//! - [`LocalBypass<T>`]: 0-atomic `!Send` same-core ring/double-buffer.
//! - Cross-core `Arc<Pool<T>>` mailbox for remote OS threads.
//! - Cooperative budgeted draining (`PollBudget`, race-safe `LocalWaker`, zero
//!   extra OS driver threads).
//! - Completion-owned reusable `Vec<u8>` (`compio::buf::IoBuf`) writes via
//!   `compio::fs::File::write_all_at`.
//! - [`CompioArrowWalProcessor`] + [`read_compio_arrow_wal`]: writes and reads
//!   back **real, framed, FNV-1a64-checksummed Arrow IPC `RecordBatch` streams**
//!   (`arrow_ipc::writer::StreamWriter` / `arrow_ipc::reader::StreamReader`).
//!
//! # Host / Sandbox Fallback Note
//! [`create_compio_runtime`] prefers `DriverType::IoUring` on Linux, and falls
//! back gracefully to `DriverType::Poll` when `io_uring_setup` returns `ENOSYS`
//! or `EPERM` (for example under restricted container seccomp filters). Running
//! under `DriverType::Poll` validates the `!Send` cooperative proactor lifecycle,
//! `LocalBypass`, mailbox draining, buffer reuse, and Arrow IPC WAL payload
//! round-trip, but does **not** by itself qualify kernel `io_uring` performance.

use crate::frontend::LocalEmitError;
use arrow_array::RecordBatch;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use compio::{
    buf::BufResult,
    driver::{DriverType, ProactorBuilder},
    fs::File,
    io::AsyncWriteAtExt,
    runtime::Runtime,
};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    fmt,
    future::Future,
    io::{self, Cursor as IoCursor},
    path::Path,
    pin::Pin,
    rc::Rc,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_event::{EventSlot, SiteDescriptor};
use trace_lease::{Config, Cursor, Pool, Processor, Reader, Refusal, SpillSized, pool};

/// Magic header (`"RWAL"`, little-endian `0x5257_414C`) at the start of every WAL frame.
pub const WAL_FRAME_MAGIC: u32 = 0x5257_414C;

/// Fixed 32-byte frame header:
/// `magic(u32) || seq(u64) || rows(u32) || cols(u32) || payload_len(u32) || fnv1a64(u64)`.
pub const WAL_HEADER_LEN: usize = 32;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

#[inline]
fn fnv1a64_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[inline]
fn frame_checksum(header_prefix: &[u8; 24], payload: &[u8]) -> u64 {
    let h = fnv1a64_update(FNV_OFFSET_BASIS, header_prefix);
    fnv1a64_update(h, payload)
}

/// Create a `compio::runtime::Runtime` preferring `io_uring` on Linux and
/// falling back to `DriverType::Poll` if `io_uring_setup` returns `ENOSYS` or
/// `EPERM`.
pub fn create_compio_runtime() -> io::Result<(Runtime, DriverType)> {
    let (rt, dt, _) = create_compio_runtime_with_diag()?;
    Ok((rt, dt))
}

/// Same as [`create_compio_runtime`], also returning the `io_uring` error
/// message when it had to fall back to `DriverType::Poll`.
pub fn create_compio_runtime_with_diag() -> io::Result<(Runtime, DriverType, Option<String>)> {
    let mut pb_uring = ProactorBuilder::new();
    pb_uring.driver_type(DriverType::IoUring);
    let fallback_reason = match Runtime::builder().with_proactor(pb_uring).build() {
        Ok(rt) => {
            let dt = rt.driver_type();
            return Ok((rt, dt, None));
        }
        Err(err) => err.to_string(),
    };

    let mut pb_poll = ProactorBuilder::new();
    pb_poll.driver_type(DriverType::Poll);
    let rt = Runtime::builder().with_proactor(pb_poll).build()?;
    let dt = rt.driver_type();
    Ok((rt, dt, Some(fallback_reason)))
}

/// Cooperative one-turn yield back to the `compio` executor/proactor.
pub async fn yield_now() {
    struct YieldNow(bool);
    impl Future for YieldNow {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                Poll::Ready(())
            } else {
                self.0 = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }
    YieldNow(false).await;
}

/// Cooperative budgeting parameters for the `!Send` core-local drain task.
#[derive(Clone, Copy, Debug)]
pub struct PollBudget {
    /// Maximum rows drained per cooperative tick before yielding to the proactor.
    pub max_events_per_tick: usize,
    /// Idle poll interval when waiting for cross-core remote mailbox arrivals.
    pub remote_poll_interval: Duration,
    /// Target WAL staging frame threshold before submitting an async `write_all_at`.
    pub wal_frame_target_bytes: usize,
}

impl Default for PollBudget {
    fn default() -> Self {
        Self {
            max_events_per_tick: 1024,
            remote_poll_interval: Duration::from_micros(200),
            wal_frame_target_bytes: 16 * 1024,
        }
    }
}

struct LocalBypassInner<T> {
    slots: Vec<T>,
    spill: Vec<u8>,
    slot_capacity: usize,
    spill_capacity: usize,
    pushed_local: u64,
    overflow_fallbacks: u64,
}

/// Zero-atomic, `!Send` same-core fast-path slab (`Rc<RefCell<...>>`).
///
/// Same-core emitters push with plain L1 stores (0 atomics, 0 `LOCK` prefixes).
/// The cooperative drain task swaps the slab's vectors with a pre-allocated
/// scratch pair, releasing the `RefCell` borrow before invoking
/// `Processor::on_batch`.
pub struct LocalBypass<T> {
    inner: Rc<RefCell<LocalBypassInner<T>>>,
    drain_waker: Rc<Cell<Option<Waker>>>,
    closed: Rc<Cell<bool>>,
}

impl<T> Clone for LocalBypass<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            drain_waker: self.drain_waker.clone(),
            closed: self.closed.clone(),
        }
    }
}

impl<T: SpillSized> LocalBypass<T> {
    pub fn new(slot_capacity: usize, spill_capacity: usize) -> Self {
        Self {
            inner: Rc::new(RefCell::new(LocalBypassInner {
                slots: Vec::with_capacity(slot_capacity),
                spill: Vec::with_capacity(spill_capacity),
                slot_capacity,
                spill_capacity,
                pushed_local: 0,
                overflow_fallbacks: 0,
            })),
            drain_waker: Rc::new(Cell::new(None)),
            closed: Rc::new(Cell::new(false)),
        }
    }

    /// Returns `true` once the local bypass has been closed for admission.
    #[inline(always)]
    pub fn is_closed(&self) -> bool {
        self.closed.get()
    }

    /// Close the local bypass so all subsequent pushes fail with
    /// [`LocalEmitError::Closed`], while preserving already-buffered rows for
    /// final draining.
    #[inline]
    pub fn close(&self) {
        self.closed.set(true);
        self.wake_drain();
    }

    /// Push one slot + spill bytes with zero atomics.
    ///
    /// Returns:
    /// - `Err(LocalEmitError::Closed)` if the local bypass is closed,
    /// - `Err(LocalEmitError::SpillTooLarge)` if `spill_bytes.len()` exceeds
    ///   the configured local spill capacity,
    /// - `Err(LocalEmitError::Full)` if the local ring is full or re-entrantly
    ///   borrowed, or
    /// - `Ok(())` if admitted.
    #[inline(always)]
    pub fn try_push(&self, slot: T, spill_bytes: &[u8]) -> Result<(), LocalEmitError> {
        self.try_push_returning(slot, spill_bytes)
            .map_err(|(err, _)| err)
    }

    #[inline(always)]
    pub(crate) fn try_push_returning(
        &self,
        slot: T,
        spill_bytes: &[u8],
    ) -> Result<(), (LocalEmitError, T)> {
        if self.closed.get() {
            return Err((LocalEmitError::Closed, slot));
        }
        let Ok(mut guard) = self.inner.try_borrow_mut() else {
            return Err((LocalEmitError::Full, slot));
        };
        if spill_bytes.len() > guard.spill_capacity {
            return Err((LocalEmitError::SpillTooLarge, slot));
        }
        if guard.slots.len() >= guard.slot_capacity
            || guard.spill.len() + spill_bytes.len() > guard.spill_capacity
        {
            guard.overflow_fallbacks += 1;
            return Err((LocalEmitError::Full, slot));
        }
        guard.slots.push(slot);
        if !spill_bytes.is_empty() {
            guard.spill.extend_from_slice(spill_bytes);
        }
        guard.pushed_local += 1;
        drop(guard);
        if let Some(w) = self.drain_waker.take() {
            w.wake();
        }
        Ok(())
    }

    /// Swap out all currently buffered slots & spill bytes into caller scratch buffers.
    #[inline]
    pub fn swap_drain(&self, dst_slots: &mut Vec<T>, dst_spill: &mut Vec<u8>) -> usize {
        dst_slots.clear();
        dst_spill.clear();
        let mut guard = self.inner.borrow_mut();
        if guard.slots.is_empty() {
            return 0;
        }
        std::mem::swap(&mut guard.slots, dst_slots);
        std::mem::swap(&mut guard.spill, dst_spill);
        dst_slots.len()
    }

    #[inline]
    pub fn pending_len(&self) -> usize {
        self.inner.borrow().slots.len()
    }

    #[inline]
    pub fn stats(&self) -> (u64, u64) {
        let g = self.inner.borrow();
        (g.pushed_local, g.overflow_fallbacks)
    }

    #[inline]
    pub fn register_waker(&self, waker: &Waker) {
        self.drain_waker.set(Some(waker.clone()));
    }

    #[inline]
    pub fn wake_drain(&self) {
        if let Some(w) = self.drain_waker.take() {
            w.wake();
        }
    }
}

/// Core-local `!Send` endpoint pairing [`LocalBypass<T>`] (0-atomic same-core path)
/// with `Arc<Pool<T>>` (overflow / re-entrancy / cross-core mailbox).
pub struct CompioLocalEndpoint<T: SpillSized> {
    local: LocalBypass<T>,
    mailbox: Arc<Pool<T>>,
    fallback_cursor: RefCell<Cursor>,
}

impl<T: SpillSized> Clone for CompioLocalEndpoint<T> {
    fn clone(&self) -> Self {
        Self {
            local: self.local.clone(),
            mailbox: self.mailbox.clone(),
            fallback_cursor: RefCell::new(Cursor::default()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalAdmitPath {
    LocalBypass,
    RemoteMailbox,
}

impl<T: SpillSized> CompioLocalEndpoint<T> {
    /// Returns `true` if either the local bypass or its fallback mailbox is closed.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.local.is_closed() || self.mailbox.is_closed()
    }

    /// Close both the local bypass and the cross-core fallback mailbox.
    #[inline]
    pub fn close(&self) {
        self.local.close();
        self.mailbox.close();
    }

    #[inline(always)]
    pub(crate) fn emit_local_classified(
        &self,
        slot: T,
        spill_bytes: &[u8],
    ) -> Result<LocalAdmitPath, (LocalEmitError, Refusal)> {
        match self.local.try_push_returning(slot, spill_bytes) {
            Ok(()) => Ok(LocalAdmitPath::LocalBypass),
            Err((LocalEmitError::Closed, _)) => Err((LocalEmitError::Closed, Refusal::Closed)),
            Err((LocalEmitError::SpillTooLarge, _)) => {
                Err((LocalEmitError::SpillTooLarge, Refusal::SpillTooLarge))
            }
            Err((LocalEmitError::Full | LocalEmitError::MissingBinding, returned)) => {
                match self.emit_mailbox_fallback(returned, spill_bytes) {
                    Ok(()) => Ok(LocalAdmitPath::RemoteMailbox),
                    Err((refusal, _)) => {
                        let err = match refusal {
                            Refusal::Closed | Refusal::WrongRun => LocalEmitError::Closed,
                            Refusal::NoGrant | Refusal::Busy => LocalEmitError::Full,
                            Refusal::SpillTooLarge => LocalEmitError::SpillTooLarge,
                        };
                        Err((err, refusal))
                    }
                }
            }
        }
    }

    #[inline(always)]
    pub fn emit_local(&self, slot: T, spill_bytes: &[u8]) -> Result<(), LocalEmitError> {
        self.emit_local_classified(slot, spill_bytes)
            .map(|_| ())
            .map_err(|(err, _)| err)
    }

    /// Cooperative async backpressure emit: hits 0-atomic [`LocalBypass`] on the
    /// fast path, and if both `LocalBypass` and the fallback mailbox are full,
    /// yields cooperatively to `compio` rather than dropping rows or blocking
    /// the proactor thread.
    pub async fn emit_local_async(
        &self,
        mut slot: T,
        spill_bytes: &[u8],
    ) -> Result<(), LocalEmitError> {
        loop {
            match self.local.try_push_returning(slot, spill_bytes) {
                Ok(()) => return Ok(()),
                Err((LocalEmitError::Closed, _)) => return Err(LocalEmitError::Closed),
                Err((LocalEmitError::SpillTooLarge, _)) => {
                    return Err(LocalEmitError::SpillTooLarge);
                }
                Err((LocalEmitError::Full | LocalEmitError::MissingBinding, returned)) => {
                    match self.emit_mailbox_fallback(returned, spill_bytes) {
                        Ok(()) => return Ok(()),
                        Err((Refusal::NoGrant | Refusal::Busy, back)) => {
                            slot = back;
                            yield_now().await;
                        }
                        Err((Refusal::Closed | Refusal::WrongRun, _)) => {
                            return Err(LocalEmitError::Closed);
                        }
                        Err((Refusal::SpillTooLarge, _)) => {
                            return Err(LocalEmitError::SpillTooLarge);
                        }
                    }
                }
            }
        }
    }

    #[cold]
    fn emit_mailbox_fallback(&self, slot: T, spill_bytes: &[u8]) -> Result<(), (Refusal, T)> {
        if self.local.is_closed() || self.mailbox.is_closed() {
            return Err((Refusal::Closed, slot));
        }
        let mut cursor = self.fallback_cursor.borrow_mut();
        match self.mailbox.offer(&mut cursor, slot, spill_bytes) {
            Ok(_) => {
                self.local.wake_drain();
                Ok(())
            }
            Err((Refusal::WrongRun, returned)) => {
                *cursor = Cursor::default();
                self.mailbox
                    .offer(&mut cursor, returned, spill_bytes)
                    .map(|_| {
                        self.local.wake_drain();
                    })
            }
            Err(e) => Err(e),
        }
    }

    pub fn local_bypass(&self) -> &LocalBypass<T> {
        &self.local
    }

    pub fn remote_mailbox(&self) -> Arc<Pool<T>> {
        self.mailbox.clone()
    }
}

/// `!Send` pool of reusable owned `Vec<u8>` (`compio::buf::IoBuf`) buffers plus
/// ready FNV-1a64-checksummed WAL frames queued for `compio::fs::File::write_all_at`.
pub struct LocalWalQueue {
    free_bufs: Vec<Vec<u8>>,
    ready_frames: VecDeque<Vec<u8>>,
    staging: Vec<u8>,
    frame_target_bytes: usize,
    next_seq: u64,
    pub allocs: u64,
    pub reuses: u64,
}

impl LocalWalQueue {
    pub fn new(pool_buffers: usize, buf_capacity: usize, frame_target_bytes: usize) -> Self {
        let mut free_bufs = Vec::with_capacity(pool_buffers);
        for _ in 0..pool_buffers {
            free_bufs.push(Vec::with_capacity(buf_capacity));
        }
        Self {
            free_bufs,
            ready_frames: VecDeque::new(),
            staging: Vec::with_capacity(buf_capacity),
            frame_target_bytes,
            next_seq: 1,
            allocs: pool_buffers as u64 + 1,
            reuses: 0,
        }
    }

    fn acquire_buf(&mut self, min_cap: usize) -> Vec<u8> {
        if let Some(mut b) = self.free_bufs.pop() {
            b.clear();
            if b.capacity() < min_cap {
                b.reserve(min_cap - b.capacity());
            }
            self.reuses += 1;
            b
        } else {
            self.allocs += 1;
            Vec::with_capacity(min_cap.max(self.frame_target_bytes))
        }
    }

    pub fn recycle_buf(&mut self, mut buf: Vec<u8>) {
        buf.clear();
        if self.free_bufs.len() < 16 {
            self.free_bufs.push(buf);
        }
    }

    /// Append a checksummed framed record into the staging buffer and promote
    /// to `ready_frames` once `frame_target_bytes` is reached.
    pub fn append_frame(&mut self, rows: u32, cols: u32, payload: &[u8]) {
        let payload_len =
            u32::try_from(payload.len()).expect("compio WAL frame payload exceeded u32::MAX");
        let seq = self.next_seq;
        self.next_seq += 1;

        let mut prefix = [0u8; 24];
        prefix[0..4].copy_from_slice(&WAL_FRAME_MAGIC.to_le_bytes());
        prefix[4..12].copy_from_slice(&seq.to_le_bytes());
        prefix[12..16].copy_from_slice(&rows.to_le_bytes());
        prefix[16..20].copy_from_slice(&cols.to_le_bytes());
        prefix[20..24].copy_from_slice(&payload_len.to_le_bytes());
        let checksum = frame_checksum(&prefix, payload);

        self.staging.reserve(WAL_HEADER_LEN + payload.len());
        self.staging.extend_from_slice(&prefix);
        self.staging.extend_from_slice(&checksum.to_le_bytes());
        self.staging.extend_from_slice(payload);

        if self.staging.len() >= self.frame_target_bytes {
            self.seal_staging();
        }
    }

    /// Seal any non-empty staging bytes into a ready owned `Vec<u8>` buffer.
    pub fn seal_staging(&mut self) {
        if self.staging.is_empty() {
            return;
        }
        let replacement = self.acquire_buf(self.frame_target_bytes);
        let ready = std::mem::replace(&mut self.staging, replacement);
        self.ready_frames.push_back(ready);
    }

    pub fn pop_ready(&mut self) -> Option<Vec<u8>> {
        self.ready_frames.pop_front()
    }

    pub fn has_ready(&self) -> bool {
        !self.ready_frames.is_empty()
    }
}

/// `!Send` Arrow IPC WAL processor running directly inside a `compio` core loop.
///
/// Encodes incoming batches into Arrow `RecordBatch`es via [`ArrowProcessor`],
/// serializes each `RecordBatch` as a complete Arrow IPC stream using
/// `arrow_ipc::writer::StreamWriter`, wraps it in an FNV-1a64-checksummed WAL
/// frame inside [`LocalWalQueue`], and stages reusable owned `Vec<u8>` slabs
/// for `compio::fs::File::write_all_at`.
///
/// Use [`read_compio_arrow_wal`] to verify framing/checksums and decode the
/// persisted Arrow `RecordBatch`es back from disk.
pub struct CompioArrowWalProcessor {
    arrow: ArrowProcessor<Box<dyn FnMut(RecordBatch)>>,
    wal_queue: Rc<RefCell<LocalWalQueue>>,
    batches_emitted: Rc<Cell<u64>>,
    rows_encoded: Rc<Cell<u64>>,
    record_batches: Option<Rc<RefCell<Vec<RecordBatch>>>>,
}

impl CompioArrowWalProcessor {
    pub fn new(
        known: &[KnownKey],
        batch_size: usize,
        wal_queue: Rc<RefCell<LocalWalQueue>>,
        retain_batches: bool,
    ) -> Self {
        let batches_emitted = Rc::new(Cell::new(0u64));
        let rows_encoded = Rc::new(Cell::new(0u64));
        let record_batches = retain_batches.then(|| Rc::new(RefCell::new(Vec::new())));

        let q = wal_queue.clone();
        let be = batches_emitted.clone();
        let re = rows_encoded.clone();
        let rb = record_batches.clone();

        let on_batch: Box<dyn FnMut(RecordBatch)> = Box::new(move |batch: RecordBatch| {
            let nrows = batch.num_rows();
            let ncols = batch.num_columns();
            be.set(be.get() + 1);
            re.set(re.get() + nrows as u64);

            // Serialize the real Arrow RecordBatch as a self-contained Arrow IPC stream.
            let mut payload = Vec::with_capacity(4096);
            {
                let mut writer = StreamWriter::try_new(&mut payload, &batch.schema())
                    .expect("create Arrow IPC StreamWriter");
                writer
                    .write(&batch)
                    .expect("write Arrow RecordBatch to IPC stream");
                writer.finish().expect("finish Arrow IPC stream");
            }
            q.borrow_mut()
                .append_frame(nrows as u32, ncols as u32, &payload);

            if let Some(store) = &rb {
                store.borrow_mut().push(batch);
            }
        });

        let arrow = ArrowProcessor::new(known, batch_size, on_batch);

        Self {
            arrow,
            wal_queue,
            batches_emitted,
            rows_encoded,
            record_batches,
        }
    }

    pub fn batches_emitted(&self) -> u64 {
        self.batches_emitted.get()
    }

    pub fn rows_encoded(&self) -> u64 {
        self.rows_encoded.get()
    }

    pub fn take_batches(&self) -> Vec<RecordBatch> {
        self.record_batches
            .as_ref()
            .map(|b| std::mem::take(&mut *b.borrow_mut()))
            .unwrap_or_default()
    }
}

impl<S: SiteDescriptor> Processor<EventSlot<S>> for CompioArrowWalProcessor {
    #[inline]
    fn on_batch(&mut self, items: &[EventSlot<S>], spill_bytes: &[u8]) {
        Processor::<EventSlot<S>>::on_batch(&mut self.arrow, items, spill_bytes);
    }

    fn on_flush(&mut self) {
        Processor::<EventSlot<S>>::on_flush(&mut self.arrow);
        self.wal_queue.borrow_mut().seal_staging();
    }

    fn on_idle(&mut self) {
        Processor::<EventSlot<S>>::on_idle(&mut self.arrow);
        self.wal_queue.borrow_mut().seal_staging();
    }
}

/// Ultra-light `!Send` raw WAL processor (no Arrow encoding) for measuring
/// pure `LocalBypass` + `compio::fs::File::write_all_at` proactor overhead.
pub struct CompioRawWalProcessor {
    wal_queue: Rc<RefCell<LocalWalQueue>>,
    rows: u64,
    scratch: Vec<u8>,
}

impl CompioRawWalProcessor {
    pub fn new(wal_queue: Rc<RefCell<LocalWalQueue>>) -> Self {
        Self {
            wal_queue,
            rows: 0,
            scratch: Vec::with_capacity(4096),
        }
    }

    pub fn rows(&self) -> u64 {
        self.rows
    }
}

impl<S: Copy> Processor<EventSlot<S>> for CompioRawWalProcessor {
    #[inline]
    fn on_batch(&mut self, items: &[EventSlot<S>], spill_bytes: &[u8]) {
        self.rows += items.len() as u64;
        self.scratch.clear();
        self.scratch.reserve(items.len() * 16 + spill_bytes.len());
        for slot in items {
            self.scratch.extend_from_slice(&slot.stamp.to_le_bytes());
            self.scratch.extend_from_slice(&slot.related.to_le_bytes());
        }
        self.scratch.extend_from_slice(spill_bytes);
        self.wal_queue
            .borrow_mut()
            .append_frame(items.len() as u32, 2, &self.scratch);
    }

    fn on_flush(&mut self) {
        self.wal_queue.borrow_mut().seal_staging();
    }

    fn on_idle(&mut self) {
        self.wal_queue.borrow_mut().seal_staging();
    }
}

/// Summary statistics returned when [`run_compio_drain_loop`] finishes.
#[derive(Clone, Copy, Debug)]
pub struct CompioCoreStats {
    pub driver_type: DriverType,
    pub local_rows: u64,
    pub remote_rows: u64,
    pub overflow_fallbacks: u64,
    pub wal_frames_written: u64,
    pub wal_bytes_written: u64,
    pub buf_allocations: u64,
    pub buf_reuses: u64,
    pub cooperative_yields: u64,
}

/// Terminal error returned by [`CompioCoreControl::request_flush`] /
/// [`CompioCoreControl::flush`] once the drain loop has exited or failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompioFlushError {
    /// The core drain loop stopped and closed both admission paths.
    Stopped,
    /// The core drain loop failed during WAL open, write, sync, or close.
    Io(String),
}

impl fmt::Display for CompioFlushError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped => f.write_str("compio drain loop stopped"),
            Self::Io(msg) => write!(f, "compio WAL I/O failure: {msg}"),
        }
    }
}

impl std::error::Error for CompioFlushError {}

struct FlushWaiter {
    id: u64,
    result: Option<Result<u64, CompioFlushError>>,
    waker: Option<Waker>,
}

struct CompioControlState {
    stop: bool,
    next_flush_id: u64,
    waiters: Vec<Rc<RefCell<FlushWaiter>>>,
    terminal: Option<CompioFlushError>,
}

/// Future returned by [`CompioCoreControl::request_flush`] and
/// [`CompioCoreControl::flush`].
///
/// Resolves to `Ok(covered_rows)` once the drain loop has drained and flushed
/// all rows committed before the request, or immediately to
/// `Err(CompioFlushError)` once the drain loop stops or hits a WAL I/O failure.
pub struct CompioFlushFuture {
    control: CompioCoreControl,
    waiter: Option<Rc<RefCell<FlushWaiter>>>,
    immediate: Option<Result<u64, CompioFlushError>>,
}

impl Future for CompioFlushFuture {
    type Output = Result<u64, CompioFlushError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(res) = self.immediate.take() {
            return Poll::Ready(res);
        }
        if let Some(waiter) = &self.waiter {
            let ready = waiter.borrow_mut().result.take();
            if let Some(res) = ready {
                self.waiter = None;
                return Poll::Ready(res);
            }
            if let Some(term) = self.control.terminal_error() {
                self.waiter = None;
                return Poll::Ready(Err(term));
            }
            waiter.borrow_mut().waker = Some(cx.waker().clone());
            self.control.wake_drain();
            return Poll::Pending;
        }
        Poll::Ready(Err(self
            .control
            .terminal_error()
            .unwrap_or(CompioFlushError::Stopped)))
    }
}

impl Drop for CompioFlushFuture {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter.take() {
            let id = waiter.borrow().id;
            if let Ok(mut st) = self.control.state.try_borrow_mut() {
                st.waiters.retain(|w| w.borrow().id != id);
            }
        }
    }
}

/// Handle used by same-core `compio` tasks to request flushes or graceful stop
/// of the core-local drain fiber.
#[derive(Clone)]
pub struct CompioCoreControl {
    state: Rc<RefCell<CompioControlState>>,
    local_waker: Rc<Cell<Option<Waker>>>,
    local_closed: Rc<Cell<bool>>,
    close_mailbox: Rc<dyn Fn()>,
}

impl CompioCoreControl {
    /// Request an asynchronous flush of `LocalBypass`, cross-core mailbox, and
    /// all queued `compio::fs::File` WAL writes.
    ///
    /// Returns `Ok(covered_rows)` once flushed, or `Err(CompioFlushError)`
    /// immediately if the drain loop has already exited or fails on I/O.
    pub fn request_flush(&self) -> CompioFlushFuture {
        let mut st = self.state.borrow_mut();
        if let Some(term) = st.terminal.clone() {
            return CompioFlushFuture {
                control: self.clone(),
                waiter: None,
                immediate: Some(Err(term)),
            };
        }
        let id = st.next_flush_id;
        st.next_flush_id += 1;
        let waiter = Rc::new(RefCell::new(FlushWaiter {
            id,
            result: None,
            waker: None,
        }));
        st.waiters.push(waiter.clone());
        drop(st);
        self.wake_drain();
        CompioFlushFuture {
            control: self.clone(),
            waiter: Some(waiter),
            immediate: None,
        }
    }

    /// Alias for [`Self::request_flush`].
    pub fn flush(&self) -> CompioFlushFuture {
        self.request_flush()
    }

    /// Signal the cooperative drain fiber to close both admission paths, drain
    /// all remaining committed local and remote rows, flush final WAL frames to
    /// disk, and exit.
    pub fn request_stop(&self) {
        self.state.borrow_mut().stop = true;
        self.local_closed.set(true);
        (self.close_mailbox)();
        self.wake_drain();
    }

    /// Returns the terminal drain-loop error once the loop has exited.
    pub fn terminal_error(&self) -> Option<CompioFlushError> {
        self.state.borrow().terminal.clone()
    }

    /// Returns `true` if stop was requested or the drain loop reached a terminal state.
    pub fn is_stopped(&self) -> bool {
        let st = self.state.borrow();
        st.stop || st.terminal.is_some()
    }

    #[inline]
    fn wake_drain(&self) {
        if let Some(w) = self.local_waker.take() {
            w.wake();
        }
    }

    #[inline]
    fn is_stop_requested(&self) -> bool {
        self.state.borrow().stop
    }

    #[inline]
    fn has_pending_flushes(&self) -> bool {
        !self.state.borrow().waiters.is_empty()
    }

    #[inline]
    fn latest_pending_flush_id(&self) -> Option<u64> {
        self.state.borrow().waiters.iter().map(|w| w.borrow().id).max()
    }

    fn resolve_flushes_up_to(&self, max_id: u64, covered_rows: u64) {
        let mut ready = Vec::new();
        {
            let mut st = self.state.borrow_mut();
            let mut i = 0;
            while i < st.waiters.len() {
                if st.waiters[i].borrow().id <= max_id {
                    ready.push(st.waiters.swap_remove(i));
                } else {
                    i += 1;
                }
            }
        }
        for w in ready {
            let waker = {
                let mut wb = w.borrow_mut();
                if wb.result.is_none() {
                    wb.result = Some(Ok(covered_rows));
                }
                wb.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    fn finish_stopped(&self, covered_rows: u64) {
        let waiters = {
            let mut st = self.state.borrow_mut();
            st.stop = true;
            if st.terminal.is_none() {
                st.terminal = Some(CompioFlushError::Stopped);
            }
            std::mem::take(&mut st.waiters)
        };
        for w in waiters {
            let waker = {
                let mut wb = w.borrow_mut();
                if wb.result.is_none() {
                    wb.result = Some(Ok(covered_rows));
                }
                wb.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    fn finish_terminal(&self, err: CompioFlushError) {
        let waiters = {
            let mut st = self.state.borrow_mut();
            st.stop = true;
            if st.terminal.is_none() {
                st.terminal = Some(err.clone());
            }
            std::mem::take(&mut st.waiters)
        };
        for w in waiters {
            let waker = {
                let mut wb = w.borrow_mut();
                if wb.result.is_none() {
                    wb.result = Some(Err(err.clone()));
                }
                wb.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

/// Paired components of one thread-per-core `compio` telemetry proactor.
pub struct CompioCoreBundle<T: SpillSized> {
    pub local_endpoint: CompioLocalEndpoint<T>,
    pub remote_mailbox: Arc<Pool<T>>,
    pub reader: Reader<T>,
    pub control: CompioCoreControl,
}

/// Create the `!Send` core-local bypass + cross-core `Pool<T>` mailbox pair.
pub fn new_compio_core<T: SpillSized + 'static>(
    local_slot_cap: usize,
    local_spill_cap: usize,
    mailbox_config: Config,
) -> CompioCoreBundle<T> {
    let local = LocalBypass::new(local_slot_cap, local_spill_cap);
    let (mailbox, reader) = pool::<T>(mailbox_config);
    let close_mailbox: Rc<dyn Fn()> = {
        let mb = mailbox.clone();
        Rc::new(move || mb.close())
    };
    let control = CompioCoreControl {
        state: Rc::new(RefCell::new(CompioControlState {
            stop: false,
            next_flush_id: 1,
            waiters: Vec::new(),
            terminal: None,
        })),
        local_waker: local.drain_waker.clone(),
        local_closed: local.closed.clone(),
        close_mailbox,
    };
    let local_endpoint = CompioLocalEndpoint {
        local,
        mailbox: mailbox.clone(),
        fallback_cursor: RefCell::new(Cursor::default()),
    };
    CompioCoreBundle {
        local_endpoint,
        remote_mailbox: mailbox,
        reader,
        control,
    }
}

/// Positional async WAL writer abstraction used by
/// [`run_compio_drain_loop_with_writer`] (and implemented for `compio::fs::File`).
pub trait CompioWalWriter {
    fn write_frame_at(
        &mut self,
        buf: Vec<u8>,
        offset: u64,
    ) -> impl Future<Output = BufResult<(), Vec<u8>>>;

    fn sync_data(&mut self) -> impl Future<Output = io::Result<()>>;

    fn close(self) -> impl Future<Output = io::Result<()>>;
}

impl CompioWalWriter for File {
    async fn write_frame_at(&mut self, buf: Vec<u8>, offset: u64) -> BufResult<(), Vec<u8>> {
        self.write_all_at(buf, offset).await
    }

    async fn sync_data(&mut self) -> io::Result<()> {
        File::sync_data(self).await
    }

    async fn close(self) -> io::Result<()> {
        File::close(self).await
    }
}

struct DrainExitGuard<'a, T: SpillSized> {
    local: &'a LocalBypass<T>,
    pool: Arc<Pool<T>>,
    control: &'a CompioCoreControl,
    completed: bool,
}

impl<'a, T: SpillSized> DrainExitGuard<'a, T> {
    fn new(local: &'a LocalBypass<T>, pool: Arc<Pool<T>>, control: &'a CompioCoreControl) -> Self {
        Self {
            local,
            pool,
            control,
            completed: false,
        }
    }

    fn finish_stopped(&mut self, covered_rows: u64) {
        self.local.close();
        self.pool.close();
        self.control.finish_stopped(covered_rows);
        self.completed = true;
    }

    fn finish_io_error(&mut self, err: &io::Error) {
        self.local.close();
        self.pool.close();
        self.control
            .finish_terminal(CompioFlushError::Io(err.to_string()));
        self.completed = true;
    }
}

impl<T: SpillSized> Drop for DrainExitGuard<'_, T> {
    fn drop(&mut self) {
        if !self.completed {
            self.local.close();
            self.pool.close();
            self.control.finish_terminal(CompioFlushError::Stopped);
        }
    }
}

/// Run the `!Send` cooperative budgeted drain loop inside `compio::runtime::Runtime`,
/// draining BOTH `LocalBypass<T>` (same-core, 0-atomic) and `Reader<T>` (cross-core
/// mailbox), and asynchronously flushing owned `Vec<u8>` WAL frames to `wal_path`
/// via `compio::fs::File::write_all_at` with **0 extra OS driver threads**.
///
/// On normal stop, I/O failure, cancellation, or unwind, an RAII guard closes
/// BOTH admission paths (`LocalBypass` and cross-core `Pool`) and resolves all
/// pending and future [`CompioCoreControl::request_flush`] calls.
#[allow(clippy::too_many_arguments)]
pub async fn run_compio_drain_loop<T, P>(
    driver_type: DriverType,
    local: LocalBypass<T>,
    reader: Reader<T>,
    processor: P,
    wal_queue: Rc<RefCell<LocalWalQueue>>,
    wal_path: &Path,
    budget: PollBudget,
    control: CompioCoreControl,
) -> io::Result<(P, CompioCoreStats)>
where
    T: SpillSized,
    P: Processor<T>,
{
    let mut open_guard = DrainExitGuard::new(&local, reader.pool().clone(), &control);
    if let Some(parent) = wal_path.parent()
        && let Err(err) = std::fs::create_dir_all(parent)
    {
        open_guard.finish_io_error(&err);
        return Err(err);
    }
    let file = match File::create(wal_path).await {
        Ok(f) => f,
        Err(err) => {
            open_guard.finish_io_error(&err);
            return Err(err);
        }
    };
    open_guard.completed = true;
    drop(open_guard);

    run_compio_drain_loop_with_writer(
        driver_type,
        local,
        reader,
        processor,
        wal_queue,
        file,
        budget,
        control,
    )
    .await
}

/// Same as [`run_compio_drain_loop`], parameterized by any [`CompioWalWriter`]
/// implementation (for custom async WAL targets and deterministic I/O-failure
/// testing).
#[allow(clippy::too_many_arguments)]
pub async fn run_compio_drain_loop_with_writer<T, P, W>(
    driver_type: DriverType,
    local: LocalBypass<T>,
    mut reader: Reader<T>,
    mut processor: P,
    wal_queue: Rc<RefCell<LocalWalQueue>>,
    mut writer: W,
    budget: PollBudget,
    control: CompioCoreControl,
) -> io::Result<(P, CompioCoreStats)>
where
    T: SpillSized,
    P: Processor<T>,
    W: CompioWalWriter,
{
    let mut exit_guard = DrainExitGuard::new(&local, reader.pool().clone(), &control);

    let mut file_offset: u64 = 0;

    let mut scratch_slots: Vec<T> = Vec::with_capacity(budget.max_events_per_tick.max(256));
    let mut scratch_spill: Vec<u8> = Vec::with_capacity(16 * 1024);

    let mut local_rows: u64 = 0;
    let mut remote_rows: u64 = 0;
    let mut wal_frames_written: u64 = 0;
    let mut wal_bytes_written: u64 = 0;
    let mut cooperative_yields: u64 = 0;

    async fn flush_wal_frames<W: CompioWalWriter>(
        writer: &mut W,
        file_offset: &mut u64,
        wal_queue: &Rc<RefCell<LocalWalQueue>>,
        wal_frames_written: &mut u64,
        wal_bytes_written: &mut u64,
    ) -> io::Result<()> {
        loop {
            let next_buf = wal_queue.borrow_mut().pop_ready();
            let Some(buf) = next_buf else {
                break;
            };
            let len = buf.len() as u64;
            let BufResult(res, recycled) = writer.write_frame_at(buf, *file_offset).await;
            res?;
            *file_offset += len;
            *wal_frames_written += 1;
            *wal_bytes_written += len;
            wal_queue.borrow_mut().recycle_buf(recycled);
        }
        Ok(())
    }

    let io_result: io::Result<()> = async {
        loop {
            let mut drained_this_tick = 0usize;

            // 1. Drain 0-atomic same-core LocalBypass (release RefCell borrow before on_batch!).
            let got_local = local.swap_drain(&mut scratch_slots, &mut scratch_spill);
            if got_local > 0 {
                processor.on_batch(&scratch_slots, &scratch_spill);
                local_rows += got_local as u64;
                drained_this_tick += got_local;
            }

            // 2. Drain cross-core mailbox Pool<T> within remaining cooperative budget.
            let rem_budget = budget
                .max_events_per_tick
                .saturating_sub(drained_this_tick)
                .max(64);
            let got_remote = reader.sweep_active(rem_budget, false, &mut processor);
            if got_remote > 0 {
                remote_rows += got_remote as u64;
                drained_this_tick += got_remote;
            }

            // 3. Submit any ready WAL frames asynchronously.
            if wal_queue.borrow().has_ready() {
                flush_wal_frames(
                    &mut writer,
                    &mut file_offset,
                    &wal_queue,
                    &mut wal_frames_written,
                    &mut wal_bytes_written,
                )
                .await?;
            }

            // 4. Service explicit flush request(s) if pending.
            if let Some(target_id) = control.latest_pending_flush_id() {
                let extra_local = local.swap_drain(&mut scratch_slots, &mut scratch_spill);
                if extra_local > 0 {
                    processor.on_batch(&scratch_slots, &scratch_spill);
                    local_rows += extra_local as u64;
                }
                let mut cut = reader.cut();
                // `Cut::drain_all` invokes `processor.on_flush()` once upon completion.
                let extra_remote = cut.drain_all(budget.max_events_per_tick, &mut processor);
                remote_rows += extra_remote as u64;
                wal_queue.borrow_mut().seal_staging();
                flush_wal_frames(
                    &mut writer,
                    &mut file_offset,
                    &wal_queue,
                    &mut wal_frames_written,
                    &mut wal_bytes_written,
                )
                .await?;
                control.resolve_flushes_up_to(target_id, local_rows + remote_rows);
            }

            // 5. Check graceful stop.
            if control.is_stop_requested() {
                break;
            }

            // 6. Cooperative budget yield vs race-safe LocalWaker + timer idle wait.
            if drained_this_tick > 0
                || local.pending_len() > 0
                || reader.has_pending_data()
                || control.has_pending_flushes()
            {
                cooperative_yields += 1;
                yield_now().await;
            } else {
                let mut timer = std::pin::pin!(compio::time::sleep(budget.remote_poll_interval));
                std::future::poll_fn(|cx| {
                    if local.pending_len() > 0
                        || control.is_stop_requested()
                        || control.has_pending_flushes()
                    {
                        return Poll::Ready(());
                    }
                    local.register_waker(cx.waker());
                    if local.pending_len() > 0
                        || control.is_stop_requested()
                        || control.has_pending_flushes()
                    {
                        return Poll::Ready(());
                    }
                    timer.as_mut().poll(cx)
                })
                .await;
            }
        }

        // Final graceful close + seal + drain of BOTH LocalBypass and cross-core mailbox!
        local.close();
        while !reader.try_seal() {
            let g = reader.sweep_active(budget.max_events_per_tick, true, &mut processor);
            remote_rows += g as u64;
            yield_now().await;
        }
        loop {
            let gl = local.swap_drain(&mut scratch_slots, &mut scratch_spill);
            if gl > 0 {
                processor.on_batch(&scratch_slots, &scratch_spill);
                local_rows += gl as u64;
            }
            let gr = reader.sweep_active(budget.max_events_per_tick, true, &mut processor);
            remote_rows += gr as u64;
            if gl == 0
                && gr == 0
                && !reader.has_pending_data()
                && reader.pool().free_blocks() == reader.pool().allocated_blocks()
            {
                break;
            }
            yield_now().await;
        }

        processor.on_flush();
        wal_queue.borrow_mut().seal_staging();
        flush_wal_frames(
            &mut writer,
            &mut file_offset,
            &wal_queue,
            &mut wal_frames_written,
            &mut wal_bytes_written,
        )
        .await?;
        writer.sync_data().await?;
        writer.close().await?;
        Ok(())
    }
    .await;

    if let Err(err) = io_result {
        exit_guard.finish_io_error(&err);
        return Err(err);
    }

    exit_guard.finish_stopped(local_rows + remote_rows);

    let (_, overflow_fallbacks) = local.stats();
    let (buf_allocations, buf_reuses) = {
        let q = wal_queue.borrow();
        (q.allocs, q.reuses)
    };

    Ok((
        processor,
        CompioCoreStats {
            driver_type,
            local_rows,
            remote_rows,
            overflow_fallbacks,
            wal_frames_written,
            wal_bytes_written,
            buf_allocations,
            buf_reuses,
            cooperative_yields,
        },
    ))
}

struct ParsedFrame<'a> {
    rows: u32,
    cols: u32,
    payload: &'a [u8],
}

fn parse_wal_frames(bytes: &[u8]) -> io::Result<Vec<ParsedFrame<'_>>> {
    let mut pos = 0usize;
    let mut expected_seq = 1u64;
    let mut frames = Vec::new();

    while pos < bytes.len() {
        if pos + WAL_HEADER_LEN > bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated WAL frame header",
            ));
        }
        let prefix: &[u8; 24] = bytes[pos..pos + 24].try_into().unwrap();
        let magic = u32::from_le_bytes(prefix[0..4].try_into().unwrap());
        if magic != WAL_FRAME_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bad WAL frame magic: {magic:#x}"),
            ));
        }
        let seq = u64::from_le_bytes(prefix[4..12].try_into().unwrap());
        if seq != expected_seq {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("WAL seq gap: expected {expected_seq}, got {seq}"),
            ));
        }
        expected_seq += 1;
        let rows = u32::from_le_bytes(prefix[12..16].try_into().unwrap());
        let cols = u32::from_le_bytes(prefix[16..20].try_into().unwrap());
        let payload_len = u32::from_le_bytes(prefix[20..24].try_into().unwrap()) as usize;
        let stored_checksum = u64::from_le_bytes(bytes[pos + 24..pos + 32].try_into().unwrap());
        pos += WAL_HEADER_LEN;
        if pos + payload_len > bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated WAL frame payload",
            ));
        }
        let payload = &bytes[pos..pos + payload_len];
        let expected_checksum = frame_checksum(prefix, payload);
        if stored_checksum != expected_checksum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "WAL frame {seq} checksum mismatch: stored={stored_checksum:#x}, computed={expected_checksum:#x}"
                ),
            ));
        }
        pos += payload_len;
        frames.push(ParsedFrame {
            rows,
            cols,
            payload,
        });
    }

    Ok(frames)
}

/// Verify framed WAL integrity (magic, contiguous sequence numbers, bounds, and
/// FNV-1a64 checksums), returning `(frame_count, total_rows)`.
pub fn verify_wal_file(wal_path: &Path) -> io::Result<(u64, u64)> {
    let bytes = std::fs::read(wal_path)?;
    let frames = parse_wal_frames(&bytes)?;
    let count = frames.len() as u64;
    let total_rows: u64 = frames.iter().map(|f| u64::from(f.rows)).sum();
    Ok((count, total_rows))
}

/// Read back and decode all Arrow IPC `RecordBatch`es written by
/// [`CompioArrowWalProcessor`] from `path`, verifying frame magic, contiguous
/// sequence numbers, FNV-1a64 checksums, Arrow IPC decoding, and header row /
/// column counts.
pub fn read_compio_arrow_wal(path: &Path) -> io::Result<Vec<RecordBatch>> {
    let bytes = std::fs::read(path)?;
    let frames = parse_wal_frames(&bytes)?;
    let mut batches = Vec::with_capacity(frames.len());

    for (idx, frame) in frames.iter().enumerate() {
        let reader = StreamReader::try_new(IoCursor::new(frame.payload), None).map_err(|err| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Arrow IPC StreamReader open failed on frame {}: {err}", idx + 1),
            )
        })?;
        let mut frame_rows = 0usize;
        let mut frame_batches = 0usize;
        for batch_res in reader {
            let batch = batch_res.map_err(|err| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Arrow IPC decode failed on frame {}: {err}", idx + 1),
                )
            })?;
            if batch.num_columns() != frame.cols as usize {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "WAL frame {} column mismatch: header={}, decoded={}",
                        idx + 1,
                        frame.cols,
                        batch.num_columns()
                    ),
                ));
            }
            frame_rows += batch.num_rows();
            frame_batches += 1;
            batches.push(batch);
        }
        if frame_batches == 0 || frame_rows != frame.rows as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "WAL frame {} row count mismatch: header={}, decoded={} (batches={})",
                    idx + 1,
                    frame.rows,
                    frame_rows,
                    frame_batches
                ),
            ));
        }
    }

    Ok(batches)
}
