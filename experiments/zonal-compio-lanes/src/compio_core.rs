//! Thread-per-core `!Send` `compio` proactor adapter with:
//! - 0-atomic `!Send` [`LocalBypass<T>`] same-core ring/double-buffer,
//! - Cross-core `Arc<Pool<T>>` mailbox for remote OS threads,
//! - Cooperative budgeted draining (`PollBudget`, zero extra OS driver threads),
//! - Completion-owned reusable `Vec<u8>` (`compio::buf::IoBuf`) WAL writes via
//!   `compio::fs::File::write_all_at`.
//!
//! 100% safe Rust (`#![deny(unsafe_code)]`).

use arrow_array::RecordBatch;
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
    future::Future,
    io,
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

/// Magic header (`"RWAL"`) written at the start of every WAL frame.
pub const WAL_FRAME_MAGIC: u32 = 0x5257_414C;

/// Create a `compio::runtime::Runtime` preferring `io_uring` on Linux and
/// gracefully falling back to `polling` if `io_uring_setup` is unavailable
/// (e.g., restricted container seccomp).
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
/// scratch pair in ~2 ns, releasing the `RefCell` borrow before invoking
/// `Processor::on_batch`.
pub struct LocalBypass<T> {
    inner: Rc<RefCell<LocalBypassInner<T>>>,
    drain_waker: Rc<Cell<Option<Waker>>>,
}

impl<T> Clone for LocalBypass<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            drain_waker: self.drain_waker.clone(),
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
        }
    }

    /// Push one slot + spill bytes with zero atomics.
    ///
    /// Returns `Err(slot)` if full or re-entrantly borrowed (caller falls back
    /// cleanly to the cross-core `Pool<T>` mailbox).
    #[inline(always)]
    pub fn try_push(&self, slot: T, spill_bytes: &[u8]) -> Result<(), T> {
        let Ok(mut guard) = self.inner.try_borrow_mut() else {
            return Err(slot);
        };
        if guard.slots.len() >= guard.slot_capacity
            || guard.spill.len() + spill_bytes.len() > guard.spill_capacity
        {
            guard.overflow_fallbacks += 1;
            return Err(slot);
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

impl<T: SpillSized> CompioLocalEndpoint<T> {
    #[inline(always)]
    pub fn emit_local(&self, slot: T, spill_bytes: &[u8]) -> Result<(), Refusal> {
        match self.local.try_push(slot, spill_bytes) {
            Ok(()) => Ok(()),
            Err(returned) => self.emit_mailbox_fallback(returned, spill_bytes).map_err(|(e, _)| e),
        }
    }

    /// Cooperative async backpressure emit: hits 0-atomic [`LocalBypass`] on the
    /// fast path, and if both `LocalBypass` and the fallback mailbox are full
    /// (e.g., async disk writes in flight), yields cooperatively to `compio`
    /// rather than dropping rows or blocking the proactor thread.
    pub async fn emit_local_async(&self, mut slot: T, spill_bytes: &[u8]) -> Result<(), Refusal> {
        loop {
            match self.local.try_push(slot, spill_bytes) {
                Ok(()) => return Ok(()),
                Err(returned) => match self.emit_mailbox_fallback(returned, spill_bytes) {
                    Ok(()) => return Ok(()),
                    Err((Refusal::NoGrant | Refusal::Busy, back)) => {
                        slot = back;
                        yield_now().await;
                    }
                    Err((e, _)) => return Err(e),
                },
            }
        }
    }

    #[cold]
    fn emit_mailbox_fallback(&self, slot: T, spill_bytes: &[u8]) -> Result<(), (Refusal, T)> {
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
/// ready WAL frames queued for `compio::fs::File::write_all_at`.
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

    /// Append a framed record into the staging buffer and promote to `ready_frames`
    /// once `frame_target_bytes` is reached.
    pub fn append_frame(&mut self, rows: u32, cols: u32, payload: &[u8]) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.staging.extend_from_slice(&WAL_FRAME_MAGIC.to_le_bytes());
        self.staging.extend_from_slice(&seq.to_le_bytes());
        self.staging.extend_from_slice(&rows.to_le_bytes());
        self.staging.extend_from_slice(&cols.to_le_bytes());
        self.staging
            .extend_from_slice(&(payload.len() as u32).to_le_bytes());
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

/// `!Send` Arrow + WAL processor running directly inside a `compio` core loop.
///
/// Proves that `Processor<T>` requires ZERO `Send` bounds: it owns an
/// `Rc<RefCell<LocalWalQueue>>` and an `ArrowProcessor`, encodes incoming
/// batches into Arrow `RecordBatch`es, and stages serialized WAL frames into
/// reusable `IoBuf` slabs for `compio::fs::File::write_all_at`.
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

            // Serialize a compact, verifiable WAL summary payload for this Arrow batch
            // (column buffer byte lengths + per-column row/null counts).
            let mut payload = Vec::with_capacity(64 + ncols * 8);
            let total_array_bytes: usize = batch
                .columns()
                .iter()
                .map(|c| c.get_array_memory_size())
                .sum();
            payload.extend_from_slice(&(total_array_bytes as u64).to_le_bytes());
            for col in batch.columns() {
                payload.extend_from_slice(&(col.len() as u32).to_le_bytes());
                payload.extend_from_slice(&(col.null_count() as u32).to_le_bytes());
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
        // Pack compact 16-byte `(stamp, related)` record summaries + spill bytes.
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

/// Summary statistics returned when a [`CompioCoreDriver`] finishes.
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

/// Handle used by same-core `compio` tasks to request flushes or graceful stop
/// of the core-local drain fiber.
#[derive(Clone)]
pub struct CompioCoreControl {
    stop: Rc<Cell<bool>>,
    flush_req: Rc<Cell<u64>>,
    flush_done: Rc<Cell<u64>>,
    local_waker: Rc<Cell<Option<Waker>>>,
}

impl CompioCoreControl {
    /// Request an asynchronous flush of `LocalBypass`, cross-core mailbox, and
    /// all queued `compio::fs::File` WAL writes.
    pub async fn flush(&self) {
        let target = self.flush_req.get() + 1;
        self.flush_req.set(target);
        if let Some(w) = self.local_waker.take() {
            w.wake();
        }
        while self.flush_done.get() < target {
            yield_now().await;
        }
    }

    /// Signal the cooperative drain fiber to seal, drain all remaining local
    /// and remote rows, flush final WAL frames to disk, and exit.
    pub fn request_stop(&self) {
        self.stop.set(true);
        if let Some(w) = self.local_waker.take() {
            w.wake();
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
pub fn new_compio_core<T: SpillSized>(
    local_slot_cap: usize,
    local_spill_cap: usize,
    mailbox_config: Config,
) -> CompioCoreBundle<T> {
    let local = LocalBypass::new(local_slot_cap, local_spill_cap);
    let (mailbox, reader) = pool::<T>(mailbox_config);
    let control = CompioCoreControl {
        stop: Rc::new(Cell::new(false)),
        flush_req: Rc::new(Cell::new(0)),
        flush_done: Rc::new(Cell::new(0)),
        local_waker: local.drain_waker.clone(),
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

/// Run the `!Send` cooperative budgeted drain loop inside `compio::runtime::Runtime`,
/// draining BOTH `LocalBypass<T>` (same-core, 0-atomic) and `Reader<T>` (cross-core
/// mailbox), and asynchronously flushing owned `Vec<u8>` WAL frames to `wal_path`
/// via `compio::fs::File::write_all_at` with **0 extra OS driver threads**.
#[allow(clippy::too_many_arguments)]
pub async fn run_compio_drain_loop<T, P>(
    driver_type: DriverType,
    local: LocalBypass<T>,
    mut reader: Reader<T>,
    mut processor: P,
    wal_queue: Rc<RefCell<LocalWalQueue>>,
    wal_path: &Path,
    budget: PollBudget,
    control: CompioCoreControl,
) -> io::Result<(P, CompioCoreStats)>
where
    T: SpillSized,
    P: Processor<T>,
{
    if let Some(parent) = wal_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = File::create(wal_path).await?;
    let mut file_offset: u64 = 0;

    let mut scratch_slots: Vec<T> = Vec::with_capacity(budget.max_events_per_tick.max(256));
    let mut scratch_spill: Vec<u8> = Vec::with_capacity(16 * 1024);

    let mut local_rows: u64 = 0;
    let mut remote_rows: u64 = 0;
    let mut wal_frames_written: u64 = 0;
    let mut wal_bytes_written: u64 = 0;
    let mut cooperative_yields: u64 = 0;

    async fn flush_wal_frames(
        file: &mut File,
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
            let BufResult(res, recycled) = file.write_all_at(buf, *file_offset).await;
            res?;
            *file_offset += len;
            *wal_frames_written += 1;
            *wal_bytes_written += len;
            wal_queue.borrow_mut().recycle_buf(recycled);
        }
        Ok(())
    }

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
        let rem_budget = budget.max_events_per_tick.saturating_sub(drained_this_tick).max(64);
        let got_remote = reader.sweep_active(rem_budget, false, &mut processor);
        if got_remote > 0 {
            remote_rows += got_remote as u64;
            drained_this_tick += got_remote;
        }

        // 3. Submit any ready WAL frames asynchronously to compio::fs::File.
        if wal_queue.borrow().has_ready() {
            flush_wal_frames(
                &mut file,
                &mut file_offset,
                &wal_queue,
                &mut wal_frames_written,
                &mut wal_bytes_written,
            )
            .await?;
        }

        // 4. Service explicit flush request if pending.
        let req = control.flush_req.get();
        if req > control.flush_done.get() {
            let extra_local = local.swap_drain(&mut scratch_slots, &mut scratch_spill);
            if extra_local > 0 {
                processor.on_batch(&scratch_slots, &scratch_spill);
                local_rows += extra_local as u64;
            }
            let mut cut = reader.cut();
            let extra_remote = cut.drain_all(budget.max_events_per_tick, &mut processor);
            remote_rows += extra_remote as u64;
            processor.on_flush();
            wal_queue.borrow_mut().seal_staging();
            flush_wal_frames(
                &mut file,
                &mut file_offset,
                &wal_queue,
                &mut wal_frames_written,
                &mut wal_bytes_written,
            )
            .await?;
            control.flush_done.set(req);
        }

        // 5. Check graceful stop.
        if control.stop.get() {
            break;
        }

        // 6. Cooperative budget yield vs race-safe LocalWaker + timer idle wait (never blocks reactor!).
        if drained_this_tick > 0 || local.pending_len() > 0 || reader.has_pending_data() {
            cooperative_yields += 1;
            yield_now().await;
        } else {
            let mut timer = std::pin::pin!(compio::time::sleep(budget.remote_poll_interval));
            std::future::poll_fn(|cx| {
                if local.pending_len() > 0
                    || control.stop.get()
                    || control.flush_req.get() > control.flush_done.get()
                {
                    return Poll::Ready(());
                }
                local.register_waker(cx.waker());
                if local.pending_len() > 0 {
                    return Poll::Ready(());
                }
                timer.as_mut().poll(cx)
            })
            .await;
        }
    }

    // Final graceful seal + drain of both LocalBypass and cross-core mailbox!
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
        &mut file,
        &mut file_offset,
        &wal_queue,
        &mut wal_frames_written,
        &mut wal_bytes_written,
    )
    .await?;
    file.sync_data().await?;
    file.close().await?;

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

/// Verify and decode WAL frames written to `wal_path`, returning `(frame_count, total_rows)`.
pub fn verify_wal_file(wal_path: &Path) -> io::Result<(u64, u64)> {
    let bytes = std::fs::read(wal_path)?;
    let mut pos = 0usize;
    let mut frames = 0u64;
    let mut total_rows = 0u64;
    let mut expected_seq = 1u64;

    while pos < bytes.len() {
        if pos + 24 > bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated WAL frame header",
            ));
        }
        let magic = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
        if magic != WAL_FRAME_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bad WAL frame magic: {magic:#x}"),
            ));
        }
        let seq = u64::from_le_bytes(bytes[pos + 4..pos + 12].try_into().unwrap());
        if seq != expected_seq {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("WAL seq gap: expected {expected_seq}, got {seq}"),
            ));
        }
        expected_seq += 1;
        let rows = u32::from_le_bytes(bytes[pos + 12..pos + 16].try_into().unwrap());
        let _cols = u32::from_le_bytes(bytes[pos + 16..pos + 20].try_into().unwrap());
        let payload_len = u32::from_le_bytes(bytes[pos + 20..pos + 24].try_into().unwrap()) as usize;
        pos += 24;
        if pos + payload_len > bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated WAL frame payload",
            ));
        }
        pos += payload_len;
        frames += 1;
        total_rows += u64::from(rows);
    }

    Ok((frames, total_rows))
}
