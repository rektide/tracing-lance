//! Decoupled non-blocking Arrow `RecordBatch` tap (`BatchTap`) separating a
//! required synchronous consumer from one or more optional, bounded, lossy
//! subscribers via zero-copy `Arc<RecordBatch>` handoff.
//!
//! # Architecture
//! - **Required-first hot path:** [`BatchTap`] and [`wrap_batch_tap`] always
//!   drive the required sink synchronously before touching any optional tap.
//! - **Zero-clone / zero-pin when full, disconnected, or headroom-guarded:**
//!   [`BatchTapSender::try_tap`] and [`BatchTapSender::try_tap_if`] check
//!   disconnect, bounded `in_flight < capacity`, and optional pin-headroom
//!   predicates *before* cloning `Arc<RecordBatch>`. This prevents optional
//!   subscribers from pinning capped zero-copy `SoaTilePool` memory when write
//!   headroom is low.
//! - **Exact RAII accounting:** every queued or received batch is held by a
//!   [`BatchTapLease`] whose [`Drop`] releases its `Arc<RecordBatch>` before
//!   decrementing `in_flight`, keeping bounded depth exact even if the
//!   receiver is dropped with unread batches queued.
//! - **Pull-friendly receiver + thin thread helper:** [`BatchTapReceiver`] can
//!   be polled directly (`try_recv`, `recv`, `recv_timeout`, `drain_into`) from
//!   `!Send` event loops (such as `compio`), async tasks, or custom threads, or
//!   handed to [`BatchTapReceiver::spawn`] for a dedicated background OS thread.

use arrow_array::RecordBatch;
use std::{
    fmt,
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{
            self, Receiver, RecvError, RecvTimeoutError, SyncSender, TryRecvError, TrySendError,
        },
    },
    thread::{self, JoinHandle},
    time::Duration,
};

/// Point-in-time snapshot of [`BatchTapStats`] counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct BatchTapStatsSnapshot {
    pub forwarded_batches: u64,
    pub forwarded_rows: u64,
    pub dropped_batches: u64,
    pub dropped_rows: u64,
    pub headroom_drops: u64,
    pub disconnected_drops: u64,
    pub queue_high_water: u64,
}

/// Lock-free atomic observability counters shared between [`BatchTapSender`]
/// and [`BatchTapReceiver`] / [`BatchTapHandle`].
#[derive(Debug, Default)]
pub struct BatchTapStats {
    forwarded_batches: AtomicU64,
    forwarded_rows: AtomicU64,
    dropped_batches: AtomicU64,
    dropped_rows: AtomicU64,
    headroom_drops: AtomicU64,
    disconnected_drops: AtomicU64,
    queue_high_water: AtomicU64,
}

impl BatchTapStats {
    /// Capture a relaxed snapshot of all batch tap counters.
    pub fn snapshot(&self) -> BatchTapStatsSnapshot {
        BatchTapStatsSnapshot {
            forwarded_batches: self.forwarded_batches.load(Ordering::Relaxed),
            forwarded_rows: self.forwarded_rows.load(Ordering::Relaxed),
            dropped_batches: self.dropped_batches.load(Ordering::Relaxed),
            dropped_rows: self.dropped_rows.load(Ordering::Relaxed),
            headroom_drops: self.headroom_drops.load(Ordering::Relaxed),
            disconnected_drops: self.disconnected_drops.load(Ordering::Relaxed),
            queue_high_water: self.queue_high_water.load(Ordering::Relaxed),
        }
    }

    #[inline]
    fn record_forwarded(&self, rows: u64) {
        self.forwarded_batches.fetch_add(1, Ordering::Relaxed);
        self.forwarded_rows.fetch_add(rows, Ordering::Relaxed);
    }

    #[inline]
    fn record_full_drop(&self, rows: u64) {
        self.dropped_batches.fetch_add(1, Ordering::Relaxed);
        self.dropped_rows.fetch_add(rows, Ordering::Relaxed);
    }

    #[inline]
    fn record_headroom_drop(&self, rows: u64) {
        self.headroom_drops.fetch_add(1, Ordering::Relaxed);
        self.dropped_batches.fetch_add(1, Ordering::Relaxed);
        self.dropped_rows.fetch_add(rows, Ordering::Relaxed);
    }

    #[inline]
    fn record_disconnected_drop(&self, rows: u64) {
        self.disconnected_drops.fetch_add(1, Ordering::Relaxed);
        self.dropped_batches.fetch_add(1, Ordering::Relaxed);
        self.dropped_rows.fetch_add(rows, Ordering::Relaxed);
    }

    #[inline]
    fn record_high_water(&self, depth: u64) {
        self.queue_high_water.fetch_max(depth, Ordering::Relaxed);
    }
}

#[cfg(test)]
struct SendPauseGate {
    state: Mutex<(bool, bool)>,
    cv: std::sync::Condvar,
}

#[cfg(test)]
impl SendPauseGate {
    fn new() -> Self {
        Self {
            state: Mutex::new((false, false)),
            cv: std::sync::Condvar::new(),
        }
    }

    fn enter_and_wait(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.0 = true;
        self.cv.notify_all();
        while !guard.1 {
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn wait_until_entered(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while !guard.0 {
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn release(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.1 = true;
        self.cv.notify_all();
    }
}

struct BatchTapShared {
    stats: Arc<BatchTapStats>,
    in_flight: Arc<AtomicUsize>,
    receiver_dropped: AtomicBool,
    sender_closed: AtomicBool,
    #[cfg(test)]
    pause_before_send: Mutex<Option<Arc<SendPauseGate>>>,
}

/// RAII lease over a received `Arc<RecordBatch>`.
///
/// Dropping a `BatchTapLease` releases its `Arc<RecordBatch>` reference first
/// and then decrements the tap's in-flight count so bounded queue depth is
/// always exact.
pub struct BatchTapLease {
    batch: Option<Arc<RecordBatch>>,
    in_flight: Arc<AtomicUsize>,
}

impl BatchTapLease {
    /// Borrow the leased [`RecordBatch`].
    #[inline]
    pub fn batch(&self) -> &RecordBatch {
        self.arc().as_ref()
    }

    /// Borrow the underlying shared `Arc<RecordBatch>`.
    #[inline]
    pub fn arc(&self) -> &Arc<RecordBatch> {
        self.batch.as_ref().expect("batch tap lease active until drop")
    }

    /// Number of rows in this batch.
    #[inline]
    pub fn num_rows(&self) -> usize {
        self.batch().num_rows()
    }
}

impl Deref for BatchTapLease {
    type Target = RecordBatch;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.batch()
    }
}

impl fmt::Debug for BatchTapLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchTapLease")
            .field("num_rows", &self.num_rows())
            .field("num_columns", &self.batch().num_columns())
            .finish()
    }
}

impl Drop for BatchTapLease {
    fn drop(&mut self) {
        // Drop the Arc<RecordBatch> before releasing the in-flight slot so any
        // backing zero-copy buffers release their pin before a sender observes
        // freed capacity.
        drop(self.batch.take());
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Create a paired `(BatchTapSender, BatchTapReceiver)` with bounded in-flight
/// batch capacity.
///
/// `capacity` bounds the maximum number of batches in flight (queued plus
/// currently leased by the receiver). Passing `0` is clamped to `1`.
pub fn batch_tap(capacity: usize) -> (BatchTapSender, BatchTapReceiver) {
    let capacity = capacity.max(1);
    let (tx, rx) = mpsc::sync_channel(capacity);
    let shared = Arc::new(BatchTapShared {
        stats: Arc::new(BatchTapStats::default()),
        in_flight: Arc::new(AtomicUsize::new(0)),
        receiver_dropped: AtomicBool::new(false),
        sender_closed: AtomicBool::new(false),
        #[cfg(test)]
        pause_before_send: Mutex::new(None),
    });

    let sender = BatchTapSender {
        tx: Arc::new(Mutex::new(Some(tx))),
        capacity,
        shared: Arc::clone(&shared),
    };
    let receiver = BatchTapReceiver {
        rx,
        capacity,
        shared,
    };
    (sender, receiver)
}

/// Non-blocking, cloneable sender half of a bounded [`batch_tap`] channel.
#[derive(Clone)]
pub struct BatchTapSender {
    tx: Arc<Mutex<Option<SyncSender<BatchTapLease>>>>,
    capacity: usize,
    shared: Arc<BatchTapShared>,
}

enum SendOutcome {
    Forwarded,
    Full(BatchTapLease),
    Disconnected(BatchTapLease),
    Closed(BatchTapLease),
}

impl fmt::Debug for BatchTapSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchTapSender")
            .field("capacity", &self.capacity)
            .field("in_flight", &self.in_flight())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl BatchTapSender {
    /// Explicitly close this tap without blocking.
    ///
    /// Marks the sender side closed so future `try_tap` / `try_tap_if` calls
    /// return `false` cleanly, and drops the sole underlying `mpsc::SyncSender`
    /// under the sender lock so any paired [`BatchTapReceiver`] (or
    /// [`BatchTapHandle::join`]) drains already-queued batches and then
    /// observes linearizable `Disconnected` EOF even while cloned
    /// [`BatchTapSender`] handles (or a returned processor owning one) remain
    /// alive.
    pub fn close(&self) {
        self.shared.sender_closed.store(true, Ordering::Release);
        let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        drop(guard.take());
    }

    /// Returns `true` if this tap has been closed via [`Self::close`] or the
    /// paired [`BatchTapReceiver`] has been dropped.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.shared.sender_closed.load(Ordering::Acquire)
            || self.shared.receiver_dropped.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn install_send_pause(&self, gate: Arc<SendPauseGate>) {
        *self
            .shared
            .pause_before_send
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(gate);
    }

    #[cfg(test)]
    fn maybe_pause_before_send(&self) {
        let gate = self
            .shared
            .pause_before_send
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(gate) = gate {
            gate.enter_and_wait();
        }
    }

    #[inline]
    fn try_reserve_slot(&self) -> Option<usize> {
        self.shared
            .in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur < self.capacity).then_some(cur + 1)
            })
            .ok()
            .map(|prev| prev + 1)
    }

    #[inline]
    fn send_reserved(&self, batch: Arc<RecordBatch>, new_in_flight: usize, rows: u64) -> bool {
        let lease = BatchTapLease {
            batch: Some(batch),
            in_flight: Arc::clone(&self.shared.in_flight),
        };
        #[cfg(test)]
        self.maybe_pause_before_send();

        let outcome = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(tx) => match tx.try_send(lease) {
                    Ok(()) => SendOutcome::Forwarded,
                    Err(TrySendError::Full(lease)) => SendOutcome::Full(lease),
                    Err(TrySendError::Disconnected(lease)) => SendOutcome::Disconnected(lease),
                },
                None => SendOutcome::Closed(lease),
            }
        };

        match outcome {
            SendOutcome::Forwarded => {
                self.shared.stats.record_high_water(new_in_flight as u64);
                self.shared.stats.record_forwarded(rows);
                true
            }
            SendOutcome::Full(lease) => {
                drop(lease);
                self.shared.stats.record_full_drop(rows);
                false
            }
            SendOutcome::Disconnected(lease) => {
                drop(lease);
                self.shared.receiver_dropped.store(true, Ordering::Release);
                self.shared.stats.record_disconnected_drop(rows);
                false
            }
            SendOutcome::Closed(lease) => {
                drop(lease);
                self.shared.stats.record_disconnected_drop(rows);
                false
            }
        }
    }

    #[inline]
    fn try_tap_owned(&self, batch: RecordBatch) -> bool {
        let rows = batch.num_rows() as u64;
        if self.is_closed() {
            self.shared.stats.record_disconnected_drop(rows);
            return false;
        }
        let Some(new_in_flight) = self.try_reserve_slot() else {
            self.shared.stats.record_full_drop(rows);
            return false;
        };
        self.send_reserved(Arc::new(batch), new_in_flight, rows)
    }

    /// Attempt to forward `batch` to the optional subscriber without blocking.
    ///
    /// Checks close/disconnect and `in_flight < capacity` before cloning the
    /// `Arc`. Returns `true` if forwarded or `false` if dropped.
    #[inline]
    pub fn try_tap(&self, batch: &Arc<RecordBatch>) -> bool {
        let rows = batch.num_rows() as u64;
        if self.is_closed() {
            self.shared.stats.record_disconnected_drop(rows);
            return false;
        }
        let Some(new_in_flight) = self.try_reserve_slot() else {
            self.shared.stats.record_full_drop(rows);
            return false;
        };
        self.send_reserved(Arc::clone(batch), new_in_flight, rows)
    }

    /// Attempt to forward `batch` only when room exists *and* `allow_pin()`
    /// returns `true`.
    ///
    /// Checks close/disconnect and `in_flight < capacity` before evaluating
    /// `allow_pin()`. When `allow_pin()` returns `false`, `batch` is never
    /// cloned or pinned, and `headroom_drops`, `dropped_batches`, and
    /// `dropped_rows` are incremented.
    #[inline]
    pub fn try_tap_if(
        &self,
        batch: &Arc<RecordBatch>,
        allow_pin: impl FnOnce() -> bool,
    ) -> bool {
        let rows = batch.num_rows() as u64;
        if self.is_closed() {
            self.shared.stats.record_disconnected_drop(rows);
            return false;
        }
        if self.shared.in_flight.load(Ordering::Acquire) >= self.capacity {
            self.shared.stats.record_full_drop(rows);
            return false;
        }
        if !allow_pin() {
            self.shared.stats.record_headroom_drop(rows);
            return false;
        }
        if self.is_closed() {
            self.shared.stats.record_disconnected_drop(rows);
            return false;
        }
        let Some(new_in_flight) = self.try_reserve_slot() else {
            self.shared.stats.record_full_drop(rows);
            return false;
        };
        self.send_reserved(Arc::clone(batch), new_in_flight, rows)
    }

    /// Shared handle to this tap's atomic observability counters.
    #[inline]
    pub fn stats(&self) -> Arc<BatchTapStats> {
        Arc::clone(&self.shared.stats)
    }

    /// Configured maximum number of in-flight batches.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Current number of batches queued or leased by the receiver.
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.shared.in_flight.load(Ordering::Acquire)
    }
}

/// Combinator wrapping a required `Arc<RecordBatch>` consumer alongside one or
/// more optional non-blocking [`BatchTapSender`] subscribers.
///
/// # Shutdown Ordering
/// When this combinator is moved into a processor driven by a background driver
/// (e.g., `DriverHandle::shutdown()`), the returned processor still owns the
/// [`BatchTapSender`]s. Drop the returned processor (`drop(driver.shutdown())`)
/// or explicitly call [`BatchTapSender::close`] / [`BatchTap::close_taps`]
/// before calling [`BatchTapHandle::join`]; otherwise `join()` will block
/// waiting for the sender side to close.
pub struct BatchTap<Req> {
    required: Req,
    taps: Vec<BatchTapSender>,
}

impl<Req> BatchTap<Req> {
    /// Attach an additional optional subscriber for multi-subscriber fan-out.
    pub fn with_tap(mut self, extra_tap: BatchTapSender) -> Self {
        self.taps.push(extra_tap);
        self
    }

    /// Borrow the inner required consumer.
    #[inline]
    pub fn required(&self) -> &Req {
        &self.required
    }

    /// Mutably borrow the inner required consumer.
    #[inline]
    pub fn required_mut(&mut self) -> &mut Req {
        &mut self.required
    }

    /// Unwrap and return the inner required consumer, dropping this
    /// combinator's tap senders.
    pub fn into_inner(self) -> Req {
        self.required
    }

    /// Borrow the attached optional [`BatchTapSender`]s.
    #[inline]
    pub fn taps(&self) -> &[BatchTapSender] {
        &self.taps
    }

    /// Explicitly close every attached optional [`BatchTapSender`] without
    /// blocking so paired receivers drain queued batches and observe EOF even
    /// while this combinator or cloned senders remain alive.
    pub fn close_taps(&self) {
        for tap in &self.taps {
            tap.close();
        }
    }
}

impl<Req: FnMut(Arc<RecordBatch>)> BatchTap<Req> {
    /// Create a [`BatchTap`] combining a required consumer with an initial
    /// optional [`BatchTapSender`].
    pub fn new(required: Req, tap: BatchTapSender) -> Self {
        Self {
            required,
            taps: vec![tap],
        }
    }

    /// Deliver `batch` to the required consumer first, then non-blockingly tap
    /// every attached optional subscriber.
    #[inline]
    pub fn push(&mut self, batch: RecordBatch) {
        self.push_arc(Arc::new(batch));
    }

    /// Deliver a shared `Arc<RecordBatch>` to the required consumer first, then
    /// non-blockingly tap every attached optional subscriber.
    #[inline]
    pub fn push_arc(&mut self, batch: Arc<RecordBatch>) {
        (self.required)(Arc::clone(&batch));
        for tap in &self.taps {
            tap.try_tap(&batch);
        }
    }

    /// Deliver `batch` to the required consumer first, then tap each optional
    /// subscriber only when `allow_pin()` permits pinning.
    #[inline]
    pub fn push_with_guard(&mut self, batch: RecordBatch, allow_pin: impl FnMut() -> bool) {
        self.push_arc_with_guard(Arc::new(batch), allow_pin);
    }

    /// Deliver a shared `Arc<RecordBatch>` to the required consumer first, then
    /// tap each optional subscriber only when `allow_pin()` permits pinning.
    #[inline]
    pub fn push_arc_with_guard(
        &mut self,
        batch: Arc<RecordBatch>,
        mut allow_pin: impl FnMut() -> bool,
    ) {
        (self.required)(Arc::clone(&batch));
        for tap in &self.taps {
            tap.try_tap_if(&batch, &mut allow_pin);
        }
    }

    /// Convert this combinator into a `FnMut(RecordBatch)` callback suitable
    /// for [`crate::ArrowProcessor::new`].
    pub fn into_callback(mut self) -> impl FnMut(RecordBatch) {
        move |batch| self.push(batch)
    }
}

impl<Req: fmt::Debug> fmt::Debug for BatchTap<Req> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchTap")
            .field("required", &self.required)
            .field("taps", &self.taps)
            .finish()
    }
}

/// Wrap an existing `FnMut(RecordBatch)` required sink with a non-blocking
/// [`BatchTapSender`].
///
/// Always runs `required` first. When `tap` is already closed, disconnected, or
/// full, passes `batch` by value directly to `required` with zero `Arc`
/// allocation and zero [`RecordBatch::clone`].
///
/// # Shutdown Ordering
/// The returned closure owns `tap`. When installed in a processor driven by a
/// background driver, drop the returned processor (`drop(driver.shutdown())`)
/// or call [`BatchTapSender::close`] on a retained clone before calling
/// [`BatchTapHandle::join`]; binding `let _proc = driver.shutdown();` keeps the
/// sender alive until end of scope and will deadlock a subsequent `join()`.
pub fn wrap_batch_tap<Req: FnMut(RecordBatch)>(
    mut required: Req,
    tap: BatchTapSender,
) -> impl FnMut(RecordBatch) {
    move |batch: RecordBatch| {
        let rows = batch.num_rows() as u64;
        if tap.is_closed() {
            required(batch);
            tap.shared.stats.record_disconnected_drop(rows);
            return;
        }
        if tap.shared.in_flight.load(Ordering::Acquire) >= tap.capacity {
            required(batch);
            tap.shared.stats.record_full_drop(rows);
            return;
        }
        let tapped = batch.clone();
        required(batch);
        tap.try_tap_owned(tapped);
    }
}

/// Pull-friendly consumer half paired with [`BatchTapSender`].
///
/// Can be driven directly from `!Send` event loops, async tasks, or custom
/// threads via [`Self::try_recv`], [`Self::recv`], [`Self::recv_timeout`], or
/// [`Self::drain_into`], or moved into a background thread via [`Self::spawn`].
pub struct BatchTapReceiver {
    rx: Receiver<BatchTapLease>,
    capacity: usize,
    shared: Arc<BatchTapShared>,
}

impl fmt::Debug for BatchTapReceiver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchTapReceiver")
            .field("capacity", &self.capacity)
            .field("in_flight", &self.in_flight())
            .finish()
    }
}

impl BatchTapReceiver {
    /// Attempt to receive the next [`BatchTapLease`] without blocking.
    ///
    /// Drains any already-queued batches before returning
    /// [`TryRecvError::Disconnected`] after [`BatchTapSender::close`] or all
    /// senders dropping. Once `Disconnected` is returned, EOF is final.
    #[inline]
    pub fn try_recv(&self) -> Result<BatchTapLease, TryRecvError> {
        self.rx.try_recv()
    }

    /// Block until the next [`BatchTapLease`] arrives, [`BatchTapSender::close`]
    /// is called (after queued batches drain), or all senders drop.
    #[inline]
    pub fn recv(&self) -> Result<BatchTapLease, RecvError> {
        self.rx.recv()
    }

    /// Block until the next [`BatchTapLease`] arrives, `timeout` elapses,
    /// [`BatchTapSender::close`] is called (after queued batches drain), or
    /// all senders drop.
    #[inline]
    pub fn recv_timeout(&self, timeout: Duration) -> Result<BatchTapLease, RecvTimeoutError> {
        self.rx.recv_timeout(timeout)
    }

    /// Cooperatively drain up to `max_batches` queued batches without blocking,
    /// passing each [`BatchTapLease`] to `on_batch`.
    ///
    /// Returns the number of batches processed.
    pub fn drain_into<F: FnMut(BatchTapLease)>(
        &self,
        on_batch: &mut F,
        max_batches: usize,
    ) -> usize {
        let mut drained = 0;
        while drained < max_batches {
            match self.try_recv() {
                Ok(lease) => {
                    on_batch(lease);
                    drained += 1;
                }
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        drained
    }

    /// Shared handle to this tap's atomic observability counters.
    #[inline]
    pub fn stats(&self) -> Arc<BatchTapStats> {
        Arc::clone(&self.shared.stats)
    }

    /// Configured maximum number of in-flight batches.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Current number of batches queued or leased by the receiver.
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.shared.in_flight.load(Ordering::Acquire)
    }

    /// Spawn a dedicated background OS thread looping on [`Self::recv`],
    /// driving `on_batch` until all paired [`BatchTapSender`]s drop, and
    /// returning `on_batch` from [`BatchTapHandle::join`].
    pub fn spawn<F: FnMut(BatchTapLease) + Send + 'static>(
        self,
        mut on_batch: F,
    ) -> BatchTapHandle<F> {
        let stats = self.stats();
        let join = thread::Builder::new()
            .name("trace-arrow-batch-tap".into())
            .spawn(move || {
                while let Ok(lease) = self.recv() {
                    on_batch(lease);
                }
                on_batch
            })
            .expect("failed to spawn trace-arrow batch tap thread");
        BatchTapHandle { join, stats }
    }
}

impl Drop for BatchTapReceiver {
    fn drop(&mut self) {
        self.shared.receiver_dropped.store(true, Ordering::Release);
    }
}

/// Join handle for a background optional-consumer thread created by
/// [`BatchTapReceiver::spawn`].
pub struct BatchTapHandle<F> {
    join: JoinHandle<F>,
    stats: Arc<BatchTapStats>,
}

impl<F> fmt::Debug for BatchTapHandle<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchTapHandle")
            .field("stats", &self.stats.snapshot())
            .finish()
    }
}

impl<F> BatchTapHandle<F> {
    /// Shared handle to this tap's atomic observability counters.
    #[inline]
    pub fn stats(&self) -> Arc<BatchTapStats> {
        Arc::clone(&self.stats)
    }

    /// Wait for the background thread to finish draining after all paired
    /// [`BatchTapSender`]s drop or [`BatchTapSender::close`] is called,
    /// returning the owned callback `F`.
    ///
    /// # Shutdown Ordering
    /// Always drop the processor holding any [`BatchTapSender`] (for example,
    /// `drop(driver.shutdown())` rather than `let _proc = driver.shutdown();`)
    /// **or** explicitly call [`BatchTapSender::close`] /
    /// [`BatchTap::close_taps`] before calling `join()`. Otherwise, any
    /// remaining open [`BatchTapSender`] keeps the channel open and `join()`
    /// will block indefinitely.
    pub fn join(self) -> F {
        self.join
            .join()
            .expect("batch tap worker thread panicked")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ArrowProcessor, KnownKey};
    use arrow_array::UInt64Array;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::atomic::AtomicUsize;
    use std::time::Instant;
    use trace_event::{DirectSite, InstantClock, Kind, ScalarTag, direct_event_2};
    use trace_lease::Processor;

    static TEST_SITE: DirectSite = DirectSite {
        target: "test::tap",
        name: "row_tick",
        level: 2,
        fields: &["worker", "seq"],
    };

    fn make_batch(start: u64, rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::UInt64, false)]));
        let vals = UInt64Array::from_iter_values(start..(start + rows as u64));
        RecordBatch::try_new(schema, vec![Arc::new(vals)]).expect("valid test batch")
    }

    #[test]
    fn batch_tap_isolates_required_arrow_sink_from_50ms_stalled_optional() {
        const TOTAL_BATCHES: usize = 20;
        const ROWS_PER_BATCH: usize = 16;
        const TOTAL_ROWS: usize = TOTAL_BATCHES * ROWS_PER_BATCH;

        let (tx, rx) = batch_tap(2);
        let tap_stats = tx.stats();

        let stalled = Arc::new(AtomicBool::new(false));
        let stalled_worker = Arc::clone(&stalled);
        let opt_batches = Arc::new(AtomicU64::new(0));
        let opt_rows = Arc::new(AtomicU64::new(0));
        let ob = Arc::clone(&opt_batches);
        let or = Arc::clone(&opt_rows);

        let mut slept = false;
        let handle = rx.spawn(move |lease: BatchTapLease| {
            if !slept {
                slept = true;
                stalled_worker.store(true, Ordering::Release);
                thread::sleep(Duration::from_millis(50));
            }
            ob.fetch_add(1, Ordering::Relaxed);
            or.fetch_add(lease.num_rows() as u64, Ordering::Relaxed);
            drop(lease);
        });

        let req_batches = Arc::new(AtomicUsize::new(0));
        let req_rows = Arc::new(AtomicUsize::new(0));
        let rb = Arc::clone(&req_batches);
        let rr = Arc::clone(&req_rows);

        let batch_tap_comb = BatchTap::new(
            move |batch: Arc<RecordBatch>| {
                rb.fetch_add(1, Ordering::Relaxed);
                rr.fetch_add(batch.num_rows(), Ordering::Relaxed);
            },
            tx,
        );

        let known = [KnownKey::u64("worker"), KnownKey::u64("seq")];
        let mut arrow = ArrowProcessor::new(&known, ROWS_PER_BATCH, batch_tap_comb.into_callback());
        let clock = InstantClock::new();

        let emit_one_batch = |arrow: &mut ArrowProcessor<_>, batch_idx: usize| {
            let mut events = Vec::with_capacity(ROWS_PER_BATCH);
            for r in 0..ROWS_PER_BATCH {
                let seq = (batch_idx * ROWS_PER_BATCH + r) as u64;
                events.push(direct_event_2(
                    &TEST_SITE,
                    &clock,
                    Kind::Event,
                    0,
                    (0, ScalarTag::U64, 1),
                    (1, ScalarTag::U64, seq),
                ));
            }
            arrow.on_batch(&events, &[]);
        };

        // Prime batch 0 so the optional consumer enters its 50 ms stall deterministically.
        emit_one_batch(&mut arrow, 0);
        assert_eq!(req_batches.load(Ordering::Relaxed), 1);
        while !stalled.load(Ordering::Acquire) {
            thread::yield_now();
        }

        // Stream the remaining 19 batches through ArrowProcessor while optional is stalled 50 ms.
        let started = Instant::now();
        for b in 1..TOTAL_BATCHES {
            emit_one_batch(&mut arrow, b);
        }
        let elapsed = started.elapsed();

        assert_eq!(req_batches.load(Ordering::Relaxed), TOTAL_BATCHES);
        assert_eq!(req_rows.load(Ordering::Relaxed), TOTAL_ROWS);
        assert!(
            elapsed < Duration::from_millis(20),
            "required Arrow sink must not stall on 50ms optional consumer (elapsed={elapsed:?})"
        );

        let snap = tap_stats.snapshot();
        assert!(snap.dropped_batches > 0, "expected dropped batches: {snap:?}");
        assert_eq!(
            snap.forwarded_batches + snap.dropped_batches,
            TOTAL_BATCHES as u64,
            "forwarded + dropped batches must equal emitted total: {snap:?}"
        );
        assert_eq!(
            snap.forwarded_rows + snap.dropped_rows,
            TOTAL_ROWS as u64,
            "forwarded + dropped rows must equal total rows: {snap:?}"
        );
        assert!(
            snap.queue_high_water <= 2,
            "high water must respect capacity=2: {snap:?}"
        );

        // Dropping ArrowProcessor drops the BatchTapSender and lets the worker finish cleanly.
        drop(arrow);
        let handle_stats = handle.stats();
        let _worker = handle.join();
        let final_snap = handle_stats.snapshot();
        assert_eq!(opt_batches.load(Ordering::Relaxed), final_snap.forwarded_batches);
        assert_eq!(opt_rows.load(Ordering::Relaxed), final_snap.forwarded_rows);
        assert_eq!(
            final_snap.forwarded_batches + final_snap.dropped_batches,
            TOTAL_BATCHES as u64
        );
        assert_eq!(
            final_snap.forwarded_rows + final_snap.dropped_rows,
            TOTAL_ROWS as u64
        );
    }

    #[test]
    fn batch_tap_headroom_guard_prevents_pinning_when_predicate_false() {
        let (tx, rx) = batch_tap(2);
        let allow_pin = AtomicBool::new(false);

        // 1. Shed 3 batches while headroom predicate is false: zero extra Arc refcount!
        for i in 0..3u64 {
            let batch = Arc::new(make_batch(i * 10, 10));
            assert_eq!(Arc::strong_count(&batch), 1);
            let forwarded = tx.try_tap_if(&batch, || allow_pin.load(Ordering::Acquire));
            assert!(!forwarded);
            assert_eq!(
                Arc::strong_count(&batch),
                1,
                "shed batch must never be cloned/pinned"
            );
            assert_eq!(tx.in_flight(), 0);
        }

        let snap_shed = tx.stats().snapshot();
        assert_eq!(snap_shed.headroom_drops, 3);
        assert_eq!(snap_shed.dropped_batches, 3);
        assert_eq!(snap_shed.dropped_rows, 30);
        assert_eq!(snap_shed.forwarded_batches, 0);
        assert_eq!(snap_shed.forwarded_rows, 0);

        // 2. Restore headroom: next 2 batches forward and pin cleanly up to capacity = 2.
        allow_pin.store(true, Ordering::Release);
        let b1 = Arc::new(make_batch(100, 7));
        let b2 = Arc::new(make_batch(200, 9));
        assert!(tx.try_tap_if(&b1, || allow_pin.load(Ordering::Acquire)));
        assert!(tx.try_tap_if(&b2, || allow_pin.load(Ordering::Acquire)));
        assert_eq!(Arc::strong_count(&b1), 2);
        assert_eq!(Arc::strong_count(&b2), 2);
        assert_eq!(tx.in_flight(), 2);

        // 3. When already at capacity, allow_pin must NOT be invoked and drop is a full drop,
        //    not a headroom drop.
        let b3 = Arc::new(make_batch(300, 5));
        let mut predicate_called = false;
        let forwarded = tx.try_tap_if(&b3, || {
            predicate_called = true;
            false
        });
        assert!(!forwarded);
        assert!(!predicate_called, "allow_pin must not run when queue is full");
        assert_eq!(Arc::strong_count(&b3), 1);

        let snap_full = tx.stats().snapshot();
        assert_eq!(snap_full.headroom_drops, 3);
        assert_eq!(snap_full.dropped_batches, 4);
        assert_eq!(snap_full.dropped_rows, 35);
        assert_eq!(snap_full.forwarded_batches, 2);
        assert_eq!(snap_full.forwarded_rows, 16);
        assert_eq!(snap_full.queue_high_water, 2);

        // 4. Draining leases releases pins and drops Arc strong counts back to 1.
        let l1 = rx.try_recv().expect("b1 queued");
        assert_eq!(l1.num_rows(), 7);
        assert_eq!(l1.batch().num_columns(), 1);
        assert!(Arc::ptr_eq(l1.arc(), &b1));
        assert_eq!(l1.column(0).len(), 7); // Deref<Target = RecordBatch>
        drop(l1);
        assert_eq!(Arc::strong_count(&b1), 1);
        assert_eq!(tx.in_flight(), 1);

        let l2 = rx.try_recv().expect("b2 queued");
        assert_eq!(l2.num_rows(), 9);
        drop(l2);
        assert_eq!(Arc::strong_count(&b2), 1);
        assert_eq!(tx.in_flight(), 0);

        // 5. Verify BatchTap::push_with_guard drives required first and respects predicate.
        let mut req_rows = 0usize;
        let mut comb = BatchTap::new(
            |b: Arc<RecordBatch>| {
                req_rows += b.num_rows();
            },
            tx.clone(),
        );
        comb.push_with_guard(make_batch(400, 4), || false);
        comb.push_with_guard(make_batch(500, 6), || true);
        assert_eq!(req_rows, 10);
        let l3 = rx.try_recv().expect("guarded batch delivered");
        assert_eq!(l3.num_rows(), 6);
        drop(l3);
        assert_eq!(tx.in_flight(), 0);
        assert_eq!(tx.stats().snapshot().headroom_drops, 4);
    }

    #[test]
    fn batch_tap_pull_drain_into_and_disconnected_receiver() {
        // Capacity 0 clamps to 1.
        let (tx0, rx0) = batch_tap(0);
        assert_eq!(tx0.capacity(), 1);
        assert_eq!(rx0.capacity(), 1);
        drop((tx0, rx0));

        // Multi-subscriber BatchTap + bounded cooperative drain_into(&mut f, 2).
        let (tx1, rx1) = batch_tap(4);
        let (tx2, rx2) = batch_tap(4);
        let req_count = Arc::new(AtomicUsize::new(0));
        let rc = Arc::clone(&req_count);
        let mut tap = BatchTap::new(
            move |b: Arc<RecordBatch>| {
                rc.fetch_add(b.num_rows(), Ordering::Relaxed);
            },
            tx1.clone(),
        )
        .with_tap(tx2.clone());

        for i in 0..4u64 {
            tap.push(make_batch(i * 5, 5));
        }
        assert_eq!(req_count.load(Ordering::Relaxed), 20);
        assert_eq!(tx1.in_flight(), 4);
        assert_eq!(tx2.in_flight(), 4);

        // Drain rx1 in bounded cooperative turns of 2.
        let mut rx1_rows = 0usize;
        let mut on_batch = |lease: BatchTapLease| {
            rx1_rows += lease.num_rows();
        };
        assert_eq!(rx1.drain_into(&mut on_batch, 2), 2);
        assert_eq!(tx1.in_flight(), 2);
        assert_eq!(rx1.drain_into(&mut on_batch, 2), 2);
        assert_eq!(tx1.in_flight(), 0);
        assert_eq!(rx1.drain_into(&mut on_batch, 2), 0);
        assert_eq!(rx1_rows, 20);
        assert!(matches!(
            rx1.recv_timeout(Duration::from_millis(2)),
            Err(RecvTimeoutError::Timeout)
        ));

        // Drop rx2 while 4 unread batches are still queued: all leases must auto-drop
        // so in_flight returns to 0 immediately.
        drop(rx2);
        assert_eq!(tx2.in_flight(), 0);

        // Drop rx1 as well and push more batches through tap: required must lose 0
        // rows and disconnected_drops must count every shed batch with zero panics.
        drop(rx1);
        for i in 4..9u64 {
            tap.push(make_batch(i * 5, 5));
        }
        assert_eq!(req_count.load(Ordering::Relaxed), 45);

        let snap1 = tx1.stats().snapshot();
        assert_eq!(snap1.forwarded_batches, 4);
        assert_eq!(snap1.forwarded_rows, 20);
        assert_eq!(snap1.disconnected_drops, 5);
        assert_eq!(snap1.dropped_batches, 5);
        assert_eq!(snap1.dropped_rows, 25);

        let snap2 = tx2.stats().snapshot();
        assert_eq!(snap2.disconnected_drops, 5);
        assert_eq!(snap2.dropped_batches, 5);

        // Exercise wrap_batch_tap with an FnMut(RecordBatch) sink across open,
        // full, and disconnected states.
        let (wtx, wrx) = batch_tap(1);
        let mut wrapped_req_rows = 0usize;
        let mut wrapped = wrap_batch_tap(
            |b: RecordBatch| {
                wrapped_req_rows += b.num_rows();
            },
            wtx.clone(),
        );
        wrapped(make_batch(0, 3)); // forwarded
        wrapped(make_batch(3, 4)); // full drop (zero Arc alloc / zero clone)
        assert_eq!(wtx.in_flight(), 1);
        let leased = wrx.try_recv().expect("first wrapped batch");
        assert_eq!(leased.num_rows(), 3);
        drop(leased);
        assert_eq!(wtx.in_flight(), 0);

        drop(wrx);
        wrapped(make_batch(7, 5)); // disconnected drop (zero Arc alloc / zero clone)
        drop(wrapped);
        assert_eq!(wrapped_req_rows, 12);

        let wsnap = wtx.stats().snapshot();
        assert_eq!(wsnap.forwarded_batches, 1);
        assert_eq!(wsnap.forwarded_rows, 3);
        assert_eq!(wsnap.dropped_batches, 2);
        assert_eq!(wsnap.dropped_rows, 9);
        assert_eq!(wsnap.disconnected_drops, 1);
    }

    #[test]
    fn batch_tap_sender_close_unblocks_join_while_sender_still_alive() {
        // 1. Closing an empty channel while a cloned BatchTapSender stays alive
        //    must wake and unblock BatchTapHandle::join() immediately.
        {
            let (tx, rx) = batch_tap(2);
            let kept_alive = tx.clone();
            assert!(!tx.is_closed());
            assert!(!kept_alive.is_closed());

            let seen_batches = Arc::new(AtomicUsize::new(0));
            let seen_bg = Arc::clone(&seen_batches);
            let handle = rx.spawn(move |_lease| {
                seen_bg.fetch_add(1, Ordering::Relaxed);
            });

            // Give the worker thread a moment to park inside `recv()`.
            thread::sleep(Duration::from_millis(10));

            let started = Instant::now();
            tx.close();
            assert!(tx.is_closed());
            assert!(kept_alive.is_closed());

            // Subsequent taps on any live clone must fail cleanly without blocking.
            let b = Arc::new(make_batch(0, 4));
            assert!(!kept_alive.try_tap(&b));
            assert!(!kept_alive.try_tap_if(&b, || true));
            assert_eq!(Arc::strong_count(&b), 1);

            let _worker = handle.join();
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_millis(250),
                "join() after close() on empty channel took too long: {elapsed:?}"
            );
            assert_eq!(seen_batches.load(Ordering::Relaxed), 0);
            assert_eq!(kept_alive.stats().snapshot().disconnected_drops, 2);
            drop((tx, kept_alive));
        }

        // 2. Closing a FULL channel (capacity = 2, 2 batches queued while receiver
        //    is paused) while BatchTapSender stays alive must drain BOTH queued
        //    batches cleanly and then let BatchTapHandle::join() return immediately.
        {
            let (tx, rx) = batch_tap(2);
            let kept_alive = tx.clone();

            let b1 = Arc::new(make_batch(10, 5));
            let b2 = Arc::new(make_batch(20, 7));
            assert!(tx.try_tap(&b1));
            assert!(tx.try_tap(&b2));
            assert_eq!(tx.in_flight(), 2);

            // Queue is full (capacity = 2); extra batch is dropped as full.
            let b3 = Arc::new(make_batch(30, 3));
            assert!(!tx.try_tap(&b3));

            // Close while full AND while `tx` and `kept_alive` stay alive!
            tx.close();
            assert!(tx.is_closed());
            assert!(kept_alive.is_closed());
            // Idempotent repeat close must never block.
            kept_alive.close();

            // Spawning the receiver only AFTER filling + closing guarantees the
            // channel was completely full when `close()` ran.
            let drained_rows = Arc::new(AtomicUsize::new(0));
            let drained_batches = Arc::new(AtomicUsize::new(0));
            let dr = Arc::clone(&drained_rows);
            let db = Arc::clone(&drained_batches);

            let started = Instant::now();
            let handle = rx.spawn(move |lease| {
                db.fetch_add(1, Ordering::Relaxed);
                dr.fetch_add(lease.num_rows(), Ordering::Relaxed);
            });

            let _worker = handle.join();
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_millis(250),
                "join() after close() on full channel took too long: {elapsed:?}"
            );
            assert_eq!(drained_batches.load(Ordering::Relaxed), 2);
            assert_eq!(drained_rows.load(Ordering::Relaxed), 12);
            assert_eq!(kept_alive.in_flight(), 0);
            assert_eq!(Arc::strong_count(&b1), 1);
            assert_eq!(Arc::strong_count(&b2), 1);

            // Also verify BatchTap::close_taps() works end-to-end.
            let (ct_tx, ct_rx) = batch_tap(2);
            let comb = BatchTap::new(|_b: Arc<RecordBatch>| {}, ct_tx);
            let ct_handle = ct_rx.spawn(|_lease| {});
            comb.close_taps();
            let _ = ct_handle.join();
            drop((comb, tx, kept_alive));
        }
    }

    #[test]
    fn close_during_tap_admission_never_strands_lease() {
        let (tx, rx) = batch_tap(1);
        let tx2 = tx.clone();
        let batch = Arc::new(make_batch(0, 4));
        assert_eq!(Arc::strong_count(&batch), 1);

        let sent = tx.try_tap_if(&batch, || {
            tx2.close();
            true
        });
        assert!(!sent, "close during allow_pin must refuse without pinning");
        assert_eq!(
            Arc::strong_count(&batch),
            1,
            "refused batch must not retain an extra Arc reference"
        );
        assert_eq!(tx.in_flight(), 0);

        let received = rx.try_recv().is_ok();
        assert_eq!(sent, received);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert!(matches!(rx.recv(), Err(RecvError)));
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(10)),
            Err(RecvTimeoutError::Disconnected)
        ));
        assert_eq!(tx.in_flight(), 0);
        assert_eq!(Arc::strong_count(&batch), 1);
        assert_eq!(tx.stats().snapshot().disconnected_drops, 1);
        assert_eq!(tx.stats().snapshot().forwarded_batches, 0);
    }

    #[test]
    fn close_after_reservation_never_delivers_batch_after_eof() {
        // 1. `try_tap`: pause after slot reservation, close, observe EOF, then resume.
        {
            let (tx, rx) = batch_tap(2);
            let tx2 = tx.clone();
            let gate = Arc::new(SendPauseGate::new());
            tx.install_send_pause(Arc::clone(&gate));

            let batch = Arc::new(make_batch(10, 5));
            let batch_for_sender = Arc::clone(&batch);
            let sender_thread = thread::spawn(move || tx.try_tap(&batch_for_sender));

            gate.wait_until_entered();
            assert_eq!(tx2.in_flight(), 1, "slot must be reserved while paused");

            tx2.close();
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert!(matches!(rx.recv(), Err(RecvError)));
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(10)),
                Err(RecvTimeoutError::Disconnected)
            ));

            gate.release();
            let sent = sender_thread.join().expect("try_tap sender thread panicked");
            assert!(!sent, "paused try_tap resuming after EOF must return false");
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert_eq!(tx2.in_flight(), 0);
            assert_eq!(Arc::strong_count(&batch), 1);

            let snap = tx2.stats().snapshot();
            assert_eq!(snap.forwarded_batches, 0);
            assert_eq!(snap.forwarded_rows, 0);
            assert_eq!(snap.dropped_batches, 1);
            assert_eq!(snap.dropped_rows, 5);
            assert_eq!(snap.disconnected_drops, 1);
            assert_eq!(snap.headroom_drops, 0);
            assert_eq!(snap.queue_high_water, 0);
        }

        // 2. `try_tap_if`: pause after slot reservation, close, observe EOF, then resume.
        {
            let (tx, rx) = batch_tap(2);
            let tx2 = tx.clone();
            let gate = Arc::new(SendPauseGate::new());
            tx.install_send_pause(Arc::clone(&gate));

            let batch = Arc::new(make_batch(20, 7));
            let batch_for_sender = Arc::clone(&batch);
            let sender_thread = thread::spawn(move || tx.try_tap_if(&batch_for_sender, || true));

            gate.wait_until_entered();
            assert_eq!(tx2.in_flight(), 1, "slot must be reserved while paused");

            tx2.close();
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));

            gate.release();
            let sent = sender_thread
                .join()
                .expect("try_tap_if sender thread panicked");
            assert!(
                !sent,
                "paused try_tap_if resuming after EOF must return false"
            );
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert!(matches!(rx.recv(), Err(RecvError)));
            assert!(matches!(
                rx.recv_timeout(Duration::from_millis(10)),
                Err(RecvTimeoutError::Disconnected)
            ));
            assert_eq!(tx2.in_flight(), 0);
            assert_eq!(Arc::strong_count(&batch), 1);

            let snap = tx2.stats().snapshot();
            assert_eq!(snap.forwarded_batches, 0);
            assert_eq!(snap.forwarded_rows, 0);
            assert_eq!(snap.dropped_batches, 1);
            assert_eq!(snap.dropped_rows, 7);
            assert_eq!(snap.disconnected_drops, 1);
            assert_eq!(snap.headroom_drops, 0);
            assert_eq!(snap.queue_high_water, 0);
        }

        // 3. `wrap_batch_tap`: pause after slot reservation, close, observe EOF, then resume.
        {
            let (tx, rx) = batch_tap(2);
            let tx2 = tx.clone();
            let gate = Arc::new(SendPauseGate::new());
            tx.install_send_pause(Arc::clone(&gate));

            let batch = make_batch(30, 6);
            let col_pin = Arc::clone(batch.column(0));
            assert_eq!(Arc::strong_count(&col_pin), 2);

            let req_rows = Arc::new(AtomicUsize::new(0));
            let req_rows_bg = Arc::clone(&req_rows);
            let mut wrapped = wrap_batch_tap(
                move |b: RecordBatch| {
                    req_rows_bg.fetch_add(b.num_rows(), Ordering::Relaxed);
                },
                tx,
            );
            let sender_thread = thread::spawn(move || {
                wrapped(batch);
            });

            gate.wait_until_entered();
            assert_eq!(tx2.in_flight(), 1, "slot must be reserved while paused");
            assert_eq!(
                req_rows.load(Ordering::Relaxed),
                6,
                "required sink must already have completed before tap send"
            );

            tx2.close();
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));

            gate.release();
            sender_thread
                .join()
                .expect("wrap_batch_tap sender thread panicked");
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert_eq!(tx2.in_flight(), 0);
            assert_eq!(
                Arc::strong_count(&col_pin),
                1,
                "wrapped batch column buffers must release cleanly after refused send"
            );

            let snap = tx2.stats().snapshot();
            assert_eq!(snap.forwarded_batches, 0);
            assert_eq!(snap.forwarded_rows, 0);
            assert_eq!(snap.dropped_batches, 1);
            assert_eq!(snap.dropped_rows, 6);
            assert_eq!(snap.disconnected_drops, 1);
            assert_eq!(snap.headroom_drops, 0);
            assert_eq!(snap.queue_high_water, 0);
        }
    }

    #[test]
    fn queued_batches_before_close_drain_before_eof() {
        let (tx, rx) = batch_tap(2);
        let b1 = Arc::new(make_batch(20, 3));
        let b2 = Arc::new(make_batch(30, 7));

        assert!(tx.try_tap(&b1));
        assert!(tx.try_tap(&b2));
        assert_eq!(tx.in_flight(), 2);

        tx.close();
        assert!(!tx.try_tap(&b1));

        let l1 = rx.recv().expect("recv must deliver first queued batch");
        assert_eq!(l1.num_rows(), 3);
        drop(l1);

        let l2 = rx
            .recv_timeout(Duration::from_millis(50))
            .expect("recv_timeout must deliver second queued batch");
        assert_eq!(l2.num_rows(), 7);
        drop(l2);

        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert!(matches!(rx.recv(), Err(RecvError)));
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Disconnected)
        ));
        assert_eq!(tx.in_flight(), 0);
        assert_eq!(Arc::strong_count(&b1), 1);
        assert_eq!(Arc::strong_count(&b2), 1);
    }
}
