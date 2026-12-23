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
        Arc,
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

struct BatchTapShared {
    stats: Arc<BatchTapStats>,
    in_flight: Arc<AtomicUsize>,
    receiver_dropped: AtomicBool,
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
    });

    let sender = BatchTapSender {
        tx,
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
    tx: SyncSender<BatchTapLease>,
    capacity: usize,
    shared: Arc<BatchTapShared>,
}

impl fmt::Debug for BatchTapSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BatchTapSender")
            .field("capacity", &self.capacity)
            .field("in_flight", &self.in_flight())
            .finish()
    }
}

impl BatchTapSender {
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
        match self.tx.try_send(lease) {
            Ok(()) => {
                self.shared.stats.record_high_water(new_in_flight as u64);
                self.shared.stats.record_forwarded(rows);
                true
            }
            Err(TrySendError::Full(lease)) => {
                drop(lease);
                self.shared.stats.record_full_drop(rows);
                false
            }
            Err(TrySendError::Disconnected(lease)) => {
                drop(lease);
                self.shared.receiver_dropped.store(true, Ordering::Release);
                self.shared.stats.record_disconnected_drop(rows);
                false
            }
        }
    }

    #[inline]
    fn try_tap_owned(&self, batch: RecordBatch) -> bool {
        let rows = batch.num_rows() as u64;
        if self.shared.receiver_dropped.load(Ordering::Acquire) {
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
    /// Checks disconnect and `in_flight < capacity` before cloning the `Arc`.
    /// Returns `true` if forwarded or `false` if dropped.
    #[inline]
    pub fn try_tap(&self, batch: &Arc<RecordBatch>) -> bool {
        let rows = batch.num_rows() as u64;
        if self.shared.receiver_dropped.load(Ordering::Acquire) {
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
    /// Checks disconnect and `in_flight < capacity` before evaluating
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
        if self.shared.receiver_dropped.load(Ordering::Acquire) {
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

    /// Unwrap and return the inner required consumer, closing all tap senders.
    pub fn into_inner(self) -> Req {
        self.required
    }

    /// Borrow the attached optional [`BatchTapSender`]s.
    #[inline]
    pub fn taps(&self) -> &[BatchTapSender] {
        &self.taps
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
/// Always runs `required` first. When `tap` is already disconnected or full,
/// passes `batch` by value directly to `required` with zero `Arc` allocation
/// and zero [`RecordBatch::clone`].
pub fn wrap_batch_tap<Req: FnMut(RecordBatch)>(
    mut required: Req,
    tap: BatchTapSender,
) -> impl FnMut(RecordBatch) {
    move |batch: RecordBatch| {
        let rows = batch.num_rows() as u64;
        if tap.shared.receiver_dropped.load(Ordering::Acquire) {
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
    #[inline]
    pub fn try_recv(&self) -> Result<BatchTapLease, TryRecvError> {
        self.rx.try_recv()
    }

    /// Block until the next [`BatchTapLease`] arrives or all senders drop.
    #[inline]
    pub fn recv(&self) -> Result<BatchTapLease, RecvError> {
        self.rx.recv()
    }

    /// Block until the next [`BatchTapLease`] arrives, `timeout` elapses, or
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
    /// [`BatchTapSender`]s drop, returning the owned callback `F`.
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
    use std::{
        sync::atomic::AtomicUsize,
        time::Instant,
    };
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
}
