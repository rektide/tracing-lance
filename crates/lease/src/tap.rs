//! Decoupled non-blocking tap (`NonBlockingTap`) separating a required
//! synchronous [`Processor<T>`] from an optional, bounded, lossy consumer.
//!
//! # Architecture
//! - **Required-first hot path:** [`NonBlockingTap::on_batch`] always drives
//!   the required processor synchronously before touching the optional channel.
//! - **Zero-copy when full or disconnected:** before copying `items` or
//!   `spill_bytes`, the tap checks `in_flight >= capacity` and `receiver_dropped`.
//!   When saturated or disconnected, it skips allocation and `memcpy` completely
//!   and updates atomic drop counters in [`TapStats`].
//! - **Buffer recycling:** processed [`OwnedBatch<T>`] buffers are cleared
//!   (retaining heap capacity) and returned through a bounded recycle channel
//!   when their [`TapLease<T>`] drops.
//! - **Pull-friendly receiver + thin thread helper:** [`TapReceiver<T>`] can be
//!   polled directly (`try_recv`, `recv`, `recv_timeout`, `drain_into`) from
//!   `!Send` event loops (such as `compio`), async tasks, or custom threads, or
//!   handed to [`TapReceiver::spawn`] for a dedicated background OS thread.

use crate::Processor;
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

/// Point-in-time snapshot of [`TapStats`] counters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct TapStatsSnapshot {
    pub forwarded_batches: u64,
    pub forwarded_rows: u64,
    pub forwarded_spill_bytes: u64,
    pub dropped_batches: u64,
    pub dropped_rows: u64,
    pub dropped_spill_bytes: u64,
    pub disconnected_drops: u64,
    pub queue_high_water: u64,
    pub recycled_buffers: u64,
}

/// Lock-free atomic observability counters shared between [`NonBlockingTap`]
/// and [`TapReceiver`] / [`TapHandle`].
#[derive(Debug, Default)]
pub struct TapStats {
    forwarded_batches: AtomicU64,
    forwarded_rows: AtomicU64,
    forwarded_spill_bytes: AtomicU64,
    dropped_batches: AtomicU64,
    dropped_rows: AtomicU64,
    dropped_spill_bytes: AtomicU64,
    disconnected_drops: AtomicU64,
    queue_high_water: AtomicU64,
    recycled_buffers: AtomicU64,
}

impl TapStats {
    /// Capture a relaxed snapshot of all tap counters.
    pub fn snapshot(&self) -> TapStatsSnapshot {
        TapStatsSnapshot {
            forwarded_batches: self.forwarded_batches.load(Ordering::Relaxed),
            forwarded_rows: self.forwarded_rows.load(Ordering::Relaxed),
            forwarded_spill_bytes: self.forwarded_spill_bytes.load(Ordering::Relaxed),
            dropped_batches: self.dropped_batches.load(Ordering::Relaxed),
            dropped_rows: self.dropped_rows.load(Ordering::Relaxed),
            dropped_spill_bytes: self.dropped_spill_bytes.load(Ordering::Relaxed),
            disconnected_drops: self.disconnected_drops.load(Ordering::Relaxed),
            queue_high_water: self.queue_high_water.load(Ordering::Relaxed),
            recycled_buffers: self.recycled_buffers.load(Ordering::Relaxed),
        }
    }

    #[inline]
    fn record_forwarded(&self, rows: u64, spill_bytes: u64) {
        self.forwarded_batches.fetch_add(1, Ordering::Relaxed);
        self.forwarded_rows.fetch_add(rows, Ordering::Relaxed);
        self.forwarded_spill_bytes
            .fetch_add(spill_bytes, Ordering::Relaxed);
    }

    #[inline]
    fn record_drop(&self, rows: u64, spill_bytes: u64, disconnected: bool) {
        self.dropped_batches.fetch_add(1, Ordering::Relaxed);
        self.dropped_rows.fetch_add(rows, Ordering::Relaxed);
        self.dropped_spill_bytes
            .fetch_add(spill_bytes, Ordering::Relaxed);
        if disconnected {
            self.disconnected_drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn record_high_water(&self, depth: u64) {
        self.queue_high_water.fetch_max(depth, Ordering::Relaxed);
    }
}

/// Owned, recyclable batch buffer holding copied `items` and paired `spill`
/// bytes for an optional consumer.
#[derive(Debug)]
pub struct OwnedBatch<T> {
    items: Vec<T>,
    spill: Vec<u8>,
}

impl<T> Default for OwnedBatch<T> {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            spill: Vec::new(),
        }
    }
}

impl<T> OwnedBatch<T> {
    /// Contiguous row slice captured from a [`Processor::on_batch`] call.
    #[inline]
    pub fn items(&self) -> &[T] {
        &self.items
    }

    /// Contiguous lock-step spill byte slice captured alongside [`Self::items`].
    #[inline]
    pub fn spill(&self) -> &[u8] {
        &self.spill
    }

    /// Number of rows in this batch.
    #[inline]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether this batch contains zero rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    #[inline]
    fn clear(&mut self) {
        self.items.clear();
        self.spill.clear();
    }
}

enum TapMsg<T> {
    Batch(OwnedBatch<T>),
    Flush,
    Idle,
}

struct TapShared {
    stats: Arc<TapStats>,
    in_flight: AtomicUsize,
    flush_in_flight: AtomicUsize,
    idle_in_flight: AtomicBool,
    receiver_dropped: AtomicBool,
}

/// RAII lease over a received [`OwnedBatch<T>`].
///
/// Dropping a `TapLease` clears the underlying `Vec` buffers (preserving heap
/// capacity), returns the empty shell to the sender's recycle channel, and
/// decrements the in-flight batch count automatically.
pub struct TapLease<T> {
    batch: Option<OwnedBatch<T>>,
    recycle_tx: SyncSender<OwnedBatch<T>>,
    shared: Arc<TapShared>,
}

impl<T> TapLease<T> {
    /// Access the leased [`OwnedBatch<T>`].
    #[inline]
    pub fn batch(&self) -> &OwnedBatch<T> {
        self.batch.as_ref().expect("tap lease active until drop")
    }

    /// Contiguous row slice in this batch.
    #[inline]
    pub fn items(&self) -> &[T] {
        self.batch().items()
    }

    /// Contiguous spill byte slice in this batch.
    #[inline]
    pub fn spill(&self) -> &[u8] {
        self.batch().spill()
    }

    /// Number of rows in this batch.
    #[inline]
    pub fn len(&self) -> usize {
        self.items().len()
    }

    /// Whether this batch contains zero rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.items().is_empty()
    }
}

impl<T> Deref for TapLease<T> {
    type Target = OwnedBatch<T>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.batch()
    }
}

impl<T: fmt::Debug> fmt::Debug for TapLease<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TapLease")
            .field("batch", self.batch())
            .finish()
    }
}

impl<T> Drop for TapLease<T> {
    fn drop(&mut self) {
        if let Some(mut batch) = self.batch.take() {
            batch.clear();
            if self.recycle_tx.try_send(batch).is_ok() {
                self.shared
                    .stats
                    .recycled_buffers
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        self.shared.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Event yielded by [`TapReceiver<T>`].
#[derive(Debug)]
pub enum TapEvent<T> {
    Batch(TapLease<T>),
    Flush,
    Idle,
}

/// [`Processor<T>`] wrapper that always runs a required processor synchronously
/// and forwards copies non-blockingly to a bounded, lossy optional [`TapReceiver<T>`].
///
/// Construct via [`non_blocking_tap`].
pub struct NonBlockingTap<T, Req> {
    required: Req,
    capacity: usize,
    tx: SyncSender<TapMsg<T>>,
    recycle_rx: Receiver<OwnedBatch<T>>,
    spare: Option<OwnedBatch<T>>,
    shared: Arc<TapShared>,
}

/// Create a paired `(NonBlockingTap<T, Req>, TapReceiver<T>)` with bounded
/// optional-consumer queue capacity.
///
/// `capacity` bounds the maximum number of data batches in flight (queued plus
/// currently leased by the receiver). Passing `0` is clamped to `1`.
pub fn non_blocking_tap<T: Clone + Send + 'static, Req: Processor<T>>(
    required: Req,
    capacity: usize,
) -> (NonBlockingTap<T, Req>, TapReceiver<T>) {
    let capacity = capacity.max(1);
    // Reserve dedicated headroom for bounded Flush signals (<= capacity) and a
    // coalesced Idle signal (<= 1) so control messages never crowd out data batches.
    let forward_cap = capacity.saturating_mul(2).saturating_add(2);
    let recycle_cap = capacity.saturating_add(1);

    let (tx, rx) = mpsc::sync_channel(forward_cap);
    let (recycle_tx, recycle_rx) = mpsc::sync_channel(recycle_cap);

    let shared = Arc::new(TapShared {
        stats: Arc::new(TapStats::default()),
        in_flight: AtomicUsize::new(0),
        flush_in_flight: AtomicUsize::new(0),
        idle_in_flight: AtomicBool::new(false),
        receiver_dropped: AtomicBool::new(false),
    });

    let tap = NonBlockingTap {
        required,
        capacity,
        tx,
        recycle_rx,
        spare: None,
        shared: Arc::clone(&shared),
    };
    let receiver = TapReceiver {
        rx,
        recycle_tx,
        shared,
    };
    (tap, receiver)
}

impl<T, Req> NonBlockingTap<T, Req> {
    /// Unwrap and return the inner required processor, closing the optional tap
    /// channel so [`TapReceiver`] observes disconnect after draining queued events.
    pub fn into_inner(self) -> Req {
        self.required
    }

    /// Borrow the inner required processor.
    #[inline]
    pub fn required(&self) -> &Req {
        &self.required
    }

    /// Mutably borrow the inner required processor.
    #[inline]
    pub fn required_mut(&mut self) -> &mut Req {
        &mut self.required
    }

    /// Shared handle to this tap's atomic observability counters.
    #[inline]
    pub fn stats(&self) -> Arc<TapStats> {
        Arc::clone(&self.shared.stats)
    }

    /// Configured maximum number of in-flight data batches.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[inline]
    fn take_shell(&mut self) -> OwnedBatch<T> {
        if let Some(batch) = self.spare.take() {
            return batch;
        }
        self.recycle_rx.try_recv().unwrap_or_default()
    }
}

impl<T: Clone + Send + 'static, Req: Processor<T>> Processor<T> for NonBlockingTap<T, Req> {
    #[inline]
    fn on_batch(&mut self, items: &[T], spill_bytes: &[u8]) {
        // 1. Always drive the required processor first (never blocked).
        self.required.on_batch(items, spill_bytes);

        let rows = items.len() as u64;
        let spill_len = spill_bytes.len() as u64;

        // 2. Fast-path saturation/disconnect gate BEFORE any allocation or memcpy.
        if self.shared.receiver_dropped.load(Ordering::Acquire) {
            self.shared.stats.record_drop(rows, spill_len, true);
            return;
        }
        if self.shared.in_flight.load(Ordering::Acquire) >= self.capacity {
            self.shared.stats.record_drop(rows, spill_len, false);
            return;
        }

        // 3. Reuse a recycled shell (or allocate a fresh one) and copy payload.
        let mut batch = self.take_shell();
        batch.items.extend_from_slice(items);
        batch.spill.extend_from_slice(spill_bytes);

        let new_in_flight = self.shared.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        match self.tx.try_send(TapMsg::Batch(batch)) {
            Ok(()) => {
                self.shared.stats.record_high_water(new_in_flight as u64);
                self.shared.stats.record_forwarded(rows, spill_len);
            }
            Err(TrySendError::Full(TapMsg::Batch(mut batch))) => {
                self.shared.in_flight.fetch_sub(1, Ordering::AcqRel);
                batch.clear();
                self.spare = Some(batch);
                self.shared.stats.record_drop(rows, spill_len, false);
            }
            Err(TrySendError::Disconnected(TapMsg::Batch(mut batch))) => {
                self.shared.in_flight.fetch_sub(1, Ordering::AcqRel);
                batch.clear();
                self.spare = Some(batch);
                self.shared.receiver_dropped.store(true, Ordering::Release);
                self.shared.stats.record_drop(rows, spill_len, true);
            }
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => unreachable!(),
        }
    }

    #[inline]
    fn on_flush(&mut self) {
        self.required.on_flush();
        if self.shared.receiver_dropped.load(Ordering::Acquire) {
            return;
        }
        if self.shared.flush_in_flight.load(Ordering::Acquire) >= self.capacity {
            return;
        }
        self.shared.flush_in_flight.fetch_add(1, Ordering::AcqRel);
        match self.tx.try_send(TapMsg::Flush) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.shared.flush_in_flight.fetch_sub(1, Ordering::AcqRel);
            }
            Err(TrySendError::Disconnected(_)) => {
                self.shared.flush_in_flight.fetch_sub(1, Ordering::AcqRel);
                self.shared.receiver_dropped.store(true, Ordering::Release);
            }
        }
    }

    #[inline]
    fn on_idle(&mut self) {
        self.required.on_idle();
        if self.shared.receiver_dropped.load(Ordering::Acquire) {
            return;
        }
        if self.shared.idle_in_flight.swap(true, Ordering::AcqRel) {
            return;
        }
        match self.tx.try_send(TapMsg::Idle) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.shared.idle_in_flight.store(false, Ordering::Release);
            }
            Err(TrySendError::Disconnected(_)) => {
                self.shared.idle_in_flight.store(false, Ordering::Release);
                self.shared.receiver_dropped.store(true, Ordering::Release);
            }
        }
    }
}

/// Pull-friendly consumer half paired with [`NonBlockingTap`].
///
/// Can be driven directly from `!Send` event loops, async tasks, or custom
/// threads via [`Self::try_recv`], [`Self::recv`], [`Self::recv_timeout`], or
/// [`Self::drain_into`], or moved into a background thread via [`Self::spawn`].
pub struct TapReceiver<T> {
    rx: Receiver<TapMsg<T>>,
    recycle_tx: SyncSender<OwnedBatch<T>>,
    shared: Arc<TapShared>,
}

impl<T> TapReceiver<T> {
    #[inline]
    fn map_msg(&self, msg: TapMsg<T>) -> TapEvent<T> {
        match msg {
            TapMsg::Batch(batch) => TapEvent::Batch(TapLease {
                batch: Some(batch),
                recycle_tx: self.recycle_tx.clone(),
                shared: Arc::clone(&self.shared),
            }),
            TapMsg::Flush => {
                self.shared.flush_in_flight.fetch_sub(1, Ordering::AcqRel);
                TapEvent::Flush
            }
            TapMsg::Idle => {
                self.shared.idle_in_flight.store(false, Ordering::Release);
                TapEvent::Idle
            }
        }
    }

    /// Attempt to receive the next event without blocking.
    #[inline]
    pub fn try_recv(&self) -> Result<TapEvent<T>, TryRecvError> {
        self.rx.try_recv().map(|msg| self.map_msg(msg))
    }

    /// Block until the next event arrives or the paired [`NonBlockingTap`] drops.
    #[inline]
    pub fn recv(&self) -> Result<TapEvent<T>, RecvError> {
        self.rx.recv().map(|msg| self.map_msg(msg))
    }

    /// Block until the next event arrives, `timeout` elapses, or the sender drops.
    #[inline]
    pub fn recv_timeout(&self, timeout: Duration) -> Result<TapEvent<T>, RecvTimeoutError> {
        self.rx.recv_timeout(timeout).map(|msg| self.map_msg(msg))
    }

    /// Cooperatively drain up to `max_events` queued events without blocking,
    /// dispatching each to `processor` and auto-recycling every [`TapLease<T>`].
    ///
    /// Returns the number of events processed.
    pub fn drain_into<P: Processor<T>>(&self, processor: &mut P, max_events: usize) -> usize {
        let mut drained = 0;
        while drained < max_events {
            match self.try_recv() {
                Ok(TapEvent::Batch(lease)) => {
                    processor.on_batch(lease.items(), lease.spill());
                    drop(lease);
                    drained += 1;
                }
                Ok(TapEvent::Flush) => {
                    processor.on_flush();
                    drained += 1;
                }
                Ok(TapEvent::Idle) => {
                    processor.on_idle();
                    drained += 1;
                }
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        drained
    }

    /// Shared handle to this tap's atomic observability counters.
    #[inline]
    pub fn stats(&self) -> Arc<TapStats> {
        Arc::clone(&self.shared.stats)
    }
}

impl<T: Send + 'static> TapReceiver<T> {
    /// Spawn a dedicated background OS thread looping on [`Self::recv`],
    /// driving `processor` until [`NonBlockingTap`] drops, invoking a final
    /// `processor.on_flush()`, and returning `processor` from [`TapHandle::join`].
    pub fn spawn<P: Processor<T> + Send + 'static>(self, mut processor: P) -> TapHandle<P> {
        let stats = self.stats();
        let join = thread::Builder::new()
            .name("trace-lease-tap".into())
            .spawn(move || {
                while let Ok(event) = self.recv() {
                    match event {
                        TapEvent::Batch(lease) => {
                            processor.on_batch(lease.items(), lease.spill());
                        }
                        TapEvent::Flush => processor.on_flush(),
                        TapEvent::Idle => processor.on_idle(),
                    }
                }
                processor.on_flush();
                processor
            })
            .expect("failed to spawn trace-lease tap thread");
        TapHandle { join, stats }
    }
}

impl<T> Drop for TapReceiver<T> {
    fn drop(&mut self) {
        self.shared.receiver_dropped.store(true, Ordering::Release);
    }
}

/// Join handle for a background optional-consumer thread created by
/// [`TapReceiver::spawn`].
pub struct TapHandle<P> {
    join: JoinHandle<P>,
    stats: Arc<TapStats>,
}

impl<P> TapHandle<P> {
    /// Shared handle to this tap's atomic observability counters.
    #[inline]
    pub fn stats(&self) -> Arc<TapStats> {
        Arc::clone(&self.stats)
    }

    /// Wait for the background thread to finish draining after the paired
    /// [`NonBlockingTap`] is dropped, returning the owned processor.
    pub fn join(self) -> P {
        self.join.join().expect("tap worker thread panicked")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Config, Cursor, SpillSized, pool};
    use std::time::Instant;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct Row(usize);
    impl SpillSized for Row {}

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct SpilledRow {
        seq: usize,
        spill_len: usize,
    }

    impl SpillSized for SpilledRow {
        fn spill_bytes(&self) -> usize {
            self.spill_len
        }
    }

    #[derive(Default)]
    struct CountingProcessor {
        rows: u64,
        batches: u64,
        flushes: u64,
        idles: u64,
    }

    impl<T> Processor<T> for CountingProcessor {
        fn on_batch(&mut self, items: &[T], _spill_bytes: &[u8]) {
            self.rows += items.len() as u64;
            self.batches += 1;
        }

        fn on_flush(&mut self) {
            self.flushes += 1;
        }

        fn on_idle(&mut self) {
            self.idles += 1;
        }
    }

    struct StallingProcessor {
        stalled_signal: Arc<AtomicBool>,
        sleep_duration: Duration,
        slept: bool,
        rows: u64,
        batches: u64,
        flushes: u64,
    }

    impl<T> Processor<T> for StallingProcessor {
        fn on_batch(&mut self, items: &[T], _spill_bytes: &[u8]) {
            if !self.slept {
                self.slept = true;
                self.stalled_signal.store(true, Ordering::Release);
                thread::sleep(self.sleep_duration);
            }
            self.rows += items.len() as u64;
            self.batches += 1;
        }

        fn on_flush(&mut self) {
            self.flushes += 1;
        }
    }

    #[derive(Default)]
    struct RecordingSpillProcessor {
        records: Vec<(usize, String)>,
        flushes: u64,
        idles: u64,
    }

    impl Processor<SpilledRow> for RecordingSpillProcessor {
        fn on_batch(&mut self, items: &[SpilledRow], spill_bytes: &[u8]) {
            let mut off = 0;
            for item in items {
                let s = std::str::from_utf8(&spill_bytes[off..off + item.spill_len])
                    .expect("valid utf8 spill");
                self.records.push((item.seq, s.to_owned()));
                off += item.spill_len;
            }
            assert_eq!(off, spill_bytes.len());
        }

        fn on_flush(&mut self) {
            self.flushes += 1;
        }

        fn on_idle(&mut self) {
            self.idles += 1;
        }
    }

    #[test]
    fn non_blocking_tap_isolates_required_from_50ms_stalled_optional() {
        const TOTAL_ROWS: usize = 10_000;
        const PRIME_ROWS: usize = 32;
        const QUANTUM: usize = 32;

        let (p, mut r) = pool::<Row>(Config::growable(8, 512, 32, 0));
        let mut cursor = Cursor::default();

        let stalled = Arc::new(AtomicBool::new(false));
        let (mut tap, rx) = non_blocking_tap(CountingProcessor::default(), 2);
        let handle = rx.spawn(StallingProcessor {
            stalled_signal: Arc::clone(&stalled),
            sleep_duration: Duration::from_millis(50),
            slept: false,
            rows: 0,
            batches: 0,
            flushes: 0,
        });

        // Prime one batch so the optional consumer enters its 50 ms stall deterministically.
        for seq in 0..PRIME_ROWS {
            p.try_emit(&mut cursor, Row(seq), &[]).unwrap();
        }
        while tap.required().rows < PRIME_ROWS as u64 {
            r.sweep_active(QUANTUM, true, &mut tap);
        }
        while !stalled.load(Ordering::Acquire) {
            thread::yield_now();
        }

        // Now stream the remaining rows while the optional consumer is sleeping 50 ms.
        let started = Instant::now();
        for seq in PRIME_ROWS..TOTAL_ROWS {
            p.try_emit(&mut cursor, Row(seq), &[]).unwrap();
            if (seq + 1) % QUANTUM == 0 {
                r.sweep_active(QUANTUM, false, &mut tap);
            }
        }
        while tap.required().rows < TOTAL_ROWS as u64 {
            r.sweep_active(QUANTUM, true, &mut tap);
        }
        let elapsed = started.elapsed();

        assert_eq!(tap.required().rows, TOTAL_ROWS as u64);
        assert!(
            elapsed < Duration::from_millis(20),
            "required path must not block on 50ms stalled optional consumer (elapsed={elapsed:?})"
        );

        let snap = tap.stats().snapshot();
        assert!(snap.dropped_batches > 0, "expected dropped batches: {snap:?}");
        assert!(snap.dropped_rows > 0, "expected dropped rows: {snap:?}");
        assert_eq!(
            snap.forwarded_rows + snap.dropped_rows,
            TOTAL_ROWS as u64,
            "forwarded + dropped rows must account for every emitted row"
        );
        assert!(
            snap.queue_high_water <= 2,
            "high water must respect capacity=2: {snap:?}"
        );

        // Dropping tap via into_inner closes the channel and lets the spawned worker exit cleanly.
        let required = tap.into_inner();
        assert_eq!(required.rows, TOTAL_ROWS as u64);

        let handle_stats = handle.stats();
        let optional = handle.join();
        assert_eq!(optional.rows, handle_stats.snapshot().forwarded_rows);
        assert!(
            optional.flushes >= 1,
            "spawned worker must invoke final on_flush on disconnect"
        );
    }

    #[test]
    fn non_blocking_tap_recycles_buffers_and_preserves_spill_bytes() {
        const WAVE_ROWS: usize = 32;
        const BATCH_SIZE: usize = 8;

        let (p, mut r) = pool::<SpilledRow>(Config::fixed(8, BATCH_SIZE, 512));
        let mut cursor = Cursor::default();

        let (mut tap, rx) = non_blocking_tap(RecordingSpillProcessor::default(), 4);
        let mut optional = RecordingSpillProcessor::default();
        let mut expected = Vec::new();
        let mut expected_spill_bytes = 0u64;

        // Wave 1: 4 batches (32 rows) + Flush + Idle.
        for seq in 0..WAVE_ROWS {
            let payload = format!("wave1-row-{seq:04}");
            expected_spill_bytes += payload.len() as u64;
            expected.push((seq, payload.clone()));
            let row = SpilledRow {
                seq,
                spill_len: payload.len(),
            };
            p.try_emit(&mut cursor, row, payload.as_bytes()).unwrap();
        }
        while tap.required().records.len() < WAVE_ROWS {
            r.sweep_active(BATCH_SIZE, true, &mut tap);
        }
        tap.on_flush();
        tap.on_idle();

        // Drain cooperatively in bounded turns of max_events = 2.
        assert_eq!(rx.drain_into(&mut optional, 2), 2);
        assert_eq!(rx.drain_into(&mut optional, 2), 2);
        assert_eq!(rx.drain_into(&mut optional, 2), 2); // Flush + Idle
        assert_eq!(rx.drain_into(&mut optional, 2), 0);

        let after_wave1 = rx.stats().snapshot();
        assert_eq!(after_wave1.forwarded_batches, 4);
        assert_eq!(after_wave1.recycled_buffers, 4);
        assert_eq!(optional.flushes, 1);
        assert_eq!(optional.idles, 1);

        // Wave 2: reuse the recycled OwnedBatch shells for another 32 rows.
        for seq in WAVE_ROWS..(WAVE_ROWS * 2) {
            let payload = format!("wave2-row-{seq:04}-extra");
            expected_spill_bytes += payload.len() as u64;
            expected.push((seq, payload.clone()));
            let row = SpilledRow {
                seq,
                spill_len: payload.len(),
            };
            p.try_emit(&mut cursor, row, payload.as_bytes()).unwrap();
        }
        while tap.required().records.len() < WAVE_ROWS * 2 {
            r.sweep_active(BATCH_SIZE, true, &mut tap);
        }

        let mut total_drained = 0;
        loop {
            let n = rx.drain_into(&mut optional, 2);
            if n == 0 {
                break;
            }
            assert!(n <= 2);
            total_drained += n;
        }
        assert_eq!(total_drained, 4);

        // Verify recv_timeout observes Timeout when idle.
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(2)),
            Err(RecvTimeoutError::Timeout)
        ));

        let snap = tap.stats().snapshot();
        assert_eq!(snap.forwarded_batches, 8);
        assert_eq!(snap.forwarded_rows, (WAVE_ROWS * 2) as u64);
        assert_eq!(snap.forwarded_spill_bytes, expected_spill_bytes);
        assert_eq!(snap.dropped_batches, 0);
        assert_eq!(snap.dropped_rows, 0);
        assert!(snap.recycled_buffers >= 8);

        assert_eq!(tap.required().records, expected);
        assert_eq!(optional.records, expected);

        // Exercise required_mut as well.
        tap.required_mut().flushes += 1;
        assert_eq!(tap.required().flushes, 2);
    }

    #[test]
    fn non_blocking_tap_handles_disconnected_optional_gracefully() {
        const INITIAL_ROWS: usize = 8;
        const AFTER_DROP_ROWS: usize = 200;
        const TOTAL_ROWS: usize = INITIAL_ROWS + AFTER_DROP_ROWS;

        let (p, mut r) = pool::<SpilledRow>(Config::growable(4, 64, 8, 512));
        let mut cursor = Cursor::default();

        let (mut tap, rx) = non_blocking_tap(RecordingSpillProcessor::default(), 2);
        let mut expected = Vec::new();
        let mut total_spill_bytes = 0u64;

        // Deliver one batch before disconnecting.
        for seq in 0..INITIAL_ROWS {
            let payload = format!("pre-drop-{seq:03}");
            total_spill_bytes += payload.len() as u64;
            expected.push((seq, payload.clone()));
            p.try_emit(
                &mut cursor,
                SpilledRow {
                    seq,
                    spill_len: payload.len(),
                },
                payload.as_bytes(),
            )
            .unwrap();
        }
        while tap.required().records.len() < INITIAL_ROWS {
            r.sweep_active(8, true, &mut tap);
        }
        match rx.try_recv().expect("initial batch delivered") {
            TapEvent::Batch(lease) => {
                assert_eq!(lease.len(), INITIAL_ROWS);
                assert!(!lease.is_empty());
                assert!(!lease.spill().is_empty());
            }
            other => panic!("expected batch event, got {other:?}"),
        }

        // Drop TapReceiver early while producer continues streaming.
        drop(rx);

        for seq in INITIAL_ROWS..TOTAL_ROWS {
            let payload = format!("post-drop-{seq:03}");
            total_spill_bytes += payload.len() as u64;
            expected.push((seq, payload.clone()));
            p.try_emit(
                &mut cursor,
                SpilledRow {
                    seq,
                    spill_len: payload.len(),
                },
                payload.as_bytes(),
            )
            .unwrap();
            if (seq + 1) % 8 == 0 {
                r.sweep_active(8, false, &mut tap);
            }
        }
        while tap.required().records.len() < TOTAL_ROWS {
            r.sweep_active(8, true, &mut tap);
        }
        tap.on_flush();
        tap.on_idle();

        let snap = tap.stats().snapshot();
        assert_eq!(tap.required().records, expected);
        assert_eq!(tap.required().flushes, 1);
        assert_eq!(tap.required().idles, 1);
        assert!(
            snap.disconnected_drops > 0,
            "expected disconnected drops: {snap:?}"
        );
        assert_eq!(snap.disconnected_drops, snap.dropped_batches);
        assert_eq!(snap.forwarded_rows + snap.dropped_rows, TOTAL_ROWS as u64);
        assert_eq!(
            snap.forwarded_spill_bytes + snap.dropped_spill_bytes,
            total_spill_bytes
        );
    }
}
