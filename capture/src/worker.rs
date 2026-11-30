use crate::{CaptureLayer, Error, Result, Uuid, archive::Table, capture::OpaqueFieldFormatter, lifecycle::Root, now_us};
use std::{
    fmt,
    path::Path,
    sync::{
        Arc, Mutex, MutexGuard, TryLockError,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tracing::field::Field;
use tracing_lance_history::{Head, MAX_SEGMENT_ROWS, Point};

/// How capture handles opaque fields on events, span opens, and span updates.
/// Despite the name, this is not limited to `message`. Typed fields, including
/// typed `message` values, are independent of this setting.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum MessageMode {
    /// Render opaque values on the caller's thread, limited to 1,024 UTF-8 bytes
    /// per field. Store `{"omitted":"too_long"}` on overflow or
    /// `{"omitted":"format_error"}` on `fmt::Error` without overflow.
    #[default]
    Render,
    /// Never invoke application formatters or the configured override in this
    /// layer. Store opaque values as `{"omitted":"debug"}`.
    Strict,
}

#[derive(Clone)]
pub struct Config {
    /// Explicit application target roots, validated at [`start`].
    pub target_roots: Vec<String>,
    /// Defaults to [`MessageMode::Render`].
    pub message_mode: MessageMode,
    opaque_field_formatter: Option<Arc<OpaqueFieldFormatter>>,
    pub queue_capacity: usize,
    pub batch_rows: usize,
    pub wal_flush_interval: Duration,
    pub table_write_interval: Duration,
    /// Materialize early when sealed, not-yet-verified serialized trace rows
    /// total this many bytes. Excludes IPC/framing and retained archived rows.
    /// Default 64 MiB. `None` disables the size trigger; `Some(0)` is invalid.
    pub table_write_bytes: Option<u64>,
    pub cleanup_interval: Duration,
    pub wal_retention: Duration,
}
impl Config {
    /// Use the default settings and select `root` and its `root::…` targets.
    /// [`start`] validates the application target root and settings.
    pub fn for_target_root(root: impl Into<String>) -> Self {
        Self::for_target_roots([root])
    }

    /// Use the default settings and select any of the given roots and their
    /// `root::…` targets. Duplicate roots select a row only once. [`start`]
    /// rejects an empty set or any invalid or reserved root.
    pub fn for_target_roots(roots: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            target_roots: roots.into_iter().map(Into::into).collect(),
            message_mode: MessageMode::default(),
            opaque_field_formatter: None,
            queue_capacity: 256,
            batch_rows: MAX_SEGMENT_ROWS,
            wal_flush_interval: Duration::from_millis(100),
            table_write_interval: Duration::from_secs(300),
            table_write_bytes: Some(64 * 1024 * 1024),
            cleanup_interval: Duration::from_secs(60),
            wal_retention: Duration::from_secs(3600),
        }
    }

    /// Override how this capture renders each opaque field, including messages,
    /// `%`/`?` values and native errors on events or spans. Typed fields bypass
    /// this hook, and [`MessageMode::Strict`] bypasses it regardless of setter order.
    /// Config clones share the same hook unless replaced.
    ///
    /// The hook receives the field and the opaque representation from `tracing`,
    /// not the original typed value or the rest of the row. It runs synchronously,
    /// without a submission or registry extension lock, and may run concurrently on
    /// different threads. The writer caps output, not application CPU, allocations,
    /// or side effects. Capture doesn't catch formatter panics.
    ///
    /// ```
    /// use tracing_lance::{Config, default_opaque_field_formatter};
    ///
    /// let config = Config::for_target_root("my_app").with_opaque_field_formatter(|field, value, out| {
    ///     if field.name() == "details" {
    ///         out.write_str("[withheld]")
    ///     } else {
    ///         default_opaque_field_formatter(field, value, out)
    ///     }
    /// });
    /// ```
    pub fn with_opaque_field_formatter(
        mut self,
        formatter: impl Fn(&Field, &dyn fmt::Debug, &mut dyn fmt::Write) -> fmt::Result + Send + Sync + 'static,
    ) -> Self {
        self.opaque_field_formatter = Some(Arc::new(formatter));
        self
    }

    fn check(&self) -> Result<()> {
        if self.target_roots.is_empty()
            || !self.target_roots.iter().all(|root| valid_target_root(root))
            || !(1..=MAX_SEGMENT_ROWS).contains(&self.batch_rows)
            || !(1..=4096).contains(&self.queue_capacity)
            || self.table_write_bytes == Some(0)
            || [self.wal_flush_interval, self.table_write_interval, self.cleanup_interval]
                .iter()
                .any(|d| d.is_zero() || Instant::now().checked_add(*d).is_none())
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

pub(crate) const MAX_TARGET_ROOT_BYTES: usize = 128;

fn valid_target_root(root: &str) -> bool {
    !root.is_empty()
        && root.len() <= MAX_TARGET_ROOT_BYTES
        && root.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && !["tracing_lance", "lance", "datafusion", "object_store", "tokio", "arrow"]
            .iter()
            .any(|p| root == *p || root.strip_prefix(p).is_some_and(|s| s.starts_with('_')))
}
#[derive(Default)]
struct Stats {
    enqueued: AtomicU64,
    drops: DropStats,
    wal: AtomicU64,
    table: AtomicU64,
    floor: AtomicU64,
    errors: AtomicU64,
    failed: AtomicBool,
    backlog: Mutex<Backlog>,
}

pub(crate) enum DropReason {
    QueueFull,
    Contended,
    RejectedPayload,
    Unavailable,
    ClockUnavailable,
}

#[derive(Default)]
struct DropStats {
    queue_full: AtomicU64,
    contended: AtomicU64,
    rejected_payload: AtomicU64,
    unavailable: AtomicU64,
    clock_unavailable: AtomicU64,
}
impl DropStats {
    fn record(&self, reason: DropReason) {
        match reason {
            DropReason::QueueFull => &self.queue_full,
            DropReason::Contended => &self.contended,
            DropReason::RejectedPayload => &self.rejected_payload,
            DropReason::Unavailable => &self.unavailable,
            DropReason::ClockUnavailable => &self.clock_unavailable,
        }
        .fetch_add(1, Relaxed);
    }
    fn sample(&self) -> DropCounts {
        DropCounts {
            queue_full: self.queue_full.load(Relaxed),
            contended: self.contended.load(Relaxed),
            rejected_payload: self.rejected_payload.load(Relaxed),
            unavailable: self.unavailable.load(Relaxed),
            clock_unavailable: self.clock_unavailable.load(Relaxed),
        }
    }
}

/// Per-run counts by the first rejection observed for each selected row.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DropCounts {
    /// A nonblocking send found all queue slots occupied.
    pub queue_full: u64,
    /// Another operation held the submission lock.
    pub contended: u64,
    /// The payload exceeded a row admission bound or could not be encoded.
    /// Per-field formatting omissions are not drops.
    pub rejected_payload: u64,
    /// Submission was closed, disconnected or otherwise known unavailable.
    pub unavailable: u64,
    /// The system clock could not provide a representable capture timestamp.
    pub clock_unavailable: u64,
}
impl DropCounts {
    /// Total number of rejected rows in this sample.
    pub fn total(self) -> u64 {
        self.queue_full
            .wrapping_add(self.contended)
            .wrapping_add(self.rejected_payload)
            .wrapping_add(self.unavailable)
            .wrapping_add(self.clock_unavailable)
    }
}
// Publish the sealed sequence and its contribution together. A maintenance
// snapshot cannot race ahead of the WAL writer's byte accounting.
#[derive(Default, Clone, Copy)]
struct Backlog {
    sealed_seq: u64,
    bytes: u64,
}
#[derive(Debug, Clone, Copy)]
pub struct Progress {
    pub enqueued: u64,
    /// Sum of `drop_reasons` in this sample.
    pub dropped: u64,
    pub drop_reasons: DropCounts,
    pub wal_ordinal: u64,
    pub table_ordinal: u64,
    pub unmaterialized_bytes: u64,
    pub retired_segment: u64,
    pub maintenance_errors: u64,
    pub wal_failed: bool,
}
impl Progress {
    pub fn unmaterialized_rows(self) -> u64 {
        self.wal_ordinal.saturating_sub(self.table_ordinal)
    }

    /// Report this owned sample to the caller's subscriber. A live sample is
    /// not an atomic cut, and emitting it does not touch the source or workers.
    #[cfg(feature = "diagnostics")]
    pub fn emit_diagnostic(self) {
        crate::diagnostic::progress(self);
    }
}
enum Message {
    Row(Vec<u8>),
    Flush(mpsc::Sender<u64>),
}
pub(crate) struct Sink {
    tx: Mutex<Option<SyncSender<Message>>>,
    stats: Arc<Stats>,
}
impl Sink {
    pub fn reject(&self, reason: DropReason) {
        self.stats.drops.record(reason);
    }
    fn lock_sender(&self) -> std::result::Result<MutexGuard<'_, Option<SyncSender<Message>>>, DropReason> {
        if self.stats.failed.load(Relaxed) {
            return Err(DropReason::Unavailable);
        }
        match self.tx.try_lock() {
            Ok(tx) if tx.is_some() => Ok(tx),
            Err(TryLockError::WouldBlock) => Err(DropReason::Contended),
            _ => Err(DropReason::Unavailable),
        }
    }
    // Best effort only: no reservation and no queue lock across formatting.
    pub fn check_submission(&self) -> std::result::Result<(), DropReason> {
        self.lock_sender().map(drop)
    }
    pub fn offer(&self, b: Vec<u8>) {
        let tx = match self.lock_sender() {
            Ok(tx) => tx,
            Err(reason) => return self.reject(reason),
        };
        match tx.as_ref().expect("checked by lock_sender").try_send(Message::Row(b)) {
            Ok(()) => {
                self.stats.enqueued.fetch_add(1, Relaxed);
            }
            Err(TrySendError::Full(_)) => self.reject(DropReason::QueueFull),
            Err(TrySendError::Disconnected(_)) => self.reject(DropReason::Unavailable),
        }
    }
}
/// Run blocking controls and drop this handle on a blocking thread outside
/// Tokio. Dropping drains queued WAL work and joins both owners; use
/// [`Control::shutdown`] to observe the result. Neither forces table materialization.
pub struct Control {
    sink: Arc<Sink>,
    wal: Option<JoinHandle<Result<()>>>,
    maint: Option<JoinHandle<()>>,
    stop: Option<SyncSender<()>>,
}
impl Control {
    /// Sample per-run admission counts and history progress. Concurrent capture
    /// and maintenance mean the fields need not describe one instant.
    pub fn progress(&self) -> Progress {
        let s = &self.sink.stats;
        let drop_reasons = s.drops.sample();
        Progress {
            enqueued: s.enqueued.load(Relaxed),
            dropped: drop_reasons.total(),
            drop_reasons,
            table_ordinal: s.table.load(Relaxed),
            unmaterialized_bytes: s.backlog.lock().unwrap().bytes,
            wal_ordinal: s.wal.load(Relaxed),
            retired_segment: s.floor.load(Relaxed),
            maintenance_errors: s.errors.load(Relaxed),
            wal_failed: s.failed.load(Relaxed),
        }
    }
    /// Block until the FIFO barrier seals all previously enqueued rows, then
    /// return the WAL ordinal. This does not wait for `events.lance` to catch up
    /// or account for rows that never entered the queue.
    pub fn flush_wal(&self) -> Result<u64> {
        let result = self.flush_wal_inner();
        #[cfg(feature = "diagnostics")]
        crate::diagnostic::flush(&result);
        result
    }
    fn flush_wal_inner(&self) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.sink
            .tx
            .lock()
            .map_err(|_| Error::Stopped)?
            .as_ref()
            .ok_or(Error::Stopped)?
            .send(Message::Flush(reply))
            .map_err(|_| Error::Stopped)?;
        rx.recv().map_err(|_| Error::Stopped)
    }
    fn stop(&mut self) -> Result<()> {
        self.sink.tx.lock().unwrap().take();
        let a = self.wal.take().map(|t| t.join().unwrap_or(Err(Error::Stopped))).transpose();
        self.stop.take();
        let b = self.maint.take().map(|t| t.join().map_err(|_| Error::Stopped)).transpose();
        a?;
        b?;
        Ok(())
    }
    pub fn shutdown(mut self) -> Result<Progress> {
        let result = self.stop().map(|()| self.progress());
        #[cfg(feature = "diagnostics")]
        crate::diagnostic::shutdown(&result);
        result
    }
}
impl Drop for Control {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn write_wal(root: Root, mut h: Head, cfg: &Config, stats: &Stats, rx: Receiver<Message>, wake: SyncSender<()>) -> Result<()> {
    let mut rows = Vec::new();
    let mut deadline = Instant::now();
    let mut flush = |rows: &mut Vec<Vec<u8>>| -> Result<()> {
        if !rows.is_empty() {
            root.append(&mut h, rows)?;
            stats.wal.store(h.tip.end, Relaxed);
            let bytes = rows.iter().map(|r| r.len() as u64).sum::<u64>();
            let mut b = stats.backlog.lock().unwrap();
            let before = b.bytes;
            b.bytes = b.bytes.checked_add(bytes).ok_or(Error::History)?;
            b.sealed_seq = h.tip.seq;
            if cfg.table_write_bytes.is_some_and(|limit| before < limit && b.bytes >= limit) {
                let _ = wake.try_send(());
            }
            drop(b);
            rows.clear();
        }
        Ok(())
    };
    loop {
        if !rows.is_empty() && Instant::now() >= deadline {
            flush(&mut rows)?;
        }
        let msg = if rows.is_empty() {
            rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
        } else {
            rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        };
        match msg {
            Ok(Message::Row(b)) => {
                if rows.is_empty() {
                    deadline = Instant::now() + cfg.wal_flush_interval;
                }
                rows.push(b);
                if rows.len() >= cfg.batch_rows {
                    flush(&mut rows)?;
                }
            }
            Ok(Message::Flush(tx)) => {
                flush(&mut rows)?;
                let _ = tx.send(stats.wal.load(Relaxed));
            }
            Err(RecvTimeoutError::Timeout) => flush(&mut rows)?,
            Err(RecvTimeoutError::Disconnected) => return flush(&mut rows),
        }
    }
}

struct TableSchedule {
    due: Instant,
    interval: Duration,
    limit: Option<u64>,
    backoff: bool,
}
impl TableSchedule {
    fn new(now: Instant, cfg: &Config) -> Self {
        Self {
            due: now + cfg.table_write_interval,
            interval: cfg.table_write_interval,
            limit: cfg.table_write_bytes,
            backoff: false,
        }
    }
    fn ready(&self, now: Instant, bytes: u64) -> bool {
        now >= self.due || (!self.backoff && self.limit.is_some_and(|limit| bytes >= limit))
    }
    fn finish(&mut self, now: Instant, failed: bool) {
        self.due = now + self.interval;
        self.backoff = failed;
    }
}

fn maintain(root: Root, table: Table, cfg: &Config, stats: &Stats, wake: Receiver<()>, mut archived: Point) {
    let mut schedule = TableSchedule::new(Instant::now(), cfg);
    let mut clean_due = Instant::now() + cfg.cleanup_interval;
    let mut archive_through = 0;
    let mut cleaning = false;
    loop {
        let now = Instant::now();
        let timeout = if archive_through > 0 || cleaning || schedule.ready(now, stats.backlog.lock().unwrap().bytes) {
            Duration::ZERO
        } else {
            schedule.due.min(clean_due).saturating_duration_since(now)
        };
        if matches!(wake.recv_timeout(timeout), Err(RecvTimeoutError::Disconnected)) {
            return;
        }
        let now = Instant::now();
        if archive_through == 0 {
            let b = *stats.backlog.lock().unwrap();
            if schedule.ready(now, b.bytes) {
                if b.sealed_seq > archived.seq {
                    archive_through = b.sealed_seq;
                } else {
                    schedule.finish(now, false);
                }
            }
        }
        if now >= clean_due {
            clean_due = now + cfg.cleanup_interval;
            cleaning = true;
        }
        let a = (|| -> Result<()> {
            if archive_through > 0 {
                let s = root.seal(archived.seq + 1)?;
                if s.previous != archived.end {
                    return Err(Error::History);
                }
                // append reads the table receipt first: after a lost reply it
                // verifies the existing append instead of issuing another one.
                let bytes = table.append(&root, s)?;
                let mut b = stats.backlog.lock().unwrap();
                b.bytes = b.bytes.checked_sub(bytes).ok_or(Error::History)?;
                drop(b);
                stats.table.store(s.end, Relaxed);
                archived = s.point();
                if archived.seq == archive_through {
                    archive_through = 0;
                    schedule.finish(Instant::now(), false);
                }
            }
            Ok(())
        })();
        if a.is_err() {
            archive_through = 0;
            schedule.finish(Instant::now(), true);
            stats.errors.fetch_add(1, Relaxed);
            tracing::warn!(target:"tracing_lance", "table write not verified; retaining backlog");
        }
        let c = (|| -> Result<bool> {
            if !cleaning {
                return Ok(false);
            }
            let f = root.floor()?;
            if f.deleting {
                table.at(f.point)?;
                root.finish_delete(f.point)?;
            }
            if f.point.seq >= archived.seq {
                return Ok(false);
            }
            let s = root.seal(f.point.seq + 1)?;
            if now_us()?
                .checked_sub(s.sealed_us)
                .is_none_or(|us| Duration::from_micros(us) < cfg.wal_retention)
            {
                return Ok(false);
            }
            table.prove(&root, s)?;
            if !root.retire(s)? {
                return Ok(false);
            }
            stats.floor.store(s.seq, Relaxed);
            Ok(true)
        })();
        cleaning = c.unwrap_or_else(|_| {
            stats.errors.fetch_add(1, Relaxed);
            tracing::warn!(target:"tracing_lance","cleanup not verified; retaining WAL");
            false
        });
    }
}

/// Take ownership of a previously initialized capture root, check its expected
/// generation, recover and verify history, and start the workers. Call on a
/// blocking thread outside a Tokio runtime.
pub fn start(path: &Path, id: Uuid, cfg: Config) -> Result<(CaptureLayer, Control)> {
    let result = start_inner(path, id, cfg);
    #[cfg(feature = "diagnostics")]
    crate::diagnostic::start(&result);
    result
}

fn start_inner(path: &Path, id: Uuid, mut cfg: Config) -> Result<(CaptureLayer, Control)> {
    cfg.check()?;
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(Error::Invalid);
    }
    let root = Root::open(path, id)?;
    let guard = Arc::new(root.owner()?);
    let h = root.recover_active()?;
    let table = Table::new(root.path(), root.generation())?;
    let archived = table.checked_head(&root)?;
    let bytes = root.verify_retained(h.tip, archived)?;
    let floor = root.floor()?;
    table.at(floor.point)?;
    if floor.deleting {
        root.finish_delete(floor.point)?;
    }
    let stats = Arc::new(Stats {
        backlog: Mutex::new(Backlog { sealed_seq: h.tip.seq, bytes }),
        ..Stats::default()
    });
    stats.wal.store(h.tip.end, Relaxed);
    stats.table.store(archived.end, Relaxed);
    stats.floor.store(floor.point.seq, Relaxed);
    let (tx, rx) = mpsc::sync_channel(cfg.queue_capacity);
    // Wakes carry no progress or payload. One queued signal is sufficient:
    // the durable-seal predicate is checked again before parking. Dropping
    // both senders after WAL shutdown also wakes the receiver to stop it.
    let (stop, stopped) = mpsc::sync_channel(1);
    let sink = Arc::new(Sink {
        tx: Mutex::new(Some(tx)),
        stats: stats.clone(),
    });
    let mut target_roots = std::mem::take(&mut cfg.target_roots);
    target_roots.sort_unstable();
    target_roots.dedup();
    let layer = CaptureLayer {
        target_roots,
        message_mode: cfg.message_mode,
        opaque_field_formatter: cfg.opaque_field_formatter.take(),
        sink: sink.clone(),
        run: Uuid::new_v4(),
        next: AtomicU64::new(1),
    };
    let wal = {
        let r = root.clone();
        let s = stats.clone();
        let c = cfg.clone();
        let g = guard.clone();
        let wake = stop.clone();
        thread::Builder::new().name("tracing-lance-wal".into()).spawn(move || {
            let _guard = g;
            let result = write_wal(r, h, &c, &s, rx, wake);
            if result.is_err() {
                s.failed.store(true, Relaxed);
            }
            result
        })?
    };
    let maint = thread::Builder::new().name("tracing-lance-table".into()).spawn(move || {
        let _guard = guard;
        maintain(root, table, &cfg, &stats, stopped, archived)
    })?;
    Ok((
        layer,
        Control {
            sink,
            wal: Some(wal),
            maint: Some(maint),
            stop: Some(stop),
        },
    ))
}

#[cfg(test)]
mod drop_tests {
    use super::*;
    use tracing_subscriber::prelude::*;

    #[test]
    fn submission_drop_reasons_are_distinct_and_counted_once() {
        // Drive callback ordering with a hand-held receiver and lock, without
        // races with a real writer or timings to fill the queue.
        let (tx, rx) = mpsc::sync_channel(1);
        let stats = Arc::new(Stats::default());
        let sink = Arc::new(Sink {
            tx: Mutex::new(Some(tx)),
            stats,
        });
        let control = Control {
            sink: sink.clone(),
            wal: None,
            maint: None,
            stop: None,
        };
        let layer = CaptureLayer {
            target_roots: vec!["demo".into()],
            message_mode: MessageMode::Render,
            opaque_field_formatter: Some(Arc::new(|_, _, _| panic!("known rejection must precede formatting"))),
            sink: sink.clone(),
            run: Uuid::new_v4(),
            next: AtomicU64::new(1),
        };
        let event = || tracing::info!(target: "demo", n = 1_u64);
        let formatted = || tracing::info!(target: "demo", "{}", format_args!("formatted"));
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            event();
            event(); // QueueFull, not contention.
            assert!(matches!(rx.try_recv(), Ok(Message::Row(_))));
            let guard = sink.tx.lock().unwrap();
            event(); // Contended at send.
            formatted(); // Contended before rendering.
            drop(guard);
            drop(rx);
            event(); // Disconnected receiver with a sender still present.
            sink.tx.lock().unwrap().take();
            formatted(); // Closed before rendering.
            tracing::info!(target: "demo", message = "x".repeat(1025).as_str()); // Invalid before checking submission.
            tracing::info!(target: "foreign", n = 1_u64); // Not counted.
        });
        // Sample a clock-related rejection as separate from application payload.
        sink.reject(DropReason::ClockUnavailable);
        let p = control.shutdown().unwrap();
        assert_eq!((p.enqueued, p.dropped, p.wal_ordinal, p.table_ordinal), (1, 7, 0, 0));
        assert_eq!(
            p.drop_reasons,
            DropCounts {
                queue_full: 1,
                contended: 2,
                rejected_payload: 1,
                unavailable: 2,
                clock_unavailable: 1
            }
        );
    }
}

#[cfg(test)]
mod target_tests {
    use super::*;

    #[test]
    fn every_target_root_is_validated() {
        for bad in [
            "",
            "front::requests",
            "frönt",
            "front-end",
            "tracing_lance",
            "tracing_lance_reader",
            "lance",
            "lance_core",
            "arrow",
            "arrow_array",
            "datafusion",
            "datafusion_common",
            "object_store",
            "object_store_more",
            "tokio",
            "tokio_util",
        ] {
            assert_eq!(Config::for_target_roots(["front", bad, "worker"]).check(), Err(Error::Invalid), "{bad:?}");
        }
        assert_eq!(Config::for_target_roots(Vec::<String>::new()).check(), Err(Error::Invalid));
        assert_eq!(Config::for_target_roots(["x".repeat(129)]).check(), Err(Error::Invalid));
        assert_eq!(Config::for_target_roots(["lanceboard".into(), "x".repeat(128)]).check(), Ok(()));
    }
}

#[cfg(test)]
mod schedule_tests {
    use super::*;
    #[test]
    fn early_completion_resets_time_and_failure_suppresses_byte_retries() {
        let mut cfg = Config::for_target_root("demo");
        let span = Duration::from_secs(300);
        assert_eq!(cfg.table_write_interval, span);
        assert_eq!(cfg.table_write_bytes, Some(64 << 20));
        let limit = cfg.table_write_bytes.unwrap();
        let start = Instant::now();
        let mut s = TableSchedule::new(start, &cfg);
        assert!(!s.ready(start, limit - 1));
        assert!(s.ready(start, limit));
        let done = start + Duration::from_secs(90);
        s.finish(done, false);
        assert!(!s.ready(start + span, limit - 1));
        assert!(!s.ready(done + span - Duration::from_nanos(1), 1));
        assert!(s.ready(done + span, 1));
        s.finish(done, true);
        assert!(!s.ready(done + span - Duration::from_nanos(1), 2 * limit));
        assert!(s.ready(done + span, 2 * limit));
        cfg.table_write_bytes = None;
        assert!(!TableSchedule::new(start, &cfg).ready(start, u64::MAX));
        cfg.table_write_bytes = Some(0);
        assert_eq!(cfg.check(), Err(Error::Invalid));
    }
}
