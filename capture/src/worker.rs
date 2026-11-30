use crate::capture::Guard;
use crate::mapping::{DiagnosticSink, Mapper, OpaqueFieldFormatter};
use crate::{CaptureId, CaptureLayer, Error, FieldItem, FieldValue, MessageMode, Observation, Result, now_us};
use lance::dataset::mem_wal::WalAppender;
use lance_io::object_store::WrappingObjectStore;
use std::{
    collections::VecDeque,
    num::NonZeroU64,
    sync::{
        Arc, Condvar, Mutex, TryLockError,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Handle, Runtime};
use tracing_lance_native::{MAX_PAYLOAD, Source};

#[cfg(test)]
mod fault_tests;

pub(crate) const MAX_TARGET_ROOT_BYTES: usize = 128;
const PID_FIELD: &str = "process.pid";

/// Queue and capture policy. Install one capture layer per tracing Registry.
pub struct ProducerConfig {
    pub target_roots: Vec<String>,
    pub message_mode: MessageMode,
    pub markers: bool,
    pub include_pid: bool,
    pub include_source_location: bool,
    /// Start-marker text fields. `process.pid` is always reserved here.
    pub descriptors: Vec<(String, String)>,
    pub queue_rows: usize,
    pub batch_rows: usize,
    pub batch_bytes: usize,
    pub batch_delay: Duration,
    /// UTC microseconds for callbacks and markers. Must not block or log.
    /// A reentrant tracked close bypasses this hook and uses system UTC.
    pub clock: Arc<dyn Fn() -> Option<u64> + Send + Sync>,
    pub(crate) formatter: Option<Arc<OpaqueFieldFormatter>>,
    pub(crate) mapper: Option<(String, Arc<Mapper>)>,
    pub(crate) diagnostics: Option<Arc<DiagnosticSink>>,
}

impl ProducerConfig {
    pub fn for_target_root(root: impl Into<String>) -> Self {
        Self {
            target_roots: vec![root.into()],
            message_mode: MessageMode::Render,
            markers: false,
            include_pid: false,
            include_source_location: false,
            descriptors: Vec::new(),
            queue_rows: 256,
            batch_rows: 32,
            batch_bytes: 512 * 1024,
            batch_delay: Duration::from_millis(10),
            clock: Arc::new(now_us),
            formatter: None,
            mapper: None,
            diagnostics: None,
        }
    }

    pub fn with_mapper(
        mut self,
        label: impl Into<String>,
        mapper: impl for<'a, 'b> Fn(&crate::ObservationView<'a>, &mut crate::FieldWriter<'b>) + Send + Sync + 'static,
    ) -> Self {
        self.mapper = Some((label.into(), Arc::new(mapper)));
        self
    }

    pub fn with_opaque_field_formatter(
        mut self,
        formatter: impl Fn(&tracing::field::Field, &dyn std::fmt::Debug, &mut dyn std::fmt::Write) -> std::fmt::Result + Send + Sync + 'static,
    ) -> Self {
        self.formatter = Some(Arc::new(formatter));
        self
    }

    /// Reports checked-mode field layout mismatches, without reporting values.
    /// The hook runs on the emitter under the same reentrancy guard as mapping.
    pub fn with_checked_diagnostics(mut self, diagnostics: impl Fn(&crate::FieldDiagnostic) + Send + Sync + 'static) -> Self {
        self.diagnostics = Some(Arc::new(diagnostics));
        self
    }

    fn validate(&mut self) -> Result<()> {
        self.target_roots.sort_unstable();
        self.target_roots.dedup();
        if self.target_roots.is_empty() || self.target_roots.len() > 64 || !self.target_roots.iter().all(|s| valid_target_root(s)) {
            return Err(Error::Invalid("invalid target roots"));
        }
        if !(1..=4096).contains(&self.queue_rows)
            || !(1..=256).contains(&self.batch_rows)
            || !(MAX_PAYLOAD..=4 * 1024 * 1024).contains(&self.batch_bytes)
            || self.batch_delay.is_zero()
            || self.batch_delay > Duration::from_secs(5)
        {
            return Err(Error::Invalid("invalid queue or batch bounds"));
        }
        if self.descriptors.iter().any(|(name, _)| name == PID_FIELD) {
            return Err(Error::Invalid("process.pid is reserved for PID collection"));
        }
        if !self.markers && (self.include_pid || !self.descriptors.is_empty()) {
            return Err(Error::Invalid("descriptors/PID require producer markers"));
        }
        if self.mapper.as_ref().is_some_and(|(label, _)| label.len() > 128) {
            return Err(Error::Invalid("mapper label too long"));
        }
        if self.descriptors.len() + usize::from(self.include_pid) > tracing_lance_native::MAX_FIELDS
            || self
                .descriptors
                .iter()
                .any(|(name, text)| name.len() > tracing_lance_native::MAX_FIELD_NAME || text.len() > tracing_lance_native::MAX_TEXT)
        {
            return Err(Error::Invalid("producer descriptors exceed field bounds"));
        }
        Ok(())
    }

    fn marker_time(&self) -> Option<u64> {
        let _guard = Guard::enter();
        (self.clock)()
    }

    fn marker(&self, kind: &str, time: u64) -> Observation {
        let mut row = Observation {
            kind: kind.into(),
            captured_us: time,
            ..Default::default()
        };
        if kind == "producer_start" {
            row.fields.extend(self.descriptors.iter().map(|(name, value)| FieldItem {
                name: name.clone(),
                slot: "text".into(),
                value: FieldValue::Text(value.clone()),
            }));
            if self.include_pid {
                row.fields.push(FieldItem {
                    name: PID_FIELD.into(),
                    slot: "u64".into(),
                    value: FieldValue::U64(u64::from(std::process::id())),
                });
            }
        }
        row
    }
}

fn valid_target_root(root: &str) -> bool {
    !root.is_empty()
        && root.len() <= MAX_TARGET_ROOT_BYTES
        && root.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && !["tracing_lance", "lance", "datafusion", "object_store", "tokio", "arrow"]
            .iter()
            .any(|p| root == *p || root.strip_prefix(p).is_some_and(|s| s.starts_with('_')))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    pub capture_id: CaptureId,
    pub through_seq: u64,
}

#[derive(Debug, thiserror::Error)]
#[error("producer {through:?} stopped during {stage} ({cause:?}); attempted sequence range {attempted:?}")]
pub struct PublicationFailure {
    pub through: Progress,
    pub attempted: Option<(u64, u64)>,
    pub stage: &'static str,
    pub cause: PublicationCause,
}

/// Bounded classification only: no native message, path, row data or source error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PublicationCause {
    CounterExhausted,
    Encoding,
    ClockUnavailable,
    UnexpectedExtent,
    NativeFenced,
    NativePersistence,
    NativeIo,
    NativeOther,
}

impl PublicationCause {
    fn native(error: &lance::Error) -> Self {
        if let Some(reason) = error.fence_reason() {
            // Lance exposes the typed tag through fence_reason(), but does not
            // re-export its type. Its Display is a stable, fixed label, not
            // the error message (which can contain provider paths and values).
            return match reason.to_string().as_str() {
                "persistence failure" => Self::NativePersistence,
                _ => Self::NativeFenced,
            };
        }
        match error.find_root() {
            lance::Error::IO { .. } | lance::Error::NotFound { .. } | lance::Error::Timeout { .. } => Self::NativeIo,
            lance::Error::Arrow { .. } | lance::Error::Schema { .. } | lance::Error::InvalidInput { .. } => Self::Encoding,
            _ => Self::NativeOther,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DropCounts {
    pub queue_full: u64,
    pub contended: u64,
    pub rejected_payload: u64,
    pub unavailable: u64,
    pub clock_unavailable: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FieldCounts {
    pub omitted_debug: u64,
    pub omitted_too_long: u64,
    pub omitted_format_error: u64,
    pub omitted_incompatible: u64,
    pub omitted_overflow: u64,
}

macro_rules! counters {
    ($type:ident, $snapshot:ident, $reason:ident, {$($field:ident : $variant:ident),*}) => {
        #[derive(Default)]
        struct $type { $($field: AtomicU64),* }
        #[derive(Clone, Copy)]
        pub(crate) enum $reason { $($variant),* }
        impl $type {
            fn snapshot(&self) -> $snapshot { $snapshot { $($field: self.$field.load(Ordering::Relaxed)),* } }
            fn note(&self, reason: $reason) {
                let counter = match reason { $($reason::$variant => &self.$field),* };
                let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_add(1)));
            }
        }
    };
}
counters!(DropTally, DropCounts, DropReason, {queue_full: QueueFull, contended: Contended, rejected_payload: RejectedPayload, unavailable: Unavailable, clock_unavailable: ClockUnavailable});
counters!(FieldTally, FieldCounts, FieldReason, {omitted_debug: Debug, omitted_too_long: TooLong, omitted_format_error: FormatError, omitted_incompatible: Incompatible, omitted_overflow: Overflow});

enum Work {
    Row(Box<Observation>, usize),
    Barrier(mpsc::Sender<Progress>),
}

#[derive(Default)]
struct Queue {
    work: VecDeque<Work>,
    rows: usize,
    accepting: bool,
    failure: Option<Arc<PublicationFailure>>,
}

pub(crate) struct Sink {
    queue: Mutex<Queue>,
    wake: Condvar,
    capacity: usize,
    accepting: AtomicBool,
    published: AtomicU64,
    drops: DropTally,
    fields: FieldTally,
}

impl Sink {
    fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(Queue {
                work: VecDeque::with_capacity(capacity + 1),
                rows: 0,
                accepting: true,
                failure: None,
            }),
            wake: Condvar::new(),
            capacity,
            accepting: AtomicBool::new(true),
            published: AtomicU64::new(0),
            drops: DropTally::default(),
            fields: FieldTally::default(),
        }
    }

    pub(crate) fn reject(&self, reason: DropReason) {
        self.drops.note(reason);
    }
    pub(crate) fn field_omission(&self, reason: FieldReason) {
        self.fields.note(reason);
    }

    pub(crate) fn offer(&self, row: Observation, bytes: usize) {
        if !self.accepting.load(Ordering::Acquire) {
            return self.reject(DropReason::Unavailable);
        }
        let row = Box::new(row);
        let mut q = match self.queue.try_lock() {
            Ok(q) => q,
            Err(TryLockError::WouldBlock) => return self.reject(DropReason::Contended),
            Err(TryLockError::Poisoned(_)) => return self.reject(DropReason::Unavailable),
        };
        if !q.accepting {
            return self.reject(DropReason::Unavailable);
        }
        if q.rows >= self.capacity {
            return self.reject(DropReason::QueueFull);
        }
        q.rows += 1;
        q.work.push_back(Work::Row(row, bytes));
        drop(q);
        self.wake.notify_one();
    }

    fn failure(&self) -> Error {
        self.queue
            .lock()
            .ok()
            .and_then(|q| q.failure.clone())
            .map_or(Error::Unavailable, Error::Publication)
    }

    fn fail(&self, failure: PublicationFailure) -> Error {
        self.accepting.store(false, Ordering::Release);
        let failure = Arc::new(failure);
        let mut q = self.queue.lock().unwrap();
        q.failure = Some(failure.clone());
        q.accepting = false;
        q.work.clear();
        q.rows = 0;
        Error::Publication(failure)
    }

    fn close(&self) {
        if let Ok(mut q) = self.queue.lock() {
            self.accepting.store(false, Ordering::Release);
            q.accepting = false;
        }
        self.wake.notify_one();
    }
}

struct WorkerExit<'a>(&'a Sink);

impl Drop for WorkerExit<'_> {
    fn drop(&mut self) {
        self.0.accepting.store(false, Ordering::Release);
        let mut queue = self.0.queue.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.accepting = false;
        queue.work.clear();
        queue.rows = 0;
    }
}

pub struct Control {
    id: CaptureId,
    sink: Arc<Sink>,
    handle: Option<JoinHandle<Result<Progress>>>,
    flush_gate: Mutex<()>,
}

impl Control {
    pub fn capture_id(&self) -> CaptureId {
        self.id
    }
    pub fn progress(&self) -> Progress {
        Progress {
            capture_id: self.id,
            through_seq: self.sink.published.load(Ordering::Acquire),
        }
    }
    pub fn drop_counts(&self) -> DropCounts {
        self.sink.drops.snapshot()
    }
    pub fn field_counts(&self) -> FieldCounts {
        self.sink.fields.snapshot()
    }

    /// A FIFO durable WAL barrier. It does not wait for archival.
    pub fn flush_wal(&self) -> Result<Progress> {
        outside_runtime()?;
        let _gate = self.flush_gate.lock().map_err(|_| Error::Unavailable)?;
        let (reply, response) = mpsc::channel();
        {
            let mut q = self.sink.queue.lock().map_err(|_| Error::Unavailable)?;
            if !q.accepting {
                return Err(q.failure.clone().map_or(Error::Unavailable, Error::Publication));
            }
            q.work.push_back(Work::Barrier(reply));
        }
        self.sink.wake.notify_one();
        response.recv().map_err(|_| self.sink.failure())
    }

    pub fn shutdown(mut self) -> Result<Progress> {
        outside_runtime()?;
        self.sink.close();
        self.handle.take().expect("owned worker").join().map_err(|_| self.sink.failure())?
    }
}

impl Drop for Control {
    fn drop(&mut self) {
        self.sink.close();
    }
}

fn outside_runtime() -> Result<()> {
    if Handle::try_current().is_ok() {
        return Err(Error::Invalid("blocking control inside Tokio runtime"));
    }
    Ok(())
}

pub(crate) fn start_with(source: &Source, mut config: ProducerConfig, wrapper: Option<Arc<dyn WrappingObjectStore>>) -> Result<(CaptureLayer, Control)> {
    outside_runtime()?;
    config.validate()?;
    // Obtain and validate the first marker before registration.
    let first = config
        .markers
        .then(|| {
            // Build once: optional PID is gathered only for the actual start.
            let mut row = config.marker("producer_start", 0);
            source.layout().validate_payload(&row)?;
            row.captured_us = config.marker_time().ok_or(Error::Invalid("start marker clock unavailable"))?;
            Ok::<_, Error>(row)
        })
        .transpose()?;
    let sink = Arc::new(Sink::new(config.queue_rows));
    let config = Arc::new(config);
    let (ready_tx, ready_rx) = mpsc::channel();
    let worker_sink = sink.clone();
    let worker_config = config.clone();
    let worker_source = source.clone();
    let handle = thread::Builder::new().name("tracing-lance-wal".into()).spawn(move || {
        let _exit = WorkerExit(&worker_sink);
        // Drop runtime (including local blocking I/O) before dropping guard,
        // on normal return and on unwind. The appender has no flush worker.
        let mut guard = None;
        let rt = Builder::new_multi_thread().worker_threads(2).enable_all().build()?;
        let (run, appender) = rt.block_on(worker_source.claim_writer(&mut guard, wrapper))?;
        let mut writer = Writer {
            source: worker_source,
            rt: &rt,
            appender,
            progress: Progress {
                capture_id: run,
                through_seq: 0,
            },
            entry: 0,
            sink: &worker_sink,
        };
        if let Some(first) = first {
            writer.publish(&[first])?;
        }
        ready_tx.send(run).map_err(|_| Error::Unavailable)?;
        writer.run(&worker_config)?;
        Ok(writer.progress)
    })?;
    let id = match ready_rx.recv() {
        Ok(id) => id,
        Err(_) => return Err(handle.join().ok().and_then(std::result::Result::err).unwrap_or(Error::Unavailable)),
    };
    Ok((
        CaptureLayer::new(id, config, source.layout().clone(), sink.clone()),
        Control {
            id,
            sink,
            handle: Some(handle),
            flush_gate: Mutex::new(()),
        },
    ))
}

struct Writer<'a> {
    source: Source,
    rt: &'a Runtime,
    appender: WalAppender,
    progress: Progress,
    entry: u64,
    sink: &'a Sink,
}

impl Writer<'_> {
    fn terminal(&self, stage: &'static str, cause: PublicationCause, attempted: Option<(u64, u64)>) -> Error {
        self.sink.fail(PublicationFailure {
            through: self.progress,
            attempted,
            stage,
            cause,
        })
    }

    fn publish(&mut self, rows: &[Observation]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let first = self
            .progress
            .through_seq
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| self.terminal("sequence exhausted", PublicationCause::CounterExhausted, None))?;
        let end = self
            .progress
            .through_seq
            .checked_add(rows.len() as u64)
            .ok_or_else(|| self.terminal("sequence exhausted", PublicationCause::CounterExhausted, None))?;
        let position = self
            .entry
            .checked_add(1)
            .ok_or_else(|| self.terminal("WAL positions exhausted", PublicationCause::CounterExhausted, None))?;
        let batch = self
            .source
            .layout()
            .encode(self.source.schema().clone(), self.progress.capture_id, first, rows)
            .map_err(|_| self.terminal("encode", PublicationCause::Encoding, None))?;
        // One awaited append per range. No application re-put, no pending
        // native buffer, no timer-driven native retry after this call settles.
        let result = self
            .rt
            .block_on(self.appender.append(vec![batch]))
            .map_err(|err| self.terminal("native WAL append", PublicationCause::native(&err), Some((first.get(), end))))?;
        if result.entry_position != position || result.shard_id != self.progress.capture_id.0 || result.num_rows != rows.len() || result.num_batches != 1 {
            return Err(self.terminal("unexpected native append extent", PublicationCause::UnexpectedExtent, Some((first.get(), end))));
        }
        self.entry = position;
        self.progress.through_seq = end;
        self.sink.published.store(end, Ordering::Release);
        Ok(())
    }

    fn run(&mut self, config: &ProducerConfig) -> Result<()> {
        let mut pending = Vec::with_capacity(config.batch_rows);
        let mut sized = 0;
        let mut deadline: Option<Instant> = None;
        loop {
            let work = {
                let mut q = self.sink.queue.lock().unwrap();
                loop {
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        break None;
                    }
                    if let Some(work) = q.work.pop_front() {
                        if matches!(work, Work::Row(..)) {
                            q.rows -= 1;
                        }
                        break Some(work);
                    }
                    if !q.accepting {
                        break None;
                    }
                    q = if let Some(d) = deadline {
                        self.sink.wake.wait_timeout(q, d.saturating_duration_since(Instant::now())).unwrap().0
                    } else {
                        self.sink.wake.wait(q).unwrap()
                    };
                }
            };
            match work {
                Some(Work::Row(row, bytes)) => {
                    if sized + bytes > config.batch_bytes {
                        self.publish(&pending)?;
                        pending.clear();
                        sized = 0;
                        deadline = None;
                    }
                    if deadline.is_none() {
                        deadline = Some(Instant::now() + config.batch_delay);
                    }
                    sized += bytes;
                    pending.push(*row);
                    if pending.len() != config.batch_rows {
                        continue;
                    }
                    self.publish(&pending)?;
                }
                Some(Work::Barrier(reply)) => {
                    if let Err(err) = self.publish(&pending) {
                        drop(reply);
                        return Err(err);
                    }
                    let _ = reply.send(self.progress);
                }
                None if pending.is_empty() => break,
                None => self.publish(&pending)?,
            }
            pending.clear();
            sized = 0;
            deadline = None;
        }
        if config.markers {
            let time = config
                .marker_time()
                .ok_or_else(|| self.terminal("stop marker clock unavailable", PublicationCause::ClockUnavailable, None))?;
            self.publish(&[config.marker("producer_stop", time)])?;
        }
        Ok(())
    }
}
