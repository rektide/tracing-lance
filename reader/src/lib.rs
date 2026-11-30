//! Read-only, per-run replay and follow for a bound local `native/2` dataset.
//! A row is offered, not accepted. Persist a caller-owned [`Bookmark`] only
//! after handling its corresponding occurrences successfully.

mod bookmark;
mod cursor;
#[cfg(test)]
mod tests;

pub use bookmark::{AcceptError, Advance, BookParseError, Bookmark, MAX_BOOK_BYTES};
pub use tracing_lance_native::{CaptureId, FieldItem, FieldValue, Observation, Occurrence, SourceId, SpanKey};

use cursor::{Cursor, Visit};
use std::{
    collections::{BTreeMap, VecDeque, btree_map::Entry},
    ops::Bound::{Excluded, Unbounded},
    path::Path,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Handle, Runtime};
use tracing_lance_native::{ArchiveView, ChangeProbe, Error as NativeError, ExtentSample, RunDiscovery, RunRegistration, Source};

const MAX_MEMBERS: usize = bookmark::MAX_BOOK_POSITIONS;
const MAX_PAGE_ROWS: usize = 64;
const POLL: Duration = Duration::from_millis(50);
const FULL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    Follow,
    Once,
}

#[derive(Debug)]
pub enum Step {
    Rows(Vec<Record>),
    Progress,
    Idle(Duration),
    RunFailed(RunFailure),
    Done,
    Partial,
}

#[derive(Debug, Clone)]
pub struct Record {
    pub advance: Advance,
    pub row: Observation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("{class} {run}")]
pub struct RunFailure {
    pub run: CaptureId,
    pub class: RunFailureClass,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RunFailureClass {
    #[error("unknown_run")]
    UnknownRun,
    #[error("run_unavailable")]
    RunUnavailable,
    #[error("registration_regressed")]
    RegistrationRegressed,
    #[error("registration_invalid")]
    RegistrationInvalid,
    #[error("sample_limit")]
    SampleLimit,
    #[error("sample_failed")]
    SampleFailed,
    #[error("ahead_of_cut")]
    AheadOfCut,
    #[error("uncovered_slot")]
    UncoveredSlot,
    #[error("hot_read_failed")]
    HotReadFailed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ReadError {
    #[error("foreign_bookmark")]
    ForeignBookmark,
    #[error("runtime_context")]
    RuntimeContext,
    #[error("runtime")]
    Runtime,
    #[error("binding")]
    Binding,
    #[error("archive")]
    Archive,
    #[error("namespace")]
    Namespace,
    #[error("sample_limit")]
    SampleLimit,
    #[error("member_limit")]
    MemberLimit,
}

#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug, Default)]
pub struct ReaderMetrics {
    pub registration_checks: u64,
    pub discoveries: u64,
    pub inventories: u64,
    pub extent_samples: u64,
    pub hot_attempts: u64,
    pub hot_entries: u64,
    pub cold_reads: u64,
    pub archive_body_reads: u64,
    pub strict_opens: u64,
    pub archive_refreshes: u64,
    pub full_checks: u64,
    pub visits: u64,
    pub pages: u64,
    /// Peak live decoded delivery extents, not buffers used by Lance itself.
    pub max_entry_buffers: u64,
    pub max_offered_capacity: u64,
    pub bind_time: Duration,
    pub strict_open_time: Duration,
    pub cut_time: Duration,
}

enum Member {
    Healthy(Box<Cursor>),
    Inactive,
}

#[derive(Default)]
struct Candidate {
    registered: bool,
    offered: u64,
    sample: Option<ExtentSample>,
    issue: Option<RunFailureClass>,
}

/// Single synchronous driver. Open, step and drop on a blocking thread with
/// no entered Tokio runtime. Dropping in an async Tokio task can panic when
/// the reader's private runtime shuts down. Holds no producer or maintenance lock.
pub struct Reader {
    rt: Runtime,
    source: Source,
    pin: ArchiveView,
    mode: Mode,
    members: BTreeMap<CaptureId, Member>,
    queue: VecDeque<CaptureId>,
    failures: VecDeque<RunFailure>,
    partial: bool,
    stopped: Option<ReadError>,
    full_due: Instant,
    // FIFO turns owed to one authoritative check, independent of the quiet
    // sweep. Late arrivals go behind these turns and cannot extend them.
    forced_remaining: Option<usize>,
    probe_due: Instant,
    global_probe: Option<ChangeProbe>,
    probe_after: Option<CaptureId>,
    remaining: usize,
    made_progress: bool,
    #[cfg(feature = "diagnostics")]
    metrics: ReaderMetrics,
    buffers: cursor::ExtentMeter,
}

impl Reader {
    pub fn open(path: &Path, expected: SourceId, after: &Bookmark, mode: Mode) -> Result<Self, ReadError> {
        Self::open_with_gate(path, expected, after, mode, |_, _| ())
    }

    // The gate is statically empty in production. Tests drive actual writer
    // and owner operations immediately after identified name samples.
    fn open_with_gate(
        path: &Path,
        expected: SourceId,
        after: &Bookmark,
        mode: Mode,
        mut sampled: impl FnMut(CaptureId, ExtentSample),
    ) -> Result<Self, ReadError> {
        if expected != after.source_id() {
            return Err(ReadError::ForeignBookmark);
        }
        if Handle::try_current().is_ok() {
            return Err(ReadError::RuntimeContext);
        }
        #[cfg(feature = "diagnostics")]
        let started = Instant::now();
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|_| ReadError::Runtime)?;
        let source = rt.block_on(Source::open_async(path, expected)).map_err(|_| ReadError::Binding)?;
        #[cfg(feature = "diagnostics")]
        let bound = Instant::now();
        let global_probe = if mode == Mode::Follow {
            Some(source.probe_changes(None).map_err(namespace)?)
        } else {
            None
        };
        let mut pin = rt.block_on(ArchiveView::open(&source)).map_err(|_| ReadError::Archive)?;
        #[cfg(feature = "diagnostics")]
        let pinned = Instant::now();
        let discovery = rt.block_on(source.discover_runs()).map_err(namespace)?;
        let mut candidates = BTreeMap::new();
        for run in pin.runs() {
            add_candidate(&mut candidates, run)?;
        }
        for run in discovery.runs {
            add_candidate(&mut candidates, run)?.registered = true;
        }
        for issue in discovery.issues {
            add_candidate(&mut candidates, issue.run)?.issue = Some(registration_issue(&issue.error));
        }
        for (&run, &seq) in &after.positions {
            add_candidate(&mut candidates, run)?.offered = seq;
        }
        for (&run, candidate) in &mut candidates {
            if candidate.issue.is_none() {
                match rt.block_on(source.sample_hot_extent(run)) {
                    Ok(sample) => {
                        candidate.sample = Some(sample);
                        sampled(run, sample);
                    }
                    Err(e) => {
                        source.check_read_namespace().map_err(namespace)?;
                        candidate.issue = Some(if matches!(e, NativeError::SampleLimit) {
                            RunFailureClass::SampleLimit
                        } else {
                            RunFailureClass::SampleFailed
                        });
                    }
                }
            }
        }
        pin = rt.block_on(pin.refresh()).map_err(|_| ReadError::Archive)?;
        source.check_read_namespace().map_err(namespace)?;

        let now = Instant::now();
        let mut reader = Self {
            rt,
            source,
            pin,
            mode,
            global_probe,
            members: BTreeMap::new(),
            queue: VecDeque::new(),
            failures: VecDeque::new(),
            partial: false,
            stopped: None,
            full_due: now + FULL_INTERVAL,
            forced_remaining: None,
            probe_due: now + POLL,
            probe_after: None,
            remaining: 0,
            made_progress: false,
            #[cfg(feature = "diagnostics")]
            metrics: ReaderMetrics {
                bind_time: bound - started,
                strict_open_time: pinned - bound,
                cut_time: now - pinned,
                ..ReaderMetrics::default()
            },
            buffers: cursor::ExtentMeter::default(),
        };
        for (run, candidate) in candidates {
            if let Some(class) = candidate.issue {
                reader.quarantine(run, class)?;
                continue;
            }
            let archived = reader.pin.coverage(run).through_entry;
            let (registered, hot) = match candidate.sample.expect("sample or issue") {
                ExtentSample::Registered { max_entry } => (true, max_entry),
                ExtentSample::Absent if !candidate.registered && archived > 0 => (false, 0),
                status => {
                    let class = if candidate.registered {
                        RunFailureClass::RegistrationRegressed
                    } else if status == ExtentSample::Incomplete {
                        RunFailureClass::RunUnavailable
                    } else {
                        RunFailureClass::UnknownRun
                    };
                    reader.quarantine(run, class)?;
                    continue;
                }
            };
            reader.admit(run, Cursor::new(candidate.offered, Some(archived.max(hot)), registered))?;
        }
        Ok(reader)
    }

    /// At most one run visit, possibly with archive refresh and discovery.
    /// Does not sleep, but synchronous I/O can block. Follow normally requests
    /// a full check once per second; elapsed ticks coalesce during its visits.
    /// `Idle` is wait advice, not an I/O or delivery deadline. An outer error
    /// stops this handle; an isolated `RunFailed` leaves other runs readable.
    pub fn step(&mut self) -> Result<Step, ReadError> {
        if let Some(err) = self.stopped {
            return Err(err);
        }
        if Handle::try_current().is_ok() {
            self.stopped = Some(ReadError::RuntimeContext);
            return Err(ReadError::RuntimeContext);
        }
        let result = self.step_with_clock(Instant::now);
        if let Err(err) = result {
            self.stopped = Some(err);
        }
        result
    }

    #[cfg(test)]
    fn step_at(&mut self, now: Instant) -> Result<Step, ReadError> {
        self.step_with_clock(|| now)
    }

    fn step_with_clock(&mut self, mut now: impl FnMut() -> Instant) -> Result<Step, ReadError> {
        let step = self.drive(now())?;
        let finished = if self.forced_remaining == Some(0) {
            self.forced_remaining = None;
            let finished = now();
            // Usual cadence is start-to-start. If authority or its visits
            // overran, skip missed ticks and pace from actual completion.
            if finished >= self.full_due {
                self.full_due = finished + FULL_INTERVAL;
            }
            Some(finished)
        } else {
            None
        };
        Ok(step.unwrap_or_else(|| self.idle(finished.unwrap_or_else(now))))
    }

    // None means the driver has no immediately runnable work. Compute any
    // wait with a fresh clock sample after the synchronous work is done.
    fn drive(&mut self, now: Instant) -> Result<Option<Step>, ReadError> {
        if let Some(failure) = self.failures.pop_front() {
            return Ok(Some(Step::RunFailed(failure)));
        }
        if self.mode == Mode::Follow {
            self.poll(now)?;
            if let Some(failure) = self.failures.pop_front() {
                return Ok(Some(Step::RunFailed(failure)));
            }
        }
        if self.queue.is_empty() {
            return Ok(if self.mode == Mode::Follow {
                None
            } else if self.partial {
                Some(Step::Partial)
            } else {
                Some(Step::Done)
            });
        }
        if self.remaining == 0 {
            self.remaining = self.queue.len();
            self.made_progress = false;
        }
        self.remaining -= 1;
        if let Some(remaining) = &mut self.forced_remaining {
            *remaining -= 1;
        }
        let step = self.visit_next()?;
        if matches!(step, Step::Progress) && self.mode == Mode::Follow && self.remaining == 0 && !self.made_progress && self.forced_remaining.unwrap_or(0) == 0
        {
            Ok(None)
        } else {
            Ok(Some(step))
        }
    }

    fn visit_next(&mut self) -> Result<Step, ReadError> {
        let run = self.queue.pop_front().expect("nonempty queue");
        let Member::Healthy(cursor) = self.members.get_mut(&run).expect("queued member") else {
            return Ok(Step::Progress);
        };
        if cursor.parked && self.pin.coverage(run).through_seq <= cursor.offered {
            self.queue.push_back(run);
            return Ok(Step::Progress);
        }

        #[cfg(feature = "diagnostics")]
        {
            self.metrics.visits += 1;
        }
        let visit = self.rt.block_on(cursor.visit(&self.source, &mut self.pin, run, self.mode, &self.buffers))?;
        match visit {
            Visit::Failed(class) => {
                self.quarantine(run, class)?;
                self.made_progress = true;
                Ok(Step::RunFailed(self.failures.pop_front().expect("newly quarantined")))
            }
            Visit::Finished => {
                self.members.insert(run, Member::Inactive);
                Ok(Step::Progress)
            }
            Visit::Idle => {
                cursor.parked = true;
                self.queue.push_back(run);
                Ok(Step::Progress)
            }
            Visit::Progress => {
                cursor.parked = false;
                self.queue.push_back(run);
                self.made_progress = true;
                Ok(Step::Progress)
            }
            Visit::Page(rows) => {
                cursor.parked = false;
                self.queue.push_back(run);
                #[cfg(feature = "diagnostics")]
                {
                    self.metrics.pages += 1;
                    self.metrics.max_offered_capacity = self.metrics.max_offered_capacity.max(rows.capacity() as u64);
                }
                self.made_progress = true;
                Ok(Step::Rows(rows))
            }
        }
    }

    fn idle(&mut self, now: Instant) -> Step {
        // A quiet visit can also run past the advisory tick. Do not let an
        // expired hint deadline erase the empty generation's idle respite.
        if now >= self.probe_due {
            self.probe_due = now + POLL;
        }
        Step::Idle(
            POLL.min(self.full_due.saturating_duration_since(now))
                .min(self.probe_due.saturating_duration_since(now)),
        )
    }

    fn poll(&mut self, now: Instant) -> Result<(), ReadError> {
        let mut changed = false;
        if now >= self.probe_due {
            self.probe_due = now + POLL;
            let sample = self.source.probe_changes(None).map_err(namespace)?;
            changed = self.global_probe.replace(sample) != Some(sample) || self.pin.probe_change().map_err(|_| ReadError::Archive)?;

            // A separate rotating probe position prevents a hot run from
            // monopolizing ticks. A run-level probe error requests its real
            // validated visit; the hint is never authoritative.
            let next = self
                .probe_after
                .and_then(|run| self.members.range((Excluded(run), Unbounded)).next())
                .or_else(|| self.members.first_key_value());
            if let Some((&run, _)) = next {
                self.probe_after = Some(run);
                if let Some(Member::Healthy(cursor)) = self.members.get_mut(&run) {
                    match self.source.probe_changes(Some(run)) {
                        Ok(sample) if cursor.probe.replace(sample) == Some(sample) => (),
                        _ => {
                            self.made_progress |= cursor.parked;
                            cursor.parked = false;
                        }
                    }
                }
            }
        }
        let full = self.forced_remaining.is_none() && now >= self.full_due;
        if full || changed {
            if full {
                self.full_due = now + FULL_INTERVAL;
                #[cfg(feature = "diagnostics")]
                {
                    self.metrics.full_checks += 1;
                }
                for member in self.members.values_mut() {
                    if let Member::Healthy(cursor) = member {
                        cursor.parked = false;
                    }
                }
            }
            let fresh = self.rt.block_on(self.pin.refresh()).map_err(|_| ReadError::Archive)?;
            // A ready receipt may be for a run already visited in this
            // sweep. Preserve rotation, but don't sleep before its turn.
            self.made_progress |= fresh.version() != self.pin.version();
            self.pin = fresh;
            let discovery = self.rt.block_on(self.source.discover_runs()).map_err(namespace)?;
            self.admit_discovery(discovery)?;
            if full {
                self.forced_remaining = Some(self.queue.len());
            }
        }
        Ok(())
    }

    fn admit_discovery(&mut self, discovery: RunDiscovery) -> Result<(), ReadError> {
        for issue in discovery.issues {
            self.quarantine(issue.run, registration_issue(&issue.error))?;
        }
        let mut regressed = Vec::new();
        for (&run, member) in &self.members {
            if let Member::Healthy(cursor) = member
                && cursor.registered
                && discovery.runs.binary_search(&run).is_err()
            {
                match self.rt.block_on(self.source.run_registration(run)) {
                    Ok(RunRegistration::Registered) => (),
                    Ok(_) => regressed.push((run, RunFailureClass::RegistrationRegressed)),
                    Err(e) => {
                        self.source.check_read_namespace().map_err(namespace)?;
                        regressed.push((run, registration_issue(&e)));
                    }
                }
            }
        }
        for (run, class) in regressed {
            self.quarantine(run, class)?;
        }
        for run in discovery.runs {
            if let Some(Member::Healthy(cursor)) = self.members.get_mut(&run) {
                if !cursor.registered {
                    cursor.registered = true;
                    self.made_progress |= cursor.parked;
                    cursor.parked = false;
                }
            } else if !self.members.contains_key(&run) {
                self.admit(run, Cursor::new(0, None, true))?;
            }
        }
        // Walk metadata only. Copy just new IDs, since admitting mutably
        // borrows the scheduler. A run in a growing pin is admitted once.
        let room = MAX_MEMBERS - self.members.len();
        let cold: Vec<_> = self.pin.runs().filter(|run| !self.members.contains_key(run)).take(room + 1).collect();
        if cold.len() > room {
            return Err(ReadError::MemberLimit);
        }
        for run in cold {
            if discovery.incomplete.binary_search(&run).is_ok() {
                self.quarantine(run, RunFailureClass::RunUnavailable)?;
            } else {
                self.admit(run, Cursor::new(0, None, false))?;
            }
        }
        Ok(())
    }

    fn admit(&mut self, run: CaptureId, cursor: Cursor) -> Result<(), ReadError> {
        if self.members.len() >= MAX_MEMBERS {
            return Err(ReadError::MemberLimit);
        }
        self.members.insert(run, Member::Healthy(Box::new(cursor)));
        self.queue.push_back(run);
        // New work appended during a quiet sweep can already be ready. Do
        // not sleep at the end of the old sweep before visiting it.
        self.made_progress = true;
        Ok(())
    }

    fn quarantine(&mut self, run: CaptureId, class: RunFailureClass) -> Result<(), ReadError> {
        let full = self.members.len() == MAX_MEMBERS;
        match self.members.get_mut(&run) {
            Some(Member::Inactive) => return Ok(()),
            Some(member) => *member = Member::Inactive,
            None if full => return Err(ReadError::MemberLimit),
            None => {
                self.members.insert(run, Member::Inactive);
            }
        }
        self.partial = true;
        self.failures.push_back(RunFailure { run, class });
        Ok(())
    }

    #[cfg(feature = "diagnostics")]
    pub fn metrics(&self) -> ReaderMetrics {
        let native = self.source.read_metrics();
        ReaderMetrics {
            registration_checks: native.registration_checks,
            discoveries: native.discoveries,
            inventories: native.inventories,
            extent_samples: native.extent_samples,
            hot_attempts: native.hot_attempts,
            hot_entries: native.hot_entries,
            cold_reads: native.cold_reads,
            archive_body_reads: native.archive_body_reads,
            strict_opens: native.strict_opens,
            archive_refreshes: native.archive_refreshes,
            max_entry_buffers: self.buffers.peak(),
            ..self.metrics
        }
    }
}

fn add_candidate(candidates: &mut BTreeMap<CaptureId, Candidate>, run: CaptureId) -> Result<&mut Candidate, ReadError> {
    let full = candidates.len() == MAX_MEMBERS;
    match candidates.entry(run) {
        Entry::Occupied(e) => Ok(e.into_mut()),
        Entry::Vacant(_) if full => Err(ReadError::MemberLimit),
        Entry::Vacant(e) => Ok(e.insert(Candidate::default())),
    }
}

fn namespace(error: NativeError) -> ReadError {
    if matches!(error, NativeError::SampleLimit) {
        ReadError::SampleLimit
    } else {
        ReadError::Namespace
    }
}

fn registration_issue(error: &NativeError) -> RunFailureClass {
    if matches!(error, NativeError::SampleLimit) {
        RunFailureClass::SampleLimit
    } else {
        RunFailureClass::RegistrationInvalid
    }
}
