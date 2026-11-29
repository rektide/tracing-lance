//! Blocking, read-only replay and follow of a local tracing-lance generation.
//! Keep acceptance checkpoints in the consumer, not in this reader.

mod archive;
#[cfg(feature = "diagnostics")]
mod diagnostic;
#[cfg(test)]
mod tests;
mod token;

use crate::archive::{Archive, View};
use std::path::Path;
use tracing_lance_history::{Error as HistoryError, GateRead, Point, Root, Seal, decode_rows};
use uuid::Uuid;

pub use token::Token;
pub use tracing_lance_history::TraceRow;

/// Exact `tracing` target for caller-side operation events (feature `diagnostics`).
/// Select events only, and send them to a sink independent of capture.
pub const DIAGNOSTIC_TARGET: &str = "tracing_lance::diagnostic";

/// Safe classifications only. Display gives a short code, without a path,
/// original argument, token, payload, or backend error chain.
#[derive(thiserror::Error, Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadError {
    #[error("invalid_root")]
    InvalidRoot,
    #[error("invalid_token")]
    InvalidToken,
    #[error("invalid_runtime")]
    InvalidRuntime,
    #[error("source_missing")]
    SourceMissing,
    #[error("wrong_generation")]
    WrongGeneration,
    #[error("root_binding")]
    RootBinding,
    #[error("ahead_of_tip")]
    AheadOfTip,
    #[error("invalid_history")]
    InconsistentHistory,
    #[error("invalid_archive")]
    InvalidArchive,
    #[error("invalid_wal")]
    InvalidWal,
    #[error("source_io")]
    SourceIo,
    #[error("source_busy")]
    SourceBusy,
}

impl From<HistoryError> for ReadError {
    fn from(error: HistoryError) -> Self {
        match error {
            HistoryError::InvalidRoot => Self::InvalidRoot,
            HistoryError::Missing => Self::SourceMissing,
            HistoryError::Generation => Self::WrongGeneration,
            HistoryError::Binding => Self::RootBinding,
            HistoryError::Io => Self::SourceIo,
            HistoryError::History | HistoryError::Gap(_) => Self::InconsistentHistory,
            HistoryError::Archive => Self::InvalidArchive,
            HistoryError::Wal(_) => Self::InvalidWal,
        }
    }
}
type Result<T> = std::result::Result<T, ReadError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    Beginning,
    After(Token),
    /// Include the first ordinal with this captured epoch time or later;
    /// then include every later ordinal regardless of its time.
    SinceUs(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Follow,
    /// Stop at the sealed tip validated on open.
    Once,
}

/// Optional observation policies for [`Reader::open_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderOptions {
    check_archive_predecessors: bool,
    reobserve_newer_head: bool,
}

impl Default for ReaderOptions {
    fn default() -> Self {
        Self {
            check_archive_predecessors: false,
            reobserve_newer_head: true,
        }
    }
}

impl ReaderOptions {
    /// Check the predecessor of each distinct non-genesis archive endpoint
    /// (latest and floor) on open and refresh. Off by default. This may read
    /// additional commit metadata, but does not audit skipped history or rows.
    #[must_use]
    pub fn check_archive_predecessors(mut self, enabled: bool) -> Self {
        self.check_archive_predecessors = enabled;
        self
    }

    /// In Follow, return [`Step::Progress`] rather than [`Step::AtTip`] when
    /// a refresh confirms the drained cut but sees a newer head under the
    /// gate. On by default. This never extends the cut and has no effect in Once.
    #[must_use]
    pub fn reobserve_newer_head(mut self, enabled: bool) -> Self {
        self.reobserve_newer_head = enabled;
        self
    }
}

pub struct Record {
    pub segment: u64,
    pub row: TraceRow,
    address: Token,
}
impl Record {
    pub fn token(&self) -> Token {
        self.address
    }
    pub fn ordinal(&self) -> u64 {
        self.address.ordinal()
    }
    pub fn generation(&self) -> Uuid {
        self.address.generation()
    }
}

pub enum Step {
    /// A nonempty owned page of up to 64 records. The in-memory scan position
    /// has advanced over it; this does not acknowledge downstream acceptance.
    Rows(Vec<Record>),
    /// Poll again without waiting: made progress without returning records,
    /// or observed a newer head that still needs validation.
    Progress,
    /// Follow is at a validated tip (last sealed ordinal), not EOF. By default
    /// the refresh did not observe a newer head; see [`ReaderOptions::reobserve_newer_head`].
    AtTip(u64),
    /// Once has reached the frozen opening cut (last sealed ordinal).
    Done(u64),
    /// Gate contention or retirement racing this attempt. Wait, then poll again.
    Contended,
}

/// One ordinal cursor over verified cold and sealed hot capture history.
/// Open, poll, probe and drop on a blocking thread outside a Tokio runtime.
pub struct Reader {
    root: Root,
    archive: Archive,
    options: ReaderOptions,
    window: Option<Window>,
    seen_floor: Point,
    seen_head: Point,
    seen_table: Option<Seal>,
    endpoint: Option<Seal>,
    boundary: Option<Point>,
    walk: Option<Point>,
    examined: u64,
    seeking: Option<u64>,
    once: Option<u64>,
    failed: Option<ReadError>,
    can_probe_idle: bool,
}

struct Window {
    view: View,
    head: Point,
}

fn outside_runtime() -> Result<()> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(ReadError::InvalidRuntime);
    }
    Ok(())
}

/// The order of two supplied points may depend on which version was sampled
/// first; either way the coordinates must admit both points on one chain.
fn compatible(a: Point, b: Point) -> Result<()> {
    if a.seq <= b.seq {
        a.through(b)?
    } else {
        b.through(a)?
    }
    Ok(())
}

impl Reader {
    /// The canonical absolute root and expected generation are independently
    /// supplied, even for `Start::After`. Opening never initializes a source.
    /// Uses default options. On `SourceBusy`, wait briefly and retry the open.
    pub fn open(path: &Path, expected_generation: Uuid, start: Start, mode: Mode) -> Result<Self> {
        Self::open_with_options(path, expected_generation, start, mode, ReaderOptions::default())
    }

    /// Like [`Reader::open`], with explicit observation options.
    pub fn open_with_options(path: &Path, expected_generation: Uuid, start: Start, mode: Mode, options: ReaderOptions) -> Result<Self> {
        let result = Self::open_inner(path, expected_generation, start, mode, options);
        #[cfg(feature = "diagnostics")]
        diagnostic::open(&result, start, mode);
        result
    }

    fn open_inner(path: &Path, expected_generation: Uuid, start: Start, mode: Mode, options: ReaderOptions) -> Result<Self> {
        outside_runtime()?;
        let (examined, seeking) = match start {
            Start::Beginning => (0, None),
            Start::SinceUs(t) => (0, Some(t)),
            Start::After(token) => {
                if token.generation() != expected_generation {
                    return Err(ReadError::WrongGeneration);
                }
                (token.ordinal(), None)
            }
        };
        let root = Root::open(path, expected_generation)?;
        let archive = Archive::new(&root)?;
        let mut this = Self {
            root,
            archive,
            options,
            window: None,
            seen_floor: Point::ZERO,
            seen_head: Point::ZERO,
            seen_table: None,
            endpoint: None,
            boundary: None,
            walk: None,
            examined,
            seeking,
            once: None,
            failed: None,
            can_probe_idle: false,
        };
        if !this.refresh(true)? {
            return Err(ReadError::SourceBusy);
        }
        let cut = this.window.as_ref().unwrap().head.end;
        if examined > cut {
            return Err(ReadError::AheadOfTip);
        }
        if mode == Mode::Once {
            this.once = Some(cut);
        }
        Ok(this)
    }

    fn refresh(&mut self, opening: bool) -> Result<bool> {
        // Only the writer's proved retirement floor moves the cold/hot cut.
        // F → L → H is ordered even though these files are not read atomically.
        self.root.recheck()?;
        let floor = self.root.floor()?.point;
        self.seen_floor.through(floor)?;
        let view = self.archive.observe(floor, opening, self.options.check_archive_predecessors)?;
        for previous in view.predecessors.into_iter().flatten() {
            let anchors = [
                Some(floor),
                Some(self.seen_floor),
                Some(self.seen_head),
                self.seen_table.map(Seal::point),
                self.boundary,
            ];
            for anchor in anchors.into_iter().flatten() {
                compatible(previous, anchor).map_err(|_| ReadError::InvalidArchive)?;
            }
        }
        self.seen_floor = floor;
        if let Some(s) = self.seen_table {
            s.point().through(view.latest.point())?;
            if s.seq == view.latest.seq && s != view.latest {
                return Err(ReadError::InvalidArchive);
            }
        }
        self.seen_table = Some(view.latest);
        let head = self.root.head()?.tip;
        view.latest.point().through(head)?;
        self.seen_head.through(head)?;
        self.seen_head = head;
        if let Some(prior) = self.boundary {
            compatible(prior, floor)?;
            prior.through(head)?;
        }
        if head.seq > floor.seq {
            #[cfg(test)]
            tests::before_refresh_gate();
            match self.root.try_hot(head.seq, None)? {
                GateRead::Contended => return Ok(false),
                GateRead::Observed { floor: f, head: h, seal, .. } => {
                    self.observe_gate(f, h)?;
                    if let Some(s) = seal {
                        if s.point() != head {
                            return Err(ReadError::InconsistentHistory);
                        }
                        Self::check_seal(&view, head, s)?;
                        self.remember_endpoint(s)?;
                    } else if head.seq <= view.latest.seq {
                        self.archive.visible_point(&view, head)?;
                    } else {
                        // Retired between sampling L and taking the shared
                        // gate. Try a fresh ordered sample on the next call.
                        return Ok(false);
                    }
                }
            }
        }
        self.root.recheck()?;
        self.archive.recheck()?;
        self.window = Some(Window { view, head });
        Ok(true)
    }

    fn remember_endpoint(&mut self, s: Seal) -> Result<()> {
        if self.endpoint.is_some_and(|old| old.seq == s.seq && old != s) {
            return Err(ReadError::InconsistentHistory);
        }
        self.endpoint = Some(s);
        Ok(())
    }

    fn check_seal(view: &View, head: Point, seal: Seal) -> Result<()> {
        let previous = seal.predecessor()?;
        view.floor.through(previous)?;
        seal.point().through(head)?;
        compatible(view.latest.point(), previous)?;
        compatible(view.latest.point(), seal.point())?;
        if seal.seq == view.latest.seq && seal != view.latest {
            return Err(ReadError::InvalidArchive);
        }
        Ok(())
    }

    fn observe_gate(&mut self, floor: Point, head: Point) -> Result<()> {
        self.seen_floor.through(floor)?;
        self.seen_head.through(head)?;
        compatible(self.seen_table.unwrap().point(), floor)?;
        self.seen_floor = floor;
        self.seen_head = head;
        Ok(())
    }

    /// Advise a Follow waiter whether to call [`Self::poll`] now. Only after
    /// a full [`Step::AtTip`] can this return `false`: the sampled retirement
    /// floor and sealed tip points still match the validated window. This is
    /// not an idle step or a check of the archive's contents, and publication
    /// may race the sample. Keep an independent deadline for full polls.
    ///
    /// `true` stays latched until `poll` is called. The probe does not advance
    /// the cursor, validate a new window, or acquire the read gate. A source
    /// error stops this handle. With `diagnostics`, the first latched failure
    /// can invoke tracing subscriber callbacks synchronously before return.
    pub fn needs_poll(&mut self) -> Result<bool> {
        outside_runtime()?;
        if let Some(error) = self.failed {
            return Err(error);
        }
        if !self.can_probe_idle {
            return Ok(true);
        }
        match self.probe_idle() {
            Ok(false) => Ok(false),
            Ok(true) => {
                self.can_probe_idle = false;
                Ok(true)
            }
            Err(error) => {
                self.failed = Some(error);
                #[cfg(feature = "diagnostics")]
                diagnostic::failed("probe", error);
                Err(error)
            }
        }
    }

    fn probe_idle(&self) -> Result<bool> {
        let Some(window) = &self.window else {
            return Ok(true);
        };
        self.root.recheck()?;
        self.archive.recheck()?;
        let floor = self.root.floor()?.point;
        let head = self.root.head()?.tip;
        floor.through(head)?;
        self.seen_floor.through(floor)?;
        self.seen_head.through(head)?;
        // Gate observations can be newer than the cut actually validated.
        // Neither those observations nor these samples authorize a read.
        Ok(floor != window.view.floor || head != window.head || self.seen_floor != window.view.floor || self.seen_head != window.head)
    }

    /// Do bounded read work without deliberately waiting or calling a row sink.
    /// A source error stops this handle; previously returned pages remain valid.
    /// With `diagnostics`, the first latched failure can invoke tracing
    /// subscriber callbacks synchronously, after any read gate is released.
    /// OS and dataset metadata/I/O costs are not bounded by the page size.
    pub fn poll(&mut self) -> Result<Step> {
        outside_runtime()?;
        if let Some(error) = self.failed {
            return Err(error);
        }
        self.can_probe_idle = false;
        let step = self.poll_inner();
        self.can_probe_idle = self.once.is_none() && matches!(step, Ok(Step::AtTip(_)));
        if let Err(error) = step {
            self.failed = Some(error);
            #[cfg(feature = "diagnostics")]
            diagnostic::failed("poll", error);
        }
        step
    }

    fn poll_inner(&mut self) -> Result<Step> {
        if self.once == Some(self.examined) {
            return Ok(Step::Done(self.examined));
        }
        self.root.recheck()?;
        self.archive.recheck()?;
        if self.window.as_ref().is_none_or(|w| w.head.end == self.examined) {
            // Refresh does at most one gate observation for its endpoint.
            if !self.refresh(false)? {
                return Ok(Step::Contended);
            }
            let validated = self.window.as_ref().unwrap().head;
            // This hint can bypass an idle wait, but only a validated window
            // (or the frozen Once cut) can bound reads.
            let retry = self.options.reobserve_newer_head && validated != self.seen_head;
            return Ok(if validated.end == self.examined && !retry {
                Step::AtTip(self.examined)
            } else {
                Step::Progress
            });
        }
        let first = self.examined.checked_add(1).ok_or(ReadError::InconsistentHistory)?;
        let w = self.window.as_ref().unwrap();
        let cut = self.once.unwrap_or(w.head.end);
        if first <= w.view.floor.end {
            let (seal, rows) = self.archive.cold_page(&w.view, first, cut, self.boundary)?;
            return self.accept(seal, first, rows);
        }

        let mut prior = w.view.floor;
        if let Some(hint) = self.walk.or(self.boundary) {
            compatible(prior, hint)?;
            if hint.seq > prior.seq {
                prior = hint;
            }
        }
        let seq = prior.seq.checked_add(1).ok_or(ReadError::InconsistentHistory)?;
        let GateRead::Observed { floor, head, seal, payloads } = self.root.try_hot(seq, Some(first))? else {
            return Ok(Step::Contended);
        };
        self.observe_gate(floor, head)?;
        let Some(s) = seal else {
            // Re-plan the same next ordinal against a newly proven floor.
            self.window = None;
            return Ok(Step::Contended);
        };
        let w = self.window.as_ref().unwrap();
        Self::check_seal(&w.view, w.head, s)?;
        if s.predecessor()? != prior || first <= s.previous || self.endpoint.is_some_and(|e| e.seq == s.seq && e != s) {
            return Err(ReadError::InconsistentHistory);
        }
        if first > s.end {
            self.walk = Some(s.point());
            return Ok(Step::Progress);
        }
        let rows = decode_rows(&payloads.ok_or(ReadError::InvalidWal)?).map_err(|_| ReadError::InvalidWal)?;
        // The copy is owned and the gate is already closed. A concurrent
        // retire cannot invalidate it or be held up by the table take or sink.
        if s.seq <= w.view.latest.seq {
            self.archive.compare_overlap(&w.view, s, &rows)?;
        }
        let skip = (first - 1 - s.previous) as usize;
        let count = (s.end.min(cut) - (first - 1)) as usize;
        self.accept(s, first, rows.into_iter().skip(skip).take(count).collect())
    }

    fn accept(&mut self, seal: Seal, first: u64, rows: Vec<TraceRow>) -> Result<Step> {
        let cut = self.once.unwrap_or(self.window.as_ref().unwrap().head.end);
        let end = seal.end.min(cut);
        if Some(rows.len() as u64) != end.checked_sub(first - 1).filter(|&n| n != 0) {
            return Err(ReadError::InconsistentHistory);
        }
        let mut records = Vec::new();
        for (i, row) in rows.into_iter().enumerate() {
            if self.seeking.is_some_and(|since| row.captured_us < since) {
                continue;
            }
            self.seeking = None;
            records.push(Record {
                segment: seal.seq,
                row,
                address: Token::new(seal.generation, first + i as u64)?,
            });
        }
        self.examined = end;
        self.boundary = Some(seal.point());
        self.walk = None;
        Ok(if records.is_empty() { Step::Progress } else { Step::Rows(records) })
    }
}
