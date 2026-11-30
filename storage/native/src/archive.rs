//! Native Lance archive receipts and local maintenance.
mod stages;
#[cfg(test)]
mod tests;
mod view;

pub use view::ArchiveView;

use crate::{
    CaptureId, Error, HotEntry, HotRead, Result, RunRegistration, Source, SourceId, integrity, invalid,
    source::{DirStamp, RunProbe, local_runtime, sync_dir, try_exclusive},
    wal::{EPOCH, MAX_ENTRY_ROWS, Rows, inventory, read_wal, same_object, wal_dir, wal_dir_present, wal_object},
    wire::{digest_rows, row_bytes},
};
use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::Schema;
use lance::dataset::{Dataset, WriteParams};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{self, File, OpenOptions},
    num::NonZeroU64,
    os::unix::fs::OpenOptionsExt,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::{Handle, Runtime};
use view::Commit;

pub const RECEIPT_KEY: &str = "tracing-lance/native-range/1";
const MAX_RECEIPT_BYTES: usize = 16_384;
const RETRY_BACKOFF: Duration = Duration::from_millis(100);
const IDLE_POLL: Duration = Duration::from_millis(10);
const AUTHORITATIVE_POLL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveCoverage {
    pub through_seq: u64,
    pub through_entry: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivePosition {
    pub entry: u64,
    pub epoch: u64,
    pub row_count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveReceipt {
    pub source_id: SourceId,
    pub run: CaptureId,
    pub previous: ArchiveCoverage,
    /// The single data object written by the v2 producer protocol.
    pub positions: Vec<ArchivePosition>,
    pub through: ArchiveCoverage,
    pub row_count: u64,
    pub archived_us: u64,
    pub digest: String,
}

impl ArchiveReceipt {
    fn parse(encoded: &str) -> Result<Self> {
        if encoded.len() > MAX_RECEIPT_BYTES {
            return Err(integrity("oversized archive receipt"));
        }
        serde_json::from_str(encoded).map_err(|_| integrity("invalid archive receipt encoding"))
    }

    fn validate(&self, source: SourceId, previous: ArchiveCoverage) -> Result<()> {
        if self.source_id != source
            || self.run.0.get_version_num() != 4
            || self.previous != previous
            || !(1..=MAX_ENTRY_ROWS).contains(&self.row_count)
            || self.through.through_seq.checked_sub(previous.through_seq) != Some(self.row_count)
            || self.positions.len() != 1
            || self.archived_us == 0
            || self.digest.len() != 64
            || !self.digest.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(integrity("invalid archive receipt range or binding"));
        }
        let position = self.positions[0];
        if previous.through_entry.checked_add(1) != Some(position.entry)
            || position.epoch != EPOCH
            || position.row_count != self.row_count
            || position.entry != self.through.through_entry
        {
            return Err(integrity("invalid physical extent in archive receipt"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ArchivePolicy {
    /// Maximum run visits for new archive work. One data-bearing commit per visit.
    pub max_entries_per_step: usize,
    /// Independent budget for receipt visits, each removing at most one object.
    /// Zero disables physical reclamation.
    pub max_retirements_per_step: usize,
    /// Separate quiesced stage cleanup budget (run visits, at most one unlink each).
    /// Zero disables stage cleanup, independently of canonical retirement.
    pub max_stage_visits_per_step: usize,
    /// Wall UTC since the receipt was committed, not since observation time.
    pub min_retention: Duration,
}

impl Default for ArchivePolicy {
    fn default() -> Self {
        Self {
            max_entries_per_step: 16,
            max_retirements_per_step: 16,
            max_stage_visits_per_step: 16,
            min_retention: Duration::from_secs(60),
        }
    }
}

#[derive(Debug)]
pub struct ArchiveShardError {
    pub run: CaptureId,
    pub error: Error,
}

#[derive(Debug, Default)]
pub struct ArchiveProgress {
    pub version: u64,
    pub archived_entries: usize,
    pub archived_rows: u64,
    pub retired_entries: usize,
    pub removed_stages: usize,
    pub shard_errors: Vec<ArchiveShardError>,
}

/// The sole archive mutator for a provisioned source; does not exclude producers.
pub struct ArchiveOwner {
    state: OwnerState,
    runtime: Runtime,
    // Drop after the runtime has settled.
    _lock: File,
}

struct OwnerState {
    source: Source,
    view: ArchiveView,
    policy: ArchivePolicy,
    archive_queue: VecDeque<CaptureId>,
    known: BTreeSet<CaptureId>,
    membership: Option<DirStamp>,
    next_discovery: Instant,
    next_audit: Instant,
    retirement_queue: VecDeque<CaptureId>,
    retirement_cursor: BTreeMap<CaptureId, usize>,
    idle_until: BTreeMap<CaptureId, (Instant, RunProbe)>,
    retry_after: BTreeMap<CaptureId, Instant>,
    stages: stages::Sweep,
    pending: Option<PendingAppend>,
    #[cfg(test)]
    cut: Option<ArchiveCut>,
}

struct Prepared {
    receipt: ArchiveReceipt,
    rows: Rows,
    batches: Vec<RecordBatch>,
}

struct PendingAppend {
    read_version: u64,
    receipt: ArchiveReceipt,
    rows: Rows,
    acknowledged: bool,
}

impl ArchiveOwner {
    pub fn open(source: &Source, policy: ArchivePolicy) -> Result<Self> {
        if policy.max_entries_per_step == 0 {
            return Err(invalid("archive entry budget must be positive"));
        }
        let runtime = local_runtime()?;
        let lock = source.maintenance_lock()?;
        let view = runtime.block_on(ArchiveView::open(source))?;
        let retirement_queue = view.runs().collect();
        let retirement_cursor = view.runs().map(|run| (run, 0)).collect();
        Ok(Self {
            state: OwnerState {
                source: source.clone(),
                view,
                policy,
                archive_queue: VecDeque::new(),
                known: BTreeSet::new(),
                membership: None,
                next_discovery: Instant::now(),
                next_audit: Instant::now() + AUTHORITATIVE_POLL,
                retirement_queue,
                retirement_cursor,
                idle_until: BTreeMap::new(),
                retry_after: BTreeMap::new(),
                stages: stages::Sweep::default(),
                pending: None,
                #[cfg(test)]
                cut: None,
            },
            runtime,
            _lock: lock,
        })
    }

    pub fn step(&mut self) -> Result<ArchiveProgress> {
        if Handle::try_current().is_ok() {
            return Err(invalid("archive step inside Tokio runtime"));
        }
        self.runtime.block_on(self.state.step())
    }

    pub fn view(&self) -> &ArchiveView {
        &self.state.view
    }
}

impl OwnerState {
    async fn step(&mut self) -> Result<ArchiveProgress> {
        let mut progress = ArchiveProgress::default();
        if self.pending.is_some() || Instant::now() >= self.next_audit || self.view.probe_change()? {
            let fresh = self.view.refresh().await?;
            if self.pending.is_none() && fresh.version() != self.view.version() {
                return Err(integrity("base changed under archive ownership"));
            }
            self.view = fresh;
            self.next_audit = Instant::now() + AUTHORITATIVE_POLL;
        }
        if let Some(count) = self.resolve_pending().await? {
            progress.record_commit(count)?;
        }

        // Validate reservations when visiting each shard, so an isolated bad
        // reservation is reported without blocking unrelated runs.
        let membership = self.source.membership_stamp()?;
        if membership != self.membership || Instant::now() >= self.next_discovery {
            for run in self.source.native_run_ids()? {
                if self.known.insert(run) {
                    self.archive_queue.push_back(run);
                    self.stages.add(run);
                }
            }
            self.membership = membership;
            self.next_discovery = Instant::now() + AUTHORITATIVE_POLL;
        }
        for _ in 0..self.policy.max_entries_per_step.min(self.archive_queue.len()) {
            let run = rotate(&mut self.archive_queue);
            if self.backing_off(run) {
                continue;
            }
            let probe = match self.source.run_probe(run, membership) {
                Ok(probe) => probe,
                Err(error) => {
                    self.backoff(run, error, &mut progress);
                    continue;
                }
            };
            if self.idle_until.get(&run).is_some_and(|(t, old)| Instant::now() < *t && probe == *old) {
                continue;
            }
            self.idle_until.remove(&run);
            let prepared = match self.prepare(run).await {
                Ok(Some(prepared)) => prepared,
                Ok(None) => {
                    self.idle_until.insert(run, (Instant::now() + AUTHORITATIVE_POLL, probe));
                    continue;
                }
                Err(error) => {
                    self.backoff(run, error, &mut progress);
                    continue;
                }
            };
            if self.view.probe_change()? {
                let fresh = self.view.refresh().await?;
                if fresh.version() != self.view.version() {
                    return Err(integrity("base changed under archive ownership"));
                }
                self.view = fresh;
            }
            match self.append(prepared).await? {
                Ok(count) => progress.record_commit(count)?,
                Err(error) => self.backoff(run, error, &mut progress),
            }
        }
        for reply in self.stages.step(&self.source, &self.view, self.policy.max_stage_visits_per_step).await {
            match reply {
                Ok(()) => progress.removed_stages += 1,
                Err(issue) => progress.shard_errors.push(issue),
            }
        }
        for _ in 0..self.policy.max_retirements_per_step.min(self.retirement_queue.len()) {
            let run = rotate(&mut self.retirement_queue);
            if self.backing_off(run) {
                continue;
            }
            let index = self.retirement_cursor[&run];
            let Some(commit) = self.view.commits(run).get(index).cloned() else {
                continue;
            };
            match self.retire(index, &commit).await? {
                Ok(Retirement::Absent) => {
                    self.retirement_cursor.insert(run, index + 1);
                }
                Ok(Retirement::Deleted) => {
                    self.retirement_cursor.insert(run, index + 1);
                    progress.retired_entries += 1;
                }
                Ok(Retirement::Deferred) => (),
                Err(error) => self.backoff(run, error, &mut progress),
            }
        }
        progress.version = self.view.version();
        Ok(progress)
    }

    fn backing_off(&mut self, run: CaptureId) -> bool {
        if self.retry_after.get(&run).is_some_and(|t| Instant::now() < *t) {
            return true;
        }
        self.retry_after.remove(&run);
        false
    }

    fn backoff(&mut self, run: CaptureId, error: Error, progress: &mut ArchiveProgress) {
        self.retry_after.insert(run, Instant::now() + RETRY_BACKOFF);
        progress.shard_errors.push(ArchiveShardError { run, error });
    }

    async fn prepare(&self, run: CaptureId) -> Result<Option<Prepared>> {
        let previous = self.view.coverage(run);
        let Some(next) = previous.through_entry.checked_add(1).and_then(NonZeroU64::new) else {
            return Ok(None);
        };
        let wal = match self.source.read_hot(run, next, previous.through_seq).await? {
            HotRead::Entry(wal) => wal,
            HotRead::Unregistered(_) | HotRead::IdleTip => return Ok(None),
            // Owner holds the maintenance lock; nothing can retire into a
            // newer pin between its archive read and this second open.
            HotRead::SuccessorEvidence { .. } => return Err(integrity(format!("uncovered WAL hole at entry {next}"))),
        };
        let position = wal.position();
        let row_count = position.row_count;
        let receipt = ArchiveReceipt {
            source_id: self.source.id(),
            run,
            previous,
            positions: vec![position],
            through: ArchiveCoverage {
                through_seq: previous.through_seq + row_count,
                through_entry: next.get(),
            },
            row_count,
            archived_us: utc_us()?,
            digest: digest_rows(wal.rows()),
        };
        receipt.validate(self.source.id(), previous)?;
        let (rows, batches) = wal.into_parts();
        Ok(Some(Prepared { receipt, rows, batches }))
    }

    async fn append(&mut self, prepared: Prepared) -> Result<Result<u64>> {
        let Prepared { receipt, rows, batches } = prepared;
        let encoded = serde_json::to_string(&receipt).map_err(|_| integrity("cannot encode archive receipt"))?;
        let mut base = self.view.dataset.clone();
        let stream = RecordBatchIterator::new(batches.into_iter().map(Ok), std::sync::Arc::new(Schema::from(base.schema())));
        let params = WriteParams {
            skip_auto_cleanup: true,
            ..Default::default()
        }
        .with_transaction_properties(HashMap::from([(RECEIPT_KEY.into(), encoded)]));
        self.pending = Some(PendingAppend {
            read_version: self.view.version(),
            receipt,
            rows,
            acknowledged: false,
        });
        // Await the single writer call to settlement. Its reply is not authority.
        let reply = base.append(stream, Some(params)).await;
        #[cfg(test)]
        self.cut_at(ArchiveCut::AfterAppend)?;
        if let Some(pending) = &mut self.pending {
            pending.acknowledged = reply.is_ok();
        }
        self.view = self.view.refresh().await?;
        self.next_audit = Instant::now() + AUTHORITATIVE_POLL;
        match self.resolve_pending().await? {
            Some(count) => Ok(Ok(count)),
            None => Ok(Err(reply.err().ok_or_else(|| integrity("append reply without a verified commit"))?.into())),
        }
    }

    async fn resolve_pending(&mut self) -> Result<Option<u64>> {
        let Some(pending) = &self.pending else {
            return Ok(None);
        };
        if self.view.version() == pending.read_version && !pending.acknowledged {
            self.pending = None;
            return Ok(None);
        }
        let expected_version = pending.read_version.checked_add(1).ok_or_else(|| integrity("archive version overflow"))?;
        let commit = self
            .view
            .commits(pending.receipt.run)
            .last()
            .filter(|c| self.view.version() == expected_version && c.version == expected_version && c.receipt == pending.receipt)
            .ok_or_else(|| integrity("ambiguous append has no matching immediate commit"))?;
        let (_, actual) = self.view.reverify(commit).await?;
        if !equal_rows(&actual, &pending.rows) {
            return Err(integrity("archive append changed its submitted rows"));
        }
        let count = pending.receipt.row_count;
        let run = pending.receipt.run;
        self.pending = None;
        if let std::collections::btree_map::Entry::Vacant(e) = self.retirement_cursor.entry(run) {
            e.insert(0);
            self.retirement_queue.push_back(run);
        }
        Ok(Some(count))
    }

    async fn retire(&mut self, index: usize, commit: &Commit) -> Result<Result<Retirement>> {
        let position = match first_present(&self.source, &commit.receipt) {
            Ok(Some(p)) => p,
            Ok(None) => return Ok(Ok(Retirement::Absent)),
            Err(error) => return Ok(Err(error)),
        };
        let now = utc_us()?;
        let eligible = u128::from(commit.receipt.archived_us)
            .max(commit.timestamp_us)
            .saturating_add(self.policy.min_retention.as_nanos().div_ceil(1_000));
        if u128::from(now) < eligible {
            return Ok(Ok(Retirement::Deferred));
        }
        let run = commit.receipt.run;
        let guard = match self.source.open_run(run) {
            Ok(guard) => guard,
            Err(error) => return Ok(Err(error)),
        };
        let locked = match try_exclusive(&guard) {
            Ok(locked) => locked,
            Err(error) => return Ok(Err(error)),
        };
        if !locked && self.view.commits(run).get(index + 1).is_none() {
            return Ok(Ok(Retirement::Deferred));
        }
        if locked {
            match quiesced_suffix_is_empty(&self.source, run, self.view.coverage(run)) {
                Ok(true) => (),
                Ok(false) => return Ok(Ok(Retirement::Deferred)),
                Err(error) => return Ok(Err(error)),
            }
        }
        // Establish cheap eligibility before any historical decoding. Before
        // unlink, insist on fresh archive and exact object evidence as before.
        let fresh = self.view.refresh().await?;
        if fresh.version() != self.view.version() {
            return Err(integrity("base changed under archive ownership"));
        }
        self.view = fresh;
        let (at, archived) = self.view.reverify(commit).await?;
        let result = self.retire_checked(index, commit, position, &at, &archived, (&guard, locked)).await;
        match result {
            Err(RetireError::Archive(error)) => Err(error),
            Err(RetireError::Shard(error)) => Ok(Err(error)),
            Ok(result) => Ok(Ok(result)),
        }
    }

    async fn retire_checked(
        &mut self,
        index: usize,
        commit: &Commit,
        position: ArchivePosition,
        at: &Dataset,
        archived: &Rows,
        (guard, locked): (&File, bool),
    ) -> std::result::Result<Retirement, RetireError> {
        let receipt = &commit.receipt;
        let run = receipt.run;
        self.source.original_guard(run, guard)?;
        if self.source.run_registration(run).await? != RunRegistration::Registered {
            return Err(integrity("covered WAL lacks native registration").into());
        }
        let tailer = self.source.wal_tailer(run).await?;
        if locked {
            // Take the inventory only while holding the original reservation
            // inode exclusively. Native cursor hints cannot prove a physical tip.
            let through = self.view.coverage(run);
            if !quiesced_suffix_is_empty(&self.source, run, through)? {
                return Ok(Retirement::Deferred);
            }
        } else {
            let Some(next) = self.view.commits(run).get(index + 1) else {
                return Ok(Retirement::Deferred);
            };
            let (_, rows) = self.view.reverify(next).await.map_err(RetireError::Archive)?;
            let next_position = &next.receipt.positions[0];
            let Some(successor) = read_wal(&self.source, &tailer, run, next_position.entry, next.receipt.previous.through_seq).await? else {
                return Ok(Retirement::Deferred);
            };
            compare_wal(next_position, &rows, &successor)?;
        }

        sync_commit(&self.source, at, commit).map_err(RetireError::Archive)?;
        let sample = wal_object(&self.source, run, position.entry)?.ok_or_else(|| integrity("WAL candidate vanished under maintenance lock"))?;
        let retained = read_wal(&self.source, &tailer, run, position.entry, receipt.previous.through_seq)
            .await?
            .ok_or_else(|| integrity("WAL candidate vanished during verification"))?;
        compare_wal(&position, archived, &retained)?;
        #[cfg(test)]
        self.cut_at(ArchiveCut::BeforeUnlink).map_err(RetireError::Archive)?;
        let path = self.source.wal_file(run, position.entry);
        self.source.original_guard(run, guard)?;
        let recheck = wal_object(&self.source, run, position.entry)?.ok_or_else(|| integrity("WAL candidate vanished before unlink"))?;
        if !same_object(&sample, &recheck) {
            return Err(integrity("WAL candidate changed before unlink").into());
        }
        fs::remove_file(&path).map_err(Error::from)?;
        #[cfg(test)]
        self.cut_at(ArchiveCut::AfterUnlink).map_err(RetireError::Archive)?;
        sync_dir(wal_dir(&path)).map_err(RetireError::Archive)?;
        Ok(Retirement::Deleted)
    }
}

impl ArchiveProgress {
    fn record_commit(&mut self, count: u64) -> Result<()> {
        self.archived_entries += 1;
        self.archived_rows = self.archived_rows.checked_add(count).ok_or_else(|| integrity("step row count overflow"))?;
        Ok(())
    }
}

fn rotate(queue: &mut VecDeque<CaptureId>) -> CaptureId {
    let run = queue.pop_front().expect("visit is bounded by queue length");
    queue.push_back(run);
    run
}

enum Retirement {
    Absent,
    Deferred,
    Deleted,
}

enum RetireError {
    Archive(Error),
    Shard(Error),
}
impl From<Error> for RetireError {
    fn from(error: Error) -> Self {
        Self::Shard(error)
    }
}

fn utc_us() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_micros()).ok())
        .filter(|&t| t > 0)
        .ok_or_else(|| invalid("archive UTC clock unavailable"))
}

fn compare_wal(position: &ArchivePosition, archived: &Rows, retained: &HotEntry) -> Result<()> {
    if retained.position() != *position || !equal_rows(archived, retained.rows()) {
        return Err(integrity("retained WAL does not match its verified archive receipt"));
    }
    Ok(())
}

fn equal_rows(a: &[(crate::Occurrence, crate::Observation)], b: &[(crate::Occurrence, crate::Observation)]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|((ka, a), (kb, b))| ka == kb && row_bytes(*ka, a) == row_bytes(*kb, b))
}

fn quiesced_suffix_is_empty(source: &Source, run: CaptureId, through: ArchiveCoverage) -> Result<bool> {
    let suffix = inventory(source, run, through.through_entry)?;
    if suffix.count != suffix.max - through.through_entry {
        return Err(integrity("quiesced shard contains an uncovered WAL hole"));
    }
    Ok(suffix.count == 0)
}

fn first_present(source: &Source, receipt: &ArchiveReceipt) -> Result<Option<ArchivePosition>> {
    for p in &receipt.positions {
        if wal_object(source, receipt.run, p.entry)?.is_some() {
            return Ok(Some(*p));
        }
    }
    Ok(None)
}

fn sync_commit(source: &Source, at: &Dataset, commit: &Commit) -> Result<()> {
    let root = source.path();
    let sync_object = |dir: &str, name: &str| -> Result<()> {
        use rustix::fs::OFlags;
        if !view::single_name(name) || !wal_dir_present(source, &root.join(dir))? {
            return Err(integrity("archive commit object is not a local file"));
        }
        let f = OpenOptions::new()
            .read(true)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
            .open(root.join(dir).join(name))?;
        if !f.metadata()?.is_file() {
            return Err(integrity("invalid archive commit file type"));
        }
        f.sync_all()?;
        Ok(())
    };
    for fragment in &at.fragments()[commit.extent.clone()] {
        for file in &fragment.files {
            sync_object("data", &file.path)?;
        }
    }
    sync_dir(&root.join("data"))?;
    if let Some(name) = &at.manifest().transaction_file {
        sync_object("_transactions", name)?;
        sync_dir(&root.join("_transactions"))?;
    }
    let name = at
        .manifest_location()
        .path
        .filename()
        .ok_or_else(|| integrity("invalid archive manifest path"))?;
    sync_object("_versions", name)?;
    sync_dir(&root.join("_versions"))?;
    sync_dir(root)
}

#[cfg(test)]
#[derive(Clone, Copy, Eq, PartialEq)]
enum ArchiveCut {
    AfterAppend,
    BeforeUnlink,
    AfterUnlink,
}

#[cfg(test)]
impl OwnerState {
    fn cut_at(&mut self, at: ArchiveCut) -> Result<()> {
        if self.cut == Some(at) {
            self.cut = None;
            return Err(std::io::Error::other("injected archive interruption").into());
        }
        Ok(())
    }
}
