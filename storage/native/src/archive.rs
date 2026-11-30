//! Native Lance archive receipts and local maintenance.
#[cfg(test)]
mod tests;
mod view;

pub use view::ArchiveView;

use crate::{
    CaptureId, Error, Observation, Occurrence, Result, Source, SourceId, integrity, invalid,
    source::{local_runtime, sync_dir, try_exclusive},
    wire::{digest_rows, row_bytes},
};
use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::Schema;
use lance::dataset::{
    Dataset, WriteParams,
    mem_wal::{
        DatasetMemWalExt, ShardManifestStore, WalTailer,
        util::{parse_bit_reversed_filename, wal_entry_filename},
    },
};
use lance_table::system_index::mem_wal::ShardStatus;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    fs::{self, File, Metadata, OpenOptions},
    io::ErrorKind,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::{Handle, Runtime};
use view::Commit;

pub const RECEIPT_KEY: &str = "tracing-lance/native-range/1";
const EPOCH: u64 = 1;
const MAX_POSITIONS: usize = 65;
// Generous wire-format ceilings over the product's 256 rows / 4 MiB
// compact payload, including all typed Arrow buffers and IPC framing.
const MAX_ENTRY_ROWS: u64 = 4096;
const MAX_WAL_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_RECEIPT_BYTES: usize = 16_384;
const RETRY_BACKOFF: Duration = Duration::from_millis(100);
const IDLE_POLL: Duration = Duration::from_millis(10);
type Rows = Vec<(Occurrence, Observation)>;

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
    /// Leading empty fences, if any, followed by exactly one data object.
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
            || !(1..=MAX_POSITIONS).contains(&self.positions.len())
            || self.archived_us == 0
            || self.digest.len() != 64
            || !self.digest.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(integrity("invalid archive receipt range or binding"));
        }
        let mut entry = previous.through_entry;
        for (i, position) in self.positions.iter().enumerate() {
            entry = entry.checked_add(1).ok_or_else(|| integrity("WAL position overflow"))?;
            let expected_rows = if i + 1 == self.positions.len() { self.row_count } else { 0 };
            if position.entry != entry || position.epoch != EPOCH || position.row_count != expected_rows {
                return Err(integrity("invalid physical extent in archive receipt"));
            }
        }
        if entry != self.through.through_entry {
            return Err(integrity("archive receipt through-entry mismatch"));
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
    /// Measured since the receipt was committed, not since observation time.
    pub min_retention: Duration,
}

impl Default for ArchivePolicy {
    fn default() -> Self {
        Self {
            max_entries_per_step: 16,
            max_retirements_per_step: 16,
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
    retirement_queue: VecDeque<CaptureId>,
    retirement_cursor: BTreeMap<CaptureId, usize>,
    idle_until: BTreeMap<CaptureId, Instant>,
    retry_after: BTreeMap<CaptureId, Instant>,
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
        Ok(Self {
            state: OwnerState {
                source: source.clone(),
                view,
                policy,
                archive_queue: VecDeque::new(),
                known: BTreeSet::new(),
                retirement_queue: VecDeque::new(),
                retirement_cursor: BTreeMap::new(),
                idle_until: BTreeMap::new(),
                retry_after: BTreeMap::new(),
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
        self.view = self.view.refresh().await?;
        if let Some(count) = self.resolve_pending().await? {
            progress.record_commit(count)?;
        }

        // Validate reservations when visiting each shard, so an isolated bad
        // reservation is reported without blocking unrelated runs.
        for id in self.view.dataset.list_mem_wal_latest_shard_ids().await? {
            let run = CaptureId(id);
            if self.known.insert(run) {
                self.archive_queue.push_back(run);
            }
        }
        for run in self.view.runs() {
            if let std::collections::btree_map::Entry::Vacant(e) = self.retirement_cursor.entry(run) {
                e.insert(0);
                self.retirement_queue.push_back(run);
            }
        }
        for _ in 0..self.policy.max_entries_per_step.min(self.archive_queue.len()) {
            let run = rotate(&mut self.archive_queue);
            if self.backing_off(run) || self.idle_until.get(&run).is_some_and(|t| Instant::now() < *t) {
                continue;
            }
            self.idle_until.remove(&run);
            let prepared = match self.prepare(run).await {
                Ok(Some(prepared)) => prepared,
                Ok(None) => {
                    self.idle_until.insert(run, Instant::now() + IDLE_POLL);
                    continue;
                }
                Err(error) => {
                    self.backoff(run, error, &mut progress);
                    continue;
                }
            };
            // Reopen before append, after preparing data from the WAL. A change
            // under the maintenance lock is not an expected concurrent writer.
            let fresh = self.view.refresh().await?;
            if fresh.version() != self.view.version() {
                return Err(integrity("base changed under archive ownership"));
            }
            self.view = fresh;
            match self.append(prepared).await? {
                Ok(count) => progress.record_commit(count)?,
                Err(error) => self.backoff(run, error, &mut progress),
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
        self.source.open_run(run)?;
        if !registered(&self.source, &self.view.dataset, run).await? {
            // The UUID directory can become visible before the first manifest.
            if inventory(&self.source, run, 0)?.count != 0 && !registered(&self.source, &self.view.dataset, run).await? {
                return Err(integrity("WAL objects exist without native registration"));
            }
            return Ok(None);
        }
        let previous = self.view.coverage(run);
        let tailer = self.source.wal_tailer(run).await?;
        let mut positions = Vec::new();
        let mut pos = previous.through_entry;
        for _ in 0..MAX_POSITIONS {
            let Some(next) = pos.checked_add(1) else {
                return Ok(None);
            };
            let Some(wal) = read_next(&self.source, &tailer, run, next, previous.through_seq).await? else {
                return Ok(None);
            };
            pos = next;
            positions.push(wal.position);
            if wal.rows.is_empty() {
                continue;
            }
            let row_count = wal.position.row_count;
            let receipt = ArchiveReceipt {
                source_id: self.source.id(),
                run,
                previous,
                positions,
                through: ArchiveCoverage {
                    through_seq: previous.through_seq + row_count,
                    through_entry: pos,
                },
                row_count,
                archived_us: utc_us()?,
                digest: digest_rows(&wal.rows),
            };
            receipt.validate(self.source.id(), previous)?;
            // Copy exact typed WAL arrays. No projection or re-encoding.
            let batches = wal.batches;
            return Ok(Some(Prepared {
                receipt,
                batches,
                rows: wal.rows,
            }));
        }
        Err(integrity("too many consecutive empty WAL fences"))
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
        self.pending = None;
        Ok(Some(count))
    }

    async fn retire(&mut self, index: usize, commit: &Commit) -> Result<Result<Retirement>> {
        let position = match first_present(&self.source, &commit.receipt) {
            Ok(Some(p)) => p,
            Ok(None) => return Ok(Ok(Retirement::Absent)),
            Err(error) => return Ok(Err(error)),
        };
        let now = utc_us()?;
        let fresh = self.view.refresh().await?;
        if fresh.version() != self.view.version() {
            return Err(integrity("base changed under archive ownership"));
        }
        self.view = fresh;
        let (at, archived) = self.view.reverify(commit).await?;
        // Use the later of the submitted timestamp and actual commit timestamp.
        let commit_us = at.manifest().timestamp_nanos.div_ceil(1_000);
        let eligible = u128::from(commit.receipt.archived_us)
            .max(commit_us)
            .saturating_add(self.policy.min_retention.as_nanos().div_ceil(1_000));
        if u128::from(now) < eligible {
            return Ok(Ok(Retirement::Deferred));
        }
        let result = self.retire_checked(index, commit, position, &at, &archived).await;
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
    ) -> std::result::Result<Retirement, RetireError> {
        let receipt = &commit.receipt;
        let run = receipt.run;
        let guard = self.source.open_run(run)?;
        if !registered(&self.source, &self.view.dataset, run).await? {
            return Err(integrity("covered WAL lacks native registration").into());
        }
        let tailer = self.source.wal_tailer(run).await?;
        let locked = try_exclusive(&guard)?;
        if locked {
            // Take the inventory only while holding the original reservation
            // inode exclusively. Native cursor hints cannot prove a physical tip.
            if !registered(&self.source, &self.view.dataset, run).await? {
                return Err(integrity("quiesced WAL registration vanished").into());
            }
            let through = self.view.coverage(run);
            if !quiesced_suffix_is_empty(&self.source, &tailer, run, through).await? {
                return Ok(Retirement::Deferred);
            }
        } else if position.entry < receipt.through.through_entry {
            if !prove_live_successor(&self.source, &tailer, receipt, archived, position.entry + 1).await? {
                return Ok(Retirement::Deferred);
            }
        } else {
            let Some(next) = self.view.commits(run).get(index + 1) else {
                return Ok(Retirement::Deferred);
            };
            let (_, rows) = self.view.reverify(next).await.map_err(RetireError::Archive)?;
            if !prove_live_successor(&self.source, &tailer, &next.receipt, &rows, next.receipt.previous.through_entry + 1).await? {
                return Ok(Retirement::Deferred);
            }
        }

        sync_commit(&self.source, at, commit).map_err(RetireError::Archive)?;
        let sample = wal_object(&self.source, run, position.entry)?.ok_or_else(|| integrity("WAL candidate vanished under maintenance lock"))?;
        let retained = read_wal(&self.source, &tailer, run, position.entry, receipt.previous.through_seq)
            .await?
            .ok_or_else(|| integrity("WAL candidate vanished during verification"))?;
        compare_wal(receipt, &position, archived, &retained)?;
        #[cfg(test)]
        self.cut_at(ArchiveCut::BeforeUnlink).map_err(RetireError::Archive)?;
        let path = self.source.wal_file(run, position.entry);
        let recheck = wal_object(&self.source, run, position.entry)?.ok_or_else(|| integrity("WAL candidate vanished before unlink"))?;
        if !same_object(&sample, &recheck) {
            return Err(integrity("WAL candidate changed before unlink").into());
        }
        fs::remove_file(&path).map_err(Error::from)?;
        #[cfg(test)]
        self.cut_at(ArchiveCut::AfterUnlink).map_err(RetireError::Archive)?;
        sync_dir(wal_dir(&path)).map_err(RetireError::Archive)?;
        drop(guard);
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

struct CheckedWal {
    position: ArchivePosition,
    rows: Rows,
    batches: Vec<RecordBatch>,
}

async fn read_wal(source: &Source, tailer: &WalTailer, run: CaptureId, entry: u64, after_seq: u64) -> Result<Option<CheckedWal>> {
    let Some(object) = wal_object(source, run, entry)? else {
        return Ok(None);
    };
    if object.len() > MAX_WAL_OBJECT_BYTES {
        return Err(integrity("native WAL object exceeds its IPC size limit"));
    }
    let Some(wal) = tailer.read_entry(entry).await? else {
        return Ok(None);
    };
    if wal.shard_id != run.0 || wal.entry_position != entry || wal.writer_epoch != EPOCH {
        return Err(integrity("unexpected WAL shard, position, or writer epoch"));
    }
    let mut rows = Vec::new();
    let mut seq = after_seq;
    for batch in &wal.batches {
        if batch.schema_ref() != source.schema() {
            return Err(integrity("WAL data schema differs from source schema"));
        }
        if batch.num_rows() == 0 {
            return Err(integrity("empty batch in WAL data entry"));
        }
        if (rows.len() as u64).saturating_add(batch.num_rows() as u64) > MAX_ENTRY_ROWS {
            return Err(integrity("native WAL entry exceeds its row limit"));
        }
        let decoded = source.layout().decode(batch).map_err(|_| integrity("invalid WAL row or schema"))?;
        for (key, row) in decoded {
            seq = seq.checked_add(1).ok_or_else(|| integrity("WAL sequence overflow"))?;
            if key.capture_id != run || key.producer_seq.get() != seq {
                return Err(integrity("WAL row is outside its run's next contiguous sequence"));
            }
            rows.push((key, row));
        }
    }
    Ok(Some(CheckedWal {
        position: ArchivePosition {
            entry,
            epoch: wal.writer_epoch,
            row_count: seq - after_seq,
        },
        rows,
        batches: wal.batches,
    }))
}

fn compare_wal(receipt: &ArchiveReceipt, position: &ArchivePosition, archived: &Rows, retained: &CheckedWal) -> Result<()> {
    if retained.position != *position || (position.entry == receipt.through.through_entry && !equal_rows(archived, &retained.rows)) {
        return Err(integrity("retained WAL does not match its verified archive receipt"));
    }
    Ok(())
}

fn equal_rows(a: &Rows, b: &Rows) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|((ka, a), (kb, b))| ka == kb && row_bytes(*ka, a) == row_bytes(*kb, b))
}

async fn registered(source: &Source, dataset: &Dataset, run: CaptureId) -> Result<bool> {
    if !wal_dir_present(source, &source.path().join("_mem_wal").join(run.to_string()).join("manifest"))? {
        return Ok(false);
    }
    let store = ShardManifestStore::new(dataset.object_store(None).await?, &dataset.branch_location().path, run.0, 2);
    let Some(manifest) = store.latest().await? else {
        return Ok(false);
    };
    if manifest.shard_id != run.0
        || manifest.shard_spec_id != 0
        || manifest.writer_epoch != EPOCH
        || !manifest.shard_field_values.is_empty()
        || !manifest.sstables.is_empty()
        || manifest.current_generation != 1
        || manifest.replay_after_wal_entry_position != 0
        || manifest.status != ShardStatus::Active
    {
        return Err(integrity("unexpected native WAL-only registration"));
    }
    Ok(true)
}

async fn read_next(source: &Source, tailer: &WalTailer, run: CaptureId, entry: u64, after_seq: u64) -> Result<Option<CheckedWal>> {
    let wal = read_wal(source, tailer, run, entry, after_seq).await?;
    if wal.is_some() {
        return Ok(wal);
    }
    let suffix = inventory(source, run, entry - 1)?;
    if suffix.count == 0 {
        return Ok(None);
    }
    // A live writer may land both entries between the first read and listing.
    if let Some(wal) = read_wal(source, tailer, run, entry, after_seq).await? {
        return Ok(Some(wal));
    }
    Err(integrity(format!("uncovered WAL hole at entry {entry}")))
}

async fn prove_live_successor(source: &Source, tailer: &WalTailer, receipt: &ArchiveReceipt, rows: &Rows, first: u64) -> Result<bool> {
    for position in receipt.positions.iter().filter(|p| p.entry >= first) {
        let Some(wal) = read_wal(source, tailer, receipt.run, position.entry, receipt.previous.through_seq).await? else {
            return Ok(false);
        };
        compare_wal(receipt, position, rows, &wal)?;
        if position.row_count > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn quiesced_suffix_is_empty(source: &Source, tailer: &WalTailer, run: CaptureId, through: ArchiveCoverage) -> Result<bool> {
    let suffix = inventory(source, run, through.through_entry)?;
    if suffix.count != suffix.max - through.through_entry {
        return Err(integrity("quiesced shard contains an uncovered WAL hole"));
    }
    if suffix.count >= MAX_POSITIONS as u64 {
        return Ok(false);
    }
    // Allow an inspectable trailing fence, but never remove it. In particular,
    // defer in the presence of any uncovered data; it must be archived first.
    for entry in (through.through_entry..suffix.max).map(|p| p + 1) {
        let wal = read_wal(source, tailer, run, entry, through.through_seq)
            .await?
            .ok_or_else(|| integrity("quiesced WAL object vanished after inventory"))?;
        if !wal.rows.is_empty() {
            return Ok(false);
        }
    }
    Ok(true)
}

struct Inventory {
    count: u64,
    max: u64,
}

fn inventory(source: &Source, run: CaptureId, through: u64) -> Result<Inventory> {
    let path = source.wal_file(run, 1);
    let dir = wal_dir(&path);
    let mut found = Inventory { count: 0, max: through };
    if !wal_dir_present(source, dir)? {
        return Ok(found);
    }
    for file in fs::read_dir(dir)? {
        let file = file?;
        let name = file.file_name();
        let Some(pos) = name.to_str().and_then(physical_position) else {
            continue;
        };
        if !file.file_type()?.is_file() {
            return Err(integrity("non-regular canonical WAL path"));
        }
        if pos > through {
            found.count += 1;
            found.max = found.max.max(pos);
        }
    }
    Ok(found)
}

fn physical_position(name: &str) -> Option<u64> {
    let pos = parse_bit_reversed_filename(name)?;
    (pos > 0 && wal_entry_filename(pos) == name).then_some(pos)
}

fn wal_dir(path: &Path) -> &Path {
    path.parent().expect("source constructs exact WAL path")
}

fn wal_dir_present(source: &Source, dir: &Path) -> Result<bool> {
    let relative = dir.strip_prefix(source.path()).map_err(|_| integrity("WAL path outside its source"))?;
    let mut path = source.path().to_path_buf();
    for part in relative.components() {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(m) if m.is_dir() => (),
            Ok(_) => return Err(integrity("non-directory in native WAL path")),
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(true)
}

fn wal_object(source: &Source, run: CaptureId, entry: u64) -> Result<Option<Metadata>> {
    let path = source.wal_file(run, entry);
    if !wal_dir_present(source, wal_dir(&path))? {
        return Ok(None);
    }
    match fs::symlink_metadata(&path) {
        Ok(m) if m.is_file() => Ok(Some(m)),
        Ok(_) => Err(integrity("non-regular canonical WAL object")),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn first_present(source: &Source, receipt: &ArchiveReceipt) -> Result<Option<ArchivePosition>> {
    for p in &receipt.positions {
        if wal_object(source, receipt.run, p.entry)?.is_some() {
            return Ok(Some(*p));
        }
    }
    Ok(None)
}

fn same_object(a: &Metadata, b: &Metadata) -> bool {
    // The local create-only protocol never replaces or modifies visible WAL.
    // Link count/ctime may change when the appender retires its staging alias.
    a.dev() == b.dev() && a.ino() == b.ino() && a.len() == b.len() && a.mtime() == b.mtime() && a.mtime_nsec() == b.mtime_nsec()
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
