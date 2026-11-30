//! Qualification of the pinned local native WAL protocol, shared by read and maintenance.
use crate::{ArchivePosition, CaptureId, Error, Observation, Occurrence, Result, Source, integrity, read_metrics::count};
use arrow_array::RecordBatch;
use lance::dataset::mem_wal::{
    ShardManifestStore, WalTailer,
    util::{manifest_filename, parse_bit_reversed_filename, wal_entry_filename},
};
use lance_io::object_store::ObjectStore;
use lance_table::system_index::mem_wal::ShardStatus;
use std::{
    fs::{self, File, Metadata},
    io::ErrorKind,
    num::NonZeroU64,
    os::unix::fs::MetadataExt,
    path::Path,
};

pub(crate) const EPOCH: u64 = 1;
pub(crate) const MAX_ENTRY_ROWS: u64 = 4096;
// Generous wire-format ceiling over the producer's bounded Arrow IPC batch.
const MAX_WAL_OBJECT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_DIRENTS: usize = 1_048_576;
pub(crate) type Rows = Vec<(Occurrence, Observation)>;

#[derive(Debug, Default)]
pub struct RunDiscovery {
    pub runs: Vec<CaptureId>,
    pub incomplete: Vec<CaptureId>,
    pub issues: Vec<RunIssue>,
}

#[derive(Debug)]
pub struct RunIssue {
    pub run: CaptureId,
    pub error: Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunRegistration {
    Absent,
    Incomplete,
    Registered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtentSample {
    Registered { max_entry: u64 },
    Incomplete,
    Absent,
}

#[derive(Debug)]
pub enum HotRead {
    Unregistered(RunRegistration),
    Entry(HotEntry),
    /// No evidence of this or a higher slot at the time of this attempt.
    IdleTip,
    /// Evidence, not a final hole verdict: refresh verified archive coverage
    /// for the same unaccepted key before reporting a gap.
    SuccessorEvidence {
        observed_through_entry: u64,
    },
}

#[derive(Debug)]
pub struct HotEntry {
    position: ArchivePosition,
    rows: Rows,
    pub(crate) batches: Vec<RecordBatch>,
}

impl HotEntry {
    pub fn position(&self) -> ArchivePosition {
        self.position
    }
    pub fn rows(&self) -> &[(Occurrence, Observation)] {
        &self.rows
    }
    pub fn into_rows(self) -> Vec<(Occurrence, Observation)> {
        self.rows
    }
    pub(crate) fn into_parts(self) -> (Rows, Vec<RecordBatch>) {
        (self.rows, self.batches)
    }
}

impl Source {
    /// Verified native registrations and isolated per-run issues. A source-wide
    /// binding or namespace enumeration failure is returned separately as Err.
    pub async fn discover_runs(&self) -> Result<RunDiscovery> {
        count!(self, discoveries);
        self.check_read_namespace()?;
        let mut report = RunDiscovery::default();
        for run in self.native_run_ids()? {
            match self.run_registration(run).await {
                Ok(RunRegistration::Registered) => report.runs.push(run),
                Ok(RunRegistration::Incomplete | RunRegistration::Absent) => report.incomplete.push(run),
                Err(error) => report.issues.push(RunIssue { run, error }),
            }
        }
        self.check_read_namespace()?;
        Ok(report)
    }

    pub async fn run_registration(&self, run: CaptureId) -> Result<RunRegistration> {
        count!(self, registration_checks);
        self.check_bound_root()?;
        let shard = self.shard_dir(run);
        if !wal_dir_present(self, &shard)? {
            return Ok(RunRegistration::Absent);
        }
        self.open_run(run)?;
        let manifest = shard.join("manifest");
        let first = manifest.join(manifest_filename(1));
        let check_first = || -> Result<bool> {
            if !wal_dir_present(self, &manifest)? {
                return Ok(false);
            }
            match fs::symlink_metadata(&first) {
                Ok(m) if m.is_file() && m.len() <= 4096 => Ok(true),
                Ok(_) => Err(integrity("invalid native registration file")),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
                Err(e) => Err(e.into()),
            }
        };
        if !check_first()? && inventory(self, run, 0)?.count != 0 && !check_first()? {
            return Err(integrity("WAL objects exist without native registration"));
        }
        let (store, base) = ObjectStore::from_uri(self.uri()).await?;
        let reader = ShardManifestStore::new(store, &base, run.0, 2);
        // Inspect exact versions ourselves. The native latest finder can stop
        // at a gap, and v1 product shards never update their registration.
        if wal_dir_present(self, &manifest)? {
            for item in bounded_dirents(fs::read_dir(&manifest)?, MAX_DIRENTS) {
                let item = item?;
                if let Some(name) = item.file_name().to_str()
                    && let Some(v) = parse_bit_reversed_filename(name)
                    && name == manifest_filename(v)
                    && v != 1
                {
                    return Err(integrity("unexpected native registration version"));
                }
            }
        }
        if !check_first()? {
            return Ok(RunRegistration::Incomplete);
        }
        let m = reader.read_version(1).await?;
        if m.shard_id != run.0
            || m.version != 1
            || m.shard_spec_id != 0
            || m.writer_epoch != EPOCH
            || !m.shard_field_values.is_empty()
            || !m.sstables.is_empty()
            || m.current_generation != 1
            || m.replay_after_wal_entry_position != 0
            || m.wal_entry_position_last_seen != 0
            || m.status != ShardStatus::Active
        {
            return Err(integrity("unexpected native WAL-only registration"));
        }
        Ok(RunRegistration::Registered)
    }

    /// One bounded streaming name sample, not validation of an entry or a
    /// sequence frontier. A concurrently retired name remains evidence.
    pub async fn sample_hot_extent(&self, run: CaptureId) -> Result<ExtentSample> {
        count!(self, extent_samples);
        self.check_read_namespace()?;
        let result = match self.run_registration(run).await? {
            RunRegistration::Registered => ExtentSample::Registered {
                max_entry: inventory(self, run, 0)?.max,
            },
            RunRegistration::Incomplete => ExtentSample::Incomplete,
            RunRegistration::Absent => ExtentSample::Absent,
        };
        self.check_read_namespace()?;
        Ok(result)
    }

    /// Read exactly `entry`, whose first sequence must be `after_seq + 1`.
    /// Returns an owned bounded entry even if maintenance unlinks it afterward.
    pub async fn read_hot(&self, run: CaptureId, entry: NonZeroU64, after_seq: u64) -> Result<HotRead> {
        let status = self.run_registration(run).await?;
        if status != RunRegistration::Registered {
            return Ok(HotRead::Unregistered(status));
        }
        self.read_hot_registered(run, entry, after_seq).await
    }

    /// Read a slot for which the caller already has independent physical
    /// evidence (e.g. an opening sample). Confirm an initial miss by reopening
    /// the exact same slot, without inventorying the whole suffix. Two misses
    /// still require archive reconciliation by the caller.
    pub async fn read_hot_expected(&self, run: CaptureId, entry: NonZeroU64, after_seq: u64) -> Result<HotRead> {
        let status = self.run_registration(run).await?;
        if status != RunRegistration::Registered {
            return Ok(HotRead::Unregistered(status));
        }
        let tailer = self.wal_tailer(run).await?;
        for _ in 0..2 {
            if let Some(wal) = read_wal(self, &tailer, run, entry.get(), after_seq).await? {
                return Ok(HotRead::Entry(wal));
            }
        }
        Ok(HotRead::IdleTip)
    }

    pub(crate) async fn read_hot_registered(&self, run: CaptureId, entry: NonZeroU64, after_seq: u64) -> Result<HotRead> {
        let tailer = self.wal_tailer(run).await?;
        read_next(self, &tailer, run, entry.get(), after_seq, || Ok(())).await
    }

    pub(crate) fn native_run_ids(&self) -> Result<Vec<CaptureId>> {
        let dir = self.path().join("_mem_wal");
        let mut ids = Vec::new();
        if wal_dir_present(self, &dir)? {
            for item in bounded_dirents(fs::read_dir(dir)?, MAX_DIRENTS) {
                let item = item?;
                if let Some(name) = item.file_name().to_str()
                    && let Ok(run) = name.parse::<CaptureId>()
                    && run.to_string() == name
                {
                    ids.push(run);
                }
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    pub(crate) fn original_guard(&self, run: CaptureId, guard: &File) -> Result<()> {
        let path = self.open_run(run)?;
        if !same_object(&guard.metadata()?, &path.metadata()?) {
            return Err(integrity("run reservation changed under exclusion"));
        }
        Ok(())
    }
}

pub(crate) async fn read_next(
    source: &Source,
    tailer: &WalTailer,
    run: CaptureId,
    entry: u64,
    after_seq: u64,
    on_miss: impl FnOnce() -> Result<()>,
) -> Result<HotRead> {
    if let Some(wal) = read_wal(source, tailer, run, entry, after_seq).await? {
        return Ok(HotRead::Entry(wal));
    }
    on_miss()?;
    let suffix = inventory(source, run, entry)?;
    if suffix.count == 0 {
        return Ok(HotRead::IdleTip);
    }
    // A live writer may land both entries between the first read and listing.
    if let Some(wal) = read_wal(source, tailer, run, entry, after_seq).await? {
        return Ok(HotRead::Entry(wal));
    }
    Ok(HotRead::SuccessorEvidence {
        observed_through_entry: suffix.max,
    })
}

pub(crate) async fn read_wal(source: &Source, tailer: &WalTailer, run: CaptureId, entry: u64, after_seq: u64) -> Result<Option<HotEntry>> {
    count!(source, hot_attempts);
    let Some(object) = wal_object(source, run, entry)? else {
        return Ok(None);
    };
    if object.len() > MAX_WAL_OBJECT_BYTES {
        return Err(integrity("native WAL object exceeds its IPC size limit"));
    }
    // Lance 14.0.3 returns None for a typed get NotFound, not for errors
    // reading the body from an acquired local fd. Never reinterpret the latter
    // via a pathname stat: unlink cannot erase an opened inode's bytes.
    let Some(wal) = tailer.read_entry(entry).await? else {
        return Ok(None);
    };
    if wal.shard_id != run.0 || wal.entry_position != entry || wal.writer_epoch != EPOCH || wal.batches.is_empty() {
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
    count!(source, hot_entries);
    Ok(Some(HotEntry {
        position: ArchivePosition {
            entry,
            epoch: wal.writer_epoch,
            row_count: seq - after_seq,
        },
        rows,
        batches: wal.batches,
    }))
}

pub(crate) struct Inventory {
    pub count: u64,
    pub max: u64,
}

pub(crate) fn inventory(source: &Source, run: CaptureId, through: u64) -> Result<Inventory> {
    count!(source, inventories);
    let path = source.wal_file(run, 1);
    let dir = wal_dir(&path);
    let mut found = Inventory { count: 0, max: through };
    if !wal_dir_present(source, dir)? {
        return Ok(found);
    }
    for file in bounded_dirents(fs::read_dir(dir)?, MAX_DIRENTS) {
        let file = file?;
        let name = file.file_name();
        let Some(pos) = name.to_str().and_then(physical_position) else {
            continue;
        };
        match file.file_type() {
            Ok(ty) if ty.is_file() => (),
            // On filesystems needing a stat for d_type, retain evidence from
            // the name already sampled even if unlink won that stat.
            Err(e) if e.kind() == ErrorKind::NotFound => (),
            Ok(_) => return Err(integrity("non-regular canonical WAL path")),
            Err(e) => return Err(e.into()),
        }
        if pos > through {
            found.count += 1;
            found.max = found.max.max(pos);
        }
    }
    Ok(found)
}

fn bounded_dirents<T>(iter: impl Iterator<Item = std::io::Result<T>>, max: usize) -> impl Iterator<Item = Result<T>> {
    iter.take(max + 1)
        .enumerate()
        .map(move |(index, item)| if index == max { Err(Error::SampleLimit) } else { Ok(item?) })
}

#[cfg(test)]
#[test]
fn directory_visit_cap_includes_irrelevant_names() {
    assert_eq!(bounded_dirents([Ok("stage"), Ok("junk")].into_iter(), 2).count(), 2);
    let mut names = bounded_dirents([Ok("stage"), Ok("junk"), Ok("irrelevant"), Ok("unvisited")].into_iter(), 2);
    assert_eq!(names.next().unwrap().unwrap(), "stage");
    assert_eq!(names.next().unwrap().unwrap(), "junk");
    assert!(matches!(names.next(), Some(Err(Error::SampleLimit))));
    assert!(names.next().is_none());
}

pub(crate) fn physical_position(name: &str) -> Option<u64> {
    let pos = parse_bit_reversed_filename(name)?;
    (pos > 0 && wal_entry_filename(pos) == name).then_some(pos)
}

pub(crate) fn wal_dir(path: &Path) -> &Path {
    path.parent().expect("source constructs exact WAL path")
}

pub(crate) fn wal_dir_present(source: &Source, dir: &Path) -> Result<bool> {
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

pub(crate) fn wal_object(source: &Source, run: CaptureId, entry: u64) -> Result<Option<Metadata>> {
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

pub(crate) fn same_object(a: &Metadata, b: &Metadata) -> bool {
    // The local create-only protocol never replaces or modifies visible WAL.
    // Link count/ctime may change when the appender retires its staging alias.
    a.dev() == b.dev() && a.ino() == b.ino() && a.len() == b.len() && a.mtime() == b.mtime() && a.mtime_nsec() == b.mtime_nsec()
}
