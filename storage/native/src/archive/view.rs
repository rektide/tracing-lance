use super::{ArchiveCoverage, ArchiveReceipt, RECEIPT_KEY, compare_wal};
use crate::{
    CaptureId, Observation, Occurrence, Result, Source, integrity,
    read_metrics::count,
    source::{DirStamp, GENESIS_VERSION},
    wal::{Rows, read_wal},
    wire::digest_rows,
};
use futures::TryStreamExt;
use lance::{
    dataset::{Dataset, transaction::Operation},
    index::DatasetIndexExt,
};
use lance_table::format::{Fragment, Manifest};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    ops::Range,
    path::{Component, Path},
    sync::Arc,
};

#[derive(Clone, Debug)]
pub(super) struct Commit {
    pub version: u64,
    pub receipt: ArchiveReceipt,
    pub extent: Range<usize>,
    pub timestamp_us: u128,
}

type Catalog = BTreeMap<CaptureId, Vec<Commit>>;

/// A pinned, verified base-table snapshot and its per-run coverage. No native
/// shard discovery, writer reservation, or maintenance lock is required.
#[derive(Clone, Debug)]
pub struct ArchiveView {
    source: Source,
    pub(super) dataset: Dataset,
    catalog: Arc<Catalog>,
    head_sample: DirStamp,
}

impl ArchiveView {
    pub async fn open(source: &Source) -> Result<Self> {
        count!(source, strict_opens);
        let head_sample = source.archive_stamp()?;
        let latest = source.open_dataset().await?;
        source.validate_genesis(&latest).await?;
        let genesis = checkout(&latest, GENESIS_VERSION).await?;
        Self {
            source: source.clone(),
            dataset: genesis,
            catalog: Arc::default(),
            head_sample,
        }
        .extend(latest, head_sample)
        .await
    }

    /// Verify new transactions, sharing the already verified immutable prefix.
    /// A quiet refresh reopens the manifest but does not scan historical rows.
    pub async fn refresh(&self) -> Result<Self> {
        count!(self.source, archive_refreshes);
        let head_sample = self.source.archive_stamp()?;
        self.extend(self.source.open_dataset().await?, head_sample).await
    }

    /// O(1) advisory directory check, with no manifest or row IO. Use
    /// `refresh` periodically and before deciding an apparent hot hole.
    pub fn probe_change(&self) -> Result<bool> {
        Ok(self.head_sample != self.source.archive_stamp()?)
    }

    pub fn version(&self) -> u64 {
        self.dataset.manifest().version
    }

    pub fn dataset(&self) -> &Dataset {
        &self.dataset
    }

    pub fn runs(&self) -> impl ExactSizeIterator<Item = CaptureId> + '_ {
        self.catalog.keys().copied()
    }

    /// A run not yet archived has zero coverage, regardless of its WAL status.
    pub fn coverage(&self, run: CaptureId) -> ArchiveCoverage {
        self.commits(run).last().map_or(ArchiveCoverage::default(), |c| c.receipt.through)
    }

    /// Exact verified receipt boundary at this physical slot; slot zero is
    /// the empty prefix, including for runs not in the catalog.
    pub fn coverage_at_entry(&self, run: CaptureId, entry: u64) -> Option<ArchiveCoverage> {
        if entry == 0 {
            return Some(ArchiveCoverage::default());
        }
        let end = self.commit_at_entry(run, entry)?.receipt.through;
        (end.through_entry == entry).then_some(end)
    }

    /// Range receipts for this run, in sequence order, with their base versions.
    pub fn receipts(&self, run: CaptureId) -> impl ExactSizeIterator<Item = (u64, &ArchiveReceipt)> + '_ {
        self.commits(run).iter().map(|c| (c.version, &c.receipt))
    }

    /// Read from `next_seq` through the end of its verified receipt, at this
    /// pin. Returns `None` beyond coverage. One extent (at most 4096 rows),
    /// never a scan or sort across the whole table. Decode and digest the
    /// entire matching extent before returning any part of it.
    pub async fn read_cold(&self, run: CaptureId, next_seq: NonZeroU64) -> Result<Option<Vec<(Occurrence, Observation)>>> {
        self.source.check_bound_root()?;
        let next = next_seq.get();
        let Some(commit) = self.commit_at_seq(run, next) else {
            return Ok(None);
        };
        count!(self.source, cold_reads);
        let mut rows = scan(&self.source, &self.dataset, commit).await?;
        rows.drain(..(next - commit.receipt.previous.through_seq - 1) as usize);
        Ok(Some(rows))
    }

    pub(super) fn commit_at_entry(&self, run: CaptureId, entry: u64) -> Option<&Commit> {
        let commits = self.commits(run);
        commits.get(commits.partition_point(|c| c.receipt.through.through_entry < entry))
    }

    fn commit_at_seq(&self, run: CaptureId, seq: u64) -> Option<&Commit> {
        let commits = self.commits(run);
        commits.get(commits.partition_point(|c| c.receipt.through.through_seq < seq))
    }

    pub(super) fn commits(&self, run: CaptureId) -> &[Commit] {
        self.catalog.get(&run).map_or(&[], Vec::as_slice)
    }

    async fn extend(&self, latest: Dataset, head_sample: DirStamp) -> Result<Self> {
        let tip = latest.manifest().version;
        let mut result = self.clone();
        if tip < self.version() {
            return Err(integrity("archive head moved backwards"));
        }
        let anchor = checkout(&latest, self.version()).await?;
        if !same_manifest(&self.dataset, &anchor) || self.dataset.load_indices().await? != anchor.load_indices().await? {
            return Err(integrity("verified archive manifest changed"));
        }
        let indices = anchor.load_indices().await?;
        // Do not consult `latest` again: each checkout is bounded by this pin.
        while result.version() < tip {
            let next = checkout(&latest, result.version() + 1).await?;
            self.source.ensure_dataset(&next).map_err(|_| integrity("archive binding changed"))?;
            if next.load_indices().await? != indices {
                return Err(integrity("append changed the genesis indices"));
            }
            let commit = read_commit(&result.dataset, &next).await?;
            let receipt = &commit.receipt;
            receipt.validate(self.source.id(), result.coverage(receipt.run))?;
            let rows = scan(&self.source, &next, &commit).await?;
            verify_retained(&self.source, receipt, &rows).await?;
            Arc::make_mut(&mut result.catalog).entry(receipt.run).or_default().push(commit);
            result.dataset = next;
        }
        result.dataset = latest;
        result.head_sample = head_sample;
        Ok(result)
    }

    /// Re-read both the original transaction and its logical range directly out
    /// of the latest manifest, not a cached verification result. Because each
    /// append extends a disjoint per-run prefix and the extent is unchanged,
    /// these are all the rows at that address range in the latest table.
    pub(super) async fn reverify(&self, expected: &Commit) -> Result<(Dataset, Rows)> {
        let at = checkout(&self.dataset, expected.version).await?;
        let prior = checkout(&self.dataset, expected.version - 1).await?;
        let actual = read_commit(&prior, &at).await?;
        if actual.receipt != expected.receipt || actual.extent != expected.extent || actual.timestamp_us != expected.timestamp_us {
            return Err(integrity("verified archive receipt changed"));
        }
        let latest_range = self.dataset.fragments().get(expected.extent.clone());
        if !latest_range.is_some_and(|latest| same_fragments(latest, &at.fragments()[expected.extent.clone()])) {
            return Err(integrity("archive receipt is not preserved in the latest manifest"));
        }
        let rows = scan(&self.source, &self.dataset, expected).await?;
        Ok((at, rows))
    }
}

async fn checkout(dataset: &Dataset, version: u64) -> Result<Dataset> {
    let ds = if dataset.manifest().version == version {
        dataset.clone()
    } else {
        dataset.checkout_version(version).await?
    };
    if ds.manifest().version != version || ds.manifest_location().version != version {
        return Err(integrity("archive checkout returned the wrong version"));
    }
    Ok(ds)
}

fn stable_metadata(a: &Manifest, b: &Manifest) -> bool {
    a.schema == b.schema
        && a.branch == b.branch
        && a.reader_feature_flags == b.reader_feature_flags
        && a.writer_feature_flags == b.writer_feature_flags
        && a.data_storage_format == b.data_storage_format
        && a.config == b.config
        && a.table_metadata == b.table_metadata
        && a.base_paths == b.base_paths
        && a.max_allocated_field_id == b.max_allocated_field_id
        && a.next_row_id == b.next_row_id
}

fn same_manifest(old: &Dataset, new: &Dataset) -> bool {
    let (a, b) = (old.manifest(), new.manifest());
    stable_metadata(a, b)
        && a.version == b.version
        && a.timestamp_nanos == b.timestamp_nanos
        && a.transaction_file == b.transaction_file
        && a.transaction_section == b.transaction_section
        && a.index_section == b.index_section
        && a.max_fragment_id == b.max_fragment_id
        && a.tag == b.tag
        && old.manifest_location().path == new.manifest_location().path
        && same_fragments(&a.fragments, &b.fragments)
}

fn same_fragments(a: &[Fragment], b: &[Fragment]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_fragment(a, b))
}

fn same_fragment(a: &Fragment, b: &Fragment) -> bool {
    a.id == b.id
        && a.deletion_file == b.deletion_file
        && a.overlays == b.overlays
        && a.row_id_meta == b.row_id_meta
        && a.physical_rows == b.physical_rows
        && a.created_at_version_meta == b.created_at_version_meta
        && a.last_updated_at_version_meta == b.last_updated_at_version_meta
        && a.files.len() == b.files.len()
        && a.files.iter().zip(&b.files).all(|(a, b)| {
            // Lance's CachedFileSize may change as a side effect of reads.
            a.path == b.path
                && a.base_id == b.base_id
                && a.fields == b.fields
                && a.column_indices == b.column_indices
                && a.file_major_version == b.file_major_version
                && a.file_minor_version == b.file_minor_version
        })
}

async fn read_commit(prior: &Dataset, at: &Dataset) -> Result<Commit> {
    let version = at.manifest().version;
    let tx = at
        .read_version_transaction(version)
        .await?
        .transaction
        .ok_or_else(|| integrity("missing archive transaction"))?;
    let Operation::Append { fragments } = tx.operation else {
        return Err(integrity("non-archive operation in base history"));
    };
    if tx.read_version.checked_add(1) != Some(version) || tx.read_version != prior.manifest().version {
        return Err(integrity("archive append did not read its immediate predecessor"));
    }
    let receipt = tx
        .transaction_properties
        .as_ref()
        .filter(|properties| properties.len() == 1)
        .and_then(|properties| properties.get(RECEIPT_KEY))
        .ok_or_else(|| integrity("missing archive range receipt or unexpected transaction properties"))?;
    let receipt = ArchiveReceipt::parse(receipt)?;
    let old = prior.fragments().as_slice();
    let new = at.fragments().as_slice();
    if !stable_metadata(prior.manifest(), at.manifest())
        || at.manifest().tag.is_some()
        || !at.manifest().base_paths.is_empty()
        || fragments.is_empty()
        || new.len().checked_sub(old.len()) != Some(fragments.len())
        || !same_fragments(old, &new[..old.len()])
    {
        return Err(integrity("archive manifest is not a pure append"));
    }
    let mut id = prior
        .manifest()
        .max_fragment_id()
        .map_or(Ok(0), |id| id.checked_add(1).ok_or_else(|| integrity("fragment ID overflow")))?;
    let mut count = 0_u64;
    for (mut declared, stored) in fragments.into_iter().zip(&new[old.len()..]) {
        // InsertBuilder writes unassigned fragment IDs; the append allocates
        // them on commit. Everything else must describe the same objects.
        if declared.id != 0 || stored.id != id {
            return Err(integrity("invalid archive fragment ID allocation"));
        }
        declared.id = id;
        id = id.checked_add(1).ok_or_else(|| integrity("fragment ID overflow"))?;
        if !same_fragment(&declared, stored)
            || stored.deletion_file.is_some()
            || !stored.overlays.is_empty()
            || stored.row_id_meta.is_some()
            || stored.created_at_version_meta.is_some()
            || stored.last_updated_at_version_meta.is_some()
            || stored.files.is_empty()
            || stored.files.iter().any(|f| f.base_id.is_some() || !single_name(&f.path))
        {
            return Err(integrity("invalid archive fragment metadata"));
        }
        let len = stored
            .physical_rows
            .filter(|&n| n > 0)
            .ok_or_else(|| integrity("unknown or empty archive fragment"))?;
        count = count.checked_add(len as u64).ok_or_else(|| integrity("archive row count overflow"))?;
    }
    if count != receipt.row_count || at.manifest().max_fragment_id.map(u64::from) != Some(id - 1) {
        return Err(integrity("append manifest does not match archive receipt extent"));
    }
    Ok(Commit {
        version,
        receipt,
        extent: old.len()..new.len(),
        timestamp_us: at.manifest().timestamp_nanos.div_ceil(1_000),
    })
}

async fn scan(source: &Source, dataset: &Dataset, commit: &Commit) -> Result<Rows> {
    count!(source, archive_body_reads);
    let receipt = &commit.receipt;
    let fragments = dataset
        .fragments()
        .get(commit.extent.clone())
        .ok_or_else(|| integrity("missing archive receipt extent"))?;
    let mut scan = dataset.scan();
    scan.with_fragments(fragments.to_vec());
    let mut stream = scan.try_into_stream().await?;
    let mut rows = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        if (rows.len() as u64).checked_add(batch.num_rows() as u64).is_none_or(|n| n > receipt.row_count) {
            return Err(integrity("archive fragment stream exceeded its receipt count"));
        }
        rows.extend(source.layout().decode(&batch).map_err(|_| integrity("invalid logical archive row or schema"))?);
    }
    rows.sort_unstable_by_key(|(key, _)| key.producer_seq);
    if rows.len() as u64 != receipt.row_count
        || rows
            .iter()
            .zip(receipt.previous.through_seq + 1..=receipt.through.through_seq)
            .any(|((key, _), seq)| key.capture_id != receipt.run || key.producer_seq.get() != seq)
        || digest_rows(&rows) != receipt.digest
    {
        return Err(integrity("archive fragment content does not match range receipt"));
    }
    Ok(rows)
}

async fn verify_retained(source: &Source, receipt: &ArchiveReceipt, rows: &Rows) -> Result<()> {
    let tailer = source.wal_tailer(receipt.run).await?;
    for position in &receipt.positions {
        // A concurrent maintenance owner may unlink covered objects while a
        // read-only view is opening. Absence is not a failed comparison.
        if let Some(wal) = read_wal(source, &tailer, receipt.run, position.entry, receipt.previous.through_seq).await? {
            compare_wal(position, rows, &wal)?;
        }
    }
    Ok(())
}

pub(super) fn single_name(name: &str) -> bool {
    matches!(Path::new(name).components().next(), Some(Component::Normal(part)) if part == name)
}
