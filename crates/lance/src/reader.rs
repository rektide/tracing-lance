//! Independent, producer-free retained-WAL reader built on Lance `15.0.0`'s
//! `WalTailer`.
//!
//! Attaches purely from an on-disk directory (`lance_wal_meta.txt` + `file://`
//! URI) with zero producer objects in RAM. Enforces strict contiguous 1-based
//! retained entry history `1..=highest_pos`, fails closed on missing/corrupt
//! entries and foreign/impossible checkpoints, strips Lance's internal
//! `_tombstone` column zero-copy, and returns `next_checkpoint` for the caller
//! to persist strictly AFTER verifying and accepting rows.

use crate::{
    error::LanceWalError,
    receipt::{
        LanceCheckpoint, LanceShardMeta, LanceWalReceipt, dir_to_file_uri, load_shard_meta,
    },
};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use lance::dataset::mem_wal::{
    WalTailer,
    util::{parse_bit_reversed_filename, shard_wal_path},
};
use lance_io::object_store::ObjectStore;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use trace_arrow::CAPTURE_RUN_METADATA_KEY;
use uuid::Uuid;

/// Strip Lance `15.0.0` MemWAL internal system columns (such as `_tombstone`,
/// automatically appended by `ShardWriter::put`) so recovered batches match the
/// exact user schema written to the WAL with zero data copy.
pub fn strip_lance_internal_columns(batch: RecordBatch) -> Result<RecordBatch, LanceWalError> {
    let schema = batch.schema();
    if schema.index_of("_tombstone").is_err() {
        return Ok(batch);
    }
    let keep: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(i, f)| (f.name() != "_tombstone").then_some(i))
        .collect();
    batch.project(&keep).map_err(LanceWalError::Arrow)
}

/// Stamp `CAPTURE_RUN_METADATA_KEY` onto a `RecordBatch`'s Arrow schema
/// metadata with zero data copy so flattened batch streams preserve run scope.
fn attach_capture_run_metadata(
    batch: RecordBatch,
    capture_run_id: &str,
) -> Result<RecordBatch, LanceWalError> {
    let schema = batch.schema();
    if schema
        .metadata()
        .get(CAPTURE_RUN_METADATA_KEY)
        .map(String::as_str)
        == Some(capture_run_id)
    {
        return Ok(batch);
    }
    let mut metadata = schema.metadata().clone();
    metadata.insert(
        CAPTURE_RUN_METADATA_KEY.to_owned(),
        capture_run_id.to_owned(),
    );
    let new_schema = Arc::new(Schema::new_with_metadata(
        schema.fields().clone(),
        metadata,
    ));
    RecordBatch::try_new(new_schema, batch.columns().to_vec()).map_err(LanceWalError::Arrow)
}

fn slice_batches_from_row(batches: Vec<RecordBatch>, mut skip_rows: usize) -> Vec<RecordBatch> {
    if skip_rows == 0 {
        return batches;
    }
    let mut out = Vec::new();
    for batch in batches {
        let n = batch.num_rows();
        if skip_rows >= n {
            skip_rows -= n;
        } else if skip_rows > 0 {
            out.push(batch.slice(skip_rows, n - skip_rows));
            skip_rows = 0;
        } else {
            out.push(batch);
        }
    }
    out
}

/// Summary of existing retained WAL entries recovered during writer reopen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RetainedWalSummary {
    pub highest_pos: u64,
    pub cumulative_rows: u64,
}

fn verify_contiguous_positions(
    shard_id: Uuid,
    listed_positions: &[u64],
    highest_pos: u64,
) -> Result<(), LanceWalError> {
    for expected in 1..=highest_pos {
        if listed_positions.binary_search(&expected).is_err() {
            return Err(LanceWalError::MissingEntry {
                shard_id,
                position: expected,
                highest: highest_pos,
            });
        }
    }
    Ok(())
}

async fn open_tailer_and_positions(
    uri: &str,
    dir_id: &str,
    shard_id: Uuid,
) -> Result<(WalTailer, Vec<u64>, u64), LanceWalError> {
    let (store, base_path) = ObjectStore::from_uri(uri).await?;
    let tailer = WalTailer::new(store.clone(), base_path.clone(), dir_id, shard_id);

    let wal_dir = shard_wal_path(&base_path, dir_id, &shard_id);
    let raw_names = match store.read_dir(wal_dir).await {
        Ok(names) => names,
        Err(lance::Error::NotFound { .. }) => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    let mut listed_positions: Vec<u64> = raw_names
        .iter()
        .filter(|name| name.ends_with(".arrow"))
        .filter_map(|name| parse_bit_reversed_filename(name))
        .collect();
    listed_positions.sort_unstable();
    listed_positions.dedup();

    let next_from_tailer = tailer.next_position().await?;
    let highest_listed = listed_positions.last().copied().unwrap_or(0);
    let highest_pos = highest_listed.max(next_from_tailer.saturating_sub(1));
    Ok((tailer, listed_positions, highest_pos))
}

/// Validate all existing retained WAL entries `1..=highest_pos` and return the
/// exact ground-truth cumulative row count stored on disk.
pub(crate) async fn scan_retained_wal_summary(
    uri: &str,
    dir_id: &str,
    shard_id: Uuid,
) -> Result<RetainedWalSummary, LanceWalError> {
    let (tailer, listed_positions, highest_pos) =
        open_tailer_and_positions(uri, dir_id, shard_id).await?;
    if highest_pos == 0 {
        return Ok(RetainedWalSummary::default());
    }
    verify_contiguous_positions(shard_id, &listed_positions, highest_pos)?;

    let mut cumulative_rows = 0u64;
    for pos in 1..=highest_pos {
        let entry = match tailer.read_entry(pos).await {
            Ok(Some(e)) => e,
            Ok(None) => {
                return Err(LanceWalError::MissingEntry {
                    shard_id,
                    position: pos,
                    highest: highest_pos,
                });
            }
            Err(e) => {
                return Err(LanceWalError::CorruptEntry {
                    shard_id,
                    position: pos,
                    highest: highest_pos,
                    detail: e.to_string(),
                });
            }
        };
        let rows_in_entry: usize = entry.batches.iter().map(RecordBatch::num_rows).sum();
        cumulative_rows = cumulative_rows.saturating_add(rows_in_entry as u64);
    }

    Ok(RetainedWalSummary {
        highest_pos,
        cumulative_rows,
    })
}

/// Validate any entries published strictly after `prior.highest_pos` (such as
/// an epoch fence sentinel or a final commit written before fencing completed)
/// and extend `prior.cumulative_rows`.
pub(crate) async fn scan_retained_wal_tail(
    uri: &str,
    dir_id: &str,
    shard_id: Uuid,
    prior: RetainedWalSummary,
) -> Result<RetainedWalSummary, LanceWalError> {
    let (tailer, listed_positions, highest_pos) =
        open_tailer_and_positions(uri, dir_id, shard_id).await?;
    if highest_pos < prior.highest_pos {
        return Err(LanceWalError::MissingEntry {
            shard_id,
            position: prior.highest_pos,
            highest: highest_pos,
        });
    }
    if highest_pos == prior.highest_pos {
        return Ok(prior);
    }
    verify_contiguous_positions(shard_id, &listed_positions, highest_pos)?;

    let mut cumulative_rows = prior.cumulative_rows;
    for pos in (prior.highest_pos + 1)..=highest_pos {
        let entry = match tailer.read_entry(pos).await {
            Ok(Some(e)) => e,
            Ok(None) => {
                return Err(LanceWalError::MissingEntry {
                    shard_id,
                    position: pos,
                    highest: highest_pos,
                });
            }
            Err(e) => {
                return Err(LanceWalError::CorruptEntry {
                    shard_id,
                    position: pos,
                    highest: highest_pos,
                    detail: e.to_string(),
                });
            }
        };
        let rows_in_entry: usize = entry.batches.iter().map(RecordBatch::num_rows).sum();
        cumulative_rows = cumulative_rows.saturating_add(rows_in_entry as u64);
    }

    Ok(RetainedWalSummary {
        highest_pos,
        cumulative_rows,
    })
}

#[derive(Clone, Copy, Debug)]
struct EntryFact {
    epoch: u64,
    rows_in_entry: usize,
    cumulative_rows_through: u64,
}

struct VerifiedReplay {
    batch: ReplayBatch,
    highest_pos: u64,
    total_visible_rows: u64,
    entry_facts: Vec<EntryFact>,
}

/// One validated retained WAL data entry recovered from disk.
#[derive(Clone, Debug)]
pub struct ReplayEntry {
    pub epoch: u64,
    pub entry_seq: u64,
    pub capture_run_id: String,
    pub batches: Vec<RecordBatch>,
}

impl ReplayEntry {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// Decoded result of [`LanceWalReader::replay_from`].
///
/// The reader never modifies any on-disk checkpoint. Callers MUST inspect and
/// accept `batches` before calling `next_checkpoint.save_atomic(path)`.
#[derive(Clone, Debug)]
pub struct ReplayBatch {
    pub source_id: String,
    pub shard_id: Uuid,
    pub entries: Vec<ReplayEntry>,
    pub batches: Vec<RecordBatch>,
    pub next_checkpoint: LanceCheckpoint,
    pub recovered_entries: usize,
    pub recovered_rows: usize,
    pub fence_sentinels_seen: usize,
    pub epochs_seen: Vec<u64>,
}

/// Independent, producer-free reader attaching purely from an on-disk Lance
/// MemWAL directory (`lance_wal_meta.txt` + `file://` URI + `WalTailer`).
pub struct LanceWalReader {
    dir: Option<PathBuf>,
    uri: String,
    meta: LanceShardMeta,
}

impl LanceWalReader {
    /// Open an independent reader strictly from an on-disk WAL directory.
    pub async fn open(dir: &Path) -> Result<Self, LanceWalError> {
        let meta = load_shard_meta(dir)?;
        let uri = dir_to_file_uri(dir)?;
        let _ = ObjectStore::from_uri(&uri).await?;
        Ok(Self {
            dir: Some(dir.to_path_buf()),
            uri,
            meta,
        })
    }

    /// Open an independent reader from an explicit URI and shard identity.
    pub async fn open_uri(
        uri: &str,
        source_id: impl Into<String>,
        shard_id: Uuid,
        dir_id: impl Into<String>,
    ) -> Result<Self, LanceWalError> {
        let source_id = source_id.into();
        if source_id.trim().is_empty() {
            return Err(LanceWalError::InvalidConfig(
                "source_id must not be empty".into(),
            ));
        }
        if shard_id.is_nil() {
            return Err(LanceWalError::InvalidConfig(
                "shard_id must not be nil".into(),
            ));
        }
        let _ = ObjectStore::from_uri(uri).await?;
        Ok(Self {
            dir: None,
            uri: uri.to_owned(),
            meta: LanceShardMeta {
                source_id,
                shard_id,
                dir_id: dir_id.into(),
                epoch_runs: BTreeMap::new(),
            },
        })
    }

    pub fn dir(&self) -> Option<&Path> {
        self.dir.as_deref()
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn source_id(&self) -> &str {
        &self.meta.source_id
    }

    pub fn shard_id(&self) -> Uuid {
        self.meta.shard_id
    }

    pub fn dir_id(&self) -> &str {
        &self.meta.dir_id
    }

    /// Replay all retained WAL entries strictly after `checkpoint` (or from
    /// entry 1 when `checkpoint` is `None`).
    ///
    /// Fails closed on:
    /// - foreign checkpoints (`source_id` or `shard_id` mismatch),
    /// - impossible, out-of-range, or prefix-inconsistent checkpoints (verifying
    ///   `checkpoint.cumulative_rows` against the actual retained entries
    ///   `1..=checkpoint.last_entry_seq`),
    /// - any gap in retained 1-based WAL entries `1..=highest_pos` (missing
    ///   first, middle, or tip entry), and
    /// - any corrupted or unreadable WAL entry.
    pub async fn replay_from(
        &self,
        checkpoint: Option<&LanceCheckpoint>,
    ) -> Result<ReplayBatch, LanceWalError> {
        Ok(self.replay_from_verified(checkpoint).await?.batch)
    }

    /// Replay retained WAL entries strictly after `checkpoint` AND verify that
    /// the visible retained WAL covers an independently supplied acknowledged
    /// [`LanceWalReceipt`].
    ///
    /// Fails closed with [`LanceWalError::MissingAcknowledgedSuffix`] if an
    /// acknowledged suffix was hidden or deleted (shortening the log below
    /// `expected` even without interior sequence gaps), or with
    /// [`LanceWalError::InvalidReceipt`] if the retained entry at
    /// `expected.entry_seq` contradicts `expected`.
    pub async fn replay_covering(
        &self,
        checkpoint: Option<&LanceCheckpoint>,
        expected: &LanceWalReceipt,
    ) -> Result<ReplayBatch, LanceWalError> {
        if expected.source_id != self.meta.source_id || expected.shard_id != self.meta.shard_id {
            return Err(LanceWalError::ForeignCheckpoint {
                expected_source_id: self.meta.source_id.clone(),
                expected_shard_id: self.meta.shard_id,
                actual_source_id: expected.source_id.clone(),
                actual_shard_id: expected.shard_id,
            });
        }
        if expected.entry_seq == 0 || expected.rows_in_entry == 0 {
            return Err(LanceWalError::InvalidReceipt {
                detail: format!(
                    "expected receipt must reference a positive data entry (entry_seq={}, rows_in_entry={})",
                    expected.entry_seq, expected.rows_in_entry
                ),
            });
        }

        let verified = self.replay_from_verified(checkpoint).await?;
        if verified.highest_pos < expected.entry_seq
            || verified.total_visible_rows < expected.cumulative_rows
        {
            return Err(LanceWalError::MissingAcknowledgedSuffix {
                expected_entry_seq: expected.entry_seq,
                expected_cumulative_rows: expected.cumulative_rows,
                highest_visible_seq: verified.highest_pos,
                visible_cumulative_rows: verified.total_visible_rows,
            });
        }

        let fact = &verified.entry_facts[(expected.entry_seq - 1) as usize];
        if fact.rows_in_entry != expected.rows_in_entry
            || fact.cumulative_rows_through != expected.cumulative_rows
            || fact.epoch != expected.epoch
        {
            return Err(LanceWalError::InvalidReceipt {
                detail: format!(
                    "expected receipt (epoch={}, entry_seq={}, rows_in_entry={}, cumulative_rows={}) contradicts retained WAL entry (epoch={}, rows_in_entry={}, cumulative_rows={})",
                    expected.epoch,
                    expected.entry_seq,
                    expected.rows_in_entry,
                    expected.cumulative_rows,
                    fact.epoch,
                    fact.rows_in_entry,
                    fact.cumulative_rows_through,
                ),
            });
        }

        Ok(verified.batch)
    }

    async fn replay_from_verified(
        &self,
        checkpoint: Option<&LanceCheckpoint>,
    ) -> Result<VerifiedReplay, LanceWalError> {
        let (tailer, listed_positions, highest_pos) =
            open_tailer_and_positions(&self.uri, &self.meta.dir_id, self.meta.shard_id).await?;

        // Refresh persisted `epoch_runs` from disk when attached to a directory
        // so a long-lived reader observes newly opened epochs' capture_run_ids.
        let epoch_runs = match &self.dir {
            Some(dir) => load_shard_meta(dir)
                .map(|m| m.epoch_runs)
                .unwrap_or_else(|_| self.meta.epoch_runs.clone()),
            None => self.meta.epoch_runs.clone(),
        };

        let (initial_seq, initial_row, prior_cumulative_rows) = match checkpoint {
            Some(ckpt) => {
                if ckpt.source_id != self.meta.source_id || ckpt.shard_id != self.meta.shard_id {
                    return Err(LanceWalError::ForeignCheckpoint {
                        expected_source_id: self.meta.source_id.clone(),
                        expected_shard_id: self.meta.shard_id,
                        actual_source_id: ckpt.source_id.clone(),
                        actual_shard_id: ckpt.shard_id,
                    });
                }
                if ckpt.last_entry_seq == 0 && ckpt.last_row_in_entry > 0 {
                    return Err(LanceWalError::InvalidCheckpoint {
                        detail: format!(
                            "last_entry_seq=0 with non-zero last_row_in_entry={}",
                            ckpt.last_row_in_entry
                        ),
                    });
                }
                if ckpt.last_entry_seq == 0 && ckpt.cumulative_rows > 0 {
                    return Err(LanceWalError::InvalidCheckpoint {
                        detail: format!(
                            "last_entry_seq=0 with non-zero cumulative_rows={}",
                            ckpt.cumulative_rows
                        ),
                    });
                }
                if ckpt.last_entry_seq > highest_pos {
                    return Err(LanceWalError::InvalidCheckpoint {
                        detail: format!(
                            "last_entry_seq={} exceeds highest WAL entry position {highest_pos}",
                            ckpt.last_entry_seq
                        ),
                    });
                }
                (
                    ckpt.last_entry_seq,
                    ckpt.last_row_in_entry,
                    ckpt.cumulative_rows,
                )
            }
            None => (0, 0, 0),
        };

        if highest_pos == 0 {
            return Ok(VerifiedReplay {
                batch: ReplayBatch {
                    source_id: self.meta.source_id.clone(),
                    shard_id: self.meta.shard_id,
                    entries: Vec::new(),
                    batches: Vec::new(),
                    next_checkpoint: LanceCheckpoint {
                        source_id: self.meta.source_id.clone(),
                        shard_id: self.meta.shard_id,
                        last_entry_seq: 0,
                        last_row_in_entry: 0,
                        cumulative_rows: 0,
                    },
                    recovered_entries: 0,
                    recovered_rows: 0,
                    fence_sentinels_seen: 0,
                    epochs_seen: Vec::new(),
                },
                highest_pos: 0,
                total_visible_rows: 0,
                entry_facts: Vec::new(),
            });
        }

        // Strict contiguous 1-based retained entry check across 1..=highest_pos.
        verify_contiguous_positions(self.meta.shard_id, &listed_positions, highest_pos)?;

        let mut next_ckpt = LanceCheckpoint {
            source_id: self.meta.source_id.clone(),
            shard_id: self.meta.shard_id,
            last_entry_seq: initial_seq,
            last_row_in_entry: initial_row,
            cumulative_rows: 0,
        };

        let mut entries = Vec::new();
        let mut flat_batches = Vec::new();
        let mut epochs_seen = Vec::new();
        let mut entry_facts = Vec::with_capacity(highest_pos as usize);
        let mut verified_prefix_rows = 0u64;
        let mut running_total_rows = 0u64;
        let mut recovered_rows = 0usize;
        let mut fence_sentinels_seen = 0usize;

        for pos in 1..=highest_pos {
            let wal_entry = match tailer.read_entry(pos).await {
                Ok(Some(e)) => e,
                Ok(None) => {
                    return Err(LanceWalError::MissingEntry {
                        shard_id: self.meta.shard_id,
                        position: pos,
                        highest: highest_pos,
                    });
                }
                Err(e) => {
                    return Err(LanceWalError::CorruptEntry {
                        shard_id: self.meta.shard_id,
                        position: pos,
                        highest: highest_pos,
                        detail: e.to_string(),
                    });
                }
            };

            let total_rows_in_entry: usize =
                wal_entry.batches.iter().map(RecordBatch::num_rows).sum();
            running_total_rows = running_total_rows.saturating_add(total_rows_in_entry as u64);
            entry_facts.push(EntryFact {
                epoch: wal_entry.writer_epoch,
                rows_in_entry: total_rows_in_entry,
                cumulative_rows_through: running_total_rows,
            });

            if pos < initial_seq {
                verified_prefix_rows =
                    verified_prefix_rows.saturating_add(total_rows_in_entry as u64);
                continue;
            }

            if pos == initial_seq {
                if initial_row > total_rows_in_entry {
                    return Err(LanceWalError::InvalidCheckpoint {
                        detail: format!(
                            "last_row_in_entry={initial_row} exceeds {total_rows_in_entry} rows in entry {pos}"
                        ),
                    });
                }
                verified_prefix_rows = verified_prefix_rows.saturating_add(initial_row as u64);
                if prior_cumulative_rows != verified_prefix_rows {
                    return Err(LanceWalError::InvalidCheckpoint {
                        detail: format!(
                            "checkpoint cumulative_rows={prior_cumulative_rows} does not match verified prefix rows {verified_prefix_rows} at entry {pos} row {initial_row}"
                        ),
                    });
                }
                next_ckpt.cumulative_rows = verified_prefix_rows;

                if wal_entry.batches.is_empty()
                    || total_rows_in_entry == 0
                    || initial_row == total_rows_in_entry
                {
                    continue;
                }
            } else if wal_entry.batches.is_empty() || total_rows_in_entry == 0 {
                // Fence sentinel written by Epoch >= 2 has zero data batches.
                fence_sentinels_seen += 1;
                next_ckpt.last_entry_seq = pos;
                next_ckpt.last_row_in_entry = 0;
                next_ckpt.cumulative_rows =
                    verified_prefix_rows.saturating_add(recovered_rows as u64);
                continue;
            }

            let raw_batches = if pos == initial_seq {
                slice_batches_from_row(wal_entry.batches, initial_row)
            } else {
                wal_entry.batches
            };

            let stripped = raw_batches
                .into_iter()
                .map(strip_lance_internal_columns)
                .collect::<Result<Vec<_>, _>>()?;

            let capture_run_id = epoch_runs
                .get(&wal_entry.writer_epoch)
                .cloned()
                .or_else(|| {
                    stripped.iter().find_map(|b| {
                        b.schema()
                            .metadata()
                            .get(CAPTURE_RUN_METADATA_KEY)
                            .filter(|s| !s.is_empty())
                            .cloned()
                    })
                })
                .unwrap_or_else(|| format!("epoch-{}", wal_entry.writer_epoch));

            let batches = stripped
                .into_iter()
                .map(|b| attach_capture_run_metadata(b, &capture_run_id))
                .collect::<Result<Vec<_>, _>>()?;

            let yielded_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if yielded_rows == 0 {
                next_ckpt.last_entry_seq = pos;
                next_ckpt.last_row_in_entry = total_rows_in_entry;
                next_ckpt.cumulative_rows =
                    verified_prefix_rows.saturating_add(recovered_rows as u64);
                continue;
            }

            recovered_rows += yielded_rows;
            if !epochs_seen.contains(&wal_entry.writer_epoch) {
                epochs_seen.push(wal_entry.writer_epoch);
            }
            flat_batches.extend(batches.iter().cloned());
            entries.push(ReplayEntry {
                epoch: wal_entry.writer_epoch,
                entry_seq: pos,
                capture_run_id,
                batches,
            });
            next_ckpt.last_entry_seq = pos;
            next_ckpt.last_row_in_entry = total_rows_in_entry;
            next_ckpt.cumulative_rows = verified_prefix_rows.saturating_add(recovered_rows as u64);
        }

        let recovered_entries = entries.len();
        Ok(VerifiedReplay {
            batch: ReplayBatch {
                source_id: self.meta.source_id.clone(),
                shard_id: self.meta.shard_id,
                entries,
                batches: flat_batches,
                next_checkpoint: next_ckpt,
                recovered_entries,
                recovered_rows,
                fence_sentinels_seen,
                epochs_seen,
            },
            highest_pos,
            total_visible_rows: running_total_rows,
            entry_facts,
        })
    }
}
