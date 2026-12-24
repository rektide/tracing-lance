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
    receipt::{LanceCheckpoint, LanceShardMeta, dir_to_file_uri, load_shard_meta},
};
use arrow_array::RecordBatch;
use lance::dataset::mem_wal::{
    WalTailer,
    util::{parse_bit_reversed_filename, shard_wal_path},
};
use lance_io::object_store::ObjectStore;
use std::path::{Path, PathBuf};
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

    Ok(RetainedWalSummary { cumulative_rows })
}

/// One validated retained WAL data entry recovered from disk.
#[derive(Clone, Debug)]
pub struct ReplayEntry {
    pub epoch: u64,
    pub entry_seq: u64,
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
    /// - impossible or out-of-range checkpoints,
    /// - any gap in retained 1-based WAL entries `1..=highest_pos` (missing
    ///   first, middle, or tip entry), and
    /// - any corrupted or unreadable WAL entry.
    pub async fn replay_from(
        &self,
        checkpoint: Option<&LanceCheckpoint>,
    ) -> Result<ReplayBatch, LanceWalError> {
        let (tailer, listed_positions, highest_pos) =
            open_tailer_and_positions(&self.uri, &self.meta.dir_id, self.meta.shard_id).await?;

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
            return Ok(ReplayBatch {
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
            });
        }

        // Strict contiguous 1-based retained entry check across 1..=highest_pos.
        verify_contiguous_positions(self.meta.shard_id, &listed_positions, highest_pos)?;

        let start_pos = if initial_seq == 0 { 1 } else { initial_seq };
        let mut next_ckpt = LanceCheckpoint {
            source_id: self.meta.source_id.clone(),
            shard_id: self.meta.shard_id,
            last_entry_seq: initial_seq,
            last_row_in_entry: initial_row,
            cumulative_rows: prior_cumulative_rows,
        };

        let mut entries = Vec::new();
        let mut flat_batches = Vec::new();
        let mut epochs_seen = Vec::new();
        let mut recovered_rows = 0usize;
        let mut fence_sentinels_seen = 0usize;

        for pos in start_pos..=highest_pos {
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

            if pos == initial_seq && initial_row > total_rows_in_entry {
                return Err(LanceWalError::InvalidCheckpoint {
                    detail: format!(
                        "last_row_in_entry={initial_row} exceeds {total_rows_in_entry} rows in entry {pos}"
                    ),
                });
            }

            // Fence sentinel written by Epoch >= 2 has zero data batches.
            if wal_entry.batches.is_empty() || total_rows_in_entry == 0 {
                if pos > next_ckpt.last_entry_seq {
                    fence_sentinels_seen += 1;
                    next_ckpt.last_entry_seq = pos;
                    next_ckpt.last_row_in_entry = 0;
                }
                continue;
            }

            let raw_batches = if pos == initial_seq {
                if initial_row == total_rows_in_entry {
                    continue;
                }
                slice_batches_from_row(wal_entry.batches, initial_row)
            } else {
                wal_entry.batches
            };

            let batches = raw_batches
                .into_iter()
                .map(strip_lance_internal_columns)
                .collect::<Result<Vec<_>, _>>()?;

            let yielded_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if yielded_rows == 0 {
                next_ckpt.last_entry_seq = pos;
                next_ckpt.last_row_in_entry = total_rows_in_entry;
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
                batches,
            });
            next_ckpt.last_entry_seq = pos;
            next_ckpt.last_row_in_entry = total_rows_in_entry;
            next_ckpt.cumulative_rows = prior_cumulative_rows.saturating_add(recovered_rows as u64);
        }

        let recovered_entries = entries.len();
        Ok(ReplayBatch {
            source_id: self.meta.source_id.clone(),
            shard_id: self.meta.shard_id,
            entries,
            batches: flat_batches,
            next_checkpoint: next_ckpt,
            recovered_entries,
            recovered_rows,
            fence_sentinels_seen,
            epochs_seen,
        })
    }
}
