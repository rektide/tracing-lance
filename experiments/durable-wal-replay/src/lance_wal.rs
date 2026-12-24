//! Real Lance `15.0.0` MemWAL durable sink (`ShardWriter` + `WalTailer`).
//!
//! Wraps `lance::dataset::mem_wal::ShardWriter` over our exact self-contained
//! 13-column `ArrowProcessor` schema (no producer-side dictionaries required on
//! replay), returns [`DurableReceipt`] ONLY AFTER `ShardWriter::put(...)` with
//! `durable_write = true` completes, and provides an independent, producer-free
//! [`LanceWalReader`] attaching purely from the on-disk dataset URI via
//! `WalTailer`.

use crate::{DurableReceipt, atomic_write_text};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use lance::dataset::mem_wal::{
    ShardWriter, ShardWriterConfig, WalTailer,
    util::{parse_bit_reversed_filename, shard_wal_path},
};
use lance_io::object_store::ObjectStore;
use std::{
    fmt, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

pub const SHARD_META_FILENAME: &str = "lance_wal_meta.txt";

/// Error type for Lance MemWAL operations.
#[derive(Debug)]
pub enum LanceWalError {
    Io(io::Error),
    Lance(lance::Error),
    Message(String),
}

impl fmt::Display for LanceWalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Lance(e) => write!(f, "Lance MemWAL error: {e}"),
            Self::Message(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for LanceWalError {}

impl From<io::Error> for LanceWalError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<lance::Error> for LanceWalError {
    fn from(e: lance::Error) -> Self {
        Self::Lance(e)
    }
}

/// Configuration for [`LanceWalWriter`].
#[derive(Clone, Debug)]
pub struct LanceWalConfig {
    /// Soft byte trigger before flushing WAL entries. Defaults to `1` so every
    /// `put` persists immediately to a durable WAL entry without waiting for
    /// `max_wal_flush_interval`.
    pub max_wal_buffer_size: usize,
    /// Periodic WAL flush ticker required by `lance 15.0.0` when `durable_write = true`.
    pub max_wal_flush_interval: Duration,
    /// Maximum active MemTable rows before background SSTable freeze.
    pub max_memtable_rows: usize,
    /// Maximum active MemTable bytes before background SSTable freeze.
    pub max_memtable_size: usize,
    /// Whether to maintain an active in-memory MemTable alongside the WAL.
    pub enable_memtable: bool,
}

impl Default for LanceWalConfig {
    fn default() -> Self {
        Self {
            max_wal_buffer_size: 1,
            max_wal_flush_interval: Duration::from_millis(5),
            max_memtable_rows: 1_000_000,
            max_memtable_size: 256 * 1024 * 1024,
            enable_memtable: true,
        }
    }
}

/// Persistent consumer cursor for [`LanceWalReader`].
///
/// Bound to `(source_id, shard_id)` and tracks both the WAL entry sequence
/// (`last_entry_seq`, 1-based) and the row offset consumed within that entry
/// (`last_row_in_entry`) so resume works at exact entry or mid-entry row
/// granularity across writer epochs while rejecting foreign or out-of-range
/// checkpoints.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LanceReplayCheckpoint {
    pub source_id: String,
    pub shard_id: Uuid,
    pub last_entry_seq: u64,
    pub last_row_in_entry: usize,
}

impl LanceReplayCheckpoint {
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let body = format!(
            "source_id={}\nshard_id={}\nlast_entry_seq={}\nlast_row_in_entry={}\n",
            self.source_id, self.shard_id, self.last_entry_seq, self.last_row_in_entry
        );
        atomic_write_text(path, &body)
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        match fs::read_to_string(path) {
            Ok(text) => {
                let mut source_id = None;
                let mut shard_id = None;
                let mut last_entry_seq = None;
                let mut last_row_in_entry = None;
                for line in text.lines() {
                    if let Some((k, v)) = line.split_once('=') {
                        match k.trim() {
                            "source_id" => {
                                let v = v.trim();
                                if !v.is_empty() {
                                    source_id = Some(v.to_owned());
                                }
                            }
                            "shard_id" => {
                                shard_id = Uuid::parse_str(v.trim()).ok().filter(|u| !u.is_nil());
                            }
                            "last_entry_seq" => last_entry_seq = v.trim().parse().ok(),
                            "last_row_in_entry" => last_row_in_entry = v.trim().parse().ok(),
                            _ => {}
                        }
                    }
                }
                match (source_id, shard_id, last_entry_seq, last_row_in_entry) {
                    (
                        Some(source_id),
                        Some(shard_id),
                        Some(last_entry_seq),
                        Some(last_row_in_entry),
                    ) => Ok(Some(Self {
                        source_id,
                        shard_id,
                        last_entry_seq,
                        last_row_in_entry,
                    })),
                    _ => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("malformed Lance replay checkpoint at {}", path.display()),
                    )),
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// Persisted identity metadata stored under `<dir>/lance_wal_meta.txt`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanceShardMeta {
    pub source_id: String,
    pub shard_id: Uuid,
}

/// One validated WAL data entry recovered from disk by [`LanceWalReader`].
#[derive(Clone, Debug)]
pub struct LanceWalEntry {
    pub epoch: u64,
    pub entry_seq: u64,
    pub batches: Vec<RecordBatch>,
}

impl LanceWalEntry {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// Result of tailing a Lance MemWAL shard from a checkpoint (or beginning).
#[derive(Clone, Debug)]
pub struct LanceWalReadReport {
    pub source_id: String,
    pub shard_id: Uuid,
    pub entries: Vec<LanceWalEntry>,
    pub recovered_entries: usize,
    pub recovered_rows: usize,
    pub fence_sentinels_seen: usize,
    pub torn_tail_entries: usize,
    pub checkpoint: LanceReplayCheckpoint,
    pub epochs_seen: Vec<u64>,
}

impl LanceWalReadReport {
    pub fn all_batches(&self) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        for entry in &self.entries {
            out.extend(entry.batches.iter().cloned());
        }
        out
    }
}

/// Resolve or create the persisted shard identity stored under `<dir>/lance_wal_meta.txt`.
pub fn load_or_create_shard_meta(
    dir: &Path,
    source_id: &str,
) -> Result<LanceShardMeta, LanceWalError> {
    if source_id.trim().is_empty() {
        return Err(LanceWalError::Message(
            "Lance WAL source_id must not be empty".into(),
        ));
    }
    fs::create_dir_all(dir)?;
    let meta_path = dir.join(SHARD_META_FILENAME);
    if meta_path.exists() {
        return load_shard_meta(dir);
    }
    let shard_id = Uuid::new_v4();
    let meta = LanceShardMeta {
        source_id: source_id.to_owned(),
        shard_id,
    };
    atomic_write_text(
        &meta_path,
        &format!("source_id={}\nshard_id={}\n", meta.source_id, meta.shard_id),
    )?;
    Ok(meta)
}

/// Load the persisted shard identity from `<dir>/lance_wal_meta.txt`.
pub fn load_shard_meta(dir: &Path) -> Result<LanceShardMeta, LanceWalError> {
    let meta_path = dir.join(SHARD_META_FILENAME);
    let text = fs::read_to_string(&meta_path)?;
    let mut source_id = None;
    let mut shard_id = None;
    for line in text.lines() {
        if let Some((k, v)) = line.split_once('=') {
            match k.trim() {
                "source_id" => {
                    let v = v.trim();
                    if !v.is_empty() {
                        source_id = Some(v.to_owned());
                    }
                }
                "shard_id" => {
                    shard_id = Some(
                        Uuid::parse_str(v.trim())
                            .map_err(|e| LanceWalError::Message(format!("invalid shard_id UUID: {e}")))?,
                    );
                }
                _ => {}
            }
        }
    }
    match (source_id, shard_id) {
        (Some(source_id), Some(shard_id)) if !shard_id.is_nil() => Ok(LanceShardMeta {
            source_id,
            shard_id,
        }),
        (_, None) => Err(LanceWalError::Message(format!(
            "missing shard_id in {}",
            meta_path.display()
        ))),
        (None, _) => Err(LanceWalError::Message(format!(
            "missing source_id in {}",
            meta_path.display()
        ))),
        _ => Err(LanceWalError::Message(format!(
            "nil shard_id in {}",
            meta_path.display()
        ))),
    }
}

/// Resolve or create the persisted shard UUID stored under `<dir>/lance_wal_meta.txt`.
pub fn load_or_create_shard_id(dir: &Path) -> Result<Uuid, LanceWalError> {
    Ok(load_or_create_shard_meta(dir, "default")?.shard_id)
}

/// Load the persisted shard UUID from `<dir>/lance_wal_meta.txt`.
pub fn load_shard_id(dir: &Path) -> Result<Uuid, LanceWalError> {
    Ok(load_shard_meta(dir)?.shard_id)
}

fn dir_to_file_uri(dir: &Path) -> Result<String, LanceWalError> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    Ok(format!("file://{}", abs.display()))
}

/// Durable Lance `15.0.0` MemWAL writer wrapping `ShardWriter`.
pub struct LanceWalWriter {
    dir: PathBuf,
    uri: String,
    source_id: String,
    shard_id: Uuid,
    writer: ShardWriter,
    cumulative_rows: u64,
}

impl LanceWalWriter {
    /// Open (or reopen as the next fenced epoch) a Lance MemWAL shard in `dir`.
    pub async fn open(
        dir: &Path,
        source_id: impl Into<String>,
        schema: SchemaRef,
        opts: LanceWalConfig,
    ) -> Result<Self, LanceWalError> {
        let source_id = source_id.into();
        let meta = load_or_create_shard_meta(dir, &source_id)?;
        let shard_id = meta.shard_id;
        let uri = dir_to_file_uri(dir)?;
        let (store, base_path) = ObjectStore::from_uri(&uri).await?;

        let cfg = ShardWriterConfig::new(shard_id)
            .with_durable_write(true)
            .with_max_wal_buffer_size(opts.max_wal_buffer_size)
            .with_max_wal_flush_interval(opts.max_wal_flush_interval)
            .with_max_memtable_rows(opts.max_memtable_rows)
            .with_max_memtable_size(opts.max_memtable_size)
            .with_enable_memtable(opts.enable_memtable)
            .with_stats_log_interval(None);

        let writer = ShardWriter::open(store, base_path, uri.clone(), cfg, schema, vec![]).await?;

        Ok(Self {
            dir: dir.to_path_buf(),
            uri,
            source_id,
            shard_id,
            writer,
            cumulative_rows: 0,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn shard_id(&self) -> Uuid {
        self.shard_id
    }

    pub fn epoch(&self) -> u64 {
        self.writer.epoch()
    }

    /// Publish one `RecordBatch` via `ShardWriter::put(...)` and return
    /// [`DurableReceipt`] ONLY AFTER durable WAL persistence finishes.
    pub async fn put_batch(&mut self, batch: RecordBatch) -> Result<DurableReceipt, LanceWalError> {
        self.put_batches(vec![batch]).await
    }

    /// Publish one or more `RecordBatch`es in a single `ShardWriter::put(...)`
    /// call and return [`DurableReceipt`] ONLY AFTER durable WAL persistence finishes.
    pub async fn put_batches(
        &mut self,
        batches: Vec<RecordBatch>,
    ) -> Result<DurableReceipt, LanceWalError> {
        let rows_in_entry: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows_in_entry == 0 {
            return Err(LanceWalError::Message(
                "cannot put empty batch set into Lance MemWAL".into(),
            ));
        }

        let _res = self.writer.put(batches).await?;
        let next_pos = self.writer.wal_stats().next_wal_entry_position;
        let entry_seq = next_pos.saturating_sub(1).max(1);
        self.cumulative_rows += rows_in_entry as u64;

        Ok(DurableReceipt {
            source_id: self.source_id.clone(),
            shard_id: self.shard_id.to_string(),
            epoch: self.writer.epoch(),
            entry_seq,
            rows_in_entry,
            cumulative_rows: self.cumulative_rows,
        })
    }

    /// Gracefully close the underlying `ShardWriter`.
    pub async fn close(self) -> Result<(), LanceWalError> {
        self.writer.close().await?;
        Ok(())
    }

    /// Abort the underlying `ShardWriter` without waiting for memtable flush.
    pub async fn abort(self) -> Result<(), LanceWalError> {
        self.writer.abort().await?;
        Ok(())
    }
}

/// Strip Lance `15.0.0` MemWAL internal system columns (such as `_tombstone`,
/// automatically appended by `ShardWriter::put`) so recovered batches match the
/// exact user schema written to the WAL with zero data copy.
fn strip_lance_internal_columns(batch: RecordBatch) -> Result<RecordBatch, LanceWalError> {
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
    batch
        .project(&keep)
        .map_err(|e| LanceWalError::Message(format!("project out Lance _tombstone column: {e}")))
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

/// Independent, producer-free reader attaching purely from an on-disk Lance
/// MemWAL directory / URI via `WalTailer`.
pub struct LanceWalReader;

impl LanceWalReader {
    /// Read all WAL entries in `dir` after `checkpoint` (or from position 1).
    pub async fn read_in_dir(
        dir: &Path,
        checkpoint: Option<LanceReplayCheckpoint>,
    ) -> Result<LanceWalReadReport, LanceWalError> {
        let meta = load_shard_meta(dir)?;
        let uri = dir_to_file_uri(dir)?;
        Self::read_uri(&uri, &meta.source_id, meta.shard_id, checkpoint).await
    }

    /// Read all WAL entries from `uri` + `(source_id, shard_id)` using
    /// `WalTailer` with zero producer objects in RAM.
    ///
    /// Fails closed on:
    /// - foreign checkpoints (mismatched `source_id` or `shard_id`),
    /// - out-of-range or impossible checkpoint positions,
    /// - any gap in retained 1-based WAL entry sequence numbers (including a
    ///   missing first entry or missing middle entry), and
    /// - any corrupted or unreadable WAL entry.
    pub async fn read_uri(
        uri: &str,
        source_id: &str,
        shard_id: Uuid,
        checkpoint: Option<LanceReplayCheckpoint>,
    ) -> Result<LanceWalReadReport, LanceWalError> {
        let (store, base_path) = ObjectStore::from_uri(uri).await?;
        let tailer = WalTailer::new(store.clone(), base_path.clone(), "", shard_id);

        let wal_dir = shard_wal_path(&base_path, "", &shard_id);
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

        let (initial_seq, initial_row) = match checkpoint {
            Some(ckpt) => {
                if ckpt.source_id != source_id || ckpt.shard_id != shard_id {
                    return Err(LanceWalError::Message(format!(
                        "foreign Lance replay checkpoint: checkpoint is bound to (source_id={}, shard_id={}), WAL is (source_id={source_id}, shard_id={shard_id})",
                        ckpt.source_id, ckpt.shard_id
                    )));
                }
                if ckpt.last_entry_seq == 0 && ckpt.last_row_in_entry > 0 {
                    return Err(LanceWalError::Message(format!(
                        "impossible Lance replay checkpoint: last_entry_seq=0 with last_row_in_entry={}",
                        ckpt.last_row_in_entry
                    )));
                }
                if ckpt.last_entry_seq > highest_pos {
                    return Err(LanceWalError::Message(format!(
                        "out-of-range Lance replay checkpoint: last_entry_seq={} exceeds highest WAL entry position {highest_pos}",
                        ckpt.last_entry_seq
                    )));
                }
                (ckpt.last_entry_seq, ckpt.last_row_in_entry)
            }
            None => (0, 0),
        };

        if highest_pos == 0 {
            return Ok(LanceWalReadReport {
                source_id: source_id.to_owned(),
                shard_id,
                entries: Vec::new(),
                recovered_entries: 0,
                recovered_rows: 0,
                fence_sentinels_seen: 0,
                torn_tail_entries: 0,
                checkpoint: LanceReplayCheckpoint {
                    source_id: source_id.to_owned(),
                    shard_id,
                    last_entry_seq: 0,
                    last_row_in_entry: 0,
                },
                epochs_seen: Vec::new(),
            });
        }

        // Verify strictly contiguous 1-based retained WAL history (no missing first or interior entry).
        for expected in 1..=highest_pos {
            if listed_positions.binary_search(&expected).is_err() {
                return Err(LanceWalError::Message(format!(
                    "gap in retained Lance WAL for shard {shard_id}: missing entry at position {expected} (highest={highest_pos})"
                )));
            }
        }

        let start_pos = if initial_seq == 0 { 1 } else { initial_seq };
        let mut ckpt = LanceReplayCheckpoint {
            source_id: source_id.to_owned(),
            shard_id,
            last_entry_seq: initial_seq,
            last_row_in_entry: initial_row,
        };

        let mut entries = Vec::new();
        let mut epochs_seen = Vec::new();
        let mut recovered_rows = 0usize;
        let mut fence_sentinels_seen = 0usize;

        for pos in start_pos..=highest_pos {
            let wal_entry = match tailer.read_entry(pos).await {
                Ok(Some(e)) => e,
                Ok(None) => {
                    return Err(LanceWalError::Message(format!(
                        "missing Lance WAL entry at position {pos} (highest={highest_pos})"
                    )));
                }
                Err(e) => {
                    return Err(LanceWalError::Message(format!(
                        "corrupt or unreadable Lance WAL entry at position {pos} (highest={highest_pos}): {e}"
                    )));
                }
            };

            let total_rows_in_entry: usize =
                wal_entry.batches.iter().map(RecordBatch::num_rows).sum();

            if pos == initial_seq && initial_row > total_rows_in_entry {
                return Err(LanceWalError::Message(format!(
                    "impossible Lance replay checkpoint: last_row_in_entry={initial_row} exceeds {total_rows_in_entry} rows in entry {pos}"
                )));
            }

            // Fence sentinel written by Epoch >= 2 has zero data batches.
            if wal_entry.batches.is_empty() || total_rows_in_entry == 0 {
                if pos > ckpt.last_entry_seq {
                    fence_sentinels_seen += 1;
                    ckpt.last_entry_seq = pos;
                    ckpt.last_row_in_entry = 0;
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
                ckpt.last_entry_seq = pos;
                ckpt.last_row_in_entry = total_rows_in_entry;
                continue;
            }

            recovered_rows += yielded_rows;
            if !epochs_seen.contains(&wal_entry.writer_epoch) {
                epochs_seen.push(wal_entry.writer_epoch);
            }
            entries.push(LanceWalEntry {
                epoch: wal_entry.writer_epoch,
                entry_seq: pos,
                batches,
            });
            ckpt.last_entry_seq = pos;
            ckpt.last_row_in_entry = total_rows_in_entry;
        }

        let recovered_entries = entries.len();
        Ok(LanceWalReadReport {
            source_id: source_id.to_owned(),
            shard_id,
            entries,
            recovered_entries,
            recovered_rows,
            fence_sentinels_seen,
            torn_tail_entries: 0,
            checkpoint: ckpt,
            epochs_seen,
        })
    }
}

/// Calculate total bytes stored under `<dir>/_mem_wal` for storage amplification accounting.
pub fn dir_total_bytes(path: &Path) -> io::Result<u64> {
    let mut total = 0u64;
    if !path.exists() {
        return Ok(0);
    }
    let mut stack = vec![path.to_path_buf()];
    while let Some(cur) = stack.pop() {
        for entry in fs::read_dir(&cur)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_dir() {
                stack.push(entry.path());
            } else if meta.is_file() {
                total += meta.len();
            }
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TempScratchDir, standard_known_keys};
    use trace_arrow::ArrowProcessor;
    use trace_event::{DirectSite, Kind, NoClock, ScalarTag, direct_event_2};
    use trace_lease::Processor;

    static TEST_SITE: DirectSite = DirectSite {
        target: "durable::test",
        name: "ping",
        level: 2,
        fields: &["status", "delta"],
    };

    fn make_arrow_batch(start_status: u64, rows: usize) -> RecordBatch {
        let known = standard_known_keys();
        let mut out = Vec::new();
        let mut proc = ArrowProcessor::new(&known, rows.max(1), |b| out.push(b));
        let mut evs = Vec::with_capacity(rows);
        for i in 0..rows {
            evs.push(direct_event_2(
                &TEST_SITE,
                &NoClock,
                Kind::Event,
                0,
                (0, ScalarTag::U64, start_status + i as u64),
                (1, ScalarTag::I64, -(i as i64) as u64),
            ));
        }
        proc.on_batch(&evs, &[]);
        proc.flush();
        out.pop().unwrap()
    }

    #[tokio::test]
    async fn lance_wal_supports_mid_entry_checkpoint_and_multi_epoch_resume() {
        let tmp = TempScratchDir::new("lance-unit").unwrap();
        let batch1 = make_arrow_batch(200, 5);
        let schema = batch1.schema();

        let mut w1 = LanceWalWriter::open(tmp.path(), "src1", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
        let r1 = w1.put_batch(batch1).await.unwrap();
        assert_eq!(r1.epoch, 1);
        assert_eq!(r1.entry_seq, 1);
        assert_eq!(r1.rows_in_entry, 5);
        let shard_id = w1.shard_id();
        w1.abort().await.unwrap();

        // Mid-entry resume: pretend consumer consumed first 2 of 5 rows in entry 1.
        let mid_ckpt = LanceReplayCheckpoint {
            source_id: "src1".to_owned(),
            shard_id,
            last_entry_seq: 1,
            last_row_in_entry: 2,
        };
        let rep_mid = LanceWalReader::read_in_dir(tmp.path(), Some(mid_ckpt))
            .await
            .unwrap();
        assert_eq!(rep_mid.recovered_rows, 3);
        assert_eq!(rep_mid.checkpoint.last_entry_seq, 1);
        assert_eq!(rep_mid.checkpoint.last_row_in_entry, 5);

        // Epoch 2 open writes fence sentinel and appends 2 new rows.
        let mut w2 = LanceWalWriter::open(tmp.path(), "src1", schema, LanceWalConfig::default())
            .await
            .unwrap();
        assert_eq!(w2.epoch(), 2);
        let r2 = w2.put_batch(make_arrow_batch(500, 2)).await.unwrap();
        assert_eq!(r2.epoch, 2);
        assert_eq!(r2.rows_in_entry, 2);
        w2.close().await.unwrap();

        // Reader resumes from end of Epoch 1 checkpoint and observes ONLY the 2 Epoch 2 rows.
        let rep_e2 = LanceWalReader::read_in_dir(tmp.path(), Some(rep_mid.checkpoint))
            .await
            .unwrap();
        assert_eq!(rep_e2.recovered_entries, 1);
        assert_eq!(rep_e2.recovered_rows, 2);
        assert_eq!(rep_e2.epochs_seen, vec![2]);
        assert!(rep_e2.fence_sentinels_seen >= 1);

        // Valid checkpoint at exact current tip returns 0 new rows cleanly.
        let at_tip = LanceWalReader::read_in_dir(tmp.path(), Some(rep_e2.checkpoint.clone()))
            .await
            .unwrap();
        assert_eq!(at_tip.recovered_entries, 0);
        assert_eq!(at_tip.recovered_rows, 0);
        assert_eq!(at_tip.checkpoint, rep_e2.checkpoint);

        // Foreign source_id, out-of-range entry_seq, and impossible row index all fail closed.
        let mut foreign_src = rep_e2.checkpoint.clone();
        foreign_src.source_id = "other-src".to_owned();
        assert!(LanceWalReader::read_in_dir(tmp.path(), Some(foreign_src)).await.is_err());

        let mut beyond_tip = rep_e2.checkpoint.clone();
        beyond_tip.last_entry_seq += 1;
        assert!(LanceWalReader::read_in_dir(tmp.path(), Some(beyond_tip)).await.is_err());

        let mut bad_row = rep_e2.checkpoint;
        bad_row.last_row_in_entry += 1;
        assert!(LanceWalReader::read_in_dir(tmp.path(), Some(bad_row)).await.is_err());
    }
}
