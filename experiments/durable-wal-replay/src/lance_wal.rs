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
use lance::dataset::mem_wal::{ShardWriter, ShardWriterConfig, WalTailer};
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
/// Tracks both the WAL entry sequence (`last_entry_seq`, 1-based) and the row
/// offset consumed within that entry (`last_row_in_entry`) so resume works at
/// exact entry or mid-entry row granularity across writer epochs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LanceReplayCheckpoint {
    pub last_entry_seq: u64,
    pub last_row_in_entry: usize,
}

impl LanceReplayCheckpoint {
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let body = format!(
            "last_entry_seq={}\nlast_row_in_entry={}\n",
            self.last_entry_seq, self.last_row_in_entry
        );
        atomic_write_text(path, &body)
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        match fs::read_to_string(path) {
            Ok(text) => {
                let mut last_entry_seq = None;
                let mut last_row_in_entry = None;
                for line in text.lines() {
                    if let Some((k, v)) = line.split_once('=') {
                        match k.trim() {
                            "last_entry_seq" => last_entry_seq = v.trim().parse().ok(),
                            "last_row_in_entry" => last_row_in_entry = v.trim().parse().ok(),
                            _ => {}
                        }
                    }
                }
                match (last_entry_seq, last_row_in_entry) {
                    (Some(last_entry_seq), Some(last_row_in_entry)) => Ok(Some(Self {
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

/// Resolve or create the persisted shard UUID stored under `<dir>/lance_wal_meta.txt`.
pub fn load_or_create_shard_id(dir: &Path) -> Result<Uuid, LanceWalError> {
    fs::create_dir_all(dir)?;
    let meta_path = dir.join(SHARD_META_FILENAME);
    if meta_path.exists() {
        return load_shard_id(dir);
    }
    let shard_id = Uuid::new_v4();
    atomic_write_text(&meta_path, &format!("shard_id={shard_id}\n"))?;
    Ok(shard_id)
}

/// Load the persisted shard UUID from `<dir>/lance_wal_meta.txt`.
pub fn load_shard_id(dir: &Path) -> Result<Uuid, LanceWalError> {
    let meta_path = dir.join(SHARD_META_FILENAME);
    let text = fs::read_to_string(&meta_path)?;
    for line in text.lines() {
        if let Some((k, v)) = line.split_once('=')
            && k.trim() == "shard_id"
        {
            return Uuid::parse_str(v.trim())
                .map_err(|e| LanceWalError::Message(format!("invalid shard_id UUID: {e}")));
        }
    }
    Err(LanceWalError::Message(format!(
        "missing shard_id in {}",
        meta_path.display()
    )))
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
        let shard_id = load_or_create_shard_id(dir)?;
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
            source_id: source_id.into(),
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
    /// Read all WAL entries in `dir` after `checkpoint` (or from `first_position`).
    pub async fn read_in_dir(
        dir: &Path,
        checkpoint: Option<LanceReplayCheckpoint>,
    ) -> Result<LanceWalReadReport, LanceWalError> {
        let shard_id = load_shard_id(dir)?;
        let uri = dir_to_file_uri(dir)?;
        Self::read_uri(&uri, shard_id, checkpoint).await
    }

    /// Read all WAL entries from `uri` + `shard_id` using `WalTailer` with zero
    /// producer objects in RAM.
    pub async fn read_uri(
        uri: &str,
        shard_id: Uuid,
        checkpoint: Option<LanceReplayCheckpoint>,
    ) -> Result<LanceWalReadReport, LanceWalError> {
        let (store, base_path) = ObjectStore::from_uri(uri).await?;
        let tailer = WalTailer::new(store, base_path, "", shard_id);

        let first = tailer.first_position().await?;
        let next = tailer.next_position().await?;

        let mut ckpt = checkpoint.unwrap_or_default();
        let start_pos = if ckpt.last_entry_seq == 0 {
            first
        } else {
            ckpt.last_entry_seq.max(first)
        };

        let mut entries = Vec::new();
        let mut epochs_seen = Vec::new();
        let mut recovered_rows = 0usize;
        let mut fence_sentinels_seen = 0usize;
        let mut torn_tail_entries = 0usize;

        for pos in start_pos..next {
            let wal_entry = match tailer.read_entry(pos).await {
                Ok(Some(e)) => e,
                Ok(None) => continue,
                Err(_) => {
                    // Stop cleanly if a partial/corrupt tail entry is encountered
                    // instead of panicking on crash residue.
                    torn_tail_entries += 1;
                    break;
                }
            };

            let total_rows_in_entry: usize =
                wal_entry.batches.iter().map(RecordBatch::num_rows).sum();

            // Fence sentinel written by Epoch >= 2 has zero data batches.
            if wal_entry.batches.is_empty() || total_rows_in_entry == 0 {
                fence_sentinels_seen += 1;
                if pos > ckpt.last_entry_seq {
                    ckpt = LanceReplayCheckpoint {
                        last_entry_seq: pos,
                        last_row_in_entry: 0,
                    };
                }
                continue;
            }

            let raw_batches = if pos == ckpt.last_entry_seq {
                if ckpt.last_row_in_entry >= total_rows_in_entry {
                    continue;
                }
                slice_batches_from_row(wal_entry.batches, ckpt.last_row_in_entry)
            } else {
                wal_entry.batches
            };
            let batches = raw_batches
                .into_iter()
                .map(strip_lance_internal_columns)
                .collect::<Result<Vec<_>, _>>()?;

            let yielded_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if yielded_rows == 0 {
                ckpt = LanceReplayCheckpoint {
                    last_entry_seq: pos,
                    last_row_in_entry: total_rows_in_entry,
                };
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
            ckpt = LanceReplayCheckpoint {
                last_entry_seq: pos,
                last_row_in_entry: total_rows_in_entry,
            };
        }

        let recovered_entries = entries.len();
        Ok(LanceWalReadReport {
            shard_id,
            entries,
            recovered_entries,
            recovered_rows,
            fence_sentinels_seen,
            torn_tail_entries,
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
        w1.abort().await.unwrap();

        // Mid-entry resume: pretend consumer consumed first 2 of 5 rows in entry 1.
        let mid_ckpt = LanceReplayCheckpoint {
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
    }
}
