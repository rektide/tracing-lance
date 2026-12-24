//! Honest durability levels, write receipts, source-bound replay checkpoints,
//! and persisted shard identity metadata (`lance_wal_meta.txt`).

use crate::error::LanceWalError;
use std::{
    fmt, fs,
    io::{self, Write as _},
    path::Path,
};
use uuid::Uuid;

/// Filename holding persisted shard identity inside a Lance WAL directory.
pub const SHARD_META_FILENAME: &str = "lance_wal_meta.txt";

/// Explicit durability guarantee actually provided by the underlying storage
/// backend when a [`LanceWalReceipt`] is returned.
///
/// Lance `15.0.0`'s local `file://` `ObjectStore` publishes each WAL entry via
/// write-to-temp + atomic rename without issuing per-entry `fdatasync` on the
/// entry file or parent directory. That guarantees atomic, `SIGKILL`-safe
/// visibility across OS process crashes (`ProcessCrashAtomic`), NOT power-loss
/// media flush. External durable object stores (e.g. S3, GCS, Azure Blob)
/// provide `ExternalDurable` acknowledgment upon successful PUT.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DurabilityLevel {
    /// Entry was atomically published to the local filesystem (`file://`) and
    /// survives abrupt process termination (`SIGKILL`), without per-entry
    /// `fdatasync` media-flush guarantees.
    ProcessCrashAtomic,
    /// Entry was durably acknowledged by an external replicated object store.
    ExternalDurable,
}

impl DurabilityLevel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ProcessCrashAtomic => "process_crash_atomic",
            Self::ExternalDurable => "external_durable",
        }
    }

    pub fn from_label(label: &str) -> Option<Self> {
        match label.trim() {
            "process_crash_atomic" => Some(Self::ProcessCrashAtomic),
            "external_durable" => Some(Self::ExternalDurable),
            _ => None,
        }
    }
}

impl fmt::Display for DurabilityLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Receipt returned strictly AFTER `ShardWriter::put(...)` with
/// `durable_write = true` succeeds.
///
/// Never issued when a write fails or returns an ambiguous error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanceWalReceipt {
    pub source_id: String,
    pub shard_id: Uuid,
    pub epoch: u64,
    pub entry_seq: u64,
    pub rows_in_entry: usize,
    pub cumulative_rows: u64,
    pub durability: DurabilityLevel,
}

impl LanceWalReceipt {
    /// Format as a single parseable `RECEIPT ...` line for cross-process tests
    /// and diagnostics.
    pub fn to_kv_line(&self) -> String {
        format!(
            "RECEIPT source_id={} shard_id={} epoch={} entry_seq={} rows_in_entry={} cumulative_rows={} durability={}",
            self.source_id,
            self.shard_id,
            self.epoch,
            self.entry_seq,
            self.rows_in_entry,
            self.cumulative_rows,
            self.durability,
        )
    }

    /// Parse a `RECEIPT ...` line formatted by [`Self::to_kv_line`].
    pub fn from_kv_line(line: &str) -> Option<Self> {
        let rest = line.trim().strip_prefix("RECEIPT ")?;
        let mut source_id = None;
        let mut shard_id = None;
        let mut epoch = None;
        let mut entry_seq = None;
        let mut rows_in_entry = None;
        let mut cumulative_rows = None;
        let mut durability = None;

        for token in rest.split_whitespace() {
            let (k, v) = token.split_once('=')?;
            match k {
                "source_id" => source_id = Some(v.to_owned()),
                "shard_id" => shard_id = Uuid::parse_str(v).ok(),
                "epoch" => epoch = v.parse().ok(),
                "entry_seq" => entry_seq = v.parse().ok(),
                "rows_in_entry" => rows_in_entry = v.parse().ok(),
                "cumulative_rows" => cumulative_rows = v.parse().ok(),
                "durability" => durability = DurabilityLevel::from_label(v),
                _ => {}
            }
        }

        Some(Self {
            source_id: source_id?,
            shard_id: shard_id?,
            epoch: epoch?,
            entry_seq: entry_seq?,
            rows_in_entry: rows_in_entry?,
            cumulative_rows: cumulative_rows?,
            durability: durability?,
        })
    }
}

/// Source-bound consumer replay cursor persisted strictly AFTER the consumer
/// has decoded, verified, and accepted the recovered rows.
///
/// Bound to `(source_id, shard_id)` and tracks the 1-based WAL entry sequence
/// (`last_entry_seq`), row offset within that entry (`last_row_in_entry`), and
/// monotonic `cumulative_rows` accepted so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanceCheckpoint {
    pub source_id: String,
    pub shard_id: Uuid,
    pub last_entry_seq: u64,
    pub last_row_in_entry: usize,
    pub cumulative_rows: u64,
}

impl LanceCheckpoint {
    /// Load a previously saved checkpoint from `path`.
    ///
    /// Returns `Ok(None)` when `path` does not exist yet. Fails with
    /// [`io::ErrorKind::InvalidData`] if the file is truncated or malformed.
    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        match fs::read_to_string(path) {
            Ok(text) => {
                let mut source_id = None;
                let mut shard_id = None;
                let mut last_entry_seq = None;
                let mut last_row_in_entry = None;
                let mut cumulative_rows = None;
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
                            "cumulative_rows" => cumulative_rows = v.trim().parse().ok(),
                            _ => {}
                        }
                    }
                }
                match (
                    source_id,
                    shard_id,
                    last_entry_seq,
                    last_row_in_entry,
                    cumulative_rows,
                ) {
                    (
                        Some(source_id),
                        Some(shard_id),
                        Some(last_entry_seq),
                        Some(last_row_in_entry),
                        Some(cumulative_rows),
                    ) => Ok(Some(Self {
                        source_id,
                        shard_id,
                        last_entry_seq,
                        last_row_in_entry,
                        cumulative_rows,
                    })),
                    _ => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("malformed Lance checkpoint at {}", path.display()),
                    )),
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Atomically persist this checkpoint via sibling temp file + `sync_data` +
    /// `rename`.
    ///
    /// Callers MUST invoke `save_atomic` strictly AFTER decoding, verifying,
    /// and accepting every batch in [`crate::ReplayBatch`].
    pub fn save_atomic(&self, path: &Path) -> io::Result<()> {
        let body = format!(
            "source_id={}\nshard_id={}\nlast_entry_seq={}\nlast_row_in_entry={}\ncumulative_rows={}\n",
            self.source_id,
            self.shard_id,
            self.last_entry_seq,
            self.last_row_in_entry,
            self.cumulative_rows,
        );
        atomic_write_text(path, &body)
    }
}

/// Persisted shard identity stored under `<dir>/lance_wal_meta.txt`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LanceShardMeta {
    pub source_id: String,
    pub shard_id: Uuid,
    pub dir_id: String,
}

/// Load persisted shard identity from `<dir>/lance_wal_meta.txt`.
pub fn load_shard_meta(dir: &Path) -> Result<LanceShardMeta, LanceWalError> {
    let meta_path = dir.join(SHARD_META_FILENAME);
    let text = fs::read_to_string(&meta_path)?;
    let mut source_id = None;
    let mut shard_id = None;
    let mut dir_id = String::new();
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
                    shard_id = Some(Uuid::parse_str(v.trim()).map_err(|e| {
                        LanceWalError::InvalidMeta(format!(
                            "invalid shard_id UUID in {}: {e}",
                            meta_path.display()
                        ))
                    })?);
                }
                "dir_id" => {
                    dir_id = v.trim().to_owned();
                }
                _ => {}
            }
        }
    }
    match (source_id, shard_id) {
        (Some(source_id), Some(shard_id)) if !shard_id.is_nil() => Ok(LanceShardMeta {
            source_id,
            shard_id,
            dir_id,
        }),
        (_, None) => Err(LanceWalError::InvalidMeta(format!(
            "missing shard_id in {}",
            meta_path.display()
        ))),
        (None, _) => Err(LanceWalError::InvalidMeta(format!(
            "missing source_id in {}",
            meta_path.display()
        ))),
        _ => Err(LanceWalError::InvalidMeta(format!(
            "nil shard_id in {}",
            meta_path.display()
        ))),
    }
}

/// Resolve or create the persisted shard identity stored under
/// `<dir>/lance_wal_meta.txt`.
///
/// If metadata already exists, verifies that both `source_id` and `dir_id`
/// match the persisted shard so unrelated streams cannot silently share one
/// WAL directory.
pub fn load_or_create_shard_meta(
    dir: &Path,
    source_id: &str,
    dir_id: &str,
) -> Result<LanceShardMeta, LanceWalError> {
    if source_id.trim().is_empty() {
        return Err(LanceWalError::InvalidConfig(
            "source_id must not be empty".into(),
        ));
    }
    if source_id.contains('\n') || source_id.contains('\r') || source_id.contains(' ') {
        return Err(LanceWalError::InvalidConfig(
            "source_id must not contain whitespace or newlines".into(),
        ));
    }
    if dir_id.contains('\n') || dir_id.contains('\r') {
        return Err(LanceWalError::InvalidConfig(
            "dir_id must not contain newlines".into(),
        ));
    }
    fs::create_dir_all(dir)?;
    let meta_path = dir.join(SHARD_META_FILENAME);
    if meta_path.exists() {
        let existing = load_shard_meta(dir)?;
        if existing.source_id != source_id {
            return Err(LanceWalError::InvalidMeta(format!(
                "source_id mismatch in {}: existing `{}`, requested `{source_id}`",
                meta_path.display(),
                existing.source_id
            )));
        }
        if existing.dir_id != dir_id {
            return Err(LanceWalError::InvalidMeta(format!(
                "dir_id mismatch in {}: existing `{}`, requested `{dir_id}`",
                meta_path.display(),
                existing.dir_id
            )));
        }
        return Ok(existing);
    }
    let meta = LanceShardMeta {
        source_id: source_id.to_owned(),
        shard_id: Uuid::new_v4(),
        dir_id: dir_id.to_owned(),
    };
    let mut body = format!("source_id={}\nshard_id={}\n", meta.source_id, meta.shard_id);
    if !meta.dir_id.is_empty() {
        body.push_str(&format!("dir_id={}\n", meta.dir_id));
    }
    atomic_write_text(&meta_path, &body)?;
    Ok(meta)
}

/// Atomically write UTF-8 control/checkpoint files via sibling temp file +
/// `sync_data` + `rename` so readers never observe a half-written file.
pub(crate) fn atomic_write_text(path: &Path, content: &str) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp_name = format!(
        ".{}.tmp.{}.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("state"),
        std::process::id(),
        Uuid::new_v4().simple(),
    );
    let tmp_path = path.with_file_name(tmp_name);
    {
        let mut f = fs::File::create(&tmp_path)?;
        f.write_all(content.as_bytes())?;
        f.sync_data()?;
    }
    fs::rename(&tmp_path, path)?;
    Ok(())
}

/// Convert a local directory path into a canonical `file://` URI suitable for
/// `lance_io::object_store::ObjectStore::from_uri`.
pub(crate) fn dir_to_file_uri(dir: &Path) -> Result<String, LanceWalError> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    Ok(format!("file://{}", abs.display()))
}

/// Compute total on-disk bytes under `path` recursively (for storage accounting).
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
