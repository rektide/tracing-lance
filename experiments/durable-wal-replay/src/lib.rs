#![deny(unsafe_code)]

//! Step 4: Truth-telling durable WAL sinks (`lance 14.0.3` MemWAL & checksummed
//! framed Arrow IPC WAL), producer-free symbolic verification, real multi-process
//! `SIGKILL` crash-and-replay proofs, and storage vs. collection benchmarks.

pub mod ipc_wal;
pub mod lance_wal;
pub mod verify;
pub mod workload;

use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
use trace_arrow::KnownKey;
use uuid::Uuid;

/// Explicit durability acknowledgement returned ONLY AFTER the underlying WAL
/// commit (`ShardWriter::put` or framed IPC write + optional `sync_data`) has
/// completed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableReceipt {
    pub source_id: String,
    pub shard_id: String,
    pub epoch: u64,
    pub entry_seq: u64,
    pub rows_in_entry: usize,
    pub cumulative_rows: u64,
}

impl DurableReceipt {
    /// Format as a single parseable `RECEIPT ...` stdout line.
    pub fn to_kv_line(&self) -> String {
        format!(
            "RECEIPT source_id={} shard_id={} epoch={} entry_seq={} rows_in_entry={} cumulative_rows={}",
            self.source_id,
            self.shard_id,
            self.epoch,
            self.entry_seq,
            self.rows_in_entry,
            self.cumulative_rows,
        )
    }

    /// Parse a `RECEIPT ...` line emitted by `writer_app`.
    pub fn from_kv_line(line: &str) -> Option<Self> {
        let rest = line.trim().strip_prefix("RECEIPT ")?;
        let mut source_id = None;
        let mut shard_id = None;
        let mut epoch = None;
        let mut entry_seq = None;
        let mut rows_in_entry = None;
        let mut cumulative_rows = None;

        for token in rest.split_whitespace() {
            let (k, v) = token.split_once('=')?;
            match k {
                "source_id" => source_id = Some(v.to_owned()),
                "shard_id" => shard_id = Some(v.to_owned()),
                "epoch" => epoch = v.parse().ok(),
                "entry_seq" => entry_seq = v.parse().ok(),
                "rows_in_entry" => rows_in_entry = v.parse().ok(),
                "cumulative_rows" => cumulative_rows = v.parse().ok(),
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
        })
    }
}

/// Exact 5 promoted known keys yielding the self-contained 13-column
/// `ArrowProcessor` schema verified natively with `lance = "=14.0.3"`:
/// `timestamp`, `stamp`, `related`, `origin_thread`, `kind`, `callsite`,
/// `level`, `status`, `delta`, `latency_ms`, `ok`, `route`, `extra`.
pub fn standard_known_keys() -> [KnownKey; 5] {
    [
        KnownKey::u64("status"),
        KnownKey::i64("delta"),
        KnownKey::f64("latency_ms"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
    ]
}

/// Exact 5 promoted known keys matching `per-cpu-soa-pipeline`'s HTTP workload
/// (`status`, `latency_us`, `ok`, `route`, `user`), also yielding a 13-column
/// self-contained `ArrowProcessor` schema for Row vs. Column storage benchmarks.
pub fn http_known_keys() -> [KnownKey; 5] {
    [
        KnownKey::u64("status"),
        KnownKey::u64("latency_us"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
        KnownKey::dict_str("user"),
    ]
}

/// RAII scratch directory under `<repo_root>/.test-agent/durable-wal-replay/<unique>/`
/// that automatically removes itself on drop so zero stale files remain and
/// `/tmp` / `/tmp/opencode` are never touched.
#[derive(Debug)]
pub struct TempScratchDir {
    path: PathBuf,
    parent_root: PathBuf,
}

impl TempScratchDir {
    pub fn new(prefix: &str) -> io::Result<Self> {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let repo_root = manifest_dir
            .parent()
            .and_then(Path::parent)
            .unwrap_or(manifest_dir);
        let parent_root = repo_root.join(".test-agent").join("durable-wal-replay");
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let uid = Uuid::new_v4().simple().to_string();
        let dir_name = format!("{prefix}-{}-{n}-{}", std::process::id(), &uid[..8]);
        let path = parent_root.join(dir_name);
        fs::create_dir_all(&path)?;
        Ok(Self { path, parent_root })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
        // Clean up empty parent scratch folder if no concurrent tests are active.
        let _ = fs::remove_dir(&self.parent_root);
    }
}

/// Atomically persist small UTF-8 control/checkpoint files via sibling temp file
/// + rename so readers never observe a half-written checkpoint.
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
        use std::io::Write as _;
        let mut f = fs::File::create(&tmp_path)?;
        f.write_all(content.as_bytes())?;
        f.sync_data()?;
    }
    fs::rename(&tmp_path, path)?;
    Ok(())
}
