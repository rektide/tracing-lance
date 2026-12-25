//! Retained-WAL writer wrapping Lance `15.0.0` `ShardWriter`.
//!
//! Guarantees:
//! - Default `enable_memtable = false` for safe zero-copy streaming with
//!   `trace-column` (`SoaTilePool`), with opt-in `enable_memtable = true` and
//!   [`LanceWalWriter::put_detached_batch`] for bounded pools feeding a live
//!   Lance MemTable.
//! - Monotonic `cumulative_rows` continuity across writer epochs by scanning
//!   and validating existing retained WAL entries on reopen.
//! - Fail-closed tainting: any `ShardWriter::put` error (or injected write
//!   fault) marks the writer tainted, withholds any receipt, and rejects all
//!   subsequent puts until the caller explicitly reopens a fresh fenced epoch.

use crate::{
    error::LanceWalError,
    reader::{scan_retained_wal_summary, scan_retained_wal_tail},
    receipt::{
        DirWriterLock, DurabilityLevel, LanceWalReceipt, dir_to_file_uri,
        load_or_create_shard_meta, record_epoch_run, validate_capture_run_id,
        validate_shard_meta_inputs,
    },
};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use lance::dataset::mem_wal::{ShardWriter, ShardWriterConfig};
use lance_io::object_store::ObjectStore;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

/// Configuration for [`LanceWalWriter`].
#[derive(Clone, Debug)]
pub struct LanceWalConfig {
    /// Lance MemWAL `dir_id` subdirectory namespace. Defaults to `""` (the
    /// standard `_mem_wal` layout).
    pub dir_id: String,
    /// Whether to maintain an active in-memory Lance MemTable alongside the WAL.
    ///
    /// Defaults to `false` so zero-copy streaming batches from `trace-column`
    /// (`SoaTilePool`) release their `TileGuard` pins immediately after WAL
    /// publication. Set to `true` only when live MemTable retention is needed
    /// (and pair with [`LanceWalWriter::put_detached_batch`] when feeding from
    /// a capped `SoaTilePool`).
    pub enable_memtable: bool,
    /// Maximum active MemTable rows before background freeze.
    pub max_memtable_rows: usize,
    /// Maximum active MemTable bytes before background freeze.
    /// Validated strictly `< max_unflushed_memtable_bytes` on open.
    pub max_memtable_size: usize,
    /// Maximum unflushed MemTable / pending WAL queue bytes before backpressure.
    pub max_unflushed_memtable_bytes: usize,
    /// Soft byte trigger before flushing WAL entries. Defaults to `1` so every
    /// `put` persists immediately to a WAL entry without waiting for
    /// `max_wal_flush_interval`.
    pub max_wal_buffer_size: usize,
    /// Periodic WAL flush ticker required by `lance 15.0.0` when
    /// `durable_write = true`.
    pub max_wal_flush_interval: Duration,
    /// Logical capture run identifier scoping 64-bit `(stamp, related)` join
    /// keys across process restarts and writer epochs.
    ///
    /// When empty (the default), [`LanceWalWriter::open`] uses any
    /// `ringweave:capture_run_id` stamped on `schema.metadata()`, or mints a
    /// fresh UUID v4 per open. Set explicitly via [`Self::with_capture_run_id`]
    /// so one logical capture spanning multiple writer epochs shares the same
    /// run scope.
    pub capture_run_id: String,
}

impl Default for LanceWalConfig {
    fn default() -> Self {
        Self {
            dir_id: String::new(),
            enable_memtable: false,
            max_memtable_rows: 1_000_000,
            max_memtable_size: 256 * 1024 * 1024,
            max_unflushed_memtable_bytes: 1024 * 1024 * 1024,
            max_wal_buffer_size: 1,
            max_wal_flush_interval: Duration::from_millis(5),
            capture_run_id: String::new(),
        }
    }
}

impl LanceWalConfig {
    /// Set an explicit logical `capture_run_id` for this writer epoch so a
    /// single capture spanning multiple writer epochs shares one run scope.
    pub fn with_capture_run_id(mut self, id: impl Into<String>) -> Self {
        self.capture_run_id = id.into();
        self
    }

    /// Validate configuration invariants before opening a Lance `ShardWriter`.
    pub fn validate(&self) -> Result<(), LanceWalError> {
        if self.max_memtable_rows == 0 {
            return Err(LanceWalError::InvalidConfig(
                "max_memtable_rows must be > 0".into(),
            ));
        }
        if self.max_memtable_size == 0 {
            return Err(LanceWalError::InvalidConfig(
                "max_memtable_size must be > 0".into(),
            ));
        }
        if self.max_memtable_size >= self.max_unflushed_memtable_bytes {
            return Err(LanceWalError::InvalidConfig(format!(
                "max_memtable_size ({}) must be strictly less than max_unflushed_memtable_bytes ({})",
                self.max_memtable_size, self.max_unflushed_memtable_bytes
            )));
        }
        if self.max_wal_buffer_size == 0 {
            return Err(LanceWalError::InvalidConfig(
                "max_wal_buffer_size must be > 0".into(),
            ));
        }
        if self.max_wal_flush_interval.is_zero() {
            return Err(LanceWalError::InvalidConfig(
                "max_wal_flush_interval must be non-zero".into(),
            ));
        }
        if !self.capture_run_id.is_empty() {
            validate_capture_run_id(&self.capture_run_id)?;
        }
        Ok(())
    }
}

/// Deterministic fault-injection mode for verifying fail-closed tainting and
/// lost-reply handling (`G1`).
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteFault {
    /// Fail before publishing to the WAL (0 physical copies written).
    BeforePublish,
    /// Publish to the WAL, then simulate an ambiguous lost-reply error before
    /// returning a receipt (1 physical copy written, 0 false receipts).
    AfterPublish,
}

/// Serial retained-WAL writer wrapping Lance `15.0.0`'s `ShardWriter`.
pub struct LanceWalWriter {
    dir: PathBuf,
    uri: String,
    source_id: String,
    shard_id: Uuid,
    dir_id: String,
    capture_run_id: String,
    enable_memtable: bool,
    durability: DurabilityLevel,
    writer: Option<ShardWriter>,
    cumulative_rows: u64,
    tainted: bool,
    dir_lock: Option<DirWriterLock>,
}

impl LanceWalWriter {
    /// Open (or reopen as the next fenced epoch) a retained Lance MemWAL shard
    /// in `dir`.
    ///
    /// Acquires exclusive local-directory writer ownership (`DirWriterLock`)
    /// BEFORE creating/reading `lance_wal_meta.txt`, scanning retained entries,
    /// or opening `ShardWriter`. When reopening an existing WAL directory,
    /// validates contiguous retained entries `1..=highest_pos` and recovers the
    /// exact prior `cumulative_rows` from disk so receipts remain strictly
    /// monotonic across epochs.
    pub async fn open(
        dir: &Path,
        source_id: impl Into<String>,
        schema: SchemaRef,
        opts: LanceWalConfig,
    ) -> Result<Self, LanceWalError> {
        opts.validate()?;
        let source_id = source_id.into();
        validate_shard_meta_inputs(&source_id, &opts.dir_id)?;
        let capture_run_id = if !opts.capture_run_id.is_empty() {
            opts.capture_run_id.clone()
        } else if let Some(schema_run) = schema
            .metadata()
            .get(trace_arrow::CAPTURE_RUN_METADATA_KEY)
            .filter(|s| !s.is_empty())
        {
            validate_capture_run_id(schema_run)?;
            schema_run.clone()
        } else {
            Uuid::new_v4().to_string()
        };

        // 1. Serialize local directory ownership before creating identity or
        //    scanning retained WAL entries.
        let dir_lock = DirWriterLock::acquire(dir)?;

        // 2. Load existing or exclusively create initial shard identity.
        let mut meta = load_or_create_shard_meta(dir, &source_id, &opts.dir_id)?;
        let shard_id = meta.shard_id;
        let uri = dir_to_file_uri(dir)?;

        // 3. Validate existing retained WAL entries before fencing so missing
        //    or corrupt history fails closed without writing a fence sentinel.
        let prior = scan_retained_wal_summary(&uri, &opts.dir_id, shard_id).await?;
        let (store, base_path) = ObjectStore::from_uri(&uri).await?;

        let mut cfg = ShardWriterConfig::new(shard_id)
            .with_durable_write(true)
            .with_max_wal_buffer_size(opts.max_wal_buffer_size)
            .with_max_wal_flush_interval(opts.max_wal_flush_interval)
            .with_max_memtable_rows(opts.max_memtable_rows)
            .with_max_memtable_size(opts.max_memtable_size)
            .with_max_unflushed_memtable_bytes(opts.max_unflushed_memtable_bytes)
            .with_enable_memtable(opts.enable_memtable)
            .with_stats_log_interval(None);
        cfg.dir_id = opts.dir_id.clone();

        let writer =
            ShardWriter::open(store, base_path, uri.clone(), cfg, schema, vec![]).await?;

        // Reconcile any tail entries published before the new epoch fence took
        // effect while still holding the exclusive directory lock.
        let post = match scan_retained_wal_tail(&uri, &opts.dir_id, shard_id, prior).await {
            Ok(summary) => summary,
            Err(err) => {
                let _ = writer.abort().await;
                return Err(err);
            }
        };

        // Record this epoch's logical `capture_run_id` atomically in
        // `lance_wal_meta.txt` while holding `DirWriterLock`.
        if let Err(err) = record_epoch_run(dir, &mut meta, writer.epoch(), &capture_run_id) {
            let _ = writer.abort().await;
            return Err(err);
        }

        Ok(Self {
            dir: dir.to_path_buf(),
            uri,
            source_id: meta.source_id,
            shard_id,
            dir_id: opts.dir_id,
            capture_run_id,
            enable_memtable: opts.enable_memtable,
            durability: DurabilityLevel::ProcessCrashAtomic,
            writer: Some(writer),
            cumulative_rows: post.cumulative_rows,
            tainted: false,
            dir_lock: Some(dir_lock),
        })
    }

    fn shard_writer(&self) -> &ShardWriter {
        self.writer
            .as_ref()
            .expect("LanceWalWriter holds an active ShardWriter until close/abort/drop")
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn source_id(&self) -> &str {
        &self.source_id
    }

    pub fn shard_id(&self) -> Uuid {
        self.shard_id
    }

    pub fn dir_id(&self) -> &str {
        &self.dir_id
    }

    pub fn capture_run_id(&self) -> &str {
        &self.capture_run_id
    }

    pub fn epoch(&self) -> u64 {
        self.shard_writer().epoch()
    }

    pub fn cumulative_rows(&self) -> u64 {
        self.cumulative_rows
    }

    pub fn durability(&self) -> DurabilityLevel {
        self.durability
    }

    pub fn enable_memtable(&self) -> bool {
        self.enable_memtable
    }

    pub fn is_tainted(&self) -> bool {
        self.tainted
    }

    /// Publish one `RecordBatch` to the retained WAL and return
    /// [`LanceWalReceipt`] strictly AFTER `ShardWriter::put(...)` completes.
    ///
    /// Zero-copy when `enable_memtable == false` (or for Row `ArrowProcessor`
    /// batches). If feeding a capped `trace_column::SoaTilePool` into a live
    /// MemTable (`enable_memtable == true`), prefer [`Self::put_detached_batch`].
    pub async fn put_batch(&mut self, batch: RecordBatch) -> Result<LanceWalReceipt, LanceWalError> {
        self.put_batches(vec![batch]).await
    }

    /// Deep-copy `batch` into standalone Arrow buffers via
    /// [`trace_column::detach_record_batch`] and publish it to the retained WAL.
    ///
    /// Severs any `trace_column::SoaTilePool` `TileGuard` pins before handing
    /// the batch to Lance so capped Column pools never stall when
    /// `enable_memtable == true`.
    pub async fn put_detached_batch(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<LanceWalReceipt, LanceWalError> {
        self.put_detached_batches(std::slice::from_ref(batch)).await
    }

    /// Deep-copy a slice of `RecordBatch`es into standalone Arrow buffers via
    /// [`trace_column::detach_record_batch`] and publish them together as a
    /// single retained WAL entry.
    ///
    /// Severs all `trace_column::SoaTilePool` `TileGuard` pins before handing
    /// the batches to Lance so grouped capped Column pools never stall when
    /// `enable_memtable == true`.
    pub async fn put_detached_batches(
        &mut self,
        batches: &[RecordBatch],
    ) -> Result<LanceWalReceipt, LanceWalError> {
        if self.tainted {
            return Err(LanceWalError::Tainted);
        }
        let rows_in_entry: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows_in_entry == 0 {
            return Err(LanceWalError::EmptyBatch);
        }
        let detached: Vec<RecordBatch> = batches
            .iter()
            .map(trace_column::detach_record_batch)
            .collect();
        self.put_batches(detached).await
    }

    /// Publish one or more `RecordBatch`es in a single `ShardWriter::put(...)`
    /// call and return [`LanceWalReceipt`] strictly AFTER publication finishes.
    ///
    /// On any error from `ShardWriter::put`, marks this writer tainted,
    /// withholds any receipt, and refuses all subsequent puts until a fresh
    /// fenced epoch is opened.
    pub async fn put_batches(
        &mut self,
        batches: Vec<RecordBatch>,
    ) -> Result<LanceWalReceipt, LanceWalError> {
        if self.tainted {
            return Err(LanceWalError::Tainted);
        }
        let rows_in_entry: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows_in_entry == 0 {
            return Err(LanceWalError::EmptyBatch);
        }

        // Mark tainted BEFORE awaiting `ShardWriter::put` so dropping or
        // cancelling this future at any await point leaves the writer tainted
        // and prevents false undercounted receipts on later puts.
        self.tainted = true;

        if let Err(err) = self.shard_writer().put(batches).await {
            return Err(LanceWalError::WriteFailed {
                detail: err.to_string(),
            });
        }

        let next_pos = self.shard_writer().wal_stats().next_wal_entry_position;
        let entry_seq = next_pos.saturating_sub(1).max(1);
        self.cumulative_rows = self.cumulative_rows.saturating_add(rows_in_entry as u64);
        self.tainted = false;

        Ok(LanceWalReceipt {
            source_id: self.source_id.clone(),
            shard_id: self.shard_id,
            epoch: self.shard_writer().epoch(),
            entry_seq,
            rows_in_entry,
            cumulative_rows: self.cumulative_rows,
            durability: self.durability,
            capture_run_id: self.capture_run_id.clone(),
        })
    }

    /// Deterministic fault-injection hook for verifying fail-closed tainting
    /// and lost-reply recovery (`G1`) in qualification tests.
    #[doc(hidden)]
    pub async fn put_batch_with_fault(
        &mut self,
        batch: RecordBatch,
        fault: WriteFault,
    ) -> Result<LanceWalReceipt, LanceWalError> {
        if self.tainted {
            return Err(LanceWalError::Tainted);
        }
        if batch.num_rows() == 0 {
            return Err(LanceWalError::EmptyBatch);
        }
        self.tainted = true;
        match fault {
            WriteFault::BeforePublish => Err(LanceWalError::WriteFailed {
                detail: "injected write failure before WAL publish".into(),
            }),
            WriteFault::AfterPublish => {
                if let Err(err) = self.shard_writer().put(vec![batch]).await {
                    return Err(LanceWalError::WriteFailed {
                        detail: format!("underlying write error during injected fault: {err}"),
                    });
                }
                Err(LanceWalError::WriteFailed {
                    detail: "injected lost-reply error after WAL publish".into(),
                })
            }
        }
    }

    /// Gracefully close the underlying `ShardWriter`.
    ///
    /// If the writer is tainted, aborts the underlying `ShardWriter` instead of
    /// flushing any pending state and returns [`LanceWalError::Tainted`].
    pub async fn close(mut self) -> Result<(), LanceWalError> {
        let writer = self.writer.take();
        let dir_lock = self.dir_lock.take();
        let tainted = self.tainted;
        let Some(writer) = writer else {
            drop(dir_lock);
            return Ok(());
        };
        if tainted {
            let res = writer.abort().await;
            drop(dir_lock);
            res?;
            return Err(LanceWalError::Tainted);
        }
        let res = writer.close().await;
        drop(dir_lock);
        res?;
        Ok(())
    }

    /// Abort the underlying `ShardWriter` immediately without flushing pending
    /// MemTable or WAL buffers.
    pub async fn abort(mut self) -> Result<(), LanceWalError> {
        let writer = self.writer.take();
        let dir_lock = self.dir_lock.take();
        if let Some(writer) = writer {
            let res = writer.abort().await;
            drop(dir_lock);
            res?;
        } else {
            drop(dir_lock);
        }
        Ok(())
    }
}

impl Drop for LanceWalWriter {
    fn drop(&mut self) {
        let Some(writer) = self.writer.take() else {
            return;
        };
        let lock = self.dir_lock.take();
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| {
                    handle.block_on(async move {
                        let _ = writer.abort().await;
                        drop(lock);
                    });
                });
            }
            Ok(handle) => {
                // On a current-thread Tokio runtime, `block_in_place` is not
                // available. Keep `DirWriterLock` held inside the spawned
                // cleanup task until `writer.abort().await` finishes stopping
                // the background flusher so no immediate reopen can race Epoch 1.
                handle.spawn(async move {
                    let _ = writer.abort().await;
                    drop(lock);
                });
            }
            Err(_) => {
                if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    rt.block_on(async move {
                        let _ = writer.abort().await;
                        drop(lock);
                    });
                } else {
                    drop(writer);
                    drop(lock);
                }
            }
        }
    }
}
