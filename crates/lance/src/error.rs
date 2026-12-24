//! Error types for the retained Lance `15.0.0` MemWAL writer and independent
//! producer-free replay reader.

use std::{fmt, io, path::PathBuf};
use uuid::Uuid;

/// Errors returned by [`crate::LanceWalWriter`] and [`crate::LanceWalReader`].
#[derive(Debug)]
pub enum LanceWalError {
    /// Invalid writer configuration (e.g. `max_memtable_size >= max_unflushed_memtable_bytes`
    /// or empty `source_id`).
    InvalidConfig(String),
    /// Caller attempted to append an empty batch set (0 rows).
    EmptyBatch,
    /// Invalid or mismatched shard metadata (`lance_wal_meta.txt`).
    InvalidMeta(String),
    /// Another live [`crate::LanceWalWriter`] already owns the exclusive
    /// directory writer lock for `dir`.
    WriterAlreadyActive { dir: PathBuf },
    /// Writer was tainted by an earlier write failure or cancelled put future
    /// and refuses all further puts until the caller explicitly reopens a fresh
    /// fenced epoch.
    Tainted,
    /// Underlying WAL publication failed (or suffered an ambiguous lost-reply
    /// error). No receipt was issued and the writer is now tainted.
    WriteFailed { detail: String },
    /// Contiguous 1-based retained WAL history has a missing entry (first,
    /// interior, or tip).
    MissingEntry {
        shard_id: Uuid,
        position: u64,
        highest: u64,
    },
    /// A retained WAL entry exists on disk but is corrupted or unreadable.
    CorruptEntry {
        shard_id: Uuid,
        position: u64,
        highest: u64,
        detail: String,
    },
    /// Supplied checkpoint belongs to a different `(source_id, shard_id)`.
    ForeignCheckpoint {
        expected_source_id: String,
        expected_shard_id: Uuid,
        actual_source_id: String,
        actual_shard_id: Uuid,
    },
    /// Supplied checkpoint has an impossible or out-of-range position/row offset,
    /// or a `cumulative_rows` total inconsistent with verified prefix data.
    InvalidCheckpoint { detail: String },
    /// Visible retained WAL is shorter than an independently supplied
    /// acknowledged [`crate::LanceWalReceipt`].
    MissingAcknowledgedSuffix {
        expected_entry_seq: u64,
        expected_cumulative_rows: u64,
        highest_visible_seq: u64,
        visible_cumulative_rows: u64,
    },
    /// Independently supplied [`crate::LanceWalReceipt`] is malformed or
    /// contradicts the verified retained WAL entry at its sequence position.
    InvalidReceipt { detail: String },
    /// Filesystem or local I/O error.
    Io(io::Error),
    /// Error propagated from Lance `15.0.0`.
    Lance(lance::Error),
    /// Error propagated from Arrow schema/batch operations.
    Arrow(arrow_schema::ArrowError),
}

impl fmt::Display for LanceWalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid Lance WAL config: {msg}"),
            Self::EmptyBatch => f.write_str("cannot put empty batch set (0 rows) into Lance WAL"),
            Self::InvalidMeta(msg) => write!(f, "invalid Lance WAL shard metadata: {msg}"),
            Self::WriterAlreadyActive { dir } => write!(
                f,
                "another Lance WAL writer is already active for directory {}",
                dir.display()
            ),
            Self::Tainted => f.write_str(
                "Lance WAL writer is tainted after a prior write failure or cancelled put; reopen a fresh epoch",
            ),
            Self::WriteFailed { detail } => {
                write!(f, "Lance WAL write failed (writer tainted): {detail}")
            }
            Self::MissingEntry {
                shard_id,
                position,
                highest,
            } => write!(
                f,
                "gap in retained Lance WAL for shard {shard_id}: missing entry at position {position} (highest={highest})"
            ),
            Self::CorruptEntry {
                shard_id,
                position,
                highest,
                detail,
            } => write!(
                f,
                "corrupt or unreadable Lance WAL entry for shard {shard_id} at position {position} (highest={highest}): {detail}"
            ),
            Self::ForeignCheckpoint {
                expected_source_id,
                expected_shard_id,
                actual_source_id,
                actual_shard_id,
            } => write!(
                f,
                "foreign Lance replay checkpoint: checkpoint is bound to (source_id={actual_source_id}, shard_id={actual_shard_id}), WAL is (source_id={expected_source_id}, shard_id={expected_shard_id})"
            ),
            Self::InvalidCheckpoint { detail } => {
                write!(f, "invalid Lance replay checkpoint: {detail}")
            }
            Self::MissingAcknowledgedSuffix {
                expected_entry_seq,
                expected_cumulative_rows,
                highest_visible_seq,
                visible_cumulative_rows,
            } => write!(
                f,
                "retained Lance WAL is missing acknowledged suffix: expected entry_seq>={expected_entry_seq} and cumulative_rows>={expected_cumulative_rows}, visible highest_seq={highest_visible_seq} and cumulative_rows={visible_cumulative_rows}"
            ),
            Self::InvalidReceipt { detail } => {
                write!(f, "invalid or contradictory Lance WAL receipt: {detail}")
            }
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Lance(e) => write!(f, "Lance MemWAL error: {e}"),
            Self::Arrow(e) => write!(f, "Arrow error: {e}"),
        }
    }
}

impl std::error::Error for LanceWalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Lance(e) => Some(e),
            Self::Arrow(e) => Some(e),
            _ => None,
        }
    }
}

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

impl From<arrow_schema::ArrowError> for LanceWalError {
    fn from(e: arrow_schema::ArrowError) -> Self {
        Self::Arrow(e)
    }
}
