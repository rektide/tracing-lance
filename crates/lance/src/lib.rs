#![forbid(unsafe_code)]

//! Isolated retained-WAL adapter for Lance `15.0.0` (`ShardWriter` +
//! `WalTailer`) serving both Row (`trace-arrow`) and Column (`trace-column`)
//! Arrow `RecordBatch` streams.
//!
//! # Guarantees
//! - **Honest durability receipts (`receipt`):** [`LanceWalReceipt`] reports
//!   explicit [`DurabilityLevel`] (`ProcessCrashAtomic` for local `file://`
//!   atomic publication without per-entry `fdatasync`, vs. `ExternalDurable`)
//!   and monotonic `cumulative_rows` recovered across epochs.
//! - **Fail-closed writer (`writer`):** Defaults to `enable_memtable = false`
//!   for zero-copy streaming with `trace-column`, offers [`LanceWalWriter::put_detached_batch`]
//!   for opt-in live MemTable mode over capped `SoaTilePool`s, and taints the
//!   writer on any write error without issuing false receipts.
//! - **Independent producer-free reader (`reader`):** [`LanceWalReader::open`]
//!   attaches strictly from disk, enforces contiguous 1-based retained entry
//!   history `1..=highest_pos`, fails closed on missing/corrupt entries and
//!   foreign/impossible checkpoints, strips Lance's internal `_tombstone`
//!   column zero-copy, and leaves checkpoint persistence (`LanceCheckpoint::save_atomic`)
//!   strictly to the caller after verification succeeds.
//! - **Unified typed decoder (`decode`):** Both Row and Column streams decode
//!   through [`trace_arrow::decode_extra_row`] and [`trace_arrow::ExtraValueTag`]
//!   with zero legacy string-`extra` fallbacks.

pub mod decode;
pub mod error;
pub mod reader;
pub mod receipt;
pub mod writer;

pub use decode::{
    DecodeError, DecodedObservation, NormalizedKind, NormalizedObservation, TypedValue,
    decode_batches, join_parent_in_run, try_decode_batches, verify_scoped_parent_links,
};
pub use error::LanceWalError;
pub use reader::{LanceWalReader, ReplayBatch, ReplayEntry, strip_lance_internal_columns};
pub use receipt::{
    DurabilityLevel, LanceCheckpoint, LanceShardMeta, LanceWalReceipt, SHARD_META_FILENAME,
    dir_total_bytes, load_or_create_shard_meta, load_shard_meta,
};
pub use writer::{LanceWalConfig, LanceWalWriter, WriteFault};
