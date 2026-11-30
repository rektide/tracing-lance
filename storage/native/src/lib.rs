//! Shared local source binding and observation format for native tracing-lance.
mod archive;
mod read_metrics;
mod source;
mod wal;
mod wire;
#[cfg(feature = "read-diagnostics")]
pub use read_metrics::ReadMetrics;

pub use archive::{
    ArchiveCoverage, ArchiveOwner, ArchivePolicy, ArchivePosition, ArchiveProgress, ArchiveReceipt, ArchiveShardError, ArchiveView, RECEIPT_KEY,
};
pub use source::{ChangeProbe, Source};
pub use wal::{ExtentSample, HotEntry, HotRead, RunDiscovery, RunIssue, RunRegistration};
pub use wire::{FieldItem, FieldLayout, FieldValue, MAX_BYTES, MAX_FIELD_NAME, MAX_FIELDS, MAX_PAYLOAD, MAX_TEXT, Observation, TableLayout};

use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;
use uuid::Uuid;

macro_rules! id {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Uuid);
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
        impl std::str::FromStr for $name {
            type Err = uuid::Error;
            fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
                s.parse().map(Self)
            }
        }
    };
}
id!(SourceId);
id!(CaptureId);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Occurrence {
    pub capture_id: CaptureId,
    pub producer_seq: NonZeroU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpanKey {
    pub capture_id: CaptureId,
    pub span_id: NonZeroU64,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid configuration or binding: {0}")]
    Invalid(String),
    #[error("native trace integrity: {0}")]
    Integrity(String),
    #[error("maintenance owner busy")]
    Busy,
    #[error("native directory visit limit exceeded")]
    SampleLimit,
    #[error("local I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("Lance: {0}")]
    Lance(#[from] lance::Error),
    #[error("Arrow: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

pub(crate) fn integrity(message: impl Into<String>) -> Error {
    Error::Integrity(message.into())
}
