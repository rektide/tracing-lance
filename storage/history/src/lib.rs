//! Workspace-internal capture format and check-only storage operations.
//! Consumers should use `tracing-lance-reader` for unified ordinal reads.

pub mod archive;
mod root;
mod row;

pub use root::{Descriptor, Floor, GateRead, Head, HotBatch, Phase, Point, Root, Seal, read_hot};
pub use row::{MAX_ROW_BYTES, MAX_SEGMENT_ROWS, TraceRow, decode_rows, encode_row};

#[derive(thiserror::Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    #[error("invalid_root")]
    InvalidRoot,
    #[error("source_missing")]
    Missing,
    #[error("wrong_generation")]
    Generation,
    #[error("root_binding")]
    Binding,
    #[error("source_io")]
    Io,
    #[error("invalid_history")]
    History,
    #[error("invalid_archive")]
    Archive,
    #[error("WAL gap: sealed segments through {0} have retired")]
    Gap(u64),
    #[error("invalid_wal: {0}")]
    Wal(#[from] tracing_lance_memwal::Error),
}

type Result<T> = std::result::Result<T, Error>;

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        match error.kind() {
            std::io::ErrorKind::NotFound => Self::Missing,
            _ => Self::Io,
        }
    }
}
