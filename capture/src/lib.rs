//! A bounded Rust tracing subscriber layer with a private local MemWAL and queryable Lance table.
mod archive;
mod capture;
mod lifecycle;
#[cfg(test)]
mod qualification;
mod worker;

pub use capture::{CaptureLayer, TraceRow};
pub use lifecycle::{HotBatch, initialize, read_hot};
use std::time::{SystemTime, UNIX_EPOCH};
pub use uuid::Uuid;
pub use worker::{Config, Control, Progress, start};

#[derive(thiserror::Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    #[error("invalid config or root")]
    Invalid,
    #[error("owner busy")]
    Busy,
    #[error("local storage error")]
    Io,
    #[error("inconsistent storage history")]
    History,
    #[error("archive unavailable or unverified")]
    Archive,
    #[error("worker stopped; verify durable prefix")]
    Stopped,
    #[error("WAL gap: sealed segments through {0} have retired")]
    Gap(u64),
    #[error("MemWAL: {0}")]
    Wal(#[from] tracing_lance_memwal::Error),
}
impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}
type Result<T> = std::result::Result<T, Error>;
fn now_us() -> Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| d.as_micros().try_into().ok())
        .ok_or(Error::Invalid)
}
