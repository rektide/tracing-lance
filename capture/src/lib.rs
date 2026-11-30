//! A bounded Rust tracing subscriber layer with a private local MemWAL and queryable Lance table.
mod archive;
mod capture;
#[cfg(feature = "diagnostics")]
mod diagnostic;
mod lifecycle;
#[cfg(test)]
mod qualification;
mod worker;

pub use capture::{CaptureLayer, default_opaque_field_formatter};
pub use lifecycle::initialize;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;
pub use worker::{Config, Control, DropCounts, MessageMode, Progress, start};

/// Exact `tracing` target for caller-side operation events (feature `diagnostics`).
/// Select events only, and send them to a sink independent of capture.
pub const DIAGNOSTIC_TARGET: &str = "tracing_lance::diagnostic";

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
    #[error("MemWAL: {0}")]
    Wal(#[from] tracing_lance_memwal::Error),
}
impl From<tracing_lance_history::Error> for Error {
    fn from(error: tracing_lance_history::Error) -> Self {
        use tracing_lance_history::Error as H;
        match error {
            H::InvalidRoot => Self::Invalid,
            H::Missing | H::Io => Self::Io,
            H::Archive => Self::Archive,
            H::Wal(e) => Self::Wal(e),
            H::Generation | H::Binding | H::History | H::Gap(_) => Self::History,
        }
    }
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
