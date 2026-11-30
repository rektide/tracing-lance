//! Write bounded Rust tracing observations to one provisioned native Lance table.
mod capture;
mod mapping;
mod worker;

pub use capture::CaptureLayer;
pub use mapping::{FieldDiagnostic, FieldWriter, InputField, MessageMode, ObservationView, SlotError, default_opaque_field_formatter};
pub use tracing_lance_native::{
    ArchiveCoverage, ArchiveOwner, ArchivePolicy, ArchivePosition, ArchiveProgress, ArchiveReceipt, ArchiveView, CaptureId, ChangeProbe, FieldItem,
    FieldLayout, FieldValue, HotEntry, HotRead, Observation, Occurrence, RunDiscovery, RunIssue, RunRegistration, SourceId, SpanKey, TableLayout,
};
pub use worker::{Control, DropCounts, FieldCounts, ProducerConfig, Progress, PublicationCause, PublicationFailure};

use std::{
    ops::Deref,
    path::Path,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

/// One provisioned source. Multiple processes can independently start captures here.
#[derive(Clone, Debug)]
pub struct Source(tracing_lance_native::Source);

impl Source {
    pub fn create(path: impl AsRef<Path>, layout: TableLayout) -> Result<Self> {
        Ok(Self(tracing_lance_native::Source::create(path, layout)?))
    }

    pub fn open(path: impl AsRef<Path>, expected: SourceId) -> Result<Self> {
        Ok(Self(tracing_lance_native::Source::open(path, expected)?))
    }

    pub fn native(&self) -> &tracing_lance_native::Source {
        &self.0
    }

    pub fn start(&self, config: ProducerConfig) -> Result<(CaptureLayer, Control)> {
        worker::start_with(&self.0, config, None)
    }
}

impl Deref for Source {
    type Target = tracing_lance_native::Source;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] tracing_lance_native::Error),
    #[error("invalid producer configuration: {0}")]
    Invalid(&'static str),
    #[error("producer worker I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("producer worker unavailable")]
    Unavailable,
    #[error(transparent)]
    Publication(Arc<PublicationFailure>),
}

pub type Result<T> = std::result::Result<T, Error>;

fn now_us() -> Option<u64> {
    SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_micros().try_into().ok()
}
