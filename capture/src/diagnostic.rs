use crate::{DIAGNOSTIC_TARGET, Error, Progress, Result};
use tracing::{Level, event};

fn code(error: Error) -> &'static str {
    match error {
        Error::Invalid => "invalid",
        Error::Busy => "busy",
        Error::Io => "io",
        Error::History => "history",
        Error::Archive => "archive",
        Error::Stopped => "stopped",
        Error::Wal(error) => error.code(),
    }
}

pub(crate) fn initialize(result: &Result<()>) {
    match result {
        Ok(()) => event!(name: "capture.initialize", target: DIAGNOSTIC_TARGET, parent: None, Level::DEBUG, outcome = "ok"),
        Err(error) => event!(name: "capture.initialize", target: DIAGNOSTIC_TARGET, parent: None, Level::WARN, outcome = "failed", error_code = code(*error)),
    }
}

pub(crate) fn start<T>(result: &Result<T>) {
    match result {
        Ok(_) => event!(name: "capture.start", target: DIAGNOSTIC_TARGET, parent: None, Level::DEBUG, outcome = "ok"),
        Err(error) => event!(name: "capture.start", target: DIAGNOSTIC_TARGET, parent: None, Level::WARN, outcome = "failed", error_code = code(*error)),
    }
}

pub(crate) fn flush(result: &Result<u64>) {
    match result {
        Ok(ordinal) => event!(name: "capture.flush", target: DIAGNOSTIC_TARGET, parent: None, Level::DEBUG, wal_ordinal = *ordinal),
        Err(error) => event!(name: "capture.flush", target: DIAGNOSTIC_TARGET, parent: None, Level::WARN, error_code = code(*error)),
    }
}

// Keep the live and final snapshot allowlists identical, with distinct static callsites.
macro_rules! snapshot {
    ($name:literal, $p:expr) => {{
        let Progress { enqueued, dropped, drop_reasons, wal_ordinal, table_ordinal, unmaterialized_bytes, retired_segment, maintenance_errors, wal_failed } = $p;
        event!(name: $name, target: DIAGNOSTIC_TARGET, parent: None, Level::INFO,
            enqueued, dropped, wal_ordinal, table_ordinal, unmaterialized_bytes, retired_segment, maintenance_errors, wal_failed,
            dropped_queue_full = drop_reasons.queue_full, dropped_contended = drop_reasons.contended,
            dropped_payload = drop_reasons.rejected_payload, dropped_unavailable = drop_reasons.unavailable,
            dropped_clock = drop_reasons.clock_unavailable);
    }};
}

pub(crate) fn progress(progress: Progress) {
    snapshot!("capture.progress", progress);
}

pub(crate) fn shutdown(result: &Result<Progress>) {
    match result {
        Ok(progress) => snapshot!("capture.shutdown", *progress),
        Err(error) => event!(name: "capture.shutdown", target: DIAGNOSTIC_TARGET, parent: None, Level::WARN, error_code = code(*error)),
    }
}
