use crate::{DIAGNOSTIC_TARGET, Mode, ReadError, Reader, Result, Start};
use tracing::{Level, event};

fn code(error: ReadError) -> &'static str {
    match error {
        ReadError::InvalidRoot => "invalid_root",
        ReadError::InvalidToken => "invalid_token",
        ReadError::InvalidRuntime => "invalid_runtime",
        ReadError::SourceMissing => "source_missing",
        ReadError::WrongGeneration => "wrong_generation",
        ReadError::RootBinding => "root_binding",
        ReadError::AheadOfTip => "ahead_of_tip",
        ReadError::InconsistentHistory => "invalid_history",
        ReadError::InvalidArchive => "invalid_archive",
        ReadError::InvalidWal => "invalid_wal",
        ReadError::SourceIo => "source_io",
        ReadError::SourceBusy => "source_busy",
    }
}

pub(crate) fn open(result: &Result<Reader>, start: Start, mode: Mode) {
    match result {
        Ok(reader) => {
            let mode = match mode {
                Mode::Once => "once",
                Mode::Follow => "follow",
            };
            let start_kind = match start {
                Start::Beginning => "beginning",
                Start::After(_) => "after",
                Start::SinceUs(_) => "since",
            };
            // The validated opening window, not a newer head seen during validation.
            let cut_ordinal = reader.window.as_ref().unwrap().head.end;
            event!(name: "reader.open", target: DIAGNOSTIC_TARGET, parent: None, Level::DEBUG, mode, start_kind, cut_ordinal);
        }
        Err(ReadError::SourceBusy) => (),
        Err(error) => event!(name: "reader.open", target: DIAGNOSTIC_TARGET, parent: None, Level::WARN, error_code = code(*error)),
    }
}

pub(crate) fn failed(operation: &'static str, error: ReadError) {
    event!(name: "reader.failed", target: DIAGNOSTIC_TARGET, parent: None, Level::WARN, operation, error_code = code(error));
}
