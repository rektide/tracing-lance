mod frame;

use clap::{Parser, Subcommand, error::ErrorKind};
use std::{
    env,
    fs::File,
    io::{self, Read, Write},
    os::fd::AsFd,
    path::{Path, PathBuf},
    process::ExitCode,
    thread,
};
use tracing_lance_reader::{BookParseError, Bookmark, MAX_BOOK_BYTES, Mode, Reader, SourceId, Step};
use uuid::{Uuid, Variant};

const USAGE: &str = "usage: tracing-lance tail --dataset PATH --source-id UUID [--after-file FILE] [--once]\n";

#[derive(Parser)]
#[command(
    name = "tracing-lance",
    about = "Read published observations from a native tracing dataset",
    disable_help_subcommand = true
)]
struct CommandLine {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Replay the opening cut, then follow new publications as JSON Lines.
    Tail(Tail),
}

#[derive(clap::Args)]
struct Tail {
    /// Canonical absolute path of the local dataset.
    #[arg(long, value_name = "PATH")]
    dataset: PathBuf,
    /// Independently provisioned lowercase hyphenated v4 UUID.
    #[arg(long, value_parser = parse_source_id, value_name = "UUID")]
    source_id: SourceId,
    /// Resume after a canonical consumer bookmark (read only).
    #[arg(long, value_name = "FILE")]
    after_file: Option<PathBuf>,
    /// Drain only the opening cut, without following.
    #[arg(long)]
    once: bool,
}

fn parse_source_id(text: &str) -> Result<SourceId, &'static str> {
    let id = Uuid::try_parse(text).map_err(|_| "invalid_source_id")?;
    if id.get_version_num() != 4 || id.get_variant() != Variant::RFC4122 || id.hyphenated().encode_lower(&mut Uuid::encode_buffer()) != text {
        return Err("invalid_source_id");
    }
    Ok(SourceId(id))
}

#[derive(Debug, PartialEq, Eq)]
enum TailError {
    Book(BookParseError),
    Failure(String),
}

impl TailError {
    fn failure(status: impl ToString) -> Self {
        Self::Failure(status.to_string())
    }
}

fn restore_book(path: &Path) -> Result<Bookmark, TailError> {
    let file = File::open(path).map_err(|_| TailError::failure("book_io"))?;
    parse_book_file(file)
}

fn parse_book_file(input: impl Read) -> Result<Bookmark, TailError> {
    let mut bytes = Vec::new();
    // Room for one optional LF and one excess byte. Never read an oversized
    // file to EOF, and do not trim any other whitespace.
    input
        .take(MAX_BOOK_BYTES as u64 + 2)
        .read_to_end(&mut bytes)
        .map_err(|_| TailError::failure("book_io"))?;
    let book = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
    if book.len() > MAX_BOOK_BYTES {
        return Err(TailError::Book(BookParseError::TooLarge));
    }
    let book = std::str::from_utf8(book).map_err(|_| TailError::Book(BookParseError::Syntax))?;
    book.parse().map_err(TailError::Book)
}

fn drain(reader: &mut Reader, out: &mut impl Write) -> Result<(), TailError> {
    loop {
        match reader.step().map_err(TailError::failure)? {
            Step::Rows(page) => {
                for record in page {
                    frame::write_row(out, &record).map_err(TailError::failure)?;
                }
            }
            Step::Progress => {}
            Step::Idle(wait) => thread::sleep(wait),
            Step::RunFailed(failure) => report(&failure),
            Step::Done => return Ok(()),
            Step::Partial => return Err(TailError::failure("partial")),
        }
    }
}

fn report(status: &dyn std::fmt::Display) {
    let _ = writeln!(io::stderr().lock(), "tracing-lance: {status}");
}

fn run(tail: Tail) -> Result<(), TailError> {
    let book = match &tail.after_file {
        Some(path) => restore_book(path)?,
        None => Bookmark::empty(tail.source_id),
    };
    let mode = if tail.once { Mode::Once } else { Mode::Follow };
    let mut reader = Reader::open(&tail.dataset, tail.source_id, &book, mode).map_err(TailError::failure)?;
    let mut out = stdout_file().map_err(|_| TailError::failure("output_io"))?;
    drain(&mut reader, &mut out)
}

// No line-buffer or buffered destructor that could replay an incomplete frame.
fn stdout_file() -> io::Result<File> {
    io::stdout().as_fd().try_clone_to_owned().map(File::from)
}

fn main() -> ExitCode {
    let tail = match CommandLine::try_parse_from(env::args_os()) {
        Ok(CommandLine { command: Command::Tail(tail) }) => tail,
        Err(error) if error.kind() == ErrorKind::DisplayHelp => {
            if stdout_file()
                .and_then(|mut out| frame::write_frame(&mut out, error.to_string().as_bytes()))
                .is_err()
            {
                report(&"output_io");
                return ExitCode::FAILURE;
            }
            return ExitCode::SUCCESS;
        }
        Err(_) => {
            // Clap's original diagnostic may echo private argv.
            let _ = io::stderr().write_all(USAGE.as_bytes());
            return ExitCode::from(2);
        }
    };
    match run(tail) {
        Ok(()) => ExitCode::SUCCESS,
        Err(TailError::Book(status)) => {
            report(&status);
            ExitCode::from(2)
        }
        Err(TailError::Failure(status)) => {
            report(&status);
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = "64042832-9701-4907-80fa-3c3b89c8518b";

    #[test]
    fn only_replay_follow_flags_and_canonical_source() {
        let args = ["tracing-lance", "tail", "--dataset", "/source", "--source-id", SOURCE];
        let parsed = CommandLine::try_parse_from(args.into_iter().chain(["--after-file", "state/book", "--once"])).unwrap();
        let Command::Tail(tail) = parsed.command;
        assert_eq!(tail.dataset, Path::new("/source"));
        assert_eq!(tail.source_id.to_string(), SOURCE);
        assert_eq!(tail.after_file.as_deref(), Some(Path::new("state/book")));
        assert!(tail.once);

        for legacy in ["--since", "--after", "--wait", "--root", "--generation"] {
            assert!(CommandLine::try_parse_from(args.into_iter().chain([legacy, "secret"])).is_err());
        }
        for bad in [
            SOURCE.to_uppercase(),
            SOURCE.replace('-', ""),
            SOURCE.replace("80fa", "70fa"),
            SOURCE.replace("4907", "5907"),
        ] {
            assert!(parse_source_id(&bad).is_err());
        }
    }

    #[test]
    fn book_file_allows_only_one_optional_lf_and_reads_bounded_input() {
        let canonical = format!("tlb1:{SOURCE}:");
        for ending in ["", "\n"] {
            assert_eq!(parse_book_file(format!("{canonical}{ending}").as_bytes()).unwrap().to_string(), canonical);
        }
        for ending in ["\n\n", "\r\n", " ", "\0", "\nsecret"] {
            assert_eq!(
                parse_book_file(format!("{canonical}{ending}").as_bytes()),
                Err(TailError::Book(BookParseError::Syntax))
            );
        }
        assert_eq!(parse_book_file(&b"\xff"[..]), Err(TailError::Book(BookParseError::Syntax)));
        let mut bytes = io::repeat(b'x');
        assert_eq!(parse_book_file(&mut bytes), Err(TailError::Book(BookParseError::TooLarge)));
        let exact_cap = "x".repeat(MAX_BOOK_BYTES);
        assert_eq!(
            parse_book_file(format!("{exact_cap}\n").as_bytes()),
            Err(TailError::Book(BookParseError::Version))
        );
        assert_eq!(
            parse_book_file(format!("{exact_cap}\n\n").as_bytes()),
            Err(TailError::Book(BookParseError::TooLarge))
        );
    }
}
