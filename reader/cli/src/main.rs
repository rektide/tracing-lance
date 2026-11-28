mod wait;

use clap::{Parser, Subcommand, error::ErrorKind};
use serde::Serialize;
use std::{
    env,
    fs::File,
    io::{self, Write},
    os::fd::AsFd,
    path::PathBuf,
    process::ExitCode,
};
use tracing_lance_reader::{Mode, ReadError, Reader, ReaderOptions, Record, Start, Step, Token, TraceRow};
use uuid::Uuid;
use wait::{Monotonic, Timer, WaitMode, Waiter};

const USAGE: &str = "usage: tracing-lance tail --root ABSOLUTE_PATH --generation UUID [--since UTC_TIMESTAMP | --after TOKEN] [--once | --wait=poll | --wait=probe] [--check-archive-predecessors] [--no-reobserve-newer-head]\n";

#[derive(Parser)]
#[command(
    name = "tracing-lance",
    about = "Read sealed local tracing rows without operating the producer",
    disable_help_subcommand = true
)]
struct CommandLine {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Replay then follow a generation, as JSON Lines.
    Tail(Tail),
}

#[derive(clap::Args)]
struct Tail {
    /// Independently configured, canonical absolute source path.
    #[arg(long)]
    root: PathBuf,
    /// Independently configured, canonical generation UUID.
    #[arg(long, value_parser = generation)]
    generation: Uuid,
    /// Start at the first matching captured UTC time, then emit all later rows.
    #[arg(long, conflicts_with = "after", value_parser = parse_since, value_name = "UTC_TIMESTAMP")]
    since: Option<u64>,
    /// Resume exclusively after a generation+ordinal token.
    #[arg(long, value_name = "TOKEN")]
    after: Option<Token>,
    /// Stop at the sealed tip validated on open.
    #[arg(long)]
    once: bool,
    /// Follow wait mode: full polls (default) or timed register probes with periodic full validation.
    #[arg(long, value_enum, conflicts_with = "once")]
    wait: Option<WaitMode>,
    /// Check prior Lance receipts for the latest and floor commits on open and refresh (off by default; not an audit).
    #[arg(long)]
    check_archive_predecessors: bool,
    /// In follow, wait the normal idle interval instead of polling immediately when the gate sees a newer seal beyond an unchanged cut.
    #[arg(long)]
    no_reobserve_newer_head: bool,
}

impl Tail {
    fn reader_options(&self) -> ReaderOptions {
        ReaderOptions::default()
            .check_archive_predecessors(self.check_archive_predecessors)
            .reobserve_newer_head(!self.no_reobserve_newer_head)
    }
}

fn since_us(input: &str) -> Option<u64> {
    let b = input.as_bytes();
    if !matches!(b.len(), 20 | 22..=27) || b.last() != Some(&b'Z') {
        return None;
    }
    for (i, &byte) in b[..b.len() - 1].iter().enumerate() {
        if !match i {
            4 | 7 => byte == b'-',
            10 => byte == b'T',
            13 | 16 => byte == b':',
            19 => byte == b'.',
            _ => byte.is_ascii_digit(),
        } {
            return None;
        }
    }
    if b[17] > b'5' {
        return None;
    }
    // The validated `Z` gives a fixed UTC day length. Civil subtraction
    // avoids Timestamp's narrower range reserved for all possible offsets.
    let ts: jiff::civil::DateTime = input[..b.len() - 1].parse().ok()?;
    u64::try_from(ts.duration_since(jiff::civil::datetime(1970, 1, 1, 0, 0, 0, 0)).as_micros()).ok()
}

fn parse_since(input: &str) -> Result<u64, &'static str> {
    since_us(input).ok_or("invalid_time")
}

fn generation(input: &str) -> Result<Uuid, &'static str> {
    let id = Uuid::try_parse(input).map_err(|_| "invalid_generation")?;
    if id.is_nil() || id.as_hyphenated().encode_lower(&mut Uuid::encode_buffer()) != input {
        return Err("invalid_generation");
    }
    Ok(id)
}

#[derive(Serialize)]
struct Frame<'a> {
    generation: String,
    segment: u64,
    ordinal: u64,
    after: String,
    row: &'a TraceRow,
}

fn write_row(out: &mut impl Write, record: &Record) -> Result<(), &'static str> {
    let mut frame = serde_json::to_vec(&Frame {
        generation: record.generation().to_string(),
        segment: record.segment,
        ordinal: record.ordinal(),
        after: record.token().to_string(),
        row: &record.row,
    })
    .map_err(|_| "output_encoding")?;
    frame.push(b'\n');
    write_frame(out, &frame)
}

fn write_frame(out: &mut impl Write, frame: &[u8]) -> Result<(), &'static str> {
    out.write_all(frame).and_then(|_| out.flush()).map_err(|_| "output_io")
}

fn run(tail: Tail, mut out: impl Write, timer: &mut impl Timer) -> Result<(), String> {
    let mode = if tail.once { Mode::Once } else { Mode::Follow };
    let start = tail.after.map(Start::After).or(tail.since.map(Start::SinceUs)).unwrap_or(Start::Beginning);
    let options = tail.reader_options();
    let mut waiter = Waiter::new(mode, tail.wait.unwrap_or_default(), tail.check_archive_predecessors);
    let mut reader = loop {
        match Reader::open_with_options(&tail.root, tail.generation, start, mode, options) {
            Ok(reader) => break reader,
            Err(ReadError::SourceBusy) => waiter.contended(timer).map_err(|e| e.to_string())?,
            Err(e) => return Err(e.to_string()),
        }
    };
    waiter.reset_retry();
    loop {
        match reader.poll().map_err(|e| e.to_string())? {
            Step::Rows(page) => {
                waiter.reset_retry();
                for row in page {
                    write_row(&mut out, &row)?;
                }
            }
            Step::Progress => waiter.reset_retry(),
            Step::AtTip(_) => waiter.idle(timer, || reader.needs_poll()).map_err(|e| e.to_string())?,
            Step::Contended => waiter.contended(timer).map_err(|e| e.to_string())?,
            Step::Done(_) => return Ok(()),
        }
    }
}

fn main() -> ExitCode {
    let tail = match CommandLine::try_parse_from(env::args_os()) {
        Ok(CommandLine { command: Command::Tail(tail) }) => tail,
        Err(error) if error.kind() == ErrorKind::DisplayHelp => {
            return if io::stdout().write_all(error.to_string().as_bytes()).is_ok() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            };
        }
        Err(_) => {
            // Clap's original diagnostic may echo private argv.
            let _ = io::stderr().write_all(USAGE.as_bytes());
            return ExitCode::from(2);
        }
    };
    // Use an unbuffered duplicate of the actual stdout descriptor. On error,
    // no buffered destructor can retry an incomplete frame on this stream.
    let result = io::stdout()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|_| "output_io".to_string())
        .and_then(|fd| run(tail, File::from(fd), &mut Monotonic));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(code) => {
            let _ = writeln!(io::stderr().lock(), "tracing-lance: {code}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observation_options_are_discoverable_and_passed_to_reader() {
        let args = [
            "tracing-lance",
            "tail",
            "--root",
            "/synthetic",
            "--generation",
            "00000000-0000-0000-0000-000000000001",
        ];
        let options = |flags: &[&str]| {
            let Command::Tail(tail) = CommandLine::try_parse_from(args.into_iter().chain(flags.iter().copied())).unwrap().command;
            tail.reader_options()
        };
        assert_eq!(options(&[]), ReaderOptions::default());
        assert_eq!(
            options(&["--check-archive-predecessors"]),
            ReaderOptions::default().check_archive_predecessors(true)
        );
        assert_eq!(options(&["--no-reobserve-newer-head"]), ReaderOptions::default().reobserve_newer_head(false));
        assert_eq!(
            options(&["--check-archive-predecessors", "--no-reobserve-newer-head"]),
            ReaderOptions::default().check_archive_predecessors(true).reobserve_newer_head(false),
        );
        let help = CommandLine::try_parse_from(["tracing-lance", "tail", "--help"]).err().unwrap().to_string();
        assert!(help.contains("--check-archive-predecessors"));
        assert!(help.contains("off by default; not an audit"));
        assert!(help.contains("--no-reobserve-newer-head"));
        assert!(help.contains("In follow, wait the normal idle interval"));
        assert!(help.contains("--wait <WAIT>"));
        assert!(help.contains("possible values: poll, probe"));
    }

    #[test]
    fn captured_time_is_exact_utc() {
        for (s, us) in [
            ("1970-01-01T00:00:00Z", 0),
            ("1970-01-01T00:00:00.1Z", 100_000),
            ("1970-01-01T00:00:01.000009Z", 1_000_009),
            ("2000-02-29T00:00:00Z", 951_782_400_000_000),
            ("9999-12-31T23:59:59.999999Z", 253_402_300_799_999_999),
        ] {
            assert_eq!(since_us(s), Some(us));
        }
        for s in [
            "1969-12-31T23:59:59.999999Z",
            "1970-01-01T00:00:00+00:00",
            "1970-01-01T00:00:00.Z",
            "1970-01-01T00:00:00.1234567Z",
            "2000-02-30T00:00:00Z",
            "1900-02-29T00:00:00Z",
            "2016-12-31T23:59:60Z",
            "1970-01-01T24:00:00Z",
            "1970-01-01T00:00:00z",
            "now",
        ] {
            assert_eq!(since_us(s), None);
        }
    }

    #[test]
    fn partial_frame_is_not_retried_or_flushed() {
        #[derive(Default)]
        struct Sink(Vec<u8>, usize);
        impl Write for Sink {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.1 += 1;
                if self.1 == 1 {
                    self.0.extend_from_slice(&bytes[..3]);
                    Ok(3)
                } else {
                    Err(io::ErrorKind::BrokenPipe.into())
                }
            }
            fn flush(&mut self) -> io::Result<()> {
                panic!("flushed incomplete frame")
            }
        }
        let mut sink = Sink::default();
        assert_eq!(write_frame(&mut sink, b"{\"after\":\"token\"}\n"), Err("output_io"));
        assert_eq!(sink.0, b"{\"a");
        assert_eq!(sink.1, 2);
    }
}
