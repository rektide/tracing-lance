use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};
use tracing_lance_native::Source;
use tracing_lance_reader::{CaptureId, SourceId};

const OTHER: &str = "64042832-9701-4907-80fa-3c3b89c8518b";
const RUN: &str = "b1032134-fc7e-4aff-9cc3-9c89d36126f8";

fn command(dataset: &Path, expected: SourceId) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tracing-lance"));
    command
        .args(["tail", "--dataset"])
        .arg(dataset)
        .args(["--source-id", &expected.to_string(), "--once"]);
    command
}

fn scratch() -> tempfile::TempDir {
    let tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.test-agent/tmp");
    fs::create_dir_all(&tmp).unwrap();
    tempfile::tempdir_in(tmp.canonicalize().unwrap()).unwrap()
}

fn check(output: Output, exit: i32, stderr: &str) {
    assert_eq!(output.status.code(), Some(exit), "{:?}", String::from_utf8_lossy(&output.stderr));
    assert!(output.stdout.is_empty());
    assert_eq!(output.stderr, stderr.as_bytes());
}

#[test]
fn distinguishes_cli_syntax_book_syntax_io_binding_and_partial_without_leaking_input() {
    let root = scratch();
    let dataset = root.path().join("private-dataset-path");
    let source = Source::create(&dataset, Default::default()).unwrap();
    let id = source.id();
    let book = root.path().join("private-book-path");

    let output = command(&dataset, id).args(["--private-flag", "private-argument"]).output().unwrap();
    check(
        output,
        2,
        "usage: tracing-lance tail --dataset PATH --source-id UUID [--after-file FILE] [--once]\n",
    );
    let tail = || command(&dataset, id).arg("--after-file").arg(&book).output().unwrap();
    check(tail(), 1, "tracing-lance: book_io\n");
    fs::write(&book, format!("tlb1:{id}:private-book-contents")).unwrap();
    check(tail(), 2, "tracing-lance: invalid_book_syntax\n");
    fs::write(&book, format!("tlb1:{OTHER}:\n")).unwrap();
    check(tail(), 1, "tracing-lance: foreign_bookmark\n");

    let canonical = format!("tlb1:{id}:\n");
    fs::write(&book, &canonical).unwrap();
    check(tail(), 0, "");
    assert_eq!(fs::read_to_string(&book).unwrap(), canonical);

    let run: CaptureId = RUN.parse().unwrap();
    let unknown = format!("tlb1:{id}:{run}=1");
    fs::write(&book, &unknown).unwrap();
    check(tail(), 1, &format!("tracing-lance: unknown_run {run}\ntracing-lance: partial\n"));
    assert_eq!(fs::read_to_string(book).unwrap(), unknown);
}

#[test]
fn help_is_the_only_successful_non_replay_text() {
    let output = Command::new(env!("CARGO_BIN_EXE_tracing-lance")).args(["tail", "--help"]).output().unwrap();
    assert!(output.status.success() && output.stderr.is_empty());
    let text = String::from_utf8(output.stdout).unwrap();
    for flag in ["--dataset <PATH>", "--source-id <UUID>", "--after-file <FILE>", "--once"] {
        assert!(text.contains(flag), "missing {flag}");
    }
    for removed in ["--root", "--generation", "--wait", "--since"] {
        assert!(!text.contains(removed));
    }
}
