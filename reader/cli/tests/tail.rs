use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};
use tracing_lance::{Config, initialize, start};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

struct Reap(Child);
impl Drop for Reap {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(root: &Path, id: Uuid) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tracing-lance"));
    cmd.args(["tail", "--root"]).arg(root).args(["--generation", &id.to_string()]);
    cmd
}

fn contents(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(dir: &Path, root: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let p = entry.unwrap().path();
            let mut key = p.strip_prefix(root).unwrap().to_owned();
            if p.is_dir() {
                key.push("");
                files.insert(key, Vec::new());
                walk(&p, root, files);
            } else {
                files.insert(key, fs::read(p).unwrap());
            }
        }
    }
    let mut files = BTreeMap::new();
    walk(root, root, &mut files);
    files
}

fn frames(bytes: &[u8]) -> Vec<Value> {
    assert!(bytes.is_empty() || bytes.ends_with(b"\n"));
    BufReader::new(bytes).lines().map(|l| serde_json::from_str(&l.unwrap()).unwrap()).collect()
}

#[test]
fn actual_command_follows_then_resumes_after_an_accepted_frame() {
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.test-agent/reader");
    fs::create_dir_all(&scratch).unwrap();
    let d = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(scratch.canonicalize().unwrap())
        .unwrap();
    let id = Uuid::from_u128(42);
    let root = d.path().join("fixture-sensitive-name");
    initialize(&root, id).unwrap();
    let genesis = contents(&root);
    let empty = command(&root, id).arg("--once").output().unwrap();
    assert!(empty.status.success() && empty.stdout.is_empty() && empty.stderr.is_empty());
    assert_eq!(contents(&root), genesis);

    let mut child = Reap(
        command(&root, id)
            .arg("--since")
            .arg("1970-01-01T00:00:00.000000Z")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let drain = thread::spawn(move || {
        for line in BufReader::new(output).split(b'\n') {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    assert!(matches!(rx.recv_timeout(Duration::from_millis(400)), Err(mpsc::RecvTimeoutError::Timeout)));
    assert!(child.0.try_wait().unwrap().is_none());
    assert_eq!(contents(&root), genesis);

    let keep_hot = Duration::from_secs(3600);
    let mut cfg = Config::new("fixture");
    cfg.wal_flush_interval = keep_hot;
    cfg.table_write_interval = keep_hot;
    cfg.cleanup_interval = keep_hot;
    let (layer, control) = start(&root, id, cfg).unwrap();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        let s = tracing::info_span!(target:"fixture", "test span");
        let _entered = s.enter();
        tracing::info!(target:"fixture", message="synthetic secret\nsecond line", large=u64::MAX);
    });
    assert_eq!(control.flush().unwrap(), 3);
    let mut seen: Vec<Value> = Vec::new();
    for _ in 0..3 {
        let frame = rx.recv_timeout(Duration::from_secs(30)).unwrap();
        seen.extend(frames(&[frame, vec![b'\n']].concat()));
    }
    assert_eq!(seen.iter().map(|f| f["ordinal"].as_u64().unwrap()).collect::<Vec<_>>(), [1, 2, 3]);
    assert_eq!(
        seen[1]["row"]["fields_json"],
        "[[\"message\",\"synthetic secret\\nsecond line\"],[\"large\",18446744073709551615]]"
    );
    assert!(seen[1]["row"]["span_id"].is_null());
    assert_eq!(seen[1]["row"]["parent_id"], seen[0]["row"]["span_id"]);
    assert!(matches!(rx.recv_timeout(Duration::from_millis(350)), Err(mpsc::RecvTimeoutError::Timeout)));
    control.shutdown().unwrap();
    let before = contents(&root);
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    drain.join().unwrap();

    let stopped = command(&root, id)
        .args(["--once", "--after", seen[0]["after"].as_str().unwrap()])
        .output()
        .unwrap();
    assert!(stopped.status.success() && stopped.stderr.is_empty());
    assert_eq!(frames(&stopped.stdout), seen[1..]);
    assert_eq!(contents(&root), before);

    let (pipe_read, pipe_write) = std::io::pipe().unwrap();
    drop(pipe_read); // deterministically fail the first write to an OS pipe
    let broken = command(&root, id).arg("--once").stdout(pipe_write).output().unwrap();
    assert_eq!(broken.status.code(), Some(1));
    assert_eq!(broken.stderr, b"tracing-lance: output_io\n");
    assert_eq!(contents(&root), before);

    let bad = command(&root, id)
        .args(["--after", "sensitive-token", "--since", "1970-01-01T00:00:00Z"])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2));
    assert!(bad.stdout.is_empty());
    assert!(!String::from_utf8(bad.stderr).unwrap().contains("sensitive-token"));
    let missing = command(&root.join("sensitive-absent"), id).arg("--once").output().unwrap();
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(missing.stderr, b"tracing-lance: source_missing\n");
    assert_eq!(contents(&root), before);
}
