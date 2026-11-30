//! The same libtest binary plays every role. Only the provisioned source ID
//! and path go into a witness process; capture IDs flow out after discovery.
#![cfg(target_os = "linux")]

#[path = "native_process/archive.rs"]
mod archive;
#[path = "native_process/fixture.rs"]
mod fixture;
#[path = "native_process/pipe.rs"]
mod pipe;
#[path = "native_process/wal.rs"]
mod wal;

use pipe::{ChildRole, Gate, reply};
use std::{
    env, fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tracing_lance::{Source, SourceId, TableLayout};

const ROLE: &str = "TRACING_LANCE_NATIVE_TEST_ROLE";
const PATH: &str = "TRACING_LANCE_NATIVE_TEST_PATH";
const SOURCE: &str = "TRACING_LANCE_NATIVE_TEST_SOURCE";
const DEADLINE: Duration = Duration::from_secs(90);
const IDLE_READ: Duration = Duration::from_millis(10);

fn scratch() -> tempfile::TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/native-process");
    fs::create_dir_all(&root).unwrap();
    tempfile::tempdir_in(root.canonicalize().unwrap()).unwrap()
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
}

fn first_producer(dir: &Path, layout: TableLayout, role: &'static str) -> (PathBuf, SourceId, ChildRole, String) {
    // The public API deliberately permits a drop on WAL queue-lock contention,
    // even with one emitter. An open or enter cannot be retried in place. Only
    // in that case, retry setup at a fresh source *before* any observer joins.
    let deadline = std::time::Instant::now() + DEADLINE;
    for attempt in 0..16 {
        assert!(std::time::Instant::now() < deadline, "fixture admission deadline");
        let path = dir.join(format!("attempt-{attempt}.lance"));
        let id = Source::create(&path, layout.clone()).unwrap().id();
        let child = ChildRole::spawn(role, &path, id);
        let run = child.receive("ready");
        if run != "contended" {
            return (path, id, child, run);
        }
        child.finish();
    }
    panic!("could not admit every fixture callback in 16 isolated attempts");
}

#[test]
fn independent_producers_and_late_joiner_in_native_wal() {
    let dir = scratch();
    let (path, id, mut a, run_a) = first_producer(dir.path(), TableLayout::default(), "producer-a");
    let mut observer = ChildRole::spawn("wal-observer", &path, id);
    observer.send("a-only");
    observer.expect("a-only", &run_a);

    // B is not even exec'd until a storage-only observer has accepted A.
    // Release both writers before awaiting the durability acknowledgements.
    let mut b = ChildRole::spawn("producer-b", &path, id);
    a.send("hot");
    let run_b = b.receive("ready");
    assert_ne!(run_a, run_b);
    a.expect("hot", "");
    observer.send("both");
    assert_eq!(observer.receive("both"), run_b);

    // A's application is parked on a pipe with its span and writer still
    // held. B publishes with A parked, and again after A is killed.
    a.send("pause");
    let final_a: usize = a.receive("paused").parse().unwrap();
    b.send("while-a-paused");
    b.expect("flushed", "");
    observer.send("a-paused");
    observer.send(&final_a.to_string());
    observer.expect("a-paused", "");
    a.assert_live();
    a.kill();

    b.send("after-a-killed");
    b.expect("flushed", "");
    observer.send("a-killed");
    observer.expect("a-killed", "");
    b.send("stop");
    b.expect("stopped", "");
    b.finish();
    observer.send("b-stopped");
    observer.expect("b-stopped", "");
    observer.finish();
}

#[test]
fn independent_archive_and_late_catalog_discovery_with_jsonb() {
    let dir = scratch();
    let (path, id, mut a, run_a) = first_producer(dir.path(), TableLayout::tagged_jsonb(), "archive-a");
    let before = ChildRole::spawn("catalog-before", &path, id);
    before.finish();

    let mut owner = ChildRole::spawn("archive-owner", &path, id);
    owner.expect("owner-ready", "");
    // C starts and stops entirely between the catalog observers. No run IDs
    // go to either observer, or to the archive owner.
    let c = ChildRole::spawn("producer-c", &path, id);
    let pid_c = c.pid();
    let run_c = c.receive("stopped");
    c.finish();
    assert_ne!(run_a, run_c);

    owner.send("step-live");
    owner.expect("reclaimed-c", &format!("{run_c} {pid_c}"));
    a.assert_live();
    a.kill();
    owner.send("step-quiesced");
    owner.expect("reclaimed-a", &run_a);
    owner.finish();

    let after = ChildRole::spawn("catalog-after", &path, id);
    after.expect("late-c", &format!("{run_c} {pid_c}"));
    after.finish();
}

#[test]
#[ignore = "exec-only fixture entrypoint"]
fn native_process_child() {
    let Ok(role) = env::var(ROLE) else { return };
    let path = env::var_os(PATH).unwrap();
    let id: SourceId = env::var(SOURCE).unwrap().parse().unwrap();
    let source = Source::open(Path::new(&path), id).unwrap();
    let mut gate = Gate::new();
    match role.as_str() {
        "producer-a" => fixture::producer_a(&source, &mut gate),
        "producer-b" => fixture::producer_b(&source, &mut gate),
        "wal-observer" => wal::observe_fan_in(&source, &mut gate),
        "archive-a" => fixture::archive_a(&source, &mut gate),
        "producer-c" => fixture::producer_c(&source),
        "archive-owner" => archive::owner(&source, &mut gate),
        "catalog-before" => archive::catalog_before(&source),
        "catalog-after" => archive::catalog_after(&source),
        _ => panic!("unknown native fixture role {role:?}"),
    }
    reply("done", "");
}
