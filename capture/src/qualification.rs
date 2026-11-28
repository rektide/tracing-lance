use super::*;
use arrow_array::{RecordBatch, cast::AsArray, types::UInt64Type};
use std::os::unix::{fs::PermissionsExt, process::ExitStatusExt};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};
use tracing_subscriber::prelude::*;

const TEN: Duration = Duration::from_millis(10);
const HOUR: Duration = Duration::from_secs(3600);
fn config() -> Config {
    let mut c = Config::new("demo");
    c.wal_flush_interval = TEN;
    c.table_write_interval = TEN;
    c.cleanup_interval = TEN;
    c.wal_retention = HOUR;
    c
}
fn scratch() -> tempfile::TempDir {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/capture");
    fs::create_dir_all(&path).unwrap();
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(path.canonicalize().unwrap())
        .unwrap()
}
fn wait(mut pred: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(45);
    while !pred() {
        assert!(Instant::now() < deadline, "qualification deadline exceeded");
        thread::sleep(TEN);
    }
}
fn table(root: &Path) -> (u64, RecordBatch) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let ds = lance::Dataset::open(root.join("events.lance").to_str().unwrap()).await.unwrap();
            (ds.version().version, ds.scan().scan_in_order(true).try_into_batch().await.unwrap())
        })
}
fn emit(layer: CaptureLayer, emit: impl FnOnce()) {
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), emit);
}
fn value(b: &RecordBatch, col: &str, i: usize) -> String {
    b.column_by_name(col).unwrap().as_string::<i32>().value(i).into()
}
fn uint(b: &RecordBatch, col: &str, i: usize) -> u64 {
    b.column_by_name(col).unwrap().as_primitive::<UInt64Type>().value(i)
}

#[test]
fn public_capture_wal_table_and_independent_retirement() {
    let d = scratch();
    let path = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&path, id).unwrap();
    let (mut cfg, old) = (config(), "x".repeat(1025));
    cfg.wal_flush_interval = HOUR; // Keep all three in one segment until the explicit barrier.
    let (layer, ctrl) = start(&path, id, cfg.clone()).unwrap();
    emit(layer, || {
        let span = tracing::info_span!(target:"demo", "batch", n=7u64);
        let _guard = span.enter();
        tracing::warn!(target:"demo::jobs", message="done", ok=true, event_time=0u64);
        tracing::info!(target:"demo", too_long=old.as_str());
        tracing::info!(target:"lance::io",message="excluded");
    });
    assert_eq!(ctrl.flush().unwrap(), 3);
    assert_eq!(ctrl.progress().dropped, 1);
    let hot = read_hot(&path, id, 0).unwrap().unwrap();
    assert_eq!(hot.segment, 1);
    assert_eq!(hot.rows.len(), 3);
    assert_eq!(
        hot.rows.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>(),
        ["span_open", "event", "span_close"]
    );
    assert_eq!(hot.rows[1].parent_id, hot.rows[0].span_id);
    assert_eq!(hot.rows[2].span_id, hot.rows[0].span_id);
    assert!(hot.rows[0].span_id.is_some());
    assert_eq!(hot.rows[1].fields_json, r#"[["message","done"],["ok",true],["event_time",0]]"#);
    wait(|| ctrl.progress().table_ordinal == 3);
    let (v, b) = table(&path);
    assert_eq!((v, b.num_rows()), (2, 3));
    for (i, r) in hot.rows.iter().enumerate() {
        assert_eq!(uint(&b, "ordinal", i), i as u64 + 1);
        assert_eq!(value(&b, "fields_json", i), r.fields_json);
        assert_eq!(value(&b, "capture_id", i), r.capture_id);
        assert_eq!(value(&b, "kind", i), r.kind);
    }
    assert_eq!(value(&b, "level", 1), "WARN");
    assert_eq!(value(&b, "target", 1), "demo::jobs");
    assert_eq!(uint(&b, "parent_id", 1), uint(&b, "span_id", 0));
    assert_eq!(ctrl.shutdown().unwrap().retired_segment, 0);
    cfg.table_write_interval = HOUR;
    cfg.wal_retention = Duration::ZERO;
    // A hot copy holds the shared gate across its bounded read. Retirement
    // must not unlink the segment under a reader holding this very same gate.
    let gate = File::open(path.join("read-gate")).unwrap();
    gate.lock_shared().unwrap();
    let (layer, ctrl) = start(&path, id, cfg).unwrap();
    emit(layer, || tracing::info!(target:"demo",message="later"));
    ctrl.flush().unwrap();
    thread::sleep(TEN * 5);
    assert!(path.join("segment-0000000000000001").exists());
    drop(gate);
    wait(|| ctrl.progress().retired_segment == 1);
    assert!(matches!(read_hot(&path, id, 0), Err(Error::Gap(1))));
    assert!(!path.join("segment-0000000000000001").exists());
    assert_eq!(read_hot(&path, id, 1).unwrap().unwrap().first_ordinal, 4);
    assert!(path.join("segment-0000000000000002").is_dir());
    let p = ctrl.shutdown().unwrap();
    assert_eq!(p.unmaterialized_rows(), 1);
    assert_eq!(p.maintenance_errors, 0);
    assert_eq!(table(&path).0, 2);
}

pub(super) fn cut(root: &Path, name: &str) {
    if root.join(format!("fixture-{name}")).exists() {
        File::create_new(root.join("parked")).unwrap();
        thread::park_timeout(Duration::from_secs(150));
        panic!("unreaped fixture");
    }
}

#[test]
#[ignore = "exec'd by the process-cut parent"]
fn fixture() {
    let Some(p) = std::env::var_os("TL_PROCESS_CASE") else {
        return;
    };
    let root = PathBuf::from(p);
    let id = Uuid::from_u128(77);
    let mut cfg = config();
    cfg.wal_retention = Duration::ZERO;
    cfg.wal_flush_interval = HOUR;
    let (layer, ctrl) = start(&root, id, cfg).unwrap();
    emit(layer, || {
        tracing::info!(target:"demo",message="first");
        tracing::info!(target:"demo",message="second");
    });
    ctrl.flush().unwrap();
    thread::park_timeout(Duration::from_secs(150));
    panic!("unreaped fixture");
}
struct KillOnDrop(Child);
impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn process_death_recovers_wal_table_and_retiring_intent() {
    let id = Uuid::from_u128(77);
    for cut in ["wal", "table", "retire"] {
        let d = scratch();
        let root = d.path().join("root");
        initialize(&root, id).unwrap();
        let marker = root.join(format!("fixture-{cut}"));
        File::create_new(&marker).unwrap();
        let mut child = KillOnDrop(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "qualification::fixture", "--ignored", "--nocapture"])
                .env("TL_PROCESS_CASE", &root)
                .spawn()
                .unwrap(),
        );
        wait(|| {
            assert!(child.0.try_wait().unwrap().is_none());
            root.join("parked").exists()
        });
        assert!(matches!(start(&root, id, config()), Err(Error::Busy)));
        let before = table(&root).0;
        assert_eq!(before, if cut == "wal" { 1 } else { 2 });
        if cut == "retire" {
            assert!(root.join("segment-0000000000000001").is_dir());
            assert!(lifecycle::Root::open(&root, id).unwrap().floor().unwrap().deleting);
            assert!(matches!(read_hot(&root, id, 0), Err(Error::Gap(1))));
        }
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        fs::remove_file(marker).unwrap();
        let (layer, ctrl) = start(&root, id, config()).unwrap();
        assert_eq!(ctrl.progress().wal_ordinal, 2);
        assert_eq!(ctrl.progress().table_ordinal, if cut == "wal" { 0 } else { 2 });
        if cut == "retire" {
            assert!(!root.join("segment-0000000000000001").exists());
        } else {
            let h = read_hot(&root, id, 0).unwrap().unwrap();
            assert_eq!(h.rows.len(), 2);
        }
        emit(layer, || tracing::info!(target:"demo",message="third"));
        assert_eq!(ctrl.flush().unwrap(), 3);
        wait(|| ctrl.progress().table_ordinal == 3);
        let (v, b) = table(&root);
        assert_eq!((v, b.num_rows()), (3, 3));
        for (i, m) in ["first", "second", "third"].into_iter().enumerate() {
            assert_eq!(value(&b, "fields_json", i), format!(r#"[["message","{m}"]]"#));
            assert_eq!(uint(&b, "ordinal", i), i as u64 + 1);
        }
        assert_eq!(ctrl.shutdown().unwrap().maintenance_errors, 0);
    }
}
#[test]
fn archive_reply_loss_and_matching_receipt_with_wrong_data() {
    for wrong in [false, true] {
        let d = scratch();
        let root = d.path().join("root");
        let id = Uuid::new_v4();
        initialize(&root, id).unwrap();
        File::create_new(root.join(if wrong { "fixture-wrong-row" } else { "fixture-lose-reply" })).unwrap();
        let mut cfg = config();
        cfg.wal_retention = if wrong { Duration::ZERO } else { HOUR };
        let (layer, ctrl) = start(&root, id, cfg.clone()).unwrap();
        emit(layer, || tracing::info!(target:"demo",message="authoritative"));
        ctrl.flush().unwrap();
        wait(|| ctrl.progress().maintenance_errors >= if wrong { 3 } else { 1 });
        if !wrong {
            wait(|| ctrl.progress().table_ordinal == 1);
        }
        let (v, b) = table(&root);
        assert_eq!((v, b.num_rows()), (2, 1));
        let hot = read_hot(&root, id, 0).unwrap().unwrap();
        assert_eq!(hot.rows[0].fields_json, r#"[["message","authoritative"]]"#);
        let p = ctrl.shutdown().unwrap();
        if wrong {
            assert_eq!(value(&b, "fields_json", 0), "[]");
            assert_eq!((p.table_ordinal, p.retired_segment), (0, 0));
            assert!(matches!(start(&root, id, cfg), Err(Error::Archive)));
        }
    }
}

#[test]
fn byte_trigger_recovers_without_input_and_counts_only_unarchived_payloads() {
    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let mut cfg = config();
    cfg.batch_rows = 1;
    cfg.table_write_interval = HOUR;
    cfg.cleanup_interval = HOUR;
    cfg.table_write_bytes = None;
    fn one() {
        tracing::info!(target:"demo",message="same length");
    }
    let (layer, ctrl) = start(&root, id, cfg.clone()).unwrap();
    emit(layer, || {
        one();
        one();
    });
    ctrl.flush().unwrap();
    let mut sizes = vec![];
    for after in 0..2 {
        let h = read_hot(&root, id, after).unwrap().unwrap();
        sizes.push(serde_json::to_vec(&h.rows[0]).unwrap().len() as u64);
    }
    let limit = sizes.iter().sum::<u64>();
    assert_eq!(ctrl.shutdown().unwrap().unmaterialized_bytes, limit);
    assert_eq!(table(&root).0, 1);
    cfg.table_write_bytes = Some(limit);
    let (layer, ctrl) = start(&root, id, cfg).unwrap();
    // No new event or time tick: exact-threshold startup backlog is enough.
    wait(|| ctrl.progress().table_ordinal == 2);
    assert_eq!(table(&root).0, 3);
    assert_eq!(ctrl.progress().unmaterialized_bytes, 0);
    assert!(read_hot(&root, id, 0).unwrap().is_some());
    emit(layer, || {
        one();
        ctrl.flush().unwrap();
        assert_eq!(ctrl.progress().unmaterialized_bytes, sizes[0]);
        assert_eq!(table(&root).0, 3);
        one();
        ctrl.flush().unwrap();
    });
    // No periodic table/cleanup wake: the live seal must wake the parked owner.
    wait(|| ctrl.progress().table_ordinal == 4);
    let p = ctrl.shutdown().unwrap();
    assert_eq!((p.unmaterialized_bytes, p.retired_segment), (0, 0));
    let (version, batch) = table(&root);
    assert_eq!((version, batch.num_rows()), (5, 4));
}

#[test]
fn failed_size_run_does_not_retry_on_new_seals() {
    let d = scratch();
    let path = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&path, id).unwrap();
    File::create_new(path.join("fixture-wrong-row")).unwrap();
    let mut cfg = config();
    cfg.table_write_interval = HOUR;
    cfg.table_write_bytes = Some(1);
    let (layer, ctrl) = start(&path, id, cfg).unwrap();
    emit(layer, || {
        tracing::info!(target:"demo",message="first");
        ctrl.flush().unwrap();
        wait(|| ctrl.progress().maintenance_errors == 1);
        tracing::info!(target:"demo",message="second");
        ctrl.flush().unwrap();
    });
    // The cleanup clock continues ticking, but cannot authorize deletion or
    // trigger a second archive attempt against the conflicting receipt/data.
    thread::sleep(TEN * 5);
    let p = ctrl.shutdown().unwrap();
    assert_eq!((p.maintenance_errors, p.table_ordinal, p.wal_ordinal), (1, 0, 2));
    assert!(p.unmaterialized_bytes > 1);
}
