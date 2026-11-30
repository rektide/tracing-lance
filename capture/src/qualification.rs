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
use tracing_lance_history::{Error as HistoryError, Point, encode_row, read_hot};
use tracing_lance_reader::{Mode, ReadError, Reader, ReaderOptions, Record, Start, Step, Token, TraceRow};
use tracing_subscriber::prelude::*;

mod opaque_fields;
mod span_updates;
mod targets;

const TEN: Duration = Duration::from_millis(10);
const HOUR: Duration = Duration::from_secs(3600);
fn config() -> Config {
    let mut c = Config::for_target_root("demo");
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

fn drain(reader: &mut Reader, end: u64) -> Vec<Record> {
    let mut rows = Vec::new();
    for _ in 0..64 {
        match reader.poll().unwrap() {
            Step::Rows(page) => rows.extend(page),
            Step::Progress => (),
            Step::Done(cut) => {
                assert_eq!(cut, end);
                return rows;
            }
            _ => panic!("unexpected state while draining fixture"),
        }
    }
    panic!("too many polls to drain bounded fixture");
}

fn page(reader: &mut Reader) -> Vec<Record> {
    if let Step::Rows(rows) = reader.poll().unwrap() {
        rows
    } else {
        panic!("expected one page")
    }
}

fn ordinals(rows: &[Record]) -> Vec<u64> {
    rows.iter().map(Record::ordinal).collect()
}

#[cfg(feature = "diagnostics")]
#[test]
fn worker_failures_and_recovery_keep_caller_dispatch_local() {
    use std::sync::{Arc, Mutex};
    use tracing::field;
    use tracing_subscriber::layer::{Context, Layer};

    #[derive(Default)]
    struct Failure(std::collections::BTreeMap<&'static str, String>);
    impl field::Visit for Failure {
        fn record_str(&mut self, f: &field::Field, value: &str) {
            self.0.insert(f.name(), value.into());
        }
        fn record_debug(&mut self, _: &field::Field, _: &dyn std::fmt::Debug) {
            panic!("non-string failure field");
        }
    }

    type Call = (&'static str, tracing::Level);
    #[derive(Clone)]
    struct Calls {
        caller: thread::ThreadId,
        events: Arc<Mutex<Vec<Call>>>,
    }
    impl<S: tracing::Subscriber> Layer<S> for Calls {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            let m = event.metadata();
            // A legacy table-worker WARN would be visible if the dispatch
            // were copied into that worker. Never install a global subscriber.
            assert_eq!(m.target(), DIAGNOSTIC_TARGET);
            assert!(event.is_root());
            assert_eq!(thread::current().id(), self.caller);
            if *m.level() == tracing::Level::WARN {
                let mut f = Failure::default();
                event.record(&mut f);
                assert_eq!(f.0.len(), m.fields().len());
                let (error_code, outcome) = match m.name() {
                    "capture.initialize" => ("invalid", Some("failed")),
                    "capture.start" => ("busy", Some("failed")),
                    "capture.flush" => ("stopped", None),
                    "capture.shutdown" => ("io", None),
                    _ => panic!("unexpected diagnostic failure"),
                };
                assert_eq!(f.0.remove("error_code").as_deref(), Some(error_code));
                assert_eq!(f.0.remove("outcome").as_deref(), outcome);
                assert!(f.0.is_empty());
            }
            self.events.lock().unwrap().push((m.name(), *m.level()));
        }
    }

    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::new_v4();
    let mut cfg = Config::for_target_root("demo");
    cfg.wal_flush_interval = HOUR;
    cfg.table_write_interval = HOUR;
    cfg.cleanup_interval = HOUR;
    cfg.table_write_bytes = Some(1);
    let calls = Calls {
        caller: thread::current().id(),
        events: Arc::default(),
    };
    let caller = tracing_subscriber::registry().with(calls.clone().with_filter(tracing_subscriber::filter::filter_fn(|m| {
        m.is_event() && matches!(m.target(), DIAGNOSTIC_TARGET | "tracing_lance")
    })));
    tracing::subscriber::with_default(caller, || {
        assert_eq!(initialize(&root, Uuid::nil()), Err(Error::Invalid));
        initialize(&root, id).unwrap();
        File::create_new(root.join("fixture-lose-reply")).unwrap();
        let (layer, control) = start(&root, id, cfg.clone()).unwrap();
        assert!(matches!(start(&root, id, cfg.clone()), Err(Error::Busy)));
        let input = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        tracing::dispatcher::with_default(&input, || tracing::info!(target:"demo", n = 1u64));
        assert_eq!(control.flush_wal().unwrap(), 1);
        // Wait on the observed worker outcome, never on a presumed elapsed time.
        wait(|| control.progress().maintenance_errors == 1);
        let sample = control.progress();
        assert_eq!((sample.wal_ordinal, sample.maintenance_errors), (1, 1));
        sample.emit_diagnostic();

        // The next WAL publication fails before the second row can seal.
        fs::create_dir(root.join("head.stage")).unwrap();
        tracing::dispatcher::with_default(&input, || tracing::info!(target:"demo", n = 2u64));
        drop(input);
        assert_eq!(control.flush_wal(), Err(Error::Stopped));
        assert!(matches!(control.shutdown(), Err(Error::Io)));
        fs::remove_dir(root.join("head.stage")).unwrap();
        fs::remove_file(root.join("fixture-lose-reply")).unwrap();

        let (layer, recovered) = start(&root, id, cfg.clone()).unwrap();
        assert_eq!(recovered.progress().wal_ordinal, 1);
        emit(layer, || tracing::info!(target:"demo", n = 3u64));
        assert_eq!(recovered.flush_wal().unwrap(), 2);
        assert_eq!(recovered.shutdown().unwrap().wal_ordinal, 2);
        let (_layer, implicit) = start(&root, id, cfg).unwrap();
        drop(implicit); // No event from Drop; drains and joins as before.
    });
    const DEBUG: tracing::Level = tracing::Level::DEBUG;
    const INFO: tracing::Level = tracing::Level::INFO;
    const WARN: tracing::Level = tracing::Level::WARN;
    assert_eq!(
        *calls.events.lock().unwrap(),
        [
            ("capture.initialize", WARN),
            ("capture.initialize", DEBUG),
            ("capture.start", DEBUG),
            ("capture.start", WARN),
            ("capture.flush", DEBUG),
            ("capture.progress", INFO),
            ("capture.flush", WARN),
            ("capture.shutdown", WARN),
            ("capture.start", DEBUG),
            ("capture.flush", DEBUG),
            ("capture.shutdown", INFO),
            ("capture.start", DEBUG),
        ]
    );
    let mut reader = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    let rows = drain(&mut reader, 2);
    assert_eq!(ordinals(&rows), [1, 2]);
    assert_eq!(rows[0].row.fields_json, r#"[["n",1]]"#);
    assert_eq!(rows[1].row.fields_json, r#"[["n",3]]"#);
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
    assert_eq!(ctrl.flush_wal().unwrap(), 3);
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
    ctrl.flush_wal().unwrap();
    thread::sleep(TEN * 5);
    assert!(path.join("segment-0000000000000001").exists());
    drop(gate);
    wait(|| ctrl.progress().retired_segment == 1);
    assert!(matches!(read_hot(&path, id, 0), Err(HistoryError::Gap(1))));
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
    let probe_case = std::env::var_os("TL_PROBE_CASE").is_some();
    if probe_case || std::env::var_os("TL_CLEAN_ONLY").is_some() {
        cfg.table_write_interval = HOUR;
        cfg.table_write_bytes = None;
    }
    let (layer, ctrl) = start(&root, id, cfg).unwrap();
    if std::env::var_os("TL_CLEAN_ONLY").is_some() {
        let _keep_owner = ctrl;
        thread::park_timeout(Duration::from_secs(150));
        panic!("unreaped cleanup fixture");
    }
    emit(layer, || {
        tracing::info!(target:"demo",message="first");
        tracing::info!(target:"demo",message="second");
        if probe_case {
            tracing::info!(target:"demo",message="third");
        }
    });
    ctrl.flush_wal().unwrap();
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
        let before_end = if cut == "wal" { 0 } else { 2 };
        let mut follower = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
        if before_end != 0 {
            assert_eq!(ordinals(&page(&mut follower)), [1, 2]);
        }
        assert!(matches!(follower.poll(), Ok(Step::AtTip(n)) if n == before_end));
        if cut == "retire" {
            assert!(root.join("segment-0000000000000001").is_dir());
            assert!(lifecycle::Root::open(&root, id).unwrap().floor().unwrap().deleting);
            assert!(matches!(read_hot(&root, id, 0), Err(HistoryError::Gap(1))));
        }
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        assert!(matches!(follower.poll(), Ok(Step::AtTip(n)) if n == before_end));
        fs::remove_file(marker).unwrap();
        let (layer, ctrl) = start(&root, id, config()).unwrap();
        assert_eq!(ctrl.progress().wal_ordinal, 2);
        if cut == "wal" {
            assert!(matches!(follower.poll(), Ok(Step::Progress)));
            assert_eq!(ordinals(&page(&mut follower)), [1, 2]);
        }
        assert_eq!(ctrl.progress().table_ordinal, if cut == "wal" { 0 } else { 2 });
        if cut == "retire" {
            assert!(!root.join("segment-0000000000000001").exists());
        } else {
            let h = read_hot(&root, id, 0).unwrap().unwrap();
            assert_eq!(h.rows.len(), 2);
        }
        emit(layer, || tracing::info!(target:"demo",message="third"));
        assert_eq!(ctrl.flush_wal().unwrap(), 3);
        wait(|| ctrl.progress().table_ordinal == 3);
        assert!(matches!(follower.poll(), Ok(Step::Progress)));
        assert_eq!(ordinals(&page(&mut follower)), [3]);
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
        ctrl.flush_wal().unwrap();
        wait(|| ctrl.progress().maintenance_errors >= if wrong { 3 } else { 1 });
        if !wrong {
            wait(|| ctrl.progress().table_ordinal == 1);
        }
        let (v, b) = table(&root);
        assert_eq!((v, b.num_rows()), (2, 1));
        let hot = read_hot(&root, id, 0).unwrap().unwrap();
        assert_eq!(hot.rows[0].fields_json, r#"[["message","authoritative"]]"#);
        let mut reader = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
        if wrong {
            assert_eq!(reader.poll().err(), Some(ReadError::InvalidArchive));
        } else {
            assert_eq!(ordinals(&drain(&mut reader, 1)), [1]);
        }
        let p = ctrl.shutdown().unwrap();
        if wrong {
            assert_eq!(value(&b, "fields_json", 0), "[]");
            assert_eq!((p.table_ordinal, p.retired_segment), (0, 0));
            assert!(matches!(start(&root, id, cfg), Err(Error::Archive)));
        }
    }
}

fn synthetic(us: u64) -> TraceRow {
    TraceRow {
        capture_id: "repeat".into(),
        captured_us: us,
        kind: "event".into(),
        level: "WARN".into(),
        target: "demo::jobs".into(),
        name: "synthetic\nname".into(),
        span_id: (us == 9).then_some(u64::MAX),
        parent_id: (us == 11).then_some(1),
        fields_json: "[[\"secret\",\"synthetic\\nvalue\"]]".into(),
    }
}

fn append_synthetic(root: &lifecycle::Root, times: &[u64]) -> Point {
    let mut head = root.head().unwrap();
    root.append(&mut head, &times.iter().map(|&us| encode_row(&synthetic(us)).unwrap()).collect::<Vec<_>>())
        .unwrap();
    head.tip
}

#[test]
fn reader_probe_follows_sealed_point_not_wal_seal_file_or_phase() {
    use tracing_lance_history::Phase;

    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::from_u128(77); // exec fixture's generation
    initialize(&root, id).unwrap();
    let storage = lifecycle::Root::open(&root, id).unwrap();
    let original = {
        let _owner = storage.owner().unwrap();
        append_synthetic(&storage, &[9; 64])
    };
    let after = Start::After(Token::new(id, 64).unwrap());
    let open = |mode| Reader::open(&root, id, after, mode).unwrap();
    let follow = || {
        let mut reader = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
        assert_eq!(page(&mut reader).len(), 64);
        assert!(matches!(reader.poll(), Ok(Step::AtTip(64))));
        reader
    };
    let (mut at_preparing, mut at_ready, mut frozen) = (follow(), follow(), open(Mode::Once));
    let park = |cut: &str| {
        File::create_new(root.join(format!("fixture-{cut}"))).unwrap();
        let mut child = KillOnDrop(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "qualification::fixture", "--ignored", "--nocapture"])
                .env("TL_PROCESS_CASE", &root)
                .env("TL_PROBE_CASE", "1")
                .spawn()
                .unwrap(),
        );
        wait(|| {
            assert!(child.0.try_wait().unwrap().is_none());
            root.join("parked").exists()
        });
        child
    };
    let kill = |mut child: KillOnDrop, cut: &str| {
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        fs::remove_file(root.join("parked")).unwrap();
        fs::remove_file(root.join(format!("fixture-{cut}"))).unwrap();
    };
    let advanced = Point { seq: 2, end: 67 };
    for (cut, phase) in [
        ("preparing", Phase::Preparing),
        ("ready", Phase::Ready),
        ("wal", Phase::Ready),
        ("seal", Phase::Ready),
    ] {
        let child = park(cut);
        let h = storage.head().unwrap();
        assert!(h.phase == phase && h.tip == original);
        if matches!(cut, "wal" | "seal") {
            let raw = tracing_lance_memwal::Reader::open(&storage.segment_dir(2).join("data"), storage.feed(2).unwrap()).unwrap();
            assert_eq!(raw.scan_single(|_| ()).unwrap().ordinal(), 3);
            assert!(!at_preparing.needs_poll().unwrap());
            assert!(matches!(at_preparing.poll(), Ok(Step::AtTip(64))));
        }
        if cut == "seal" {
            assert_eq!(storage.seal(2).unwrap().point(), advanced);
        }
        assert!(!at_preparing.needs_poll().unwrap());
        assert!(!at_ready.needs_poll().unwrap());
        kill(child, cut);
    }
    // Recovery advances the tip. Neither follower samples that Idle head:
    // both first see the advanced point during preparation of segment 3.
    let child = park("preparing");
    assert!(storage.head().unwrap().phase == Phase::Preparing);
    assert_eq!(storage.head().unwrap().tip, advanced);
    assert!(at_preparing.needs_poll().unwrap());
    assert!(matches!(at_preparing.poll(), Ok(Step::Progress)));
    let preparing = page(&mut at_preparing);
    assert!(matches!(at_preparing.poll(), Ok(Step::AtTip(67))));
    assert!(!at_preparing.needs_poll().unwrap());
    kill(child, "preparing");

    let child = park("ready");
    assert!(storage.head().unwrap().phase == Phase::Ready);
    assert_eq!(storage.head().unwrap().tip, advanced);
    assert!(at_ready.needs_poll().unwrap());
    assert!(matches!(at_ready.poll(), Ok(Step::Progress)));
    let ready = page(&mut at_ready);
    assert!(matches!(at_ready.poll(), Ok(Step::AtTip(67))));
    assert!(!at_ready.needs_poll().unwrap());
    assert!(matches!(frozen.poll(), Ok(Step::Done(64))));
    let reference = drain(&mut open(Mode::Once), 67);
    assert_eq!(ordinals(&reference), [65, 66, 67]);
    for suffix in [preparing, ready] {
        assert_eq!(suffix.len(), reference.len());
        for (a, b) in suffix.iter().zip(&reference) {
            assert!(a.token() == b.token() && a.segment == b.segment && a.row == b.row);
        }
    }
    kill(child, "ready");
}

#[test]
fn reader_option_checks_observed_archive_predecessors_not_all_history() {
    use arrow_array::RecordBatchIterator;
    use lance::dataset::{Dataset, WriteParams};
    use std::collections::HashMap;
    use tracing_lance_history::{
        Floor, Seal,
        archive::{RECEIPT_KEY, TABLE_NAME, batch},
    };

    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let storage = lifecycle::Root::open(&root, id).unwrap();
    let _owner = storage.owner().unwrap();
    let table = archive::Table::new(&root, id).unwrap();
    let after = |ordinal| Start::After(Token::new(id, ordinal).unwrap());
    let check = ReaderOptions::default().check_archive_predecessors(true);
    let strict = |ordinal, mode| Reader::open_with_options(&root, id, after(ordinal), mode, check);
    assert!(matches!(strict(0, Mode::Once).unwrap().poll(), Ok(Step::Done(0))));

    let first = storage.seal(append_synthetic(&storage, &[9, 9]).seq).unwrap();
    table.append(&storage, first).unwrap();
    assert!(storage.retire(first).unwrap());
    let second = storage.seal(append_synthetic(&storage, &[11, 11]).seq).unwrap();
    let third = storage.seal(append_synthetic(&storage, &[8]).seq).unwrap();
    let mut following = strict(5, Mode::Follow).unwrap();
    assert!(matches!(following.poll(), Ok(Step::AtTip(5))));

    // Preserve the physical rows, version, operation, schema, and cumulative
    // count. Only the receipt claims seq 1 ended at 3 instead of 2. The WAL-only
    // seq 3 legitimately starts after 4, so its predecessor agrees with seq 2.
    let bad = Seal { previous: 3, ..second };
    let rows = batch(second, &storage.rows(second).unwrap()).unwrap();
    let schema = rows.schema();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        Dataset::open(root.join(TABLE_NAME).to_str().unwrap())
            .await
            .unwrap()
            .append(
                RecordBatchIterator::new([Ok(rows)], schema),
                Some(
                    WriteParams {
                        skip_auto_cleanup: true,
                        ..Default::default()
                    }
                    .with_transaction_properties(HashMap::from([(RECEIPT_KEY.into(), serde_json::to_string(&bad).unwrap())])),
                ),
            )
            .await
            .unwrap();
    });
    assert!(table.head().unwrap() == bad); // the ordinary receipt still validates in isolation

    let default = |mode| Reader::open(&root, id, after(5), mode).unwrap();
    assert!(matches!(default(Mode::Once).poll(), Ok(Step::Done(5))));
    assert!(matches!(default(Mode::Follow).poll(), Ok(Step::AtTip(5))));
    assert_eq!(strict(5, Mode::Once).err(), Some(ReadError::InvalidArchive));
    for _ in 0..128 {
        assert!(!following.needs_poll().unwrap(), "unchanged registers don't certify the archive");
    }
    assert_eq!(following.poll().err(), Some(ReadError::InvalidArchive));
    assert_eq!(following.needs_poll(), Err(ReadError::InvalidArchive));
    let mut reading = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    assert_eq!(ordinals(&page(&mut reading)), [1, 2]);
    assert_eq!(reading.poll().err(), Some(ReadError::InvalidArchive)); // overlap is checked even by default

    // A healthy seq 3 archive endpoint now checks only seq 2's *point*; the
    // broken link is skipped until the fixture presents seq 2 as the floor.
    table.append(&storage, third).unwrap();
    assert!(matches!(strict(5, Mode::Once).unwrap().poll(), Ok(Step::Done(5))));
    fs::write(
        root.join("floor"),
        serde_json::to_vec(&Floor {
            point: second.point(),
            deleting: false,
        })
        .unwrap(),
    )
    .unwrap();
    assert!(matches!(default(Mode::Once).poll(), Ok(Step::Done(5))));
    assert_eq!(strict(5, Mode::Once).err(), Some(ReadError::InvalidArchive));
    let mut cold = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    assert_eq!(ordinals(&page(&mut cold)), [1, 2]);
    assert_eq!(cold.poll().err(), Some(ReadError::InvalidArchive)); // cold reads still validate their own predecessor
}

#[test]
fn reader_exact_suffix_time_latch_and_retirement_race() {
    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::from_u128(77);
    initialize(&root, id).unwrap();
    let storage = lifecycle::Root::open(&root, id).unwrap();
    let owner = storage.owner().unwrap();
    let archive = archive::Table::new(&root, id).unwrap();
    let times = [9, 11, 11, 8, 12, 12, 9, 12];
    for (i, batch) in [&times[..3], &times[3..6], &times[6..]].into_iter().enumerate() {
        let p = append_synthetic(&storage, batch);
        if i < 2 {
            let s = storage.seal(p.seq).unwrap();
            archive.append(&storage, s).unwrap();
            if i == 0 {
                archive.prove(&storage, s).unwrap();
                assert!(storage.retire(s).unwrap());
            }
        }
    }
    drop(owner);
    let after = |n| Start::After(Token::new(id, n).unwrap());
    let open = |start, mode| Reader::open(&root, id, start, mode).unwrap();
    for n in [0, 2, 3, 4, 6, 8] {
        let rows = drain(&mut open(after(n), Mode::Once), 8);
        assert_eq!(ordinals(&rows), (n + 1..=8).collect::<Vec<_>>());
        for r in rows {
            let o = r.ordinal();
            assert_eq!(r.generation(), id);
            assert_eq!(
                r.segment,
                if o <= 3 {
                    1
                } else if o <= 6 {
                    2
                } else {
                    3
                }
            );
            assert!(r.row == synthetic(times[o as usize - 1]));
        }
    }
    assert_eq!(ordinals(&drain(&mut open(Start::SinceUs(11), Mode::Once), 8)), [2, 3, 4, 5, 6, 7, 8]);
    assert!(drain(&mut open(Start::SinceUs(13), Mode::Once), 8).is_empty());
    let mut seeker = open(Start::SinceUs(13), Mode::Follow);
    wait(|| match seeker.poll().unwrap() {
        Step::Progress => false,
        Step::AtTip(8) => true,
        _ => panic!("unexpected time seek step"),
    });

    let mut raced = open(after(4), Mode::Once);
    let mut slow = open(after(4), Mode::Once);
    let held = page(&mut slow);
    assert_eq!(ordinals(&held), [5, 6]);
    let accepted = held[0].token();
    let gate = File::open(root.join("read-gate")).unwrap();
    gate.lock().unwrap();
    assert!(matches!(raced.poll(), Ok(Step::Contended)));
    assert_eq!(Reader::open(&root, id, after(4), Mode::Once).err(), Some(ReadError::SourceBusy));
    drop(gate);

    let marker = root.join("fixture-retire");
    File::create_new(&marker).unwrap();
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "qualification::fixture", "--ignored", "--nocapture"])
            .env("TL_PROCESS_CASE", &root)
            .env("TL_CLEAN_ONLY", "1")
            .spawn()
            .unwrap(),
    );
    wait(|| {
        assert!(child.0.try_wait().unwrap().is_none());
        root.join("parked").exists()
    });
    let f = storage.floor().unwrap();
    assert_eq!(f.point, Point { seq: 2, end: 6 });
    assert!(f.deleting && storage.segment_dir(2).is_dir());
    assert_eq!(storage.head().unwrap().tip, Point { seq: 3, end: 8 });
    assert!(seeker.needs_poll().unwrap(), "the floor moved with no new seal");
    assert!(matches!(seeker.poll(), Ok(Step::AtTip(8))));
    assert!(!seeker.needs_poll().unwrap());
    assert!(matches!(raced.poll(), Ok(Step::Contended)));
    assert_eq!(ordinals(&drain(&mut raced, 8)), [5, 6, 7, 8]);
    assert_eq!(ordinals(&drain(&mut open(Start::After(accepted), Mode::Once), 8)), [6, 7, 8]);
    let mut frozen = open(after(6), Mode::Once);
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    fs::remove_file(marker).unwrap();
    let mut cfg = config();
    cfg.table_write_interval = HOUR;
    cfg.wal_flush_interval = HOUR;
    let (layer, control) = start(&root, id, cfg).unwrap();
    assert!(!storage.segment_dir(2).exists());
    assert!(!storage.floor().unwrap().deleting);
    assert!(!seeker.needs_poll().unwrap(), "clearing deletion intent alone does not move the floor");
    assert!(held[1].row == synthetic(12));
    emit(layer, || tracing::info!(target:"demo", message="last with no subsequent write"));
    // Shutdown is the final seal; the follower has no producer notifications.
    assert_eq!(control.shutdown().unwrap().wal_ordinal, 9);
    assert_eq!(ordinals(&drain(&mut frozen, 8)), [7, 8]);
    assert!(seeker.needs_poll().unwrap());
    assert!(matches!(seeker.poll(), Ok(Step::Progress)));
    assert_eq!(ordinals(&page(&mut seeker)), [9]);
    assert!(matches!(seeker.poll(), Ok(Step::AtTip(9))));
}

#[test]
fn reader_bounded_seek_rejects_extra_slots_missing_data_and_rollback() {
    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let storage = lifecycle::Root::open(&root, id).unwrap();
    let _owner = storage.owner().unwrap();
    let zero = fs::read(root.join("head")).unwrap();
    append_synthetic(&storage, &[9]);
    let first = fs::read(root.join("head")).unwrap();
    append_synthetic(&storage, &[11; 64]);
    append_synthetic(&storage, &[8]);
    let open = |start, mode| Reader::open(&root, id, start, mode).unwrap();
    let mut tail = open(Start::Beginning, Mode::Follow);
    assert_eq!(page(&mut tail).len(), 1);
    let full = page(&mut tail);
    assert_eq!(ordinals(&full), (2..=65).collect::<Vec<_>>());
    assert_eq!(ordinals(&page(&mut tail)), [66]);
    assert!(matches!(tail.poll(), Ok(Step::AtTip(66))));
    let mut probing = open(Start::After(Token::new(id, 66).unwrap()), Mode::Follow);
    assert!(matches!(probing.poll(), Ok(Step::AtTip(66))));

    let extra = encode_row(&synthetic(12)).unwrap();
    let segment = storage.segment_dir(2).join("data");
    let feed = storage.feed(2).unwrap();
    let mut writer = tracing_lance_memwal::Writer::open(&segment, feed).unwrap();
    writer.append(&[&extra]).unwrap();
    drop(writer);
    let raw = tracing_lance_memwal::Reader::open(&segment, feed).unwrap();
    assert!(matches!(
        raw.scan_single(|_| panic!("decoded a multi-entry shard")),
        Err(tracing_lance_memwal::Error::WalGap)
    ));
    let mut damaged = open(Start::After(Token::new(id, 1).unwrap()), Mode::Once);
    assert!(matches!(damaged.poll(), Ok(Step::Progress)));
    assert_eq!(damaged.poll().err(), Some(ReadError::InvalidWal));
    let mut deep = open(Start::After(Token::new(id, 65).unwrap()), Mode::Once);
    assert!(matches!(deep.poll(), Ok(Step::Progress)));
    assert!(matches!(deep.poll(), Ok(Step::Progress)));
    assert_eq!(ordinals(&page(&mut deep)), [66]); // no payload copies for skipped segments

    let mut missing = open(Start::After(Token::new(id, 65).unwrap()), Mode::Once);
    fs::remove_dir_all(storage.segment_dir(3).join("data")).unwrap();
    assert!(matches!(missing.poll(), Ok(Step::Progress)));
    assert!(matches!(missing.poll(), Ok(Step::Progress)));
    assert_eq!(missing.poll().err(), Some(ReadError::InvalidWal));
    fs::write(root.join("head"), first).unwrap();
    assert_eq!(probing.needs_poll(), Err(ReadError::InconsistentHistory));
    assert_eq!(tail.poll().err(), Some(ReadError::InconsistentHistory));
    fs::write(root.join("head"), zero).unwrap();
    assert_eq!(tail.poll().err(), Some(ReadError::InconsistentHistory));
}

#[test]
fn reader_refuses_wrong_typed_ordinal_and_regressed_floor() {
    use arrow_array::{RecordBatchIterator, UInt64Array};
    use lance::dataset::{Dataset, WriteParams};
    use std::{collections::HashMap, sync::Arc};
    use tracing_lance_history::{
        Floor,
        archive::{RECEIPT_KEY, batch},
    };

    let d = scratch();
    let root = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let storage = lifecycle::Root::open(&root, id).unwrap();
    let _owner = storage.owner().unwrap();
    let before = fs::read(root.join("floor")).unwrap();
    let s = storage.seal(append_synthetic(&storage, &[9]).seq).unwrap();
    let mut columns = batch(s, &[synthetic(9)]).unwrap();
    let schema = columns.schema();
    let mut arrays = columns.columns().to_vec();
    arrays[schema.index_of("ordinal").unwrap()] = Arc::new(UInt64Array::from(vec![2]));
    columns = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let table = root.join("events.lance");
        Dataset::open(table.to_str().unwrap())
            .await
            .unwrap()
            .append(
                RecordBatchIterator::new([Ok(columns)], schema),
                Some(
                    WriteParams {
                        skip_auto_cleanup: true,
                        ..Default::default()
                    }
                    .with_transaction_properties(HashMap::from([(RECEIPT_KEY.into(), serde_json::to_string(&s).unwrap())])),
                ),
            )
            .await
            .unwrap();
    });
    // Deliberate fixture corruption: falsely publish a floor without proof
    // to exercise the reader's typed cold read (normal capture refuses this).
    fs::write(
        root.join("floor"),
        serde_json::to_vec(&Floor {
            point: s.point(),
            deleting: false,
        })
        .unwrap(),
    )
    .unwrap();
    let mut cold = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    assert_eq!(cold.poll().err(), Some(ReadError::InvalidArchive));
    let mut following = Reader::open(&root, id, Start::After(Token::new(id, 1).unwrap()), Mode::Follow).unwrap();
    assert!(matches!(following.poll(), Ok(Step::AtTip(1))));
    fs::write(root.join("floor"), before).unwrap();
    assert_eq!(following.poll().err(), Some(ReadError::InconsistentHistory));
    let mut overlap = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    assert_eq!(overlap.poll().err(), Some(ReadError::InvalidArchive));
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
    ctrl.flush_wal().unwrap();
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
        ctrl.flush_wal().unwrap();
        assert_eq!(ctrl.progress().unmaterialized_bytes, sizes[0]);
        assert_eq!(table(&root).0, 3);
        one();
        ctrl.flush_wal().unwrap();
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
        ctrl.flush_wal().unwrap();
        wait(|| ctrl.progress().maintenance_errors == 1);
        tracing::info!(target:"demo",message="second");
        ctrl.flush_wal().unwrap();
    });
    // The cleanup clock continues ticking, but cannot authorize deletion or
    // trigger a second archive attempt against the conflicting receipt/data.
    thread::sleep(TEN * 5);
    let p = ctrl.shutdown().unwrap();
    assert_eq!((p.maintenance_errors, p.table_ordinal, p.wal_ordinal), (1, 0, 2));
    assert!(p.unmaterialized_bytes > 1);
}
