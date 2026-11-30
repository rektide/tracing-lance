use super::{Mode, ReadError, Reader, ReaderOptions, Start, Step, Token};
use std::{
    cell::{Cell, RefCell},
    fs,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    rc::Rc,
    thread,
    time::{Duration, Instant},
};
use tracing_lance::{Config, initialize, start};
use tracing_lance_history::Point;
use tracing_subscriber::prelude::*;
use uuid::Uuid;

thread_local! {
    static BEFORE_REFRESH_GATE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    static ARCHIVE_OBSERVES: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn archive_observed() {
    ARCHIVE_OBSERVES.set(ARCHIVE_OBSERVES.get() + 1);
}

pub(super) fn before_refresh_gate() {
    if let Some(publish) = BEFORE_REFRESH_GATE.take() {
        publish();
    }
}

fn scratch() -> tempfile::TempDir {
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/reader");
    fs::create_dir_all(&scratch).unwrap();
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(scratch.canonicalize().unwrap())
        .unwrap()
}

fn hot_config() -> Config {
    let mut config = Config::for_target_root("demo");
    config.wal_flush_interval = Duration::from_secs(3600);
    config.table_write_interval = config.wal_flush_interval;
    config.cleanup_interval = config.wal_flush_interval;
    config.table_write_bytes = None;
    config
}

#[test]
fn refresh_observes_new_seal_without_extending_the_sampled_cut() {
    let scratch = scratch();
    let root = scratch.path().join("root");
    let id = Uuid::from_u128(44);
    initialize(&root, id).unwrap();
    let (layer, control) = start(&root, id, hot_config()).unwrap();
    let control = Rc::new(control);
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    let publish = move |ordinal| {
        tracing::dispatcher::with_default(&dispatch, || tracing::info!(target: "demo", ordinal));
        assert_eq!(control.flush_wal().unwrap(), ordinal);
    };
    let publish_before_gate = |ordinal| {
        let publish = publish.clone();
        assert!(BEFORE_REFRESH_GATE.replace(Some(Box::new(move || publish(ordinal)))).is_none());
    };
    publish(1);
    let mut follow = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
    assert!(follow.needs_poll().unwrap());
    assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 1));
    assert!(follow.needs_poll().unwrap());
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(1)));
    let gate = fs::File::open(root.join("read-gate")).unwrap();
    gate.lock().unwrap();
    let observations = ARCHIVE_OBSERVES.get();
    for _ in 0..128 {
        assert!(!follow.needs_poll().unwrap(), "idle probes do not take the gate");
    }
    assert_eq!(ARCHIVE_OBSERVES.get(), observations);
    assert!(matches!(follow.poll().unwrap(), Step::Contended));
    assert_eq!(ARCHIVE_OBSERVES.get(), observations + 1);
    drop(gate);
    assert!(follow.needs_poll().unwrap());
    // Flush through the real writer after the refresh samples H=1, but before
    // it takes the shared gate. The gate observes h=2 and validates only H=1.
    publish_before_gate(2);
    assert!(matches!(follow.poll().unwrap(), Step::Progress), "newer gate head must not report idle");
    assert_eq!(follow.examined, 1);
    assert_eq!(follow.window.as_ref().unwrap().head.end, 1);
    assert_eq!(follow.seen_head.end, 2);
    assert!(follow.needs_poll().unwrap());
    assert!(matches!(follow.poll().unwrap(), Step::Progress)); // Validate the new cut.
    let window = follow.window.as_ref().unwrap();
    assert_eq!(window.head.end, 2);
    assert_eq!(window.head, follow.seen_head);
    assert_eq!(window.view.floor, follow.seen_floor);
    assert!(follow.needs_poll().unwrap(), "even a fresh window is not idle after Progress");
    assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 2));
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(2)));

    // The same interleaving during Once open still freezes the sampled cut.
    publish_before_gate(3);
    let mut once = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    assert_eq!(once.seen_head.end, 3);
    assert!(once.needs_poll().unwrap());
    assert!(matches!(once.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 1));
    assert!(matches!(once.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 2));
    assert!(matches!(once.poll().unwrap(), Step::Done(2)));
    assert!(once.needs_poll().unwrap());

    let opt_out = ReaderOptions::default().reobserve_newer_head(false);
    let mut follow = Reader::open_with_options(&root, id, Start::Beginning, Mode::Follow, opt_out).unwrap();
    for ordinal in 1..=3 {
        assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == ordinal));
    }
    publish_before_gate(4);
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(3)));
    assert_eq!(follow.window.as_ref().unwrap().head.end, 3);
    assert_eq!(follow.seen_head.end, 4);
    assert!(follow.needs_poll().unwrap(), "seen head cannot substitute for validated head");
    assert_eq!(follow.examined, 3);
    assert_eq!(follow.window.as_ref().unwrap().head.end, 3);
    assert!(matches!(follow.poll().unwrap(), Step::Progress));
    assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 4));
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(4)));

    publish_before_gate(5);
    let after_four = Start::After(Token::new(id, 4).unwrap());
    let mut once = Reader::open_with_options(&root, id, after_four, Mode::Once, opt_out).unwrap();
    assert_eq!(once.seen_head.end, 5);
    assert!(matches!(once.poll().unwrap(), Step::Done(4)));
}

#[test]
fn idle_probe_distinguishes_floor_seen_under_gate_from_validated_floor() {
    fn wait_until(mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !ready() {
            assert!(Instant::now() < deadline, "capture maintenance did not finish");
            thread::sleep(Duration::from_millis(10));
        }
    }

    let scratch = scratch();
    let root = scratch.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let append = |config, ordinal| {
        let (layer, control) = start(&root, id, config).unwrap();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || tracing::info!(target: "demo", ordinal));
        assert_eq!(control.flush_wal().unwrap(), ordinal);
        control
    };
    let mut archive_first = hot_config();
    archive_first.table_write_bytes = Some(1);
    let control = append(archive_first, 1);
    wait_until(|| control.progress().table_ordinal == 1);
    assert_eq!(control.shutdown().unwrap().retired_segment, 0);
    assert_eq!(append(hot_config(), 2).shutdown().unwrap().table_ordinal, 1);

    let tip = Point { seq: 2, end: 2 };
    let retired = Point { seq: 1, end: 1 };
    let mut follow = Reader::open(&root, id, Start::After(Token::new(id, tip.end).unwrap()), Mode::Follow).unwrap();
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(2)));
    assert!(!follow.needs_poll().unwrap());
    assert!(
        BEFORE_REFRESH_GATE
            .replace(Some(Box::new(move || {
                // Retire the archived predecessor after F → L → H, before the gate.
                // The sampled endpoint is still retained, so refresh can return AtTip.
                let mut cleanup = hot_config();
                cleanup.wal_retention = Duration::ZERO;
                cleanup.cleanup_interval = Duration::from_millis(10);
                let (_layer, control) = start(&root, id, cleanup).unwrap();
                wait_until(|| control.progress().retired_segment == 1);
                assert_eq!(control.shutdown().unwrap().retired_segment, 1);
            })))
            .is_none()
    );

    assert!(matches!(follow.poll().unwrap(), Step::AtTip(2)));
    let window = follow.window.as_ref().unwrap();
    assert_eq!(window.view.floor, Point::ZERO);
    assert_eq!(window.head, tip);
    assert_eq!(follow.seen_floor, retired);
    assert_eq!(follow.seen_head, tip);
    assert_eq!(follow.root.floor().unwrap().point, follow.seen_floor);
    assert_eq!(follow.root.head().unwrap().tip, follow.seen_head);
    assert!(follow.needs_poll().unwrap(), "seen floor cannot substitute for validated floor");
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(2)));
    assert_eq!(follow.window.as_ref().unwrap().view.floor, retired);
    assert!(!follow.needs_poll().unwrap());
}

#[test]
fn idle_probe_checks_bindings_and_errors_stop_the_handle() {
    for name in ["root", "read-gate", "events.lance", "identity", "head"] {
        let scratch = scratch();
        let root = scratch.path().join("root");
        let id = Uuid::new_v4();
        initialize(&root, id).unwrap();
        let mut follow = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
        assert!(matches!(follow.poll().unwrap(), Step::AtTip(0)));
        let path = if name == "root" { root.clone() } else { root.join(name) };
        let saved = scratch.path().join("saved");
        fs::rename(&path, &saved).unwrap(); // keep the old inode alive
        match name {
            "root" => initialize(&path, id).unwrap(), // even a replacement with the same UUID
            "events.lance" => fs::create_dir(&path).unwrap(),
            "read-gate" => {
                fs::File::create_new(&path).unwrap();
            }
            "identity" | "head" => fs::write(&path, b"invalid").unwrap(),
            _ => unreachable!(),
        }
        let error = if matches!(name, "identity" | "head") {
            ReadError::InconsistentHistory
        } else {
            ReadError::RootBinding
        };
        assert_eq!(follow.needs_poll(), Err(error), "{name}");
        match name {
            "root" => fs::rename(&path, scratch.path().join("replacement")).unwrap(),
            "events.lance" => fs::remove_dir(&path).unwrap(),
            _ => fs::remove_file(&path).unwrap(),
        }
        fs::rename(&saved, &path).unwrap();
        assert_eq!(follow.needs_poll(), Err(error));
        assert_eq!(follow.poll().err(), Some(error));
    }
}

#[test]
fn runtime_refusal_does_not_poison_probe_or_poll() {
    let scratch = scratch();
    let root = scratch.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let mut follow = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(0)));
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    rt.block_on(async {
        assert_eq!(follow.needs_poll(), Err(ReadError::InvalidRuntime));
        assert_eq!(follow.poll().err(), Some(ReadError::InvalidRuntime));
    });
    assert!(!follow.needs_poll().unwrap());
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(0)));
}

#[test]
fn probe_latches_work_without_installing_its_samples() {
    let scratch = scratch();
    let root = scratch.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let mut follow = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(0)));
    let original = fs::read(root.join("head")).unwrap();
    // Inject a well-formed hint with no seal behind it; it is not a new cut.
    fs::write(root.join("head"), br#"{"tip":{"seq":1,"end":1},"phase":"Ready"}"#).unwrap();
    assert!(follow.needs_poll().unwrap());
    assert_eq!(follow.seen_head.end, 0);
    assert_eq!(follow.examined, 0);
    assert_eq!(follow.window.as_ref().unwrap().head.end, 0);
    fs::write(root.join("head"), original).unwrap();
    assert!(follow.needs_poll().unwrap(), "a later unchanged sample cannot clear demand");
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(0)));
    assert!(!follow.needs_poll().unwrap());

    fs::write(root.join("floor"), br#"{"point":{"seq":1,"end":1},"deleting":false}"#).unwrap();
    assert_eq!(follow.needs_poll(), Err(ReadError::InconsistentHistory), "floor cannot lie beyond head");
}

#[test]
fn caller_diagnostics_open_and_latch_once() {
    use crate::DIAGNOSTIC_TARGET;
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };
    use tracing::{Event, Level, Subscriber, field};
    use tracing_subscriber::{Layer, filter::filter_fn, layer::Context};

    #[derive(Default)]
    struct Fields(BTreeMap<&'static str, String>);
    impl field::Visit for Fields {
        fn record_str(&mut self, f: &field::Field, value: &str) {
            self.0.insert(f.name(), value.to_owned());
        }
        fn record_u64(&mut self, f: &field::Field, value: u64) {
            assert_eq!(f.name(), "cut_ordinal");
            self.0.insert(f.name(), value.to_string());
        }
        fn record_debug(&mut self, _: &field::Field, _: &dyn std::fmt::Debug) {
            panic!("non-primitive diagnostic field");
        }
    }
    type Recorded = (&'static str, Level, Fields);
    #[derive(Clone, Default)]
    struct Recorder(Arc<Mutex<Vec<Recorded>>>);
    impl<S: Subscriber> Layer<S> for Recorder {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            assert!(event.is_root());
            let mut fields = Fields::default();
            event.record(&mut fields);
            assert_eq!(fields.0.len(), event.metadata().fields().len());
            self.0.lock().unwrap().push((event.metadata().name(), *event.metadata().level(), fields));
        }
    }

    let scratch = scratch();
    let root = scratch.path().join("private-path");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let (layer, control) = start(&root, id, hot_config()).unwrap();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || tracing::info!(target: "demo", n = 1u64));
    assert_eq!(control.flush_wal().unwrap(), 1);
    control.shutdown().unwrap();

    let recorder = Recorder::default();
    let ops = recorder.clone().with_filter(filter_fn(|m| m.is_event() && m.target() == DIAGNOSTIC_TARGET));
    tracing::subscriber::with_default(tracing_subscriber::registry().with(ops), || {
        let gate = fs::File::open(root.join("read-gate")).unwrap();
        gate.lock().unwrap();
        assert_eq!(Reader::open(&root, id, Start::Beginning, Mode::Follow).err(), Some(ReadError::SourceBusy));
        drop(gate);
        assert_eq!(
            Reader::open(&root, Uuid::new_v4(), Start::Beginning, Mode::Follow).err(),
            Some(ReadError::WrongGeneration)
        );
        let mut probe = Reader::open(&root, id, Start::After(Token::new(id, 1).unwrap()), Mode::Follow).unwrap();
        let mut poll = Reader::open_with_options(&root, id, Start::SinceUs(u64::MAX), Mode::Follow, ReaderOptions::default()).unwrap();
        assert!(matches!(poll.poll(), Ok(Step::Progress)));
        for _ in 0..8 {
            for reader in [&mut probe, &mut poll] {
                assert!(matches!(reader.poll(), Ok(Step::AtTip(1))));
                assert!(!reader.needs_poll().unwrap());
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            assert_eq!(probe.needs_poll(), Err(ReadError::InvalidRuntime));
            assert_eq!(poll.poll().err(), Some(ReadError::InvalidRuntime));
        });
        assert!(!probe.needs_poll().unwrap());
        fs::write(root.join("head"), "private-invalid-register").unwrap();
        assert_eq!(probe.needs_poll(), Err(ReadError::InconsistentHistory));
        assert_eq!(poll.poll().err(), Some(ReadError::InconsistentHistory));
        for reader in [&mut probe, &mut poll] {
            assert_eq!(reader.needs_poll(), Err(ReadError::InconsistentHistory));
            assert_eq!(reader.poll().err(), Some(ReadError::InconsistentHistory));
        }
    });
    let actual = recorder.0.lock().unwrap();
    if !cfg!(feature = "diagnostics") {
        assert!(actual.is_empty(), "the default reader emits no operation events");
        return;
    }
    let actual = actual
        .iter()
        .map(|(name, level, fields)| (*name, *level, fields.0.iter().map(|(k, v)| (*k, v.as_str())).collect()));
    let expected = [
        ("reader.open", Level::WARN, BTreeMap::from([("error_code", "wrong_generation")])),
        (
            "reader.open",
            Level::DEBUG,
            BTreeMap::from([("mode", "follow"), ("start_kind", "after"), ("cut_ordinal", "1")]),
        ),
        (
            "reader.open",
            Level::DEBUG,
            BTreeMap::from([("mode", "follow"), ("start_kind", "since"), ("cut_ordinal", "1")]),
        ),
        (
            "reader.failed",
            Level::WARN,
            BTreeMap::from([("operation", "probe"), ("error_code", "invalid_history")]),
        ),
        (
            "reader.failed",
            Level::WARN,
            BTreeMap::from([("operation", "poll"), ("error_code", "invalid_history")]),
        ),
    ];
    assert_eq!(actual.collect::<Vec<_>>(), expected);
}
