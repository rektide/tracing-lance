use super::{Mode, Reader, ReaderOptions, Start, Step, Token};
use std::{cell::RefCell, fs, os::unix::fs::PermissionsExt, path::PathBuf, rc::Rc, time::Duration};
use tracing_lance::{Config, initialize, start};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

thread_local! {
    static BEFORE_REFRESH_GATE: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

pub(super) fn before_refresh_gate() {
    if let Some(publish) = BEFORE_REFRESH_GATE.take() {
        publish();
    }
}

#[test]
fn refresh_observes_new_seal_without_extending_the_sampled_cut() {
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/reader");
    fs::create_dir_all(&scratch).unwrap();
    let scratch = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(scratch.canonicalize().unwrap())
        .unwrap();
    let root = scratch.path().join("root");
    let id = Uuid::from_u128(44);
    initialize(&root, id).unwrap();
    let mut config = Config::new("demo");
    config.table_write_interval = Duration::from_secs(3600);
    config.cleanup_interval = config.table_write_interval;
    config.table_write_bytes = None;
    let (layer, control) = start(&root, id, config).unwrap();
    let control = Rc::new(control);
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    let publish = move |ordinal| {
        tracing::dispatcher::with_default(&dispatch, || tracing::info!(target: "demo", ordinal));
        assert_eq!(control.flush().unwrap(), ordinal);
    };
    let publish_before_gate = |ordinal| {
        let publish = publish.clone();
        assert!(BEFORE_REFRESH_GATE.replace(Some(Box::new(move || publish(ordinal)))).is_none());
    };
    publish(1);
    let mut follow = Reader::open(&root, id, Start::Beginning, Mode::Follow).unwrap();
    assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 1));
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(1)));
    // Flush through the real writer after the refresh samples H=1, but before
    // it takes the shared gate. The gate observes h=2 and validates only H=1.
    publish_before_gate(2);
    assert!(matches!(follow.poll().unwrap(), Step::Progress), "newer gate head must not report idle");
    assert_eq!(follow.examined, 1);
    assert_eq!(follow.window.as_ref().unwrap().head.end, 1);
    assert_eq!(follow.seen_head.end, 2);
    assert!(matches!(follow.poll().unwrap(), Step::Progress)); // Validate the new cut.
    assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 2));
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(2)));

    // The same interleaving during Once open still freezes the sampled cut.
    publish_before_gate(3);
    let mut once = Reader::open(&root, id, Start::Beginning, Mode::Once).unwrap();
    assert_eq!(once.seen_head.end, 3);
    assert!(matches!(once.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 1));
    assert!(matches!(once.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 2));
    assert!(matches!(once.poll().unwrap(), Step::Done(2)));

    let opt_out = ReaderOptions::default().reobserve_newer_head(false);
    let mut follow = Reader::open_with_options(&root, id, Start::Beginning, Mode::Follow, opt_out).unwrap();
    for ordinal in 1..=3 {
        assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == ordinal));
    }
    publish_before_gate(4);
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(3)));
    assert_eq!(follow.window.as_ref().unwrap().head.end, 3);
    assert_eq!(follow.seen_head.end, 4);
    assert!(matches!(follow.poll().unwrap(), Step::Progress));
    assert!(matches!(follow.poll().unwrap(), Step::Rows(rows) if rows.len() == 1 && rows[0].ordinal() == 4));
    assert!(matches!(follow.poll().unwrap(), Step::AtTip(4)));

    publish_before_gate(5);
    let after_four = Start::After(Token::new(id, 4).unwrap());
    let mut once = Reader::open_with_options(&root, id, after_four, Mode::Once, opt_out).unwrap();
    assert_eq!(once.seen_head.end, 5);
    assert!(matches!(once.poll().unwrap(), Step::Done(4)));
}
