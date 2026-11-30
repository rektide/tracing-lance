use super::*;
use serde_json::{Value, json};
use std::{cell::Cell, fmt};

struct SideEffect<'a>(&'a Cell<usize>, &'a str);
impl fmt::Display for SideEffect<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.set(self.0.get() + 1);
        f.write_str(self.1)
    }
}
impl fmt::Debug for SideEffect<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

fn open(root: &Path, generation: Uuid, config: Config) -> (CaptureLayer, Control) {
    initialize(root, generation).unwrap();
    start(root, generation, config).unwrap()
}

fn replay(root: &Path, generation: Uuid, control: Control, count: u64, drops: u64) -> Vec<Value> {
    assert_eq!(control.flush_wal().unwrap(), count);
    let p = control.shutdown().unwrap();
    assert_eq!((p.enqueued, p.dropped, p.wal_ordinal, p.table_ordinal), (count, drops, count, 0));
    let mut reader = Reader::open(root, generation, Start::Beginning, Mode::Once).unwrap();
    drain(&mut reader, count)
        .into_iter()
        .map(|r| serde_json::from_str(&r.row.fields_json).unwrap())
        .collect()
}

#[test]
fn rendered_messages_replay_independently_from_typed_fields() {
    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let (layer, control) = open(&root, generation, Config::for_target_root("my_app"));
    let calls = Cell::new(0);
    let side = SideEffect(&calls, "formatted");
    emit(layer, || {
        let job = 7_u64;
        tracing::info!(target: "my_app", job, "finished job {job}");
        tracing::info!(target: "my_app", "finished job {job}");
        tracing::info!(target: "my_app", "literal");
        tracing::info!(target: "my_app", message = "typed", debug = ?side, display = %side);
        tracing::info!(target: "my_app", message = %side);
        tracing::info!(target: "my_app", message = 8_u64, ok = true);
        drop(tracing::info_span!(target: "my_app", "span", message = ?side));
    });
    assert_eq!(calls.get(), 1);
    let omitted = json!({"omitted":"debug"});
    assert_eq!(
        replay(&root, generation, control, 8, 0),
        vec![
            json!([["message", "finished job 7"], ["job", 7]]),
            json!([["message", "finished job 7"]]),
            json!([["message", "literal"]]),
            json!([["message", "typed"], ["debug", omitted], ["display", omitted]]),
            json!([["message", "formatted"]]),
            json!([["message", 8], ["ok", true]]),
            json!([["message", omitted]]),
            json!([]),
        ]
    );
}

#[test]
fn strict_messages_never_call_application_formatters() {
    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let mut config = Config::for_target_root("my_app");
    config.message_mode = MessageMode::Strict;
    let (layer, control) = open(&root, generation, config);
    let calls = Cell::new(0);
    let side = SideEffect(&calls, "not rendered");
    emit(layer, || {
        tracing::info!(target: "my_app", job = 7_u64, "{side} {side:?}");
        tracing::info!(target: "my_app", message = %side);
        tracing::info!(target: "my_app", message = "explicit", debug = ?side, display = %side);
    });
    assert_eq!(calls.get(), 0);
    let omitted = json!({"omitted":"debug"});
    assert_eq!(
        replay(&root, generation, control, 3, 0),
        vec![
            json!([["message", omitted], ["job", 7]]),
            json!([["message", omitted]]),
            json!([["message", "explicit"], ["debug", omitted], ["display", omitted]]),
        ]
    );
}

#[test]
fn formatting_failure_and_byte_limits_drop_whole_rows() {
    struct Fail;
    impl fmt::Display for Fail {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("partial")?;
            Err(fmt::Error)
        }
    }
    struct IgnoreOverflow<'a>(&'a str);
    impl fmt::Display for IgnoreOverflow<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)?;
            assert!(f.write_str("x").is_err());
            let _ = f.write_str("ignored");
            Ok(())
        }
    }

    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let (layer, control) = open(&root, generation, Config::for_target_root("my_app"));
    let exact = "🦀".repeat(256);
    let escaped = "\0".repeat(1024);
    let s = escaped.as_str();
    let calls = Cell::new(0);
    let side = SideEffect(&calls, s);
    let too_long = format!("{exact}x");
    emit(layer, || {
        tracing::info!(target: "my_app", "{exact}");
        tracing::info!(target: "my_app", "{too_long}");
        tracing::info!(target: "my_app", "{}", IgnoreOverflow(&exact));
        tracing::info!(target: "my_app", "{Fail}");
        tracing::info!(target: "elsewhere", "{side}");
        tracing::info!(target: "my_app", later = too_long.as_str(), "{side}");
        // Ten escaped strings don't fit even with an empty message. Nine fit
        // provisionally, but the rendered tenth string tips the row over 64 KiB.
        tracing::info!(target: "my_app", a=s,b=s,c=s,d=s,e=s,f=s,g=s,h=s,i=s,j=s, "{side}");
        assert_eq!(calls.get(), 0);
        tracing::info!(target: "my_app", a=s,b=s,c=s,d=s,e=s,f=s,g=s,h=s,i=s, "{side}");
        tracing::info!(target: "my_app", "after failures");
    });
    assert_eq!(calls.get(), 1);
    assert_eq!(
        replay(&root, generation, control, 2, 6),
        vec![json!([["message", exact]]), json!([["message", "after failures"]])]
    );
}

#[test]
fn nested_events_delivered_to_capture_during_rendering_do_not_reenter() {
    use tracing::{Dispatch, Event, Level, callsite::Callsite, field, metadata::Kind};

    struct Nested<'a> {
        dispatch: &'a Dispatch,
        calls: &'a Cell<usize>,
    }
    impl fmt::Display for Nested<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            tracing::info!(target: "my_app", "nested macro");
            // This bypasses tracing's current-dispatch reentrancy protection.
            let site = tracing::callsite!(name: "nested explicit", kind: Kind::EVENT, target: "my_app", level: Level::INFO, fields: message);
            let meta = site.metadata();
            let message = field::display(SideEffect(self.calls, "nested explicit"));
            let values = [Some(&message as &dyn field::Value)];
            self.dispatch.event(&Event::new(meta, &meta.fields().value_set_all(&values)));
            f.write_str("outer")
        }
    }

    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let (layer, control) = open(&root, generation, Config::for_target_root("my_app"));
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    let calls = Cell::new(0);
    let nested = Nested {
        dispatch: &dispatch,
        calls: &calls,
    };
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "my_app", "{nested}");
        tracing::info!(target: "my_app", "after nesting");
    });
    assert_eq!(calls.get(), 0);
    assert_eq!(
        replay(&root, generation, control, 2, 0),
        vec![json!([["message", "outer"]]), json!([["message", "after nesting"]])]
    );
}
