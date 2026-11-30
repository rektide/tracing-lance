use super::*;
use serde_json::{Value, json};
use std::{
    cell::Cell,
    fmt,
    sync::{Arc, Mutex},
};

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

struct UploadError;
impl fmt::Display for UploadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("service offline")
    }
}
impl fmt::Debug for UploadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UploadError::Offline")
    }
}
impl std::error::Error for UploadError {}

#[tracing::instrument(target = "my_app", err)]
fn upload() -> std::result::Result<(), UploadError> {
    Err(UploadError)
}

fn open(root: &Path, generation: Uuid, config: Config) -> (CaptureLayer, Control) {
    initialize(root, generation).unwrap();
    start(root, generation, config).unwrap()
}

fn replay_rows(root: &Path, generation: Uuid, control: Control, count: u64, drops: u64) -> Vec<Record> {
    assert_eq!(control.flush_wal().unwrap(), count);
    let p = control.shutdown().unwrap();
    assert_eq!((p.enqueued, p.dropped, p.wal_ordinal, p.table_ordinal), (count, drops, count, 0));
    assert_eq!(
        p.drop_reasons,
        DropCounts {
            rejected_payload: drops,
            ..DropCounts::default()
        }
    );
    let mut reader = Reader::open(root, generation, Start::Beginning, Mode::Once).unwrap();
    drain(&mut reader, count)
}

fn replay(root: &Path, generation: Uuid, control: Control, count: u64, drops: u64) -> Vec<Value> {
    replay_rows(root, generation, control, count, drops)
        .into_iter()
        .map(|r| serde_json::from_str(&r.row.fields_json).unwrap())
        .collect()
}

#[test]
fn built_in_formatter_replays_tracing_representations_without_changing_types() {
    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let (layer, control) = open(&root, generation, Config::for_target_root("my_app"));
    emit(layer, || {
        let job = 7_u64;
        tracing::info!(target: "my_app", job, "finished job {job}");
        tracing::info!(target: "my_app", "finished job {job}");
        tracing::info!(target: "my_app", "literal");
        let (err, value) = (UploadError, UploadError);
        tracing::error!(target: "my_app", attempt = 3_u64, error = %err, details = ?value, "upload failed");
        tracing::info!(target: "my_app", message = "typed", native_error = &err as &dyn std::error::Error);
        tracing::info!(target: "my_app", message = %err);
        tracing::info!(target: "my_app", message = 8_u64, ok = true);
        let span = tracing::info_span!(target: "my_app", "span", initial = %err, late = tracing::field::Empty);
        span.record("late", tracing::field::debug(&value));
        drop(span);
        assert!(upload().is_err());
    });
    assert_eq!(
        replay(&root, generation, control, 13, 0),
        vec![
            json!([["message", "finished job 7"], ["job", 7]]),
            json!([["message", "finished job 7"]]),
            json!([["message", "literal"]]),
            json!([
                ["message", "upload failed"],
                ["attempt", 3],
                ["error", "service offline"],
                ["details", "UploadError::Offline"]
            ]),
            json!([["message", "typed"], ["native_error", "service offline"]]),
            json!([["message", "service offline"]]),
            json!([["message", 8], ["ok", true]]),
            json!([["initial", "service offline"]]),
            json!([["late", "UploadError::Offline"]]),
            json!([]),
            json!([]),
            json!([["error", "service offline"]]),
            json!([]),
        ]
    );
}

#[test]
fn override_withholds_before_formatting_and_preserves_mixed_duplicate_fields() {
    use tracing::{Dispatch, Event, Level, callsite::Callsite, field, metadata::Kind};

    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook_seen = seen.clone();
    let config = Config::for_target_root("my_app").with_opaque_field_formatter(move |field, value, out| {
        hook_seen.lock().unwrap().push(field.name());
        if field.name() == "details" {
            out.write_str("[withheld]")
        } else {
            default_opaque_field_formatter(field, value, out)
        }
    });
    let (layer, control) = open(&root, generation, config.clone());
    let calls = Cell::new(0);
    let side = SideEffect(&calls, "must not render");
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::error!(target: "my_app", attempt = 3_u64, error = %UploadError, details = ?side, "upload failed");
        let span = tracing::info_span!(target: "my_app", "span", details = %side, status = field::Empty);
        span.record("status", field::display(&UploadError));
        drop(span);
        // Raw dispatch can present multiple occurrences of the very same
        // field. Rendering must not shift positions or conflate them.
        let site = tracing::callsite!(name: "repeated", kind: Kind::EVENT, target: "my_app", level: Level::INFO, fields: field);
        let meta = site.metadata();
        let f = meta.fields().field("field").unwrap();
        let first = field::display(&UploadError);
        let last = field::debug(&UploadError);
        let values = [
            (&f, Some(&first as &dyn field::Value)),
            (&f, Some(&5_u64 as &dyn field::Value)),
            (&f, Some(&last as &dyn field::Value)),
        ];
        dispatch.event(&Event::new(meta, &meta.fields().value_set(&values)));
    });
    assert_eq!(calls.get(), 0);
    assert_eq!(*seen.lock().unwrap(), ["message", "error", "details", "details", "status", "field", "field"]);
    assert_eq!(
        replay(&root, generation, control, 5, 0),
        vec![
            json!([
                ["message", "upload failed"],
                ["attempt", 3],
                ["error", "service offline"],
                ["details", "[withheld]"]
            ]),
            json!([["details", "[withheld]"]]),
            json!([["status", "service offline"]]),
            json!([]),
            json!([["field", "service offline"], ["field", 5], ["field", "UploadError::Offline"]]),
        ]
    );
}

#[test]
fn strict_bypasses_hook_and_value_formatters_in_either_setter_order() {
    let calls = Cell::new(0);
    let side = SideEffect(&calls, "not rendered");
    let omitted = json!({"omitted":"debug"});
    for install_hook_last in [true, false] {
        let dir = scratch();
        let root = dir.path().join("root");
        let generation = Uuid::new_v4();
        let mut config = Config::for_target_root("my_app");
        if install_hook_last {
            config.message_mode = MessageMode::Strict;
        }
        config = config.with_opaque_field_formatter(|_, _, _| panic!("strict must bypass this hook"));
        if !install_hook_last {
            config.message_mode = MessageMode::Strict;
        }
        let (layer, control) = open(&root, generation, config);
        emit(layer, || {
            tracing::info!(target: "my_app", job = 7_u64, "{side} {side:?}");
            tracing::info!(target: "my_app", message = "explicit", debug = ?side, display = %side,
                native = &UploadError as &dyn std::error::Error);
            let span = tracing::info_span!(target: "my_app", "span", initial = %side, late = tracing::field::Empty);
            span.record("late", tracing::field::debug(&side));
        });
        assert_eq!(calls.get(), 0);
        assert_eq!(
            replay(&root, generation, control, 5, 0),
            vec![
                json!([["message", omitted], ["job", 7]]),
                json!([["message", "explicit"], ["debug", omitted], ["display", omitted], ["native", omitted]]),
                json!([["initial", omitted]]),
                json!([["late", omitted]]),
                json!([]),
            ]
        );
    }
}

#[test]
fn field_failures_are_isolated_but_row_and_typed_limits_still_reject() {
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
    let exact = "🦀".repeat(256);
    let hook_exact = exact.clone();
    let config = Config::for_target_root("my_app").with_opaque_field_formatter(move |field, value, out| {
        if field.name() == "ignored_errors" {
            out.write_str(&hook_exact)?;
            assert!(out.write_char('x').is_err());
            assert!(out.write_str("ignored").is_err());
            Ok(())
        } else {
            default_opaque_field_formatter(field, value, out)
        }
    });
    let (layer, control) = open(&root, generation, config);
    let escaped = "\0".repeat(1024);
    let s = escaped.as_str();
    let calls = Cell::new(0);
    let side = SideEffect(&calls, s);
    let too_long = format!("{exact}x");
    emit(layer, || {
        tracing::info!(target: "my_app", "{exact}");
        tracing::info!(target: "my_app", "{too_long}");
        tracing::info!(target: "my_app", failed = %Fail, ignored_errors = %UploadError, overflow = %IgnoreOverflow(&exact),
            healthy = %UploadError, typed = 7_u64);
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
        replay(&root, generation, control, 4, 3),
        vec![
            json!([["message", exact]]),
            json!([["message", {"omitted":"too_long"}]]),
            json!([
                ["failed", {"omitted":"format_error"}], ["ignored_errors", {"omitted":"too_long"}],
                ["overflow", {"omitted":"too_long"}], ["healthy", "service offline"], ["typed", 7]
            ]),
            json!([["message", "after failures"]]),
        ]
    );
}

#[test]
fn explicit_dispatch_during_formatting_does_not_reenter_or_create_unmatched_closes() {
    use tracing::{Dispatch, Event, Level, Span, callsite::Callsite, field, metadata::Kind, span};

    struct Nested<'a> {
        dispatch: &'a Dispatch,
        calls: &'a Cell<usize>,
        anchor: &'a Span,
        close_during_formatting: &'a Cell<Option<Span>>,
        nested_span: &'a Cell<Option<span::Id>>,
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

            let site = tracing::callsite!(name: "suppressed span", kind: Kind::SPAN, target: "my_app", level: Level::INFO, fields: detail);
            let meta = site.metadata();
            let values = meta.fields().value_set_all(&values);
            let transient = self.dispatch.new_span(&span::Attributes::new_root(meta, &values));
            assert!(self.dispatch.try_close(transient));
            self.nested_span.set(Some(self.dispatch.new_span(&span::Attributes::new_root(meta, &values))));

            // Even an already tracked span must not enqueue an update from
            // within the formatter. Its extensions are not held by this hook.
            let fields = self.anchor.metadata().unwrap().fields();
            self.dispatch
                .record(&self.anchor.id().unwrap(), &span::Record::new(&fields.value_set_all(&[Some(&message)])));
            drop(self.close_during_formatting.take());
            f.write_str("outer")
        }
    }

    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let (layer, control) = open(&root, generation, Config::for_target_root("my_app"));
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    let calls = Cell::new(0);
    tracing::dispatcher::with_default(&dispatch, || {
        let anchor = tracing::info_span!(target: "my_app", "anchor", detail = field::Empty);
        let close_during_formatting = Cell::new(Some(tracing::info_span!(target: "my_app", "tracked close")));
        let nested_span = Cell::new(None);
        let nested = Nested {
            dispatch: &dispatch,
            calls: &calls,
            anchor: &anchor,
            close_during_formatting: &close_during_formatting,
            nested_span: &nested_span,
        };
        anchor.record("detail", field::display(&nested));
        // A span skipped at open cannot produce a close later, even now
        // that formatting has ended.
        assert!(dispatch.try_close(nested_span.take().unwrap()));
        tracing::info!(target: "my_app", "after nesting");
    });
    assert_eq!(calls.get(), 0);
    let rows = replay_rows(&root, generation, control, 6, 0);
    assert_eq!(
        rows.iter().map(|r| r.row.kind.as_str()).collect::<Vec<_>>(),
        ["span_open", "span_open", "span_close", "span_update", "event", "span_close"]
    );
    assert_eq!(rows[1].row.name, "tracked close");
    assert_eq!(rows[2].row.span_id, rows[1].row.span_id);
    assert_eq!(rows[3].row.span_id, rows[0].row.span_id);
    assert_eq!(rows[3].row.fields_json, r#"[["detail","outer"]]"#);
    assert_eq!(rows[4].row.fields_json, r#"[["message","after nesting"]]"#);
    assert_eq!(rows[5].row.span_id, rows[0].row.span_id);
}

#[test]
fn hook_panic_unwinds_without_leaving_capture_suppressed() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use tracing::field;

    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    let config = Config::for_target_root("my_app").with_opaque_field_formatter(|field, value, out| {
        if field.name() == "panic" {
            out.write_str("partial")?;
            panic!("application hook panic");
        }
        default_opaque_field_formatter(field, value, out)
    });
    let (layer, control) = open(&root, generation, config);
    emit(layer, || {
        let span = tracing::info_span!(target: "my_app", "span", panic = field::Empty, detail = field::Empty);
        let panic = catch_unwind(AssertUnwindSafe(|| span.record("panic", field::display(&UploadError))));
        assert_eq!(panic.unwrap_err().downcast_ref::<&str>(), Some(&"application hook panic"));
        span.record("detail", field::display(&UploadError));
        tracing::info!(target: "my_app", "after panicking");
    });
    assert_eq!(
        replay(&root, generation, control, 4, 0),
        vec![
            json!([]),
            json!([["detail", "service offline"]]),
            json!([["message", "after panicking"]]),
            json!([])
        ]
    );
}
