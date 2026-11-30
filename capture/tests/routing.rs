#[path = "../examples/routing/demo.rs"]
mod demo;

use serde_json::{Value, json};
use std::{fs, path::Path};
use tracing_lance::DIAGNOSTIC_TARGET;
use tracing_lance_reader::Record;

fn scratch() -> tempfile::TempDir {
    demo::scratch(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/routing")).unwrap()
}

fn read(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn event(target: &str, name: &str, level: &str, fields: Value) -> Value {
    json!({"target": target, "name": name, "level": level, "root": true, "fields": fields})
}

fn projected_fields() -> Value {
    json!({"schema_version": 1, "journal_realtime_usec": 2, "journal_monotonic_usec": 1,
        "journal_boot_id": "00000000000000000000000000000000", "producer_target": demo::JOURNAL_OPS, "journal_priority": 3})
}

fn capture_ops(rows: u64, retained_bytes: u64) -> Vec<Value> {
    if !cfg!(feature = "diagnostics") {
        return Vec::new();
    }
    let op = |name, level, fields| event(DIAGNOSTIC_TARGET, name, level, fields);
    let snapshot = |wal, bytes| {
        json!({"enqueued": rows, "dropped": 0, "wal_ordinal": wal, "table_ordinal": 0, "unmaterialized_bytes": bytes,
            "retired_segment": 0, "maintenance_errors": 0, "wal_failed": false, "dropped_queue_full": 0,
            "dropped_contended": 0, "dropped_payload": 0, "dropped_unavailable": 0, "dropped_clock": 0})
    };
    vec![
        op("capture.initialize", "DEBUG", json!({"outcome": "ok"})),
        op("capture.start", "DEBUG", json!({"outcome": "ok"})),
        op("capture.progress", "INFO", snapshot(0, 0)),
        op("capture.flush", "DEBUG", json!({"wal_ordinal": rows})),
        op("capture.shutdown", "INFO", snapshot(rows, retained_bytes)),
    ]
}

fn without_reader_open(path: &Path) -> Vec<Value> {
    // This harness runs in all four feature combinations; Cargo doesn't expose
    // dependency feature cfgs here. The gated example test asserts the exact
    // reader frame in each composed route. Ignore only that callsite here.
    read(path)
        .into_iter()
        .filter(|e| e["target"] != DIAGNOSTIC_TARGET || e["name"] != "reader.open")
        .collect()
}

#[test]
fn external_routes_only_select_exact_event_metadata() {
    assert_eq!(DIAGNOSTIC_TARGET, tracing_lance_reader::DIAGNOSTIC_TARGET);
    let d = scratch();
    let file = |name| d.path().join(name);
    let out = |name| demo::Output::create(&file(name)).unwrap();
    let split = demo::external_split(&file("split-root"), out("records"), out("ops")).unwrap();
    let shared = demo::shared(&file("shared-root"), out("both")).unwrap();
    for run in [split, shared] {
        assert_eq!((run.progress.wal_ordinal, run.progress.dropped, run.rows.len()), (0, 0, 0));
    }
    let record = event(demo::RECORD_TARGET, "journal.record", "INFO", projected_fields());
    assert_eq!(read(&file("records")), std::slice::from_ref(&record));
    let mut union = capture_ops(0, 0);
    assert_eq!(without_reader_open(&file("ops")), union);
    // Traffic in both routes occurs after start and before the report.
    union.insert(if cfg!(feature = "diagnostics") { 2 } else { 0 }, record);
    assert_eq!(without_reader_open(&file("both")), union);
}

fn check_record(record: &Record, ordinal: u64) {
    let r = &record.row;
    assert_eq!(record.ordinal(), ordinal);
    assert_eq!(
        (r.kind.as_str(), r.level.as_str(), r.target.as_str(), r.name.as_str()),
        ("event", "INFO", demo::RECORD_TARGET, "journal.record")
    );
    assert_eq!((r.span_id, r.parent_id), (None, None));
    let fields: Vec<(String, Value)> = serde_json::from_str(&r.fields_json).unwrap();
    assert_eq!(fields.len(), 6);
    assert_eq!(Value::Object(fields.into_iter().collect()), projected_fields());
}

#[test]
fn lance_records_and_ops_do_not_feed_back() {
    let d = scratch();
    let ops = d.path().join("ops");
    let run = demo::split(&d.path().join("observed"), Some(demo::Output::create(&ops).unwrap())).unwrap();
    let silent = demo::split(&d.path().join("silent"), None).unwrap();
    assert_eq!(without_reader_open(&ops), capture_ops(1, run.progress.unmaterialized_bytes));
    for run in [run, silent] {
        assert_eq!((run.progress.wal_ordinal, run.progress.enqueued, run.progress.dropped), (1, 1, 0));
        let [record] = run.rows.as_slice() else {
            panic!("expected exactly one record")
        };
        check_record(record, 1);
        assert!(run.progress.unmaterialized_bytes > 0);
    }
}

#[test]
fn lance_union_captures_journal_span_but_not_as_record_parent() {
    let d = scratch();
    let run = demo::store(
        &d.path().join("source"),
        None,
        |m| demo::is_record(m) || m.target() == demo::JOURNAL_OPS,
        || {
            let span = tracing::info_span!(target: demo::JOURNAL_OPS, "upstream", count = 1u64);
            span.in_scope(|| demo::record(None));
        },
    )
    .unwrap();
    assert_eq!((run.progress.wal_ordinal, run.progress.enqueued, run.progress.dropped), (3, 3, 0));
    let [open, record, close] = run.rows.as_slice() else {
        panic!("expected span open, record, span close")
    };
    check_record(record, 2);
    assert_eq!((open.ordinal(), close.ordinal()), (1, 3));
    for (row, kind, fields) in [(&open.row, "span_open", r#"[["count",1]]"#), (&close.row, "span_close", "[]")] {
        assert_eq!(
            (row.target.as_str(), row.name.as_str(), row.level.as_str()),
            (demo::JOURNAL_OPS, "upstream", "INFO")
        );
        assert_eq!((row.kind.as_str(), row.fields_json.as_str(), row.parent_id), (kind, fields, None));
    }
    assert!(open.row.span_id.is_some());
    assert_eq!(open.row.span_id, close.row.span_id);
}

#[test]
fn record_projection_accepts_16_declared_fields_and_rejects_17() {
    let d = scratch();
    let run = demo::store(
        &d.path().join("source"),
        None,
        |m| {
            if !demo::is_record(m) {
                return false;
            }
            let growth = m.fields().field("extension").is_some();
            assert_eq!(m.fields().len(), if growth { 17 } else { 16 });
            true
        },
        || {
            demo::record(None);
            // Same v1 shape plus a declared but unpopulated field. Use a
            // distinct timestamp so replay proves which callsite survived.
            tracing::event!(name: "journal.record", target: demo::RECORD_TARGET, parent: None, tracing::Level::INFO,
                schema_version = 1u64,
                journal_realtime_usec = 99u64,
                journal_monotonic_usec = 1u64,
                journal_boot_id = "00000000000000000000000000000000",
                producer_target = demo::JOURNAL_OPS,
                journal_priority = 3u64,
                journal_message = None::<&str>,
                message_id = None::<&str>,
                jl_span_version = None::<u64>,
                jl_span_phase = None::<&str>,
                jl_trace_id = None::<&str>,
                jl_span_id = None::<&str>,
                jl_parent_span_id = None::<&str>,
                jl_span_name = None::<&str>,
                jl_start_unix_usec = None::<u64>,
                jl_elapsed_usec = None::<u64>,
                extension = None::<u64>,
            );
        },
    )
    .unwrap();
    assert_eq!((run.progress.wal_ordinal, run.progress.enqueued, run.progress.dropped), (1, 1, 1));
    let [record] = run.rows.as_slice() else {
        panic!("expected only the supported projection")
    };
    check_record(record, 1);
}

#[test]
fn oversized_projected_record_is_one_whole_drop() {
    let d = scratch();
    let ops = d.path().join("ops");
    let run = demo::store(&d.path().join("source"), Some(demo::Output::create(&ops).unwrap()), demo::is_record, || {
        demo::record(Some(&"x".repeat(1025)));
        demo::record(None);
    })
    .unwrap();
    assert_eq!((run.progress.wal_ordinal, run.progress.enqueued, run.progress.dropped), (1, 1, 1));
    assert_eq!(run.progress.drop_reasons.rejected_payload, 1);
    let mut expected = capture_ops(1, run.progress.unmaterialized_bytes);
    if cfg!(feature = "diagnostics") {
        for snapshot in [2, 4] {
            expected[snapshot]["fields"]["dropped"] = json!(1);
            expected[snapshot]["fields"]["dropped_payload"] = json!(1);
            assert_eq!(expected[snapshot]["fields"].as_object().unwrap().len(), 13);
        }
    }
    assert_eq!(without_reader_open(&ops), expected);
    let [record] = run.rows.as_slice() else {
        panic!("expected one supported row after dropping the oversized row")
    };
    check_record(record, 1);
}
