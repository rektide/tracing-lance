use arrow_schema::{DataType, Field};
use std::{
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};
use tracing_lance::{
    ArchiveOwner, ArchivePolicy, CaptureId, Control, FieldCounts, FieldValue, MessageMode, Observation, ProducerConfig, SlotError, Source, TableLayout,
};
use tracing_subscriber::prelude::*;

#[path = "mapping/observation.rs"]
mod observation;

fn rows(source: &Source, run: CaptureId) -> Vec<Observation> {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let tail = source.wal_tailer(run).await.unwrap();
        let mut rows = Vec::new();
        for pos in 1.. {
            let Some(entry) = tail.read_entry(pos).await.unwrap() else {
                break;
            };
            for batch in entry.batches {
                for (key, row) in source.layout().decode(&batch).unwrap() {
                    assert_eq!(key.capture_id, run);
                    assert_eq!(key.producer_seq.get(), rows.len() as u64 + 1);
                    rows.push(row);
                }
            }
        }
        rows
    })
}

fn one(control: &Control, emit: impl FnMut()) {
    one_inner(control, emit);
}

#[test]
fn a_rejected_open_still_names_a_parent_and_directed_predecessor() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    // A try-lock contention can reject a non-repeatable Registry callback.
    // If that happens, repeat the fixture in a new run, never retry its rows.
    for _ in 0..32 {
        let config = ProducerConfig::for_target_root("mapping_test");
        let (layer, control) = source.start(config).unwrap();
        let run = control.capture_id();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            let too_large = "x".repeat(1025);
            let lost = tracing::info_span!(target: "mapping_test", parent: None, "lost", large = too_large.as_str());
            let subject = tracing::info_span!(target: "mapping_test", parent: &lost, "subject");
            subject.follows_from(&lost);
            tracing::info!(target: "mapping_test", parent: &lost, witness = true);
            drop(subject);
            drop(lost);
        });
        control.flush_wal().unwrap();
        let drops = control.drop_counts();
        control.shutdown().unwrap();
        assert_eq!(drops.rejected_payload, 1);
        if drops.contended > 0 {
            continue;
        }
        let rows = rows(&source, run);
        assert_eq!(
            rows.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>(),
            ["span_open", "span_follows_from", "event", "span_close", "span_close"]
        );
        let subject = rows[0].span_id.unwrap();
        let lost = rows[4].span_id.unwrap();
        assert_ne!(subject, lost);
        assert_eq!(rows[0].parent_id, Some(lost));
        assert_eq!(rows[1].span_id, Some(subject));
        assert_eq!(rows[1].parent_id, Some(lost));
        assert_eq!(
            rows[1].related,
            Some(tracing_lance::SpanKey {
                capture_id: run,
                span_id: lost
            })
        );
        assert_eq!(rows[2].parent_id, Some(lost));
        assert_eq!(rows[3].span_id, Some(subject));
        return;
    }
    panic!("could not admit the fixture after 32 independent runs");
}

fn one_inner(control: &Control, mut emit: impl FnMut()) {
    let start = control.progress().through_seq;
    for _ in 0..100 {
        emit();
        if control.flush_wal().unwrap().through_seq > start {
            return;
        }
    }
    panic!("event never admitted: {:?}", control.drop_counts());
}

struct Detail<'a>(&'a AtomicUsize, u8);
impl fmt::Debug for Detail<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fetch_add(1, Relaxed);
        match self.1 {
            1 => {
                let _ = f.write_str(&"x".repeat(1025));
                Ok(())
            }
            2 => Err(fmt::Error),
            _ => f.write_str("detail"),
        }
    }
}

#[test]
fn mapper_is_whole_observation_and_controls_formatting() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let callback_calls = calls.clone();
    let formats = AtomicUsize::new(0);
    let config = ProducerConfig::for_target_root("mapping_test").with_mapper("http", move |view, out| {
        callback_calls.fetch_add(1, Relaxed);
        assert_eq!(view.context.kind, "event");
        assert_eq!(view.inputs[0].name, "details");
        assert!(view.inputs[0].value.is_none());
        assert!(view.context.file.is_none());
        let Some(FieldValue::U64(status)) = view.inputs[1].value else {
            panic!("wrong status type");
        };
        out.copy(1);
        if status >= 500 {
            out.render(0);
            out.render(0);
        }
    });
    let (layer, control) = source.start(config).unwrap();
    let run = control.capture_id();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        for (status, mode) in [(200_u64, 0), (500, 0), (503, 1), (504, 2)] {
            one(
                &control,
                || tracing::event!(target:"mapping_test",tracing::Level::INFO,details=?Detail(&formats,mode),status),
            );
        }
    });
    let omitted = control.field_counts();
    let rejected = control.drop_counts();
    assert_eq!(
        rejected.queue_full + rejected.unavailable + rejected.rejected_payload + rejected.clock_unavailable,
        0
    );
    assert_eq!(calls.load(Relaxed), 4 + rejected.contended as usize);
    assert!(formats.load(Relaxed) >= 3);
    assert!(omitted.omitted_too_long >= 2 && omitted.omitted_format_error >= 2);
    control.shutdown().unwrap();
    let rows = rows(&source, run);
    assert_eq!(rows.len(), 4);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.fields[0].name, "status");
        assert_eq!(row.fields.len(), if i == 0 { 1 } else { 3 });
        for detail in row.fields.iter().skip(1) {
            match (&detail.value, i) {
                (FieldValue::Text(s), 1) => assert_eq!(s, "detail"),
                (FieldValue::Omitted(s), 2) => assert_eq!(s, "too_long"),
                (FieldValue::Omitted(s), 3) => assert_eq!(s, "format_error"),
                _ => panic!("unexpected detail"),
            }
        }
    }
}

#[test]
fn runtime_slots_two_producers_and_checked_omissions_survive_archive() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("traces");
    let layout = TableLayout::list_struct([
        Field::new("unsigned", DataType::UInt64, true),
        Field::new("decimal", DataType::Decimal128(18, 2), true),
    ])
    .unwrap();
    let source = Source::create(&path, layout).unwrap();
    assert!(Source::create(&path, TableLayout::tagged_jsonb()).is_err());
    assert!(Source::open(&path, tracing_lance::SourceId(uuid::Uuid::new_v4())).is_err());
    let other = Source::open(&path, source.id()).unwrap();
    let slots = other.layout().fields();
    slots.require_slot("decimal", &DataType::Decimal128(18, 2)).unwrap();
    assert!(slots.require_slot("unsigned", &DataType::Int64).is_err());
    let diagnostics = Arc::new(Mutex::new(0));
    let output = diagnostics.clone();
    let mut strict = ProducerConfig::for_target_root("mapping_test")
        .with_mapper("numeric", |view, out| {
            out.emit_from(view.inputs[0].index, "bad", "unsigned", FieldValue::I64(7));
            out.emit_to("good", "decimal", FieldValue::Decimal128(-1230, 18, 2));
            out.u64_as_i64("huge", "i64", u64::MAX);
            out.copy(0);
        })
        .with_checked_diagnostics(move |m| {
            assert_eq!(m.mapper, "numeric");
            assert_eq!(m.attempted_type, DataType::Int64);
            match m.output_name.as_str() {
                "bad" => assert_eq!(
                    (m.input, m.attempted_slot.as_str(), m.reason),
                    (Some(("opaque", 0)), "unsigned", SlotError::Incompatible)
                ),
                "huge" => assert_eq!((m.input, m.attempted_slot.as_str(), m.reason), (None, "i64", SlotError::Overflow)),
                _ => panic!("unexpected diagnostic: {m:?}"),
            }
            *output.lock().unwrap() += 1;
        });
    strict.message_mode = MessageMode::Strict;
    let (a, actl) = source.start(strict).unwrap();
    let (b, bctl) = other
        .start(ProducerConfig::for_target_root("mapping_test").with_mapper("unsigned", |_, out| {
            out.emit("wide", FieldValue::I128(i128::MIN));
            out.emit_to("good", "unsigned", FieldValue::U64(u64::MAX));
            out.emit_to("good", "unsigned", FieldValue::U64(u64::MAX));
        }))
        .unwrap();
    let formats = AtomicUsize::new(0);
    tracing::subscriber::with_default(tracing_subscriber::registry().with(a), || {
        one(&actl, || tracing::event!(target:"mapping_test",tracing::Level::INFO,opaque=?Detail(&formats,0)));
    });
    assert_eq!(formats.load(Relaxed), 0);
    assert!(*diagnostics.lock().unwrap() >= 1);
    let fields = actl.field_counts();
    assert_eq!(fields.omitted_incompatible, fields.omitted_overflow);
    assert_eq!(fields.omitted_debug, fields.omitted_overflow);
    assert_eq!(actl.drop_counts().rejected_payload, 0);
    tracing::subscriber::with_default(tracing_subscriber::registry().with(b), || {
        one(&bctl, || tracing::event!(target:"mapping_test",tracing::Level::INFO, {}));
    });
    let a = actl.shutdown().unwrap().capture_id;
    let b = bctl.shutdown().unwrap().capture_id;
    assert_ne!(a, b);
    assert_eq!(
        rows(&source, a)[0].fields.iter().map(|f| &*f.slot).collect::<Vec<_>>(),
        ["omitted", "decimal", "omitted", "omitted"]
    );
    assert_eq!(
        rows(&source, b)[0].fields.iter().map(|f| &*f.slot).collect::<Vec<_>>(),
        ["i128", "unsigned", "unsigned"]
    );
    let mut owner = ArchiveOwner::open(&source, ArchivePolicy::default()).unwrap();
    let progress = owner.step().unwrap();
    assert!(progress.shard_errors.is_empty(), "{progress:?}");
    assert_eq!(owner.view().coverage(a).through_seq, 1);
    assert_eq!(owner.view().coverage(b).through_seq, 1);
    assert_eq!(progress.archived_rows, 2);
}

#[test]
fn two_narrow_producers_persist_numeric_siblings_without_omission_slots() {
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("traces");
    let dt = DataType::Decimal128(2, 0);
    let layout = TableLayout::list_struct_slots([Field::new("i64", DataType::Int64, true), Field::new("cents", dt.clone(), true)]).unwrap();
    let source = Source::create(&path, layout.clone()).unwrap();
    let other = Source::open(&path, source.id()).unwrap();
    assert_eq!(other.layout(), &layout);
    assert_eq!(
        source.layout().fields().slots().collect::<Vec<_>>(),
        [("i64", &DataType::Int64), ("cents", &dt)]
    );
    assert!(source.schema().field_with_name("pid").is_err());
    let DataType::List(item) = source.schema().field_with_name("fields").unwrap().data_type() else {
        panic!("expected typed list")
    };
    let DataType::Struct(children) = item.data_type() else {
        panic!("expected typed struct")
    };
    assert_eq!(
        children.iter().map(|f| (f.name().as_str(), f.data_type(), f.is_nullable())).collect::<Vec<_>>(),
        [("name", &DataType::Utf8, false), ("i64", &DataType::Int64, true), ("cents", &dt, true),]
    );
    let checked = Arc::new(Mutex::new(Vec::new()));
    let diagnostics = checked.clone();
    let (a, actl) = source
        .start(
            ProducerConfig::for_target_root("mapping_test")
                .with_mapper("decimal", |view, out| {
                    out.emit_to("process.pid", "cents", FieldValue::Decimal128(-99, 2, 0));
                    out.emit_to("decimal-overflow", "cents", FieldValue::Decimal128(100, 2, 0));
                    // Count this as a mismatch even though its coefficient is also too large.
                    out.emit_to("wrong-scale", "cents", FieldValue::Decimal128(100, 2, 1));
                    out.render(view.inputs[0].index);
                    out.emit_to("process.pid", "cents", FieldValue::Decimal128(99, 2, 0));
                })
                .with_checked_diagnostics(move |d| {
                    diagnostics
                        .lock()
                        .unwrap()
                        .push((d.output_name.clone(), d.attempted_type.clone(), d.reason, d.input));
                }),
        )
        .unwrap();
    let mut config = ProducerConfig::for_target_root("mapping_test");
    config.message_mode = MessageMode::Strict;
    let (b, bctl) = other.start(config).unwrap();
    let formats = AtomicUsize::new(0);
    tracing::subscriber::with_default(tracing_subscriber::registry().with(a), || {
        one(
            &actl,
            || tracing::event!(target: "mapping_test", tracing::Level::INFO, opaque = ?Detail(&formats, 0)),
        );
    });
    tracing::subscriber::with_default(tracing_subscriber::registry().with(b), || {
        one(
            &bctl,
            || tracing::event!(target: "mapping_test", tracing::Level::INFO, one = -7_i64, missing = true, opaque = ?Detail(&formats, 0), two = 8_i64),
        );
    });
    assert_eq!(formats.load(Relaxed), 0);
    let a_attempts = 1 + actl.drop_counts().contended;
    let b_attempts = 1 + bctl.drop_counts().contended;
    assert_eq!(
        actl.field_counts(),
        FieldCounts {
            omitted_overflow: a_attempts,
            omitted_incompatible: 2 * a_attempts,
            ..Default::default()
        }
    );
    assert_eq!(
        bctl.field_counts(),
        FieldCounts {
            omitted_debug: b_attempts,
            omitted_incompatible: b_attempts,
            ..Default::default()
        }
    );
    assert_eq!(actl.drop_counts().rejected_payload + bctl.drop_counts().rejected_payload, 0);
    let checked = checked.lock().unwrap();
    assert_eq!(checked.len(), (3 * a_attempts) as usize);
    let (attempts, leftover) = checked.as_chunks::<3>();
    assert!(leftover.is_empty());
    for attempt in attempts {
        let got: Vec<_> = attempt
            .iter()
            .map(|(name, ty, cause, input)| (name.as_str(), ty.clone(), *cause, *input))
            .collect();
        assert_eq!(
            got,
            [
                ("decimal-overflow", dt.clone(), SlotError::Overflow, None),
                ("wrong-scale", DataType::Decimal128(2, 1), SlotError::Incompatible, None),
                ("opaque", DataType::Utf8, SlotError::Incompatible, Some(("opaque", 0))),
            ]
        );
    }
    let a = actl.shutdown().unwrap().capture_id;
    let b = bctl.shutdown().unwrap().capture_id;
    assert_ne!(a, b);
    let verify = |a_rows: &[Observation], b_rows: &[Observation]| {
        for (rows, expected) in [
            (a_rows, [("process.pid", "cents", -99), ("process.pid", "cents", 99)]),
            (b_rows, [("one", "i64", -7), ("two", "i64", 8)]),
        ] {
            let [row] = rows else { panic!("expected exactly one row: {rows:?}") };
            assert_eq!(row.kind, "event");
            let actual: Vec<_> = row
                .fields
                .iter()
                .map(|f| {
                    (
                        f.name.as_str(),
                        f.slot.as_str(),
                        match f.value {
                            FieldValue::Decimal128(n, 2, 0) if f.slot == "cents" => n,
                            FieldValue::I64(n) if f.slot == "i64" => i128::from(n),
                            _ => panic!("unexpected field: {f:?}"),
                        },
                    )
                })
                .collect();
            assert_eq!(actual, expected);
        }
    };
    verify(&rows(&source, a), &rows(&source, b));

    let mut owner = ArchiveOwner::open(
        &source,
        ArchivePolicy {
            min_retention: std::time::Duration::from_secs(3600),
            max_entries_per_step: 16,
            max_retirements_per_step: 16,
            max_stage_visits_per_step: 16,
        },
    )
    .unwrap();
    let progress = owner.step().unwrap();
    assert!(progress.shard_errors.is_empty(), "{progress:?}");
    assert_eq!((progress.archived_rows, progress.retired_entries), (2, 0));
    let progress = owner.step().unwrap();
    assert!(progress.shard_errors.is_empty(), "{progress:?}");
    assert_eq!((progress.archived_rows, progress.retired_entries), (0, 0));
    verify(&rows(&source, a), &rows(&source, b));
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let batch = owner.view().dataset().scan().try_into_batch().await.unwrap();
        let mut by_run = std::collections::BTreeMap::<CaptureId, Vec<_>>::new();
        for (key, row) in layout.decode(&batch).unwrap() {
            assert_eq!(key.producer_seq.get(), 1);
            by_run.entry(key.capture_id).or_default().push(row);
        }
        assert_eq!(by_run.len(), 2);
        verify(&by_run[&a], &by_run[&b]);
    });
    drop(owner);
    let mut owner = ArchiveOwner::open(
        &source,
        ArchivePolicy {
            min_retention: std::time::Duration::ZERO,
            ..ArchivePolicy::default()
        },
    )
    .unwrap();
    let progress = owner.step().unwrap();
    assert!(progress.shard_errors.is_empty(), "{progress:?}");
    assert_eq!((progress.archived_rows, progress.retired_entries), (0, 2));
    assert!(rows(&source, a).is_empty() && rows(&source, b).is_empty());
}

#[test]
fn mapper_panic_resets_guard_and_oversize_is_a_whole_row_drop() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    let mut config = ProducerConfig::for_target_root("mapping_test").with_mapper("panic", |view, out| {
        let Some(FieldValue::U64(mode)) = view.inputs[0].value else {
            panic!("wrong type");
        };
        match mode {
            0 => panic!("mapper panic"),
            1 => {
                for _ in 0..17 {
                    out.copy(0);
                }
            }
            _ => out.copy(0),
        }
    });
    // Warm an identical callsite before the mapped panic (the macro dispatcher
    // itself also uses thread-local recursion suppression).
    config.batch_rows = 1;
    let (layer, control) = source.start(config).unwrap();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    tracing::dispatcher::with_default(&dispatch, || {
        let _ = catch_unwind(AssertUnwindSafe(|| tracing::event!(target:"mapping_test",tracing::Level::INFO,mode=0_u64))).unwrap_err();
        tracing::event!(target:"mapping_test",tracing::Level::INFO,mode=1_u64);
        one(&control, || tracing::event!(target:"mapping_test",tracing::Level::INFO,mode=2_u64));
    });
    assert_eq!(control.drop_counts().rejected_payload, 1);
    assert_eq!(control.shutdown().unwrap().through_seq, 1);
}
