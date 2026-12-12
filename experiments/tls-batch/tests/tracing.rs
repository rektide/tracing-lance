use std::{cell::RefCell, fmt, thread};
use tls_batch::{Capture, Geometry, Kind, Observation, Omission, Opaque, Value, pool};
use tracing_subscriber::prelude::*;

fn collect(policy: Opaque, work: impl FnOnce()) -> Vec<Observation> {
    let (tx, mut reader) = pool(Geometry {
        blocks: 1,
        rows_per_block: 16,
        quantum: 4,
        probes: 1,
    });
    let subscriber = tracing_subscriber::registry().with(Capture::new(policy, move |row| tx.offer(row).unwrap()));
    tracing::subscriber::with_default(subscriber, work);
    assert!(reader.try_seal());
    thread::spawn(move || {
        let mut rows = Vec::with_capacity(17);
        let mut cut = reader.cut();
        while cut.visit(&mut rows).is_some() {}
        rows
    })
    .join()
    .unwrap()
}

#[test]
fn values_outlive_inputs_and_subject_survives_thread_change() {
    let rows = collect(Opaque::Render, || {
        let original = String::from("locally owned");
        let blob = vec![0_u8, 254];
        let s = tracing::info_span!("work", input = original.as_str(), result = tracing::field::Empty);
        s.in_scope(|| tracing::info!(n = 42_u64, raw = blob.as_slice(), "copied: {original}"));
        thread::spawn(move || {
            s.record("result", -1_i64);
        })
        .join()
        .unwrap();
    });
    use Kind::*;
    assert_eq!(rows.iter().map(|r| r.kind).collect::<Vec<_>>(), [Open, Enter, Event, Exit, Record, Close]);
    let key = rows[0].stamp;
    assert_eq!(rows[0].site.name(), "work");
    assert_eq!(rows[0].fields.len(), 1);
    assert!(matches!(&rows[0].fields[0], ("input", Value::Text(s)) if s == "locally owned"));
    assert_eq!(rows[2].subject, None);
    assert_eq!(rows[2].parent, Some(key));
    assert!(
        rows[2]
            .fields
            .iter()
            .any(|(k, v)| *k == "raw" && matches!(v, Value::Bytes(b) if b.as_slice() == [0, 254]))
    );
    assert!(
        rows[2]
            .fields
            .iter()
            .any(|(k, v)| *k == "message" && matches!(v, Value::Rendered(t) if t == "copied: locally owned"))
    );
    assert_eq!(rows[4].fields[0], ("result", Value::I64(-1)));
    assert_ne!(key.thread, rows[5].stamp.thread);
    assert!(rows.iter().filter(|r| r.kind != Event).all(|r| r.subject == Some(key)));
}

struct MustNotRender;

impl fmt::Debug for MustNotRender {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("omitted fields must not invoke formatters")
    }
}

struct Fails;

impl fmt::Debug for Fails {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        Err(fmt::Error)
    }
}

#[test]
fn distinguishes_opaque_overflow_and_format_error() {
    let rows = collect(Opaque::Omit, || tracing::info!(item = ?MustNotRender));
    assert_eq!(rows[0].fields[0].1, Value::Omitted(Omission::Opaque));
    let rows = collect(Opaque::Render, || {
        let too_long = "é".repeat(17);
        tracing::info!(text = too_long.as_str(), debug = ?too_long, data = too_long.as_bytes(), error = ?Fails, ignored = ?MustNotRender);
    });
    assert_eq!(rows[0].extra_fields, 1);
    assert!(rows[0].fields[..3].iter().all(|(_, v)| *v == Value::Omitted(Omission::TooLong)));
    assert_eq!(rows[0].fields[3].1, Value::Omitted(Omission::FormatError));
}

struct ReleaseInDebug(RefCell<Option<tracing::Span>>);

impl fmt::Debug for ReleaseInDebug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        drop(self.0.take());
        f.write_str("released")
    }
}

#[test]
fn formatter_can_release_a_tracked_span_before_its_own_offer() {
    let rows = collect(Opaque::Render, || {
        let action = ReleaseInDebug(RefCell::new(Some(tracing::info_span!("short"))));
        tracing::info!(?action);
    });
    assert_eq!(rows.iter().map(|r| r.kind).collect::<Vec<_>>(), [Kind::Open, Kind::Close, Kind::Event]);
    assert_eq!(rows[0].subject, rows[1].subject);
    // Callback-start stamps and publication order answer different questions.
    assert!(rows[1].stamp.ordinal > rows[2].stamp.ordinal);
}
