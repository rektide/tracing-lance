use super::pipe::{Gate, reply};
use std::{
    cell::Cell,
    fmt,
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    thread,
};
use tracing::{Dispatch, Event, Level, Span, callsite::Callsite, dispatcher, event, field, metadata::Kind, span};
use tracing_lance::{CaptureId, Control, DropCounts, FieldValue, Observation, ProducerConfig, Progress, Source};
use tracing_subscriber::prelude::*;

const TARGET: &str = "native_fixture";
const INFO: Level = Level::INFO;
const OTHER: &str = "native_fixture_suffix";
pub(super) const A_PREFIX: usize = 24;
pub(super) const A_HOT: usize = A_PREFIX + 3;
pub(super) const C_ROWS: usize = 4;

fn config(clock: &Arc<AtomicU64>) -> ProducerConfig {
    let mut cfg = ProducerConfig::for_target_root(TARGET);
    cfg.queue_rows = 128;
    cfg.batch_rows = 4;
    let clock = Arc::clone(clock);
    let clock: Arc<dyn Fn() -> Option<u64> + Send + Sync> = Arc::new(move || Some(clock.load(Relaxed)));
    cfg.clock = clock;
    cfg
}

fn emit_event(control: &Control, emit: impl Fn(), expected_seq: u64) {
    for _ in 0..128 {
        let before = control.drop_counts();
        emit();
        let after = control.drop_counts();
        if after == before {
            assert_eq!(
                control.flush_wal().unwrap(),
                Progress {
                    capture_id: control.capture_id(),
                    through_seq: expected_seq
                }
            );
            return;
        }
        // Stateless callsites can be retried only when this attempt was
        // explicitly rejected. No other emitter is active within the run.
        assert_eq!(
            after,
            DropCounts {
                contended: before.contended + 1,
                ..before
            }
        );
        thread::yield_now();
    }
    panic!("could not admit event {expected_seq}");
}

pub(super) fn producer_a(source: &Source, gate: &mut Gate) {
    let clock = Arc::new(AtomicU64::new(40));
    let (layer, control) = source.start(config(&clock)).unwrap();
    let capture_id = control.capture_id();
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    let victim = dispatcher::with_default(&dispatch, || a_prefix(&dispatch, &clock));
    let expected_drops = DropCounts {
        rejected_payload: 1,
        ..DropCounts::default()
    };
    let drops = control.drop_counts();
    assert_eq!(
        drops,
        DropCounts {
            contended: drops.contended,
            ..expected_drops
        }
    );
    if drops.contended != 0 {
        drop(victim);
        drop(dispatch);
        control.shutdown().unwrap();
        reply("ready", "contended");
        return;
    }
    assert_eq!(
        control.flush_wal().unwrap(),
        Progress {
            capture_id,
            through_seq: A_PREFIX as u64
        }
    );
    assert_eq!(control.drop_counts(), expected_drops);
    reply("ready", &capture_id.to_string());

    gate.expect("hot");
    let stopped = AtomicBool::new(false);
    let final_seq = thread::scope(|s| {
        let publisher = s.spawn(|| {
            dispatcher::with_default(&dispatch, || {
                for n in 1.. {
                    let seq = A_PREFIX as u64 + n;
                    emit_event(&control, || event!(name: "hot", target: TARGET, parent: &victim, INFO, n = n), seq);
                    if seq == A_HOT as u64 {
                        reply("hot", "");
                    }
                    if n >= 3 && stopped.load(Relaxed) {
                        return seq;
                    }
                }
                unreachable!()
            })
        });
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Relaxed);
            }
        }
        let stop = Stop(&stopped);
        gate.expect("pause");
        drop(stop);
        publisher.join().unwrap()
    });
    reply("paused", &final_seq.to_string());
    gate.expect("never-released");
    // The supervisor kills the process at the gate. Reaching an ordinary
    // close would produce a row the observer must not see.
    drop(victim);
    panic!("paused producer must be killed, not released");
}

fn a_prefix(dispatch: &Dispatch, clock: &AtomicU64) -> Span {
    let parent = span!(target: TARGET, parent: None, INFO, "parent", label = "root");
    let pred = span!(target: TARGET, parent: None, INFO, "predecessor");
    let child = span!(target: TARGET, parent: &parent, INFO, "child", counter = field::Empty);
    let opaque_pred = span!(target: OTHER, parent: None, INFO, "filtered");
    child.record("counter", field::Empty);
    child.record("counter", -3_i64);
    child.record("counter", -3_i64);
    child.follows_from(&parent).follows_from(&pred).follows_from(&pred).follows_from(&opaque_pred);
    drop(opaque_pred);
    drop(child.clone());

    let opaque = Reenter { dispatch, calls: Cell::new(0) };
    child.in_scope(|| {
        child.in_scope(|| {
            event!(name: "context", target: TARGET, INFO, ok = false, opaque = ?opaque);
            event!(name: "root-event", target: TARGET, parent: None, INFO, blank = "");
            event!(name: "filtered-event", target: OTHER, INFO, never = true);
        });
    });
    assert_eq!(opaque.calls.get(), 1, "capture renders the opaque occurrence once");
    thread::scope(|scope| {
        scope
            .spawn(|| {
                dispatcher::with_default(dispatch, || {
                    child.in_scope(|| {
                        event!(name: "explicit", target: TARGET, parent: &parent, INFO, top = u64::MAX);
                    });
                });
            })
            .join()
            .unwrap();
    });
    drop(child);
    drop(pred);
    drop(parent);

    // Reject one selected callback between admitted rows and regress the
    // clock. The next two callbacks are intentionally equal in every field.
    clock.store(7, Relaxed);
    event!(name: "too-long", target: TARGET, INFO, text = "x".repeat(1025).as_str());
    for _ in 0..2 {
        event!(name: "identical", target: TARGET, parent: None, INFO, amount = 7_i64);
    }
    span!(target: TARGET, parent: None, INFO, "victim")
}

struct Reenter<'a> {
    dispatch: &'a Dispatch,
    calls: Cell<u32>,
}

impl fmt::Debug for Reenter<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.calls.set(self.calls.get() + 1);
        // Bypass tracing's default-dispatch recursion guard so the capture
        // layer itself must suppress this selected callback.
        let site = tracing::callsite!(name: "reentrant", kind: Kind::EVENT, target: TARGET, level: INFO, fields: ignored);
        let meta = site.metadata();
        let values = [Some(&true as &dyn field::Value)];
        self.dispatch.event(&Event::new(meta, &meta.fields().value_set_all(&values)));
        f.write_str("rendered")
    }
}

pub(super) fn producer_b(source: &Source, gate: &mut Gate) {
    let (layer, control) = source.start(config(&Arc::new(AtomicU64::new(20)))).unwrap();
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    let emit = |step| dispatcher::with_default(&dispatch, || event!(name: "b", target: TARGET, parent: None, INFO, step = step));
    emit_event(&control, || emit(1_u64), 1);
    reply("ready", &control.capture_id().to_string());
    for (step, cmd) in [(2, "while-a-paused"), (3, "after-a-killed")] {
        gate.expect(cmd);
        emit_event(&control, || emit(step), step);
        reply("flushed", "");
    }
    gate.expect("stop");
    drop(dispatch);
    let capture_id = control.capture_id();
    assert_eq!(control.shutdown().unwrap(), Progress { capture_id, through_seq: 3 });
    reply("stopped", "");
}

pub(super) fn archive_a(source: &Source, gate: &mut Gate) {
    let (layer, control) = source.start(config(&Arc::new(AtomicU64::new(12)))).unwrap();
    let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
    let span = dispatcher::with_default(&dispatch, || span!(target: TARGET, parent: None, INFO, "unclosed"));
    let drops = control.drop_counts();
    assert_eq!(
        drops,
        DropCounts {
            contended: drops.contended,
            ..DropCounts::default()
        }
    );
    if drops.contended != 0 {
        drop(span);
        drop(dispatch);
        control.shutdown().unwrap();
        reply("ready", "contended");
        return;
    }
    assert_eq!(control.flush_wal().unwrap().through_seq, 1);
    assert_eq!(control.drop_counts(), DropCounts::default());
    reply("ready", &control.capture_id().to_string());
    gate.expect("never-released");
    drop(span);
    panic!("A must die with the span still open");
}

pub(super) fn producer_c(source: &Source) {
    let mut cfg = config(&Arc::new(AtomicU64::new(30)));
    cfg.markers = true;
    cfg.include_pid = true;
    let (layer, control) = source.start(cfg).unwrap();
    let run = control.capture_id();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        emit_event(
            &control,
            || {
                event!(name: "typed", target: TARGET, parent: None, INFO, {
                    dup = 7_i64,
                    dup = 7_u64,
                    dup = 7_i64,
                    large = u64::MAX,
                    wide = i128::MIN,
                    zero = -0.0_f64,
                    inf = f64::INFINITY,
                    signed_min = i64::MIN,
                    frac = f64::from_bits(0x3f847ae147ae147c),
                    nan = f64::from_bits(0x7ff8000000000042),
                });
            },
            2,
        );
        emit_event(&control, || event!(name: "empty", target: TARGET, parent: None, INFO, {}), 3);
    });
    assert_eq!(
        control.shutdown().unwrap(),
        Progress {
            capture_id: run,
            through_seq: C_ROWS as u64
        }
    );
    reply("stopped", &run.to_string());
}

pub(super) fn check_archive_a(rows: &[Observation]) {
    let [row] = rows else {
        panic!("expected just the open of the killed span: {rows:?}")
    };
    callback(row, "span_open", "unclosed");
    assert!(row.span_id.is_some());
    assert!(row.thread_id.is_some());
    assert_eq!((row.parent_id, row.related, row.pid, row.captured_us), (None, None, None, 12));
    fields(row, &[]);
}

pub(super) fn check_c(rows: &[Observation]) -> u64 {
    use FieldValue::{F64, I64, I128, U64};
    let [start, typed, empty, stop] = rows else {
        panic!("unexpected C rows: {rows:?}")
    };
    assert_eq!((start.kind.as_str(), stop.kind.as_str()), ("producer_start", "producer_stop"));
    for row in [start, stop] {
        assert_eq!(
            (row.level.as_deref(), row.target.as_deref(), row.name.as_deref(), row.thread_id),
            (None, None, None, None)
        );
    }
    assert_eq!(start.captured_us, 30);
    let pid = match start.fields.first().map(|f| &f.value) {
        Some(U64(pid)) => *pid,
        _ => panic!("start marker must contain an opt-in PID"),
    };
    fields(start, &[("process.pid", U64(pid))]);
    fields(stop, &[]);
    for row in rows {
        assert_eq!((row.span_id, row.parent_id, row.related, row.pid), (None, None, None, None));
    }
    callback(typed, "event", "typed");
    callback(empty, "event", "empty");
    assert_eq!((typed.captured_us, empty.captured_us), (30, 30));
    assert!(typed.thread_id.is_some());
    assert_eq!(typed.thread_id, empty.thread_id);
    fields(
        typed,
        &[
            ("dup", I64(7)),
            ("dup", U64(7)),
            ("dup", I64(7)),
            ("large", U64(u64::MAX)),
            ("wide", I128(i128::MIN)),
            ("zero", F64(-0.0)),
            ("inf", F64(f64::INFINITY)),
            ("signed_min", I64(i64::MIN)),
            ("frac", F64(f64::from_bits(0x3f847ae147ae147c))),
            ("nan", F64(f64::from_bits(0x7ff8000000000042))),
        ],
    );
    fields(empty, &[]);
    pid
}

// Check every stored field occurrence, including slot/type, order, float bits
// and duplicate names.
fn fields(row: &Observation, expected: &[(&str, FieldValue)]) {
    assert_eq!(row.fields.len(), expected.len(), "{row:?}");
    for (got, (name, value)) in row.fields.iter().zip(expected) {
        assert_eq!((&*got.name, &*got.slot), (*name, value.stock_slot()));
        match (&got.value, value) {
            (FieldValue::Text(g), FieldValue::Text(e)) => assert_eq!(g, e),
            (FieldValue::Bool(g), FieldValue::Bool(e)) => assert_eq!(g, e),
            (FieldValue::I64(g), FieldValue::I64(e)) => assert_eq!(g, e),
            (FieldValue::U64(g), FieldValue::U64(e)) => assert_eq!(g, e),
            (FieldValue::F64(g), FieldValue::F64(e)) => assert_eq!(g.to_bits(), e.to_bits()),
            (FieldValue::Bytes(g), FieldValue::Bytes(e)) => assert_eq!(g, e),
            (FieldValue::I128(g), FieldValue::I128(e)) => assert_eq!(g, e),
            (FieldValue::U128(g), FieldValue::U128(e)) => assert_eq!(g, e),
            _ => panic!("field {name}: got {got:?}, expected {value:?}"),
        }
    }
}

fn callback(row: &Observation, kind: &str, name: &str) {
    assert_eq!(
        (row.kind.as_str(), row.name.as_deref(), row.level.as_deref(), row.target.as_deref()),
        (kind, Some(name), Some("INFO"), Some(TARGET)),
        "{row:?}"
    );
    assert_eq!((row.module_path.as_deref(), row.file.as_deref(), row.line), (None, None, None));
}

pub(super) fn check_a(run: CaptureId, rows: &[Observation]) {
    use FieldValue::{Bool, I64, Text, U64};
    assert!(rows.len() >= A_PREFIX);
    let [parent, pred, child] = [0, 1, 2].map(|i| rows[i].span_id.expect("stable span identity"));
    let victim = rows[23].span_id.expect("victim open");
    let mut keys = [parent, pred, child, victim];
    keys.sort();
    assert!(keys.windows(2).all(|w| w[0] != w[1]));
    let main = rows[0].thread_id.expect("main emitter thread");
    let worker = rows[15].thread_id.expect("second emitter thread");
    assert_ne!(main, worker);

    // kind, name, subject, structural/event parent, and follows-from endpoint.
    let expected = [
        ("span_open", "parent", Some(parent), None, None),
        ("span_open", "predecessor", Some(pred), None, None),
        ("span_open", "child", Some(child), Some(parent), None),
        ("span_update", "child", Some(child), Some(parent), None),
        ("span_update", "child", Some(child), Some(parent), None),
        ("span_follows_from", "child", Some(child), Some(parent), Some(parent)),
        ("span_follows_from", "child", Some(child), Some(parent), Some(pred)),
        ("span_follows_from", "child", Some(child), Some(parent), Some(pred)),
        ("span_follows_from", "child", Some(child), Some(parent), None),
        ("span_enter", "child", Some(child), Some(parent), None),
        ("span_enter", "child", Some(child), Some(parent), None),
        ("event", "context", None, Some(child), None),
        ("event", "root-event", None, None, None),
        ("span_exit", "child", Some(child), Some(parent), None),
        ("span_exit", "child", Some(child), Some(parent), None),
        ("span_enter", "child", Some(child), Some(parent), None),
        ("event", "explicit", None, Some(parent), None),
        ("span_exit", "child", Some(child), Some(parent), None),
        ("span_close", "child", Some(child), Some(parent), None),
        ("span_close", "predecessor", Some(pred), None, None),
        ("span_close", "parent", Some(parent), None, None),
        ("event", "identical", None, None, None),
        ("event", "identical", None, None, None),
        ("span_open", "victim", Some(victim), None, None),
    ];
    assert_eq!(expected.len(), A_PREFIX);
    for (i, (row, (kind, name, span_id, parent_id, related))) in rows.iter().zip(expected).enumerate() {
        callback(row, kind, name);
        assert_eq!(
            (row.span_id, row.parent_id, row.related.map(|r| (r.capture_id, r.span_id))),
            (span_id, parent_id, related.map(|s| (run, s))),
            "seq {}",
            i + 1
        );
        assert_eq!(row.thread_id, Some(if (15..=17).contains(&i) { worker } else { main }));
        assert_eq!(row.pid, None);
        assert_eq!(row.captured_us, if i < 21 { 40 } else { 7 });
        let expected_fields = match i {
            0 => vec![("label", Text("root".into()))],
            3 | 4 => vec![("counter", I64(-3))],
            11 => vec![("ok", Bool(false)), ("opaque", Text("rendered".into()))],
            12 => vec![("blank", Text(String::new()))],
            16 => vec![("top", U64(u64::MAX))],
            21 | 22 => vec![("amount", I64(7))],
            _ => vec![],
        };
        fields(row, &expected_fields);
    }
    let hot_thread = rows.get(A_PREFIX).and_then(|row| row.thread_id);
    for (i, row) in rows[A_PREFIX..].iter().enumerate() {
        callback(row, "event", "hot");
        assert_eq!(
            (row.span_id, row.parent_id, row.related, row.thread_id, row.pid, row.captured_us),
            (None, Some(victim), None, hot_thread, None, 7)
        );
        fields(row, &[("n", U64(i as u64 + 1))]);
    }
}

pub(super) fn check_b(rows: &[Observation]) {
    let main: NonZeroU64 = rows[0].thread_id.expect("B emitter thread");
    for (i, row) in rows.iter().enumerate() {
        callback(row, "event", "b");
        assert_eq!((row.span_id, row.parent_id, row.related, row.pid), (None, None, None, None));
        assert_eq!((row.captured_us, row.thread_id), (20, Some(main)));
        fields(row, &[("step", FieldValue::U64(i as u64 + 1))]);
    }
}
