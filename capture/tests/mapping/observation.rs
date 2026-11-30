use super::{one, rows};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{Dispatch, Event, Level, Span, Subscriber, dispatcher::with_default, event, span};
use tracing_lance::{Control, DropCounts, Error, FieldValue, Observation, ProducerConfig, PublicationCause, Source, SpanKey, TableLayout};
use tracing_subscriber::{filter::filter_fn, layer::Context, prelude::*};

const TARGET: &str = "observation_test";
const INFO: Level = Level::INFO;

// Admission uses try_lock even in a fixture. For nonrepeatable callbacks,
// rerun a whole independent capture only if we measured a contention drop.
fn uncontended(control: &Control) -> bool {
    let drops = control.drop_counts();
    assert_eq!(
        drops,
        DropCounts {
            contended: drops.contended,
            ..Default::default()
        }
    );
    drops.contended == 0
}

#[test]
fn marker_descriptors_reserve_pid_even_when_collection_is_off() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    for (markers, include_pid) in [(false, false), (true, false), (true, true)] {
        let mut config = ProducerConfig::for_target_root(TARGET);
        config.markers = markers;
        config.include_pid = include_pid;
        config.descriptors = vec![("process.pid".into(), "supplied".into())];
        config.clock = Arc::new(|| panic!("invalid descriptors must fail before sampling"));
        assert!(matches!(
            source.start(config),
            Err(Error::Invalid("process.pid is reserved for PID collection"))
        ));
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let found = source.discover_runs().await.unwrap();
        assert!(found.runs.is_empty() && found.issues.is_empty());
    });

    let mut ids = Vec::new();
    for (markers, include_pid) in [(false, false), (true, false), (true, true)] {
        let time = Arc::new(AtomicU64::new(40));
        let mut config = ProducerConfig::for_target_root(TARGET);
        config.markers = markers;
        config.include_pid = include_pid;
        config.clock = Arc::new({
            let time = time.clone();
            move || Some(time.load(Relaxed))
        });
        if markers {
            config.descriptors = vec![("service.instance.id".into(), "same-descriptor".into())];
        }
        let (layer, control) = source.start(config).unwrap();
        time.store(7, Relaxed);
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            one(&control, || event!(name: "payload", target: TARGET, INFO, process.pid = 55_u64));
        });
        time.store(12, Relaxed);
        let end = control.shutdown().unwrap();
        ids.push(end.capture_id);
        let got = rows(&source, end.capture_id);
        assert_eq!(end.through_seq, if markers { 3 } else { 1 });
        assert_eq!(got.len() as u64, end.through_seq);
        let event = &got[usize::from(markers)];
        assert_eq!((event.kind.as_str(), event.captured_us), ("event", 7));
        assert_eq!(event.fields.len(), 1);
        let field = &event.fields[0];
        assert_eq!((field.name.as_str(), field.slot.as_str()), ("process.pid", "u64"));
        assert!(matches!(field.value, FieldValue::U64(55)));
        if markers {
            let (start, stop) = (&got[0], &got[2]);
            assert_eq!(
                (start.kind.as_str(), start.captured_us, stop.kind.as_str(), stop.captured_us),
                ("producer_start", 40, "producer_stop", 12)
            );
            assert!(stop.fields.is_empty());
            assert_eq!(start.fields.len(), 1 + usize::from(include_pid));
            assert_eq!((start.fields[0].name.as_str(), start.fields[0].slot.as_str()), ("service.instance.id", "text"));
            assert!(matches!(&start.fields[0].value, FieldValue::Text(s) if s == "same-descriptor"));
            if include_pid {
                assert_eq!((start.fields[1].name.as_str(), start.fields[1].slot.as_str()), ("process.pid", "u64"));
                assert!(matches!(start.fields[1].value, FieldValue::U64(pid) if pid == u64::from(std::process::id())));
            }
        }
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3);
}

#[test]
fn stop_clock_unavailable_is_terminal_after_confirmed_start() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    let once = AtomicBool::new(false);
    let mut config = ProducerConfig::for_target_root(TARGET);
    config.markers = true;
    config.clock = Arc::new(move || (!once.swap(true, Relaxed)).then_some(81));
    let (_, control) = source.start(config).unwrap();
    let confirmed = control.progress();
    assert_eq!(confirmed.through_seq, 1);
    let Err(Error::Publication(failure)) = control.shutdown() else {
        panic!("stop must fail without a timestamp")
    };
    assert_eq!(
        (failure.cause, failure.through, failure.attempted),
        (PublicationCause::ClockUnavailable, confirmed, None)
    );
    let got = rows(&source, confirmed.capture_id);
    assert_eq!(
        got.iter().map(|r| (r.kind.as_str(), r.captured_us)).collect::<Vec<_>>(),
        [("producer_start", 81)]
    );
}

#[test]
fn reentrant_close_bypasses_clock_and_mapper_even_when_clock_caused_it() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    for close_from_clock in [true, false] {
        let mut witnessed = false;
        for _ in 0..32 {
            let victim = Arc::new(Mutex::new(None::<Span>));
            let calls = Arc::new(AtomicU64::new(0));
            let mapped = Arc::new(Mutex::new(Vec::new()));
            let mut config = ProducerConfig::for_target_root(TARGET).with_mapper("guard", {
                let (victim, mapped) = (victim.clone(), mapped.clone());
                move |view, out| {
                    mapped.lock().unwrap().push(view.context.kind.clone());
                    if !close_from_clock && view.context.kind == "event" {
                        let closing = victim.lock().unwrap().take();
                        drop(closing);
                    }
                    out.emit("mapped", FieldValue::Bool(true));
                }
            });
            config.clock = Arc::new({
                let (victim, calls) = (victim.clone(), calls.clone());
                move || {
                    let call = calls.fetch_add(1, Relaxed);
                    if close_from_clock && call == 1 {
                        let closing = victim.lock().unwrap().take();
                        drop(closing);
                    }
                    Some(100 + call)
                }
            });
            let (layer, control) = source.start(config).unwrap();
            let wall_us = || u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros()).unwrap();
            let before = wall_us();
            tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
                let span = span!(target: TARGET, parent: None, INFO, "close-me");
                control.flush_wal().unwrap();
                *victim.lock().unwrap() = Some(span);
                event!(name: "trigger", target: TARGET, parent: None, INFO, {});
                assert!(victim.lock().unwrap().is_none());
                event!(name: "after", target: TARGET, parent: None, INFO, {});
            });
            let after = wall_us();
            assert_eq!(calls.load(Relaxed), 3, "close must not call the injected clock");
            assert_eq!(*mapped.lock().unwrap(), ["span_open", "event", "event"]);
            let admitted = uncontended(&control);
            let end = control.shutdown().unwrap();
            if !admitted {
                continue;
            }
            let got = rows(&source, end.capture_id);
            let [open, close, trigger, later] = got.as_slice() else {
                panic!("unexpected rows: {got:?}")
            };
            assert_eq!(
                (open.kind.as_str(), close.kind.as_str(), trigger.name.as_deref(), later.name.as_deref()),
                ("span_open", "span_close", Some("trigger"), Some("after"))
            );
            assert_eq!(
                (open.span_id, open.thread_id, open.parent_id),
                (close.span_id, close.thread_id, close.parent_id)
            );
            assert!(close.span_id.is_some() && close.fields.is_empty());
            assert_eq!((open.captured_us, trigger.captured_us, later.captured_us), (100, 101, 102));
            assert!((before..=after).contains(&close.captured_us));
            witnessed = true;
            break;
        }
        assert!(witnessed, "could not admit reentrant-close fixture");
    }
}

#[derive(Default, Debug)]
struct PeerSeen {
    opens: Vec<&'static str>,
    events: Vec<&'static str>,
    links: Vec<(&'static str, &'static str)>,
}

struct Peer(Arc<Mutex<PeerSeen>>);
impl<S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>> tracing_subscriber::Layer<S> for Peer {
    fn on_new_span(&self, a: &tracing::span::Attributes<'_>, _: &tracing::Id, _: Context<'_, S>) {
        self.0.lock().unwrap().opens.push(a.metadata().name());
    }
    fn on_event(&self, e: &Event<'_>, _: Context<'_, S>) {
        self.0.lock().unwrap().events.push(e.metadata().name());
    }
    fn on_follows_from(&self, span: &tracing::Id, predecessor: &tracing::Id, ctx: Context<'_, S>) {
        self.0
            .lock()
            .unwrap()
            .links
            .push((ctx.span(span).unwrap().name(), ctx.span(predecessor).unwrap().name()));
    }
}

#[test]
fn filtered_peer_and_foreign_raw_ids_have_exact_dispatch_semantics() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    for _ in 0..32 {
        let (layer, control) = source.start(ProducerConfig::for_target_root(TARGET)).unwrap();
        let peer = Arc::new(Mutex::new(PeerSeen::default()));
        let dispatch = Dispatch::new(
            tracing_subscriber::registry()
                .with(Peer(peer.clone()))
                .with(layer.with_filter(filter_fn(|meta| meta.name() != "hidden"))),
        );
        let foreign = with_default(
            &Dispatch::new(tracing_subscriber::registry()),
            || span!(target: TARGET, parent: None, INFO, "foreign"),
        );
        with_default(&dispatch, || {
            let a = span!(target: TARGET, parent: None, INFO, "a");
            assert_eq!(a.id().unwrap(), foreign.id().unwrap(), "raw IDs must alias for this witness");
            let target_only = span!(target: "excluded_target", parent: None, INFO, "target-only");
            let a_enter = a.enter();
            let hidden = span!(target: TARGET, INFO, "hidden");
            let hidden_enter = hidden.enter();
            let b = span!(target: TARGET, INFO, "b");
            event!(name: "contextual", target: TARGET, INFO, {});
            event!(name: "explicit-hidden", target: TARGET, parent: &hidden, INFO, {});
            let explicit = span!(target: TARGET, parent: &hidden, INFO, "explicit-hidden-span");
            b.follows_from(&hidden);
            b.follows_from(&target_only);
            b.follows_from(&foreign);
            b.follows_from(Span::none());
            drop(explicit);
            drop(b);
            drop(hidden_enter);
            drop(hidden);
            drop(a_enter);
            drop(a);
        });
        drop(foreign);
        let peer = peer.lock().unwrap();
        assert_eq!(peer.opens, ["a", "target-only", "hidden", "b", "explicit-hidden-span"]);
        assert_eq!(peer.events, ["contextual", "explicit-hidden"]);
        assert_eq!(peer.links, [("b", "hidden"), ("b", "target-only"), ("b", "a")]);
        let admitted = uncontended(&control);
        let end = control.shutdown().unwrap();
        if !admitted {
            continue;
        }
        let got = rows(&source, end.capture_id);
        let one = std::num::NonZeroU64::new(1);
        let two = std::num::NonZeroU64::new(2);
        let three = std::num::NonZeroU64::new(3);
        let edge = SpanKey {
            capture_id: end.capture_id,
            span_id: one.unwrap(),
        };
        assert_eq!(
            got.iter()
                .map(|r| (r.kind.as_str(), r.name.as_deref().unwrap(), r.span_id, r.parent_id, r.related))
                .collect::<Vec<_>>(),
            [
                ("span_open", "a", one, None, None),
                ("span_enter", "a", one, None, None),
                ("span_open", "b", two, one, None),
                ("event", "contextual", None, one, None),
                ("event", "explicit-hidden", None, None, None),
                ("span_open", "explicit-hidden-span", three, None, None),
                ("span_follows_from", "b", two, one, None),
                ("span_follows_from", "b", two, one, Some(edge)),
                ("span_close", "explicit-hidden-span", three, None, None),
                ("span_close", "b", two, one, None),
                ("span_exit", "a", one, None, None),
                ("span_close", "a", one, None, None),
            ]
        );
        return;
    }
    panic!("could not admit dispatch fixture");
}

#[test]
fn shared_span_overlaps_threads_and_equal_names_are_run_local() {
    let scratch = tempfile::tempdir().unwrap();
    let source = Source::create(scratch.path().join("traces"), TableLayout::default()).unwrap();
    let run = || {
        for _ in 0..32 {
            let (layer, control) = source.start(ProducerConfig::for_target_root(TARGET)).unwrap();
            let dispatch = Dispatch::new(tracing_subscriber::registry().with(layer));
            let span = with_default(&dispatch, || span!(target: TARGET, parent: None, INFO, "shared"));
            let gate = Barrier::new(2);
            std::thread::scope(|s| {
                for emitter in [1_i64, 2] {
                    let (dispatch, span, gate) = (&dispatch, &span, &gate);
                    s.spawn(move || {
                        with_default(dispatch, || {
                            let _scope = span.enter();
                            gate.wait(); // Both scopes are live before either event.
                            event!(name: "shared-sample", target: TARGET, INFO, emitter);
                            gate.wait(); // Neither scope exits before both events.
                        })
                    });
                }
            });
            drop(span);
            let admitted = uncontended(&control);
            let end = control.shutdown().unwrap();
            if !admitted {
                continue;
            }
            let got = rows(&source, end.capture_id);
            let open = got.first().unwrap();
            let close = got.last().unwrap();
            assert_eq!(got.len(), 8);
            assert_eq!(
                (open.kind.as_str(), open.name.as_deref(), close.kind.as_str(), close.name.as_deref()),
                ("span_open", Some("shared"), "span_close", Some("shared"))
            );
            assert_eq!((open.span_id, open.thread_id), (close.span_id, close.thread_id));
            let key = SpanKey {
                capture_id: end.capture_id,
                span_id: open.span_id.unwrap(),
            };
            assert_eq!(key.span_id.get(), 1);
            let mut threads = BTreeMap::<_, Vec<&Observation>>::new();
            for row in &got[1..7] {
                let thread = row.thread_id.unwrap();
                assert_ne!(Some(thread), open.thread_id);
                threads.entry(thread).or_default().push(row);
                if row.kind == "event" {
                    assert_eq!((row.name.as_deref(), row.span_id, row.parent_id), (Some("shared-sample"), None, open.span_id));
                } else {
                    assert_eq!((row.name.as_deref(), row.span_id, row.parent_id), (Some("shared"), open.span_id, None));
                }
            }
            let mut sources = Vec::new();
            for per_thread in threads.values() {
                assert_eq!(
                    per_thread.iter().map(|r| r.kind.as_str()).collect::<Vec<_>>(),
                    ["span_enter", "event", "span_exit"]
                );
                let [field] = per_thread[1].fields.as_slice() else {
                    panic!("wrong sample: {per_thread:?}")
                };
                assert_eq!((field.name.as_str(), field.slot.as_str()), ("emitter", "i64"));
                let FieldValue::I64(emitter) = field.value else {
                    panic!("wrong emitter field")
                };
                sources.push(emitter);
            }
            sources.sort();
            assert_eq!(sources, [1, 2]);
            return key;
        }
        panic!("could not admit shared span fixture");
    };
    let (a, b) = (run(), run());
    assert_eq!(a.span_id, b.span_id);
    assert_ne!(a, b);
}
