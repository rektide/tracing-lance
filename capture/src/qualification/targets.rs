use super::*;
use std::sync::{Arc, Mutex};
use tracing::{Event, Subscriber, field};
use tracing_subscriber::{Layer, filter::filter_fn, layer::Context};

#[test]
fn multiple_roots_share_identity_and_compose_with_independent_filters() {
    struct Observe(Arc<Mutex<Vec<&'static str>>>);
    impl<S: Subscriber> Layer<S> for Observe {
        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            self.0.lock().unwrap().push(event.metadata().target());
        }
    }

    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    initialize(&root, generation).unwrap();
    let mut cfg = Config::for_target_roots(["worker", "front", "worker"]);
    cfg.table_write_interval = HOUR;
    let (layer, control) = start(&root, generation, cfg).unwrap();
    let external = Arc::new(Mutex::new(Vec::new()));
    let capture = layer.with_filter(filter_fn(|m| m.target() != "worker::private"));
    let other = Observe(external.clone()).with_filter(filter_fn(|m| m.is_event() && m.target() != "worker::events"));
    tracing::subscriber::with_default(tracing_subscriber::registry().with(capture).with(other), || {
        let front = tracing::info_span!(target: "front", "request");
        let job = tracing::info_span!(target: "worker::jobs", parent: &front, "job", status = field::Empty);
        job.record("status", "done");
        tracing::info!(target: "worker::events", parent: &job, job = 7_u64);
        tracing::info!(target: "front::metrics", parent: &job, count = 1_u64);
        let private = tracing::info_span!(target: "worker::private", "filtered", status = field::Empty);
        private.record("status", "not recorded");
        tracing::info!(target: "worker::private", "outer filter veto");
        tracing::info!(target: "workerish::events", "not a root");
        tracing::info!(target: "front:metrics", "not a delimiter");
        tracing::info!(target: "lance::io", "backend");
    });
    assert_eq!(
        *external.lock().unwrap(),
        ["front::metrics", "worker::private", "workerish::events", "front:metrics", "lance::io"]
    );
    assert_eq!(control.flush_wal().unwrap(), 7);
    assert_eq!(control.shutdown().unwrap().dropped, 0);
    let mut reader = Reader::open(&root, generation, Start::Beginning, Mode::Once).unwrap();
    let rows = drain(&mut reader, 7);
    assert_eq!(
        rows.iter().map(|r| (r.row.kind.as_str(), r.row.target.as_str())).collect::<Vec<_>>(),
        [
            ("span_open", "front"),
            ("span_open", "worker::jobs"),
            ("span_update", "worker::jobs"),
            ("event", "worker::events"),
            ("event", "front::metrics"),
            ("span_close", "worker::jobs"),
            ("span_close", "front"),
        ]
    );
    assert_eq!(rows[1].row.parent_id, rows[0].row.span_id);
    assert_eq!(rows[2].row.span_id, rows[1].row.span_id);
    assert_eq!(rows[3].row.parent_id, rows[1].row.span_id);
    assert_eq!(rows[4].row.parent_id, rows[1].row.span_id);
    assert!(rows.iter().all(|r| r.row.capture_id == rows[0].row.capture_id));
}
