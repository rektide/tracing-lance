use super::*;
use tracing::field;

#[test]
fn span_updates_replay_after_open_and_survive_table_retirement() {
    let dir = scratch();
    let root = dir.path().join("root");
    let generation = Uuid::new_v4();
    initialize(&root, generation).unwrap();

    let mut cfg = config();
    cfg.wal_flush_interval = HOUR;
    cfg.wal_retention = Duration::ZERO;
    let (layer, control) = start(&root, generation, cfg).unwrap();
    emit(layer, || {
        let parent = tracing::info_span!(target: "demo", "parent");
        let job = tracing::info_span!(target: "demo::jobs", parent: &parent, "job", id = 7_u64, status = field::Empty);
        let outside = tracing::info_span!(target: "other", "not selected", status = field::Empty);
        outside.record("status", "ignored");
        job.record("status", field::Empty);
        job.record("unknown", "ignored");
        job.record("status", "started");
        job.record("status", "started"); // No state comparison or coalescing.
        job.record("status", "a".repeat(1025).as_str());
        job.record("status", "done");
        tracing::info!(target: "demo", parent: &job, "finished job");
    });

    assert_eq!(control.flush_wal().unwrap(), 8);
    wait(|| control.progress().retired_segment == 1);
    assert_eq!(control.shutdown().unwrap().dropped, 1);
    assert!(matches!(read_hot(&root, generation, 0), Err(HistoryError::Gap(1))));
    let mut reader = Reader::open(&root, generation, Start::Beginning, Mode::Once).unwrap();
    let rows = drain(&mut reader, 8);
    assert_eq!(ordinals(&rows), (1..=8).collect::<Vec<_>>());
    assert_eq!(
        rows.iter().map(|r| (r.row.kind.as_str(), r.row.fields_json.as_str())).collect::<Vec<_>>(),
        [
            ("span_open", "[]"),
            ("span_open", r#"[["id",7]]"#),
            ("span_update", r#"[["status","started"]]"#),
            ("span_update", r#"[["status","started"]]"#),
            ("span_update", r#"[["status","done"]]"#),
            ("event", r#"[["message","finished job"]]"#),
            ("span_close", "[]"),
            ("span_close", "[]"),
        ]
    );
    let parent = &rows[0].row;
    let job = &rows[1].row;
    assert!(job.span_id.is_some() && job.span_id != parent.span_id);
    assert_eq!(job.parent_id, parent.span_id);
    for i in [2, 3, 4, 6] {
        let row = &rows[i].row;
        assert_eq!((&row.capture_id, row.span_id, row.parent_id), (&job.capture_id, job.span_id, job.parent_id));
        assert_eq!((row.name.as_str(), row.level.as_str(), row.target.as_str()), ("job", "INFO", "demo::jobs"));
    }
    assert_eq!(rows[5].row.parent_id, job.span_id);

    let mut reader = Reader::open(&root, generation, Start::After(rows[2].token()), Mode::Once).unwrap();
    assert_eq!(ordinals(&drain(&mut reader, 8)), [4, 5, 6, 7, 8]);
}
