fn policy() -> ArchivePolicy {
    ArchivePolicy {
        max_entries_per_step: 1,
        max_retirements_per_step: 1,
        min_retention: Duration::from_secs(24 * 3600),
        max_stage_visits_per_step: 1,
    }
}

fn probes(view: &ArchiveView, stale: &ArchiveView, source: &Source, run: CaptureId, samples: usize) {
    assert!(stale.probe_change().unwrap(), "stale archive pin did not notice a commit");
    let no_run = source.probe_changes(None).unwrap();
    let one_run = source.probe_changes(Some(run)).unwrap();
    let archive = sample(samples, || assert!(!view.probe_change().unwrap()));
    let source_without_run = sample(samples, || assert_eq!(source.probe_changes(None).unwrap(), no_run));
    let source_with_run = sample(samples, || assert_eq!(source.probe_changes(Some(run)).unwrap(), one_run));
    archive.print(view.version() - 2, "archive_probe");
    source_without_run.print(view.version() - 2, "source_probe");
    source_with_run.print(view.version() - 2, "source_run_probe");
}
