fn policy() -> ArchivePolicy {
    ArchivePolicy {
        max_entries_per_step: 1,
        max_retirements_per_step: 1,
        min_retention: Duration::from_secs(24 * 3600),
    }
}

fn probes(_: &ArchiveView, _: &ArchiveView, _: &Source, _: CaptureId, _: usize) {}
