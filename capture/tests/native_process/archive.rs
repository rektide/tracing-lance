use super::{
    DEADLINE, IDLE_READ,
    fixture::{C_ROWS, check_archive_a, check_c},
    pipe::{Gate, reply},
    runtime,
    wal::{Follow, assert_base_empty},
};
use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::Runtime;
use tracing_lance::{ArchiveOwner, ArchivePolicy, ArchiveView, CaptureId, Observation, Source};

pub(super) fn catalog_before(source: &Source) {
    runtime().block_on(async {
        assert_eq!(ArchiveView::open(source).await.unwrap().runs().len(), 0);
        assert_base_empty(source).await;
    });
}

pub(super) fn owner(source: &Source, gate: &mut Gate) {
    let policy = ArchivePolicy {
        min_retention: Duration::ZERO,
        max_entries_per_step: 1,
        max_retirements_per_step: 2,
        max_stage_visits_per_step: 16,
    };
    let mut owner = ArchiveOwner::open(source, policy).unwrap();
    reply("owner-ready", "");
    gate.expect("step-live");
    let rt = runtime();

    // Observe real JSONB bytes in the native WAL before the first maintenance
    // pass. No producer UUIDs were passed to this process.
    let ((a, last_a), (c, last_c, pid_c)) = rt.block_on(async {
        assert_base_empty(source).await;
        let discovered = source.discover_runs().await.unwrap();
        assert!(discovered.issues.is_empty());
        assert_eq!(discovered.runs.len(), 2);
        let (mut a, mut c) = (None, None);
        for run in discovered.runs {
            let mut follow = Follow::open(source, run).await;
            while follow.poll(source).await {
                assert!(follow.rows.len() <= C_ROWS);
            }
            if follow.rows.first().is_some_and(|row| row.kind == "producer_start") {
                let pid = check_c(&follow.rows);
                assert!(c.replace((run, follow.last_entry(), pid)).is_none());
            } else {
                check_archive_a(&follow.rows);
                assert!(a.replace((run, follow.last_entry())).is_none());
            }
        }
        (a.unwrap(), c.unwrap())
    });
    assert_eq!(last_a, 1);

    step_until(&mut owner, |view| {
        view.coverage(a).through_seq == 1 && view.coverage(c).through_seq == C_ROWS as u64 && reclaimed(&rt, source, c, last_c)
    });
    assert_eq!(owner.view().coverage(c).through_entry, last_c);
    assert_eq!(owner.view().coverage(a).through_entry, last_a);
    assert!(!reclaimed(&rt, source, a, last_a), "latest live entry must not be retired");
    reply("reclaimed-c", &format!("{c} {pid_c}"));

    gate.expect("step-quiesced");
    // Restart the owner; no in-memory reclamation cursor can establish
    // coverage or make the killed run's final entry eligible.
    drop(owner);
    let mut owner = ArchiveOwner::open(source, policy).unwrap();
    let version = owner.view().version();
    step_until(&mut owner, |_| reclaimed(&rt, source, a, last_a));
    assert_eq!(owner.view().version(), version, "retirement must not append or duplicate rows");
    reply("reclaimed-a", &a.to_string());
}

fn reclaimed(rt: &Runtime, source: &Source, run: CaptureId, through_entry: u64) -> bool {
    rt.block_on(async {
        let tail = source.wal_tailer(run).await.unwrap();
        for entry in 1..=through_entry {
            if tail.read_entry(entry).await.unwrap().is_some() {
                return false;
            }
        }
        true
    })
}

fn step_until(owner: &mut ArchiveOwner, mut reached: impl FnMut(&ArchiveView) -> bool) {
    let deadline = Instant::now() + DEADLINE;
    loop {
        let progress = owner.step().unwrap();
        assert!(progress.shard_errors.is_empty(), "{progress:?}");
        if reached(owner.view()) {
            return;
        }
        assert!(Instant::now() < deadline, "archive deadline: {progress:?}");
        if progress.archived_entries == 0 && progress.retired_entries == 0 {
            thread::sleep(IDLE_READ);
        }
    }
}

pub(super) fn catalog_after(source: &Source) {
    let rt = runtime();
    let (c, pid_c) = rt.block_on(async {
        // Intentionally no native shard discovery here. The verified archive
        // catalog alone must supply C, whose entire WAL has already vanished.
        let view = ArchiveView::open(source).await.unwrap();
        let runs: Vec<_> = view.runs().collect();
        assert_eq!(runs.len(), 2);
        let base = source.open_dataset().await.unwrap();
        assert_eq!(base.version().version, view.version());
        let batch = base.scan().try_into_batch().await.unwrap();
        let mut scan = BTreeMap::<CaptureId, Vec<_>>::new();
        for (key, row) in source.layout().decode(&batch).unwrap() {
            scan.entry(key.capture_id).or_default().push((key.producer_seq, row));
        }
        assert_eq!(scan.keys().copied().collect::<Vec<_>>(), runs);
        let mut c = None;
        for (run, mut rows) in scan {
            rows.sort_by_key(|(seq, _)| *seq);
            for (i, (seq, _)) in rows.iter().enumerate() {
                assert_eq!(seq.get(), i as u64 + 1);
            }
            let rows: Vec<Observation> = rows.into_iter().map(|(_, row)| row).collect();
            let cover = view.coverage(run);
            assert_eq!(cover.through_seq, rows.len() as u64);
            let mut previous = Default::default();
            let tail = source.wal_tailer(run).await.unwrap();
            for (_, receipt) in view.receipts(run) {
                assert_eq!((receipt.source_id, receipt.run, receipt.previous), (source.id(), run, previous));
                for position in &receipt.positions {
                    assert!(tail.read_entry(position.entry).await.unwrap().is_none(), "covered WAL still retained");
                }
                previous = receipt.through;
            }
            assert_eq!(previous, cover);
            if rows.len() == C_ROWS {
                let pid = check_c(&rows);
                assert!(c.replace((run, pid)).is_none());
            } else {
                check_archive_a(&rows);
            }
        }
        c.expect("late C found in receipts and readable in a plain base scan")
    });
    reply("late-c", &format!("{c} {pid_c}"));
}
