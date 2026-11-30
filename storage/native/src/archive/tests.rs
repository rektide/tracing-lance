use super::*;
use crate::{Observation, wal::physical_position};
use lance::dataset::mem_wal::{WalAppender, util::wal_entry_filename};
use std::{
    num::NonZeroU64,
    path::{Path, PathBuf},
};
use uuid::Uuid;

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> (Self, Source) {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../.test-agent/native-archive")
            .join(Uuid::new_v4().to_string());
        fs::create_dir_all(&path).unwrap();
        let fixture = Self(path);
        let source = Source::create(fixture.0.join("events.lance"), Default::default()).unwrap();
        (fixture, source)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn append(rt: &Runtime, source: &Source, appender: &WalAppender, run: CaptureId, seq: u64) {
    let row = Observation {
        kind: "event".into(),
        ..Default::default()
    };
    let seq = NonZeroU64::new(seq).unwrap();
    let batch = source.layout().encode(source.schema().clone(), run, seq, &[row]).unwrap();
    assert_eq!(rt.block_on(appender.append(vec![batch])).unwrap().entry_position, seq.get());
}

fn policy() -> ArchivePolicy {
    ArchivePolicy {
        max_entries_per_step: 1,
        max_retirements_per_step: 1,
        max_stage_visits_per_step: 1,
        min_retention: Duration::ZERO,
    }
}

#[test]
fn restart_across_commit_and_unlink_cuts() {
    let (_fixture, source) = Fixture::new();
    let mut guard = None;
    let writer_rt = local_runtime().unwrap();
    let (run, appender) = writer_rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    append(&writer_rt, &source, &appender, run, 1);
    drop(appender);
    drop(writer_rt);
    drop(guard);

    let path = source.wal_file(run, 1);
    let mut owner = ArchiveOwner::open(&source, policy()).unwrap();
    assert!(matches!(ArchiveOwner::open(&source, policy()), Err(Error::Busy)));
    owner.state.cut = Some(ArchiveCut::AfterAppend);
    assert!(owner.step().is_err());
    assert!(path.is_file());
    drop(owner);

    let mut owner = ArchiveOwner::open(&source, policy()).unwrap();
    let version = owner.view().version();
    assert_eq!(
        owner.view().coverage(run),
        ArchiveCoverage {
            through_seq: 1,
            through_entry: 1
        }
    );
    owner.state.cut = Some(ArchiveCut::BeforeUnlink);
    assert!(owner.step().is_err());
    assert!(path.is_file());
    owner.state.cut = Some(ArchiveCut::AfterUnlink);
    assert!(owner.step().is_err());
    assert!(!path.exists());
    drop(owner);

    // Read-only recovery needs neither a native listing nor individual
    // reservations. Remove these witnesses in the isolated fixture only.
    fs::rename(source.path().join("_mem_wal"), source.path().join("hidden-shards")).unwrap();
    fs::rename(source.path().join("_tracing_lance/runs"), source.path().join("hidden-reservations")).unwrap();
    local_runtime().unwrap().block_on(async {
        let view = ArchiveView::open(&source).await.unwrap();
        assert_eq!(view.version(), version);
        assert_eq!(view.runs().collect::<Vec<_>>(), [run]);
        assert_eq!(view.receipts(run).len(), 1);
        assert_eq!(view.refresh().await.unwrap().coverage(run).through_seq, 1);
    });
}

#[test]
fn verified_live_successor_and_quiesced_hole() {
    let (_fixture, source) = Fixture::new();
    let mut guard = None;
    let writer_rt = local_runtime().unwrap();
    let (run, appender) = writer_rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    append(&writer_rt, &source, &appender, run, 1);
    let mut owner = ArchiveOwner::open(&source, policy()).unwrap();
    assert_eq!(owner.step().unwrap().archived_entries, 1);
    assert_eq!(owner.step().unwrap().retired_entries, 0);
    assert!(source.wal_file(run, 1).exists());
    append(&writer_rt, &source, &appender, run, 2);
    owner.state.idle_until.remove(&run);
    let step = owner.step().unwrap();
    assert_eq!((step.archived_entries, step.retired_entries), (1, 1));
    assert!(!source.wal_file(run, 1).exists());
    assert!(source.wal_file(run, 2).exists());

    append(&writer_rt, &source, &appender, run, 3);
    append(&writer_rt, &source, &appender, run, 4);
    drop(appender);
    drop(writer_rt);
    drop(guard);
    fs::remove_file(source.wal_file(run, 3)).unwrap();
    let step = owner.step().unwrap();
    assert_eq!((step.archived_entries, step.retired_entries), (0, 0));
    assert!(matches!(&step.shard_errors[0].error, Error::Integrity(s) if s.contains("hole")));
    assert!(source.wal_file(run, 2).exists());
    assert!(source.wal_file(run, 4).exists());
}

#[test]
fn rejects_noncanonical_wal_names_in_inventory() {
    assert_eq!(physical_position(&wal_entry_filename(42)), Some(42));
    assert_eq!(physical_position(&format!("{}.tmp.staging", wal_entry_filename(42))), None);
    assert_eq!(physical_position(&wal_entry_filename(0)), None);
    let id = Uuid::new_v4().simple().to_string();
    let stage = format!("{}.tmp.{id}", wal_entry_filename(42));
    assert_eq!(stages::stage_position(&stage), Some((42, false)));
    assert_eq!(stages::stage_position(&format!("{stage}#1")), Some((42, true)));
    for malformed in [
        stage.to_uppercase(),
        format!("{stage}#01"),
        format!("{stage}#0"),
        format!("{stage}#1.backup"),
        format!("{stage}.bak"),
    ] {
        assert_eq!(stages::stage_position(&malformed), None);
    }
}

#[test]
fn stage_cleanup_preserves_canonical_respects_lock_and_fails_closed_on_symlink() {
    use std::os::unix::fs::{MetadataExt, symlink};
    let (_fixture, source) = Fixture::new();
    let rt = local_runtime().unwrap();
    let mut guard = None;
    let (run, writer) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    append(&rt, &source, &writer, run, 1);
    let canonical = source.wal_file(run, 1);
    let exact = |entry| format!("{}.tmp.{}", source.wal_file(run, entry).display(), Uuid::new_v4().simple());
    let alias = exact(1);
    fs::hard_link(&canonical, &alias).unwrap();
    let original = canonical.metadata().unwrap().ino();
    let mut owner = ArchiveOwner::open(
        &source,
        ArchivePolicy {
            min_retention: Duration::from_secs(3600),
            ..policy()
        },
    )
    .unwrap();
    let step = owner.step().unwrap();
    assert_eq!(step.archived_rows, 1);
    assert_eq!(step.removed_stages, 0);
    assert_eq!(canonical.metadata().unwrap().nlink(), 2);
    drop(writer);
    drop(guard);
    // Restart the owner to avoid conflating an elapsed backoff with quiescence.
    let settings = owner.state.policy;
    drop(owner);
    let mut owner = ArchiveOwner::open(&source, settings).unwrap();
    assert_eq!(owner.step().unwrap().removed_stages, 1);
    assert!(!Path::new(&alias).exists());
    let remaining = canonical.metadata().unwrap();
    assert_eq!((remaining.ino(), remaining.nlink()), (original, 1));
    let symlink_path = exact(2);
    symlink(&canonical, &symlink_path).unwrap();
    let step = owner.step().unwrap();
    assert_eq!(step.removed_stages, 0);
    assert!(!step.shard_errors.is_empty());
    assert!(Path::new(&symlink_path).symlink_metadata().unwrap().is_symlink());
    assert_eq!(canonical.metadata().unwrap().ino(), original);
}

#[test]
fn quiesced_partial_upload_at_first_slot_is_not_a_run_occurrence() {
    let (_fixture, source) = Fixture::new();
    let rt = local_runtime().unwrap();
    let mut guard = None;
    let (run, writer) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    drop(writer);
    drop(guard);
    let canonical = source.wal_file(run, 1);
    fs::create_dir_all(wal_dir(&canonical)).unwrap();
    let path = format!("{}.tmp.{}#1", canonical.display(), Uuid::new_v4().simple());
    let foreign = format!("{path}.backup");
    fs::write(&path, b"partial").unwrap();
    fs::write(&foreign, b"unrecognized").unwrap();
    let mut owner = ArchiveOwner::open(&source, policy()).unwrap();
    let step = owner.step().unwrap();
    assert_eq!((step.archived_rows, step.retired_entries, step.removed_stages), (0, 0, 1));
    assert_eq!(owner.view().coverage(run), ArchiveCoverage::default());
    assert!(!Path::new(&path).exists());
    assert!(Path::new(&foreign).exists());
}

#[test]
fn stage_last_alias_is_reclaimed_after_canonical_only_retirement_and_restart() {
    use std::os::unix::fs::MetadataExt;
    let (_fixture, source) = Fixture::new();
    let rt = local_runtime().unwrap();
    let mut guard = None;
    let (run, writer) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    append(&rt, &source, &writer, run, 1);
    drop(writer);
    drop(guard);
    let canonical = source.wal_file(run, 1);
    let alias = format!("{}.tmp.{}", canonical.display(), Uuid::new_v4().simple());
    fs::hard_link(&canonical, &alias).unwrap();
    let witness = File::open(&alias).unwrap();
    assert_eq!(witness.metadata().unwrap().nlink(), 2);
    let mut owner = ArchiveOwner::open(
        &source,
        ArchivePolicy {
            max_stage_visits_per_step: 0,
            ..policy()
        },
    )
    .unwrap();
    let step = owner.step().unwrap();
    assert_eq!((step.archived_rows, step.retired_entries, step.removed_stages), (1, 1, 0));
    assert_eq!(witness.metadata().unwrap().nlink(), 1);
    assert!(!canonical.exists());
    drop(owner);
    let mut owner = ArchiveOwner::open(&source, policy()).unwrap();
    let step = owner.step().unwrap();
    assert_eq!((step.archived_rows, step.retired_entries, step.removed_stages), (0, 0, 1));
    assert!(!Path::new(&alias).exists());
    assert_eq!(witness.metadata().unwrap().nlink(), 0);
    drop(witness);
    let rows = rt.block_on(owner.view().read_cold(run, NonZeroU64::MIN)).unwrap().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.producer_seq, NonZeroU64::MIN);
}

#[test]
fn shared_registration_isolates_bad_and_incomplete_shards() {
    let (_fixture, source) = Fixture::new();
    let rt = local_runtime().unwrap();
    let mut guards = [None, None, None];
    let [healthy, bad, incomplete] = guards.each_mut().map(|guard| rt.block_on(source.claim_writer(guard, None)).unwrap().0);
    let reserved = source.path().join("_tracing_lance/runs").join(bad.to_string());
    fs::remove_file(reserved).unwrap();
    fs::remove_dir_all(source.shard_dir(incomplete).join("manifest")).unwrap();
    rt.block_on(async {
        let report = source.discover_runs().await.unwrap();
        assert_eq!(report.runs, [healthy]);
        assert_eq!(report.incomplete, [incomplete]);
        assert_eq!(report.issues.len(), 1);
        assert_eq!(report.issues[0].run, bad);
        assert!(matches!(report.issues[0].error, Error::Integrity(_)));
        assert!(matches!(
            source.read_hot(incomplete, NonZeroU64::MIN, 0).await.unwrap(),
            HotRead::Unregistered(RunRegistration::Incomplete)
        ));
        assert!(matches!(source.read_hot(healthy, NonZeroU64::MIN, 0).await.unwrap(), HotRead::IdleTip));
        assert!(source.read_hot(bad, NonZeroU64::MIN, 0).await.is_err());
        let nonsense = lance::dataset::mem_wal::util::manifest_filename(3);
        fs::write(source.shard_dir(healthy).join("manifest").join(nonsense), b"").unwrap();
        assert!(matches!(source.run_registration(healthy).await, Err(Error::Integrity(_))));
    });
    fs::rename(source.path().join("_mem_wal"), source.path().join("formerly-wal")).unwrap();
    fs::write(source.path().join("_mem_wal"), b"not a directory").unwrap();
    assert!(rt.block_on(source.discover_runs()).is_err());
}

#[test]
fn hot_reopens_same_slot_and_cold_reads_pin_not_head() {
    let (_fixture, source) = Fixture::new();
    let rt = local_runtime().unwrap();
    let mut guard = None;
    let (run, writer) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    let before = rt.block_on(ArchiveView::open(&source)).unwrap();
    let wake = source.probe_changes(Some(run)).unwrap();
    let append_rows = |first, rows: usize| {
        let b = source
            .layout()
            .encode(
                source.schema().clone(),
                run,
                NonZeroU64::new(first).unwrap(),
                &vec![
                    Observation {
                        kind: "event".into(),
                        ..Default::default()
                    };
                    rows
                ],
            )
            .unwrap();
        writer_append(&rt, &writer, b);
    };
    let tailer = rt.block_on(source.wal_tailer(run)).unwrap();
    let hot = rt
        .block_on(crate::wal::read_next(&source, &tailer, run, 1, 0, || {
            // This hook runs inside `rt`: use a separate thread for real publishing.
            std::thread::scope(|s| {
                s.spawn(|| {
                    append_rows(1, 2);
                    append_rows(3, 1);
                })
                .join()
                .unwrap()
            });
            Ok(())
        }))
        .unwrap();
    let HotRead::Entry(hot) = hot else {
        panic!("did not re-open the missed slot")
    };
    assert_eq!(hot.position().entry, 1);
    assert_ne!(wake, source.probe_changes(Some(run)).unwrap());
    assert!(!before.probe_change().unwrap());
    drop(writer);
    drop(guard);
    let mut owner = ArchiveOwner::open(&source, policy()).unwrap();
    assert_eq!(owner.step().unwrap().archived_rows, 2);
    let first_pin = owner.view().clone();
    assert_eq!(owner.step().unwrap().archived_rows, 1);
    assert_eq!(owner.step().unwrap().retired_entries, 1);
    drop(owner);
    assert!(!source.wal_file(run, 1).exists());
    assert!(before.probe_change().unwrap());
    assert!(first_pin.probe_change().unwrap());
    rt.block_on(async {
        assert!(before.read_cold(run, NonZeroU64::MIN).await.unwrap().is_none());
        let suffix = first_pin.read_cold(run, NonZeroU64::new(2).unwrap()).await.unwrap().unwrap();
        assert_eq!(suffix.len(), 1);
        assert_eq!(suffix[0].0, hot.rows()[1].0);
        assert!(first_pin.read_cold(run, NonZeroU64::new(3).unwrap()).await.unwrap().is_none());
        let after = first_pin.refresh().await.unwrap();
        assert_eq!(
            after.read_cold(run, NonZeroU64::new(3).unwrap()).await.unwrap().unwrap()[0]
                .0
                .producer_seq
                .get(),
            3
        );
    });
}

fn writer_append(rt: &Runtime, writer: &WalAppender, batch: RecordBatch) {
    rt.block_on(writer.append(vec![batch])).unwrap();
}

#[test]
fn positive_retention_defers_and_reader_can_recheck_apparent_hole() {
    let (_fixture, source) = Fixture::new();
    let rt = local_runtime().unwrap();
    let mut guard = None;
    let (run, writer) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    append(&rt, &source, &writer, run, 1);
    append(&rt, &source, &writer, run, 2);
    drop(writer);
    drop(guard);
    let stale = rt.block_on(ArchiveView::open(&source)).unwrap();
    let mut owner = ArchiveOwner::open(
        &source,
        ArchivePolicy {
            min_retention: Duration::from_secs(60),
            ..policy()
        },
    )
    .unwrap();
    assert_eq!(owner.step().unwrap().retired_entries, 0);
    assert_eq!(owner.step().unwrap().retired_entries, 0);
    assert!(source.wal_file(run, 1).exists());
    assert!(source.wal_file(run, 2).exists());
    owner.state.policy.min_retention = Duration::ZERO;
    assert_eq!(owner.step().unwrap().retired_entries, 1);
    rt.block_on(async {
        assert!(matches!(
            source.read_hot(run, NonZeroU64::MIN, 0).await.unwrap(),
            HotRead::SuccessorEvidence { observed_through_entry: 2 }
        ));
        let refreshed = stale.refresh().await.unwrap();
        assert_eq!(refreshed.read_cold(run, NonZeroU64::MIN).await.unwrap().unwrap()[0].0.producer_seq.get(), 1);
    });
}

#[test]
fn equal_count_with_wrong_archived_content_is_not_a_receipt() {
    let (_fixture, source) = Fixture::new();
    let mut guard = None;
    let writer_rt = local_runtime().unwrap();
    let (run, appender) = writer_rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    append(&writer_rt, &source, &appender, run, 1);
    drop(appender);
    drop(writer_rt);
    drop(guard);

    let owner = ArchiveOwner::open(&source, policy()).unwrap();
    owner.runtime.block_on(async {
        let prepared = owner.state.prepare(run).await.unwrap().unwrap();
        let receipt = serde_json::to_string(&prepared.receipt).unwrap();
        let wrong = Observation {
            kind: "event".into(),
            captured_us: 42,
            ..Default::default()
        };
        let schema = source.schema().clone();
        let batch = source.layout().encode(schema.clone(), run, NonZeroU64::MIN, &[wrong]).unwrap();
        let mut ds = source.open_dataset().await.unwrap();
        ds.append(
            RecordBatchIterator::new([Ok(batch)], schema),
            Some(
                WriteParams {
                    skip_auto_cleanup: true,
                    ..Default::default()
                }
                .with_transaction_properties(HashMap::from([(RECEIPT_KEY.into(), receipt)])),
            ),
        )
        .await
        .unwrap();
        assert!(matches!(
            owner.view().refresh().await,
            Err(Error::Integrity(s)) if s.contains("content does not match")
        ));
    });
    assert!(source.wal_file(run, 1).is_file());
}
