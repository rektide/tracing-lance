use super::*;
use lance::dataset::mem_wal::WalAppender;
use std::{num::NonZeroU64, path::PathBuf};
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
