use super::start_with;
use crate::{
    CaptureId, Control, DropCounts, Error, FieldValue, Observation, Occurrence, ProducerConfig, Progress, PublicationCause, PublicationFailure, Source,
    TableLayout,
};
use async_trait::async_trait;
use futures::{TryStreamExt, stream::BoxStream};
use lance::dataset::mem_wal::util::wal_entry_filename;
use lance_io::object_store::WrappingObjectStore;
use object_store::{
    CopyMode, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, RenameOptions, RenameTargetMode, list::PaginatedListStore, path::Path,
};
use std::{
    fmt, fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tracing_lance_native::{ArchiveCoverage, ArchiveOwner, ArchivePolicy, ArchiveView};
use tracing_subscriber::prelude::*;

const CAPTURED_US: u64 = 1_234_567;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    BeforeLink,
    AfterLink,
}

#[derive(Debug)]
struct Fault {
    cut: Cut,
    filename: String,
    wal_renames: AtomicUsize,
    physical_errors: AtomicUsize,
}

impl Fault {
    fn counts(&self) -> (usize, usize) {
        (self.wal_renames.load(Relaxed), self.physical_errors.load(Relaxed))
    }
}

#[derive(Debug)]
struct Wrap(Arc<Fault>);

impl WrappingObjectStore for Wrap {
    fn wrap(&self, _: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(LocalFault {
            inner: original,
            fault: self.0.clone(),
        })
    }

    fn wrap_paginated(&self, _: &str, original: Arc<dyn PaginatedListStore>) -> Option<Arc<dyn PaginatedListStore>> {
        Some(original)
    }
}

#[derive(Debug)]
struct LocalFault {
    inner: Arc<dyn ObjectStore>,
    fault: Arc<Fault>,
}

impl fmt::Display for LocalFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LocalFault({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for LocalFault {
    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> object_store::Result<()> {
        let mut parts = to.as_ref().rsplit('/');
        let name = parts.next().unwrap_or_default();
        let is_wal_create = opts.target_mode == RenameTargetMode::Create
            && name.ends_with(".arrow")
            && parts.next() == Some("wal")
            && parts.nth(1) == Some("_mem_wal")
            && from.as_ref().strip_prefix(to.as_ref()).is_some_and(|s| s.starts_with(".tmp."));
        if !is_wal_create {
            return self.inner.rename_opts(from, to, opts).await;
        }
        self.fault.wal_renames.fetch_add(1, Relaxed);
        if name != self.fault.filename {
            return self.inner.rename_opts(from, to, opts).await;
        }

        if self.fault.cut == Cut::AfterLink {
            // LocalFileSystem's Create rename is a real conditional hard link
            // followed by source unlink. On the native same-slot retry this
            // copy itself returns AlreadyExists; don't mask that result.
            self.inner
                .copy_opts(
                    from,
                    to,
                    CopyOptions {
                        mode: CopyMode::Create,
                        extensions: opts.extensions.clone(),
                    },
                )
                .await?;
        }
        // Model a disappearing staging name without races, chmod, or a
        // fabricated error. The real local hard link (before) or unlink
        // (after) fails with ENOENT. Restore staging for Lance's own cleanup.
        let parked = Path::from(format!("{from}.fault-parked"));
        self.inner.rename(from, &parked).await.expect("park real staging object");
        let result = match self.fault.cut {
            Cut::BeforeLink => self.inner.rename_opts(from, to, opts).await,
            Cut::AfterLink => self.inner.delete(from).await,
        };
        self.inner.rename(&parked, from).await.expect("restore real staging object");
        assert!(
            matches!(result, Err(object_store::Error::NotFound { .. })),
            "expected physical provider error: {result:?}"
        );
        let final_object = self.inner.head(to).await;
        match self.fault.cut {
            Cut::BeforeLink => assert!(matches!(final_object, Err(object_store::Error::NotFound { .. }))),
            Cut::AfterLink => assert!(final_object.expect("final WAL object exists before returning the error").size > 0),
        }
        self.fault.physical_errors.fetch_add(1, Relaxed);
        result
    }

    async fn put_opts(&self, path: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, opts).await
    }

    fn delete_stream(&self, paths: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}

fn publication_error<T>(result: crate::Result<T>) -> Arc<PublicationFailure> {
    match result {
        Err(Error::Publication(failure)) => failure,
        Err(error) => panic!("expected a latched publication failure, got {error:?}"),
        Ok(_) => panic!("expected a latched publication failure, got success"),
    }
}

fn emit(control: &Control, dispatch: &tracing::Dispatch, sample: u64, expected_unavailable: bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    // Application callbacks deliberately don't wait for the queue lock.
    // Repeat only an explicitly dropped callback, so none can be duplicated.
    loop {
        let before = control.drop_counts();
        tracing::dispatcher::with_default(dispatch, || tracing::info!(target: "wal_fault", sample));
        let after = control.drop_counts();
        if after
            == (DropCounts {
                contended: before.contended + 1,
                ..before
            })
        {
            assert!(Instant::now() < deadline, "fixture could not acquire the producer queue");
            std::thread::yield_now();
            continue;
        }
        assert_eq!(
            after,
            DropCounts {
                unavailable: before.unavailable + u64::from(expected_unavailable),
                ..before
            }
        );
        return;
    }
}

fn assert_row(occurrence: &Occurrence, row: &Observation, run: CaptureId, seq: u64, kind: &str) {
    assert_eq!(occurrence.capture_id, run);
    assert_eq!(occurrence.producer_seq.get(), seq);
    assert_eq!(row.captured_us, CAPTURED_US);
    assert_eq!(row.kind, kind);
    if kind == "event" {
        assert_eq!(row.target.as_deref(), Some("wal_fault"));
        assert_eq!(row.fields.len(), 1);
        assert_eq!(row.fields[0].name, "sample");
        assert_eq!(row.fields[0].slot, "u64");
        assert!(matches!(&row.fields[0].value, FieldValue::U64(17)));
    } else {
        assert!(row.target.is_none());
        assert!(row.fields.is_empty());
    }
}

#[test]
fn wal_error_after_link_is_terminal_without_duplicate_or_stop() {
    exercise(Cut::AfterLink);
}

#[test]
fn wal_error_before_link_is_terminal_without_publishing() {
    exercise(Cut::BeforeLink);
}

#[test]
fn native_failure_cause_uses_no_error_payload() {
    use lance::Error;
    let secret = "private/table/path: application data";
    for (error, cause) in [
        (Error::writer_poisoned(secret), PublicationCause::NativePersistence),
        (Error::fenced_by_peer(secret), PublicationCause::NativeFenced),
        (Error::io(secret), PublicationCause::NativeIo),
        (Error::invalid_input(secret), PublicationCause::Encoding),
        (Error::internal(secret), PublicationCause::NativeOther),
    ] {
        assert_eq!(PublicationCause::native(&error), cause);
        let failure = PublicationFailure {
            through: Progress {
                capture_id: CaptureId(uuid::Uuid::new_v4()),
                through_seq: 3,
            },
            attempted: Some((4, 5)),
            stage: "native WAL append",
            cause,
        };
        assert!(!format!("{failure} {failure:?}").contains(secret));
        assert!(std::error::Error::source(&failure).is_none());
    }
}

#[test]
fn counted_mapper_omission_can_lose_admission() {
    let temp = tempfile::tempdir().unwrap();
    let source = Source::create(temp.path().join("events.lance"), TableLayout::default()).unwrap();
    let config = ProducerConfig::for_target_root("wal_fault").with_mapper("omit", |_, out| {
        out.emit_to("not_a_number", "i64", FieldValue::Bool(false));
        out.emit("sibling", FieldValue::I64(1));
    });
    let (layer, control) = source.start(config).unwrap();
    let capture_id = control.capture_id();
    let queue = control.sink.queue.lock().unwrap();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        tracing::event!(target: "wal_fault", tracing::Level::INFO, {});
    });
    assert!(queue.work.is_empty());
    drop(queue);
    assert_eq!(
        control.drop_counts(),
        DropCounts {
            contended: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        control.field_counts(),
        crate::FieldCounts {
            omitted_incompatible: 1,
            ..Default::default()
        }
    );
    assert_eq!(control.shutdown().unwrap(), Progress { capture_id, through_seq: 0 });
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async { assert!(source.wal_tailer(capture_id).await.unwrap().read_entry(1).await.unwrap().is_none()) });
}

fn exercise(cut: Cut) {
    let temp = tempfile::tempdir().unwrap();
    let source = Source::create(temp.path().join("events.lance"), TableLayout::default()).unwrap();
    let landed = cut == Cut::AfterLink;
    // Keep a real acknowledged prefix and enable stop for the lost reply.
    // In the comparator, fail on an empty shard so there must be no slots.
    let prefix = u64::from(landed);
    let slot = prefix + 1;
    let fault = Arc::new(Fault {
        cut,
        filename: wal_entry_filename(slot),
        wal_renames: AtomicUsize::new(0),
        physical_errors: AtomicUsize::new(0),
    });
    let mut config = ProducerConfig::for_target_root("wal_fault");
    config.markers = landed;
    config.batch_delay = Duration::from_secs(5);
    config.clock = Arc::new(|| Some(CAPTURED_US));
    // Same startup as Source::start, but with the wrapper installed in the
    // actual WalAppender store. Source creation and readers are unwrapped.
    let (layer, control) = start_with(source.native(), config, Some(Arc::new(Wrap(fault.clone())))).unwrap();
    let run = control.capture_id();
    let through = Progress {
        capture_id: run,
        through_seq: prefix,
    };
    assert_eq!(control.flush_wal().unwrap(), through);
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    // One event makes the attempted range independent of batch timer scheduling.
    emit(&control, &subscriber, 17, false);

    let failed = publication_error(control.flush_wal());
    let counts = fault.counts();
    assert!(counts.1 > 0, "the provider fault must have fired");
    if landed {
        assert_eq!(counts.1, 1, "only one actual link can precede the error");
    }
    assert_eq!(failed.attempted, Some((slot, slot)));
    assert_eq!(failed.through, through);
    assert_eq!(failed.cause, PublicationCause::NativePersistence);
    assert!(!format!("{failed} {failed:?}").contains(observer_private_path(&source)));
    assert_eq!(control.progress(), through);

    emit(&control, &subscriber, 99, true);
    let again = control.flush_wal();
    let after_second_flush = fault.counts();
    let shutdown = control.shutdown();
    assert_eq!(after_second_flush, counts, "second flush entered the provider again");
    assert_eq!(fault.counts(), counts, "shutdown entered the provider again");
    for failure in [publication_error(again), publication_error(shutdown)] {
        assert!(Arc::ptr_eq(&failure, &failed));
    }

    let observer = Source::open(source.path(), source.id()).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let discovered = observer.discover_runs().await.unwrap();
        assert_eq!(discovered.runs, [run]);
        assert!(discovered.issues.is_empty());
        let tailer = observer.wal_tailer(run).await.unwrap();
        if landed {
            for (position, kind) in [(1, "producer_start"), (slot, "event")] {
                let entry = tailer.read_entry(position).await.unwrap().expect("expected a published slot");
                assert_eq!((entry.shard_id, entry.writer_epoch, entry.entry_position), (run.0, 1, position));
                let rows: Vec<_> = entry.batches.iter().flat_map(|batch| observer.layout().decode(batch).unwrap()).collect();
                assert_eq!(rows.len(), 1);
                assert_row(&rows[0].0, &rows[0].1, run, position, kind);
            }
            assert!(tailer.read_entry(slot + 1).await.unwrap().is_none(), "unexpected successor/stop slot");
        } else {
            assert!(tailer.read_entry(slot).await.unwrap().is_none(), "unpublished attempt became readable");
        }
    });

    // A direct read of only the adjacent slot cannot rule out a hole with a
    // higher physical position. Check the entire quiesced directory too.
    let wal = source.path().join("_mem_wal").join(run.to_string()).join("wal");
    let mut names = match fs::read_dir(wal) {
        Ok(iter) => iter.map(|e| e.unwrap().file_name().into_string().unwrap()).collect::<Vec<_>>(),
        Err(error) if !landed && error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("read quiesced WAL directory: {error}"),
    };
    names.sort_unstable();
    let mut expected = if landed {
        vec![wal_entry_filename(1), wal_entry_filename(slot)]
    } else {
        Vec::new()
    };
    expected.sort_unstable();
    assert_eq!(names, expected);

    // Independent maintenance discovers only physical WAL; it never receives
    // the producer's failure or attempted range. Keep retirement disabled so
    // the reopened view verifies the archived data against the original WAL.
    let policy = ArchivePolicy {
        max_entries_per_step: 1,
        max_retirements_per_step: 0,
        max_stage_visits_per_step: 0,
        ..ArchivePolicy::default()
    };
    let mut owner = ArchiveOwner::open(observer.native(), policy).unwrap();
    let commits = if landed { 2 } else { 0 };
    for _ in 0..commits {
        let step = owner.step().unwrap();
        assert!(step.shard_errors.is_empty(), "{step:?}");
        assert_eq!((step.archived_entries, step.archived_rows), (1, 1));
    }
    drop(owner);
    let mut owner = ArchiveOwner::open(observer.native(), policy).unwrap();
    let quiet = owner.step().unwrap();
    assert!(quiet.shard_errors.is_empty(), "{quiet:?}");
    assert_eq!((quiet.archived_entries, quiet.archived_rows), (0, 0));
    drop(owner);

    rt.block_on(async {
        let view = ArchiveView::open(observer.native()).await.unwrap();
        let end = commits as u64;
        assert_eq!(
            view.coverage(run),
            ArchiveCoverage {
                through_seq: end,
                through_entry: end
            }
        );
        let receipts: Vec<_> = view
            .receipts(run)
            .map(|(_, r)| (r.previous.through_seq, r.through.through_seq, r.row_count))
            .collect();
        let expected = if landed { vec![(0, 1, 1), (1, 2, 1)] } else { Vec::new() };
        assert_eq!(receipts, expected);
        let mut stream = view.dataset().scan().try_into_stream().await.unwrap();
        let mut rows = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            rows.extend(observer.layout().decode(&batch).unwrap());
        }
        rows.sort_unstable_by_key(|(occurrence, _)| occurrence.producer_seq);
        assert_eq!(rows.len(), commits);
        if landed {
            assert_row(&rows[0].0, &rows[0].1, run, 1, "producer_start");
            assert_row(&rows[1].0, &rows[1].1, run, 2, "event");
        }
    });

    // Terminal failure latches only the original run; a fresh UUID can publish
    // through the same source with no resume or replay of the failed range.
    let mut config = ProducerConfig::for_target_root("wal_fault");
    config.clock = Arc::new(|| Some(CAPTURED_US));
    let (layer, fresh) = source.start(config).unwrap();
    let fresh_run = fresh.capture_id();
    assert_ne!(fresh_run, run);
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    emit(&fresh, &subscriber, 17, false);
    assert_eq!(
        fresh.shutdown().unwrap(),
        Progress {
            capture_id: fresh_run,
            through_seq: 1
        }
    );
    rt.block_on(async {
        let discovered = observer.discover_runs().await.unwrap();
        assert!(discovered.issues.is_empty());
        assert_eq!(discovered.runs.len(), 2);
        assert!(discovered.runs.contains(&fresh_run) && discovered.runs.contains(&run));
        let tail = observer.wal_tailer(fresh_run).await.unwrap();
        let entry = tail.read_entry(1).await.unwrap().unwrap();
        let rows: Vec<_> = entry.batches.iter().flat_map(|batch| observer.layout().decode(batch).unwrap()).collect();
        assert_eq!(rows.len(), 1);
        assert_row(&rows[0].0, &rows[0].1, fresh_run, 1, "event");
        assert!(tail.read_entry(2).await.unwrap().is_none());
    });
}

fn observer_private_path(source: &Source) -> &str {
    source.path().to_str().unwrap()
}
