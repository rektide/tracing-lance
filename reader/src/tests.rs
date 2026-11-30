use super::*;
use lance::dataset::mem_wal::{WalAppender, util::wal_entry_filename};
use std::{fs, num::NonZeroU64, path::PathBuf};
use tracing_lance_native::{ArchiveOwner, ArchivePolicy};

struct Fixture {
    _dir: tempfile::TempDir,
    source: Source,
}

impl Fixture {
    fn new() -> Self {
        let scratch = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.test-agent/tail-unit");
        fs::create_dir_all(&scratch).unwrap();
        let dir = tempfile::tempdir_in(scratch).unwrap();
        let source = Source::create(dir.path().join("events.lance"), Default::default()).unwrap();
        Self { _dir: dir, source }
    }

    fn reader(&self, after: &Bookmark, mode: Mode) -> Reader {
        Reader::open(self.source.path(), self.source.id(), after, mode).unwrap()
    }

    fn book(&self) -> Bookmark {
        Bookmark::empty(self.source.id())
    }

    fn archive(&self, steps: usize) -> ArchiveOwner {
        let mut owner = ArchiveOwner::open(
            &self.source,
            ArchivePolicy {
                max_entries_per_step: 128,
                max_retirements_per_step: 128,
                max_stage_visits_per_step: 0,
                min_retention: Duration::ZERO,
            },
        )
        .unwrap();
        for _ in 0..steps {
            assert!(owner.step().unwrap().shard_errors.is_empty());
        }
        owner
    }

    fn slot(&self, run: CaptureId, entry: u64) -> PathBuf {
        self.source
            .path()
            .join("_mem_wal")
            .join(run.to_string())
            .join("wal")
            .join(wal_entry_filename(entry))
    }
}

struct Writer {
    wal: WalAppender,
    rt: Runtime,
    _guard: fs::File,
    run: CaptureId,
    last: u64,
    entry: u64,
}

impl Writer {
    fn new(source: &Source) -> Self {
        let rt = Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let mut guard = None;
        let (run, wal) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
        Self {
            wal,
            rt,
            _guard: guard.unwrap(),
            run,
            last: 0,
            entry: 0,
        }
    }

    fn append(&mut self, source: &Source, n: usize) {
        let first = self.last + 1;
        let rows: Vec<_> = (first..first + n as u64)
            .map(|seq| Observation {
                captured_us: 10 - seq % 10,
                kind: format!("ext-{seq}"),
                ..Default::default()
            })
            .collect();
        let batch = source
            .layout()
            .encode(source.schema().clone(), self.run, NonZeroU64::new(first).unwrap(), &rows)
            .unwrap();
        self.entry += 1;
        assert_eq!(self.rt.block_on(self.wal.append(vec![batch])).unwrap().entry_position, self.entry);
        self.last += n as u64;
    }
}

fn drain(reader: &mut Reader) -> (Vec<Record>, Vec<RunFailure>, bool) {
    let (mut rows, mut failures) = (Vec::new(), Vec::new());
    for _ in 0..512 {
        match reader.step().unwrap() {
            Step::Rows(page) => {
                assert!((1..=64).contains(&page.len()));
                assert_eq!(page.capacity(), page.len());
                rows.extend(page);
            }
            Step::Progress => (),
            Step::RunFailed(failure) => failures.push(failure),
            Step::Done => return (rows, failures, true),
            Step::Partial => return (rows, failures, false),
            Step::Idle(_) => panic!("finite reader idled"),
        }
    }
    panic!("finite reader did not finish within the scheduled turn bound")
}

fn assert_run(rows: &[Record], run: CaptureId, expected: impl IntoIterator<Item = u64>) {
    let actual: Vec<_> = rows
        .iter()
        .filter(|r| r.advance.occurrence.capture_id == run)
        .map(|r| (r.advance.occurrence.producer_seq.get(), r.row.kind.clone(), r.row.captured_us))
        .collect();
    assert_eq!(
        actual,
        expected.into_iter().map(|seq| (seq, format!("ext-{seq}"), 10 - seq % 10)).collect::<Vec<_>>()
    );
}

#[test]
fn genesis_empty_and_stage_only_are_not_publications() {
    let f = Fixture::new();
    assert!(matches!(f.reader(&f.book(), Mode::Once).step().unwrap(), Step::Done));
    let mut w = Writer::new(&f.source);
    assert!(drain(&mut f.reader(&f.book(), Mode::Once)).2);
    w.append(&f.source, 1);
    let slot = f.slot(w.run, 1);
    fs::rename(&slot, slot.with_extension("arrow.tmp.3c3b89c8518b4c3b89c8518b3c3b89c8#1")).unwrap();
    let (rows, failures, done) = drain(&mut f.reader(&f.book(), Mode::Once));
    assert!(rows.is_empty() && failures.is_empty() && done);
    fs::create_dir(&slot).unwrap();
    let (rows, failures, done) = drain(&mut f.reader(&f.book(), Mode::Once));
    assert!(rows.is_empty() && !done);
    assert_eq!(
        failures,
        [RunFailure {
            run: w.run,
            class: RunFailureClass::SampleFailed
        }]
    );
}

#[test]
fn closing_pin_covers_commit_and_retirement_during_open_without_extending_membership() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    a.append(&f.source, 2);
    let run_a = a.run;
    let mut a = Some(a);
    let mut late = None;
    let mut reader = Reader::open_with_gate(f.source.path(), f.source.id(), &f.book(), Mode::Once, |run, sample| {
        assert_eq!((run, sample), (run_a, ExtentSample::Registered { max_entry: 1 }));
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut a = a.take().unwrap();
                a.append(&f.source, 3);
                drop(a);
                let mut b = Writer::new(&f.source);
                late = Some(b.run);
                b.append(&f.source, 1);
                drop(b);
                let owner = f.archive(3);
                assert_eq!(owner.view().coverage(run_a).through_entry, 2);
                assert!(!f.slot(run_a, 1).exists() && !f.slot(run_a, 2).exists());
                assert!(!f.slot(late.unwrap(), 1).exists());
            })
            .join()
            .unwrap()
        });
    })
    .unwrap();
    let (rows, failures, done) = drain(&mut reader);
    assert!(failures.is_empty() && done);
    assert_run(&rows, run_a, 1..=5);
    assert_eq!(rows.len(), 5);
}

#[test]
fn post_open_pin_ahead_of_cut_uses_exact_receipt_while_late_writer_keeps_appending() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    a.append(&f.source, 2);
    let run_a = a.run;
    let mut reader = f.reader(&f.book(), Mode::Once);
    a.append(&f.source, 3);
    a.append(&f.source, 4);
    drop(a);
    let owner = f.archive(3);
    assert_eq!(owner.view().coverage(run_a).through_seq, 9);
    assert_eq!(owner.view().coverage_at_entry(run_a, 1).unwrap().through_seq, 2);
    assert!(!f.slot(run_a, 1).exists());
    let mut late = Writer::new(&f.source);
    let mut rows = Vec::new();
    for _ in 0..8 {
        late.append(&f.source, 1);
        match reader.step().unwrap() {
            Step::Progress => (),
            Step::Rows(page) => rows.extend(page),
            Step::Done => {
                assert_eq!(rows.len(), 2);
                assert_run(&rows, run_a, 1..=2);
                return;
            }
            step => panic!("unexpected step: {step:?}"),
        }
    }
    panic!("opening cut was extended")
}

#[test]
fn follow_quiet_b_and_new_c_precede_completion_of_deep_cold_a() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    let run_a = a.run;
    for _ in 0..24 {
        a.append(&f.source, 1);
    }
    drop(a);
    let owner = f.archive(47);
    assert_eq!(owner.view().coverage(run_a).through_seq, 24);
    assert!(!f.slot(run_a, 24).exists());
    drop(owner);
    let mut b = Writer::new(&f.source);
    let mut follow = f.reader(&f.book(), Mode::Follow);
    let mut rows = Vec::new();
    let t0 = follow.full_due - FULL_INTERVAL;
    for _ in 0..4 {
        if let Step::Rows(page) = follow.step_at(t0).unwrap() {
            rows.extend(page);
        }
    }
    // No post-open data or archive change was needed to finish B's own E=0.
    assert_eq!(rows.iter().filter(|r| r.advance.occurrence.capture_id == b.run).count(), 0);
    let mut c = Writer::new(&f.source);
    c.append(&f.source, 1);
    let run_c = c.run;
    drop(c);
    let owner = f.archive(1);
    assert!(!f.slot(run_c, 1).exists());
    // Exercise late receipt-only membership; no registration is listed for C.
    fs::rename(f.slot(run_c, 1).parent().unwrap().parent().unwrap(), f._dir.path().join("hide-c")).unwrap();
    b.append(&f.source, 1);
    // Freeze all advisory samples across these turns, including changes
    // caused by the archive commit. Only authoritative rounds can admit C
    // and unpark lagging B here.
    follow.global_probe = Some(f.source.probe_changes(None).unwrap());
    follow.probe_due = t0 + Duration::from_secs(60);
    #[cfg(feature = "diagnostics")]
    let initial = follow.metrics();
    for second in 1..=3 {
        for _ in 0..4 {
            match follow.step_at(t0 + Duration::from_secs(second)).unwrap() {
                Step::Rows(page) => rows.extend(page),
                Step::Progress => (),
                step => panic!("backlog present, got {step:?}"),
            }
        }
    }
    #[cfg(feature = "diagnostics")]
    {
        let end = follow.metrics();
        assert_eq!(end.full_checks - initial.full_checks, 3);
        assert_eq!(end.discoveries - initial.discoveries, 3);
        assert_eq!(end.archive_refreshes - initial.archive_refreshes, 3);
    }
    assert_eq!(owner.view().coverage(run_c).through_seq, 1);
    assert_run(&rows, b.run, [1]);
    assert_run(&rows, run_c, [1]);
    let a_rows = rows.len() as u64 - 2;
    assert!((1..24).contains(&a_rows));
    assert_run(&rows, run_a, 1..=a_rows);
}

#[test]
fn advisory_pin_growth_does_not_sleep_before_an_already_visited_run() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    let mut b = Writer::new(&f.source);
    if b.run < a.run {
        std::mem::swap(&mut a, &mut b);
    }
    let mut follow = f.reader(&f.book(), Mode::Follow);
    let start = follow.full_due - FULL_INTERVAL;
    // Drop both empty opening obligations, then park both at their tips.
    for _ in 0..3 {
        assert!(matches!(follow.step_at(start).unwrap(), Step::Progress));
    }
    assert!(matches!(follow.step_at(start).unwrap(), Step::Idle(_)));
    assert!(matches!(follow.step_at(start).unwrap(), Step::Progress)); // parked A's next turn
    a.append(&f.source, 1);
    let run = a.run;
    drop(a);
    let _owner = f.archive(1);
    assert!(!f.slot(run, 1).exists());
    follow.probe_after = Some(run);
    let Some(Member::Healthy(b_cursor)) = follow.members.get_mut(&b.run) else {
        panic!("parked B")
    };
    b_cursor.probe = Some(f.source.probe_changes(Some(b.run)).unwrap());
    let t = start + POLL;
    assert!(matches!(follow.step_at(t).unwrap(), Step::Progress)); // B ends sweep, A already has new work
    let Step::Rows(rows) = follow.step_at(t).unwrap() else {
        panic!("ready A must not wait for a sleep")
    };
    assert_run(&rows, run, [1]);
}

#[test]
fn empty_forced_overruns_coalesce_and_wait_then_revisit_unchanged_hints() {
    // First simulate a long authority call, then two direct visits whose
    // combined duration overruns. Both use real I/O with an injected clock.
    for (first_ms, second_ms) in [(1100, 0), (600, 600)] {
        let f = Fixture::new();
        let mut b = Writer::new(&f.source);
        let mut a = Writer::new(&f.source);
        if b.run < a.run {
            std::mem::swap(&mut a, &mut b);
        }
        let mut follow = f.reader(&f.book(), Mode::Follow);
        let due = follow.full_due;
        for _ in 0..3 {
            assert!(matches!(follow.step_at(due - FULL_INTERVAL).unwrap(), Step::Progress));
        }
        assert!(matches!(follow.step_at(due - FULL_INTERVAL).unwrap(), Step::Idle(_)));
        #[cfg(feature = "diagnostics")]
        let before = follow.metrics();
        for _cycle in 0..3 {
            let start = follow.full_due;
            let between = start + Duration::from_millis(first_ms);
            let end = between + Duration::from_millis(second_ms);
            // Keep all advisory observations equal while allowing the probe
            // deadline to expire during the last (600 ms) visit.
            follow.probe_due = between + Duration::from_millis(10);
            let mut samples = [start, between].into_iter();
            let first = follow.step_with_clock(|| samples.next().unwrap()).unwrap();
            assert!(matches!(first, Step::Progress));
            let mut samples = [between, end].into_iter();
            let second = follow.step_with_clock(|| samples.next().unwrap()).unwrap();
            assert!(matches!(second, Step::Idle(wait) if wait > Duration::ZERO && wait <= POLL));
            assert_eq!(follow.full_due, end + FULL_INTERVAL);
            #[cfg(feature = "diagnostics")]
            {
                let after = follow.metrics();
                assert_eq!(after.full_checks - before.full_checks, _cycle + 1);
                assert_eq!(after.discoveries - before.discoveries, _cycle + 1);
                assert_eq!(after.visits - before.visits, 2 * (_cycle + 1));
            }
        }

        // Publish only B's final WAL row, with no owner and all advisory
        // samples held where they were. B is the second forced visit.
        b.append(&f.source, 1);
        let start = follow.full_due;
        follow.probe_due = start + FULL_INTERVAL * 2;
        let pre = start - POLL;
        assert!(matches!(follow.step_at(pre).unwrap(), Step::Progress));
        assert!(matches!(follow.step_at(pre).unwrap(), Step::Idle(_)));
        assert!(matches!(follow.step_at(start).unwrap(), Step::Progress));
        let Step::Rows(rows) = follow.step_at(start).unwrap() else {
            panic!("B must wake on the next forced visit despite unchanged hints");
        };
        assert_eq!(rows.len(), 1);
        assert_run(&rows, b.run, [1]);
    }
}

#[test]
fn slow_forced_turns_keep_discovery_live_and_preserve_rotation() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    let mut b = Writer::new(&f.source);
    if b.run < a.run {
        std::mem::swap(&mut a, &mut b);
    }
    a.append(&f.source, 1024);
    let mut follow = f.reader(&f.book(), Mode::Follow);
    let due = follow.full_due;
    let start = due - FULL_INTERVAL;
    let mut rows = Vec::new();
    for _ in 0..4 {
        if let Step::Rows(page) = follow.step_at(start).unwrap() {
            rows.extend(page);
        }
    }
    assert_run(&rows, a.run, 1..=128);

    // Start a forced generation mid-sweep, with B already parked. A's
    // backlog is ongoing, but B's quiet append is served on its FIFO turn.
    let Step::Rows(page) = follow.step_at(start).unwrap() else {
        panic!("A backlog")
    };
    rows.extend(page);
    b.append(&f.source, 1);
    follow.probe_due = due + POLL;
    follow.probe_after = Some(b.run); // only A is probed on the next tick
    let Step::Rows(page) = follow.step_at(due).unwrap() else {
        panic!("forced B visit")
    };
    assert_run(&page, b.run, [1]);
    assert_eq!(follow.forced_remaining, Some(1));

    // While the generation is outstanding and the next full tick already
    // expired, a genuine membership hint still admits C behind queued work.
    let mut c = Writer::new(&f.source);
    c.append(&f.source, 1);
    let overrun = due + Duration::from_millis(1200);
    let Step::Rows(page) = follow.step_at(overrun).unwrap() else {
        panic!("A remains next")
    };
    rows.extend(page);
    assert_eq!(follow.queue.iter().copied().collect::<Vec<_>>(), [b.run, c.run, a.run]);
    assert_eq!(follow.forced_remaining, None);
    assert_eq!(follow.full_due, overrun + FULL_INTERVAL);
    assert!(matches!(follow.step_at(overrun).unwrap(), Step::Progress)); // B reaches tip
    let Step::Rows(page) = follow.step_at(overrun).unwrap() else {
        panic!("late C before A drains")
    };
    assert_run(&page, c.run, [1]);

    // A second new member with hints held equal must join when authority
    // rearms, without waiting for A's backlog to finish or for all runs to park.
    let mut d = Writer::new(&f.source);
    d.append(&f.source, 1);
    let due = follow.full_due;
    follow.probe_due = due + FULL_INTERVAL * 2;
    for _ in 0..4 {
        match follow.step_at(due).unwrap() {
            Step::Rows(page) if page[0].advance.occurrence.capture_id == d.run => {
                assert_run(&page, d.run, [1]);
                assert_run(&rows, a.run, 1..=320);
                return;
            }
            Step::Rows(page) => rows.extend(page),
            Step::Progress => (),
            step => panic!("backlog present, got {step:?}"),
        }
    }
    panic!("late D missed its forced turn");
}

#[test]
fn bound_errors_are_distinct_and_once_partial_keeps_healthy_sibling() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    let mut b = Writer::new(&f.source);
    for _ in 0..3 {
        a.append(&f.source, 1);
    }
    b.append(&f.source, 1);
    let mut damaged = Writer::new(&f.source);
    damaged.append(&f.source, 1);
    fs::write(f.slot(damaged.run, 1), b"invalid ipc body").unwrap();
    let incomplete = Writer::new(&f.source);
    let run_incomplete = incomplete.run;
    drop(incomplete);
    fs::remove_dir_all(f.slot(run_incomplete, 1).parent().unwrap().parent().unwrap().join("manifest")).unwrap();
    let unknown = CaptureId(uuid::Uuid::new_v4());
    fs::remove_file(f.slot(a.run, 2)).unwrap();
    let mut book = f.book();
    book.positions.extend([(a.run, 3), (unknown, 1), (run_incomplete, 1)]);
    let (rows, issues, done) = drain(&mut f.reader(&book, Mode::Once));
    assert!(!done);
    assert_eq!(rows.len(), 1);
    assert_run(&rows, b.run, [1]);
    let issues: BTreeMap<_, _> = issues.into_iter().map(|f| (f.run, f.class)).collect();
    assert_eq!(
        issues,
        BTreeMap::from([
            (a.run, RunFailureClass::UncoveredSlot),
            (damaged.run, RunFailureClass::HotReadFailed),
            (unknown, RunFailureClass::UnknownRun),
            (run_incomplete, RunFailureClass::RunUnavailable),
        ])
    );
    let foreign = Bookmark::empty(SourceId(uuid::Uuid::new_v4()));
    assert!(matches!(
        Reader::open(f.source.path(), f.source.id(), &foreign, Mode::Once),
        Err(ReadError::ForeignBookmark)
    ));
}

#[test]
fn ahead_at_open_is_not_cured_by_later_publication() {
    let f = Fixture::new();
    let mut a = Writer::new(&f.source);
    a.append(&f.source, 1);
    let after: Bookmark = format!("tlb1:{}:{}=2", f.source.id(), a.run).parse().unwrap();
    let mut follow = f.reader(&after, Mode::Follow);
    a.append(&f.source, 2);
    assert!(matches!(follow.step().unwrap(), Step::RunFailed(RunFailure { run, class: RunFailureClass::AheadOfCut }) if run == a.run));
    assert!(matches!(follow.step().unwrap(), Step::Idle(_)));
}

#[test]
fn held_page_survives_retirement_and_reader_drop_then_cold_mid_extent_resumes() {
    let f = Fixture::new();
    let mut writer = Writer::new(&f.source);
    let run = writer.run;
    writer.append(&f.source, 65);
    let mut book = f.book();
    let mut reader = f.reader(&book, Mode::Once);
    let Step::Rows(page) = reader.step().unwrap() else { panic!("first hot page") };
    assert_eq!(page.len(), 64);
    for row in &page[..41] {
        book.accept(row.advance).unwrap();
    }
    drop(reader);
    drop(writer);
    let owner = f.archive(1);
    assert!(!f.slot(run, 1).exists());
    drop(owner);
    assert_run(&page, run, 1..=64);
    let (cold, issues, done) = drain(&mut f.reader(&book, Mode::Once));
    assert!(issues.is_empty() && done);
    assert_run(&cold, run, 42..=65);
    let data = fs::read_dir(f.source.path().join("data")).unwrap().next().unwrap().unwrap().path();
    fs::remove_file(data).unwrap();
    assert!(matches!(
        Reader::open(f.source.path(), f.source.id(), &book, Mode::Once),
        Err(ReadError::Archive)
    ));
}

#[test]
fn known_registration_regression_is_not_fresh_cold_only() {
    let f = Fixture::new();
    let mut w = Writer::new(&f.source);
    w.append(&f.source, 1);
    let run = w.run;
    drop(w);
    let _owner = f.archive(1);
    let mut follow = f.reader(&f.book(), Mode::Follow);
    fs::rename(f.slot(run, 1).parent().unwrap().parent().unwrap(), f._dir.path().join("hidden-shard")).unwrap();
    assert!(
        matches!(follow.step_at(follow.full_due).unwrap(), Step::RunFailed(RunFailure { run: failed, class: RunFailureClass::RegistrationRegressed }) if failed == run)
    );
    let (rows, issues, done) = drain(&mut f.reader(&f.book(), Mode::Once));
    assert!(issues.is_empty() && done);
    assert_run(&rows, run, [1]);
}
