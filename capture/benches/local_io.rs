use criterion::{BenchmarkGroup, Criterion, SamplingMode, Throughput, criterion_group, criterion_main, measurement::WallTime};
use serde_json::{Value, json};
use std::{
    fs, io,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};
use tempfile::TempDir;
use tracing_lance::{Config, Progress, initialize, start};
use tracing_lance_history::Root;
use tracing_lance_memwal as memwal;
use tracing_lance_reader::{Mode, Reader, Record, Start, Step, Token};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

const TARGET: &str = "bench_app";
const MESSAGE: &str = concat!(
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
);
const ROWS_PER_GROUP: u64 = 4;
const EMIT_ROWS: u64 = 32;
const SEGMENT_ROWS: u64 = 64;
const SEGMENTS: u64 = 3;
const REPLAY_ROWS: u64 = SEGMENTS * SEGMENT_ROWS;
const AFTER: u64 = SEGMENT_ROWS + 1;
const SUFFIX_ROWS: u64 = REPLAY_ROWS - AFTER;
const POLL_BUDGET: usize = 32;
const APPEND_ROWS: usize = 32;
const PAYLOAD_BYTES: usize = 256;

// Keep the literal v1 IDs and their workloads in sync across baseline runs.
const _: () = {
    assert!(EMIT_ROWS == 32, "emit32 must admit 32 rows");
    assert!(
        APPEND_ROWS == 32 && PAYLOAD_BYTES == 256,
        "first_append_32x256 must append 32 slices of 256 bytes"
    );
    assert!(AFTER == 65 && REPLAY_ROWS == 192, "after65 must replay ordinals 66 through 192");
};

fn fresh_root() -> (TempDir, PathBuf) {
    let scratch = tempfile::Builder::new().prefix("local-io-").tempdir().unwrap();
    let root = scratch.path().canonicalize().unwrap().join("root");
    (scratch, root)
}

fn capture_config() -> Config {
    let hour = Duration::from_secs(3600);
    let mut cfg = Config::new(TARGET);
    cfg.queue_capacity = 256;
    cfg.batch_rows = SEGMENT_ROWS as usize;
    cfg.wal_flush_interval = hour;
    cfg.table_write_interval = hour;
    cfg.cleanup_interval = hour;
    cfg.wal_retention = hour;
    cfg.table_write_bytes = None;
    cfg
}

fn emit_groups(first: u64, groups: u64) {
    for job in first..first + groups {
        let work = tracing::info_span!(target: TARGET, "work", job);
        for n in 2 * job..2 * job + 2 {
            tracing::event!(name: "mark", target: TARGET, parent: &work, tracing::Level::INFO, n, message = MESSAGE);
        }
        drop(work);
    }
}

fn check_progress(progress: Progress, enqueued: u64, wal: u64, table: u64, floor: u64) {
    assert_eq!(
        (
            progress.enqueued,
            progress.dropped,
            progress.wal_ordinal,
            progress.table_ordinal,
            progress.retired_segment
        ),
        (enqueued, 0, wal, table, floor),
        "unexpected capture progress: {progress:?}"
    );
    assert!(!progress.wal_failed && progress.maintenance_errors == 0, "{progress:?}");
}

fn capture_iteration<const FLUSH_TIMED: bool>() -> Duration {
    let (scratch, root) = fresh_root();
    let generation = Uuid::new_v4();
    initialize(&root, generation).unwrap();
    let (layer, control) = start(&root, generation, capture_config()).unwrap();
    let subscriber = tracing_subscriber::registry().with(layer);
    let (elapsed, flushed) = tracing::subscriber::with_default(subscriber, || {
        let clock = Instant::now();
        emit_groups(0, EMIT_ROWS / ROWS_PER_GROUP);
        let reply = if FLUSH_TIMED { Some(control.flush()) } else { None };
        (clock.elapsed(), reply)
    });
    let reply = flushed.unwrap_or_else(|| control.flush());
    assert_eq!(reply.unwrap(), EMIT_ROWS);
    check_progress(control.shutdown().unwrap(), EMIT_ROWS, EMIT_ROWS, 0, 0);
    checked_full_replay(&root, generation, EMIT_ROWS);
    scratch.close().unwrap();
    elapsed
}

fn append_iteration(slices: &[&[u8]; APPEND_ROWS]) -> Duration {
    let (scratch, root) = fresh_root();
    let feed = memwal::Feed::new(Uuid::new_v4(), Uuid::new_v4()).unwrap();
    memwal::initialize(&root, feed).unwrap();
    let mut writer = memwal::Writer::open(&root, feed).unwrap();
    let empty = writer.head().unwrap();
    assert_eq!((empty.entry_position(), empty.ordinal()), (0, 0));

    let clock = Instant::now();
    let reply = writer.append(slices);
    let elapsed = clock.elapsed();

    let head = reply.unwrap();
    let end = (1, APPEND_ROWS as u64);
    assert_eq!((head.entry_position(), head.ordinal()), end);
    drop(writer);
    let reader = memwal::Reader::open(&root, feed).unwrap();
    let head = reader
        .scan_single(|entry| {
            assert_eq!((entry.entry_position, entry.first_ordinal), (1, 1));
            assert!(entry.rows().eq(slices.iter().copied()), "append bytes or row order changed");
        })
        .unwrap();
    assert_eq!((head.entry_position(), head.ordinal()), end);
    drop(reader);
    scratch.close().unwrap();
    elapsed
}

fn replay_once(root: &Path, generation: Uuid, start: Start, tip: u64, count: u64) -> (Duration, Vec<Vec<Record>>) {
    // No more than one page per row; keep each page owned until after Done.
    let mut pages = Vec::with_capacity(count as usize);
    let mut rows = 0;
    let clock = Instant::now();
    let mut reader = Reader::open(root, generation, start, Mode::Once).unwrap();
    for _ in 0..POLL_BUDGET {
        match reader.poll().unwrap() {
            Step::Rows(page) => {
                assert!(!page.is_empty());
                rows += page.len() as u64;
                assert!(rows <= count, "replay returned more than {count} rows");
                pages.push(page);
            }
            Step::Progress => {}
            Step::Done(done) => {
                let elapsed = clock.elapsed();
                assert_eq!(done, tip);
                assert_eq!(rows, count);
                drop(reader);
                return (elapsed, pages);
            }
            Step::Contended => panic!("stopped replay contended"),
            Step::AtTip(at) => panic!("Once replay returned AtTip({at})"),
        }
    }
    panic!("replay exceeded the {POLL_BUDGET}-poll budget");
}

fn checked_full_replay(root: &Path, generation: Uuid, count: u64) -> Vec<Record> {
    let (_, pages) = replay_once(root, generation, Start::Beginning, count, count);
    let records: Vec<_> = pages.into_iter().flatten().collect();
    let capture_id = &records[0].row.capture_id;
    assert!(!Uuid::parse_str(capture_id).unwrap().is_nil());
    let mut previous_span = 0;
    let (groups, remainder) = records.as_chunks::<{ ROWS_PER_GROUP as usize }>();
    assert!(remainder.is_empty(), "capture ended with an incomplete group");
    for (job, group) in groups.iter().enumerate() {
        let job = job as u64;
        let span = group[0].row.span_id.expect("span open has an id");
        assert!(span > previous_span);
        previous_span = span;
        for (i, record) in group.iter().enumerate() {
            let ordinal = job * ROWS_PER_GROUP + i as u64 + 1;
            assert_eq!(record.token(), Token::new(generation, ordinal).unwrap());
            assert_eq!(record.segment, (ordinal - 1) / SEGMENT_ROWS + 1);
            let row = &record.row;
            assert_eq!(&row.capture_id, capture_id);
            assert!(row.captured_us > 0);
            assert_eq!((row.target.as_str(), row.level.as_str()), (TARGET, "INFO"));
            let expected = match i {
                0 => ("span_open", "work", Some(span), None, json!([["job", job]])),
                1 | 2 => ("event", "mark", None, Some(span), json!([["n", 2 * job + i as u64 - 1], ["message", MESSAGE]])),
                3 => ("span_close", "work", Some(span), None, json!([])),
                _ => unreachable!(),
            };
            assert_eq!(
                (
                    row.kind.as_str(),
                    row.name.as_str(),
                    row.span_id,
                    row.parent_id,
                    serde_json::from_str::<Value>(&row.fields_json).unwrap()
                ),
                expected,
                "unexpected trace at ordinal {ordinal}"
            );
        }
    }
    records
}

struct ReplayFixture {
    scratch: TempDir,
    root: PathBuf,
    generation: Uuid,
    reference: Vec<Record>,
    start: Start,
    archived: bool,
}

impl ReplayFixture {
    fn seed() -> Self {
        let (scratch, root) = fresh_root();
        let generation = Uuid::new_v4();
        initialize(&root, generation).unwrap();
        let (layer, control) = start(&root, generation, capture_config()).unwrap();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            for seq in 1..=SEGMENTS {
                let groups = SEGMENT_ROWS / ROWS_PER_GROUP;
                emit_groups((seq - 1) * groups, groups);
                assert_eq!(control.flush().unwrap(), seq * SEGMENT_ROWS);
            }
        });
        check_progress(control.shutdown().unwrap(), REPLAY_ROWS, REPLAY_ROWS, 0, 0);
        let reference = checked_full_replay(&root, generation, REPLAY_ROWS);
        let start = Start::After(reference[AFTER as usize - 1].token());
        Self {
            scratch,
            root,
            generation,
            reference,
            start,
            archived: false,
        }
    }

    fn retire(&mut self) {
        let mut cfg = capture_config();
        cfg.table_write_interval = Duration::from_millis(25);
        cfg.cleanup_interval = Duration::from_millis(25);
        cfg.wal_retention = Duration::ZERO;
        let (_, control) = start(&self.root, self.generation, cfg).unwrap();
        let deadline = Instant::now() + Duration::from_secs(40);
        loop {
            let progress = control.progress();
            assert!(!progress.wal_failed && progress.maintenance_errors == 0, "{progress:?}");
            if progress.retired_segment == SEGMENTS {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for retirement: {progress:?}");
            thread::sleep(Duration::from_millis(5));
        }
        check_progress(control.shutdown().unwrap(), 0, REPLAY_ROWS, REPLAY_ROWS, SEGMENTS);
        let root = Root::open(&self.root, self.generation).unwrap();
        for seq in 1..=SEGMENTS {
            assert_eq!(fs::symlink_metadata(root.segment_dir(seq)).unwrap_err().kind(), io::ErrorKind::NotFound);
        }
        self.archived = true;
    }

    fn resume(&self) -> Duration {
        let (elapsed, pages) = replay_once(&self.root, self.generation, self.start, REPLAY_ROWS, SUFFIX_ROWS);
        for (actual, expected) in pages.iter().flatten().zip(&self.reference[AFTER as usize..]) {
            assert_eq!(actual.token(), expected.token());
            assert_eq!(actual.segment, expected.segment);
            assert!(actual.row == expected.row, "replay changed the trace at ordinal {}", expected.ordinal());
        }
        elapsed
    }
}

fn sum_elapsed(iterations: u64, mut once: impl FnMut() -> Duration) -> Duration {
    (0..iterations).map(|_| once()).sum()
}

fn flat_group<'a>(c: &'a mut Criterion, name: &str, unit: Throughput) -> BenchmarkGroup<'a, WallTime> {
    let mut group = c.benchmark_group(name);
    group.sampling_mode(SamplingMode::Flat).throughput(unit);
    group
}

fn local_io(c: &mut Criterion) {
    let mut group = flat_group(c, "capture_v1", Throughput::Elements(EMIT_ROWS));
    group.bench_function("emit32", |b| b.iter_custom(|iters| sum_elapsed(iters, capture_iteration::<false>)));
    group.bench_function("emit32_flush", |b| b.iter_custom(|iters| sum_elapsed(iters, capture_iteration::<true>)));
    group.finish();

    let bytes: [[u8; PAYLOAD_BYTES]; APPEND_ROWS] = std::array::from_fn(|i| std::array::from_fn(|j| (i + j) as u8));
    let slices = std::array::from_fn(|i| bytes[i].as_slice());
    let mut group = flat_group(c, "memwal_v1", Throughput::Bytes((APPEND_ROWS * PAYLOAD_BYTES) as u64));
    group.bench_function("first_append_32x256", |b| {
        b.iter_custom(|iters| sum_elapsed(iters, || append_iteration(&slices)))
    });
    group.finish();

    let mut fixture = None;
    let mut group = flat_group(c, "replay_v1", Throughput::Elements(SUFFIX_ROWS));
    group.bench_function("wal_after65", |b| {
        let fixture = fixture.get_or_insert_with(ReplayFixture::seed);
        assert!(!fixture.archived, "WAL replay requires a fixture that has not retired");
        b.iter_custom(|iters| sum_elapsed(iters, || fixture.resume()));
    });
    group.bench_function("archive_after65", |b| {
        // This callback can also be selected without running the WAL arm.
        let fixture = fixture.get_or_insert_with(ReplayFixture::seed);
        if !fixture.archived {
            fixture.retire();
        }
        assert!(fixture.archived, "archive replay requires a fully retired fixture");
        b.iter_custom(|iters| sum_elapsed(iters, || fixture.resume()));
    });
    group.finish();
    if let Some(fixture) = fixture {
        fixture.scratch.close().unwrap();
    }
}

criterion_group! {
    name = benches;
    config = Criterion::default()
        .sample_size(10)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    targets = local_io
}
criterion_main!(benches);
