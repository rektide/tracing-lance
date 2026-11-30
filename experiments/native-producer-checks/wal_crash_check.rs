use std::{env, fs, io::Write, os::unix::fs::PermissionsExt, path::Path, thread, time::Duration};
use tracing_lance::{ArchiveCoverage, ArchiveOwner, ArchivePolicy, ArchiveView, CaptureId, Control, FieldValue, Observation, Occurrence, ProducerConfig, Source, TableLayout};
use tracing_subscriber::prelude::*;

// Same seven payload witnesses as the ea2f2ce7 Sol review (including exact float bits).
const FLOATS: [u64; 7] = [0x7ff8000000000037, 0xfff0000000000001, 1 << 63, 1, 0x7fefffffffffffff, 0x0010000000000000, 0x44b52d02c7e14af6];

fn emit(c: &Control, d: &tracing::Dispatch, float: f64) {
    for _ in 0..10_000 {
        let before = c.drop_counts();
        tracing::dispatcher::with_default(d, || tracing::info!(target: "sol_review", float));
        let after = c.drop_counts();
        if after == before {
            return;
        }
        let mut expected = before;
        expected.contended += 1;
        assert_eq!(after, expected);
        thread::yield_now();
    }
    panic!("could not admit fixture row");
}

fn put_new(path: &Path, text: &str) {
    fs::OpenOptions::new().create_new(true).write(true).open(path).unwrap().write_all(text.as_bytes()).unwrap();
}

fn produce(case: &Path) {
    let source = Source::create(case.join("events.lance"), TableLayout::default()).unwrap();
    put_new(&case.join("source-id"), &source.id().to_string());
    let mut config = ProducerConfig::for_target_root("sol_review");
    config.batch_delay = Duration::from_secs(5);
    let (layer, control) = source.start(config).unwrap();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    for bits in FLOATS {
        emit(&control, &dispatch, f64::from_bits(bits));
    }
    put_new(&case.join("arm"), &control.capture_id().to_string());
    assert_eq!(control.flush_wal().unwrap().through_seq, FLOATS.len() as u64);
    put_new(&case.join("flushed"), "yes");
    eprintln!("PRODUCT flush returned through_seq={}", FLOATS.len());
    control.shutdown().unwrap();
}

fn check_rows(mut rows: Vec<(Occurrence, Observation)>, run: CaptureId, expected: bool, channel: &str) {
    rows.sort_by_key(|(key, _)| *key);
    assert_eq!(rows.len(), if expected { FLOATS.len() } else { 0 });
    let mut keys = Vec::new();
    for (i, (key, row)) in rows.iter().enumerate() {
        assert_eq!(key.capture_id, run);
        assert_eq!(key.producer_seq.get(), i as u64 + 1);
        assert_eq!(row.target.as_deref(), Some("sol_review"));
        assert_eq!(row.fields.len(), 1);
        assert_eq!(row.fields[0].name, "float");
        let FieldValue::F64(value) = row.fields[0].value else { panic!("{row:?}") };
        assert_eq!(value.to_bits(), FLOATS[i]);
        keys.push(format!("{}:{}", key.capture_id, key.producer_seq));
    }
    eprintln!("{channel} keys=[{}]", keys.join(", "));
}

fn owner(case: &Path, phase: &str, published: bool) {
    let id = fs::read_to_string(case.join("source-id")).unwrap().parse().unwrap();
    let run = fs::read_to_string(case.join("arm")).unwrap().parse::<CaptureId>().unwrap();
    let source = Source::open(case.join("events.lance"), id).unwrap();
    let (stages, retirements) = match phase {
        "live" | "retire" | "idle" => (1, 1),
        "disabled" => (0, 0),
        "collect" => (1, 0),
        _ => panic!("unknown owner phase"),
    };
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let policy = ArchivePolicy {
        min_retention: Duration::ZERO,
        max_entries_per_step: 1,
        max_retirements_per_step: retirements,
        max_stage_visits_per_step: stages,
    };
    let hot = published && phase != "idle";
    rt.block_on(async {
        let report = source.discover_runs().await.unwrap();
        assert!(report.issues.is_empty(), "registration issues: {:?}", report.issues);
        assert_eq!(report.runs.as_slice(), &[run]);
        let tail = source.wal_tailer(run).await.unwrap();
        let entry = tail.read_entry(1).await.unwrap();
        assert_eq!(entry.is_some(), hot);
        assert!(tail.read_entry(2).await.unwrap().is_none());
        if let Some(entry) = entry {
            assert_eq!(entry.batches.len(), 1);
            check_rows(source.layout().decode(&entry.batches[0]).unwrap(), run, true, "hot");
        }
    });
    let mut owner = ArchiveOwner::open(&source, policy).unwrap();
    assert_eq!(owner.view().version(), if published && phase != "live" { 3 } else { 2 });
    eprintln!("OWNER {phase} exec pid={} initial_version={}", std::process::id(), owner.view().version());
    let mut totals = (0, 0, 0, 0);
    for _ in 0..4 {
        let p = owner.step().unwrap();
        eprintln!("OWNER {phase} {p:?}");
        assert!(p.shard_errors.is_empty(), "{p:?}");
        totals.0 += p.archived_entries;
        totals.1 += p.archived_rows;
        totals.2 += p.removed_stages;
        totals.3 += p.retired_entries;
    }
    let added = published && phase == "live";
    assert_eq!(totals, (usize::from(added), if added { FLOATS.len() as u64 } else { 0 }, usize::from(phase == "collect"), usize::from(published && phase == "retire")));
    drop(owner);
    rt.block_on(async {
        let view = ArchiveView::open(source.native()).await.unwrap();
        let coverage = ArchiveCoverage { through_seq: if published { FLOATS.len() as u64 } else { 0 }, through_entry: u64::from(published) };
        assert_eq!(view.version(), if published { 3 } else { 2 });
        assert_eq!(view.coverage(run), coverage);
        assert_eq!(view.runs().len(), usize::from(published));
        let mut receipts = view.receipts(run);
        if published {
            let (version, receipt) = receipts.next().unwrap();
            assert_eq!(version, 3);
            assert_eq!(receipt.source_id, id);
            assert_eq!(receipt.run, run);
            assert_eq!(receipt.previous, ArchiveCoverage::default());
            assert_eq!(receipt.through, coverage);
            assert_eq!(receipt.row_count, FLOATS.len() as u64);
            assert_eq!(receipt.positions.len(), 1);
            assert_eq!((receipt.positions[0].entry, receipt.positions[0].epoch, receipt.positions[0].row_count), (1, 1, FLOATS.len() as u64));
        }
        assert!(receipts.next().is_none());
        let rows = if view.runs().len() == 0 {
            assert_eq!(view.dataset().count_rows(None).await.unwrap(), 0);
            Vec::new()
        } else {
            source.layout().decode(&view.dataset().scan().try_into_batch().await.unwrap()).unwrap()
        };
        check_rows(rows, run, published, "cold");
        let tail = source.wal_tailer(run).await.unwrap();
        assert_eq!(tail.read_entry(1).await.unwrap().is_some(), hot && phase != "retire");
        assert!(tail.read_entry(2).await.unwrap().is_none());
    });
}

fn main() {
    assert_eq!(env::var("TRACING_LANCE_WAL_CRASH_CHECK").as_deref(), Ok("1"), "fixture is opt-in");
    let args: Vec<_> = env::args().skip(1).collect();
    assert!(args.len() == 2 || args.len() == 3);
    let case = Path::new(&args[1]);
    assert_eq!(case.canonicalize().unwrap(), case);
    assert_eq!(fs::symlink_metadata(case).unwrap().permissions().mode() & 0o777, 0o700);
    match args[0].as_str() {
        "produce" if args.len() == 2 => {
            assert_eq!(env::var_os("TL_WAL_CUT_CASE").as_deref(), Some(case.as_os_str()));
            assert!(fs::read_dir(case).unwrap().all(|item| item.unwrap().file_name() == "producer.log"));
            produce(case);
        }
        "live" | "disabled" | "collect" | "retire" | "idle" if args.len() == 3 => {
            let published = match args[2].as_str() { "published" => true, "unpublished" => false, _ => panic!("bad publication mode") };
            owner(case, &args[0], published);
        }
        _ => panic!("invalid fixture invocation"),
    }
}
