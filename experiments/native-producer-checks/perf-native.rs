use std::{
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    str::FromStr,
    thread,
    time::{Duration, Instant},
};
use tracing_lance::{ArchiveOwner, ArchivePolicy, ArchiveView, CaptureId, Control, ProducerConfig, Source, TableLayout};
use tracing_subscriber::prelude::*;

include!("perf_native_api.inc");

fn emit(control: &Control, dispatch: &tracing::Dispatch, ordinal: u64) {
    loop {
        let prior = control.drop_counts();
        tracing::dispatcher::with_default(dispatch, || tracing::info!(target: "perf_native", ordinal));
        let now = control.drop_counts();
        if prior == now {
            return;
        }
        assert_eq!(now.contended, prior.contended + 1);
        thread::yield_now();
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
}

fn check(view: &ArchiveView, run: CaptureId, entries: u64) {
    assert_eq!(view.version(), 2 + entries);
    assert_eq!(view.coverage(run).through_entry, entries);
    assert_eq!(view.coverage(run).through_seq, entries);
}

// Count published manifests by logical size, not allocated filesystem blocks.
fn manifests(path: &Path, entries: u64) -> u64 {
    let mut count = 0;
    let mut bytes = 0;
    for entry in fs::read_dir(path.join("_versions")).unwrap() {
        let entry = entry.unwrap();
        if entry.path().extension().is_some_and(|ext| ext == "manifest") {
            let metadata = entry.metadata().unwrap();
            assert!(metadata.is_file());
            count += 1;
            bytes += metadata.len();
        }
    }
    assert_eq!(count, 2 + entries);
    bytes
}

struct Samples(Vec<u128>);

impl Samples {
    fn print(mut self, entries: u64, metric: &str) {
        self.0.sort_unstable();
        let n = self.0.len();
        let p50 = self.0[(n - 1) / 2];
        let p95 = self.0[(n * 95).div_ceil(100) - 1];
        let max = self.0[n - 1];
        let mean = self.0.iter().sum::<u128>() / n as u128;
        println!("{entries},{},{metric},{n},{p50},{p95},{max},{mean}", entries + 2);
    }
}

fn sample(n: usize, mut action: impl FnMut()) -> Samples {
    Samples(
        (0..n)
            .map(|_| {
                let start = Instant::now();
                action();
                start.elapsed().as_nanos()
            })
            .collect(),
    )
}

fn fresh(path: &Path, identity: &str, run: CaptureId, entries: u64) {
    let start = Instant::now();
    let source = Source::open(path, identity.parse().unwrap()).unwrap();
    let binding = start.elapsed();
    let rt = runtime();
    let start = Instant::now();
    let view = rt.block_on(ArchiveView::open(source.native())).unwrap();
    let strict = start.elapsed();
    check(&view, run, entries);
    assert_eq!(view.receipts(run).len() as u64, entries);
    Samples(vec![binding.as_nanos()]).print(entries, "fresh_source_bind");
    Samples(vec![strict.as_nanos()]).print(entries, "fresh_strict_open");
}

// Optional syscall witness on a completed fixture. Never use traced calls
// as the latency comparison; the timestamps are to separate I/O phases.
fn observe(path: &Path, identity: &str, run: CaptureId, entries: u64, period_ms: u64, n: usize) {
    let source = Source::open(path, identity.parse().unwrap()).unwrap();
    let mut owner = ArchiveOwner::open(source.native(), policy()).unwrap();
    check(owner.view(), run, entries);
    for i in 0..n {
        eprintln!("PERF_OBSERVE quiet-step {i}");
        let progress = owner.step().unwrap();
        assert!(
            progress.shard_errors.is_empty() && progress.archived_entries == 0 && progress.retired_entries == 0,
            "{progress:?}"
        );
        thread::sleep(Duration::from_millis(period_ms));
    }
    eprintln!("PERF_OBSERVE done");
}

fn grow(path: &Path, tiers: Vec<u64>, samples: usize) {
    assert!(samples > 0 && tiers[0] > 0 && tiers.windows(2).all(|pair| pair[0] < pair[1]));
    let source = Source::create(path, TableLayout::default()).unwrap();
    let mut config = ProducerConfig::for_target_root("perf_native");
    config.markers = false;
    config.batch_delay = Duration::from_secs(5);
    let (layer, control) = source.start(config).unwrap();
    let run = control.capture_id();
    eprintln!("fixture: source={} run={run}", source.id());
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    let mut owner = ArchiveOwner::open(source.native(), policy()).unwrap();
    let rt = runtime();
    let mut prior = 0;
    println!("entries,version,metric,n,p50_ns,p95_ns,max_ns,mean_ns");
    for target in tiers {
        let stale = owner.view().clone();
        let mut active = Vec::new();
        let mut retries = 0;
        for next in prior + 1..=target {
            let start = Instant::now();
            emit(&control, &dispatch, next);
            assert_eq!(control.flush_wal().unwrap().through_seq, next);
            loop {
                let step = owner.step().unwrap();
                assert!(step.shard_errors.is_empty() && step.retired_entries == 0, "{step:?}");
                if step.archived_entries != 0 {
                    assert_eq!(step.archived_entries, 1);
                    assert_eq!(step.archived_rows, 1);
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(60), "owner did not archive entry {next}");
                retries += 1;
                thread::sleep(Duration::from_millis(2));
            }
            active.push(start.elapsed().as_nanos());
        }
        prior = target;
        check(owner.view(), run, target);
        Samples(active).print(target, "active_entry");
        let bytes = manifests(source.path(), target);
        // All non-timing records keep the same column count, unit in metric.
        println!("{target},{},manifest_bytes,0,,,,{bytes}", target + 2);
        println!("{target},{},owner_retries,0,,,,{retries}", target + 2);

        // Prime one no-work visit so the burst represents an already quiet
        // owner rather than its transition out of the final successful append.
        let idle = |owner: &mut ArchiveOwner| {
            let progress = owner.step().unwrap();
            assert!(
                progress.shard_errors.is_empty() && progress.archived_entries == 0 && progress.retired_entries == 0,
                "{progress:?}"
            );
            assert_eq!(progress.version, target + 2);
        };
        idle(&mut owner);
        sample(samples, || idle(&mut owner)).print(target, "quiet_owner");
        let pinned = owner.view().clone();
        sample(samples, || check(&rt.block_on(pinned.refresh()).unwrap(), run, target)).print(target, "authoritative_refresh");
        probes(&pinned, &stale, &source, run, samples);
        let child = Command::new(env::current_exe().unwrap())
            .arg("--fresh")
            .arg(source.path())
            .arg(source.id().to_string())
            .arg(run.to_string())
            .arg(target.to_string())
            .status()
            .unwrap();
        assert!(child.success(), "fresh subprocess: {child}");
    }
    assert_eq!(control.shutdown().unwrap().through_seq, prior);
}

fn parse<T: FromStr>(s: &str) -> T {
    s.parse().unwrap_or_else(|_| panic!("invalid argument {s:?}"))
}

fn main() {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [mode, path, source, run, entries] if mode == "--fresh" => {
            fresh(Path::new(path), source, parse(run), parse(entries));
        }
        [mode, path, source, run, entries, period, samples] if mode == "--observe" => {
            observe(Path::new(path), source, parse(run), parse(entries), parse(period), parse(samples));
        }
        [path, tiers, samples] => grow(&PathBuf::from(path), tiers.split(',').map(parse).collect(), parse(samples)),
        _ => panic!("expected path, increasing comma-separated tier sizes, and positive number of samples"),
    }
}
