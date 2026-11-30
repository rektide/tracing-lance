use std::{
    collections::BTreeMap,
    env, fs,
    num::NonZeroU64,
    path::Path,
    process::Command,
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};
use tracing_lance_native::{ArchiveOwner, ArchivePolicy, ArchiveView, ExtentSample, FieldItem, FieldValue, Observation, Source, TableLayout};
use tracing_lance_reader::{Bookmark, CaptureId, Mode, Reader, ReaderMetrics, Record, SourceId, Step};

const PAGE: usize = 64;
const LARGE: u64 = 4096;
const HOT_PAGES: u64 = 256;
const QUIET_TICKS: usize = 40;
const FNV_OFFSET: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

fn nz(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

fn measured<T>(scenario: &str, phase: &str, index: usize, f: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = f();
    timing(scenario, phase, index, start.elapsed());
    result
}

fn timing(scenario: &str, phase: &str, index: usize, elapsed: Duration) {
    println!("timing,{scenario},{phase},{index},{}", elapsed.as_nanos());
}

fn metrics(scenario: &str, phase: &str, m: ReaderMetrics) {
    println!(
        "metrics,{scenario},{phase},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
        m.registration_checks,
        m.discoveries,
        m.inventories,
        m.extent_samples,
        m.hot_attempts,
        m.hot_entries,
        m.cold_reads,
        m.archive_body_reads,
        m.strict_opens,
        m.archive_refreshes,
        m.full_checks,
        m.visits,
        m.pages,
        m.max_entry_buffers,
        m.max_offered_capacity
    );
}

fn row(seq: u64) -> Observation {
    Observation {
        captured_us: 7 - seq % 3,
        kind: "cost-witness".into(),
        target: Some("native-tail\nfixture".into()),
        fields: vec![FieldItem {
            name: "witness".into(),
            slot: "u64".into(),
            value: FieldValue::U64(seq ^ 0x5a),
        }],
        ..Observation::default()
    }
}

// Use the same direct, awaited WalAppender and encoder as the capture worker.
// One append is exactly one physical slot, without producer batch timing or
// queue overhead in the experiment. Keep the reservation across the fixture.
fn claim(rt: &Runtime, source: &Source) -> (CaptureId, fs::File, impl FnMut(&Runtime, u64) + use<>) {
    let mut guard = None;
    let (run, writer) = rt.block_on(source.claim_writer(&mut guard, None)).unwrap();
    let source = source.clone();
    let mut physical = 0;
    let mut end = 0;
    (run, guard.unwrap(), move |rt, n| {
        let observations: Vec<_> = ((end + 1)..=(end + n)).map(row).collect();
        let batch = source.layout().encode(source.schema().clone(), run, nz(end + 1), &observations).unwrap();
        let reply = rt.block_on(writer.append(vec![batch])).unwrap();
        physical += 1;
        end += n;
        assert_eq!(reply.entry_position, physical);
    })
}

fn archive_policy(retain: bool) -> ArchivePolicy {
    ArchivePolicy {
        max_entries_per_step: 1,
        max_retirements_per_step: 1,
        min_retention: if retain { Duration::from_secs(24 * 3600) } else { Duration::ZERO },
        max_stage_visits_per_step: 0,
    }
}

fn archive_one(owner: &mut ArchiveOwner, expected_rows: u64) {
    let before = Instant::now();
    loop {
        let p = owner.step().unwrap();
        assert!(p.shard_errors.is_empty() && p.retired_entries == 0, "{p:?}");
        if p.archived_entries != 0 {
            assert_eq!(p.archived_entries, 1);
            assert_eq!(p.archived_rows, expected_rows);
            return;
        }
        assert!(before.elapsed() < Duration::from_secs(30), "archive no progress: {p:?}");
        thread::sleep(Duration::from_millis(2));
    }
}

fn expect_hot(rt: &Runtime, source: &Source, run: CaptureId, expected: u64) {
    match rt.block_on(source.sample_hot_extent(run)).unwrap() {
        ExtentSample::Registered { max_entry } => assert_eq!(max_entry, expected),
        _ => panic!("fixture lost registration: {run}"),
    }
}

#[derive(Clone, Copy)]
struct RunDigest {
    last: u64,
    count: u64,
    digest: u64,
}

struct Delivery {
    source: SourceId,
    runs: BTreeMap<CaptureId, RunDigest>,
}

impl Delivery {
    fn new(source: SourceId, starts: impl IntoIterator<Item = (CaptureId, u64)>) -> Self {
        Self {
            source,
            runs: starts
                .into_iter()
                .map(|(run, last)| {
                    (
                        run,
                        RunDigest {
                            last,
                            count: 0,
                            digest: FNV_OFFSET,
                        },
                    )
                })
                .collect(),
        }
    }

    fn page(&mut self, page: &Vec<Record>) -> CaptureId {
        assert!(!page.is_empty() && page.len() <= PAGE);
        assert_eq!(page.capacity(), page.len(), "offer retains entry capacity");
        let run = page[0].advance.occurrence.capture_id;
        let d = self.runs.get_mut(&run).expect("unexpected run");
        for record in page {
            d.last += 1;
            d.count += 1;
            check_row(self.source, run, d.last, record);
            let row = &record.row;
            let FieldValue::U64(field) = &row.fields[0].value else { unreachable!() };
            // Fixed-width little-endian integers and NUL-delimited strings.
            // Fold per run, then fold UUID-ordered run digests below. Full
            // fixture content (including nulls) is independently checked above.
            for byte in d
                .last
                .to_le_bytes()
                .into_iter()
                .chain(row.captured_us.to_le_bytes())
                .chain(row.kind.bytes())
                .chain([0])
                .chain(row.target.as_deref().unwrap().bytes())
                .chain([0])
                .chain(row.fields[0].name.bytes())
                .chain([0])
                .chain(row.fields[0].slot.bytes())
                .chain([0])
                .chain(field.to_le_bytes())
            {
                d.digest = (d.digest ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
            }
        }
        run
    }

    fn report(&self, scenario: &str, phase: &str) {
        let mut digest = FNV_OFFSET;
        let mut count = 0;
        for (run, d) in &self.runs {
            println!("run,{scenario},{phase},{run},{},{},{:016x}", d.last, d.count, d.digest);
            count += d.count;
            for byte in run.to_string().bytes().chain(d.digest.to_le_bytes()) {
                digest = (digest ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
            }
        }
        println!("delivery,{scenario},{phase},{count},{digest:016x}");
    }
}

fn check_row(source: SourceId, run: CaptureId, seq: u64, record: &Record) {
    assert_eq!(record.advance.source_id, source);
    assert_eq!(record.advance.occurrence.capture_id, run);
    assert_eq!(record.advance.occurrence.producer_seq.get(), seq);
    let row = &record.row;
    assert_eq!(row.captured_us, 7 - seq % 3);
    assert_eq!(row.kind, "cost-witness");
    assert_eq!(row.target.as_deref(), Some("native-tail\nfixture"));
    assert!(row.level.is_none() && row.name.is_none() && row.module_path.is_none() && row.file.is_none() && row.line.is_none());
    assert!(row.span_id.is_none() && row.parent_id.is_none() && row.related.is_none() && row.thread_id.is_none());
    assert_eq!(row.fields.len(), 1);
    let field = &row.fields[0];
    assert_eq!((&*field.name, &*field.slot), ("witness", "u64"));
    assert!(matches!(field.value, FieldValue::U64(v) if v == seq ^ 0x5a));
}

fn check_archive(pin: &ArchiveView, run: CaptureId, entries: u64, rows: u64) {
    assert_eq!(pin.version(), entries + 2);
    assert_eq!(pin.coverage(run).through_entry, entries);
    assert_eq!(pin.coverage(run).through_seq, rows);
    assert_eq!(pin.receipts(run).len() as u64, entries);
}

fn finite(path: &Path, id: SourceId, run: CaptureId, entries: u64, after: u64) {
    let scenario = format!("history-{entries}");
    let phase = if after == 0 { "whole" } else { "after-last" };
    let book = if after == 0 {
        Bookmark::empty(id)
    } else {
        format!("tlb1:{id}:{run}={after}").parse().unwrap()
    };
    let mut reader = measured(&scenario, &format!("{phase}-reader-open"), 0, || {
        Reader::open(path, id, &book, Mode::Once).unwrap()
    });
    let opening = reader.metrics();
    metrics(&scenario, &format!("{phase}-open"), opening);
    timing(&scenario, &format!("{phase}-bind"), 0, opening.bind_time);
    timing(&scenario, &format!("{phase}-strict-open"), 0, opening.strict_open_time);
    timing(&scenario, &format!("{phase}-cut"), 0, opening.cut_time);
    assert_eq!((opening.hot_entries, opening.archive_body_reads), (entries, entries));
    let mut delivery = Delivery::new(id, [(run, after)]);
    let start = Instant::now();
    let mut done = false;
    for i in 0..entries + 8 {
        match measured(&scenario, &format!("{phase}-step"), i as usize, || reader.step().unwrap()) {
            Step::Rows(page) => {
                assert_eq!(page.len(), 1);
                delivery.page(&page);
            }
            Step::Progress => (),
            Step::Done => {
                done = true;
                break;
            }
            _ => panic!("Once did not drain a healthy fixture"),
        }
    }
    timing(&scenario, &format!("{phase}-drain-wall"), 0, start.elapsed());
    let d = delivery.runs[&run];
    let m = reader.metrics();
    assert!(done);
    assert_eq!((d.last, d.count), (entries, entries - after));
    assert_eq!(
        (m.hot_entries - opening.hot_entries, m.cold_reads, m.pages),
        (0, entries - after, entries - after)
    );
    assert_eq!(m.archive_body_reads - opening.archive_body_reads, entries - after);
    metrics(&scenario, phase, m);
    delivery.report(&scenario, phase);
}

fn storage_baseline(path: &Path, id: SourceId, run: CaptureId, entries: u64) {
    let rt = runtime();
    let scenario = format!("history-{entries}");
    let source = measured(&scenario, "source-bind", 0, || rt.block_on(Source::open_async(path, id)).unwrap());
    let pin = measured(&scenario, "strict-open", 0, || rt.block_on(ArchiveView::open(&source)).unwrap());
    check_archive(&pin, run, entries, entries);
    let strict = source.read_metrics();
    assert_eq!((strict.strict_opens, strict.archive_body_reads), (1, entries));
    let names = measured(&scenario, "discover", 0, || rt.block_on(source.discover_runs()).unwrap());
    assert_eq!(names.runs, vec![run]);
    assert!(names.issues.is_empty() && names.incomplete.is_empty());
    measured(&scenario, "cut-sample", 0, || expect_hot(&rt, &source, run, entries));
    let pin = measured(&scenario, "cut-closing-refresh", 0, || rt.block_on(pin.refresh()).unwrap());
    check_archive(&pin, run, entries, entries);
    for n in 0..QUIET_TICKS {
        let unchanged = measured(&scenario, "unchanged-refresh", n, || rt.block_on(pin.refresh()).unwrap());
        check_archive(&unchanged, run, entries, entries);
    }
    let final_counts = source.read_metrics();
    assert_eq!(
        final_counts.archive_body_reads, strict.archive_body_reads,
        "unchanged authority reopened historical bodies"
    );
    assert_eq!(
        (final_counts.discoveries, final_counts.extent_samples, final_counts.archive_refreshes),
        (1, 1, QUIET_TICKS as u64 + 1)
    );
    println!(
        "storage,{scenario},{},{},{},{},{},{},{},{}",
        final_counts.strict_opens,
        final_counts.discoveries,
        final_counts.extent_samples,
        final_counts.registration_checks,
        final_counts.inventories,
        final_counts.archive_refreshes,
        strict.archive_body_reads,
        final_counts.archive_body_reads - strict.archive_body_reads
    );
}

fn history(path: &Path, tiers: &[u64]) {
    assert!(!tiers.is_empty() && tiers[0] > 0 && tiers.windows(2).all(|w| w[0] < w[1]));
    let source = Source::create(path, TableLayout::default()).unwrap();
    let rt = runtime();
    let (run, guard, mut append) = claim(&rt, &source);
    let mut owner = ArchiveOwner::open(&source, archive_policy(true)).unwrap();
    let mut before = 0;
    println!("fixture,history,{},{}", source.id(), run);
    for &entries in tiers {
        let scenario = format!("history-{entries}");
        for index in before..entries {
            measured(&scenario, "append-and-archive", index as usize, || {
                append(&rt, 1);
                archive_one(&mut owner, 1);
            });
        }
        before = entries;
        check_archive(owner.view(), run, entries, entries);
        let mut manifests = 0;
        let mut bytes = 0;
        for f in fs::read_dir(path.join("_versions")).unwrap() {
            let f = f.unwrap();
            if f.path().extension().is_some_and(|x| x == "manifest") {
                manifests += 1;
                bytes += f.metadata().unwrap().len();
            }
        }
        assert_eq!(manifests, entries + 2);
        println!("manifests,{scenario},{manifests},{bytes}");
        for child in ["storage", "whole", "after-last"] {
            let status = Command::new(env::current_exe().unwrap())
                .arg(child)
                .arg(path)
                .arg(source.id().to_string())
                .arg(run.to_string())
                .arg(entries.to_string())
                .status()
                .unwrap();
            assert!(status.success(), "{scenario}/{child}: {status}");
        }
    }
    drop(append);
    drop(rt);
    drop(guard);
}

fn follow(path: &Path, runs: u64) {
    assert!([1, 64].contains(&runs));
    let scenario = format!("follow-{runs}");
    let source = Source::create(path, TableLayout::default()).unwrap();
    let rt = runtime();
    let (a, guard_a, mut append_a) = claim(&rt, &source);
    let mut siblings: Vec<_> = (1..runs).map(|_| claim(&rt, &source)).collect();
    let b = siblings.first().map_or(a, |triple| triple.0);
    println!("fixture,{scenario},{},{a},{b}", source.id());
    append_a(&rt, 1);
    let mut owner = ArchiveOwner::open(&source, archive_policy(true)).unwrap();
    archive_one(&mut owner, 1);
    check_archive(owner.view(), a, 1, 1);
    drop(owner);
    let book = format!("tlb1:{}:{a}=1", source.id()).parse().unwrap();
    let mut reader = measured(&scenario, "reader-open", 0, || Reader::open(path, source.id(), &book, Mode::Follow).unwrap());
    let wait = Duration::from_millis(50);
    // Start with a completed empty sweep; open and the transition out of the
    // opening cut are not counted as paced idle work.
    let idle_sweep = |r: &mut Reader| -> u64 {
        for steps in 1..=2 * runs + 8 {
            match r.step().unwrap() {
                Step::Idle(delay) => {
                    assert!(delay <= wait);
                    return steps;
                }
                Step::Progress => (),
                _ => panic!("quiet follow was not quiet"),
            }
        }
        panic!("quiet sweep never returned Idle: runs={runs}");
    };
    idle_sweep(&mut reader);
    let quiet_start = reader.metrics();
    let mut prev = quiet_start;
    metrics(&scenario, "quiet-before", prev);
    for tick in 0..QUIET_TICKS {
        thread::sleep(wait);
        let steps = measured(&scenario, "quiet-tick", tick, || idle_sweep(&mut reader));
        let now = reader.metrics();
        println!(
            "quiet-tick,{scenario},{tick},{steps},{},{}",
            now.visits - prev.visits,
            now.full_checks - prev.full_checks
        );
        prev = now;
    }
    let quiet_end = reader.metrics();
    metrics(&scenario, "quiet-after", quiet_end);
    assert!(quiet_end.full_checks - quiet_start.full_checks >= 2, "expected two paced authoritative rounds");
    assert!(quiet_end.discoveries - quiet_start.discoveries >= quiet_end.full_checks - quiet_start.full_checks);
    assert!(quiet_end.archive_refreshes - quiet_start.archive_refreshes >= quiet_end.full_checks - quiet_start.full_checks);
    assert_eq!(quiet_start.archive_body_reads, 1, "missing strict audit positive control");
    assert_eq!(
        (quiet_end.hot_entries, quiet_end.archive_body_reads, quiet_end.cold_reads, quiet_end.pages),
        (1, 1, 0, 0)
    );
    {
        for _ in 0..HOT_PAGES {
            append_a(&rt, 1);
        }
        expect_hot(&rt, &source, a, HOT_PAGES + 1);
        let before = reader.metrics();
        metrics(&scenario, "flood-before", before);
        let mut delivery = Delivery::new(source.id(), [(a, 1)].into_iter().chain(siblings.iter().map(|triple| (triple.0, 0))));
        let mut hot = 0;
        let mut quiet_at = None;
        let mut due = None;
        let mut last_a_visit = None;
        let mut max_a_gap = 0;
        let mut last_a_step = None;
        let mut max_a_steps = 0;
        let mut append_b = None;
        let mut step_calls = 0_u64;
        for step in 0..=(HOT_PAGES + 64) * (runs + 8) {
            // This is a paced, pre-published backlog, not latency under a
            // saturated driver. Backlog lasts >2s even on fast hosts. Sleep is
            // only after a hot page, outside timed step calls (not per run).
            if append_b.is_none() && hot == if runs == 1 { HOT_PAGES } else { 32 } {
                let append_start = Instant::now();
                if let Some((_, _, append)) = siblings.first_mut() {
                    append(&rt, 1);
                } else {
                    append_a(&rt, 1);
                }
                timing(&scenario, "quiet-append", 0, append_start.elapsed());
                append_b = Some((Instant::now(), reader.metrics()));
            }
            step_calls += 1;
            let result = measured(&scenario, "flood-step", step as usize, || reader.step().unwrap());
            let now = reader.metrics();
            if let Some((_, at)) = append_b
                && due.is_none()
                && now.full_checks > at.full_checks
            {
                due = Some((now.visits, step_calls));
            }
            match result {
                Step::Rows(page) => {
                    assert_eq!(page.len(), 1);
                    let run = delivery.page(&page);
                    if run == a && hot < HOT_PAGES {
                        hot += 1;
                        if let Some(prev) = last_a_visit {
                            max_a_gap = max_a_gap.max(now.visits - prev);
                        }
                        last_a_visit = Some(now.visits);
                        if let Some(prev) = last_a_step {
                            max_a_steps = max_a_steps.max(step_calls - prev);
                        }
                        last_a_step = Some(step_calls);
                        thread::sleep(Duration::from_millis(10));
                    } else {
                        assert_eq!(run, b);
                        let (start, at) = append_b.expect("offered before append");
                        assert!(quiet_at.replace((hot, now.visits - at.visits)).is_none());
                        timing(&scenario, "quiet-visible", 0, start.elapsed());
                        if let Some((due_visit, due_step)) = due {
                            assert!(
                                now.visits - due_visit <= runs && step_calls - due_step <= runs,
                                "quiet run missed its forced turn"
                            );
                        }
                    }
                }
                Step::Progress => (),
                Step::Idle(delay) => {
                    assert!(hot == 0 || hot == HOT_PAGES, "Idle with a known hot backlog: {hot}");
                    assert!(delay <= wait);
                    thread::sleep(delay);
                }
                _ => panic!("live follow failed"),
            }
            if hot == HOT_PAGES && quiet_at.is_some() {
                break;
            }
        }
        let after = reader.metrics();
        metrics(&scenario, "flood-after", after);
        assert_eq!(hot, HOT_PAGES);
        let (hot_at_b, b_visits) = quiet_at.expect("quiet append starved");
        assert!((runs == 1 && hot_at_b == HOT_PAGES) || (runs == 64 && (32..HOT_PAGES).contains(&hot_at_b)));
        assert!(max_a_gap <= runs, "hot run missed a turn: {max_a_gap} visits");
        assert!(max_a_steps <= runs, "hot run missed a queue turn: {max_a_steps} calls");
        assert!(after.full_checks - before.full_checks >= 2, "forced refresh starved during flood");
        assert!(after.discoveries - before.discoveries >= after.full_checks - before.full_checks);
        assert!(after.archive_refreshes - before.archive_refreshes >= after.full_checks - before.full_checks);
        assert_eq!(
            (after.hot_entries - before.hot_entries, after.cold_reads - before.cold_reads),
            (HOT_PAGES + 1, 0)
        );
        assert_eq!(after.archive_body_reads, before.archive_body_reads);
        println!("turns,{scenario},{step_calls},{max_a_gap},{max_a_steps},{hot_at_b},{b_visits}");
        delivery.report(&scenario, "flood");
    }
    drop(reader);
    drop(append_a);
    drop(rt);
    drop((siblings, guard_a));
}

fn split(path: &Path, runs: u64) {
    let scenario = format!("split-{runs}");
    let source = Source::create(path, TableLayout::default()).unwrap();
    let rt = runtime();
    let mut guards = Vec::new();
    let mut ids = Vec::new();
    for _ in 0..runs {
        let (run, guard, mut append) = claim(&rt, &source);
        append(&rt, LARGE);
        expect_hot(&rt, &source, run, 1);
        guards.push(guard);
        ids.push(run);
    }
    let id = source.id();
    let mut reader = measured(&scenario, "reader-open", 0, || {
        Reader::open(path, id, &Bookmark::empty(id), Mode::Once).unwrap()
    });
    let before = reader.metrics();
    metrics(&scenario, "open", before);
    assert_eq!(before.max_entry_buffers, 0, "open decoded a hot suffix");
    let mut delivery = Delivery::new(id, ids.iter().map(|&run| (run, 0)));
    let mut held = BTreeMap::new();
    let pages = runs * LARGE / PAGE as u64;
    let mut done = false;
    let mut last = BTreeMap::new();
    let mut max_gap = 0;
    let mut peak_live_pages = 0;
    let wall = Instant::now();
    for n in 0..=(pages + 2 * runs + 8) {
        match measured(&scenario, "step", n as usize, || reader.step().unwrap()) {
            Step::Rows(page) => {
                assert_eq!(page.len(), PAGE);
                peak_live_pages = peak_live_pages.max(held.len() + 1);
                let run = delivery.page(&page);
                let visits = reader.metrics().visits;
                if let Some(prev) = last.insert(run, visits) {
                    max_gap = max_gap.max(visits - prev);
                } else {
                    held.insert(run, page);
                }
            }
            Step::Progress => (),
            Step::Done => {
                done = true;
                break;
            }
            _ => panic!("split fixture did not drain"),
        }
    }
    timing(&scenario, "drain-wall", 0, wall.elapsed());
    let m = reader.metrics();
    metrics(&scenario, "done", m);
    assert!(done && max_gap <= runs);
    assert_eq!((m.hot_entries, m.cold_reads, m.pages), (pages, 0, pages));
    assert_eq!((m.max_entry_buffers, m.max_offered_capacity), (1, PAGE as u64));
    assert_eq!(peak_live_pages, runs as usize + 1);
    assert!(delivery.runs.values().all(|r| r.last == LARGE && r.count == LARGE));
    drop(reader);
    for (run, page) in &held {
        assert_eq!(page.capacity(), PAGE);
        for (i, record) in page.iter().enumerate() {
            check_row(id, *run, i as u64 + 1, record);
        }
    }
    println!(
        "ownership,{scenario},{},{},{peak_live_pages},{max_gap}",
        held.len(),
        held.values().map(Vec::capacity).sum::<usize>()
    );
    delivery.report(&scenario, "whole");
    drop(rt);
    drop(guards);
}

fn cli_bytes(path: &Path, cli: &Path, outputs: &Path) {
    let source = Source::create(path, TableLayout::default()).unwrap();
    let id = source.id();
    let rt = runtime();
    let (a, a_guard, mut aa) = claim(&rt, &source);
    let (b, b_guard, mut bb) = claim(&rt, &source);
    aa(&rt, 128);
    bb(&rt, 2);
    expect_hot(&rt, &source, a, 1);
    expect_hot(&rt, &source, b, 1);
    drop((aa, bb));
    drop(rt);
    drop((a_guard, b_guard));
    println!("fixture,frames,{id},{a},{b}");
    let cli_once = |tier: &str| {
        let stdout = fs::File::create(outputs.join(format!("{tier}.jsonl"))).unwrap();
        let stderr = fs::File::create(outputs.join(format!("{tier}.stderr"))).unwrap();
        let status = Command::new(cli)
            .arg("tail")
            .arg("--dataset")
            .arg(path)
            .arg("--source-id")
            .arg(id.to_string())
            .arg("--once")
            .stdout(stdout)
            .stderr(stderr)
            .status()
            .unwrap();
        assert!(status.success(), "CLI {tier} {status}");
        assert_eq!(fs::metadata(outputs.join(format!("{tier}.stderr"))).unwrap().len(), 0);
    };
    let mut reader = Reader::open(path, id, &Bookmark::empty(id), Mode::Once).unwrap();
    let mut pages = BTreeMap::new();
    for _ in 0..10 {
        if let Step::Rows(page) = reader.step().unwrap() {
            pages.entry(page[0].advance.occurrence.capture_id).or_insert(page);
            if pages.len() == 2 {
                break;
            }
        }
    }
    assert_eq!(pages.len(), 2);
    cli_once("hot");
    let mut owner = ArchiveOwner::open(&source, archive_policy(false)).unwrap();
    let start = Instant::now();
    let mut archived = 0;
    let mut retired = 0;
    while archived != 2 || retired != 2 {
        let p = owner.step().unwrap();
        assert!(p.shard_errors.is_empty(), "{p:?}");
        archived += p.archived_entries;
        retired += p.retired_entries;
        assert!(archived <= 2 && retired <= 2 && start.elapsed() < Duration::from_secs(30), "{p:?}");
        thread::sleep(Duration::from_millis(2));
    }
    let rt = runtime();
    for (run, through) in [(a, 128), (b, 2)] {
        expect_hot(&rt, &source, run, 0);
        assert_eq!(owner.view().coverage(run).through_seq, through);
        assert_eq!(owner.view().coverage(run).through_entry, 1);
    }
    drop(reader);
    for (&run, page) in &pages {
        assert_eq!(page.len(), if run == a { 64 } else { 2 });
        for (i, record) in page.iter().enumerate() {
            check_row(id, run, i as u64 + 1, record);
        }
    }
    drop(owner);
    cli_once("cold");
    println!("ownership,frames,{},{},2,0", pages.len(), pages.values().map(Vec::capacity).sum::<usize>());
}

pub fn run() {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [mode, path, tiers] if mode == "history" => history(Path::new(path), &tiers.split(',').map(|n| n.parse().unwrap()).collect::<Vec<_>>()),
        [mode, path, id, r, n] if ["storage", "whole", "after-last"].contains(&mode.as_str()) => {
            let n = n.parse().unwrap();
            let (path, id, r) = (Path::new(path), id.parse().unwrap(), r.parse().unwrap());
            if mode == "storage" {
                storage_baseline(path, id, r, n);
            } else {
                finite(path, id, r, n, if mode == "whole" { 0 } else { n });
            }
        }
        [mode, path, n] if mode == "follow" => follow(Path::new(path), n.parse().unwrap()),
        [mode, path, n] if mode == "split" => split(Path::new(path), n.parse().unwrap()),
        [mode, path, cli, outputs] if mode == "cli-bytes" => cli_bytes(Path::new(path), Path::new(cli), Path::new(outputs)),
        _ => panic!("unknown witness args: {args:?}"),
    }
}
