#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, BufRead, BufReader, Read, Write},
    num::NonZeroU64,
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::{UnixListener, UnixStream},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc::{self, Receiver},
    },
    thread,
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Runtime};
use tracing_lance::{ArchiveCoverage, ArchiveOwner, ArchivePolicy, ArchiveView, DropCounts, ProducerConfig, Source, TableLayout};
use tracing_lance_reader::{Advance, Bookmark, CaptureId, FieldValue, Mode, Observation, Occurrence, Reader, SourceId, SpanKey, Step};
use tracing_subscriber::prelude::*;

const WAIT: Duration = Duration::from_secs(45);
const ROOT: &str = "TL_TAIL_FIXTURE_DATASET";
const SOURCE: &str = "TL_TAIL_FIXTURE_SOURCE";
const REPLY: &str = "!tail-fixture ";
const TARGET: &str = "tail_fixture";
type PerRun = BTreeMap<CaptureId, Vec<Value>>;

fn nz(n: u64) -> NonZeroU64 {
    NonZeroU64::new(n).unwrap()
}

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

struct Reap(Child);
impl Reap {
    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "child {} did not exit", self.0.id());
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn kill(&mut self) {
        self.0.kill().unwrap();
        assert_eq!(self.wait().signal(), Some(9));
    }
}

impl Drop for Reap {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

struct Producer {
    child: Reap,
    input: ChildStdin,
    replies: Receiver<String>,
    run: CaptureId,
}

impl Producer {
    fn start(source: &Source, role: &str) -> Self {
        let mut child = Reap(
            Command::new(env::current_exe().unwrap())
                .args(["--ignored", "--nocapture", "--exact", "fixture_producer"])
                .env(ROOT, source.path())
                .env(SOURCE, source.id().to_string())
                .env("TL_TAIL_FIXTURE_ROLE", role)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let input = child.0.stdin.take().unwrap();
        let stdout = child.0.stdout.take().unwrap();
        let (tx, replies) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if let Some((_, reply)) = line.unwrap().split_once(REPLY)
                    && tx.send(reply.to_owned()).is_err()
                {
                    break;
                }
            }
        });
        let reply = replies.recv_timeout(WAIT).unwrap_or_else(|e| panic!("exec producer {role}: {e}"));
        let run = reply.strip_prefix("ready ").unwrap().parse().unwrap();
        Self { child, input, replies, run }
    }

    fn gate(&mut self, cmd: &str, expected: &str) {
        writeln!(self.input, "{cmd}").unwrap();
        self.input.flush().unwrap();
        assert_eq!(self.replies.recv_timeout(WAIT).unwrap(), expected, "gate {cmd}");
    }

    fn batch(&mut self, n: u64, through: u64) {
        self.gate(&format!("batch {n}"), &format!("flushed {through}"));
    }

    fn stop(mut self, through: u64) {
        self.gate("stop", &format!("stopped {through}"));
        assert!(self.child.wait().success());
    }
}

fn reply(msg: std::fmt::Arguments<'_>) {
    let mut out = io::stdout().lock();
    writeln!(out, "{REPLY}{msg}").unwrap();
    out.flush().unwrap();
}

// This is an exec entrypoint for independently registered tracing subscribers,
// not an in-process synthetic publisher. Libtest's other stdout is not a gate.
#[test]
#[ignore = "exec-only fixture role"]
fn fixture_producer() {
    let Some(path) = env::var_os(ROOT) else {
        return;
    };
    let source = Source::open(path, env::var(SOURCE).unwrap().parse().unwrap()).unwrap();
    let role = env::var("TL_TAIL_FIXTURE_ROLE").unwrap();
    let clock = Arc::new(AtomicU64::new(0));
    let mut cfg = ProducerConfig::for_target_root(TARGET);
    cfg.queue_rows = 256;
    cfg.batch_rows = 128;
    cfg.batch_bytes = 4 * 1024 * 1024;
    cfg.batch_delay = Duration::from_secs(5); // longest qualified producer delay
    cfg.markers = false;
    cfg.include_source_location = true;
    let reader = Arc::clone(&clock);
    cfg.clock = Arc::new(move || Some(reader.load(Relaxed)));
    let (layer, control) = source.start(cfg).unwrap();
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    reply(format_args!("ready {}", control.capture_id()));
    let mut seq = 0_u64;
    let mut contended = 0;
    for cmd in io::stdin().lock().lines() {
        let cmd = cmd.unwrap();
        let (n, flush) = if cmd == "stop" {
            drop(subscriber);
            assert_eq!(control.shutdown().unwrap().through_seq, seq);
            reply(format_args!("stopped {seq}"));
            return;
        } else if cmd == "timer" {
            (1, false)
        } else {
            (cmd.strip_prefix("batch ").unwrap().parse::<u64>().unwrap(), true)
        };
        let start = seq + 1;
        for s in start..start + n {
            clock.store(if role == "A" && s < 39 { 40 } else { 7 }, Relaxed);
            let item = if role == "A" && s == 43 { 42 } else { s };
            let mut attempts = 0;
            loop {
                tracing::dispatcher::with_default(&subscriber, || {
                    if role == "pipe" && s > 1 {
                        let chunk = "\n".repeat(1000);
                        tracing::event!(name: "large", target: TARGET, parent: None, tracing::Level::INFO,
                            item, a = chunk.as_str(), b = chunk.as_str(), c = chunk.as_str(),
                            d = chunk.as_str(), e = chunk.as_str(), f = chunk.as_str());
                    } else {
                        tracing::event!(name: "fixture", target: TARGET, parent: None, tracing::Level::INFO,
                            item, label = "equal\npayload", large = u64::MAX, zero = -0.0_f64);
                    }
                });
                let drops = control.drop_counts();
                if drops
                    == (DropCounts {
                        contended,
                        ..DropCounts::default()
                    })
                {
                    break;
                }
                contended += 1;
                assert_eq!(
                    drops,
                    DropCounts {
                        contended,
                        ..DropCounts::default()
                    }
                );
                attempts += 1;
                assert!(attempts < 256, "worker never admitted {role}:{s}");
                thread::yield_now();
            }
        }
        seq += n;
        if flush {
            assert_eq!(control.flush_wal().unwrap().through_seq, seq);
            reply(format_args!("flushed {seq}"));
        } else {
            // No flush/shutdown or further commands from the supervisor until
            // both followers see this admission. Progress is not acceptance.
            reply(format_args!("admitted {seq}"));
        }
    }
    panic!("producer input closed without stop gate");
}

fn scratch() -> tempfile::TempDir {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.test-agent/tail-races");
    fs::create_dir_all(&root).unwrap();
    tempfile::Builder::new()
        .prefix("tl-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(root.canonicalize().unwrap())
        .unwrap()
}

fn command(source: &Source, once: bool, after: Option<&Path>) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tracing-lance"));
    cmd.args(["tail", "--dataset"])
        .arg(source.path())
        .args(["--source-id", &source.id().to_string()]);
    if once {
        cmd.arg("--once");
    }
    if let Some(path) = after {
        cmd.arg("--after-file").arg(path);
    }
    cmd
}

fn drain<T: Read + Send + 'static>(mut pipe: T) -> Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::sync_channel(1);
    thread::spawn(move || {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes).unwrap();
        let _ = tx.send(bytes);
    });
    rx
}

fn spawn(cmd: &mut Command) -> Reap {
    Reap(cmd.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap())
}

fn frame(mut line: &[u8]) -> Value {
    line = line.strip_suffix(b"\n").expect("only LF-terminated frames are offers");
    assert!(!line.contains(&b'\r'));
    serde_json::from_slice(line).unwrap()
}

fn frames(bytes: &[u8]) -> impl Iterator<Item = Value> + '_ {
    bytes.split_inclusive(|b| *b == b'\n').map(frame)
}

fn run_once(cmd: &mut Command) -> PerRun {
    let mut child = spawn(cmd);
    let stdout = drain(child.0.stdout.take().unwrap());
    let stderr = drain(child.0.stderr.take().unwrap());
    let status = child.wait();
    let stderr = stderr.recv_timeout(WAIT).unwrap();
    assert!(status.success() && stderr.is_empty(), "{status}: {:?}", String::from_utf8_lossy(&stderr));
    let mut grouped = PerRun::new();
    for f in frames(&stdout.recv_timeout(WAIT).unwrap()) {
        push(&mut grouped, f);
    }
    grouped
}

struct Follow {
    child: Reap,
    stdout: Receiver<Vec<u8>>,
    stderr: Receiver<Vec<u8>>,
    rows: PerRun,
}
impl Follow {
    fn start(cmd: &mut Command) -> Self {
        let mut child = spawn(cmd);
        let stderr = drain(child.0.stderr.take().unwrap());
        let mut output = BufReader::new(child.0.stdout.take().unwrap());
        let (tx, stdout) = mpsc::channel();
        thread::spawn(move || {
            loop {
                let mut line = Vec::new();
                if output.read_until(b'\n', &mut line).unwrap() == 0 || tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdout,
            stderr,
            rows: PerRun::new(),
        }
    }

    fn through(&mut self, expected: &PerRun) {
        let count: usize = expected.values().map(Vec::len).sum();
        let deadline = Instant::now() + WAIT;
        while self.rows.values().map(Vec::len).sum::<usize>() < count {
            let line = self.stdout.recv_timeout(deadline.saturating_duration_since(Instant::now()));
            let line = line.unwrap_or_else(|e| {
                panic!(
                    "follow awaiting rows: {e}; received {:?}",
                    self.rows.iter().map(|(r, rows)| (*r, rows.len())).collect::<Vec<_>>()
                )
            });
            push(&mut self.rows, frame(&line));
        }
        assert_eq!(&self.rows, expected);
        assert!(self.child.0.try_wait().unwrap().is_none());
    }

    fn stop(mut self) {
        self.child.kill();
        assert!(self.stderr.recv_timeout(WAIT).unwrap().is_empty());
        assert!(
            matches!(self.stdout.recv_timeout(WAIT), Err(mpsc::RecvTimeoutError::Disconnected)),
            "extra stdout after expected rows"
        );
    }
}

fn advance(source: SourceId, f: &Value) -> Advance {
    assert_eq!(f["v"], 1);
    assert_eq!(f["advance"]["source_id"], source.to_string());
    let key = &f["advance"];
    Advance {
        source_id: source,
        occurrence: Occurrence {
            capture_id: key["capture_id"].as_str().unwrap().parse().unwrap(),
            producer_seq: key["producer_seq"].as_str().unwrap().parse().unwrap(),
        },
    }
}

fn push(rows: &mut PerRun, f: Value) {
    let run = f["advance"]["capture_id"].as_str().unwrap().parse().unwrap();
    rows.entry(run).or_default().push(f);
}

// Independent oracle for full content; never serialize through CLI code.
// Comparing Value rather than Observation also compares f64 payload bits.
fn logical(source: SourceId, key: Occurrence, row: &Observation) -> Value {
    let fields = row
        .fields
        .iter()
        .map(|f| {
            let value = match &f.value {
                FieldValue::Text(v) | FieldValue::Omitted(v) => json!(v),
                FieldValue::Bool(v) => json!(v),
                FieldValue::I64(v) => json!(v.to_string()),
                FieldValue::U64(v) => json!(v.to_string()),
                FieldValue::I128(v) => json!(v.to_string()),
                FieldValue::U128(v) => json!(v.to_string()),
                FieldValue::F64(v) => json!(format!("{:016x}", v.to_bits())),
                FieldValue::Bytes(v) => json!(v.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                FieldValue::Decimal128(c, p, s) => json!({"coefficient": c.to_string(), "precision": p, "scale": s}),
            };
            json!({"name": f.name, "slot": f.slot, "type": f.value.stock_slot(), "value": value})
        })
        .collect::<Vec<_>>();
    let nonzero = |v: Option<NonZeroU64>| v.map(|n| n.to_string());
    json!({"v": 1, "advance": {"source_id": source.to_string(), "capture_id": key.capture_id.to_string(), "producer_seq": key.producer_seq.to_string()},
        "row": {"captured_us": row.captured_us.to_string(), "kind": row.kind, "level": row.level, "target": row.target,
            "name": row.name, "module_path": row.module_path, "file": row.file, "line": row.line,
            "span_id": nonzero(row.span_id), "parent_id": nonzero(row.parent_id), "thread_id": nonzero(row.thread_id),
            "related": row.related.map(|r| json!({"capture_id": r.capture_id.to_string(), "span_id": r.span_id.to_string()})), "fields": fields}})
}

fn extent(rt: &Runtime, source: &Source, run: CaptureId, slot: u64, prior: u64, rows: u64) -> Vec<Value> {
    let tracing_lance::HotRead::Entry(entry) = rt.block_on(source.read_hot(run, nz(slot), prior)).unwrap() else {
        panic!("expected hot {run}/{slot}");
    };
    assert_eq!(
        entry.position(),
        tracing_lance::ArchivePosition {
            entry: slot,
            epoch: 1,
            row_count: rows
        }
    );
    assert_eq!(entry.rows().len(), usize::try_from(rows).unwrap());
    entry
        .rows()
        .iter()
        .enumerate()
        .map(|(offset, (key, row))| {
            assert_eq!((key.capture_id, key.producer_seq.get()), (run, prior + offset as u64 + 1));
            logical(source.id(), *key, row)
        })
        .collect()
}

fn no_wal(rt: &Runtime, source: &Source, run: CaptureId, slot: u64) {
    assert!(!wal_path(source, run, slot).exists(), "canonical WAL still present: {run}/{slot}");
    rt.block_on(async {
        assert!(source.wal_tailer(run).await.unwrap().read_entry(slot).await.unwrap().is_none());
    });
}

fn wal_path(source: &Source, run: CaptureId, slot: u64) -> PathBuf {
    // For the Linux syscall witness only: use the qualified Lance canonical
    // naming convention; layout is cross-checked by verified extent reads.
    source
        .path()
        .join("_mem_wal")
        .join(run.to_string())
        .join("wal")
        .join(format!("{:064b}.arrow", slot.reverse_bits()))
}

fn owner(source: &Source, runs: usize) -> ArchiveOwner {
    ArchiveOwner::open(
        source,
        ArchivePolicy {
            min_retention: Duration::ZERO,
            max_entries_per_step: runs,
            max_retirements_per_step: runs,
            max_stage_visits_per_step: 0,
        },
    )
    .unwrap()
}

fn owner_step(owner: &mut ArchiveOwner, expected: &[(CaptureId, u64, u64)]) {
    let result = owner.step().unwrap();
    assert!(result.shard_errors.is_empty(), "{result:?}");
    for &(run, entry, seq) in expected {
        assert_eq!(
            owner.view().coverage(run),
            ArchiveCoverage {
                through_entry: entry,
                through_seq: seq
            }
        );
    }
}

fn drain_once(reader: &mut Reader, mut on_row: impl FnMut(Advance, &Observation)) {
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(Instant::now() < deadline, "Once failed to finish the finite cut");
        match reader.step().unwrap() {
            Step::Rows(page) => {
                assert!((1..=64).contains(&page.len()));
                for record in page {
                    on_row(record.advance, &record.row);
                }
            }
            Step::Progress => (),
            Step::Done => break,
            _ => panic!("unexpected Once step"),
        }
    }
}

fn cutoff(key: Advance, a: CaptureId, b: CaptureId) -> bool {
    (key.occurrence.capture_id == a && key.occurrence.producer_seq.get() <= 41) || (key.occurrence.capture_id == b && key.occurrence.producer_seq.get() <= 7)
}

fn select(rows: &PerRun, source: SourceId, a: CaptureId, b: CaptureId) -> PerRun {
    let mut selected = PerRun::new();
    for f in rows.values().flatten().filter(|f| !cutoff(advance(source, f), a, b)) {
        push(&mut selected, f.clone());
    }
    selected
}

fn unusual(rt: &Runtime, source: &Source, remote: CaptureId) -> (CaptureId, Vec<Value>) {
    // Real tracing has a closed set of callbacks and cannot make a remote
    // follows-from endpoint. Exercise the native extension seam separately.
    let mut guard = None;
    let run = rt.block_on(async {
        let (run, writer) = source.claim_writer(&mut guard, None).await.unwrap();
        let row = Observation {
            captured_us: 3,
            kind: "vendor/unknown\nkind".into(),
            span_id: Some(nz(u64::MAX)),
            related: Some(SpanKey {
                capture_id: remote,
                span_id: nz(123),
            }),
            ..Observation::default()
        };
        let batch = source
            .layout()
            .encode(source.schema().clone(), run, nz(1), &[row.clone(), Observation { related: None, ..row }])
            .unwrap();
        writer.append(vec![batch]).await.unwrap();
        run
    });
    drop(guard);
    (run, extent(rt, source, run, 1, 0, 2))
}

#[test]
fn actual_exec_sparse_restart_across_retired_hot_and_cold_runs() {
    let scratch = scratch();
    let source = Source::create(scratch.path().join("events.lance"), TableLayout::tagged_jsonb()).unwrap();
    let id = source.id();
    let rt = runtime();
    let mut a = Producer::start(&source, "A");
    let mut b = Producer::start(&source, "B");
    let (ar, br) = (a.run, b.run);
    a.batch(38, 38);
    for s in 1..=4 {
        b.batch(1, s);
    }
    a.batch(6, 44);
    b.batch(8, 12);

    let mut native = PerRun::new();
    native.insert(ar, extent(&rt, &source, ar, 1, 0, 38));
    native.get_mut(&ar).unwrap().extend(extent(&rt, &source, ar, 2, 38, 6));
    native.insert(br, (1..=4).flat_map(|s| extent(&rt, &source, br, s, s - 1, 1)).collect());
    native.get_mut(&br).unwrap().extend(extent(&rt, &source, br, 5, 4, 8));
    assert!(rt.block_on(ArchiveView::open(source.native())).unwrap().runs().next().is_none());
    assert_eq!(native[&ar][37]["row"]["captured_us"], "40");
    assert_eq!(native[&ar][38]["row"]["captured_us"], "7");
    assert_eq!(native[&ar][41]["row"], native[&ar][42]["row"]);
    assert_ne!(native[&ar][41]["advance"], native[&ar][42]["advance"]);
    assert!(native.values().flatten().all(|f| f["row"]["kind"] == "event"));

    let mut uninterrupted = Follow::start(&mut command(&source, false, None));
    uninterrupted.through(&native);
    let empty = Bookmark::empty(id);
    let mut book = empty.clone();
    let mut rust = PerRun::new();
    drain_once(&mut Reader::open(source.path(), id, &empty, Mode::Once).unwrap(), |key, row| {
        push(&mut rust, logical(id, key.occurrence, row));
        if cutoff(key, ar, br) {
            book.accept(key).unwrap();
        }
    });
    assert_eq!(rust, native);
    let cli = run_once(&mut command(&source, true, None));
    assert_eq!(cli, native);
    let mut cli_positions = BTreeMap::<CaptureId, u64>::new();
    for f in cli.values().flatten() {
        let key = advance(id, f);
        if cutoff(key, ar, br) {
            let pos = cli_positions.entry(key.occurrence.capture_id).or_default();
            assert_eq!(key.occurrence.producer_seq.get(), *pos + 1);
            *pos += 1;
        }
    }
    let entries = BTreeMap::from([(ar, 41), (br, 7)]);
    assert_eq!(cli_positions, entries);
    let expected_book = format!(
        "tlb1:{id}:{}",
        cli_positions.iter().map(|(run, seq)| format!("{run}={seq}")).collect::<Vec<_>>().join(",")
    );
    assert_eq!(book.to_string(), expected_book);
    let checkpoint = scratch.path().join("consumer.book");
    fs::write(&checkpoint, format!("{expected_book}\n")).unwrap();
    drop((rust, cli)); // abandoned offers A:42–44 and B:8–12, not accepted

    a.batch(1, 45);
    native.get_mut(&ar).unwrap().extend(extent(&rt, &source, ar, 3, 44, 1));
    let mut c = Producer::start(&source, "C");
    let cr = c.run;
    c.batch(3, 3);
    native.insert(cr, extent(&rt, &source, cr, 1, 0, 3));
    c.stop(3);

    let mut maintenance = owner(&source, 3);
    owner_step(&mut maintenance, &[(ar, 1, 38), (br, 1, 1), (cr, 1, 3)]);
    no_wal(&rt, &source, cr, 1);
    assert!(wal_path(&source, ar, 1).is_file());
    owner_step(&mut maintenance, &[(ar, 2, 44), (br, 2, 2), (cr, 1, 3)]);
    no_wal(&rt, &source, ar, 1);
    assert!(wal_path(&source, ar, 2).is_file());
    owner_step(&mut maintenance, &[(ar, 3, 45), (br, 3, 3), (cr, 1, 3)]);
    no_wal(&rt, &source, ar, 2);
    assert!(wal_path(&source, ar, 3).is_file());
    a.stop(45);
    owner_step(&mut maintenance, &[(ar, 3, 45), (br, 4, 4), (cr, 1, 3)]);
    no_wal(&rt, &source, ar, 3);
    assert!(wal_path(&source, br, 4).is_file()); // retained archive/WAL overlap
    assert_eq!(extent(&rt, &source, br, 5, 4, 8), native[&br][4..]);
    drop(maintenance);
    let archive = rt.block_on(ArchiveView::open(source.native())).unwrap();
    assert_eq!(archive.coverage(br).through_entry, 4); // B bookmark entry wholly hot
    assert_eq!(archive.coverage(cr).through_entry, 1); // C is entirely cold at restart

    // Separate cold-to-hot switch: ask for B4 while its verified cold and
    // retained WAL copies coexist, then continue into wholly hot slot 5.
    let overlap_book = scratch.path().join("overlap.book");
    fs::write(&overlap_book, format!("tlb1:{id}:{br}=3")).unwrap();
    let mut overlap = native.clone();
    overlap.get_mut(&br).unwrap().drain(..3);
    assert_eq!(run_once(&mut command(&source, true, Some(&overlap_book))), overlap);

    uninterrupted.through(&native);
    let expected = select(&uninterrupted.rows, id, ar, br);
    assert_eq!(expected[&ar].len(), 4);
    assert_eq!(expected[&br].len(), 5);
    assert_eq!(expected[&cr].len(), 3);
    assert_eq!(run_once(&mut command(&source, true, Some(&checkpoint))), expected);
    let mut pinned_once = Reader::open(source.path(), id, &book, Mode::Once).unwrap();
    let mut restarted = Follow::start(&mut command(&source, false, Some(&checkpoint)));
    restarted.through(&expected);

    b.batch(1, 13);
    native.get_mut(&br).unwrap().extend(extent(&rt, &source, br, 6, 12, 1));
    let (late, rows) = unusual(&rt, &source, ar);
    assert_eq!(rows[0]["row"]["kind"], "vendor/unknown\nkind");
    assert_eq!(rows[0]["row"]["related"]["capture_id"], ar.to_string());
    assert!(rows[1]["row"]["related"].is_null());
    native.insert(late, rows);
    let mut pinned = PerRun::new();
    drain_once(&mut pinned_once, |key, row| push(&mut pinned, logical(id, key.occurrence, row)));
    assert_eq!(pinned, expected, "Once must not include new slot or late run");
    uninterrupted.through(&native);
    restarted.through(&select(&native, id, ar, br));

    // A public-API observer gives an explicit Idle gate before asking B for
    // its final admission; the CLI followers are not credited for a sleep.
    let mut idle_book = Bookmark::empty(id);
    for f in native.values().flatten() {
        idle_book.accept(advance(id, f)).unwrap();
    }
    let mut idle = Reader::open(source.path(), id, &idle_book, Mode::Follow).unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(Instant::now() < deadline, "never reached reader Idle gate");
        match idle.step().unwrap() {
            Step::Idle(_) => break,
            Step::Progress => (),
            _ => panic!("expected quiet reader"),
        }
    }
    b.gate("timer", "admitted 14");
    // The only input since Idle is that callback. Await the uninterrupted
    // CLI's LF before querying native bytes or issuing another producer gate.
    let final_line = uninterrupted.stdout.recv_timeout(WAIT).expect("unsolicited B timer row");
    let final_frame = frame(&final_line);
    assert_eq!(
        advance(id, &final_frame).occurrence,
        Occurrence {
            capture_id: br,
            producer_seq: nz(14)
        }
    );
    push(&mut uninterrupted.rows, final_frame);
    native.get_mut(&br).unwrap().extend(extent(&rt, &source, br, 7, 13, 1));
    uninterrupted.through(&native);
    restarted.through(&select(&native, id, ar, br));
    assert_eq!(fs::read_to_string(checkpoint).unwrap(), format!("{expected_book}\n"));
    b.stop(14);
    uninterrupted.stop();
    restarted.stop();
}

struct Shim {
    path: PathBuf,
}
impl Shim {
    fn build(scratch: &Path) -> Self {
        let path = scratch.join("witness.so");
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../experiments/native-tail-checks/races/tail_syscalls.c");
        let mut cc = Command::new("cc");
        let result = cc
            .args(["-shared", "-fPIC", "-O2", "-Wall", "-Wextra", "-Werror", "-o"])
            .arg(&path)
            .arg(source)
            .arg("-ldl")
            .output()
            .unwrap();
        assert!(result.status.success(), "C witness build: {}", String::from_utf8_lossy(&result.stderr));
        Self { path }
    }

    fn arm(&self, cmd: &mut Command, mode: &str, target: Option<&Path>) -> Receiver<BufReader<UnixStream>> {
        let sock = self.path.with_file_name(format!("{mode}.sock"));
        let listener = UnixListener::bind(&sock).unwrap();
        listener.set_nonblocking(true).unwrap();
        cmd.env("LD_PRELOAD", &self.path)
            .env("TL_TAIL_SHIM_SOCKET", sock)
            .env("TL_TAIL_SHIM_MODE", mode);
        if let Some(target) = target {
            cmd.env("TL_TAIL_SHIM_TARGET", target);
        }
        let (tx, rx) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let deadline = Instant::now() + WAIT;
            while Instant::now() < deadline {
                match listener.accept() {
                    Ok((socket, _)) => {
                        socket.set_read_timeout(Some(WAIT)).unwrap();
                        socket.set_write_timeout(Some(WAIT)).unwrap();
                        let _ = tx.send(BufReader::new(socket));
                        return;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(10)),
                    Err(e) => panic!("witness accept: {e}"),
                }
            }
        });
        rx
    }
}

fn witness(gate: &mut impl BufRead) -> String {
    let mut line = String::new();
    assert!(gate.read_line(&mut line).unwrap() > 0 && line.ends_with('\n'), "missing syscall witness");
    eprint!("{line}");
    line.pop();
    line
}

#[test]
fn real_open_unlink_races_before_and_after_the_canonical_fd() {
    let scratch = scratch();
    let shim = Shim::build(scratch.path());
    let rt = runtime();
    let source = Source::create(scratch.path().join("events.lance"), TableLayout::tagged_jsonb()).unwrap();

    let mut x = Producer::start(&source, "before");
    let mut y = Producer::start(&source, "after");
    let (xr, yr) = (x.run, y.run);
    x.batch(3, 3);
    y.batch(4, 4);
    let expected = PerRun::from([(xr, extent(&rt, &source, xr, 1, 0, 3)), (yr, extent(&rt, &source, yr, 1, 0, 4))]);
    let mut cases = Vec::new();
    for (mode, run) in [("before", xr), ("after", yr), ("stale", yr)] {
        let path = wal_path(&source, run, 1);
        let original = fs::metadata(&path).unwrap();
        let mut cmd = command(&source, true, None);
        let reached = shim.arm(&mut cmd, mode, Some(&path));
        let mut child = spawn(&mut cmd);
        let demand = drain(child.0.stdout.take().unwrap());
        let err = drain(child.0.stderr.take().unwrap());
        let mut gate = reached.recv_timeout(WAIT).unwrap_or_else(|e| panic!("real open gate {mode}: {e}"));
        let mark = witness(&mut gate);
        let ident = format!("dev={} ino={} links=1 bytes={}", original.dev(), original.ino(), original.len());
        let fd = if mode == "before" {
            assert_eq!(mark, format!("BEFORE_OPEN {ident}"));
            None
        } else {
            let (prefix, fd) = mark.rsplit_once(" fd=").unwrap();
            assert_eq!(prefix, format!("AFTER_OPEN {ident}"));
            let fd = PathBuf::from(format!("/proc/{}/fd/{fd}", child.0.id()));
            let opened = fs::metadata(&fd).unwrap();
            assert_eq!((opened.dev(), opened.ino(), opened.nlink()), (original.dev(), original.ino(), 1));
            Some(fd)
        };
        cases.push((mode, child, demand, err, gate, fd, original));
    }

    // Both spawned CLIs have passed open-time membership and extent sampling.
    // Publish an extra slot and a new run before releasing either visit.
    x.batch(1, 4);
    let (late, _) = unusual(&rt, &source, yr);
    x.stop(4);
    y.stop(4);
    let mut maintenance = owner(&source, 3);
    owner_step(&mut maintenance, &[(xr, 1, 3), (yr, 1, 4), (late, 1, 2)]);
    owner_step(&mut maintenance, &[(xr, 2, 4), (yr, 1, 4), (late, 1, 2)]);
    owner_step(&mut maintenance, &[(xr, 2, 4), (yr, 1, 4), (late, 1, 2)]);
    no_wal(&rt, &source, xr, 1);
    no_wal(&rt, &source, yr, 1);
    no_wal(&rt, &source, xr, 2);
    for (mode, mut child, output, err, mut gate, fd, original) in cases {
        if let Some(fd) = fd {
            let opened = fs::metadata(fd).unwrap();
            assert_eq!((opened.dev(), opened.ino(), opened.nlink()), (original.dev(), original.ino(), 0));
        }
        gate.get_mut().write_all(b"G").unwrap();
        if mode == "before" {
            // Missing real open, followed by exact cold retry at the old cut.
            assert_eq!(witness(&mut gate), "OPEN_RESULT rc=-1 errno=2");
        } else {
            // The provider hasn't received its real fd yet, so this is not a
            // post-decode or page-ownership hook. Bytes remain readable.
            assert_eq!(
                witness(&mut gate),
                format!("UNLINKED_FD dev={} ino={} links=0 bytes={}", original.dev(), original.ino(), original.len())
            );
            let body = witness(&mut gate);
            if mode == "stale" {
                assert_eq!(body, "READ_STALE_FD rc=-1 errno=9");
            } else {
                let prefix = format!("READ_UNLINKED_FD dev={} ino={} read=", original.dev(), original.ino());
                assert!(body.strip_prefix(&prefix).unwrap().parse::<u64>().unwrap() > 0);
            }
        }
        let status = child.wait();
        let stderr = err.recv_timeout(WAIT).unwrap();
        let mut seen = PerRun::new();
        for f in frames(&output.recv_timeout(WAIT).unwrap()) {
            push(&mut seen, f);
        }
        if mode == "stale" {
            assert_eq!(status.code(), Some(1));
            assert_eq!(stderr, format!("tracing-lance: hot_read_failed {yr}\ntracing-lance: partial\n").into_bytes());
            assert_eq!(seen, PerRun::from([(xr, expected[&xr].clone())]));
        } else {
            assert!(status.success() && stderr.is_empty());
            assert_eq!(seen, expected, "{mode} race: exact cold/hot results, no duplicate or extension of E");
        }
    }
}

fn contents(root: &Path) -> BTreeMap<PathBuf, (u32, Option<Vec<u8>>)> {
    fn collect(path: &Path, entries: &mut BTreeMap<PathBuf, (u32, Option<Vec<u8>>)>) {
        let meta = fs::symlink_metadata(path).unwrap();
        let mode = meta.mode() & 0o777;
        if meta.is_dir() {
            entries.insert(path.to_owned(), (mode, None));
            for entry in fs::read_dir(path).unwrap() {
                collect(&entry.unwrap().path(), entries);
            }
        } else {
            assert!(meta.is_file());
            entries.insert(path.to_owned(), (mode, Some(fs::read(path).unwrap())));
        }
    }
    let mut entries = BTreeMap::new();
    collect(root, &mut entries);
    entries
}

struct ReadOnly(Vec<(PathBuf, u32)>);
impl ReadOnly {
    fn enter(root: &Path) -> Self {
        let mut guard = Self(Vec::new());
        for (path, (mode, _)) in contents(root).into_iter().rev() {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode & !0o222)).unwrap();
            guard.0.push((path, mode));
        }
        guard
    }
}
impl Drop for ReadOnly {
    fn drop(&mut self) {
        for (path, mode) in self.0.iter().rev() {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(*mode));
        }
    }
}

#[test]
fn blocked_real_pipe_retirement_killed_consumer_resume_and_epipe() {
    let scratch = scratch();
    let shim = Shim::build(scratch.path());
    let rt = runtime();
    for outcome in ["pipe-drain", "pipe-kill", "pipe-epipe"] {
        let source = Source::create(scratch.path().join(format!("{outcome}.lance")), TableLayout::tagged_jsonb()).unwrap();
        let id = source.id();
        let mut producer = Producer::start(&source, "pipe");
        let run = producer.run;
        producer.batch(67, 67);
        producer.stop(67);
        let expected = extent(&rt, &source, run, 1, 0, 67);
        let mut cmd = command(&source, true, None);
        let reached = shim.arm(&mut cmd, outcome, None);
        let mut child = spawn(&mut cmd);
        let err = drain(child.0.stderr.take().unwrap());
        let output = child.0.stdout.take().unwrap();
        let mut gate = reached.recv_timeout(WAIT).unwrap_or_else(|e| panic!("{outcome} real pipe write: {e}"));
        let start = witness(&mut gate);
        let bytes: usize = start.strip_prefix("WRITE_ENTER capacity=4096 requested=").unwrap().parse().unwrap();
        assert!(bytes > 4096);
        let (tx, rx) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let mut output = BufReader::with_capacity(1, output);
            let mut line = Vec::new();
            output.read_until(b'\n', &mut line).unwrap();
            let mut partial = [0; 64];
            output.read_exact(&mut partial).unwrap();
            let _ = tx.send((output, line, partial));
        });
        let (output, line, partial) = rx.recv_timeout(WAIT).unwrap();
        assert_eq!(frame(&line), expected[0]);
        assert_eq!(partial[0], b'{');
        assert!(!partial.contains(&b'\n'));
        assert!(serde_json::from_slice::<Value>(&partial).is_err());
        // A partial prefix of a write exceeding the entire pipe buffer is
        // readable, but its syscall cannot finish: no one drains stdout now.
        assert!(child.0.try_wait().unwrap().is_none());
        let mut maintenance = owner(&source, 1);
        owner_step(&mut maintenance, &[(run, 1, 67)]);
        no_wal(&rt, &source, run, 1);
        drop(maintenance);

        let read_only = ReadOnly::enter(source.path());
        let before = contents(source.path());
        let checkpoint = scratch.path().join(format!("{outcome}.book"));
        let mut accepted = Bookmark::empty(id);
        accepted.accept(advance(id, &frame(&line))).unwrap();
        let book_bytes = format!("{accepted}\n");
        fs::write(&checkpoint, &book_bytes).unwrap();
        fs::set_permissions(&checkpoint, fs::Permissions::from_mode(0o400)).unwrap();

        match outcome {
            "pipe-drain" => {
                let remaining = drain(output);
                assert!(child.wait().success());
                assert!(err.recv_timeout(WAIT).unwrap().is_empty());
                let all = [line, partial.to_vec(), remaining.recv_timeout(WAIT).unwrap()].concat();
                assert_eq!(frames(&all).collect::<Vec<_>>(), expected);
            }
            "pipe-kill" => {
                child.kill();
                assert!(err.recv_timeout(WAIT).unwrap().is_empty());
                let dead = [partial.to_vec(), drain(output).recv_timeout(WAIT).unwrap()].concat();
                assert!(!dead.contains(&b'\n'), "an unterminated output offer is never accepted");
            }
            "pipe-epipe" => {
                drop(output);
                let line = witness(&mut gate);
                let n: usize = line.strip_prefix("WRITE_SHORT written=").unwrap().parse().unwrap();
                assert!((64..bytes).contains(&n));
                assert_eq!(witness(&mut gate), "WRITE_ERROR errno=32");
                assert_eq!(child.wait().code(), Some(1));
                assert_eq!(err.recv_timeout(WAIT).unwrap(), b"tracing-lance: output_io\n");
            }
            _ => unreachable!(),
        }
        assert_eq!(
            run_once(&mut command(&source, true, Some(&checkpoint))),
            PerRun::from([(run, expected[1..].to_vec())])
        );
        assert_eq!(fs::read_to_string(checkpoint).unwrap(), book_bytes);
        assert_eq!(contents(source.path()), before);
        drop(read_only);
    }
}
