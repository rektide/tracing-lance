//! Process fixtures execute this same test binary in separate, exec'd workers.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, symlink};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore as Store, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result as StoreResult,
};

use super::*;

const DEADLINE: Duration = Duration::from_secs(60);
const SECRET: &str = "SYNTHETIC-PRIVATE-DO-NOT-TRACE";

fn feed() -> Feed {
    Feed::new(Uuid::from_u128(0xaa61), Uuid::from_u128(0xbb72)).unwrap()
}

fn append_ab(writer: &mut Writer) -> Result<&Head> {
    let a: Vec<_> = (0..70_000).map(|i| (i % 251) as u8).collect();
    writer.append(&[&a, SECRET.as_bytes()])
}

/// Specify expected entries independently of the producing code. Deliberately
/// give B and C identical bytes: they are still two occurrences.
fn assert_oracle(root: &Path, tip: u64) {
    let mut position = 0;
    let head = Reader::open(root, feed())
        .unwrap()
        .scan(|entry| {
            position += 1;
            assert_eq!(entry.entry_position, position);
            let rows: Vec<_> = entry.rows().collect();
            match position {
                1 => {
                    assert_eq!(entry.first_ordinal, 1);
                    assert!(rows == [b"".as_slice()]);
                }
                2 => {
                    assert_eq!(entry.first_ordinal, 2);
                    assert_eq!(rows.len(), 2);
                    assert_eq!(rows[0].len(), 70_000);
                    assert!(rows[0].chunks(251).all(|c| c.iter().copied().eq(0..c.len() as u8)));
                    assert!(rows[1] == SECRET.as_bytes());
                }
                3 => {
                    assert_eq!(entry.first_ordinal, 4);
                    assert!(rows == [SECRET.as_bytes()]);
                }
                _ => panic!("extra WAL entry"),
            }
        })
        .unwrap();
    assert_eq!((position, head.entry_position(), head.ordinal()), (tip, tip, [0, 1, 3, 4][tip as usize]));
}

fn scratch() -> tempfile::TempDir {
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.test-agent/memwal");
    fs::create_dir_all(&parent).unwrap();
    let parent = parent.canonicalize().unwrap();
    tempfile::Builder::new()
        .prefix("case-")
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .tempdir_in(parent)
        .unwrap()
}

fn wal_dir(root: &Path) -> PathBuf {
    root.join("_mem_wal").join(feed().segment.to_string()).join("wal")
}
fn slot(root: &Path, pos: u64) -> PathBuf {
    wal_dir(root).join(format!("{:064b}.arrow", pos.reverse_bits()))
}

fn touch(path: &Path) {
    OpenOptions::new().write(true).create_new(true).open(path).unwrap();
}

struct Worker(Option<Child>, String);

impl Worker {
    fn start(case: &Path, role: &str, trace: bool) -> Self {
        let log = File::create(case.join(format!("{role}.log"))).unwrap();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "qualification::fixture_child", "--ignored", "--nocapture"])
            .env("TL_TEST_CASE", case)
            .env("TL_TEST_ROLE", role)
            .env("TL_TEST_TRACE", if trace { "1" } else { "0" })
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        Self(Some(child), role.to_owned())
    }

    fn at_cut(&mut self, case: &Path) {
        let deadline = Instant::now() + DEADLINE;
        while !case.join("cut").exists() {
            assert!(
                self.0.as_mut().unwrap().try_wait().unwrap().is_none(),
                "producer exited before cut: {}",
                fs::read_to_string(case.join("producer.log")).unwrap()
            );
            assert!(Instant::now() < deadline, "producer cut deadline exceeded");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn wait(mut self) -> ExitStatus {
        let deadline = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.0.as_mut().unwrap().try_wait().unwrap() {
                self.0.take();
                return status;
            }
            assert!(Instant::now() < deadline, "fixture worker {} did not exit", self.1);
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn kill(mut self) {
        self.0.as_mut().unwrap().kill().unwrap(); // SIGKILL on Linux
        assert_eq!(self.wait().signal(), Some(9));
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn run(case: &Path, role: &str, trace: bool) {
    assert!(
        Worker::start(case, role, trace).wait().success(),
        "worker {role} failed: {}",
        fs::read_to_string(case.join(format!("{role}.log"))).unwrap()
    );
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    Before,
    After,
    LostReply,
}

#[derive(Debug)]
struct CutStore {
    inner: Arc<dyn Store>,
    case: PathBuf,
    cut: Cut,
}

impl fmt::Display for CutStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("qualifier")
    }
}

#[async_trait::async_trait]
impl Store for CutStore {
    async fn put_opts(&self, path: &ObjectPath, payload: PutPayload, options: PutOptions) -> StoreResult<PutResult> {
        let wal = path.filename().is_some_and(|n| n.ends_with(".arrow"));
        if wal {
            assert!(matches!(options.mode, PutMode::Create));
            if matches!(self.cut, Cut::Before) {
                self.barrier();
            }
        }
        let result = self.inner.put_opts(path, payload, options).await;
        if wal && result.is_ok() {
            match self.cut {
                Cut::After => self.barrier(),
                Cut::LostReply => {
                    return Err(object_store::Error::Generic {
                        store: "qualifier",
                        source: std::io::Error::other(SECRET).into(),
                    });
                }
                Cut::Before => {}
            }
        }
        result
    }

    async fn put_multipart_opts(&self, p: &ObjectPath, o: PutMultipartOptions) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &ObjectPath, o: GetOptions) -> StoreResult<GetResult> {
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(&self, paths: BoxStream<'static, StoreResult<ObjectPath>>) -> BoxStream<'static, StoreResult<ObjectPath>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, p: Option<&ObjectPath>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&ObjectPath>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, from: &ObjectPath, to: &ObjectPath, o: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

impl CutStore {
    fn barrier(&self) {
        touch(&self.case.join("cut"));
        // This is a kill-only barrier, deliberately never releases the caller.
        thread::park_timeout(DEADLINE * 3);
        panic!("parent did not kill producer at cut");
    }
}

#[test]
#[ignore = "subprocess entry point, started by fixture parents"]
fn fixture_child() {
    let (Some(case), Ok(role)) = (std::env::var_os("TL_TEST_CASE"), std::env::var("TL_TEST_ROLE")) else {
        return;
    };
    let case = PathBuf::from(case);
    let root = case.join(format!("{SECRET}-root"));
    if std::env::var("TL_TEST_TRACE").as_deref() == Ok("1") {
        // Spawned workers install their own subscriber and enable even backend
        // targets, to catch regressions in adapter trace suppression.
        tracing::subscriber::set_global_default(tracing_subscriber::fmt().with_max_level(tracing::Level::TRACE).finish()).unwrap();
    }
    match role.as_str() {
        "initialize" => initialize(&root, feed()).unwrap(),
        "seed" => {
            Writer::open(&root, feed()).unwrap().append(&[b""]).unwrap();
        }
        "producer" | "lost-reply" => {
            let cut = if role == "lost-reply" {
                Cut::LostReply
            } else if case.join("cut-before").exists() {
                Cut::Before
            } else {
                Cut::After
            };
            let mut writer = Writer::open_with(&root, feed(), |store| {
                let mut store = Arc::try_unwrap(store).expect("unshared store");
                store.inner = Arc::new(CutStore {
                    inner: store.inner,
                    case: case.clone(),
                    cut,
                });
                Ok(Arc::new(store))
            })
            .unwrap();
            assert_eq!(writer.head().unwrap().ordinal(), 1);
            let result = append_ab(&mut writer);
            if matches!(cut, Cut::LostReply) {
                assert_eq!(result.err(), Some(Error::UnresolvedWrite));
                assert_eq!(writer.head().err(), Some(Error::UnresolvedWrite));
                assert_eq!(writer.append(&[SECRET.as_bytes()]).err(), Some(Error::UnresolvedWrite));
            } else {
                touch(&case.join("outer-reply"));
                panic!("unexpected outer reply");
            }
        }
        "rival" => assert_eq!(Writer::open(&root, feed()).err(), Some(Error::WriterBusy)),
        "reader-empty" => assert_oracle(&root, 0),
        "reader-old" => assert_oracle(&root, 1),
        "reader-ab" => assert_oracle(&root, 2),
        "reader-abc" => assert_oracle(&root, 3),
        "reader-gap" => assert_eq!(Reader::open(&root, feed()).unwrap().verify().err(), Some(Error::WalGap)),
        "replace-gap" => assert_eq!(Writer::open(&root, feed()).err(), Some(Error::WalGap)),
        "replace" => {
            let mut writer = Writer::open(&root, feed()).unwrap();
            // The cut flag is not recovery input. With the replacement guard
            // held, match the *actual* accepted prefix against known input.
            let tip = writer.head().unwrap().entry_position();
            assert_oracle(&root, tip);
            match tip {
                1 => {
                    append_ab(&mut writer).unwrap();
                }
                2 => (),
                _ => panic!("unexpected recovered prefix"),
            }
            writer.append(&[SECRET.as_bytes()]).unwrap();
        }
        _ => panic!("unknown fixture role"),
    }
}

fn manifest_names(root: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = fs::read_dir(wal_dir(root).with_file_name("manifest"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    names.sort_unstable();
    names
}

fn crash_once(before: bool, trace: bool) {
    let scratch = scratch();
    let case = scratch.path();
    let root = case.join(format!("{SECRET}-root"));
    if before {
        touch(&case.join("cut-before"));
    }
    run(case, "initialize", trace);
    run(case, "reader-empty", trace);
    assert!(manifest_names(&root).is_empty());
    run(case, "seed", trace);
    let descriptor = fs::read(root.join("genesis")).unwrap();
    let old = fs::read(slot(&root, 1)).unwrap();
    let mut producer = Worker::start(case, "producer", trace);
    producer.at_cut(case);
    let manifests = manifest_names(&root);
    run(case, "rival", trace);
    let reader = if before { "reader-old" } else { "reader-ab" };
    run(case, reader, trace); // separate exec while producer cannot return
    assert_eq!(manifest_names(&root), manifests);
    assert!(!case.join("outer-reply").exists());
    assert_eq!(slot(&root, 2).exists(), !before);
    let accepted = (!before).then(|| fs::read(slot(&root, 2)).unwrap());
    producer.kill();
    if before {
        // Separately model residue from a kill during the local store's
        // staging write. The exact process cut above is before entering PUT.
        let stage = slot(&root, 2).with_extension("arrow#1");
        fs::write(stage, b"partial staged bytes, not a published slot").unwrap();
    }
    run(case, reader, trace); // genuinely fresh read-only verification after reap
    assert_eq!(manifest_names(&root), manifests);
    run(case, "replace", trace);
    run(case, "reader-abc", trace);
    assert!(fs::read(slot(&root, 1)).unwrap() == old);
    if let Some(accepted) = accepted {
        assert!(fs::read(slot(&root, 2)).unwrap() == accepted);
    }
    assert_eq!(fs::read_dir(wal_dir(&root)).unwrap().count(), if before { 4 } else { 3 });
    assert!(fs::read(root.join("genesis")).unwrap() == descriptor);
    for role in ["initialize", "seed", "rival", "producer", "replace", reader, "reader-abc"] {
        let log = fs::read_to_string(case.join(format!("{role}.log"))).unwrap();
        assert!(!log.contains(SECRET));
        assert!(!log.contains(&feed().segment.to_string()));
        if role == "replace" {
            assert_eq!(log.contains("MemWAL entry accepted"), trace);
        }
    }
    // Dispose only this fixture; a missing position must not be treated as EOF.
    fs::remove_file(slot(&root, 2)).unwrap();
    let manifests = manifest_names(&root);
    run(case, "reader-gap", trace);
    run(case, "replace-gap", trace);
    assert_eq!(manifest_names(&root), manifests);
}

#[test]
fn independent_process_crash_cuts() {
    for trace in [false, true] {
        crash_once(true, trace);
        crash_once(false, trace);
    }
}

#[test]
fn lost_storage_reply_stops_writer_without_reappend() {
    let scratch = scratch();
    let case = scratch.path();
    let root = case.join(format!("{SECRET}-root"));
    run(case, "initialize", true);
    run(case, "seed", true);
    run(case, "lost-reply", true);
    let diagnostics = fs::read_to_string(case.join("lost-reply.log")).unwrap();
    assert!(diagnostics.contains("unresolved_write"));
    assert!(!diagnostics.contains(SECRET));
    run(case, "reader-ab", true);
    assert!(!slot(&root, 3).exists());
    run(case, "replace", true);
    run(case, "reader-abc", true);
}

#[test]
fn genesis_identity_and_local_aliases_fail_closed() {
    let scratch = scratch();
    let root = scratch.path().join("feed");
    assert_eq!(Writer::open(&root, feed()).err(), Some(Error::NotInitialized));
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    assert_eq!(Writer::open(&root, feed()).err(), Some(Error::NotInitialized));
    assert_eq!(initialize(&root, feed()), Err(Error::AlreadyInitialized));
    fs::remove_dir(&root).unwrap(); // disposable interrupted genesis fixture
    initialize(&root, feed()).unwrap();
    assert_eq!(initialize(&root, feed()), Err(Error::AlreadyInitialized));
    let different = [
        Feed::new(Uuid::from_u128(3), feed().segment).unwrap(),
        Feed::new(feed().generation, Uuid::from_u128(5)).unwrap(),
    ];
    for foreign in different {
        assert_eq!(Writer::open(&root, foreign).err(), Some(Error::FeedMismatch));
        assert_eq!(Reader::open(&root, foreign).err(), Some(Error::FeedMismatch));
    }
    let alias = scratch.path().join("alias");
    symlink(&root, &alias).unwrap();
    assert_eq!(Writer::open(&alias, feed()).err(), Some(Error::InvalidRoot));
    assert_eq!(Reader::open(&root.join("..").join("feed"), feed()).err(), Some(Error::InvalidRoot));
    assert!(manifest_names(&root).is_empty());
    let moved_root = scratch.path().join("moved-root");
    fs::rename(&root, &moved_root).unwrap();
    assert_eq!(Reader::open(&moved_root, feed()).err(), Some(Error::InvalidRoot));
    fs::rename(&moved_root, &root).unwrap();
    let wal = wal_dir(&root);
    fs::rename(&wal, scratch.path().join("held-original")).unwrap();
    assert_eq!(Writer::open(&root, feed()).err(), Some(Error::WalGap));
    fs::DirBuilder::new().mode(0o700).create(&wal).unwrap();
    assert_eq!(Writer::open(&root, feed()).err(), Some(Error::WalGap));
}

#[test]
fn admission_and_stored_object_bounds() {
    let scratch = scratch();
    let root = scratch.path().join("feed");
    initialize(&root, feed()).unwrap();
    let mut writer = Writer::open(&root, feed()).unwrap();
    let manifests = manifest_names(&root);
    let row = vec![0; MAX_ROW_BYTES + 1];
    let max_row = &row[..MAX_ROW_BYTES];
    assert_eq!(writer.append(&[]).err(), Some(Error::EmptyBatch));
    assert_eq!(writer.append(&[&row]).err(), Some(Error::LimitExceeded));
    assert_eq!(writer.append(&[b"".as_slice(); MAX_BATCH_ROWS + 1]).err(), Some(Error::LimitExceeded));
    assert_eq!(writer.append(&[max_row, max_row, max_row, max_row, &[1]]).err(), Some(Error::LimitExceeded));
    assert_eq!(writer.head().unwrap().ordinal(), 0);
    assert!(fs::read_dir(wal_dir(&root)).unwrap().next().is_none());
    let mut rows = vec![&[][..]; MAX_BATCH_ROWS];
    rows[..4].fill(max_row);
    assert_eq!(writer.append(&rows).unwrap().ordinal(), MAX_BATCH_ROWS as u64);
    assert_eq!(Reader::open(&root, feed()).unwrap().verify().unwrap().ordinal(), MAX_BATCH_ROWS as u64);
    assert_eq!(manifest_names(&root), manifests);
    drop(writer);
    let file = OpenOptions::new().write(true).open(slot(&root, 1)).unwrap();
    let length = file.metadata().unwrap().len();
    file.set_len(length - 8).unwrap();
    assert_eq!(Writer::open(&root, feed()).err(), Some(Error::InvalidEnvelope));
    file.set_len(MAX_ENTRY_BYTES + 1).unwrap();
    assert_eq!(Reader::open(&root, feed()).unwrap().verify().err(), Some(Error::LimitExceeded));
}

#[test]
fn malformed_entries_block_check_and_reopen() {
    use arrow_array::{RecordBatch, UInt64Array};
    for defect in ["schema", "ordinal", "generation", "segment", "two-batches", "row-bytes"] {
        let scratch = scratch();
        let root = scratch.path().join("feed");
        initialize(&root, feed()).unwrap();
        let writer = Writer::open(&root, feed()).unwrap();
        let id = match defect {
            "generation" => Feed::new(Uuid::from_u128(7), feed().segment).unwrap(),
            "segment" => Feed::new(feed().generation, Uuid::from_u128(8)).unwrap(),
            _ => feed(),
        };
        let valid = envelope::encode(id, writer.head().unwrap(), &[b"a", b"b"]).unwrap();
        let mut columns = valid.columns().to_vec();
        let batches = match defect {
            "schema" => vec![RecordBatch::try_from_iter([("other", columns[2].clone())]).unwrap()],
            "ordinal" => {
                columns[2] = Arc::new(UInt64Array::from(vec![1, 1]));
                vec![RecordBatch::try_new(valid.schema(), columns).unwrap()]
            }
            "row-bytes" => {
                let too_big = vec![0; MAX_ROW_BYTES + 1];
                columns[3] = Arc::new(BinaryArray::from_iter_values([&too_big[..], b""]));
                vec![RecordBatch::try_new(valid.schema(), columns).unwrap()]
            }
            "two-batches" => vec![valid.clone(), valid],
            _ => vec![valid],
        };
        // Guard held; bypass only admission, in this private disposable root.
        backend(&writer.rt, writer.appender.append(batches)).unwrap();
        drop(writer);
        let manifests = manifest_names(&root);
        let error = if defect == "row-bytes" {
            Error::LimitExceeded
        } else {
            Error::InvalidEnvelope
        };
        assert_eq!(
            Reader::open(&root, feed()).unwrap().scan(|_| panic!("invalid entry delivered")).err(),
            Some(error)
        );
        assert_eq!(Writer::open(&root, feed()).err(), Some(error));
        assert_eq!(manifest_names(&root), manifests);
    }
}
