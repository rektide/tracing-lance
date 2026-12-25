#![forbid(unsafe_code)]

//! Post-Graduation Matched-Byte Mixed-Schema Benchmark (`G8`).
//!
//! Exercises the graduated workspace crates directly (`trace-capture`,
//! `trace-lease`, `trace-driver`, `trace-arrow`, `trace-column`, `trace-lance`
//! on Lance `15.0.0`, `trace-clock-rdtsc`, `trace-cpu-hint`) under a single
//! mixed-schema HTTP workload carrying BOTH 5 promoted columns (`status`,
//! `latency_us`, `ok`, `route`, `user`) AND 3 nonempty typed `extra` fields
//! (`region = "us-east"`, `retries = 2_i64`, `trace_tag = "checkout"`) on every
//! request (`5` rows/request: `Open`, `Enter`, `Event`, `Exit`, `Close`).
//!
//! All comparisons run at a matched `~16 MiB` retained-byte buffer cap computed
//! from runtime-measured unit sizes, include full sink `close()` in confirmed
//! throughput timing, and verify persisted outputs through an independent
//! producer-free reader + [`trace_lance::try_decode_batches`].

use arrow_array::RecordBatch;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use std::{
    fs::{self, File, OpenOptions},
    hint::black_box,
    io::{self, Cursor, Read, Write},
    mem::size_of,
    path::{Path, PathBuf},
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{
    DeliveryPolicy as RowPolicy, RingweaveSubscriber, TracingLayer, TracingSite,
    reset_thread_cursor,
};
use trace_clock_rdtsc::RdtscClock;
use trace_column::{
    CapacityMode, DeliveryPolicy as ColPolicy, SoaColumnSpec, SoaTilePool, SoaTracingLayer,
    SoaTracingSubscriber, reset_thread_state, spawn_arrow_consumer,
};
use trace_driver::{AdaptiveBackoff, DriverHandle};
use trace_event::EventSlot;
use trace_lance::{
    LanceWalConfig, LanceWalReader, LanceWalWriter, NormalizedKind, TypedValue, dir_total_bytes,
    try_decode_batches,
};
use trace_lease::{Config as LeaseConfig, pool as lease_pool};
use tracing::dispatcher;
use tracing_subscriber::{Registry, layer::SubscriberExt};
use uuid::Uuid;

const TARGET_BUDGET_BYTES: usize = 16 * 1024 * 1024;
const ROW_BLOCK_DEPTH: usize = 1_024;
const ROW_SPILL_BYTES: usize = 64 * 1024;
const ROW_BLOCK_BYTES: usize = ROW_BLOCK_DEPTH * size_of::<EventSlot<TracingSite>>() + ROW_SPILL_BYTES;
const ROW_MAX_BLOCKS: usize = TARGET_BUDGET_BYTES / ROW_BLOCK_BYTES;

const THREADS: usize = 16;
const BATCH_SIZE: usize = 16_384;
// 16T * 6,554 reqs * 5 rows/req = 524,320 rows (~32 batches of 16,384 rows).
const REQS_PER_THREAD: usize = 6_554;
const ROWS_PER_REQ: usize = 5;

const ROUTES: [&str; 4] = [
    "/api/v1/orders",
    "/api/v1/payments/authorize",
    "/api/v1/inventory/reserve",
    "/api/v1/users/profile",
];
const USERS: [&str; 4] = ["user_10492", "user_88421", "user_55019", "user_33104"];

const EXPECTED_REGION: &str = "us-east";
const EXPECTED_RETRIES: i64 = 2;
const EXPECTED_TRACE_TAG: &str = "checkout";

fn row_promoted_keys() -> [KnownKey; 5] {
    [
        KnownKey::u64("status"),
        KnownKey::u64("latency_us"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
        KnownKey::dict_str("user"),
    ]
}

fn col_promoted_specs() -> [SoaColumnSpec; 5] {
    [
        SoaColumnSpec::u64("status"),
        SoaColumnSpec::u64("latency_us"),
        SoaColumnSpec::bool("ok"),
        SoaColumnSpec::utf8("route"),
        SoaColumnSpec::utf8("user"),
    ]
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

// ---------------------------------------------------------------------------
// RAII scratch directory strictly under `<repo_root>/.test-agent/trace-lance-bench/`
// ---------------------------------------------------------------------------

struct BenchScratchDir {
    path: PathBuf,
    parent_root: PathBuf,
}

impl BenchScratchDir {
    fn new(prefix: &str) -> io::Result<Self> {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let repo_root = manifest_dir
            .parent()
            .and_then(Path::parent)
            .unwrap_or(manifest_dir);
        let parent_root = repo_root.join(".test-agent").join("trace-lance-bench");
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let uid = Uuid::new_v4().simple().to_string();
        let path = parent_root.join(format!("{prefix}-{}-{n}-{}", std::process::id(), &uid[..8]));
        fs::create_dir_all(&path)?;
        Ok(Self { path, parent_root })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for BenchScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
        let _ = fs::remove_dir(&self.parent_root);
    }
}

// ---------------------------------------------------------------------------
// Self-contained framed + FNV-1a checksummed Arrow IPC WAL (Buffered / SyncData)
// ---------------------------------------------------------------------------

const IPC_MAGIC: [u8; 4] = *b"RWAL";
const IPC_HEADER_LEN: usize = 32;

#[derive(Clone, Copy)]
enum IpcSyncMode {
    Buffered,
    SyncData,
}

fn fnv1a_64(header_prefix_24: &[u8; 24], payload: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET_BASIS;
    for &b in header_prefix_24 {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    for &b in payload {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

struct IpcWalWriter {
    path: PathBuf,
    file: File,
    sync_mode: IpcSyncMode,
    entry_seq: u64,
    bytes_written: u64,
    scratch: Vec<u8>,
}

impl IpcWalWriter {
    fn create(path: PathBuf, sync_mode: IpcSyncMode) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)?;
        Ok(Self {
            path,
            file,
            sync_mode,
            entry_seq: 0,
            bytes_written: 0,
            scratch: Vec::with_capacity(256 * 1024),
        })
    }

    fn append_batches(&mut self, batches: &[RecordBatch]) -> io::Result<usize> {
        if batches.is_empty() {
            return Ok(0);
        }
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return Ok(0);
        }
        self.scratch.clear();
        {
            let mut writer = StreamWriter::try_new(&mut self.scratch, &batches[0].schema())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            for batch in batches {
                writer
                    .write(batch)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            }
            writer
                .finish()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        }
        self.entry_seq += 1;
        let payload_len = u32::try_from(self.scratch.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "IPC frame exceeds u32"))?;
        let mut prefix = [0u8; 24];
        prefix[0..4].copy_from_slice(&IPC_MAGIC);
        prefix[4..12].copy_from_slice(&1u64.to_le_bytes());
        prefix[12..20].copy_from_slice(&self.entry_seq.to_le_bytes());
        prefix[20..24].copy_from_slice(&payload_len.to_le_bytes());
        let checksum = fnv1a_64(&prefix, &self.scratch);

        let mut header = [0u8; IPC_HEADER_LEN];
        header[0..24].copy_from_slice(&prefix);
        header[24..32].copy_from_slice(&checksum.to_le_bytes());

        self.file.write_all(&header)?;
        self.file.write_all(&self.scratch)?;
        match self.sync_mode {
            IpcSyncMode::Buffered => self.file.flush()?,
            IpcSyncMode::SyncData => self.file.sync_data()?,
        }
        self.bytes_written += (IPC_HEADER_LEN + self.scratch.len()) as u64;
        Ok(rows)
    }

    fn close(mut self) -> io::Result<u64> {
        self.file.flush()?;
        if matches!(self.sync_mode, IpcSyncMode::SyncData) {
            self.file.sync_data()?;
        }
        drop(self.file);
        Ok(fs::metadata(&self.path)?.len())
    }
}

fn read_ipc_wal(path: &Path) -> io::Result<Vec<RecordBatch>> {
    let mut file = File::open(path)?;
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;

    let mut pos = 0usize;
    let mut batches = Vec::new();
    while pos < raw.len() {
        if raw.len() - pos < IPC_HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated IPC WAL header",
            ));
        }
        let header = &raw[pos..pos + IPC_HEADER_LEN];
        if header[0..4] != IPC_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bad IPC WAL magic",
            ));
        }
        let mut prefix = [0u8; 24];
        prefix.copy_from_slice(&header[0..24]);
        let payload_len = u32::from_le_bytes(header[20..24].try_into().unwrap()) as usize;
        let expected_sum = u64::from_le_bytes(header[24..32].try_into().unwrap());
        pos += IPC_HEADER_LEN;
        if raw.len() - pos < payload_len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated IPC WAL payload",
            ));
        }
        let payload = &raw[pos..pos + payload_len];
        let actual_sum = fnv1a_64(&prefix, payload);
        if actual_sum != expected_sum {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "IPC WAL checksum mismatch",
            ));
        }
        pos += payload_len;

        let reader = StreamReader::try_new(Cursor::new(payload), None)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        for batch in reader {
            batches.push(batch.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?);
        }
    }
    Ok(batches)
}

// ---------------------------------------------------------------------------
// Mixed-schema workload + pacing helper
// ---------------------------------------------------------------------------

#[inline]
fn spin_work(dur: Duration) {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        std::hint::spin_loop();
    }
}

fn emit_mixed_http_requests(iters: usize, pace_every: Option<(usize, Duration)>) {
    for i in 0..iters {
        let route = ROUTES[i & 3];
        let user = USERS[(i >> 2) & 3];
        let lat = 15 + ((i as u64) & 511);
        let span = tracing::info_span!("http_req", route = route, status = 200_u64);
        let _g = span.enter();
        tracing::info!(
            status = 200_u64,
            latency_us = lat,
            ok = true,
            route = route,
            user = user,
            region = EXPECTED_REGION,
            retries = EXPECTED_RETRIES,
            trace_tag = EXPECTED_TRACE_TAG,
        );
        if let Some((every, dur)) = pace_every
            && (i + 1) % every == 0
        {
            spin_work(dur);
        }
    }
}

// ---------------------------------------------------------------------------
// Runtime Column tile size calibration
// ---------------------------------------------------------------------------

struct BudgetCalibration {
    cpus: usize,
    row_block_bytes: usize,
    row_max_blocks: usize,
    col_empty_tile_bytes: usize,
    col_populated_tile_bytes: usize,
    col_max_tiles: usize,
}

fn calibrate_matched_budgets(clock: RdtscClock) -> BudgetCalibration {
    let cpus = trace_cpu_hint::possible_cpus();
    let specs = col_promoted_specs();

    // 1. Measure fresh (empty) tile resident bytes.
    let col_empty_tile_bytes = {
        let pool = SoaTilePool::with_columns(
            &specs,
            1,
            1,
            CapacityMode::Capped(2),
            ColPolicy::Authoritative,
        );
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(sub);
        reset_thread_state();
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 200_u64);
        });
        reset_thread_state();
        pool.flush_and_close();
        let tile = pool.recv_tile().expect("empty-probe tile");
        tile.resident_bytes()
    };

    // 2. Measure steady-state resident bytes of a full 1,024-row mixed-schema tile.
    let col_populated_tile_bytes = {
        let pool = SoaTilePool::with_columns(
            &specs,
            1,
            1,
            CapacityMode::Capped(4),
            ColPolicy::Authoritative,
        );
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(sub);
        reset_thread_state();
        dispatcher::with_default(&dispatch, || {
            // 205 requests * 5 rows = 1,025 rows -> seals one full 1,024-row tile.
            emit_mixed_http_requests(205, None);
        });
        reset_thread_state();
        pool.flush_and_close();
        let tile = pool.recv_tile().expect("populated-probe full tile");
        assert_eq!(tile.len(), trace_column::TILE_ROWS);
        tile.resident_bytes()
    };

    let col_max_tiles = (TARGET_BUDGET_BYTES / col_populated_tile_bytes).max(cpus + 16);

    BudgetCalibration {
        cpus,
        row_block_bytes: ROW_BLOCK_BYTES,
        row_max_blocks: ROW_MAX_BLOCKS,
        col_empty_tile_bytes,
        col_populated_tile_bytes,
        col_max_tiles,
    }
}

// ---------------------------------------------------------------------------
// GroupFlusher for Column sinks
// ---------------------------------------------------------------------------

struct GroupFlusher<F: FnMut(Vec<RecordBatch>)> {
    target_rows: usize,
    max_pinned_batches: usize,
    pending: Vec<RecordBatch>,
    pending_rows: usize,
    flushes: Arc<AtomicUsize>,
    total_rows: Arc<AtomicUsize>,
    flush_fn: F,
}

impl<F: FnMut(Vec<RecordBatch>)> GroupFlusher<F> {
    fn new(
        target_rows: usize,
        max_pinned_batches: usize,
        flushes: Arc<AtomicUsize>,
        total_rows: Arc<AtomicUsize>,
        flush_fn: F,
    ) -> Self {
        Self {
            target_rows,
            max_pinned_batches: max_pinned_batches.max(1),
            pending: Vec::new(),
            pending_rows: 0,
            flushes,
            total_rows,
            flush_fn,
        }
    }

    fn push(&mut self, batch: RecordBatch) {
        let n = batch.num_rows();
        self.pending_rows += n;
        self.pending.push(batch);
        if self.pending_rows >= self.target_rows || self.pending.len() >= self.max_pinned_batches {
            self.flush_now();
        }
    }

    fn flush_now(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let batch_vec = std::mem::take(&mut self.pending);
        let rows = self.pending_rows;
        self.pending_rows = 0;
        (self.flush_fn)(batch_vec);
        self.flushes.fetch_add(1, Ordering::Relaxed);
        self.total_rows.fetch_add(rows, Ordering::Relaxed);
    }
}

impl<F: FnMut(Vec<RecordBatch>)> Drop for GroupFlusher<F> {
    fn drop(&mut self) {
        self.flush_now();
    }
}

// ---------------------------------------------------------------------------
// Independent producer-free decode verification
// ---------------------------------------------------------------------------

struct DecodeReport {
    rows_decoded: usize,
    events_verified: usize,
    decode_m_rows_s: f64,
}

fn verify_decoded_mixed_batches(
    batches: &[RecordBatch],
    expected_rows: usize,
    expected_events: usize,
) -> (usize, usize) {
    let obs = try_decode_batches(batches).expect("try_decode_batches must succeed");
    assert_eq!(
        obs.len(),
        expected_rows,
        "decoded row count mismatch (got {}, expected {})",
        obs.len(),
        expected_rows
    );
    let mut events_verified = 0usize;
    for row in &obs {
        if row.kind == NormalizedKind::Event {
            assert_eq!(
                row.field("status"),
                Some(&TypedValue::U64(200)),
                "promoted status mismatch"
            );
            assert_eq!(
                row.field("ok"),
                Some(&TypedValue::Bool(true)),
                "promoted ok mismatch"
            );
            assert_eq!(
                row.field("retries"),
                Some(&TypedValue::I64(EXPECTED_RETRIES)),
                "typed extra retries mismatch"
            );
            assert_eq!(
                row.field("region"),
                Some(&TypedValue::Str(EXPECTED_REGION.to_owned())),
                "typed extra region mismatch"
            );
            assert_eq!(
                row.field("trace_tag"),
                Some(&TypedValue::Str(EXPECTED_TRACE_TAG.to_owned())),
                "typed extra trace_tag mismatch"
            );
            events_verified += 1;
        }
    }
    assert_eq!(
        events_verified, expected_events,
        "decoded event count mismatch (got {}, expected {})",
        events_verified, expected_events
    );
    (obs.len(), events_verified)
}

fn verify_ipc_sink(path: &Path, expected_rows: usize, expected_events: usize) -> DecodeReport {
    let t0 = Instant::now();
    let batches = read_ipc_wal(path).expect("independent IPC WAL readback");
    let (rows_decoded, events_verified) =
        verify_decoded_mixed_batches(&batches, expected_rows, expected_events);
    let elapsed_s = t0.elapsed().as_secs_f64();
    DecodeReport {
        rows_decoded,
        events_verified,
        decode_m_rows_s: (rows_decoded as f64) / (elapsed_s * 1_000_000.0),
    }
}

fn verify_lance_sink(
    rt: &tokio::runtime::Runtime,
    dir: &Path,
    expected_rows: usize,
    expected_events: usize,
) -> DecodeReport {
    let t0 = Instant::now();
    let replay = rt.block_on(async {
        let reader = LanceWalReader::open(dir)
            .await
            .expect("open independent LanceWalReader");
        reader
            .replay_from(None)
            .await
            .expect("replay Lance WAL from start")
    });
    assert_eq!(
        replay.recovered_rows, expected_rows,
        "LanceWalReader recovered row count mismatch"
    );
    let (rows_decoded, events_verified) =
        verify_decoded_mixed_batches(&replay.batches, expected_rows, expected_events);
    let elapsed_s = t0.elapsed().as_secs_f64();
    DecodeReport {
        rows_decoded,
        events_verified,
        decode_m_rows_s: (rows_decoded as f64) / (elapsed_s * 1_000_000.0),
    }
}

// ---------------------------------------------------------------------------
// Runner configurations & results
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum FrontendKind {
    RowLayer,
    RowSubscriber,
    ColLayer,
    ColSubscriber,
}

impl FrontendKind {
    fn label(self) -> &'static str {
        match self {
            Self::RowLayer => "Row (TracingLayer+Reg)",
            Self::RowSubscriber => "Row (RingweaveSub)",
            Self::ColLayer => "Col (SoaLayer+Reg)",
            Self::ColSubscriber => "Col (SoaSub)",
        }
    }
}

#[derive(Clone, Copy)]
enum SinkKind {
    Null,
    IpcBuffered,
    IpcSyncData,
    LanceWalOnly,
    LanceMemTable,
}

impl SinkKind {
    fn label(self) -> &'static str {
        match self {
            Self::Null => "Null (in-mem ceiling)",
            Self::IpcBuffered => "IPC WAL (Buffered)",
            Self::IpcSyncData => "IPC WAL (SyncData)",
            Self::LanceWalOnly => "Lance 15 (WAL-only)",
            Self::LanceMemTable => "Lance 15 (MemTable)",
        }
    }
}

struct BenchResult {
    assembly: &'static str,
    sink: &'static str,
    offered_rows: usize,
    confirmed_rows: usize,
    dropped_rows: u64,
    emit_ms: f64,
    e2e_close_ms: f64,
    confirmed_m_rows_s: f64,
    wal_bytes_per_row: f64,
    peak_buf_mib: f64,
    peak_units: usize,
    cap_units: usize,
    decode: Option<DecodeReport>,
}

#[derive(Clone, Copy)]
struct RunSpec {
    frontend: FrontendKind,
    sink_kind: SinkKind,
    reqs_per_thread: usize,
    pace_every: Option<(usize, Duration)>,
    verify_decode: bool,
}

fn run_row_bench(
    rt: &tokio::runtime::Runtime,
    clock: RdtscClock,
    cal: &BudgetCalibration,
    policy: RowPolicy,
    spec: RunSpec,
) -> BenchResult {
    let RunSpec {
        frontend,
        sink_kind,
        reqs_per_thread,
        pace_every,
        verify_decode,
    } = spec;
    let tmp = BenchScratchDir::new("row").expect("create bench scratch dir");
    let cfg = LeaseConfig {
        initial_blocks: 32,
        max_blocks: cal.row_max_blocks,
        depth: ROW_BLOCK_DEPTH,
        spill_bytes_per_block: ROW_SPILL_BYTES,
        pressure_watermark: 4,
        idle_recall_sweeps: 32,
    };
    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
    let known = row_promoted_keys();

    let rows_out = Arc::new(AtomicUsize::new(0));
    let rows_bg = Arc::clone(&rows_out);

    let ipc_holder: Arc<Mutex<Option<IpcWalWriter>>> = Arc::new(Mutex::new(None));
    let lance_holder: Arc<Mutex<Option<LanceWalWriter>>> = Arc::new(Mutex::new(None));
    let ipc_path = tmp.path().join("wal.ipc");

    let on_batch: Box<dyn FnMut(RecordBatch) + Send> = match sink_kind {
        SinkKind::Null => Box::new(move |batch: RecordBatch| {
            rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
            black_box(batch.num_rows());
        }),
        SinkKind::IpcBuffered | SinkKind::IpcSyncData => {
            let mode = if matches!(sink_kind, SinkKind::IpcBuffered) {
                IpcSyncMode::Buffered
            } else {
                IpcSyncMode::SyncData
            };
            let w = IpcWalWriter::create(ipc_path.clone(), mode).expect("create IPC WAL");
            *ipc_holder.lock().unwrap() = Some(w);
            let holder_bg = Arc::clone(&ipc_holder);
            Box::new(move |batch: RecordBatch| {
                let mut g = holder_bg.lock().unwrap();
                let w = g.as_mut().unwrap();
                let n = w.append_batches(&[batch]).expect("append IPC WAL");
                rows_bg.fetch_add(n, Ordering::Relaxed);
            })
        }
        SinkKind::LanceWalOnly | SinkKind::LanceMemTable => {
            let schema = ArrowProcessor::new(&known, BATCH_SIZE, |_| {})
                .schema()
                .clone();
            let lcfg = LanceWalConfig {
                enable_memtable: matches!(sink_kind, SinkKind::LanceMemTable),
                max_memtable_rows: 10_000_000,
                max_memtable_size: 256 * 1024 * 1024,
                max_unflushed_memtable_bytes: 1024 * 1024 * 1024,
                max_wal_buffer_size: 1,
                max_wal_flush_interval: Duration::from_millis(5),
                ..LanceWalConfig::default()
            };
            let w = rt
                .block_on(LanceWalWriter::open(tmp.path(), "bench-row", schema, lcfg))
                .expect("open Row LanceWalWriter");
            *lance_holder.lock().unwrap() = Some(w);
            let holder_bg = Arc::clone(&lance_holder);
            let handle = rt.handle().clone();
            Box::new(move |batch: RecordBatch| {
                let mut g = holder_bg.lock().unwrap();
                let w = g.as_mut().unwrap();
                let r = handle
                    .block_on(w.put_batch(batch))
                    .expect("put Row batch to Lance WAL");
                rows_bg.fetch_add(r.rows_in_entry, Ordering::Relaxed);
            })
        }
    };

    let proc = ArrowProcessor::new(&known, BATCH_SIZE, on_batch);
    let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1_024);

    let (dispatch, drops) = match frontend {
        FrontendKind::RowLayer => {
            let layer = TracingLayer::single(Arc::clone(&pool), clock, policy, false);
            let drops = layer.drop_stats();
            let sub = Registry::default().with(layer);
            (dispatcher::Dispatch::new(sub), drops)
        }
        FrontendKind::RowSubscriber => {
            let sub = RingweaveSubscriber::new(Arc::clone(&pool), clock, policy);
            let drops = Arc::clone(sub.drops());
            (dispatcher::Dispatch::new(sub), drops)
        }
        _ => unreachable!("run_row_bench called with Column frontend"),
    };

    let barrier = Arc::new(Barrier::new(THREADS + 1));
    let mut handles = Vec::with_capacity(THREADS);
    for _ in 0..THREADS {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_cursor();
            b.wait();
            dispatcher::with_default(&d, || emit_mixed_http_requests(reqs_per_thread, pace_every));
            reset_thread_cursor();
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let emit_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    drop(driver.shutdown());

    // Timing strictly INCLUDES full sink close()!
    let wal_bytes: u64 = match sink_kind {
        SinkKind::Null => 0,
        SinkKind::IpcBuffered | SinkKind::IpcSyncData => {
            let w = ipc_holder.lock().unwrap().take().unwrap();
            w.close().expect("close IPC WAL")
        }
        SinkKind::LanceWalOnly | SinkKind::LanceMemTable => {
            let w = lance_holder.lock().unwrap().take().unwrap();
            rt.block_on(w.close()).expect("close Row LanceWalWriter");
            dir_total_bytes(&tmp.path().join("_mem_wal")).expect("measure Lance WAL bytes")
        }
    };
    let e2e_close_s = t0.elapsed().as_secs_f64();
    let e2e_close_ms = e2e_close_s * 1_000.0;

    let offered_rows = THREADS * reqs_per_thread * ROWS_PER_REQ;
    let confirmed_rows = rows_out.load(Ordering::Relaxed);
    let dropped_rows = drops.total_dropped();
    if matches!(policy, RowPolicy::Authoritative) {
        assert_eq!(dropped_rows, 0, "Authoritative Row bench must have 0 drops");
        assert_eq!(
            confirmed_rows, offered_rows,
            "Authoritative Row bench must confirm all offered rows"
        );
    }

    let peak_units = pool.allocated_blocks();
    let peak_buf_mib = mib(peak_units * cal.row_block_bytes);

    let decode = if verify_decode {
        let expected_events = THREADS * reqs_per_thread;
        match sink_kind {
            SinkKind::Null => None,
            SinkKind::IpcBuffered | SinkKind::IpcSyncData => {
                Some(verify_ipc_sink(&ipc_path, confirmed_rows, expected_events))
            }
            SinkKind::LanceWalOnly | SinkKind::LanceMemTable => Some(verify_lance_sink(
                rt,
                tmp.path(),
                confirmed_rows,
                expected_events,
            )),
        }
    } else if matches!(sink_kind, SinkKind::LanceWalOnly | SinkKind::LanceMemTable) {
        // Part C: still verify zero silent loss of admitted rows on disk!
        let replay = rt.block_on(async {
            let r = LanceWalReader::open(tmp.path())
                .await
                .expect("open Part C LanceWalReader");
            r.replay_from(None).await.expect("replay Part C Lance WAL")
        });
        assert_eq!(
            replay.recovered_rows, confirmed_rows,
            "Part C Row Lance WAL replay row count mismatch"
        );
        None
    } else {
        None
    };

    BenchResult {
        assembly: frontend.label(),
        sink: sink_kind.label(),
        offered_rows,
        confirmed_rows,
        dropped_rows,
        emit_ms,
        e2e_close_ms,
        confirmed_m_rows_s: (confirmed_rows as f64) / (e2e_close_s * 1_000_000.0),
        wal_bytes_per_row: wal_bytes as f64 / confirmed_rows.max(1) as f64,
        peak_buf_mib,
        peak_units,
        cap_units: cal.row_max_blocks,
        decode,
    }
}

fn run_column_bench(
    rt: &tokio::runtime::Runtime,
    clock: RdtscClock,
    cal: &BudgetCalibration,
    policy: ColPolicy,
    spec: RunSpec,
) -> BenchResult {
    let RunSpec {
        frontend,
        sink_kind,
        reqs_per_thread,
        pace_every,
        verify_decode,
    } = spec;
    let tmp = BenchScratchDir::new("col").expect("create bench scratch dir");
    let specs = col_promoted_specs();
    let initial_tiles = (cal.cpus + 8).min(cal.col_max_tiles);
    let pool = SoaTilePool::with_columns(
        &specs,
        cal.cpus,
        initial_tiles,
        CapacityMode::Capped(cal.col_max_tiles),
        policy,
    );

    let rows_out = Arc::new(AtomicUsize::new(0));
    let flushes_out = Arc::new(AtomicUsize::new(0));
    let rows_bg = Arc::clone(&rows_out);
    let flushes_bg = Arc::clone(&flushes_out);

    let ipc_holder: Arc<Mutex<Option<IpcWalWriter>>> = Arc::new(Mutex::new(None));
    let lance_holder: Arc<Mutex<Option<LanceWalWriter>>> = Arc::new(Mutex::new(None));
    let ipc_path = tmp.path().join("wal.ipc");

    // Cap pinned zero-copy batches at 16 tiles (= 16,384 rows, well below
    // `col_max_tiles - cpus`) so Authoritative emitters never deadlock on pins.
    let max_pinned = (cal.col_max_tiles.saturating_sub(cal.cpus) / 3).clamp(4, 16);

    let consumer = match sink_kind {
        SinkKind::Null => {
            let mut grouper =
                GroupFlusher::new(BATCH_SIZE, max_pinned, flushes_bg, rows_bg, |batches| {
                    black_box(batches.len());
                });
            spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
                grouper.push(batch);
            })
        }
        SinkKind::IpcBuffered | SinkKind::IpcSyncData => {
            let mode = if matches!(sink_kind, SinkKind::IpcBuffered) {
                IpcSyncMode::Buffered
            } else {
                IpcSyncMode::SyncData
            };
            let w = IpcWalWriter::create(ipc_path.clone(), mode).expect("create IPC WAL");
            *ipc_holder.lock().unwrap() = Some(w);
            let holder_bg = Arc::clone(&ipc_holder);
            let mut grouper =
                GroupFlusher::new(BATCH_SIZE, max_pinned, flushes_bg, rows_bg, move |batches| {
                    let mut g = holder_bg.lock().unwrap();
                    let w = g.as_mut().unwrap();
                    let _ = w.append_batches(&batches).expect("append Column IPC WAL");
                });
            spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
                grouper.push(batch);
            })
        }
        SinkKind::LanceWalOnly | SinkKind::LanceMemTable => {
            let enable_memtable = matches!(sink_kind, SinkKind::LanceMemTable);
            let schema = pool.schema().clone();
            let lcfg = LanceWalConfig {
                enable_memtable,
                max_memtable_rows: 10_000_000,
                max_memtable_size: 256 * 1024 * 1024,
                max_unflushed_memtable_bytes: 1024 * 1024 * 1024,
                max_wal_buffer_size: 1,
                max_wal_flush_interval: Duration::from_millis(5),
                ..LanceWalConfig::default()
            };
            let w = rt
                .block_on(LanceWalWriter::open(tmp.path(), "bench-col", schema, lcfg))
                .expect("open Column LanceWalWriter");
            *lance_holder.lock().unwrap() = Some(w);
            let holder_bg = Arc::clone(&lance_holder);
            let handle = rt.handle().clone();
            let mut grouper =
                GroupFlusher::new(BATCH_SIZE, max_pinned, flushes_bg, rows_bg, move |batches| {
                    let mut g = holder_bg.lock().unwrap();
                    let w = g.as_mut().unwrap();
                    if enable_memtable {
                        if batches.len() == 1 {
                            handle
                                .block_on(w.put_detached_batch(&batches[0]))
                                .expect("put_detached_batch to Lance MemTable");
                        } else {
                            handle
                                .block_on(w.put_detached_batches(&batches))
                                .expect("put_detached_batches to Lance MemTable");
                        }
                    } else {
                        handle
                            .block_on(w.put_batches(batches))
                            .expect("put_batches zero-copy to Lance WAL");
                    }
                });
            spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
                grouper.push(batch);
            })
        }
    };

    let dispatch = match frontend {
        FrontendKind::ColLayer => {
            let layer = SoaTracingLayer::new(Arc::clone(&pool), clock, false);
            let sub = Registry::default().with(layer);
            dispatcher::Dispatch::new(sub)
        }
        FrontendKind::ColSubscriber => {
            let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
            dispatcher::Dispatch::new(sub)
        }
        _ => unreachable!("run_column_bench called with Row frontend"),
    };

    let barrier = Arc::new(Barrier::new(THREADS + 1));
    let mut handles = Vec::with_capacity(THREADS);
    for _ in 0..THREADS {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_state();
            b.wait();
            dispatcher::with_default(&d, || emit_mixed_http_requests(reqs_per_thread, pace_every));
            reset_thread_state();
        }));
    }

    barrier.wait();
    let t0 = Instant::now();
    for h in handles {
        h.join().unwrap();
    }
    let emit_ms = t0.elapsed().as_secs_f64() * 1_000.0;
    pool.flush_and_close();
    let _stats = consumer.join().expect("join Column Arrow consumer");

    // Verify BEFORE sink close() that ZERO TileGuards remain pinned (even with MemTable!).
    assert_eq!(
        pool.in_flight_batches(),
        0,
        "all SoaTilePool TileGuards must be recycled before sink close()"
    );

    // Timing strictly INCLUDES full sink close()!
    let wal_bytes: u64 = match sink_kind {
        SinkKind::Null => 0,
        SinkKind::IpcBuffered | SinkKind::IpcSyncData => {
            let w = ipc_holder.lock().unwrap().take().unwrap();
            w.close().expect("close Column IPC WAL")
        }
        SinkKind::LanceWalOnly | SinkKind::LanceMemTable => {
            let w = lance_holder.lock().unwrap().take().unwrap();
            rt.block_on(w.close()).expect("close Column LanceWalWriter");
            dir_total_bytes(&tmp.path().join("_mem_wal")).expect("measure Lance WAL bytes")
        }
    };
    let e2e_close_s = t0.elapsed().as_secs_f64();
    let e2e_close_ms = e2e_close_s * 1_000.0;

    let offered_rows = THREADS * reqs_per_thread * ROWS_PER_REQ;
    let confirmed_rows = rows_out.load(Ordering::Relaxed);
    let dropped_rows = pool.dropped_events();
    if matches!(policy, ColPolicy::Authoritative) {
        assert_eq!(
            dropped_rows, 0,
            "Authoritative Column bench must have 0 drops"
        );
        assert_eq!(
            confirmed_rows, offered_rows,
            "Authoritative Column bench must confirm all offered rows"
        );
    }

    let peak_units = pool.allocated_tiles();
    let peak_buf_mib = mib(peak_units * cal.col_populated_tile_bytes);

    let decode = if verify_decode {
        let expected_events = THREADS * reqs_per_thread;
        match sink_kind {
            SinkKind::Null => None,
            SinkKind::IpcBuffered | SinkKind::IpcSyncData => {
                Some(verify_ipc_sink(&ipc_path, confirmed_rows, expected_events))
            }
            SinkKind::LanceWalOnly | SinkKind::LanceMemTable => Some(verify_lance_sink(
                rt,
                tmp.path(),
                confirmed_rows,
                expected_events,
            )),
        }
    } else if matches!(sink_kind, SinkKind::LanceWalOnly | SinkKind::LanceMemTable) {
        let replay = rt.block_on(async {
            let r = LanceWalReader::open(tmp.path())
                .await
                .expect("open Part C Column LanceWalReader");
            r.replay_from(None)
                .await
                .expect("replay Part C Column Lance WAL")
        });
        assert_eq!(
            replay.recovered_rows, confirmed_rows,
            "Part C Column Lance WAL replay row count mismatch"
        );
        None
    } else {
        None
    };

    let assembly = if matches!(sink_kind, SinkKind::LanceMemTable)
        && matches!(frontend, FrontendKind::ColSubscriber)
    {
        "Col (SoaSub+detach)"
    } else {
        frontend.label()
    };

    BenchResult {
        assembly,
        sink: sink_kind.label(),
        offered_rows,
        confirmed_rows,
        dropped_rows,
        emit_ms,
        e2e_close_ms,
        confirmed_m_rows_s: (confirmed_rows as f64) / (e2e_close_s * 1_000_000.0),
        wal_bytes_per_row: wal_bytes as f64 / confirmed_rows.max(1) as f64,
        peak_buf_mib,
        peak_units,
        cap_units: cal.col_max_tiles,
        decode,
    }
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let clock = RdtscClock::new();
    let cal = calibrate_matched_budgets(clock);

    println!("=== Post-Graduation Matched-Byte Mixed-Schema Benchmark (G8) ===");
    println!(
        "Host logical CPUs: {} | Emitters: {}T | Batch: {} rows | Offered: {} rows/run ({} reqs/T x {} rows/req)",
        cal.cpus,
        THREADS,
        BATCH_SIZE,
        THREADS * REQS_PER_THREAD * ROWS_PER_REQ,
        REQS_PER_THREAD,
        ROWS_PER_REQ,
    );
    println!(
        "Mixed Schema: 5 promoted (status, latency_us, ok, route, user) + 3 typed extra (region=\"us-east\", retries=2i64, trace_tag=\"checkout\")"
    );
    println!(
        "Matched ~16 MiB Budget Calibration:\n  Row: {} B/block ({:.1} KiB: {}x{}B slots + {} KiB spill) x {} max_blocks = {:.2} MiB cap\n  Col: {} B/tile empty, {} B/tile populated ({:.1} KiB) x {} max_tiles = {:.2} MiB cap",
        cal.row_block_bytes,
        cal.row_block_bytes as f64 / 1024.0,
        ROW_BLOCK_DEPTH,
        size_of::<EventSlot<TracingSite>>(),
        ROW_SPILL_BYTES / 1024,
        cal.row_max_blocks,
        mib(cal.row_max_blocks * cal.row_block_bytes),
        cal.col_empty_tile_bytes,
        cal.col_populated_tile_bytes,
        cal.col_populated_tile_bytes as f64 / 1024.0,
        cal.col_max_tiles,
        mib(cal.col_max_tiles * cal.col_populated_tile_bytes),
    );

    // -----------------------------------------------------------------------
    // Part A: Layer vs. Direct Subscriber Mixed-Schema In-Memory Ceiling
    // -----------------------------------------------------------------------
    println!("\n## Part A: Layer vs. Direct Subscriber Mixed-Schema In-Memory Ceiling (16T, 16,384 batch, Authoritative, Null)");
    println!(
        "| {:<24} | {:>11} | {:>9} | {:>12} | {:>14} | {:>13} |",
        "Assembly", "Conf M r/s", "emit ms", "e2e+close ms", "Peak Buf MiB", "Units (pk/cap)"
    );
    println!(
        "|{:-<26}|{:-<13}|{:-<11}|{:-<14}|{:-<16}|{:-<15}|",
        "", "", "", "", "", ""
    );

    let part_a = [
        run_row_bench(
            &rt,
            clock,
            &cal,
            RowPolicy::Authoritative,
            RunSpec {
                frontend: FrontendKind::RowLayer,
                sink_kind: SinkKind::Null,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: None,
                verify_decode: false,
            },
        ),
        run_row_bench(
            &rt,
            clock,
            &cal,
            RowPolicy::Authoritative,
            RunSpec {
                frontend: FrontendKind::RowSubscriber,
                sink_kind: SinkKind::Null,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: None,
                verify_decode: false,
            },
        ),
        run_column_bench(
            &rt,
            clock,
            &cal,
            ColPolicy::Authoritative,
            RunSpec {
                frontend: FrontendKind::ColLayer,
                sink_kind: SinkKind::Null,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: None,
                verify_decode: false,
            },
        ),
        run_column_bench(
            &rt,
            clock,
            &cal,
            ColPolicy::Authoritative,
            RunSpec {
                frontend: FrontendKind::ColSubscriber,
                sink_kind: SinkKind::Null,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: None,
                verify_decode: false,
            },
        ),
    ];
    for r in &part_a {
        println!(
            "| {:<24} | {:>11.2} | {:>9.1} | {:>12.1} | {:>14.2} | {:>6}/{:<6} |",
            r.assembly,
            r.confirmed_m_rows_s,
            r.emit_ms,
            r.e2e_close_ms,
            r.peak_buf_mib,
            r.peak_units,
            r.cap_units,
        );
        let _ = io::stdout().flush();
    }

    // -----------------------------------------------------------------------
    // Part B: Streaming vs. Retaining & Buffered vs. Synced Sinks (+ Decode!)
    // -----------------------------------------------------------------------
    println!("\n## Part B: Streaming vs. Retaining & Buffered vs. Synced Sinks (16T, 16,384 batch, Authoritative, incl. sink close() + independent decode)");
    println!(
        "| {:<21} | {:<21} | {:>10} | {:>8} | {:>12} | {:>9} | {:>12} | {:>11} | {:<15} |",
        "Assembly",
        "Sink",
        "Conf M r/s",
        "emit ms",
        "e2e+close ms",
        "WAL B/row",
        "Peak Buf MiB",
        "Dec M r/s",
        "Decode Check"
    );
    println!(
        "|{:-<23}|{:-<23}|{:-<12}|{:-<10}|{:-<14}|{:-<11}|{:-<14}|{:-<13}|{:-<17}|",
        "", "", "", "", "", "", "", "", ""
    );

    let sinks = [
        SinkKind::Null,
        SinkKind::IpcBuffered,
        SinkKind::IpcSyncData,
        SinkKind::LanceWalOnly,
        SinkKind::LanceMemTable,
    ];
    for sink in sinks {
        let row_r = run_row_bench(
            &rt,
            clock,
            &cal,
            RowPolicy::Authoritative,
            RunSpec {
                frontend: FrontendKind::RowSubscriber,
                sink_kind: sink,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: None,
                verify_decode: true,
            },
        );
        print_part_b_row(&row_r);

        let col_r = run_column_bench(
            &rt,
            clock,
            &cal,
            ColPolicy::Authoritative,
            RunSpec {
                frontend: FrontendKind::ColSubscriber,
                sink_kind: sink,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: None,
                verify_decode: true,
            },
        );
        print_part_b_row(&col_r);
    }

    // -----------------------------------------------------------------------
    // Part C: Paced vs. Unpaced Emitters (Observability -> Streaming Lance WAL)
    // -----------------------------------------------------------------------
    println!("\n## Part C: Paced vs. Unpaced Emitters (Observability, 16T, ~16 MiB cap -> Streaming Lance 15 WAL-only)");
    println!(
        "| {:<24} | {:<21} | {:>17} | {:>7} | {:>10} | {:>12} | {:<12} |",
        "Workload",
        "Assembly",
        "Admitted/Dropped",
        "Drop %",
        "Conf M r/s",
        "Peak Buf MiB",
        "Replay Check"
    );
    println!(
        "|{:-<26}|{:-<23}|{:-<19}|{:-<9}|{:-<12}|{:-<14}|{:-<14}|",
        "", "", "", "", "", "", ""
    );

    let workloads: [(&str, Option<(usize, Duration)>); 2] = [
        ("Unpaced tight burst", None),
        (
            "Paced (50us / 10 reqs)",
            Some((10, Duration::from_micros(50))),
        ),
    ];

    for (wlabel, pace) in workloads {
        let row_c = run_row_bench(
            &rt,
            clock,
            &cal,
            RowPolicy::Observability,
            RunSpec {
                frontend: FrontendKind::RowSubscriber,
                sink_kind: SinkKind::LanceWalOnly,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: pace,
                verify_decode: false,
            },
        );
        print_part_c_row(wlabel, &row_c);

        let col_c = run_column_bench(
            &rt,
            clock,
            &cal,
            ColPolicy::Observability,
            RunSpec {
                frontend: FrontendKind::ColSubscriber,
                sink_kind: SinkKind::LanceWalOnly,
                reqs_per_thread: REQS_PER_THREAD,
                pace_every: pace,
                verify_decode: false,
            },
        );
        print_part_c_row(wlabel, &col_c);
    }
}

fn print_part_b_row(r: &BenchResult) {
    let (dec_rate, dec_check) = match &r.decode {
        Some(d) => (
            format!("{:>11.2}", d.decode_m_rows_s),
            format!("PASS ({}/{}ev)", d.rows_decoded, d.events_verified),
        ),
        None => ("        n/a".to_owned(), "n/a (in-mem)".to_owned()),
    };
    println!(
        "| {:<21} | {:<21} | {:>10.2} | {:>8.1} | {:>12.1} | {:>9.1} | {:>12.2} | {} | {:<15} |",
        r.assembly,
        r.sink,
        r.confirmed_m_rows_s,
        r.emit_ms,
        r.e2e_close_ms,
        r.wal_bytes_per_row,
        r.peak_buf_mib,
        dec_rate,
        dec_check,
    );
    let _ = io::stdout().flush();
}

fn print_part_c_row(workload: &str, r: &BenchResult) {
    let drop_pct = (r.dropped_rows as f64) * 100.0 / (r.offered_rows.max(1) as f64);
    let adm_drop = format!("{}/{}", r.confirmed_rows, r.dropped_rows);
    println!(
        "| {:<24} | {:<21} | {:>17} | {:>6.2}% | {:>10.2} | {:>12.2} | {:<12} |",
        workload,
        r.assembly,
        adm_drop,
        drop_pct,
        r.confirmed_m_rows_s,
        r.peak_buf_mib,
        "PASS (exact)",
    );
    let _ = io::stdout().flush();
}
