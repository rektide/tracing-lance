#![deny(unsafe_code)]

//! Truth-telling Storage vs. Collection Benchmark (`examples/bench.rs`).
//!
//! Part 1: Small idle flushes (`1` row/flush and `16` rows/flush) comparing:
//!   - Arrow IPC WAL (`Buffered` — OS page cache)
//!   - Arrow IPC WAL (`SyncData` — real `fdatasync`)
//!   - Real Lance `14.0.3` MemWAL (`ShardWriter::put`)
//!
//! Quantifying real small-file WAL amplification (bytes/row & µs/flush).
//!
//! Part 2: Production batch sizes (`1,024` and `16,384` rows/batch, 16T emitters)
//! comparing graduated Row (`RingweaveSubscriber + trace-lease + ArrowProcessor`)
//! vs. Column (`SoaTracingSubscriber + SoaTilePool`) under equal backpressure
//! capacity (`max_blocks = 256` vs. `max_tiles = cpus + 256`) across five real sinks:
//!   1. In-memory null sink (collection + Arrow build ceiling)
//!   2. Arrow IPC WAL (`Buffered` — page cache)
//!   3. Arrow IPC WAL (`SyncData` — real `fdatasync` durability)
//!   4. Real Lance `14.0.3` MemWAL pure WAL (`enable_memtable = false`, zero-copy)
//!   5. Real Lance `14.0.3` MemWAL + live MemTable (`enable_memtable = true`,
//!      explicit buffer detach on Column so MemTable cannot pin `SoaTilePool` tiles)

use arrow_array::{ArrayRef, RecordBatch, make_array};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_data::ArrayData;
use durable_wal_replay::{
    TempScratchDir, http_known_keys,
    ipc_wal::{IpcWalWriter, SyncMode},
    lance_wal::{LanceWalConfig, LanceWalWriter, dir_total_bytes},
};
use per_cpu_soa_pipeline::{
    DeliveryPolicy as ColPolicy, SoaTilePool, SoaTracingSubscriber, num_logical_cpus,
    reset_thread_state, spawn_arrow_consumer,
};
use std::{
    hint::black_box,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::ArrowProcessor;
use trace_capture::{
    DeliveryPolicy as RowPolicy, RingweaveSubscriber, TracingSite, reset_thread_cursor,
};
use trace_clock_rdtsc::RdtscClock;
use trace_driver::{AdaptiveBackoff, DriverHandle};
use trace_event::{DirectSite, EventSlot, Kind, NoClock, ScalarTag, direct_event_2};
use trace_lease::{Config as LeaseConfig, Processor, pool as lease_pool};
use tracing::dispatcher;

const ROUTES: [&str; 4] = [
    "/api/v1/orders",
    "/api/v1/payments/authorize",
    "/api/v1/inventory/reserve",
    "/api/v1/users/profile",
];
const USERS: [&str; 4] = ["user_10492", "user_88421", "user_55019", "user_33104"];

static SMALL_BENCH_SITE: DirectSite = DirectSite {
    target: "bench::small",
    name: "idle_flush",
    level: 2,
    fields: &["status", "latency_us"],
};

fn build_http_sample_batch(rows: usize) -> RecordBatch {
    let known = http_known_keys();
    let mut out = Vec::new();
    let mut proc = ArrowProcessor::new(&known, rows.max(1), |b| out.push(b));
    let mut evs = Vec::with_capacity(rows);
    for i in 0..rows {
        evs.push(direct_event_2(
            &SMALL_BENCH_SITE,
            &NoClock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, 200),
            (1, ScalarTag::U64, 15 + (i as u64 & 511)),
        ));
    }
    proc.on_batch(&evs, &[]);
    proc.flush();
    out.pop().expect("non-empty sample batch")
}

#[derive(Clone, Copy)]
enum BenchSinkKind {
    Null,
    IpcBuffered,
    IpcSyncData,
    LancePureWal,
    LanceMemTable,
}

impl BenchSinkKind {
    fn label(self) -> &'static str {
        match self {
            Self::Null => "Null (in-mem ceiling)",
            Self::IpcBuffered => "IPC WAL (Buffered)",
            Self::IpcSyncData => "IPC WAL (SyncData)",
            Self::LancePureWal => "Lance 14.0.3 (WAL)",
            Self::LanceMemTable => "Lance 14.0.3 (MemTbl)",
        }
    }
}

/// Deep-copy all Arrow buffers inside `data` into standalone heap-allocated
/// Arrow [`Buffer`]s, severing any custom-allocation `Arc<TileGuard>` pins so
/// a long-lived retaining sink (such as Lance's active `MemTable`) cannot hold
/// bounded `SoaTilePool` write tiles hostage.
fn detach_array_data(data: &ArrayData) -> ArrayData {
    let buffers: Vec<Buffer> = data
        .buffers()
        .iter()
        .map(|b| Buffer::from_slice_ref(b.as_slice()))
        .collect();
    let nulls = data.nulls().map(|n| {
        let copied = Buffer::from_slice_ref(n.buffer().as_slice());
        NullBuffer::new(BooleanBuffer::new(copied, n.offset(), n.len()))
    });
    let child_data: Vec<ArrayData> = data.child_data().iter().map(detach_array_data).collect();
    ArrayData::builder(data.data_type().clone())
        .len(data.len())
        .offset(data.offset())
        .buffers(buffers)
        .nulls(nulls)
        .child_data(child_data)
        .build()
        .expect("detached ArrayData remains valid")
}

/// Copy `batch` into standalone owned Arrow buffers, releasing any zero-copy
/// `SoaTilePool` `TileGuard` pins immediately once the source batch drops.
fn detach_record_batch(batch: &RecordBatch) -> RecordBatch {
    let cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|col| make_array(detach_array_data(&col.to_data())))
        .collect();
    RecordBatch::try_new(batch.schema(), cols).expect("detached RecordBatch matches schema")
}

struct SmallFlushRow {
    rows_per_flush: usize,
    sink: &'static str,
    flushes: usize,
    us_per_flush: f64,
    m_rows_s: f64,
    wal_bytes: u64,
    bytes_per_row: f64,
}

impl SmallFlushRow {
    fn print(&self) {
        println!(
            "| {:>14} | {:<22} | {:>7} | {:>10.1} | {:>9.4} | {:>10.1} | {:>11} |",
            self.rows_per_flush,
            self.sink,
            self.flushes,
            self.us_per_flush,
            self.m_rows_s,
            self.bytes_per_row,
            self.wal_bytes
        );
        let _ = std::io::Write::flush(&mut std::io::stdout());
    }
}

fn bench_small_flushes(rt: &tokio::runtime::Runtime, rows_per_flush: usize) -> Vec<SmallFlushRow> {
    let batch = build_http_sample_batch(rows_per_flush);
    let schema = batch.schema();
    let mut results = Vec::new();

    // 1. IPC WAL Buffered
    {
        const FLUSHES: usize = 512;
        let tmp = TempScratchDir::new("bench-small-ipc-buf").unwrap();
        let mut w = IpcWalWriter::open_in_dir(tmp.path(), "bench", "shard-0", SyncMode::Buffered)
            .unwrap();
        // Warmup
        for _ in 0..4 {
            let _ = w.append_batch(&batch).unwrap();
        }
        let bytes_before = w.bytes_written();
        let t0 = Instant::now();
        for _ in 0..FLUSHES {
            black_box(w.append_batch(&batch).unwrap());
        }
        let elapsed = t0.elapsed();
        let wal_bytes = w.bytes_written() - bytes_before;
        let total_rows = FLUSHES * rows_per_flush;
        results.push(SmallFlushRow {
            rows_per_flush,
            sink: "IPC WAL (Buffered)",
            flushes: FLUSHES,
            us_per_flush: (elapsed.as_secs_f64() * 1_000_000.0) / FLUSHES as f64,
            m_rows_s: (total_rows as f64) / (elapsed.as_secs_f64() * 1_000_000.0),
            wal_bytes,
            bytes_per_row: wal_bytes as f64 / total_rows as f64,
        });
    }

    // 2. IPC WAL SyncData (real fdatasync)
    {
        const FLUSHES: usize = 64;
        let tmp = TempScratchDir::new("bench-small-ipc-sync").unwrap();
        let mut w = IpcWalWriter::open_in_dir(tmp.path(), "bench", "shard-0", SyncMode::SyncData)
            .unwrap();
        for _ in 0..4 {
            let _ = w.append_batch(&batch).unwrap();
        }
        let bytes_before = w.bytes_written();
        let t0 = Instant::now();
        for _ in 0..FLUSHES {
            black_box(w.append_batch(&batch).unwrap());
        }
        let elapsed = t0.elapsed();
        let wal_bytes = w.bytes_written() - bytes_before;
        let total_rows = FLUSHES * rows_per_flush;
        results.push(SmallFlushRow {
            rows_per_flush,
            sink: "IPC WAL (SyncData)",
            flushes: FLUSHES,
            us_per_flush: (elapsed.as_secs_f64() * 1_000_000.0) / FLUSHES as f64,
            m_rows_s: (total_rows as f64) / (elapsed.as_secs_f64() * 1_000_000.0),
            wal_bytes,
            bytes_per_row: wal_bytes as f64 / total_rows as f64,
        });
    }

    // 3. Real Lance 14.0.3 MemWAL (ShardWriter::put, durable_write = true)
    {
        const FLUSHES: usize = 64;
        let tmp = TempScratchDir::new("bench-small-lance").unwrap();
        let cfg = LanceWalConfig {
            max_wal_buffer_size: 1,
            max_wal_flush_interval: Duration::from_millis(5),
            max_memtable_rows: 10_000_000,
            max_memtable_size: 512 * 1024 * 1024,
            enable_memtable: true,
        };
        let mut w = rt
            .block_on(LanceWalWriter::open(tmp.path(), "bench", schema, cfg))
            .unwrap();
        for _ in 0..4 {
            let _ = rt.block_on(w.put_batch(batch.clone())).unwrap();
        }
        let bytes_before = dir_total_bytes(&tmp.path().join("_mem_wal")).unwrap();
        let t0 = Instant::now();
        for _ in 0..FLUSHES {
            black_box(rt.block_on(w.put_batch(batch.clone())).unwrap());
        }
        let elapsed = t0.elapsed();
        let bytes_after = dir_total_bytes(&tmp.path().join("_mem_wal")).unwrap();
        rt.block_on(w.abort()).unwrap();

        let wal_bytes = bytes_after.saturating_sub(bytes_before);
        let total_rows = FLUSHES * rows_per_flush;
        results.push(SmallFlushRow {
            rows_per_flush,
            sink: "Lance 14.0.3 MemWAL",
            flushes: FLUSHES,
            us_per_flush: (elapsed.as_secs_f64() * 1_000_000.0) / FLUSHES as f64,
            m_rows_s: (total_rows as f64) / (elapsed.as_secs_f64() * 1_000_000.0),
            wal_bytes,
            bytes_per_row: wal_bytes as f64 / total_rows as f64,
        });
    }

    results
}

fn emit_http_requests(iters: usize) {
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
        );
    }
}

struct ProdBenchRow {
    batch_size: usize,
    assembly: &'static str,
    sink: &'static str,
    emit_ms: f64,
    e2e_ms: f64,
    m_rows_s: f64,
    us_per_flush: f64,
    bytes_per_row: f64,
}

impl ProdBenchRow {
    fn print(&self) {
        println!(
            "| {:>6} | {:<28} | {:<21} | {:>7.2} | {:>8.1} | {:>8.1} | {:>7.1} | {:>9.1} |",
            self.batch_size,
            self.assembly,
            self.sink,
            self.m_rows_s,
            self.us_per_flush,
            self.emit_ms,
            self.e2e_ms,
            self.bytes_per_row,
        );
        let _ = std::io::Write::flush(&mut std::io::stdout());
    }
}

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

fn bench_row_production(
    rt: &tokio::runtime::Runtime,
    clock: RdtscClock,
    threads: usize,
    reqs_per_thread: usize,
    batch_size: usize,
    sink_kind: BenchSinkKind,
) -> ProdBenchRow {
    let tmp = TempScratchDir::new("bench-row-prod").unwrap();
    let cfg = LeaseConfig {
        initial_blocks: 64,
        max_blocks: 256,
        depth: 1024,
        spill_bytes_per_block: 128 * 1024,
        pressure_watermark: 2,
        idle_recall_sweeps: 32,
    };
    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(cfg);
    let known = http_known_keys();

    let rows_out = Arc::new(AtomicUsize::new(0));
    let flushes_out = Arc::new(AtomicUsize::new(0));
    let rows_bg = Arc::clone(&rows_out);
    let flushes_bg = Arc::clone(&flushes_out);

    let lance_holder: Arc<Mutex<Option<LanceWalWriter>>> = Arc::new(Mutex::new(None));
    let ipc_bytes = Arc::new(AtomicUsize::new(0));
    let ipc_bytes_bg = Arc::clone(&ipc_bytes);

    let on_batch: Box<dyn FnMut(RecordBatch) + Send> = match sink_kind {
        BenchSinkKind::Null => Box::new(move |batch: RecordBatch| {
            rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
            flushes_bg.fetch_add(1, Ordering::Relaxed);
            black_box(batch.num_rows());
        }),
        BenchSinkKind::IpcBuffered | BenchSinkKind::IpcSyncData => {
            let mode = if matches!(sink_kind, BenchSinkKind::IpcBuffered) {
                SyncMode::Buffered
            } else {
                SyncMode::SyncData
            };
            let mut w = IpcWalWriter::open_in_dir(tmp.path(), "bench-row", "shard-0", mode)
                .unwrap();
            Box::new(move |batch: RecordBatch| {
                let r = w.append_batch(&batch).unwrap();
                rows_bg.fetch_add(r.rows_in_entry, Ordering::Relaxed);
                flushes_bg.fetch_add(1, Ordering::Relaxed);
                ipc_bytes_bg.store(w.bytes_written() as usize, Ordering::Relaxed);
            })
        }
        BenchSinkKind::LancePureWal | BenchSinkKind::LanceMemTable => {
            let schema = ArrowProcessor::new(&known, batch_size, |_| {})
                .schema()
                .clone();
            let lcfg = LanceWalConfig {
                max_wal_buffer_size: 1,
                max_wal_flush_interval: Duration::from_millis(5),
                max_memtable_rows: 10_000_000,
                max_memtable_size: 512 * 1024 * 1024,
                enable_memtable: matches!(sink_kind, BenchSinkKind::LanceMemTable),
            };
            let w = rt
                .block_on(LanceWalWriter::open(tmp.path(), "bench-row", schema, lcfg))
                .unwrap();
            *lance_holder.lock().unwrap() = Some(w);
            let holder_bg = Arc::clone(&lance_holder);
            let handle = rt.handle().clone();
            Box::new(move |batch: RecordBatch| {
                let mut g = holder_bg.lock().unwrap();
                let w = g.as_mut().unwrap();
                let r = handle.block_on(w.put_batch(batch)).unwrap();
                rows_bg.fetch_add(r.rows_in_entry, Ordering::Relaxed);
                flushes_bg.fetch_add(1, Ordering::Relaxed);
            })
        }
    };
    let proc = ArrowProcessor::new(&known, batch_size, on_batch);
    let driver = DriverHandle::spawn(reader, proc, AdaptiveBackoff::default(), 1024);

    let sub = RingweaveSubscriber::new(Arc::clone(&pool), clock, RowPolicy::Authoritative);
    let drops = Arc::clone(sub.drops());
    let dispatch = dispatcher::Dispatch::new(sub);

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_cursor();
            b.wait();
            dispatcher::with_default(&d, || emit_http_requests(reqs_per_thread));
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
    let e2e_s = t0.elapsed().as_secs_f64();
    let e2e_ms = e2e_s * 1_000.0;

    assert_eq!(drops.total_dropped(), 0, "Row bench must have 0 drops");

    let wal_bytes = match sink_kind {
        BenchSinkKind::Null => 0u64,
        BenchSinkKind::IpcBuffered | BenchSinkKind::IpcSyncData => {
            ipc_bytes.load(Ordering::Relaxed) as u64
        }
        BenchSinkKind::LancePureWal | BenchSinkKind::LanceMemTable => {
            let b = dir_total_bytes(&tmp.path().join("_mem_wal")).unwrap();
            if let Some(w) = lance_holder.lock().unwrap().take() {
                rt.block_on(w.abort()).unwrap();
            }
            b
        }
    };

    let rows = rows_out.load(Ordering::Relaxed);
    let flushes = flushes_out.load(Ordering::Relaxed).max(1);
    ProdBenchRow {
        batch_size,
        assembly: "Row (RingweaveSubscriber)",
        sink: sink_kind.label(),
        emit_ms,
        e2e_ms,
        m_rows_s: (rows as f64) / (e2e_s * 1_000_000.0),
        us_per_flush: (e2e_s * 1_000_000.0) / flushes as f64,
        bytes_per_row: wal_bytes as f64 / rows.max(1) as f64,
    }
}

fn bench_column_production(
    rt: &tokio::runtime::Runtime,
    clock: RdtscClock,
    threads: usize,
    reqs_per_thread: usize,
    batch_size: usize,
    sink_kind: BenchSinkKind,
) -> ProdBenchRow {
    let tmp = TempScratchDir::new("bench-col-prod").unwrap();
    let cpus = num_logical_cpus();
    // Match Row's `max_blocks = 256` backpressure budget above the per-CPU active tiles.
    let max_tiles = cpus + 256;
    let pool = SoaTilePool::new(cpus, cpus + 64, max_tiles, ColPolicy::Authoritative);

    let rows_out = Arc::new(AtomicUsize::new(0));
    let flushes_out = Arc::new(AtomicUsize::new(0));
    let rows_bg = Arc::clone(&rows_out);
    let flushes_bg = Arc::clone(&flushes_out);

    let lance_holder: Arc<Mutex<Option<LanceWalWriter>>> = Arc::new(Mutex::new(None));
    let ipc_bytes = Arc::new(AtomicUsize::new(0));
    let ipc_bytes_bg = Arc::clone(&ipc_bytes);

    // Cap pinned zero-copy tile batches well below `max_tiles = cpus + 256`
    // so grouped zero-copy batches waiting to reach `batch_size` cannot pin
    // the entire pool under Authoritative backpressure.
    let max_pinned = 64usize;
    let consumer = match sink_kind {
        BenchSinkKind::Null => {
            let mut grouper =
                GroupFlusher::new(batch_size, max_pinned, flushes_bg, rows_bg, |batches| {
                    black_box(batches.len());
                });
            spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
                grouper.push(batch);
            })
        }
        BenchSinkKind::IpcBuffered | BenchSinkKind::IpcSyncData => {
            let mode = if matches!(sink_kind, BenchSinkKind::IpcBuffered) {
                SyncMode::Buffered
            } else {
                SyncMode::SyncData
            };
            let mut w = IpcWalWriter::open_in_dir(tmp.path(), "bench-col", "shard-0", mode)
                .unwrap();
            let mut grouper =
                GroupFlusher::new(batch_size, max_pinned, flushes_bg, rows_bg, move |batches| {
                    let _ = w.append_batches(&batches).unwrap();
                    ipc_bytes_bg.store(w.bytes_written() as usize, Ordering::Relaxed);
                });
            spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
                grouper.push(batch);
            })
        }
        BenchSinkKind::LancePureWal | BenchSinkKind::LanceMemTable => {
            let enable_memtable = matches!(sink_kind, BenchSinkKind::LanceMemTable);
            let schema = per_cpu_soa_pipeline::soa_schema();
            let lcfg = LanceWalConfig {
                max_wal_buffer_size: 1,
                max_wal_flush_interval: Duration::from_millis(5),
                max_memtable_rows: 10_000_000,
                max_memtable_size: 512 * 1024 * 1024,
                enable_memtable,
            };
            let w = rt
                .block_on(LanceWalWriter::open(tmp.path(), "bench-col", schema, lcfg))
                .unwrap();
            *lance_holder.lock().unwrap() = Some(w);
            let holder_bg = Arc::clone(&lance_holder);
            let handle = rt.handle().clone();
            let mut grouper =
                GroupFlusher::new(batch_size, max_pinned, flushes_bg, rows_bg, move |batches| {
                    let to_write = if enable_memtable {
                        // Detach from zero-copy `Arc<TileGuard>` buffers before handing
                        // batches to Lance's long-lived `MemTable` so tiles recycle
                        // immediately instead of pinning the bounded `SoaTilePool`.
                        let detached: Vec<RecordBatch> =
                            batches.iter().map(detach_record_batch).collect();
                        drop(batches);
                        detached
                    } else {
                        // Pure WAL mode drops each `RecordBatch` right after persisting
                        // the WAL entry, keeping the path 100% zero-copy.
                        batches
                    };
                    let mut g = holder_bg.lock().unwrap();
                    let w = g.as_mut().unwrap();
                    let _ = handle.block_on(w.put_batches(to_write)).unwrap();
                });
            spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
                grouper.push(batch);
            })
        }
    };

    let sub = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
    let dispatch = dispatcher::Dispatch::new(sub);

    let barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);
    for _ in 0..threads {
        let d = dispatch.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            reset_thread_state();
            b.wait();
            dispatcher::with_default(&d, || emit_http_requests(reqs_per_thread));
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
    let _stats = consumer.join().unwrap();
    let e2e_s = t0.elapsed().as_secs_f64();
    let e2e_ms = e2e_s * 1_000.0;

    // Verify BEFORE dropping/aborting Lance that zero TileGuards remain pinned!
    assert_eq!(
        pool.in_flight_batches(),
        0,
        "all SoaTilePool TileGuards must be recycled before sink teardown"
    );

    let wal_bytes = match sink_kind {
        BenchSinkKind::Null => 0u64,
        BenchSinkKind::IpcBuffered | BenchSinkKind::IpcSyncData => {
            ipc_bytes.load(Ordering::Relaxed) as u64
        }
        BenchSinkKind::LancePureWal | BenchSinkKind::LanceMemTable => {
            let b = dir_total_bytes(&tmp.path().join("_mem_wal")).unwrap();
            if let Some(w) = lance_holder.lock().unwrap().take() {
                rt.block_on(w.abort()).unwrap();
            }
            b
        }
    };

    let rows = rows_out.load(Ordering::Relaxed);
    let flushes = flushes_out.load(Ordering::Relaxed).max(1);
    let assembly = if matches!(sink_kind, BenchSinkKind::LanceMemTable) {
        "Column (SoaTilePool+detach)"
    } else {
        "Column (SoaTilePool)"
    };
    ProdBenchRow {
        batch_size,
        assembly,
        sink: sink_kind.label(),
        emit_ms,
        e2e_ms,
        m_rows_s: (rows as f64) / (e2e_s * 1_000_000.0),
        us_per_flush: (e2e_s * 1_000_000.0) / flushes as f64,
        bytes_per_row: wal_bytes as f64 / rows.max(1) as f64,
    }
}

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let clock = RdtscClock::new();
    let cpus = num_logical_cpus();

    println!("=== Durable WAL vs. Collection Truth-Telling Benchmark ===");
    println!("Logical CPUs: {cpus}, Emitters: 16T (HTTP span+event = 5 rows/req)\n");

    println!("## Part 1: Small Idle Flushes (1 row/flush & 16 rows/flush — Small-File WAL Amplification)");
    println!(
        "| {:>14} | {:<22} | {:>7} | {:>10} | {:>9} | {:>10} | {:>11} |",
        "rows / flush", "Sink", "Flushes", "us / flush", "M rows/s", "WAL B/row", "Total WAL B"
    );
    println!(
        "|{:-<16}|{:-<24}|{:-<9}|{:-<12}|{:-<11}|{:-<12}|{:-<13}|",
        "", "", "", "", "", "", ""
    );
    for rows_per_flush in [1usize, 16usize] {
        for row in bench_small_flushes(&rt, rows_per_flush) {
            row.print();
        }
    }

    println!(
        "\n## Part 2: Production Batch Sizes (1,024 & 16,384 rows/batch, 16T Emitters: Row vs. Column)"
    );
    println!(
        "| {:>6} | {:<28} | {:<21} | {:>7} | {:>8} | {:>8} | {:>7} | {:>9} |",
        "Batch", "Assembly", "Sink", "M row/s", "us/flush", "emit ms", "e2e ms", "WAL B/row"
    );
    println!(
        "|{:-<8}|{:-<30}|{:-<23}|{:-<9}|{:-<10}|{:-<10}|{:-<9}|{:-<11}|",
        "", "", "", "", "", "", "", ""
    );

    let sinks = [
        BenchSinkKind::Null,
        BenchSinkKind::IpcBuffered,
        BenchSinkKind::IpcSyncData,
        BenchSinkKind::LancePureWal,
        BenchSinkKind::LanceMemTable,
    ];

    // 1,024 rows/batch: 16T * 3,277 reqs * 5 rows = 262,160 rows (~256 batches)
    // 16,384 rows/batch: 16T * 6,554 reqs * 5 rows = 524,320 rows (~32 batches)
    for (batch_size, reqs_per_thread) in [(1_024usize, 3_277usize), (16_384usize, 6_554usize)] {
        for sink in sinks {
            let row_res = bench_row_production(&rt, clock, 16, reqs_per_thread, batch_size, sink);
            row_res.print();
            let col_res = bench_column_production(&rt, clock, 16, reqs_per_thread, batch_size, sink);
            col_res.print();
        }
    }
}
