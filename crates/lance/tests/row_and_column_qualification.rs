#![deny(unsafe_code)]

//! Permanent Row + Column + multi-process `SIGKILL` + decoupled `BatchTap`
//! qualification suite for `trace-lance` (`G2` + `G3`).
//!
//! Zero `#[ignore]` tests. Self-executes this test binary in completely
//! separate OS processes for genuine `SIGKILL` crash testing and zero-producer
//! independent replay verification.

mod common;

use common::{
    TempScratchDir, count_wal_arrow_files, emit_burst_events, emit_epoch2_req_c_workload,
    emit_exercise_5_workload, ex5_expected_observations, req_c_expected_observations,
    standard_known_keys, verify_contiguous_burst_tail, verify_symbolic_completeness,
};
use std::{
    collections::HashMap,
    env,
    io::{self, BufRead, BufReader, Write as _},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, BatchTapLease, batch_tap, wrap_batch_tap};
use trace_capture::{DeliveryPolicy as RowDeliveryPolicy, RingweaveSubscriber, TracingSite, reset_thread_cursor};
use trace_clock_rdtsc::RdtscClock;
use trace_column::{
    CapacityMode, DeliveryPolicy as ColDeliveryPolicy, SoaColumnSpec, SoaTilePool,
    SoaTracingSubscriber, reset_thread_state, spawn_arrow_consumer,
};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{ClockCalibration, EventSlot, NoClock};
use trace_lance::{
    DurabilityLevel, LanceCheckpoint, LanceWalConfig, LanceWalReader, LanceWalReceipt,
    LanceWalWriter, NormalizedKind, TypedValue, join_parent_in_run, try_decode_batches,
    verify_scoped_parent_links,
};
use trace_lease::{Config as LeaseConfig, pool as lease_pool};
use tracing::Dispatch;

const HELPER_MODE_ENV: &str = "TRACE_LANCE_HELPER_MODE";
const HELPER_DIR_ENV: &str = "TRACE_LANCE_HELPER_DIR";
const HELPER_SOURCE_ENV: &str = "TRACE_LANCE_HELPER_SOURCE";
const HELPER_CKPT_ENV: &str = "TRACE_LANCE_HELPER_CKPT";
const HELPER_EXPECT_ENV: &str = "TRACE_LANCE_HELPER_EXPECT";
const HELPER_RUN_LABEL_ENV: &str = "TRACE_LANCE_HELPER_RUN_LABEL";

/// Isolated ~10-line `unsafe` helper strictly for sending real `SIGKILL` to a
/// spawned child OS process during crash-and-replay qualification.
#[allow(unsafe_code)]
fn send_sigkill(pid: u32) -> io::Result<()> {
    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn column_ex5_specs() -> [SoaColumnSpec; 4] {
    [
        SoaColumnSpec::u64("status"),
        SoaColumnSpec::i64("delta"),
        SoaColumnSpec::utf8("route"),
        SoaColumnSpec::u64("burst_seq"),
    ]
}

fn column_rich_specs() -> [SoaColumnSpec; 5] {
    [
        SoaColumnSpec::u64("status"),
        SoaColumnSpec::u64("latency_us"),
        SoaColumnSpec::bool("ok"),
        SoaColumnSpec::utf8("route"),
        SoaColumnSpec::utf8("user"),
    ]
}

// ---------------------------------------------------------------------------
// Self-exec OS subprocess entry point (no-op unless TRACE_LANCE_HELPER_MODE set)
// ---------------------------------------------------------------------------

#[test]
fn helper_subprocess_dispatch() {
    let Ok(mode) = env::var(HELPER_MODE_ENV) else {
        return;
    };
    let dir = PathBuf::from(env::var(HELPER_DIR_ENV).expect("HELPER_DIR_ENV"));
    let source_id = env::var(HELPER_SOURCE_ENV).unwrap_or_else(|_| "qual-src".to_owned());

    match mode.as_str() {
        "row-epoch1-burst" => run_row_writer_helper(&dir, &source_id, true),
        "row-epoch2" => run_row_writer_helper(&dir, &source_id, false),
        "row-f6-restart" => {
            let run_label = env::var(HELPER_RUN_LABEL_ENV).expect("HELPER_RUN_LABEL_ENV");
            run_row_f6_restart_helper(&dir, &source_id, &run_label);
        }
        "column-epoch1-burst" => run_column_writer_helper(&dir, &source_id, true),
        "column-epoch2" => run_column_writer_helper(&dir, &source_id, false),
        "replay-reader" => {
            let ckpt = PathBuf::from(env::var(HELPER_CKPT_ENV).expect("HELPER_CKPT_ENV"));
            let expect = env::var(HELPER_EXPECT_ENV).expect("HELPER_EXPECT_ENV");
            run_replay_reader_helper(&dir, &ckpt, &expect);
        }
        other => panic!("unknown {HELPER_MODE_ENV}=`{other}`"),
    }
}

fn run_row_writer_helper(dir: &Path, source_id: &str, epoch1_then_burst: bool) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let known = standard_known_keys();
    let schema = ArrowProcessor::new(&known, 32, |_| {}).schema().clone();
    let writer = rt
        .block_on(LanceWalWriter::open(
            dir,
            source_id,
            schema,
            LanceWalConfig::default(),
        ))
        .expect("open Row LanceWalWriter");

    let shared_writer = Arc::new(Mutex::new(Some(writer)));
    let writer_sink = Arc::clone(&shared_writer);
    let rt_handle = rt.handle().clone();
    let last_receipt: Arc<Mutex<Option<LanceWalReceipt>>> = Arc::new(Mutex::new(None));
    let receipt_sink = Arc::clone(&last_receipt);

    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(LeaseConfig::fixed(16, 128, 16 * 1024));
    let processor = ArrowProcessor::new(&known, 32, move |batch| {
        let mut guard = writer_sink.lock().unwrap();
        let w = guard.as_mut().expect("LanceWalWriter open");
        let receipt = rt_handle
            .block_on(w.put_batch(batch))
            .expect("put Row batch to Lance WAL");
        *receipt_sink.lock().unwrap() = Some(receipt);
    });
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);

    let sub = RingweaveSubscriber::new(
        Arc::clone(&pool),
        RdtscClock::new(),
        RowDeliveryPolicy::Authoritative,
    );
    let drops = Arc::clone(sub.drops());
    let dispatch = Dispatch::new(sub);

    if epoch1_then_burst {
        emit_exercise_5_workload(&dispatch);
        let _ = driver.flush();
        assert_eq!(drops.total_dropped(), 0);
        let receipt = last_receipt
            .lock()
            .unwrap()
            .clone()
            .expect("Row Exercise 5 receipt");
        assert_eq!(receipt.epoch, 1);
        assert_eq!(receipt.rows_in_entry, 8);
        assert_eq!(receipt.cumulative_rows, 8);
        println!("{}", receipt.to_kv_line());
        io::stdout().flush().unwrap();

        let mut next_seq = 1u64;
        loop {
            emit_burst_events(&dispatch, next_seq, 16);
            next_seq += 16;
            let _ = driver.flush();
        }
    } else {
        emit_epoch2_req_c_workload(&dispatch);
        let _ = driver.flush();
        assert_eq!(drops.total_dropped(), 0);
        let receipt = last_receipt
            .lock()
            .unwrap()
            .clone()
            .expect("Row Epoch 2 receipt");
        assert_eq!(receipt.rows_in_entry, 3);
        println!("{}", receipt.to_kv_line());
        io::stdout().flush().unwrap();

        let _ = driver.shutdown();
        if let Some(w) = shared_writer.lock().unwrap().take() {
            rt.block_on(w.close()).expect("close Row LanceWalWriter");
        }
    }
}

fn run_row_f6_restart_helper(dir: &Path, source_id: &str, run_label: &str) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let known = standard_known_keys();
    let schema = ArrowProcessor::new(&known, 16, |_| {}).schema().clone();
    let writer = rt
        .block_on(LanceWalWriter::open(
            dir,
            source_id,
            schema,
            LanceWalConfig::default(),
        ))
        .expect("open F6 Row LanceWalWriter");

    let shared_writer = Arc::new(Mutex::new(Some(writer)));
    let writer_sink = Arc::clone(&shared_writer);
    let rt_handle = rt.handle().clone();
    let last_receipt: Arc<Mutex<Option<LanceWalReceipt>>> = Arc::new(Mutex::new(None));
    let receipt_sink = Arc::clone(&last_receipt);

    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(LeaseConfig::fixed(8, 64, 8 * 1024));
    let processor = ArrowProcessor::new(&known, 16, move |batch| {
        let mut guard = writer_sink.lock().unwrap();
        let w = guard.as_mut().expect("LanceWalWriter open");
        let receipt = rt_handle
            .block_on(w.put_batch(batch))
            .expect("put F6 Row batch to Lance WAL");
        *receipt_sink.lock().unwrap() = Some(receipt);
    });
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);

    let sub = RingweaveSubscriber::new(
        Arc::clone(&pool),
        NoClock,
        RowDeliveryPolicy::Authoritative,
    );
    let drops = Arc::clone(sub.drops());
    let dispatch = Dispatch::new(sub);

    reset_thread_cursor();
    tracing::dispatcher::with_default(&dispatch, || {
        let req = tracing::info_span!(parent: None, "request", run = run_label);
        tracing::error!(parent: &req, status = 503_u64, run = run_label);
        drop(req);
    });
    reset_thread_cursor();

    let _ = driver.flush();
    assert_eq!(drops.total_dropped(), 0);
    let receipt = last_receipt
        .lock()
        .unwrap()
        .clone()
        .expect("F6 restart receipt");
    assert_eq!(receipt.rows_in_entry, 3);
    println!("{}", receipt.to_kv_line());
    io::stdout().flush().unwrap();

    let _ = driver.shutdown();
    if let Some(w) = shared_writer.lock().unwrap().take() {
        rt.block_on(w.close()).expect("close F6 Row LanceWalWriter");
    }
}

fn run_column_writer_helper(dir: &Path, source_id: &str, epoch1_then_burst: bool) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let specs = column_ex5_specs();
    let pool = SoaTilePool::with_columns(
        &specs,
        4,
        4,
        CapacityMode::Capped(8),
        ColDeliveryPolicy::Authoritative,
    );
    let schema = pool.schema().clone();
    let writer = rt
        .block_on(LanceWalWriter::open(
            dir,
            source_id,
            schema,
            LanceWalConfig::default(),
        ))
        .expect("open Column LanceWalWriter");

    let shared_writer = Arc::new(Mutex::new(Some(writer)));
    let writer_sink = Arc::clone(&shared_writer);
    let rt_handle = rt.handle().clone();
    let last_receipt: Arc<Mutex<Option<LanceWalReceipt>>> = Arc::new(Mutex::new(None));
    let receipt_sink = Arc::clone(&last_receipt);
    let committed_rows = Arc::new(AtomicU64::new(0));
    let committed_sink = Arc::clone(&committed_rows);

    let consumer = spawn_arrow_consumer(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        move |batch| {
            let rows = batch.num_rows() as u64;
            let mut guard = writer_sink.lock().unwrap();
            let w = guard.as_mut().expect("Column LanceWalWriter open");
            let receipt = rt_handle
                .block_on(w.put_batch(batch))
                .expect("put Column batch to Lance WAL");
            *receipt_sink.lock().unwrap() = Some(receipt);
            committed_sink.fetch_add(rows, Ordering::Release);
        },
    );

    let sub = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
    let dispatch = Dispatch::new(sub);

    if epoch1_then_burst {
        emit_exercise_5_workload(&dispatch);
        pool.flush_all();
        while committed_rows.load(Ordering::Acquire) < 8 {
            thread::sleep(Duration::from_millis(1));
        }
        let receipt = last_receipt
            .lock()
            .unwrap()
            .clone()
            .expect("Column Exercise 5 receipt");
        assert_eq!(receipt.epoch, 1);
        assert_eq!(receipt.cumulative_rows, 8);
        println!("{}", receipt.to_kv_line());
        io::stdout().flush().unwrap();

        let mut next_seq = 1u64;
        loop {
            emit_burst_events(&dispatch, next_seq, 16);
            next_seq += 16;
            pool.flush_all();
            let target = 8 + next_seq - 1;
            while committed_rows.load(Ordering::Acquire) < target {
                thread::sleep(Duration::from_millis(1));
            }
        }
    } else {
        emit_epoch2_req_c_workload(&dispatch);
        pool.flush_and_close();
        drop(dispatch);
        let _stats = consumer.join().expect("join Column consumer");
        let receipt = last_receipt
            .lock()
            .unwrap()
            .clone()
            .expect("Column Epoch 2 receipt");
        assert_eq!(receipt.rows_in_entry, 3);
        println!("{}", receipt.to_kv_line());
        io::stdout().flush().unwrap();

        if let Some(w) = shared_writer.lock().unwrap().take() {
            rt.block_on(w.close()).expect("close Column LanceWalWriter");
        }
    }
}

fn run_replay_reader_helper(dir: &Path, ckpt_path: &Path, expect: &str) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let prev = LanceCheckpoint::load(ckpt_path).expect("load checkpoint");
    let reader = rt
        .block_on(LanceWalReader::open(dir))
        .expect("open independent LanceWalReader");
    let report = rt
        .block_on(reader.replay_from(prev.as_ref()))
        .expect("replay_from Lance WAL");

    let obs = try_decode_batches(&report.batches).expect("unified producer-free decode");
    assert_eq!(obs.len(), report.recovered_rows);

    let (ex5_complete, ex5_status, burst_rows, burst_tail_valid) = if obs.len() >= 8 {
        let ex5_rep = verify_symbolic_completeness(&ex5_expected_observations(), &obs[..8]);
        let tail_ok = verify_contiguous_burst_tail(&obs[8..]);
        let detail = if ex5_rep.complete {
            "8/8".to_owned()
        } else {
            format!("fail:{}", ex5_rep.mismatch_details.join("; "))
        };
        (ex5_rep.complete && tail_ok, detail, obs.len() - 8, tail_ok)
    } else {
        (false, format!("too_few_rows:{}", obs.len()), 0, true)
    };

    let req_c_rep = verify_symbolic_completeness(&req_c_expected_observations(), &obs);
    let req_c_complete = req_c_rep.complete;

    let epochs_str = report
        .epochs_seen
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",");

    println!("REPLAY_KV recovered_entries={}", report.recovered_entries);
    println!("REPLAY_KV recovered_rows={}", report.recovered_rows);
    println!("REPLAY_KV fence_sentinels_seen={}", report.fence_sentinels_seen);
    println!("REPLAY_KV epochs_seen={epochs_str}");
    println!("REPLAY_KV ex5_complete={ex5_complete}");
    println!("REPLAY_KV ex5_status={ex5_status}");
    println!("REPLAY_KV burst_rows={burst_rows}");
    println!("REPLAY_KV burst_tail_valid={burst_tail_valid}");
    println!("REPLAY_KV req_c_complete={req_c_complete}");
    println!(
        "REPLAY_KV checkpoint_entry_seq={}",
        report.next_checkpoint.last_entry_seq
    );
    println!(
        "REPLAY_KV checkpoint_row={}",
        report.next_checkpoint.last_row_in_entry
    );
    println!(
        "REPLAY_KV checkpoint_cumulative_rows={}",
        report.next_checkpoint.cumulative_rows
    );
    io::stdout().flush().unwrap();

    match expect {
        "ex5" => assert!(ex5_complete, "expected ex5_complete=true, got {ex5_status}"),
        "req_c" => assert!(
            req_c_complete,
            "expected req_c_complete=true, details={:?}",
            req_c_rep.mismatch_details
        ),
        other => panic!("unknown expect mode `{other}`"),
    }

    // Persist checkpoint strictly AFTER decode + verification succeed.
    report
        .next_checkpoint
        .save_atomic(ckpt_path)
        .expect("save accepted checkpoint atomically");
}

// ---------------------------------------------------------------------------
// Parent orchestration helpers for multi-process SIGKILL tests
// ---------------------------------------------------------------------------

fn spawn_helper_cmd(mode: &str, wal_dir: &Path, source_id: &str) -> Command {
    let exe = env::current_exe().expect("current test executable");
    let mut cmd = Command::new(exe);
    cmd.args(["--exact", "helper_subprocess_dispatch", "--nocapture"])
        .env(HELPER_MODE_ENV, mode)
        .env(HELPER_DIR_ENV, wal_dir)
        .env(HELPER_SOURCE_ENV, source_id);
    cmd
}

fn read_receipt_line(reader: &mut BufReader<std::process::ChildStdout>) -> Option<LanceWalReceipt> {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read helper stdout");
        if n == 0 {
            return None;
        }
        if let Some(receipt) = LanceWalReceipt::from_kv_line(&line) {
            return Some(receipt);
        }
    }
}

fn run_replay_subprocess(wal_dir: &Path, ckpt_path: &Path, expect: &str) -> HashMap<String, String> {
    let out = spawn_helper_cmd("replay-reader", wal_dir, "unused")
        .env(HELPER_CKPT_ENV, ckpt_path)
        .env(HELPER_EXPECT_ENV, expect)
        .output()
        .expect("spawn replay-reader subprocess");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "replay-reader (expect={expect}) failed: status={:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );
    let mut kv = HashMap::new();
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("REPLAY_KV ")
            && let Some((k, v)) = rest.split_once('=')
        {
            kv.insert(k.trim().to_owned(), v.trim().to_owned());
        }
    }
    kv
}

fn run_multiprocess_sigkill_and_epoch2_proof(
    label: &str,
    epoch1_mode: &str,
    epoch2_mode: &str,
) {
    let tmp = TempScratchDir::new(&format!("sigkill-{label}")).unwrap();
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("accepted.ckpt");
    let source_id = format!("sigkill-{label}-stream");

    // 1. Spawn real Epoch 1 OS writer process.
    let mut child = spawn_helper_cmd(epoch1_mode, &wal_dir, &source_id)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn Epoch 1 writer");
    let pid = child.id();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut stderr_pipe = child.stderr.take().unwrap();

    let Some(receipt1) = read_receipt_line(&mut reader) else {
        let status = child.wait().unwrap();
        let mut stderr = String::new();
        let _ = io::Read::read_to_string(&mut stderr_pipe, &mut stderr);
        panic!("{label} Epoch 1 exited before RECEIPT: status={status:?}\nstderr:\n{stderr}");
    };
    assert_eq!(receipt1.source_id, source_id);
    assert_eq!(receipt1.epoch, 1);
    assert_eq!(receipt1.cumulative_rows, 8);
    assert_eq!(receipt1.durability, DurabilityLevel::ProcessCrashAtomic);

    // 2. Wait until at least one burst WAL entry lands on disk beyond the receipted entry,
    //    then hammer briefly and deliver real OS SIGKILL.
    let min_entries_for_burst = receipt1.entry_seq as usize + 1;
    let deadline = Instant::now() + Duration::from_secs(5);
    while count_wal_arrow_files(&wal_dir) < min_entries_for_burst && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(2));
    }
    thread::sleep(Duration::from_millis(15));
    send_sigkill(pid).expect("send SIGKILL");
    let kill_status = child.wait().expect("wait SIGKILLed writer");
    assert_eq!(
        kill_status.signal(),
        Some(libc::SIGKILL),
        "{label} writer must die strictly from SIGKILL, got {kill_status:?}"
    );

    // 3. Fresh independent OS replay-reader process verifies 8/8 Ex5 + nonempty contiguous burst.
    let pass1 = run_replay_subprocess(&wal_dir, &ckpt_path, "ex5");
    assert_eq!(pass1.get("ex5_complete").map(String::as_str), Some("true"));
    assert_eq!(pass1.get("ex5_status").map(String::as_str), Some("8/8"));
    assert_eq!(
        pass1.get("burst_tail_valid").map(String::as_str),
        Some("true")
    );
    let e1_rows: usize = pass1["recovered_rows"].parse().unwrap();
    let burst_rows: usize = pass1["burst_rows"].parse().unwrap();
    let ckpt1_cum: u64 = pass1["checkpoint_cumulative_rows"].parse().unwrap();
    assert!(
        burst_rows > 0,
        "{label}: expected nonempty burst after receipt (got burst_rows=0)"
    );
    assert_eq!(e1_rows, 8 + burst_rows);
    assert_eq!(ckpt1_cum, e1_rows as u64);

    // 4. Spawn fresh Epoch 2 OS writer process on the SAME WAL directory.
    let e2_out = spawn_helper_cmd(epoch2_mode, &wal_dir, &source_id)
        .output()
        .expect("spawn Epoch 2 writer");
    let e2_stdout = String::from_utf8_lossy(&e2_out.stdout);
    let e2_stderr = String::from_utf8_lossy(&e2_out.stderr);
    assert!(
        e2_out.status.success(),
        "{label} Epoch 2 failed: status={:?}\nstdout:\n{e2_stdout}\nstderr:\n{e2_stderr}",
        e2_out.status
    );
    let receipt2 = e2_stdout
        .lines()
        .find_map(LanceWalReceipt::from_kv_line)
        .unwrap_or_else(|| panic!("{label} Epoch 2 missing RECEIPT line:\n{e2_stdout}"));
    assert_eq!(receipt2.source_id, source_id);
    assert_eq!(receipt2.shard_id, receipt1.shard_id);
    assert_eq!(receipt2.epoch, 2);
    assert_eq!(receipt2.rows_in_entry, 3);
    assert_eq!(
        receipt2.cumulative_rows,
        e1_rows as u64 + 3,
        "{label}: Epoch 2 cumulative_rows must continue monotonically from Epoch 1 on-disk rows"
    );

    // 5. Fresh independent OS replay-reader resumes from saved checkpoint: exact 3/3 req_c (0 dup, 0 skip).
    let pass2 = run_replay_subprocess(&wal_dir, &ckpt_path, "req_c");
    assert_eq!(
        pass2.get("req_c_complete").map(String::as_str),
        Some("true")
    );
    assert_eq!(pass2.get("recovered_entries").map(String::as_str), Some("1"));
    assert_eq!(pass2.get("recovered_rows").map(String::as_str), Some("3"));
    assert_eq!(pass2.get("epochs_seen").map(String::as_str), Some("2"));
    let fences: usize = pass2["fence_sentinels_seen"].parse().unwrap();
    assert!(fences >= 1);
    let ckpt2_cum: u64 = pass2["checkpoint_cumulative_rows"].parse().unwrap();
    assert_eq!(ckpt2_cum, receipt2.cumulative_rows);

    println!(
        "[{label}-sigkill] Pass1: pid={pid} signal=SIGKILL ex5=8/8 burst_rows={burst_rows} total_e1_rows={e1_rows} | Epoch2: epoch={} cum_rows={} fences={fences} req_c=3/3 (0 dup, 0 skip)",
        receipt2.epoch, receipt2.cumulative_rows
    );
}

#[test]
fn row_multiprocess_sigkill_and_epoch2_resume() {
    run_multiprocess_sigkill_and_epoch2_proof("row", "row-epoch1-burst", "row-epoch2");
}

#[test]
fn column_multiprocess_sigkill_and_epoch2_resume() {
    run_multiprocess_sigkill_and_epoch2_proof("column", "column-epoch1-burst", "column-epoch2");
}

// ---------------------------------------------------------------------------
// Column (`trace-column`) end-to-end replay qualification (G3)
// ---------------------------------------------------------------------------

fn emit_rich_column_batch(dispatch: &Dispatch, round: u64) {
    reset_thread_state();
    tracing::dispatcher::with_default(dispatch, || {
        let span_a = tracing::info_span!(
            parent: None,
            "col_span",
            route = "/v1/items",
            user = "alice",
            round = round,
        );
        let span_b = tracing::info_span!(
            parent: None,
            "col_span",
            route = "/v1/follow",
            user = "bob",
            round = round,
        );
        span_b.follows_from(&span_a);

        // Mixed promoted + typed extras:
        // - I64(-3), I64(3) vs U64(3)
        // - control-char UTF-8 "a\u{0001}b"
        // - raw Bytes([1, 2, 255])
        tracing::info!(
            parent: &span_a,
            status = 200_u64,
            latency_us = 42_u64,
            ok = true,
            route = "/v1/items",
            user = "alice",
            neg_i64 = -3_i64,
            pos_i64 = 3_i64,
            pos_u64 = 3_u64,
            payload = "a\u{0001}b",
            raw = &[1_u8, 2, 255][..],
            round = round,
        );

        // Repeated promoted key: status = 1_u64, status = 2_u64.
        tracing::info!(
            parent: &span_b,
            status = 1_u64,
            status = 2_u64,
            round = round,
        );

        drop(span_b);
        drop(span_a);
    });
    reset_thread_state();
}

fn verify_rich_column_observations(obs: &[trace_lance::NormalizedObservation], expected_rounds: u64) {
    // Each round emits 7 observations:
    // span_a Open, span_b Open, follows_from Record, mixed Event, repeated-key Event, span_b Close, span_a Close.
    assert_eq!(obs.len(), (expected_rounds as usize) * 7);

    let mut follows_verified = 0u64;
    let mut mixed_verified = 0u64;
    let mut repeated_verified = 0u64;

    let open_by_stamp: HashMap<u64, &trace_lance::NormalizedObservation> = obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Open)
        .map(|o| (o.stamp, o))
        .collect();

    for o in obs {
        if o.kind == NormalizedKind::Record
            && let Some(TypedValue::U64(target_stamp)) = o.field("follows_from")
        {
            let target = open_by_stamp
                .get(target_stamp)
                .expect("follows_from target span must exist");
            let subject = open_by_stamp
                .get(&o.related)
                .expect("follows_from subject span must exist");
            assert_eq!(
                target.field("user"),
                Some(&TypedValue::Str("alice".to_owned()))
            );
            assert_eq!(
                subject.field("user"),
                Some(&TypedValue::Str("bob".to_owned()))
            );
            assert_eq!(target.field("round"), subject.field("round"));
            follows_verified += 1;
        } else if o.kind == NormalizedKind::Event && o.field("raw").is_some() {
            assert_eq!(o.field("status"), Some(&TypedValue::U64(200)));
            assert_eq!(o.field("latency_us"), Some(&TypedValue::U64(42)));
            assert_eq!(o.field("ok"), Some(&TypedValue::Bool(true)));
            assert_eq!(
                o.field("route"),
                Some(&TypedValue::Str("/v1/items".to_owned()))
            );
            assert_eq!(o.field("user"), Some(&TypedValue::Str("alice".to_owned())));
            assert_eq!(o.field("neg_i64"), Some(&TypedValue::I64(-3)));
            assert_eq!(o.field("pos_i64"), Some(&TypedValue::I64(3)));
            assert_eq!(o.field("pos_u64"), Some(&TypedValue::U64(3)));
            assert_eq!(
                o.field("payload"),
                Some(&TypedValue::Str("a\u{0001}b".to_owned()))
            );
            assert_eq!(o.field("raw"), Some(&TypedValue::Bytes(vec![1, 2, 255])));
            mixed_verified += 1;
        } else if o.kind == NormalizedKind::Event && o.field_values("status").len() == 2 {
            assert_eq!(
                o.field_values("status"),
                vec![&TypedValue::U64(1), &TypedValue::U64(2)]
            );
            repeated_verified += 1;
        }
    }

    assert_eq!(follows_verified, expected_rounds);
    assert_eq!(mixed_verified, expected_rounds);
    assert_eq!(repeated_verified, expected_rounds);
}

#[test]
fn column_wal_only_zero_copy_end_to_end_replay() {
    const ROUNDS: u64 = 6; // Exceeds Capped(4) pool to prove zero-copy TileGuard recycling!

    let tmp = TempScratchDir::new("col-wal-only").unwrap();
    let wal_dir = tmp.path().join("wal");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    {
        let specs = column_rich_specs();
        let pool = SoaTilePool::with_columns(
            &specs,
            1,
            4,
            CapacityMode::Capped(4),
            ColDeliveryPolicy::Authoritative,
        );
        let schema = pool.schema().clone();
        let cfg = LanceWalConfig::default();
        assert!(!cfg.enable_memtable, "default must be WAL-only (enable_memtable = false)");

        let mut writer = rt
            .block_on(LanceWalWriter::open(&wal_dir, "col-wal-only", schema, cfg))
            .unwrap();
        let mut converter =
            trace_column::SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = Dispatch::new(sub);

        let mut expected_cum = 0u64;
        for round in 0..ROUNDS {
            emit_rich_column_batch(&dispatch, round);
            pool.flush_all();
            let tile = pool.recv_tile().expect("sealed Column tile");
            let batch = converter.convert(tile);
            assert!(pool.in_flight_batches() >= 1);
            let receipt = rt.block_on(writer.put_batch(batch)).unwrap();
            expected_cum += 7;
            assert_eq!(receipt.cumulative_rows, expected_cum);
            assert_eq!(receipt.durability, DurabilityLevel::ProcessCrashAtomic);
            // Zero-copy streaming WAL-only path releases TileGuard immediately!
            assert_eq!(
                pool.in_flight_batches(),
                0,
                "WAL-only put_batch must release TileGuard immediately on round {round}"
            );
        }

        drop(dispatch);
        pool.flush_and_close();
        rt.block_on(writer.close()).unwrap();
        assert_eq!(pool.in_flight_batches(), 0);
        // Entire SoaTilePool, converter, subscriber, and LanceWalWriter drop here!
    }

    // Independent producer-free replay strictly from disk.
    let reader = rt.block_on(LanceWalReader::open(&wal_dir)).unwrap();
    let report = rt.block_on(reader.replay_from(None)).unwrap();
    assert_eq!(report.recovered_entries, ROUNDS as usize);
    assert_eq!(report.recovered_rows, (ROUNDS * 7) as usize);
    assert_eq!(report.next_checkpoint.cumulative_rows, ROUNDS * 7);

    let obs = try_decode_batches(&report.batches).expect("decode Column WAL batches");
    verify_rich_column_observations(&obs, ROUNDS);
    println!(
        "[column-wal-only] {ROUNDS} rounds ({} rows) zero-copy WAL-only over Capped(4) pool -> dropped pool/writer -> 100% lossless replay",
        obs.len()
    );
}

#[test]
fn column_live_memtable_with_put_detached_batch_on_capped_pool() {
    const ROUNDS: u64 = 8; // Double the Capped(4) tile budget while Lance retains MemTable!

    let tmp = TempScratchDir::new("col-memtable-detached").unwrap();
    let wal_dir = tmp.path().join("wal");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    {
        let specs = column_rich_specs();
        let pool = SoaTilePool::with_columns(
            &specs,
            1,
            4,
            CapacityMode::Capped(4),
            ColDeliveryPolicy::Authoritative,
        );
        let schema = pool.schema().clone();
        let cfg = LanceWalConfig {
            enable_memtable: true,
            ..LanceWalConfig::default()
        };

        let mut writer = rt
            .block_on(LanceWalWriter::open(&wal_dir, "col-memtable", schema, cfg))
            .unwrap();
        assert!(writer.enable_memtable());

        let mut converter =
            trace_column::SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let sub = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = Dispatch::new(sub);

        let mut expected_cum = 0u64;
        for round in 0..ROUNDS {
            emit_rich_column_batch(&dispatch, round);
            pool.flush_all();
            let tile = pool.recv_tile().expect("sealed Column tile");
            let batch = converter.convert(tile);
            let receipt = rt.block_on(writer.put_detached_batch(&batch)).unwrap();
            drop(batch);
            expected_cum += 7;
            assert_eq!(receipt.cumulative_rows, expected_cum);
            // Detached batch severs TileGuard pins even though Lance retains the live MemTable!
            assert_eq!(
                pool.in_flight_batches(),
                0,
                "put_detached_batch must release TileGuard immediately while MemTable retains batch (round {round})"
            );
        }

        drop(dispatch);
        pool.flush_and_close();
        rt.block_on(writer.close()).unwrap();
        assert_eq!(pool.in_flight_batches(), 0);
    }

    // Independent producer-free replay from disk matches identically.
    let reader = rt.block_on(LanceWalReader::open(&wal_dir)).unwrap();
    let report = rt.block_on(reader.replay_from(None)).unwrap();
    assert_eq!(report.recovered_entries, ROUNDS as usize);
    assert_eq!(report.recovered_rows, (ROUNDS * 7) as usize);
    assert_eq!(report.next_checkpoint.cumulative_rows, ROUNDS * 7);

    let obs = try_decode_batches(&report.batches).expect("decode detached MemTable Column batches");
    verify_rich_column_observations(&obs, ROUNDS);
    println!(
        "[column-memtable-detached] {ROUNDS} rounds ({} rows) into live MemTable over Capped(4) pool -> in_flight=0 throughout -> 100% lossless replay",
        obs.len()
    );
}

// ---------------------------------------------------------------------------
// Decoupled BatchTap isolation alongside LanceWalWriter
// ---------------------------------------------------------------------------

#[test]
fn decoupled_batch_tap_isolates_lance_wal_receipts_from_50ms_stalled_optional() {
    const TOTAL_BATCHES: usize = 10;
    const ROWS_PER_BATCH: usize = 16;
    const TOTAL_ROWS: usize = TOTAL_BATCHES * ROWS_PER_BATCH;

    let tmp = TempScratchDir::new("lance-batch-tap").unwrap();
    let wal_dir = tmp.path().join("wal");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let (tap_tx, tap_rx) = batch_tap(2);
    let tap_stats = tap_tx.stats();

    let opt_entered_stall = Arc::new(AtomicBool::new(false));
    let opt_entered_bg = Arc::clone(&opt_entered_stall);
    let opt_stall_done = Arc::new(AtomicBool::new(false));
    let opt_stall_done_bg = Arc::clone(&opt_stall_done);
    let opt_batches = Arc::new(AtomicU64::new(0));
    let opt_rows = Arc::new(AtomicU64::new(0));
    let ob = Arc::clone(&opt_batches);
    let or = Arc::clone(&opt_rows);

    let mut slept = false;
    let tap_handle = tap_rx.spawn(move |lease: BatchTapLease| {
        if !slept {
            slept = true;
            opt_entered_bg.store(true, Ordering::Release);
            thread::sleep(Duration::from_millis(50));
            opt_stall_done_bg.store(true, Ordering::Release);
        }
        ob.fetch_add(1, Ordering::Relaxed);
        or.fetch_add(lease.num_rows() as u64, Ordering::Relaxed);
        drop(lease);
    });

    let known = standard_known_keys();
    let schema = ArrowProcessor::new(&known, ROWS_PER_BATCH, |_| {})
        .schema()
        .clone();
    let writer = rt
        .block_on(LanceWalWriter::open(
            &wal_dir,
            "tap-lance-src",
            schema,
            LanceWalConfig::default(),
        ))
        .unwrap();
    let shared_writer = Arc::new(Mutex::new(Some(writer)));
    let writer_sink = Arc::clone(&shared_writer);
    let rt_handle = rt.handle().clone();

    let receipts: Arc<Mutex<Vec<LanceWalReceipt>>> = Arc::new(Mutex::new(Vec::new()));
    let receipts_sink = Arc::clone(&receipts);
    let durable_batches = Arc::new(AtomicUsize::new(0));
    let durable_batches_sink = Arc::clone(&durable_batches);

    let required_sink = move |batch: arrow_array::RecordBatch| {
        let mut guard = writer_sink.lock().unwrap();
        let w = guard.as_mut().expect("LanceWalWriter open");
        let receipt = rt_handle
            .block_on(w.put_batch(batch))
            .expect("put tapped batch to Lance WAL");
        receipts_sink.lock().unwrap().push(receipt);
        durable_batches_sink.fetch_add(1, Ordering::Release);
    };

    let tapped_sink = wrap_batch_tap(required_sink, tap_tx);
    let processor = ArrowProcessor::new(&known, ROWS_PER_BATCH, tapped_sink);

    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(LeaseConfig::fixed(16, 128, 16 * 1024));
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);

    let sub = RingweaveSubscriber::new(Arc::clone(&pool), NoClock, RowDeliveryPolicy::Authoritative);
    let drops = Arc::clone(sub.drops());
    let dispatch = Dispatch::new(sub);

    reset_thread_cursor();
    // Prime batch 0 so the optional consumer enters its 50 ms stall.
    tracing::dispatcher::with_default(&dispatch, || {
        for r in 0..ROWS_PER_BATCH {
            tracing::info!(
                parent: None,
                status = 200_u64,
                delta = r as i64,
                route = "/tap",
                seq = r as u64,
            );
        }
    });
    let _ = driver.flush();
    assert_eq!(durable_batches.load(Ordering::Acquire), 1);
    while !opt_entered_stall.load(Ordering::Acquire) {
        thread::yield_now();
    }

    // Stream remaining 9 batches through LanceWalWriter while optional consumer is stalled 50 ms.
    let started = Instant::now();
    tracing::dispatcher::with_default(&dispatch, || {
        for b in 1..TOTAL_BATCHES {
            for r in 0..ROWS_PER_BATCH {
                let seq = (b * ROWS_PER_BATCH + r) as u64;
                tracing::info!(
                    parent: None,
                    status = 200_u64,
                    delta = seq as i64,
                    route = "/tap",
                    seq = seq,
                );
            }
        }
    });
    let _ = driver.flush();
    let elapsed = started.elapsed();
    let optional_still_stalled = !opt_stall_done.load(Ordering::Acquire);
    reset_thread_cursor();

    assert_eq!(drops.total_dropped(), 0);
    assert_eq!(durable_batches.load(Ordering::Acquire), TOTAL_BATCHES);
    assert!(
        elapsed < Duration::from_millis(45) && optional_still_stalled,
        "Lance WAL receipts must not stall behind 50ms optional consumer (elapsed={elapsed:?}, optional_still_stalled={optional_still_stalled})"
    );

    drop(driver.shutdown());
    let _ = tap_handle.join();
    if let Some(w) = shared_writer.lock().unwrap().take() {
        rt.block_on(w.close()).unwrap();
    }

    let all_receipts = receipts.lock().unwrap();
    assert_eq!(all_receipts.len(), TOTAL_BATCHES);
    assert_eq!(all_receipts.last().unwrap().cumulative_rows, TOTAL_ROWS as u64);

    // Independent replay verifies 100% of rows intact on disk.
    let wal_reader = rt.block_on(LanceWalReader::open(&wal_dir)).unwrap();
    let disk_report = rt.block_on(wal_reader.replay_from(None)).unwrap();
    assert_eq!(disk_report.recovered_entries, TOTAL_BATCHES);
    assert_eq!(disk_report.recovered_rows, TOTAL_ROWS);
    let obs = try_decode_batches(&disk_report.batches).unwrap();
    assert_eq!(obs.len(), TOTAL_ROWS);
    for (idx, o) in obs.iter().enumerate() {
        assert_eq!(o.kind, NormalizedKind::Event);
        assert_eq!(o.field("seq"), Some(&TypedValue::U64(idx as u64)));
        assert_eq!(o.field("route"), Some(&TypedValue::Str("/tap".to_owned())));
    }

    let snap = tap_stats.snapshot();
    assert!(
        snap.dropped_batches > 0,
        "optional bounded tap must shed excess batches during 50ms stall: {snap:?}"
    );
    assert_eq!(
        snap.forwarded_batches + snap.dropped_batches,
        TOTAL_BATCHES as u64
    );
    assert_eq!(opt_batches.load(Ordering::Relaxed), snap.forwarded_batches);
    assert_eq!(opt_rows.load(Ordering::Relaxed), snap.forwarded_rows);
    println!(
        "[lance-batch-tap] {} durable Lance WAL batches committed in {:.2} ms while 50ms optional consumer still stalled; disk={TOTAL_ROWS}/{TOTAL_ROWS} rows intact; optional forwarded={} dropped={}",
        TOTAL_BATCHES - 1,
        elapsed.as_secs_f64() * 1000.0,
        snap.forwarded_batches,
        snap.dropped_batches
    );
}

// ---------------------------------------------------------------------------
// F6: Run-scoped `(capture_run_id, stamp)` joins across restarts & writer epochs
// ---------------------------------------------------------------------------

#[test]
fn two_process_restarts_on_one_shard_resolve_unambiguous_scoped_parents() {
    let tmp = TempScratchDir::new("f6-two-process-restarts").unwrap();
    let wal_dir = tmp.path().join("wal");
    let source_id = "f6-restart-stream";

    let run_proc = |run_label: &str| -> LanceWalReceipt {
        let out = spawn_helper_cmd("row-f6-restart", &wal_dir, source_id)
            .env(HELPER_RUN_LABEL_ENV, run_label)
            .output()
            .expect("spawn row-f6-restart helper");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "row-f6-restart ({run_label}) failed: status={:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
            out.status
        );
        stdout
            .lines()
            .find_map(LanceWalReceipt::from_kv_line)
            .unwrap_or_else(|| panic!("missing RECEIPT line for {run_label}:\n{stdout}"))
    };

    let receipt1 = run_proc("run-1");
    let receipt2 = run_proc("run-2");

    assert_eq!(receipt1.shard_id, receipt2.shard_id);
    assert_eq!(receipt1.epoch, 1);
    assert_eq!(receipt2.epoch, 2);
    assert_eq!(receipt1.cumulative_rows, 3);
    assert_eq!(receipt2.cumulative_rows, 6);
    assert!(!receipt1.capture_run_id.is_empty());
    assert!(!receipt2.capture_run_id.is_empty());
    assert_ne!(
        receipt1.capture_run_id, receipt2.capture_run_id,
        "independent process restarts must mint distinct capture_run_ids"
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let reader = rt.block_on(LanceWalReader::open(&wal_dir)).unwrap();
    let report = rt.block_on(reader.replay_from(None)).unwrap();
    assert_eq!(report.recovered_entries, 2);
    assert_eq!(report.recovered_rows, 6);
    assert_eq!(report.epochs_seen, vec![1, 2]);
    assert_eq!(report.entries[0].capture_run_id, receipt1.capture_run_id);
    assert_eq!(report.entries[1].capture_run_id, receipt2.capture_run_id);

    // Flatten ALL batches from both processes into one `Vec<DecodedObservation>`.
    let obs = try_decode_batches(&report.batches).expect("decode flattened F6 batches");
    assert_eq!(obs.len(), 6);

    let opens: Vec<_> = obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Open && o.name == "request")
        .collect();
    let errors: Vec<_> = obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Event)
        .collect();
    assert_eq!(opens.len(), 2);
    assert_eq!(errors.len(), 2);

    // Confirm both fresh OS processes emitted the EXACT same raw numeric stamp (reproducing F6)!
    assert_eq!(
        opens[0].stamp, opens[1].stamp,
        "fresh processes should emit identical raw RingweaveSubscriber initial stamps"
    );
    assert_eq!(errors[0].related, opens[0].stamp);
    assert_eq!(errors[1].related, opens[1].stamp);

    // Scoped parent verification succeeds with zero ambiguity!
    verify_scoped_parent_links(&obs).expect("all parent links must resolve uniquely within run");

    for expected_run in ["run-1", "run-2"] {
        let err = errors
            .iter()
            .copied()
            .find(|e| e.field("run") == Some(&TypedValue::Str(expected_run.to_owned())))
            .unwrap_or_else(|| panic!("missing error row for `{expected_run}`"));
        let parents = join_parent_in_run(&obs, err);
        assert_eq!(
            parents.len(),
            1,
            "error for `{expected_run}` must join to EXACTLY ONE parent Open in its run"
        );
        assert_eq!(
            parents[0].field("run"),
            Some(&TypedValue::Str(expected_run.to_owned()))
        );
        assert_eq!(parents[0].capture_run_id, err.capture_run_id);
    }
}

#[test]
fn single_capture_across_writer_epoch_change_preserves_shared_run_scope() {
    let tmp = TempScratchDir::new("f6-shared-run-across-epochs").unwrap();
    let wal_dir = tmp.path().join("wal");
    let source_id = "f6-shared-run-stream";
    let shared_run_id = "cap-shared-1";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let known = standard_known_keys();
    let schema = ArrowProcessor::new(&known, 16, |_| {}).schema().clone();

    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(LeaseConfig::fixed(8, 64, 8 * 1024));
    let batches_out: Arc<Mutex<Vec<arrow_array::RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let batches_sink = Arc::clone(&batches_out);
    let processor = ArrowProcessor::new(&known, 16, move |batch| {
        batches_sink.lock().unwrap().push(batch);
    });
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);

    let sub = RingweaveSubscriber::new(
        Arc::clone(&pool),
        NoClock,
        RowDeliveryPolicy::Authoritative,
    );
    let drops = Arc::clone(sub.drops());
    let dispatch = Dispatch::new(sub);

    reset_thread_cursor();
    // 1. Epoch 1: open span, flush Open batch, commit to Epoch 1 WAL, close writer.
    let live_span = tracing::dispatcher::with_default(&dispatch, || {
        tracing::info_span!(parent: None, "request", stage = "epoch1")
    });
    let _ = driver.flush();
    let epoch1_batches: Vec<_> = batches_out.lock().unwrap().drain(..).collect();
    assert_eq!(epoch1_batches.len(), 1);
    assert_eq!(epoch1_batches[0].num_rows(), 1);

    let receipt1 = {
        let mut w1 = rt
            .block_on(LanceWalWriter::open(
                &wal_dir,
                source_id,
                schema.clone(),
                LanceWalConfig::default().with_capture_run_id(shared_run_id),
            ))
            .unwrap();
        assert_eq!(w1.epoch(), 1);
        assert_eq!(w1.capture_run_id(), shared_run_id);
        let r = rt.block_on(w1.put_batches(epoch1_batches)).unwrap();
        rt.block_on(w1.close()).unwrap();
        r
    };
    assert_eq!(receipt1.epoch, 1);
    assert_eq!(receipt1.capture_run_id, shared_run_id);
    assert_eq!(receipt1.cumulative_rows, 1);

    // 2. Epoch 2 (same logical capture_run_id): emit Error(parent: &live_span) and Close(live_span).
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::error!(parent: &live_span, status = 503_u64, stage = "epoch2");
        drop(live_span);
    });
    reset_thread_cursor();
    let _ = driver.flush();
    let _ = driver.shutdown();
    assert_eq!(drops.total_dropped(), 0);
    drop(dispatch);

    let epoch2_batches: Vec<_> = batches_out.lock().unwrap().drain(..).collect();
    assert_eq!(epoch2_batches.len(), 1);
    assert_eq!(epoch2_batches[0].num_rows(), 2);

    let receipt2 = {
        let mut w2 = rt
            .block_on(LanceWalWriter::open(
                &wal_dir,
                source_id,
                schema,
                LanceWalConfig::default().with_capture_run_id(shared_run_id),
            ))
            .unwrap();
        assert_eq!(w2.epoch(), 2);
        assert_eq!(w2.capture_run_id(), shared_run_id);
        let r = rt.block_on(w2.put_batches(epoch2_batches)).unwrap();
        rt.block_on(w2.close()).unwrap();
        r
    };
    assert_eq!(receipt2.epoch, 2);
    assert_eq!(receipt2.capture_run_id, shared_run_id);
    assert_eq!(receipt2.cumulative_rows, 3);

    // 3. Independent replay across BOTH epochs joins Epoch-2 Error & Close unambiguously to Epoch-1 Open!
    let wal_reader = rt.block_on(LanceWalReader::open(&wal_dir)).unwrap();
    let report = rt.block_on(wal_reader.replay_from(None)).unwrap();
    assert_eq!(report.recovered_entries, 2);
    assert_eq!(report.recovered_rows, 3);
    assert_eq!(report.epochs_seen, vec![1, 2]);
    assert_eq!(report.entries[0].epoch, 1);
    assert_eq!(report.entries[0].capture_run_id, shared_run_id);
    assert_eq!(report.entries[1].epoch, 2);
    assert_eq!(report.entries[1].capture_run_id, shared_run_id);

    let obs = try_decode_batches(&report.batches).expect("decode shared-run multi-epoch batches");
    assert_eq!(obs.len(), 3);
    assert!(obs.iter().all(|o| o.capture_run_id == shared_run_id));
    verify_scoped_parent_links(&obs)
        .expect("Epoch-2 error and close must resolve unambiguously to Epoch-1 open under cap-shared-1");

    let open = obs
        .iter()
        .find(|o| o.kind == NormalizedKind::Open)
        .expect("Epoch-1 Open");
    let err = obs
        .iter()
        .find(|o| o.kind == NormalizedKind::Event)
        .expect("Epoch-2 Error");
    let close = obs
        .iter()
        .find(|o| o.kind == NormalizedKind::Close)
        .expect("Epoch-2 Close");

    let err_parents = join_parent_in_run(&obs, err);
    assert_eq!(err_parents.len(), 1);
    assert_eq!(err_parents[0], open);
    assert_eq!(
        err_parents[0].field("stage"),
        Some(&TypedValue::Str("epoch1".to_owned()))
    );

    let close_parents = join_parent_in_run(&obs, close);
    assert_eq!(close_parents.len(), 1);
    assert_eq!(close_parents[0], open);
}
