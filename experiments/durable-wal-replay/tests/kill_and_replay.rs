#![deny(unsafe_code)]

//! Real multi-process `SIGKILL` crash-and-replay proofs for both durable WAL
//! sinks (checksummed framed Arrow IPC WAL and real `lance = "=14.0.3"` MemWAL)
//! plus decoupled `BatchTap` isolation under a 50 ms stalled optional consumer.

use durable_wal_replay::{
    DurableReceipt, TempScratchDir,
    ipc_wal::{FRAME_MAGIC, IpcWalReader, IpcWalWriter, SyncMode},
    standard_known_keys,
    verify::{NormalizedKind, TypedValue, try_normalize_row_batches},
};
use std::{
    collections::HashMap,
    fs::OpenOptions,
    io::{self, BufRead, BufReader, Write as _},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, BatchTapLease, batch_tap, wrap_batch_tap};
use trace_capture::{DeliveryPolicy, RingweaveSubscriber, TracingSite, reset_thread_cursor};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{EventSlot, NoClock};
use trace_lease::{Config as LeaseConfig, pool as lease_pool};
use tracing::Dispatch;

const WRITER_BIN: &str = env!("CARGO_BIN_EXE_writer_app");
const READER_BIN: &str = env!("CARGO_BIN_EXE_replay_reader");

/// Isolated ~10-line `unsafe` helper strictly for sending real `SIGKILL` to a
/// spawned child process in integration tests.
#[allow(unsafe_code)]
fn send_sigkill(pid: u32) -> io::Result<()> {
    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn parse_kv_output(stdout: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for line in stdout.lines() {
        if let Some((k, v)) = line.split_once('=') {
            map.insert(k.trim().to_owned(), v.trim().to_owned());
        }
    }
    map
}

fn run_replay_reader(
    backend: &str,
    dir: &Path,
    checkpoint: &Path,
    expect: &str,
) -> HashMap<String, String> {
    let out = Command::new(READER_BIN)
        .args([
            "--backend",
            backend,
            "--dir",
            dir.to_str().unwrap(),
            "--checkpoint",
            checkpoint.to_str().unwrap(),
            "--expect",
            expect,
        ])
        .output()
        .expect("spawn replay_reader");

    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        out.status.success(),
        "replay_reader ({backend}, expect={expect}) failed: status={:?}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        out.status
    );
    parse_kv_output(&stdout)
}

fn run_sigkill_and_epoch2_proof(backend: &str) {
    let tmp = TempScratchDir::new(&format!("sigkill-{backend}")).expect("create scratch dir");
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("replay.ckpt");

    // 1. Spawn real Epoch 1 OS writer process: emits 8-observation Exercise 5,
    //    flushes to durable receipt, prints RECEIPT, then blasts un-receipted burst.
    let mut child = Command::new(WRITER_BIN)
        .args([
            "--backend",
            backend,
            "--dir",
            wal_dir.to_str().unwrap(),
            "--mode",
            "epoch1-then-burst",
            "--source-id",
            &format!("sigkill-{backend}-e1"),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn writer_app epoch1");

    let pid = child.id();
    let stdout = child.stdout.take().expect("writer stdout pipe");
    let mut stderr_pipe = child.stderr.take().expect("writer stderr pipe");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read RECEIPT line");
    if n == 0 {
        let status = child.wait().expect("wait failed writer_app");
        let mut stderr = String::new();
        let _ = io::Read::read_to_string(&mut stderr_pipe, &mut stderr);
        panic!(
            "writer_app ({backend}) exited before emitting RECEIPT (status={status:?})\nstderr:\n{stderr}"
        );
    }

    let receipt1 = DurableReceipt::from_kv_line(&line)
        .unwrap_or_else(|| panic!("invalid RECEIPT line from {backend}: `{line}`"));
    assert_eq!(receipt1.epoch, 1);
    assert_eq!(receipt1.rows_in_entry, 8);
    assert_eq!(receipt1.cumulative_rows, 8);

    // 2. Let un-receipted burst actively hammer the WAL for ~25 ms, then send real SIGKILL.
    thread::sleep(Duration::from_millis(25));
    send_sigkill(pid).expect("send SIGKILL to writer_app");
    let kill_status = child.wait().expect("wait killed writer_app");
    assert_eq!(
        kill_status.signal(),
        Some(libc::SIGKILL),
        "writer_app ({backend}) must die strictly from SIGKILL, got {kill_status:?}"
    );

    // 3. Spawn completely fresh OS replay_reader process (zero shared memory, zero producer).
    let pass1 = run_replay_reader(backend, &wal_dir, &ckpt_path, "ex5");
    assert_eq!(pass1.get("ex5_complete").map(String::as_str), Some("true"));
    assert_eq!(pass1.get("ex5_status").map(String::as_str), Some("8/8"));
    assert_eq!(
        pass1.get("burst_tail_valid").map(String::as_str),
        Some("true")
    );
    let e1_rows: usize = pass1["recovered_rows"].parse().unwrap();
    let e1_entries: usize = pass1["recovered_entries"].parse().unwrap();
    assert!(
        e1_rows >= 8,
        "{backend}: must recover at least the 8 receipted Ex5 rows (got {e1_rows})"
    );
    println!(
        "[{backend}] SIGKILL Pass 1: pid={pid} signal=SIGKILL recovered_entries={e1_entries} recovered_rows={e1_rows} burst_rows={} torn_tail_bytes={} torn_tail_entries={} ex5=8/8",
        pass1["burst_rows"], pass1["torn_tail_bytes"], pass1["torn_tail_entries"]
    );

    // 4. Spawn fresh Epoch 2 OS writer process on the SAME WAL directory.
    let e2_out = Command::new(WRITER_BIN)
        .args([
            "--backend",
            backend,
            "--dir",
            wal_dir.to_str().unwrap(),
            "--mode",
            "epoch2",
            "--source-id",
            &format!("sigkill-{backend}-e2"),
        ])
        .output()
        .expect("spawn writer_app epoch2");
    assert!(
        e2_out.status.success(),
        "writer_app ({backend}) epoch2 failed: status={:?}\nstderr:\n{}",
        e2_out.status,
        String::from_utf8_lossy(&e2_out.stderr)
    );
    let e2_stdout = String::from_utf8_lossy(&e2_out.stdout);
    let receipt2 = DurableReceipt::from_kv_line(&e2_stdout)
        .unwrap_or_else(|| panic!("invalid Epoch 2 RECEIPT line ({backend}): `{e2_stdout}`"));
    assert_eq!(receipt2.epoch, 2, "{backend}: Epoch 2 must advance epoch to 2");
    assert_eq!(receipt2.rows_in_entry, 3, "{backend}: Epoch 2 req_c has 3 rows");

    // 5. Spawn completely fresh OS replay_reader resuming from saved checkpoint.
    //    Must recover EXACTLY the 3 Epoch 2 rows (0 duplicates, 0 skips).
    let pass2 = run_replay_reader(backend, &wal_dir, &ckpt_path, "req_c");
    assert_eq!(
        pass2.get("req_c_complete").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        pass2.get("recovered_rows").map(String::as_str),
        Some("3"),
        "{backend}: Epoch 2 checkpoint resume must yield exact 3 rows only (got {pass2:?})"
    );
    assert_eq!(
        pass2.get("recovered_entries").map(String::as_str),
        Some("1"),
        "{backend}: Epoch 2 checkpoint resume must yield exact 1 data entry"
    );
    assert_eq!(
        pass2.get("epochs_seen").map(String::as_str),
        Some("2"),
        "{backend}: Epoch 2 checkpoint resume must observe only epoch 2"
    );
    println!(
        "[{backend}] Epoch 2 Resume Pass 2: epoch={} entry_seq={} recovered_entries={} recovered_rows={} fence_sentinels={} req_c=3/3 (0 dup, 0 skip)",
        receipt2.epoch,
        receipt2.entry_seq,
        pass2["recovered_entries"],
        pass2["recovered_rows"],
        pass2["fence_sentinels_seen"]
    );
}

#[test]
fn ipc_wal_sigkill_mid_burst_recovers_exact_receipt_and_resumes_epoch2() {
    run_sigkill_and_epoch2_proof("ipc");
}

#[test]
fn lance_memwal_sigkill_mid_burst_recovers_exact_receipt_and_resumes_epoch2() {
    run_sigkill_and_epoch2_proof("lance");
}

#[test]
fn ipc_wal_explicit_torn_tail_recovers_and_truncates_cleanly_on_epoch2() {
    let tmp = TempScratchDir::new("ipc-torn-tail").expect("create scratch dir");
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("replay.ckpt");

    // Emit Epoch 1 via real writer_app and kill after receipt.
    let mut child = Command::new(WRITER_BIN)
        .args([
            "--backend",
            "ipc",
            "--dir",
            wal_dir.to_str().unwrap(),
            "--mode",
            "epoch1-then-burst",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn writer_app");
    let pid = child.id();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut stderr_pipe = child.stderr.take().unwrap();
    let mut line = String::new();
    let n = reader.read_line(&mut line).unwrap();
    if n == 0 {
        let status = child.wait().expect("wait failed writer_app");
        let mut stderr = String::new();
        let _ = io::Read::read_to_string(&mut stderr_pipe, &mut stderr);
        panic!(
            "writer_app (ipc-torn-tail) exited before emitting RECEIPT (status={status:?})\nstderr:\n{stderr}"
        );
    }
    let _ = DurableReceipt::from_kv_line(&line).expect("valid receipt");
    send_sigkill(pid).unwrap();
    let _ = child.wait().unwrap();

    // Deterministically append a 19-byte torn partial frame to wal.ipc.
    let wal_file = wal_dir.join("wal.ipc");
    {
        let mut f = OpenOptions::new().append(true).open(&wal_file).unwrap();
        f.write_all(&FRAME_MAGIC).unwrap();
        f.write_all(&[0xAA; 15]).unwrap();
        f.sync_data().unwrap();
    }

    // Fresh replay_reader must report torn_tail_bytes >= 19 with 0 panics and ex5=8/8.
    let pass1 = run_replay_reader("ipc", &wal_dir, &ckpt_path, "ex5");
    let torn: u64 = pass1["torn_tail_bytes"].parse().unwrap();
    assert!(torn >= 19, "expected torn_tail_bytes >= 19, got {torn}");
    assert_eq!(pass1["ex5_complete"], "true");

    // Epoch 2 truncates torn tail cleanly and appends req_c.
    let e2_out = Command::new(WRITER_BIN)
        .args([
            "--backend",
            "ipc",
            "--dir",
            wal_dir.to_str().unwrap(),
            "--mode",
            "epoch2",
        ])
        .output()
        .unwrap();
    assert!(
        e2_out.status.success(),
        "writer_app (ipc-torn-tail) epoch2 failed: status={:?}\nstdout:\n{}\nstderr:\n{}",
        e2_out.status,
        String::from_utf8_lossy(&e2_out.stdout),
        String::from_utf8_lossy(&e2_out.stderr)
    );

    // Fresh replay_reader resumes cleanly at exact saved offset with 0 torn bytes.
    let pass2 = run_replay_reader("ipc", &wal_dir, &ckpt_path, "req_c");
    assert_eq!(pass2["torn_tail_bytes"], "0");
    assert_eq!(pass2["recovered_rows"], "3");
    assert_eq!(pass2["req_c_complete"], "true");
    println!(
        "[ipc-torn-tail] deterministic torn_tail_bytes={torn} recovered cleanly; Epoch 2 truncated and resumed with 3/3 req_c rows"
    );
}

#[test]
fn decoupled_batch_tap_isolates_durable_wal_receipts_from_50ms_stalled_optional() {
    const TOTAL_BATCHES: usize = 20;
    const ROWS_PER_BATCH: usize = 16;
    const TOTAL_ROWS: usize = TOTAL_BATCHES * ROWS_PER_BATCH;

    let tmp = TempScratchDir::new("batch-tap-isolation").expect("create scratch dir");
    let wal_dir = tmp.path().join("wal");

    let (tap_tx, tap_rx) = batch_tap(2);
    let tap_stats = tap_tx.stats();

    let opt_entered_stall = Arc::new(AtomicBool::new(false));
    let opt_entered_bg = Arc::clone(&opt_entered_stall);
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
        }
        ob.fetch_add(1, Ordering::Relaxed);
        or.fetch_add(lease.num_rows() as u64, Ordering::Relaxed);
        drop(lease);
    });

    // Durable required sink: IPC WAL (SyncMode::Buffered for fast sub-ms durable framing
    // so elapsed timing cleanly isolates the 50 ms optional stall!).
    let mut wal_writer =
        IpcWalWriter::open_in_dir(&wal_dir, "tap-test", "shard-0", SyncMode::Buffered)
            .expect("open IPC WAL");
    let receipts: Arc<Mutex<Vec<DurableReceipt>>> = Arc::new(Mutex::new(Vec::new()));
    let receipts_sink = Arc::clone(&receipts);
    let durable_batches = Arc::new(AtomicUsize::new(0));
    let durable_batches_sink = Arc::clone(&durable_batches);

    let required_sink = move |batch: arrow_array::RecordBatch| {
        let receipt = wal_writer
            .append_batch(&batch)
            .expect("append batch to IPC WAL");
        receipts_sink.lock().unwrap().push(receipt);
        durable_batches_sink.fetch_add(1, Ordering::Release);
    };

    let known = standard_known_keys();
    let tapped_sink = wrap_batch_tap(required_sink, tap_tx);
    let processor = ArrowProcessor::new(&known, ROWS_PER_BATCH, tapped_sink);

    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(LeaseConfig::fixed(16, 128, 16 * 1024));
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);

    let sub = RingweaveSubscriber::new(Arc::clone(&pool), NoClock, DeliveryPolicy::Authoritative);
    let drops = Arc::clone(sub.drops());
    let dispatch = Dispatch::new(sub);

    reset_thread_cursor();
    // Prime batch 0 so the optional consumer deterministically enters its 50 ms stall.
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

    // Stream remaining 19 batches through RingweaveSubscriber -> ArrowProcessor -> wrap_batch_tap -> IPC WAL
    // while optional consumer is actively stalled for 50 ms.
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
    reset_thread_cursor();

    assert_eq!(drops.total_dropped(), 0);
    assert_eq!(durable_batches.load(Ordering::Acquire), TOTAL_BATCHES);
    assert!(
        elapsed < Duration::from_millis(25),
        "durable IPC WAL receipts must not block on 50ms stalled optional tap (elapsed={elapsed:?})"
    );

    // Shutdown driver and immediately drop ArrowProcessor (dropping BatchTapSender)
    // before joining the optional consumer thread.
    drop(driver.shutdown());
    let _ = tap_handle.join();

    // Verify all 20 receipts and 320 rows are 100% intact on disk via independent IpcWalReader!
    let all_receipts = receipts.lock().unwrap();
    assert_eq!(all_receipts.len(), TOTAL_BATCHES);
    assert_eq!(all_receipts.last().unwrap().cumulative_rows, TOTAL_ROWS as u64);

    let disk_report = IpcWalReader::read_in_dir(&wal_dir, None).expect("read IPC WAL back");
    assert_eq!(disk_report.recovered_entries, TOTAL_BATCHES);
    assert_eq!(disk_report.recovered_rows, TOTAL_ROWS);
    assert_eq!(disk_report.torn_tail_bytes, 0);
    let obs = try_normalize_row_batches(&disk_report.all_batches()).expect("decode WAL batches");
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
        "[batch-tap] 19 durable WAL batches committed in {:.2} ms during 50ms optional stall; disk={TOTAL_ROWS}/{TOTAL_ROWS} rows intact; optional forwarded={} dropped={}",
        elapsed.as_secs_f64() * 1000.0,
        snap.forwarded_batches,
        snap.dropped_batches
    );
}
