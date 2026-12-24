#![deny(unsafe_code)]

//! Real OS writer binary using graduated `RingweaveSubscriber` + `trace-lease` +
//! `DriverHandle` + `ArrowProcessor` backed by either the checksummed Arrow IPC
//! WAL (`--backend ipc`) or real `lance 15.0.0` MemWAL (`--backend lance`).

use durable_wal_replay::{
    DurableReceipt,
    ipc_wal::{IpcWalWriter, SyncMode},
    lance_wal::{LanceWalConfig, LanceWalWriter},
    standard_known_keys,
    workload::{emit_burst_events, emit_epoch2_req_c_workload, emit_exercise_5_workload},
};
use std::{
    env,
    io::{self, Write as _},
    path::PathBuf,
    process,
    sync::{Arc, Mutex},
};
use trace_arrow::ArrowProcessor;
use trace_capture::{DeliveryPolicy, RingweaveSubscriber, TracingSite};
use trace_clock_rdtsc::RdtscClock;
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::EventSlot;
use trace_lease::{Config as LeaseConfig, pool as lease_pool};
use tracing::Dispatch;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    Ipc,
    Lance,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Epoch1ThenBurst,
    Epoch2,
}

struct CliArgs {
    backend: Backend,
    dir: PathBuf,
    mode: Mode,
    sync_mode: SyncMode,
    source_id: String,
}

fn parse_args() -> Result<CliArgs, String> {
    let mut args = env::args().skip(1);
    let mut backend = None;
    let mut dir = None;
    let mut mode = None;
    let mut sync_mode = SyncMode::SyncData;
    let mut source_id = "writer-app".to_owned();

    while let Some(flag) = args.next() {
        let val = args
            .next()
            .ok_or_else(|| format!("missing value for {flag}"))?;
        match flag.as_str() {
            "--backend" => {
                backend = Some(match val.as_str() {
                    "ipc" => Backend::Ipc,
                    "lance" => Backend::Lance,
                    other => return Err(format!("unknown --backend `{other}`")),
                });
            }
            "--dir" => dir = Some(PathBuf::from(val)),
            "--mode" => {
                mode = Some(match val.as_str() {
                    "epoch1-then-burst" => Mode::Epoch1ThenBurst,
                    "epoch2" => Mode::Epoch2,
                    other => return Err(format!("unknown --mode `{other}`")),
                });
            }
            "--sync-mode" => {
                sync_mode = match val.as_str() {
                    "sync" => SyncMode::SyncData,
                    "buffered" => SyncMode::Buffered,
                    other => return Err(format!("unknown --sync-mode `{other}`")),
                };
            }
            "--source-id" => source_id = val,
            other => return Err(format!("unknown flag `{other}`")),
        }
    }

    Ok(CliArgs {
        backend: backend.ok_or("missing --backend")?,
        dir: dir.ok_or("missing --dir")?,
        mode: mode.ok_or("missing --mode")?,
        sync_mode,
        source_id,
    })
}

fn run_pipeline<F>(mode: Mode, last_receipt: Arc<Mutex<Option<DurableReceipt>>>, on_batch: F)
where
    F: FnMut(arrow_array::RecordBatch) + Send + 'static,
{
    let lease_cfg = LeaseConfig::fixed(16, 128, 16 * 1024);
    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(lease_cfg);
    let known = standard_known_keys();
    let processor = ArrowProcessor::new(&known, 32, on_batch);
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);

    let clock = RdtscClock::new();
    let sub = RingweaveSubscriber::new(Arc::clone(&pool), clock, DeliveryPolicy::Authoritative);
    let drops = Arc::clone(sub.drops());
    let dispatch = Dispatch::new(sub);

    match mode {
        Mode::Epoch1ThenBurst => {
            emit_exercise_5_workload(&dispatch);
            let _ = driver.flush();
            assert_eq!(drops.total_dropped(), 0, "Exercise 5 must have 0 drops");

            let receipt = last_receipt
                .lock()
                .unwrap()
                .clone()
                .expect("durable receipt must be recorded before stdout ack");
            assert_eq!(receipt.rows_in_entry, 8);
            assert_eq!(receipt.cumulative_rows, 8);

            println!("{}", receipt.to_kv_line());
            io::stdout().flush().expect("flush stdout receipt");

            // Continuously emit un-receipted burst batches into the durable WAL
            // until the parent test terminates us with SIGKILL.
            let mut next_seq = 1u64;
            loop {
                emit_burst_events(&dispatch, next_seq, 16);
                next_seq += 16;
                let _ = driver.flush();
            }
        }
        Mode::Epoch2 => {
            emit_epoch2_req_c_workload(&dispatch);
            let _ = driver.flush();
            assert_eq!(drops.total_dropped(), 0, "Epoch 2 req_c must have 0 drops");

            let receipt = last_receipt
                .lock()
                .unwrap()
                .clone()
                .expect("durable receipt must be recorded for Epoch 2");
            assert_eq!(receipt.rows_in_entry, 3);

            println!("{}", receipt.to_kv_line());
            io::stdout().flush().expect("flush stdout receipt");

            let _proc = driver.shutdown();
        }
    }
}

fn main() {
    let cli = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("writer_app error: {e}");
            process::exit(2);
        }
    };

    let last_receipt: Arc<Mutex<Option<DurableReceipt>>> = Arc::new(Mutex::new(None));

    match cli.backend {
        Backend::Ipc => {
            let shard_id = match durable_wal_replay::ipc_wal::load_ipc_meta_in_dir(&cli.dir) {
                Ok(meta) => meta.shard_id,
                Err(e) if e.kind() == io::ErrorKind::NotFound => uuid::Uuid::new_v4().to_string(),
                Err(e) => panic!("load IPC WAL metadata: {e}"),
            };
            let mut writer =
                IpcWalWriter::open_in_dir(&cli.dir, &cli.source_id, shard_id, cli.sync_mode)
                    .expect("open IPC WAL writer");
            let receipt_sink = Arc::clone(&last_receipt);
            run_pipeline(cli.mode, last_receipt, move |batch| {
                let receipt = writer
                    .append_batch(&batch)
                    .expect("append batch to IPC WAL");
                *receipt_sink.lock().unwrap() = Some(receipt);
            });
        }
        Backend::Lance => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("build tokio runtime");
            let known = standard_known_keys();
            let schema = ArrowProcessor::new(&known, 32, |_| {}).schema().clone();
            let writer = rt
                .block_on(LanceWalWriter::open(
                    &cli.dir,
                    &cli.source_id,
                    schema,
                    LanceWalConfig::default(),
                ))
                .expect("open Lance MemWAL writer");
            let shared_writer = Arc::new(Mutex::new(Some(writer)));
            let writer_for_sink = Arc::clone(&shared_writer);
            let rt_handle = rt.handle().clone();
            let receipt_sink = Arc::clone(&last_receipt);

            run_pipeline(cli.mode, last_receipt, move |batch| {
                let mut guard = writer_for_sink.lock().unwrap();
                let w = guard.as_mut().expect("LanceWalWriter open");
                let receipt = rt_handle
                    .block_on(w.put_batch(batch))
                    .expect("put batch to Lance MemWAL");
                *receipt_sink.lock().unwrap() = Some(receipt);
            });

            if let Some(w) = shared_writer.lock().unwrap().take() {
                rt.block_on(w.close()).expect("close Lance MemWAL writer");
            }
        }
    }
}
