#![deny(unsafe_code)]

//! Completely fresh, producer-free OS binary that attaches strictly to an
//! on-disk durable WAL directory (`--backend ipc` or `--backend lance`),
//! resumes from an optional checkpoint file, decodes every `RecordBatch` using
//! only self-contained Arrow dictionaries + `ExtraValueTag`, verifies Exercise 5
//! (`8/8`) or Epoch 2 `req_c` (`3/3`), persists the updated checkpoint, and
//! prints a structured `key=value` summary.

use durable_wal_replay::{
    ipc_wal::{IpcReplayCheckpoint, IpcWalReader},
    lance_wal::{LanceReplayCheckpoint, LanceWalReader},
    verify::{
        ex5_expected_observations, req_c_expected_observations, try_normalize_row_batches,
        verify_burst_tail, verify_symbolic_completeness,
    },
};
use std::{env, path::PathBuf, process};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    Ipc,
    Lance,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExpectMode {
    Any,
    Ex5,
    ReqC,
}

struct CliArgs {
    backend: Backend,
    dir: PathBuf,
    checkpoint: Option<PathBuf>,
    expect: ExpectMode,
}

fn parse_args() -> Result<CliArgs, String> {
    let mut args = env::args().skip(1);
    let mut backend = None;
    let mut dir = None;
    let mut checkpoint = None;
    let mut expect = ExpectMode::Any;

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
            "--checkpoint" => checkpoint = Some(PathBuf::from(val)),
            "--expect" => {
                expect = match val.as_str() {
                    "any" => ExpectMode::Any,
                    "ex5" => ExpectMode::Ex5,
                    "req_c" => ExpectMode::ReqC,
                    other => return Err(format!("unknown --expect `{other}`")),
                };
            }
            other => return Err(format!("unknown flag `{other}`")),
        }
    }

    Ok(CliArgs {
        backend: backend.ok_or("missing --backend")?,
        dir: dir.ok_or("missing --dir")?,
        checkpoint,
        expect,
    })
}

fn format_epochs(epochs: &[u64]) -> String {
    epochs
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn main() {
    let cli = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("replay_reader error: {e}");
            process::exit(2);
        }
    };

    enum PendingCheckpoint {
        Ipc(IpcReplayCheckpoint),
        Lance(LanceReplayCheckpoint),
    }

    let (
        backend_str,
        batches,
        recovered_entries,
        recovered_rows,
        torn_tail_bytes,
        torn_tail_entries,
        fence_sentinels_seen,
        epochs_seen,
        ckpt_entry_seq,
        ckpt_offset_or_row,
        pending_checkpoint,
    ) = match cli.backend {
        Backend::Ipc => {
            let prev = match cli
                .checkpoint
                .as_deref()
                .map(IpcReplayCheckpoint::load)
                .transpose()
            {
                Ok(ckpt) => ckpt.flatten(),
                Err(e) => {
                    eprintln!("replay_reader error: load IPC checkpoint: {e}");
                    process::exit(1);
                }
            };
            let report = match IpcWalReader::read_in_dir(&cli.dir, prev) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("replay_reader error: read IPC WAL from disk: {e}");
                    process::exit(1);
                }
            };
            let batches = report.all_batches();
            (
                "ipc",
                batches,
                report.recovered_entries,
                report.recovered_rows,
                report.torn_tail_bytes,
                0usize,
                0usize,
                report.epochs_seen,
                report.checkpoint.last_entry_seq,
                report.checkpoint.file_offset,
                PendingCheckpoint::Ipc(report.checkpoint),
            )
        }
        Backend::Lance => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("build tokio runtime");
            let prev = match cli
                .checkpoint
                .as_deref()
                .map(LanceReplayCheckpoint::load)
                .transpose()
            {
                Ok(ckpt) => ckpt.flatten(),
                Err(e) => {
                    eprintln!("replay_reader error: load Lance checkpoint: {e}");
                    process::exit(1);
                }
            };
            let report = match rt.block_on(LanceWalReader::read_in_dir(&cli.dir, prev)) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("replay_reader error: read Lance MemWAL from disk: {e}");
                    process::exit(1);
                }
            };
            let batches = report.all_batches();
            (
                "lance",
                batches,
                report.recovered_entries,
                report.recovered_rows,
                0u64,
                report.torn_tail_entries,
                report.fence_sentinels_seen,
                report.epochs_seen,
                report.checkpoint.last_entry_seq,
                report.checkpoint.last_row_in_entry as u64,
                PendingCheckpoint::Lance(report.checkpoint),
            )
        }
    };

    let obs = match try_normalize_row_batches(&batches) {
        Ok(obs) => obs,
        Err(e) => {
            eprintln!("replay_reader error: producer-free decode of WAL batches: {e}");
            process::exit(1);
        }
    };
    assert_eq!(obs.len(), recovered_rows);

    let (ex5_complete, ex5_report_detail, burst_rows, burst_tail_valid) = if obs.len() >= 8 {
        let ex5_rep = verify_symbolic_completeness(&ex5_expected_observations(), &obs[..8], 0);
        let tail_ok = verify_burst_tail(&obs[8..]);
        let detail = if ex5_rep.complete {
            "8/8".to_owned()
        } else {
            format!("fail:{}", ex5_rep.mismatch_details.join("; "))
        };
        (ex5_rep.complete && tail_ok, detail, obs.len() - 8, tail_ok)
    } else {
        (false, format!("too_few_rows:{}", obs.len()), 0, true)
    };

    let req_c_rep = verify_symbolic_completeness(&req_c_expected_observations(), &obs, 0);
    let req_c_complete = req_c_rep.complete;

    println!("backend={backend_str}");
    println!("recovered_entries={recovered_entries}");
    println!("recovered_rows={recovered_rows}");
    println!("torn_tail_bytes={torn_tail_bytes}");
    println!("torn_tail_entries={torn_tail_entries}");
    println!("fence_sentinels_seen={fence_sentinels_seen}");
    println!("epochs_seen={}", format_epochs(&epochs_seen));
    println!("ex5_complete={ex5_complete}");
    println!("ex5_status={ex5_report_detail}");
    println!("burst_rows={burst_rows}");
    println!("burst_tail_valid={burst_tail_valid}");
    println!("req_c_complete={req_c_complete}");
    println!("checkpoint_entry_seq={ckpt_entry_seq}");
    println!("checkpoint_offset_or_row={ckpt_offset_or_row}");

    match cli.expect {
        ExpectMode::Ex5 if !ex5_complete => {
            eprintln!("expected ex5_complete=true, got status={ex5_report_detail}");
            process::exit(1);
        }
        ExpectMode::ReqC if !req_c_complete => {
            eprintln!(
                "expected req_c_complete=true, details={:?}",
                req_c_rep.mismatch_details
            );
            process::exit(1);
        }
        _ => {}
    }

    // Persist the updated checkpoint ONLY AFTER decode and verification succeed.
    if let Some(ckpt_path) = cli.checkpoint.as_deref() {
        let save_res = match &pending_checkpoint {
            PendingCheckpoint::Ipc(ckpt) => ckpt.save(ckpt_path),
            PendingCheckpoint::Lance(ckpt) => ckpt.save(ckpt_path),
        };
        if let Err(e) = save_res {
            eprintln!("replay_reader error: save checkpoint: {e}");
            process::exit(1);
        }
    }
}
