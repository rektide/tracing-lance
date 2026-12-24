#![deny(unsafe_code)]

//! Replay integrity regression suite for durable WAL recovery (W1–W5):
//!
//! - **Checkpoint Acceptance & Binding:** checkpoints advance only after
//!   verification succeeds, bind strictly to `(source_id, shard_id)`, and
//!   reject foreign or out-of-range positions without modifying disk state.
//! - **Retained Lance WAL Integrity:** fresh and resumed scans enforce
//!   contiguous 1-based sequence history and fail closed on missing or
//!   corrupted entries instead of skipping ahead or treating interior
//!   corruption as a torn tail.
//! - **IPC Interior Corruption Preservation:** reopening an IPC WAL for write
//!   fails closed and preserves all bytes when interior corruption is detected,
//!   leaving genuinely incomplete final-frame recovery intact.

use durable_wal_replay::{
    DurableReceipt, TempScratchDir,
    ipc_wal::{HEADER_LEN, IpcWalWriter, SyncMode, WAL_FILENAME},
};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

// Use the finite, three-row fixture for *each* epoch. No wall-clock-dependent kill
// or unacknowledged tail is needed to demonstrate a gap.
fn append(backend: &str, dir: &Path) -> DurableReceipt {
    let output = Command::new(env!("CARGO_BIN_EXE_writer_app"))
        .args(["--backend", backend, "--mode", "epoch2", "--dir"])
        .arg(dir)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let receipt = String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(DurableReceipt::from_kv_line)
        .expect("writer receipt");
    assert_eq!(receipt.rows_in_entry, 3);
    receipt
}

fn read(backend: &str, dir: &Path, checkpoint: &Path, expect: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_replay_reader"))
        .args(["--backend", backend, "--expect", expect, "--dir"])
        .arg(dir)
        .arg("--checkpoint")
        .arg(checkpoint)
        .output()
        .unwrap()
}

fn rows(output: &Output) -> usize {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("recovered_rows="))
        .expect("replay result")
        .parse()
        .unwrap()
}

// ---------------------------------------------------------------------------
// Checkpoint Acceptance & Binding (W1, W4)
// ---------------------------------------------------------------------------

fn reject_then_retry(backend: &str) {
    let tmp = TempScratchDir::new("reject").unwrap();
    let dir = tmp.path().join("wal");
    let mark = tmp.path().join("accepted");
    append(backend, &dir);
    let first = read(backend, &dir, &mark, "req_c");
    assert!(first.status.success() && rows(&first) == 3, "{first:?}");
    let accepted = fs::read(&mark).unwrap();
    append(backend, &dir);
    let rejected = read(backend, &dir, &mark, "ex5");
    assert_eq!(rejected.status.code(), Some(1));
    assert_eq!(rows(&rejected), 3);
    let unchanged = fs::read(&mark).unwrap() == accepted;
    let retry = read(backend, &dir, &mark, "req_c");
    assert!(
        unchanged && retry.status.success() && rows(&retry) == 3,
        "checkpoint unchanged={unchanged}; retry={retry:?}"
    );
}

#[test]
fn rejected_lance_read_can_retry() {
    reject_then_retry("lance");
}

#[test]
fn rejected_ipc_read_can_retry() {
    reject_then_retry("ipc");
}

fn foreign_checkpoint_rejected(backend: &str) {
    let tmp = TempScratchDir::new("foreign").unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    let mark = tmp.path().join("accepted");
    assert_ne!(append(backend, &a).shard_id, append(backend, &b).shard_id);
    assert!(read(backend, &a, &mark, "req_c").status.success());
    let before = fs::read(&mark).unwrap();
    let foreign = read(backend, &b, &mark, "any");
    assert!(!foreign.status.success(), "{foreign:?}");
    assert_eq!(fs::read(mark).unwrap(), before);
}

#[test]
fn foreign_lance_checkpoint() {
    foreign_checkpoint_rejected("lance");
}

#[test]
fn foreign_ipc_checkpoint() {
    foreign_checkpoint_rejected("ipc");
}

// ---------------------------------------------------------------------------
// Retained Lance WAL Integrity (W2, W3)
// ---------------------------------------------------------------------------

fn entry(dir: &Path, name: &str) -> Option<PathBuf> {
    for item in fs::read_dir(dir).unwrap() {
        let item = item.unwrap();
        if item.file_name() == name {
            return Some(item.path());
        }
        if item.file_type().unwrap().is_dir()
            && let Some(found) = entry(&item.path(), name)
        {
            return Some(found);
        }
    }
    None
}

fn damaged_lance_entry(index: usize, corrupt: bool) {
    let tmp = TempScratchDir::new("gap").unwrap();
    let dir = tmp.path().join("wal");
    let mark = tmp.path().join("accepted");
    let receipts = [
        append("lance", &dir),
        append("lance", &dir),
        append("lance", &dir),
    ];
    let intact = read("lance", &dir, &tmp.path().join("control"), "any");
    assert!(intact.status.success() && rows(&intact) == 9, "{intact:?}");
    // Lance 15 uses a reversed 64-bit binary position for the WAL filename.
    let name = format!("{:064b}.arrow", receipts[index].entry_seq.reverse_bits());
    let path = entry(&dir, &name).expect("receipted Lance entry");
    let saved = tmp.path().join("original");
    fs::rename(&path, &saved).unwrap();
    if corrupt {
        fs::write(&path, b"corrupt interior entry").unwrap();
    }
    let damaged = read("lance", &dir, &mark, "any");
    let advanced = mark.exists();
    fs::rename(saved, path).unwrap();
    let retry = read("lance", &dir, &mark, "any");
    assert!(
        !damaged.status.success() && !advanced,
        "checkpoint created={advanced}; damaged={damaged:?}; retry={retry:?}"
    );
    assert!(retry.status.success() && rows(&retry) == 9, "{retry:?}");
}

#[test]
fn missing_first_lance_entry() {
    damaged_lance_entry(0, false);
}

#[test]
fn missing_middle_lance_entry() {
    damaged_lance_entry(1, false);
}

#[test]
fn corrupt_middle_lance_entry() {
    damaged_lance_entry(1, true);
}

// ---------------------------------------------------------------------------
// IPC Interior Corruption Preservation (W5)
// ---------------------------------------------------------------------------

#[test]
fn ipc_interior_checksum_failure_must_not_truncate() {
    let tmp = TempScratchDir::new("ipc-interior").unwrap();
    let dir = tmp.path().join("wal");
    let path = dir.join(WAL_FILENAME);
    append("ipc", &dir);
    let middle = fs::metadata(&path).unwrap().len() as usize;
    append("ipc", &dir);
    append("ipc", &dir);
    let intact = read("ipc", &dir, &tmp.path().join("control"), "any");
    assert!(intact.status.success() && rows(&intact) == 9, "{intact:?}");
    let mut damaged = fs::read(&path).unwrap();
    damaged[middle + HEADER_LEN] ^= 1;
    fs::write(&path, &damaged).unwrap();
    let result = IpcWalWriter::open_in_dir(&dir, "writer-app", "shard-0", SyncMode::SyncData);
    let after = fs::read(path).unwrap();
    assert!(
        result.is_err() && after == damaged,
        "reopen accepted={}, bytes before={} after={}",
        result.is_ok(),
        damaged.len(),
        after.len()
    );
}
