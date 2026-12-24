//! Opt-in acceptance checks for design/architecture/defects.md.
//! Each test asserts the desired outcome. Remove its ignore when repaired.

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
#[ignore = "W1: rejection must leave the accepted Lance checkpoint intact"]
fn rejected_lance_read_can_retry() {
    reject_then_retry("lance");
}

#[test]
#[ignore = "W1: rejection must leave the accepted IPC checkpoint intact"]
fn rejected_ipc_read_can_retry() {
    reject_then_retry("ipc");
}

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
    let receipts = [append("lance", &dir), append("lance", &dir), append("lance", &dir)];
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
#[ignore = "W2: no silent jump to the first survivor in a retained log"]
fn missing_first_lance_entry() {
    damaged_lance_entry(0, false);
}

#[test]
#[ignore = "W2: missing data between confirmed entries"]
fn missing_middle_lance_entry() {
    damaged_lance_entry(1, false);
}

#[test]
#[ignore = "W3: corruption before a later committed entry is not a torn tail"]
fn corrupt_middle_lance_entry() {
    damaged_lance_entry(1, true);
}

#[test]
#[ignore = "W4: bind checkpoints to their source and shard"]
fn foreign_lance_checkpoint() {
    let tmp = TempScratchDir::new("foreign").unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    let mark = tmp.path().join("accepted");
    assert_ne!(append("lance", &a).shard_id, append("lance", &b).shard_id);
    assert!(read("lance", &a, &mark, "req_c").status.success());
    let before = fs::read(&mark).unwrap();
    let foreign = read("lance", &b, &mark, "any");
    assert!(!foreign.status.success(), "{foreign:?}");
    assert_eq!(fs::read(mark).unwrap(), before);
}

#[test]
#[ignore = "W5: reopening must preserve data beyond interior corruption"]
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
