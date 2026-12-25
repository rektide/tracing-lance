#![forbid(unsafe_code)]

//! Replay integrity and fail-closed writer qualification suite (W1–W4, W6–W8, G1–G2):
//!
//! - **W1 (`rejected_read_leaves_checkpoint_intact_and_retries`):** checkpoints
//!   advance strictly AFTER verification succeeds; rejecting a read leaves the
//!   on-disk checkpoint untouched so retry recovers the exact suffix.
//! - **W2 (`missing_first_and_middle_entries_fail_closed_and_recover_after_restore`):**
//!   missing first or interior entries fail closed with `MissingEntry` on both
//!   fresh and resumed reads (and on writer reopen) without advancing checkpoints,
//!   and recover cleanly once restored.
//! - **W3 (`corrupt_middle_entry_fails_closed_and_recovers_after_restore`):**
//!   interior entry corruption fails closed with `CorruptEntry` rather than
//!   folding the remainder into a torn tail, and recovers once restored.
//! - **W4 (`foreign_and_out_of_range_checkpoints_rejected_without_overwrite`):**
//!   foreign `(source_id, shard_id)` and impossible/out-of-range checkpoints fail
//!   closed without modifying disk state, while valid mid-entry checkpoints resume
//!   with exact row granularity.
//! - **G1 (`write_failure_taints_writer_without_false_receipt_and_reopen_preserves_cumulative_rows`):**
//!   lost-reply after publish, failure before publish, and real `ShardWriter::put`
//!   errors taint the writer without issuing false receipts, refuse all subsequent
//!   puts with `Tainted`, leave at most one physical copy, and preserve strictly
//!   monotonic `cumulative_rows` across Epoch 1 -> Epoch 2 reopen.
//! - **W8 (`concurrent_first_open_elects_single_shard_identity`):**
//!   synchronized concurrent opens on an absent directory elect a single writer
//!   and shard UUID, rejecting the loser with `WriterAlreadyActive`, and allow
//!   clean serialized handover after close.
//! - **W6 (`cancelled_put_future_taints_writer_and_reopen_reconciles_receipts`):**
//!   dropping/cancelling a `put` future after entry taints the writer so no false
//!   undercounted receipt is issued, and reopening reconciles exact on-disk
//!   `cumulative_rows`.
//! - **W7 (`tampered_checkpoint_cumulative_rows_rejected_including_mid_entry_and_fence`):**
//!   `replay_from` verifies `checkpoint.cumulative_rows` against actual retained
//!   prefix entries including mid-entry cuts and 0-row epoch fence sentinels.
//! - **G2 (`replay_covering_detects_hidden_acknowledged_suffix_and_recovers_after_restore`):**
//!   `replay_covering` fails closed with `MissingAcknowledgedSuffix` when an
//!   acknowledged suffix is hidden (leaving a shorter hole-free log) and recovers
//!   the exact suffix once restored.

mod common;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use common::{
    TempScratchDir, emit_epoch2_req_c_workload, ex5_expected_observations, find_entry_file,
    lance_wal_entry_filename, req_c_expected_observations, standard_known_keys,
    verify_symbolic_completeness,
};
use std::{
    fs,
    future::Future,
    io::{BufRead, BufReader, Write as _},
    path::Path,
    pin::pin,
    process::{Command, Stdio},
    sync::{Arc, Barrier},
    task::{Context, Poll, Waker},
    thread,
    time::{Duration, Instant},
};
use trace_arrow::ArrowProcessor;
use trace_capture::{DeliveryPolicy, RingweaveSubscriber, TracingSite};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{EventSlot, NoClock};
use trace_lance::{
    DurabilityLevel, LanceCheckpoint, LanceWalConfig, LanceWalError, LanceWalReader,
    LanceWalWriter, SHARD_META_FILENAME, WriteFault, load_or_create_shard_meta, load_shard_meta,
    try_decode_batches,
};
use trace_lease::{Config as LeaseConfig, pool as lease_pool};
use tracing::Dispatch;

fn make_req_c_batch() -> RecordBatch {
    let known = standard_known_keys();
    let collected = Arc::new(std::sync::Mutex::new(Vec::<RecordBatch>::new()));
    let collected_sink = Arc::clone(&collected);
    let processor = ArrowProcessor::new(&known, 32, move |batch| {
        collected_sink.lock().unwrap().push(batch);
    });
    let (pool, reader) = lease_pool::<EventSlot<TracingSite>>(LeaseConfig::fixed(8, 64, 8 * 1024));
    let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 64);
    let sub = RingweaveSubscriber::new(Arc::clone(&pool), NoClock, DeliveryPolicy::Authoritative);
    let dispatch = Dispatch::new(sub);

    emit_epoch2_req_c_workload(&dispatch);
    let _ = driver.flush();
    let _ = driver.shutdown();

    let mut batches = collected.lock().unwrap();
    assert_eq!(batches.len(), 1);
    let batch = batches.pop().unwrap();
    assert_eq!(batch.num_rows(), 3);
    batch
}

#[tokio::test]
async fn rejected_read_leaves_checkpoint_intact_and_retries() {
    let tmp = TempScratchDir::new("w1-reject").unwrap();
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("accepted.ckpt");

    let batch1 = make_req_c_batch();
    let schema = batch1.schema();
    let mut writer = LanceWalWriter::open(&wal_dir, "w1-src", schema, LanceWalConfig::default())
        .await
        .unwrap();
    let r1 = writer.put_batch(batch1).await.unwrap();
    assert_eq!(r1.epoch, 1);
    assert_eq!(r1.entry_seq, 1);
    assert_eq!(r1.rows_in_entry, 3);
    assert_eq!(r1.cumulative_rows, 3);
    assert_eq!(r1.durability, DurabilityLevel::ProcessCrashAtomic);

    // First read accepts req_c and atomically saves checkpoint.
    let reader = LanceWalReader::open(&wal_dir).await.unwrap();
    let rep1 = reader.replay_from(None).await.unwrap();
    assert_eq!(rep1.recovered_entries, 1);
    assert_eq!(rep1.recovered_rows, 3);
    let obs1 = try_decode_batches(&rep1.batches).unwrap();
    assert!(verify_symbolic_completeness(&req_c_expected_observations(), &obs1).complete);
    rep1.next_checkpoint.save_atomic(&ckpt_path).unwrap();
    let saved_bytes_after_1 = fs::read(&ckpt_path).unwrap();

    // Append second req_c entry.
    let r2 = writer.put_batch(make_req_c_batch()).await.unwrap();
    assert_eq!(r2.entry_seq, 2);
    assert_eq!(r2.cumulative_rows, 6);
    writer.close().await.unwrap();

    // Consumer reads entry 2, checks against the wrong expectation (ex5), and
    // rejects WITHOUT calling save_atomic.
    let loaded = LanceCheckpoint::load(&ckpt_path).unwrap().unwrap();
    let rep2_rejected = reader.replay_from(Some(&loaded)).await.unwrap();
    assert_eq!(rep2_rejected.recovered_rows, 3);
    let obs2 = try_decode_batches(&rep2_rejected.batches).unwrap();
    assert!(!verify_symbolic_completeness(&ex5_expected_observations(), &obs2).complete);
    // Reject -> do not save checkpoint.
    assert_eq!(fs::read(&ckpt_path).unwrap(), saved_bytes_after_1);

    // Retry from unchanged checkpoint recovers exact 3 rows and succeeds against req_c.
    let reloaded = LanceCheckpoint::load(&ckpt_path).unwrap().unwrap();
    assert_eq!(reloaded, loaded);
    let rep2_retry = reader.replay_from(Some(&reloaded)).await.unwrap();
    assert_eq!(rep2_retry.recovered_entries, 1);
    assert_eq!(rep2_retry.recovered_rows, 3);
    assert_eq!(rep2_retry.next_checkpoint.cumulative_rows, 6);
    let obs_retry = try_decode_batches(&rep2_retry.batches).unwrap();
    assert!(verify_symbolic_completeness(&req_c_expected_observations(), &obs_retry).complete);
    rep2_retry.next_checkpoint.save_atomic(&ckpt_path).unwrap();

    // At tip: returns 0 new rows and unchanged checkpoint.
    let at_tip_ckpt = LanceCheckpoint::load(&ckpt_path).unwrap().unwrap();
    let at_tip = reader.replay_from(Some(&at_tip_ckpt)).await.unwrap();
    assert_eq!(at_tip.recovered_entries, 0);
    assert_eq!(at_tip.recovered_rows, 0);
    assert_eq!(at_tip.next_checkpoint, at_tip_ckpt);
}

#[tokio::test]
async fn missing_first_and_middle_entries_fail_closed_and_recover_after_restore() {
    let tmp = TempScratchDir::new("w2-missing").unwrap();
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("accepted.ckpt");

    let b1 = make_req_c_batch();
    let schema = b1.schema();
    let mut writer =
        LanceWalWriter::open(&wal_dir, "w2-src", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    let r1 = writer.put_batch(b1).await.unwrap();
    let r2 = writer.put_batch(make_req_c_batch()).await.unwrap();
    let r3 = writer.put_batch(make_req_c_batch()).await.unwrap();
    assert_eq!([r1.entry_seq, r2.entry_seq, r3.entry_seq], [1, 2, 3]);
    assert_eq!(r3.cumulative_rows, 9);
    writer.close().await.unwrap();

    let reader = LanceWalReader::open(&wal_dir).await.unwrap();
    let intact = reader.replay_from(None).await.unwrap();
    assert_eq!(intact.recovered_entries, 3);
    assert_eq!(intact.recovered_rows, 9);

    // Case A: Hide first entry (position 1) -> fails closed with MissingEntry { position: 1 }.
    let entry1_path =
        find_entry_file(&wal_dir, &lance_wal_entry_filename(r1.entry_seq)).expect("entry 1 file");
    let backup1 = tmp.path().join("backup_entry1.arrow");
    fs::rename(&entry1_path, &backup1).unwrap();

    let err_first = reader.replay_from(None).await.unwrap_err();
    assert!(
        matches!(err_first, LanceWalError::MissingEntry { position: 1, highest: 3, .. }),
        "expected MissingEntry(1), got {err_first:?}"
    );
    assert!(!ckpt_path.exists());

    // Restore first entry -> full replay recovers 9/9.
    fs::rename(&backup1, &entry1_path).unwrap();
    let restored_first = reader.replay_from(None).await.unwrap();
    assert_eq!(restored_first.recovered_rows, 9);

    // Save accepted checkpoint after entry 1 (3 rows).
    let ckpt_after_1 = LanceCheckpoint {
        source_id: "w2-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 1,
        last_row_in_entry: 3,
        cumulative_rows: 3,
    };
    ckpt_after_1.save_atomic(&ckpt_path).unwrap();
    let ckpt_bytes_before = fs::read(&ckpt_path).unwrap();

    // Case B: Hide middle entry (position 2) -> both fresh and resumed reads + writer reopen fail closed!
    let entry2_path =
        find_entry_file(&wal_dir, &lance_wal_entry_filename(r2.entry_seq)).expect("entry 2 file");
    let backup2 = tmp.path().join("backup_entry2.arrow");
    fs::rename(&entry2_path, &backup2).unwrap();

    let err_mid_fresh = reader.replay_from(None).await.unwrap_err();
    assert!(
        matches!(err_mid_fresh, LanceWalError::MissingEntry { position: 2, highest: 3, .. }),
        "expected MissingEntry(2) on fresh read, got {err_mid_fresh:?}"
    );
    let err_mid_resumed = reader.replay_from(Some(&ckpt_after_1)).await.unwrap_err();
    assert!(
        matches!(err_mid_resumed, LanceWalError::MissingEntry { position: 2, highest: 3, .. }),
        "expected MissingEntry(2) on resumed read, got {err_mid_resumed:?}"
    );
    let err_reopen =
        LanceWalWriter::open(&wal_dir, "w2-src", schema, LanceWalConfig::default())
            .await
            .err()
            .expect("reopen must fail closed on missing interior entry");
    assert!(
        matches!(err_reopen, LanceWalError::MissingEntry { position: 2, highest: 3, .. }),
        "expected MissingEntry(2) on writer reopen, got {err_reopen:?}"
    );
    assert_eq!(fs::read(&ckpt_path).unwrap(), ckpt_bytes_before);

    // Restore middle entry -> resumed read recovers exact 6 suffix rows (entries 2 and 3).
    fs::rename(&backup2, &entry2_path).unwrap();
    let suffix = reader.replay_from(Some(&ckpt_after_1)).await.unwrap();
    assert_eq!(suffix.recovered_entries, 2);
    assert_eq!(suffix.recovered_rows, 6);
    assert_eq!(suffix.next_checkpoint.last_entry_seq, 3);
    assert_eq!(suffix.next_checkpoint.cumulative_rows, 9);
}

#[tokio::test]
async fn corrupt_middle_entry_fails_closed_and_recovers_after_restore() {
    let tmp = TempScratchDir::new("w3-corrupt").unwrap();
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("accepted.ckpt");

    let b1 = make_req_c_batch();
    let schema = b1.schema();
    let mut writer =
        LanceWalWriter::open(&wal_dir, "w3-src", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    let r1 = writer.put_batch(b1).await.unwrap();
    let r2 = writer.put_batch(make_req_c_batch()).await.unwrap();
    let _r3 = writer.put_batch(make_req_c_batch()).await.unwrap();
    writer.close().await.unwrap();

    let ckpt_after_1 = LanceCheckpoint {
        source_id: "w3-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 1,
        last_row_in_entry: 3,
        cumulative_rows: 3,
    };
    ckpt_after_1.save_atomic(&ckpt_path).unwrap();
    let ckpt_bytes_before = fs::read(&ckpt_path).unwrap();

    // Corrupt middle entry (position 2) in place while keeping a clean backup.
    let entry2_path =
        find_entry_file(&wal_dir, &lance_wal_entry_filename(r2.entry_seq)).expect("entry 2 file");
    let backup2 = tmp.path().join("backup_entry2.arrow");
    fs::copy(&entry2_path, &backup2).unwrap();
    fs::write(&entry2_path, b"corrupt interior wal entry bytes").unwrap();

    let reader = LanceWalReader::open(&wal_dir).await.unwrap();
    let err_fresh = reader.replay_from(None).await.unwrap_err();
    assert!(
        matches!(err_fresh, LanceWalError::CorruptEntry { position: 2, highest: 3, .. }),
        "expected CorruptEntry(2) on fresh read, got {err_fresh:?}"
    );
    let err_resumed = reader.replay_from(Some(&ckpt_after_1)).await.unwrap_err();
    assert!(
        matches!(err_resumed, LanceWalError::CorruptEntry { position: 2, highest: 3, .. }),
        "expected CorruptEntry(2) on resumed read, got {err_resumed:?}"
    );
    let err_reopen =
        LanceWalWriter::open(&wal_dir, "w3-src", schema, LanceWalConfig::default())
            .await
            .err()
            .expect("reopen must fail closed on corrupt interior entry");
    assert!(
        matches!(err_reopen, LanceWalError::CorruptEntry { position: 2, highest: 3, .. }),
        "expected CorruptEntry(2) on reopen, got {err_reopen:?}"
    );
    assert_eq!(fs::read(&ckpt_path).unwrap(), ckpt_bytes_before);

    // Restore original entry 2 -> resumed replay recovers exact 6 suffix rows cleanly.
    fs::rename(&backup2, &entry2_path).unwrap();
    let recovered = reader.replay_from(Some(&ckpt_after_1)).await.unwrap();
    assert_eq!(recovered.recovered_entries, 2);
    assert_eq!(recovered.recovered_rows, 6);
    assert_eq!(recovered.next_checkpoint.last_entry_seq, 3);
    assert_eq!(recovered.next_checkpoint.cumulative_rows, 9);
}

#[tokio::test]
async fn foreign_and_out_of_range_checkpoints_rejected_without_overwrite() {
    let tmp = TempScratchDir::new("w4-foreign").unwrap();
    let wal_a = tmp.path().join("wal-a");
    let wal_b = tmp.path().join("wal-b");
    let ckpt_path = tmp.path().join("a.ckpt");

    let batch = make_req_c_batch();
    let schema = batch.schema();

    let mut wa = LanceWalWriter::open(&wal_a, "stream-a", schema.clone(), LanceWalConfig::default())
        .await
        .unwrap();
    let ra = wa.put_batch(batch).await.unwrap();
    wa.close().await.unwrap();

    let mut wb = LanceWalWriter::open(&wal_b, "stream-a", schema, LanceWalConfig::default())
        .await
        .unwrap();
    let rb = wb.put_batch(make_req_c_batch()).await.unwrap();
    wb.close().await.unwrap();
    assert_ne!(ra.shard_id, rb.shard_id);

    let reader_a = LanceWalReader::open(&wal_a).await.unwrap();
    let rep_a = reader_a.replay_from(None).await.unwrap();
    rep_a.next_checkpoint.save_atomic(&ckpt_path).unwrap();
    let saved_a = fs::read(&ckpt_path).unwrap();
    let ckpt_a = LanceCheckpoint::load(&ckpt_path).unwrap().unwrap();

    // Foreign shard_id rejected without touching disk.
    let reader_b = LanceWalReader::open(&wal_b).await.unwrap();
    let err_foreign_shard = reader_b.replay_from(Some(&ckpt_a)).await.unwrap_err();
    assert!(
        matches!(err_foreign_shard, LanceWalError::ForeignCheckpoint { .. }),
        "expected ForeignCheckpoint for mismatched shard_id, got {err_foreign_shard:?}"
    );
    assert_eq!(fs::read(&ckpt_path).unwrap(), saved_a);

    // Foreign source_id rejected.
    let mut wrong_source = ckpt_a.clone();
    wrong_source.source_id = "other-stream".to_owned();
    assert!(matches!(
        reader_a.replay_from(Some(&wrong_source)).await.unwrap_err(),
        LanceWalError::ForeignCheckpoint { .. }
    ));

    // Out-of-range entry_seq rejected.
    let mut beyond_tip = ckpt_a.clone();
    beyond_tip.last_entry_seq = 99;
    assert!(matches!(
        reader_a.replay_from(Some(&beyond_tip)).await.unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // Impossible row offset in entry 0 rejected.
    let impossible_zero_row = LanceCheckpoint {
        source_id: "stream-a".to_owned(),
        shard_id: ra.shard_id,
        last_entry_seq: 0,
        last_row_in_entry: 1,
        cumulative_rows: 0,
    };
    assert!(matches!(
        reader_a
            .replay_from(Some(&impossible_zero_row))
            .await
            .unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // Impossible cumulative_rows in entry 0 rejected.
    let impossible_zero_cum = LanceCheckpoint {
        source_id: "stream-a".to_owned(),
        shard_id: ra.shard_id,
        last_entry_seq: 0,
        last_row_in_entry: 0,
        cumulative_rows: 1,
    };
    assert!(matches!(
        reader_a
            .replay_from(Some(&impossible_zero_cum))
            .await
            .unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // Impossible row offset exceeding rows in entry 1 rejected.
    let mut bad_row = ckpt_a.clone();
    bad_row.last_row_in_entry = 4;
    assert!(matches!(
        reader_a.replay_from(Some(&bad_row)).await.unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // Valid mid-entry checkpoint resumes with exact remaining rows (2 of 3).
    let mid_ckpt = LanceCheckpoint {
        source_id: "stream-a".to_owned(),
        shard_id: ra.shard_id,
        last_entry_seq: 1,
        last_row_in_entry: 1,
        cumulative_rows: 1,
    };
    let mid_rep = reader_a.replay_from(Some(&mid_ckpt)).await.unwrap();
    assert_eq!(mid_rep.recovered_entries, 1);
    assert_eq!(mid_rep.recovered_rows, 2);
    assert_eq!(mid_rep.next_checkpoint.last_entry_seq, 1);
    assert_eq!(mid_rep.next_checkpoint.last_row_in_entry, 3);
    assert_eq!(mid_rep.next_checkpoint.cumulative_rows, 3);
}

#[tokio::test]
async fn write_failure_taints_writer_without_false_receipt_and_reopen_preserves_cumulative_rows() {
    let tmp = TempScratchDir::new("g1-taint").unwrap();

    // Config validation check: max_memtable_size >= max_unflushed_memtable_bytes must fail on open.
    let bad_cfg = LanceWalConfig {
        enable_memtable: true,
        max_memtable_size: 16 * 1024 * 1024,
        max_unflushed_memtable_bytes: 16 * 1024 * 1024,
        ..LanceWalConfig::default()
    };
    let schema = make_req_c_batch().schema();
    assert!(matches!(
        LanceWalWriter::open(&tmp.path().join("bad-cfg"), "g1-bad", schema.clone(), bad_cfg)
            .await
            .err(),
        Some(LanceWalError::InvalidConfig(_))
    ));

    // --- Sub-case A: Lost-reply error AFTER physical WAL publish ---
    let wal_after = tmp.path().join("wal-after-publish");
    let mut w1 =
        LanceWalWriter::open(&wal_after, "g1-after", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    let r1 = w1.put_batch(make_req_c_batch()).await.unwrap();
    assert_eq!(r1.epoch, 1);
    assert_eq!(r1.entry_seq, 1);
    assert_eq!(r1.rows_in_entry, 3);
    assert_eq!(r1.cumulative_rows, 3);

    // Inject lost-reply failure AFTER publish: entry lands physically, but NO receipt is issued
    // and the writer becomes permanently tainted.
    let err_fault = w1
        .put_batch_with_fault(make_req_c_batch(), WriteFault::AfterPublish)
        .await
        .unwrap_err();
    assert!(matches!(err_fault, LanceWalError::WriteFailed { .. }));
    assert!(w1.is_tainted());
    assert_eq!(w1.cumulative_rows(), 3);

    // Allow background flush ticks to run; subsequent puts MUST fail with Tainted.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(matches!(
        w1.put_batch(make_req_c_batch()).await.unwrap_err(),
        LanceWalError::Tainted
    ));
    assert!(matches!(
        w1.put_detached_batch(&make_req_c_batch()).await.unwrap_err(),
        LanceWalError::Tainted
    ));
    // Closing a tainted writer aborts instead of flushing duplicates and reports Tainted.
    assert!(matches!(w1.close().await.unwrap_err(), LanceWalError::Tainted));

    // Independent reader observes EXACTLY ONE physical copy of entry 1 and entry 2 (6 rows, 0 dup).
    let reader_after = LanceWalReader::open(&wal_after).await.unwrap();
    let rep_e1 = reader_after.replay_from(None).await.unwrap();
    assert_eq!(rep_e1.recovered_entries, 2);
    assert_eq!(rep_e1.recovered_rows, 6);
    assert_eq!(rep_e1.next_checkpoint.cumulative_rows, 6);
    let ckpt_after_e1 = rep_e1.next_checkpoint;

    // Reopen fresh Epoch 2 writer: cumulative_rows recovers strictly from disk (6, NOT 0!).
    let mut w2 =
        LanceWalWriter::open(&wal_after, "g1-after", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    assert_eq!(w2.epoch(), 2);
    assert_eq!(w2.cumulative_rows(), 6);
    assert!(!w2.is_tainted());

    let r3 = w2.put_batch(make_req_c_batch()).await.unwrap();
    assert_eq!(r3.epoch, 2);
    assert_eq!(r3.rows_in_entry, 3);
    assert_eq!(r3.cumulative_rows, 9);
    w2.close().await.unwrap();

    // Resumed replay from Epoch 1 checkpoint yields ONLY the 3 Epoch 2 rows (0 dup, 0 skip).
    let rep_e2 = reader_after
        .replay_from(Some(&ckpt_after_e1))
        .await
        .unwrap();
    assert_eq!(rep_e2.recovered_entries, 1);
    assert_eq!(rep_e2.recovered_rows, 3);
    assert_eq!(rep_e2.epochs_seen, vec![2]);
    assert!(rep_e2.fence_sentinels_seen >= 1);
    assert_eq!(rep_e2.next_checkpoint.cumulative_rows, 9);

    // --- Sub-case B: Write failure BEFORE publish ---
    let wal_before = tmp.path().join("wal-before-publish");
    let mut wb1 =
        LanceWalWriter::open(&wal_before, "g1-before", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    let _ = wb1.put_batch(make_req_c_batch()).await.unwrap();
    assert!(matches!(
        wb1.put_batch_with_fault(make_req_c_batch(), WriteFault::BeforePublish)
            .await
            .unwrap_err(),
        LanceWalError::WriteFailed { .. }
    ));
    assert!(wb1.is_tainted());
    assert!(matches!(
        wb1.put_batch(make_req_c_batch()).await.unwrap_err(),
        LanceWalError::Tainted
    ));
    wb1.abort().await.unwrap();

    let mut wb2 =
        LanceWalWriter::open(&wal_before, "g1-before", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    assert_eq!(wb2.epoch(), 2);
    assert_eq!(wb2.cumulative_rows(), 3);
    let rb2 = wb2.put_batch(make_req_c_batch()).await.unwrap();
    assert_eq!(rb2.cumulative_rows, 6);
    wb2.close().await.unwrap();

    // --- Sub-case C: Real Lance ShardWriter::put error (schema mismatch) taints writer ---
    let wal_real_err = tmp.path().join("wal-real-err");
    let mut wr = LanceWalWriter::open(
        &wal_real_err,
        "g1-real-err",
        schema.clone(),
        LanceWalConfig::default(),
    )
    .await
    .unwrap();
    let _ = wr.put_batch(make_req_c_batch()).await.unwrap();

    let wrong_schema = Arc::new(Schema::new(vec![Field::new(
        "totally_wrong_col",
        DataType::Int32,
        false,
    )]));
    let bad_batch =
        RecordBatch::try_new(wrong_schema, vec![Arc::new(Int32Array::from(vec![1, 2]))]).unwrap();
    let real_err = wr.put_batch(bad_batch).await.unwrap_err();
    assert!(
        matches!(real_err, LanceWalError::WriteFailed { .. }),
        "expected WriteFailed from real ShardWriter::put schema mismatch, got {real_err:?}"
    );
    assert!(wr.is_tainted());
    assert!(matches!(
        wr.put_batch(make_req_c_batch()).await.unwrap_err(),
        LanceWalError::Tainted
    ));
    wr.abort().await.unwrap();
}

fn id_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
}

fn make_id_batch(ids: &[i32]) -> RecordBatch {
    RecordBatch::try_new(
        id_schema(),
        vec![Arc::new(Int32Array::from(ids.to_vec()))],
    )
    .unwrap()
}

fn extract_ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut out = Vec::new();
    for batch in batches {
        let col = batch
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array");
        for i in 0..col.len() {
            out.push(col.value(i));
        }
    }
    out
}

#[test]
fn concurrent_first_open_elects_single_shard_identity() {
    let tmp = TempScratchDir::new("w8-concurrent-open").unwrap();
    let wal_dir = tmp.path().join("absent-two-init");
    assert!(!wal_dir.exists());

    let start_barrier = Arc::new(Barrier::new(2));
    let hold_barrier = Arc::new(Barrier::new(2));
    let schema = id_schema();

    let mut handles = Vec::new();
    for _ in 0..2 {
        let dir = wal_dir.clone();
        let sb = Arc::clone(&start_barrier);
        let hb = Arc::clone(&hold_barrier);
        let sch = Arc::clone(&schema);
        handles.push(thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            sb.wait();
            let opened = rt.block_on(LanceWalWriter::open(
                &dir,
                "two-init",
                sch,
                LanceWalConfig::default(),
            ));
            // Keep the winning writer alive (holding DirWriterLock) until the
            // competing thread has observed its open result.
            hb.wait();
            match opened {
                Ok(mut writer) => {
                    let shard_id = writer.shard_id();
                    let r1 = rt
                        .block_on(writer.put_batch(make_id_batch(&[1, 2])))
                        .unwrap();
                    assert_eq!(r1.shard_id, shard_id);
                    assert_eq!(r1.epoch, 1);
                    assert_eq!(r1.entry_seq, 1);
                    assert_eq!(r1.rows_in_entry, 2);
                    assert_eq!(r1.cumulative_rows, 2);
                    rt.block_on(writer.close()).unwrap();
                    Ok(shard_id)
                }
                Err(err) => Err(err),
            }
        }));
    }

    let mut winners = Vec::new();
    let mut losers = Vec::new();
    for handle in handles {
        match handle.join().expect("thread panicked") {
            Ok(shard_id) => winners.push(shard_id),
            Err(err) => losers.push(err),
        }
    }

    assert_eq!(winners.len(), 1, "expected exactly 1 winning open");
    assert_eq!(losers.len(), 1, "expected exactly 1 rejected open");
    assert!(
        matches!(losers[0], LanceWalError::WriterAlreadyActive { .. }),
        "expected WriterAlreadyActive for loser, got {:?}",
        losers[0]
    );
    let winning_shard_id = winners[0];

    let meta = load_shard_meta(&wal_dir).unwrap();
    assert_eq!(meta.source_id, "two-init");
    assert_eq!(meta.shard_id, winning_shard_id);

    // Serialized handover: after winner closes, loser reopens and inherits the
    // exact same shard UUID and cumulative row count.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut w2 =
            LanceWalWriter::open(&wal_dir, "two-init", schema, LanceWalConfig::default())
                .await
                .unwrap();
        assert_eq!(w2.shard_id(), winning_shard_id);
        assert_eq!(w2.epoch(), 2);
        assert_eq!(w2.cumulative_rows(), 2);

        let r2 = w2.put_batch(make_id_batch(&[3, 4])).await.unwrap();
        assert_eq!(r2.shard_id, winning_shard_id);
        assert_eq!(r2.epoch, 2);
        assert_eq!(r2.rows_in_entry, 2);
        assert_eq!(r2.cumulative_rows, 4);
        w2.close().await.unwrap();

        let reader = LanceWalReader::open(&wal_dir).await.unwrap();
        assert_eq!(reader.shard_id(), winning_shard_id);
        let replay = reader.replay_from(None).await.unwrap();
        assert_eq!(replay.shard_id, winning_shard_id);
        assert_eq!(replay.recovered_entries, 2);
        assert_eq!(replay.recovered_rows, 4);
        assert_eq!(replay.next_checkpoint.cumulative_rows, 4);
        assert_eq!(extract_ids(&replay.batches), vec![1, 2, 3, 4]);
    });
}

#[tokio::test]
async fn cancelled_put_future_taints_writer_and_reopen_reconciles_receipts() {
    let tmp = TempScratchDir::new("w6-cancel").unwrap();
    let schema = id_schema();

    let buffered_cfg = || LanceWalConfig {
        max_wal_buffer_size: 64 * 1024 * 1024,
        max_wal_flush_interval: Duration::from_millis(150),
        enable_memtable: false,
        ..LanceWalConfig::default()
    };

    // --- Case A: Exact W6 schedule (cancel AFTER enqueue during buffered flush) ---
    let wal_a = tmp.path().join("wal-after-enqueue");
    let mut w1 = LanceWalWriter::open(&wal_a, "w6-after", schema.clone(), buffered_cfg())
        .await
        .unwrap();

    let timed_out = tokio::time::timeout(
        Duration::from_millis(20),
        w1.put_batch(make_id_batch(&[1, 2])),
    )
    .await;
    assert!(timed_out.is_err(), "expected 20ms timeout before 150ms flush");
    assert!(
        w1.is_tainted(),
        "dropping in-flight put future must taint writer"
    );

    // Allow Lance's background flush task to publish entry 1.
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Attempting batch #2 on the tainted writer MUST fail with Tainted (never
    // issuing a false undercounted receipt!).
    assert!(matches!(
        w1.put_batch(make_id_batch(&[3, 4])).await.unwrap_err(),
        LanceWalError::Tainted
    ));
    assert!(matches!(
        w1.put_detached_batch(&make_id_batch(&[3, 4]))
            .await
            .unwrap_err(),
        LanceWalError::Tainted
    ));

    // Closing the tainted writer aborts without flushing duplicates and
    // releases the directory writer lock.
    assert!(matches!(w1.close().await.unwrap_err(), LanceWalError::Tainted));

    // Fresh reopen reconciles the background-published 2 rows on disk.
    let mut w2 = LanceWalWriter::open(
        &wal_a,
        "w6-after",
        schema.clone(),
        LanceWalConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(w2.epoch(), 2);
    assert_eq!(w2.cumulative_rows(), 2);
    assert!(!w2.is_tainted());

    let r2 = w2.put_batch(make_id_batch(&[3, 4])).await.unwrap();
    assert_eq!(r2.rows_in_entry, 2);
    assert_eq!(r2.cumulative_rows, 4);
    w2.close().await.unwrap();

    let reader_a = LanceWalReader::open(&wal_a).await.unwrap();
    let rep_a = reader_a.replay_from(None).await.unwrap();
    assert_eq!(rep_a.recovered_rows, 4);
    assert_eq!(rep_a.next_checkpoint.cumulative_rows, r2.cumulative_rows);
    assert_eq!(extract_ids(&rep_a.batches), vec![1, 2, 3, 4]);

    // --- Case B: Cancel BEFORE polling (unpolled drop) AND polled-once drop ---
    let wal_b = tmp.path().join("wal-before-poll");
    let mut wb1 = LanceWalWriter::open(&wal_b, "w6-before", schema.clone(), buffered_cfg())
        .await
        .unwrap();

    // Creating a put future and dropping it without ever polling never enters
    // `put_batches`, so the writer remains untainted and usable.
    {
        let unpolled = wb1.put_batch(make_id_batch(&[99, 100]));
        drop(unpolled);
    }
    assert!(!wb1.is_tainted());
    assert_eq!(wb1.cumulative_rows(), 0);

    let rb1 = wb1.put_batch(make_id_batch(&[1, 2])).await.unwrap();
    assert_eq!(rb1.cumulative_rows, 2);

    // Polling once enters `put_batches`, marks tainted before awaiting Lance,
    // and dropping before completion leaves the writer cleanly tainted.
    {
        let mut fut = pin!(wb1.put_batch(make_id_batch(&[3, 4])));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert!(wb1.is_tainted());
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(
        wb1.put_batch(make_id_batch(&[5, 6])).await.unwrap_err(),
        LanceWalError::Tainted
    ));
    assert!(matches!(
        wb1.close().await.unwrap_err(),
        LanceWalError::Tainted
    ));

    let mut wb2 =
        LanceWalWriter::open(&wal_b, "w6-before", schema, LanceWalConfig::default())
            .await
            .unwrap();
    let reconciled = wb2.cumulative_rows();
    assert!(
        reconciled == 2 || reconciled == 4,
        "reconciled rows should be 2 or 4, got {reconciled}"
    );
    let rb_next = wb2.put_batch(make_id_batch(&[5, 6])).await.unwrap();
    assert_eq!(rb_next.cumulative_rows, reconciled + 2);
    wb2.close().await.unwrap();

    let reader_b = LanceWalReader::open(&wal_b).await.unwrap();
    let rep_b = reader_b.replay_from(None).await.unwrap();
    assert_eq!(rep_b.recovered_rows as u64, rb_next.cumulative_rows);
    assert_eq!(
        rep_b.next_checkpoint.cumulative_rows,
        rb_next.cumulative_rows
    );
}

#[tokio::test]
async fn tampered_checkpoint_cumulative_rows_rejected_including_mid_entry_and_fence() {
    let tmp = TempScratchDir::new("w7-tampered-ckpt").unwrap();
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("accepted.ckpt");
    let schema = id_schema();

    // Epoch 1: entry 1 ([1, 2]), entry 2 ([3, 4]).
    let mut w1 =
        LanceWalWriter::open(&wal_dir, "w7-src", schema.clone(), LanceWalConfig::default())
            .await
            .unwrap();
    let r1 = w1.put_batch(make_id_batch(&[1, 2])).await.unwrap();
    let r2 = w1.put_batch(make_id_batch(&[3, 4])).await.unwrap();
    assert_eq!([r1.entry_seq, r2.entry_seq], [1, 2]);
    assert_eq!(r2.cumulative_rows, 4);
    w1.close().await.unwrap();

    // Epoch 2: writes 0-row fence sentinel at entry 3, then entry 4 ([5, 6]).
    let mut w2 = LanceWalWriter::open(&wal_dir, "w7-src", schema, LanceWalConfig::default())
        .await
        .unwrap();
    assert_eq!(w2.epoch(), 2);
    assert_eq!(w2.cumulative_rows(), 4);
    let r4 = w2.put_batch(make_id_batch(&[5, 6])).await.unwrap();
    assert_eq!(r4.entry_seq, 4);
    assert_eq!(r4.cumulative_rows, 6);
    w2.close().await.unwrap();

    let reader = LanceWalReader::open(&wal_dir).await.unwrap();
    let full = reader.replay_from(None).await.unwrap();
    assert_eq!(full.recovered_rows, 6);
    assert_eq!(full.fence_sentinels_seen, 1);
    assert_eq!(extract_ids(&full.batches), vec![1, 2, 3, 4, 5, 6]);

    // 1. Verbatim W7: valid 2-row checkpoint with cumulative_rows tampered 2 -> 200.
    let valid_ckpt1 = LanceCheckpoint {
        source_id: "w7-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 1,
        last_row_in_entry: 2,
        cumulative_rows: 2,
    };
    valid_ckpt1.save_atomic(&ckpt_path).unwrap();
    let saved_bytes = fs::read(&ckpt_path).unwrap();

    let ok_from_1 = reader.replay_from(Some(&valid_ckpt1)).await.unwrap();
    assert_eq!(ok_from_1.recovered_rows, 4);
    assert_eq!(ok_from_1.next_checkpoint.cumulative_rows, 6);
    assert_eq!(extract_ids(&ok_from_1.batches), vec![3, 4, 5, 6]);

    let mut tampered_200 = valid_ckpt1.clone();
    tampered_200.cumulative_rows = 200;
    let err_200 = reader.replay_from(Some(&tampered_200)).await.unwrap_err();
    assert!(
        matches!(err_200, LanceWalError::InvalidCheckpoint { .. }),
        "expected InvalidCheckpoint for tampered cumulative_rows=200, got {err_200:?}"
    );
    assert_eq!(fs::read(&ckpt_path).unwrap(), saved_bytes);

    // 2. Mid-entry cut: valid (entry 1, row 1, cum 1) accepted; tampered cum=2 rejected.
    let mid_valid = LanceCheckpoint {
        source_id: "w7-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 1,
        last_row_in_entry: 1,
        cumulative_rows: 1,
    };
    let mid_rep = reader.replay_from(Some(&mid_valid)).await.unwrap();
    assert_eq!(mid_rep.recovered_rows, 5);
    assert_eq!(mid_rep.next_checkpoint.cumulative_rows, 6);
    assert_eq!(extract_ids(&mid_rep.batches), vec![2, 3, 4, 5, 6]);

    let mut mid_tampered = mid_valid.clone();
    mid_tampered.cumulative_rows = 2;
    assert!(matches!(
        reader.replay_from(Some(&mid_tampered)).await.unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // Mid-entry cut on entry 2 (entry 1 has 2 rows + 1 row in entry 2 => cum 3).
    let mid2_valid = LanceCheckpoint {
        source_id: "w7-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 2,
        last_row_in_entry: 1,
        cumulative_rows: 3,
    };
    let mid2_rep = reader.replay_from(Some(&mid2_valid)).await.unwrap();
    assert_eq!(mid2_rep.recovered_rows, 3);
    assert_eq!(mid2_rep.next_checkpoint.cumulative_rows, 6);
    assert_eq!(extract_ids(&mid2_rep.batches), vec![4, 5, 6]);

    let mut mid2_tampered = mid2_valid;
    mid2_tampered.cumulative_rows = 4;
    assert!(matches!(
        reader.replay_from(Some(&mid2_tampered)).await.unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // 3. Zero-row epoch fence sentinel at entry 3.
    let fence_valid = LanceCheckpoint {
        source_id: "w7-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 3,
        last_row_in_entry: 0,
        cumulative_rows: 4,
    };
    let fence_rep = reader.replay_from(Some(&fence_valid)).await.unwrap();
    assert_eq!(fence_rep.recovered_entries, 1);
    assert_eq!(fence_rep.recovered_rows, 2);
    assert_eq!(fence_rep.fence_sentinels_seen, 0);
    assert_eq!(fence_rep.next_checkpoint.cumulative_rows, 6);
    assert_eq!(extract_ids(&fence_rep.batches), vec![5, 6]);

    // Non-zero last_row_in_entry on a 0-row fence sentinel MUST be rejected.
    let fence_bad_row = LanceCheckpoint {
        source_id: "w7-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 3,
        last_row_in_entry: 1,
        cumulative_rows: 4,
    };
    assert!(matches!(
        reader.replay_from(Some(&fence_bad_row)).await.unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));

    // Tampered cumulative_rows on a 0-row fence sentinel MUST be rejected.
    let fence_bad_cum = LanceCheckpoint {
        source_id: "w7-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 3,
        last_row_in_entry: 0,
        cumulative_rows: 5,
    };
    assert!(matches!(
        reader.replay_from(Some(&fence_bad_cum)).await.unwrap_err(),
        LanceWalError::InvalidCheckpoint { .. }
    ));
}

#[tokio::test]
async fn replay_covering_detects_hidden_acknowledged_suffix_and_recovers_after_restore() {
    let tmp = TempScratchDir::new("g2-covering").unwrap();
    let wal_dir = tmp.path().join("wal");
    let ckpt_path = tmp.path().join("accepted.ckpt");
    let schema = id_schema();

    let mut writer = LanceWalWriter::open(&wal_dir, "g2-src", schema, LanceWalConfig::default())
        .await
        .unwrap();
    let r1 = writer.put_batch(make_id_batch(&[1, 2])).await.unwrap();
    let r2 = writer.put_batch(make_id_batch(&[3, 4])).await.unwrap();
    assert_eq!((r1.entry_seq, r1.cumulative_rows), (1, 2));
    assert_eq!((r2.entry_seq, r2.cumulative_rows), (2, 4));
    writer.close().await.unwrap();

    // Save accepted checkpoint at entry 1.
    let ckpt1 = LanceCheckpoint {
        source_id: "g2-src".to_owned(),
        shard_id: r1.shard_id,
        last_entry_seq: 1,
        last_row_in_entry: 2,
        cumulative_rows: 2,
    };
    ckpt1.save_atomic(&ckpt_path).unwrap();
    let ckpt_bytes_before = fs::read(&ckpt_path).unwrap();

    // Hide entry 2's `.arrow` file, leaving a valid-looking 1-entry log with
    // zero interior sequence holes.
    let entry2_path =
        find_entry_file(&wal_dir, &lance_wal_entry_filename(r2.entry_seq)).expect("entry 2 file");
    let backup2 = tmp.path().join("backup_entry2.arrow");
    fs::rename(&entry2_path, &backup2).unwrap();

    let reader = LanceWalReader::open(&wal_dir).await.unwrap();

    // Plain replay_from sees a hole-free 1-entry log at tip, but
    // replay_covering against acknowledged receipt r2 MUST fail closed!
    let err_short = reader
        .replay_covering(Some(&ckpt1), &r2)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err_short,
            LanceWalError::MissingAcknowledgedSuffix {
                expected_entry_seq: 2,
                expected_cumulative_rows: 4,
                highest_visible_seq: 1,
                visible_cumulative_rows: 2,
            }
        ),
        "expected MissingAcknowledgedSuffix, got {err_short:?}"
    );

    let err_short_fresh = reader.replay_covering(None, &r2).await.unwrap_err();
    assert!(matches!(
        err_short_fresh,
        LanceWalError::MissingAcknowledgedSuffix {
            expected_entry_seq: 2,
            expected_cumulative_rows: 4,
            highest_visible_seq: 1,
            visible_cumulative_rows: 2,
        }
    ));
    assert_eq!(fs::read(&ckpt_path).unwrap(), ckpt_bytes_before);

    // Restore entry 2 -> retry succeeds with exact suffix [3, 4] and cum=4.
    fs::rename(&backup2, &entry2_path).unwrap();
    let recovered = reader.replay_covering(Some(&ckpt1), &r2).await.unwrap();
    assert_eq!(recovered.recovered_entries, 1);
    assert_eq!(recovered.recovered_rows, 2);
    assert_eq!(recovered.next_checkpoint.last_entry_seq, 2);
    assert_eq!(recovered.next_checkpoint.last_row_in_entry, 2);
    assert_eq!(recovered.next_checkpoint.cumulative_rows, 4);
    assert_eq!(extract_ids(&recovered.batches), vec![3, 4]);

    // Foreign receipt rejected.
    let mut foreign_receipt = r2.clone();
    foreign_receipt.source_id = "other-src".to_owned();
    assert!(matches!(
        reader
            .replay_covering(Some(&ckpt1), &foreign_receipt)
            .await
            .unwrap_err(),
        LanceWalError::ForeignCheckpoint { .. }
    ));

    // Contradictory receipt (wrong rows_in_entry at existing entry 2) rejected.
    let mut bad_receipt = r2.clone();
    bad_receipt.rows_in_entry = 99;
    assert!(matches!(
        reader
            .replay_covering(Some(&ckpt1), &bad_receipt)
            .await
            .unwrap_err(),
        LanceWalError::InvalidReceipt { .. }
    ));
}

async fn run_implicit_drop_after_cancelled_put(
    wal_dir: &Path,
    source_id: &str,
    current_thread: bool,
) {
    let schema = id_schema();
    let buffered_cfg = LanceWalConfig {
        max_wal_buffer_size: 64 * 1024 * 1024,
        max_wal_flush_interval: Duration::from_millis(150),
        enable_memtable: false,
        ..LanceWalConfig::default()
    };

    // 1. Open Epoch 1 with large buffer and 150ms flush interval.
    let mut w1 = LanceWalWriter::open(wal_dir, source_id, schema.clone(), buffered_cfg)
        .await
        .unwrap();
    assert_eq!(w1.epoch(), 1);

    // 2. Submit 2-row batch #1 under a 20ms timeout -> Elapsed (taints writer).
    let timed_out = tokio::time::timeout(
        Duration::from_millis(20),
        w1.put_batch(make_id_batch(&[1, 2])),
    )
    .await;
    assert!(timed_out.is_err(), "expected 20ms timeout before 150ms flush");
    assert!(w1.is_tainted());

    // 3. Implicitly drop `w1` WITHOUT calling `.close().await` or `.abort().await`.
    drop(w1);

    // 4. Reopen Epoch 2.
    //    - On multi-thread Tokio, Drop synchronously aborted Epoch 1 and released
    //      DirWriterLock before returning, so reopen must succeed immediately.
    //    - On current-thread Tokio, Drop spawned an abort task holding
    //      DirWriterLock, so immediate reopen without yielding sees
    //      `WriterAlreadyActive` until the spawned abort finishes.
    let mut w2 = if current_thread {
        let immediate =
            LanceWalWriter::open(wal_dir, source_id, schema.clone(), LanceWalConfig::default())
                .await;
        assert!(
            matches!(immediate, Err(LanceWalError::WriterAlreadyActive { .. })),
            "current-thread Drop must hold DirWriterLock until spawned abort finishes"
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            tokio::time::sleep(Duration::from_millis(5)).await;
            match LanceWalWriter::open(
                wal_dir,
                source_id,
                schema.clone(),
                LanceWalConfig::default(),
            )
            .await
            {
                Ok(writer) => break writer,
                Err(LanceWalError::WriterAlreadyActive { .. }) if Instant::now() < deadline => {
                    continue;
                }
                Err(err) => panic!("failed to reopen Epoch 2 after implicit Drop: {err:?}"),
            }
        }
    } else {
        LanceWalWriter::open(wal_dir, source_id, schema.clone(), LanceWalConfig::default())
            .await
            .expect("multi-thread Drop must stop Epoch 1 and release lock synchronously")
    };
    assert_eq!(w2.epoch(), 2);
    let initial_e2_rows = w2.cumulative_rows();

    // 5. Wait 250ms (past the old 150ms periodic flush interval) so any leaked
    //    Epoch 1 background flusher WOULD have fired and appended after Epoch 2 opened.
    tokio::time::sleep(Duration::from_millis(250)).await;

    // 6. Write a 2-row batch in Epoch 2, close, and replay from disk.
    let r2 = w2.put_batch(make_id_batch(&[3, 4])).await.unwrap();
    assert_eq!(r2.epoch, 2);
    assert_eq!(r2.rows_in_entry, 2);
    assert_eq!(r2.cumulative_rows, initial_e2_rows + 2);
    w2.close().await.unwrap();

    let reader = LanceWalReader::open(wal_dir).await.unwrap();
    let replay = reader.replay_from(None).await.unwrap();
    assert_eq!(
        r2.cumulative_rows, replay.recovered_rows as u64,
        "receipt cumulative_rows ({}) diverged from replay recovered_rows ({}) — leaked Epoch 1 flush!",
        r2.cumulative_rows, replay.recovered_rows
    );
    assert_eq!(replay.next_checkpoint.cumulative_rows, r2.cumulative_rows);
}

#[test]
fn implicit_drop_after_cancelled_put_never_allows_late_epoch1_append() {
    let tmp = TempScratchDir::new("implicit-drop-lock").unwrap();

    // Case A: Multi-thread Tokio runtime (both inside block_on and on a worker task).
    let mt_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    mt_rt.block_on(async {
        let wal_mt_main = tmp.path().join("wal-mt-main");
        run_implicit_drop_after_cancelled_put(&wal_mt_main, "drop-mt-main", false).await;

        let wal_mt_spawn = tmp.path().join("wal-mt-spawn");
        tokio::spawn(async move {
            run_implicit_drop_after_cancelled_put(&wal_mt_spawn, "drop-mt-spawn", false).await;
        })
        .await
        .unwrap();
    });

    // Case B: Current-thread Tokio runtime.
    let ct_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    ct_rt.block_on(async {
        let wal_ct = tmp.path().join("wal-ct");
        run_implicit_drop_after_cancelled_put(&wal_ct, "drop-ct", true).await;
    });
}

fn list_meta_temp_files(dir: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| name.starts_with(".lance_wal_meta.tmp."))
        .collect()
}

#[test]
fn metadata_creation_is_atomic_and_never_leaves_empty_meta_file() {
    const CHILD_ENV: &str = "TRACE_LANCE_META_SIGKILL_CHILD_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ENV) {
        let root = std::path::PathBuf::from(root);
        let mut stdout = std::io::stdout().lock();
        let _ = writeln!(stdout, "READY");
        let _ = stdout.flush();
        for i in 0..2000u32 {
            let dir = root.join(format!("d-{i:04}"));
            let _ = load_or_create_shard_meta(&dir, "meta-sigkill", "");
        }
        return;
    }

    let tmp = TempScratchDir::new("atomic-meta").unwrap();

    // 1. Fresh creation leaves zero `.lance_wal_meta.tmp.*` files and writes a complete meta file.
    let dir_a = tmp.path().join("fresh");
    let first = load_or_create_shard_meta(&dir_a, "meta-src", "sub_ns").unwrap();
    assert!(
        list_meta_temp_files(&dir_a).is_empty(),
        "leftover temp files after create: {:?}",
        list_meta_temp_files(&dir_a)
    );
    let meta_path = dir_a.join(SHARD_META_FILENAME);
    let original_bytes = fs::read(&meta_path).unwrap();
    assert!(!original_bytes.is_empty());

    // 2. Subsequent calls hit hard_link `AlreadyExists`, preserve original UUID/bytes,
    //    and leave zero `.lance_wal_meta.tmp.*` files (both matching and mismatched inputs).
    let second = load_or_create_shard_meta(&dir_a, "meta-src", "sub_ns").unwrap();
    assert_eq!(second, first);
    assert_eq!(fs::read(&meta_path).unwrap(), original_bytes);
    assert!(list_meta_temp_files(&dir_a).is_empty());

    assert!(matches!(
        load_or_create_shard_meta(&dir_a, "wrong-src", "sub_ns").unwrap_err(),
        LanceWalError::InvalidMeta(_)
    ));
    assert!(matches!(
        load_or_create_shard_meta(&dir_a, "meta-src", "wrong_ns").unwrap_err(),
        LanceWalError::InvalidMeta(_)
    ));
    assert_eq!(fs::read(&meta_path).unwrap(), original_bytes);
    assert!(list_meta_temp_files(&dir_a).is_empty());

    // 3. Synchronized concurrent `load_or_create_shard_meta` race elects one UUID and
    //    leaves zero leftover temp files.
    let dir_race = tmp.path().join("race");
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let d = dir_race.clone();
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            load_or_create_shard_meta(&d, "meta-race", "").unwrap()
        }));
    }
    let elected: Vec<_> = handles
        .into_iter()
        .map(|h| h.join().expect("race thread panicked"))
        .collect();
    for m in &elected[1..] {
        assert_eq!(m.shard_id, elected[0].shard_id);
    }
    assert!(list_meta_temp_files(&dir_race).is_empty());

    // 4. Abandoned pre-link temp files (0-byte and partial) NEVER block `LanceWalWriter::open`.
    let dir_abandoned = tmp.path().join("abandoned-tmp");
    fs::create_dir_all(&dir_abandoned).unwrap();
    fs::write(
        dir_abandoned.join(".lance_wal_meta.tmp.99999.00000000000000000000000000000001"),
        b"",
    )
    .unwrap();
    fs::write(
        dir_abandoned.join(".lance_wal_meta.tmp.99999.00000000000000000000000000000002"),
        b"source_id=partial\n",
    )
    .unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut writer = LanceWalWriter::open(
            &dir_abandoned,
            "after-abandoned-tmp",
            id_schema(),
            LanceWalConfig::default(),
        )
        .await
        .unwrap();
        let r1 = writer.put_batch(make_id_batch(&[10, 20])).await.unwrap();
        assert_eq!(r1.cumulative_rows, 2);
        writer.close().await.unwrap();

        let reader = LanceWalReader::open(&dir_abandoned).await.unwrap();
        let replay = reader.replay_from(None).await.unwrap();
        assert_eq!(replay.recovered_rows, 2);
        assert_eq!(extract_ids(&replay.batches), vec![10, 20]);
    });

    // 5. Real OS `SIGKILL` stress loop during rapid metadata creation:
    //    no `lance_wal_meta.txt` is ever 0-byte or partial, and every directory
    //    (including the killed frontier) opens cleanly afterwards.
    let exe = std::env::current_exe().expect("current test executable");
    let mut total_dirs_checked = 0usize;
    let mut last_frontier_dir = None;
    for iter in 0..8u64 {
        let iter_root = tmp.path().join(format!("sigkill-iter-{iter}"));
        fs::create_dir_all(&iter_root).unwrap();

        let mut child = Command::new(&exe)
            .args([
                "--exact",
                "metadata_creation_is_atomic_and_never_leaves_empty_meta_file",
                "--nocapture",
            ])
            .env(CHILD_ENV, &iter_root)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn meta SIGKILL child");

        let stdout = child.stdout.take().expect("child stdout");
        let mut reader = BufReader::new(stdout);
        let mut ready = false;
        let mut line = String::new();
        while reader.read_line(&mut line).expect("read child stdout") > 0 {
            if line.trim() == "READY" {
                ready = true;
                break;
            }
            line.clear();
        }
        assert!(ready, "child exited without printing READY");

        thread::sleep(Duration::from_micros(400 + iter * 250));
        let _ = child.kill();
        let _ = child.wait();

        let mut dirs: Vec<_> = fs::read_dir(&iter_root)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        if let Some(frontier) = dirs.last() {
            last_frontier_dir = Some(frontier.clone());
        }

        for d in dirs {
            total_dirs_checked += 1;
            let mp = d.join(SHARD_META_FILENAME);
            if mp.exists() {
                let len = fs::metadata(&mp).unwrap().len();
                assert!(
                    len > 0,
                    "SIGKILL left a 0-byte {}!",
                    mp.display()
                );
                let parsed = load_shard_meta(&d).expect("existing meta after SIGKILL must be valid");
                assert_eq!(parsed.source_id, "meta-sigkill");
            }
            // Every directory—published or interrupted pre-link—must resolve cleanly.
            let resolved = load_or_create_shard_meta(&d, "meta-sigkill", "").unwrap();
            assert_eq!(resolved.source_id, "meta-sigkill");
        }
    }
    assert!(
        total_dirs_checked > 0,
        "expected SIGKILL child to touch at least one directory"
    );

    if let Some(frontier) = last_frontier_dir {
        rt.block_on(async {
            let mut w = LanceWalWriter::open(
                &frontier,
                "meta-sigkill",
                id_schema(),
                LanceWalConfig::default(),
            )
            .await
            .unwrap();
            let r = w.put_batch(make_id_batch(&[7, 8])).await.unwrap();
            assert_eq!(r.cumulative_rows, 2);
            w.close().await.unwrap();
        });
    }
}
