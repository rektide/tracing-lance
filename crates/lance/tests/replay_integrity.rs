#![forbid(unsafe_code)]

//! Replay integrity and fail-closed writer qualification suite (W1–W4 + G1):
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

mod common;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use common::{
    TempScratchDir, emit_epoch2_req_c_workload, ex5_expected_observations, find_entry_file,
    lance_wal_entry_filename, req_c_expected_observations, standard_known_keys,
    verify_symbolic_completeness,
};
use std::{fs, sync::Arc, time::Duration};
use trace_arrow::ArrowProcessor;
use trace_capture::{DeliveryPolicy, RingweaveSubscriber, TracingSite};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{EventSlot, NoClock};
use trace_lance::{
    DurabilityLevel, LanceCheckpoint, LanceWalConfig, LanceWalError, LanceWalReader,
    LanceWalWriter, WriteFault, try_decode_batches,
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
