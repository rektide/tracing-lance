#![forbid(unsafe_code)]
#![cfg(feature = "compio")]

use arrow_array::{
    Array, DictionaryArray, StringArray, UInt8Array, UInt64Array, types::UInt16Type,
};
use compio::buf::BufResult;
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::Duration,
};
use trace_arrow::{ExtraValueTag, KnownKey, decode_extra_row};
use trace_capture::{DeliveryPolicy, EmitSink, RingweaveSubscriber, TracingSite};
use trace_event::{EventSlot, Kind, NoClock};
use trace_lease::{Config, Cursor, Refusal};
use trace_topology::{
    CompioArrowWalProcessor, CompioFlushError, CompioWalWriter, LocalEmitError, LocalWalQueue,
    PollBudget, ZonalEmitSink, ZonalTracingLayer, ZonalTracingSubscriber, create_compio_runtime,
    enter_compio_local_sink, is_compio_local_sink_bound, new_compio_core, read_compio_arrow_wal,
    reset_thread_state, run_compio_drain_loop, run_compio_drain_loop_with_writer, verify_wal_file,
    yield_now,
};
use tracing_subscriber::prelude::*;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// RAII test directory under `<repo_root>/.test-agent/trace-topology/<unique>/`
/// (never `/tmp`). Cleans up automatically on drop.
struct TempTestDir {
    path: PathBuf,
}

impl TempTestDir {
    fn new(label: &str) -> Self {
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(".test-agent/trace-topology")
            .join(format!("{label}-{pid}-{seq}"));
        std::fs::create_dir_all(&path).expect("create test-agent scratch dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[test]
fn compio_local_bypass_and_remote_mailbox_roundtrip_decoded_arrow_batches() {
    reset_thread_state();
    let temp = TempTestDir::new("arrow-wal-roundtrip");
    let wal_path = temp.path().join("compio_arrow.rwal");

    let (rt, driver_type) = create_compio_runtime().expect("create compio runtime");
    let wal_path_run = wal_path.clone();

    let local_iters = 30u64;
    let remote_threads_count = 2u64;
    let remote_iters_per_thread = 20u64;
    // Per iteration:
    // outer span `compio_rpc`: Open, Enter, Exit, Close (4)
    // inner span `db_fetch`:   Open, Enter, Exit, Close (4)
    // leaf `info!` event:      Event (1)
    // Total = 9 rows / iteration.
    let expected_local_rows = local_iters * 9;
    let expected_remote_rows = remote_threads_count * remote_iters_per_thread * 9;
    let expected_total_rows = expected_local_rows + expected_remote_rows;

    let (stats, batches_emitted) = rt.block_on(async move {
        let bundle = new_compio_core::<EventSlot<TracingSite>>(
            4096,
            128 * 1024,
            Config::growable(4, 32, 256, 32 * 1024),
        );
        let wal_queue = Rc::new(RefCell::new(LocalWalQueue::new(4, 32 * 1024, 4096)));

        let proc = CompioArrowWalProcessor::new(
            &[
                KnownKey::u64("req_id"),
                KnownKey::dict_str("route"),
                KnownKey::u64("bytes"),
            ],
            128,
            wal_queue.clone(),
            false,
        );

        let local_for_drain = bundle.local_endpoint.local_bypass().clone();
        let remote_mb = bundle.remote_mailbox.clone();
        let ctrl = bundle.control.clone();
        let reader = bundle.reader;
        let drain_path = wal_path_run.clone();

        let drain_task = compio::runtime::spawn(async move {
            run_compio_drain_loop(
                driver_type,
                local_for_drain,
                reader,
                proc,
                wal_queue,
                &drain_path,
                PollBudget {
                    max_events_per_tick: 256,
                    remote_poll_interval: Duration::from_micros(200),
                    wal_frame_target_bytes: 4096,
                },
                ctrl,
            )
            .await
        });

        // 2 remote OS threads emitting unmodified `tracing` spans + events with
        // scalars, promoted strings, AND `extra` fields into the cross-core mailbox.
        let remote_handles: Vec<_> = (0..remote_threads_count)
            .map(|tid| {
                let mb = remote_mb.clone();
                thread::spawn(move || {
                    reset_thread_state();
                    let sub = RingweaveSubscriber::new(mb, NoClock, DeliveryPolicy::Authoritative)
                        .with_render_debug(true);
                    let drops = sub.drops().clone();
                    tracing::subscriber::with_default(sub, || {
                        for i in 0..remote_iters_per_thread {
                            let req_id = 10_000 + tid * 1_000 + i;
                            let outer = tracing::info_span!(
                                "compio_rpc",
                                req_id = req_id,
                                route = "remote_ingest",
                                origin = "remote"
                            );
                            let _og = outer.enter();
                            let inner = tracing::info_span!(
                                "db_fetch",
                                shard = tid,
                                table = "remote_items"
                            );
                            let _ig = inner.enter();
                            tracing::info!(
                                bytes = 256u64 + i,
                                codec = "arrow_ipc",
                                delta = -7i64,
                                "rpc_handled"
                            );
                        }
                    });
                    reset_thread_state();
                    assert_eq!(drops.total_dropped(), 0);
                })
            })
            .collect();

        // Same-core emitters using unmodified `tracing` macros through the
        // 0-atomic `!Send` `LocalBypass` binding.
        let _sink_guard = enter_compio_local_sink(bundle.local_endpoint.clone());
        assert!(is_compio_local_sink_bound());
        let sub = ZonalTracingSubscriber::local_only(NoClock, true);
        let drops = sub.drop_stats();
        let missing = sub.missing_local_binding_counter();
        let dispatch = tracing::Dispatch::new(sub);

        for i in 0..local_iters {
            tracing::dispatcher::with_default(&dispatch, || {
                let outer = tracing::info_span!(
                    "compio_rpc",
                    req_id = i,
                    route = "local_ingest",
                    origin = "local"
                );
                let _og = outer.enter();
                let inner = tracing::info_span!("db_fetch", shard = 99u64, table = "local_items");
                let _ig = inner.enter();
                tracing::info!(
                    bytes = 128u64 + i,
                    codec = "arrow_ipc",
                    delta = -3i64,
                    "rpc_handled"
                );
            });
            if i % 5 == 4 {
                yield_now().await;
            }
        }
        assert_eq!(drops.total_dropped(), 0);
        assert_eq!(missing.load(Ordering::Relaxed), 0);

        for h in remote_handles {
            h.join().expect("remote emitter thread panicked");
        }

        let flushed_rows = bundle.control.flush().await.expect("flush ok");
        assert_eq!(flushed_rows, expected_total_rows);
        bundle.control.request_stop();

        let (finished_proc, stats) = drain_task.await.expect("join drain").expect("drain ok");
        assert_eq!(finished_proc.rows_encoded(), expected_total_rows);
        (stats, finished_proc.batches_emitted())
    });

    reset_thread_state();

    assert_eq!(stats.local_rows + stats.remote_rows, expected_total_rows);
    assert_eq!(stats.local_rows, expected_local_rows);
    assert_eq!(stats.remote_rows, expected_remote_rows);
    assert!(stats.wal_frames_written > 0);
    assert!(stats.wal_bytes_written > 0);

    let (wal_frames, wal_rows) = verify_wal_file(&wal_path).expect("verify checksummed WAL");
    assert_eq!(wal_frames, batches_emitted);
    assert_eq!(wal_rows, expected_total_rows);

    // Read back REAL decoded Arrow IPC RecordBatches from disk!
    let decoded_batches =
        read_compio_arrow_wal(&wal_path).expect("decode real Arrow IPC batches from compio WAL");
    assert_eq!(decoded_batches.len() as u64, batches_emitted);

    let mut total_decoded_rows = 0u64;
    let mut rpc_opens: HashMap<u64, (u64, String, String)> = HashMap::new();
    let mut db_opens: HashMap<u64, (u64, String)> = HashMap::new();
    let mut leaf_events: Vec<(u64, u64, String, i64)> = Vec::new();
    let mut seen_routes: HashSet<String> = HashSet::new();

    for batch in &decoded_batches {
        total_decoded_rows += batch.num_rows() as u64;

        let stamps = batch
            .column_by_name("stamp")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let related = batch
            .column_by_name("related")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let kinds = batch
            .column_by_name("kind")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        let callsites = batch
            .column_by_name("callsite")
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .unwrap();
        let callsite_vals = callsites
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let req_ids = batch
            .column_by_name("req_id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let routes = batch
            .column_by_name("route")
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .unwrap();
        let route_vals = routes
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let bytes_col = batch
            .column_by_name("bytes")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let extra_col = batch.column_by_name("extra").unwrap();

        for row in 0..batch.num_rows() {
            let stamp = stamps.value(row);
            let rel = related.value(row);
            let kind = kinds.value(row);
            let callsite = callsite_vals.value(usize::from(callsites.keys().value(row)));
            let extras = decode_extra_row(extra_col, row);

            if kind == Kind::Open as u8 && callsite.ends_with("::compio_rpc") {
                assert_eq!(rel, 0, "root span compio_rpc must have related=0");
                let req_id = req_ids.value(row);
                let route = route_vals
                    .value(usize::from(routes.keys().value(row)))
                    .to_owned();
                seen_routes.insert(route.clone());
                let origin = extras
                    .iter()
                    .find(|(k, _, _)| *k == "origin")
                    .map(|(_, v, tag)| {
                        assert_eq!(*tag, ExtraValueTag::Utf8);
                        (*v).to_owned()
                    })
                    .expect("compio_rpc must carry extra.origin");
                rpc_opens.insert(stamp, (req_id, route, origin));
            } else if kind == Kind::Open as u8 && callsite.ends_with("::db_fetch") {
                let table = extras
                    .iter()
                    .find(|(k, _, _)| *k == "table")
                    .map(|(_, v, tag)| {
                        assert_eq!(*tag, ExtraValueTag::Utf8);
                        (*v).to_owned()
                    })
                    .expect("db_fetch must carry extra.table");
                db_opens.insert(stamp, (rel, table));
            } else if kind == Kind::Event as u8 {
                let bytes_val = bytes_col.value(row);
                let codec = extras
                    .iter()
                    .find(|(k, _, _)| *k == "codec")
                    .map(|(_, v, tag)| {
                        assert_eq!(*tag, ExtraValueTag::Utf8);
                        (*v).to_owned()
                    })
                    .expect("leaf event must carry extra.codec");
                let delta = extras
                    .iter()
                    .find(|(k, _, _)| *k == "delta")
                    .map(|(_, v, tag)| {
                        assert_eq!(*tag, ExtraValueTag::I64);
                        v.parse::<i64>().expect("parse extra.delta as i64")
                    })
                    .expect("leaf event must carry typed I64 extra.delta");
                leaf_events.push((rel, bytes_val, codec, delta));
            }
        }
    }

    let expected_iters = local_iters + remote_threads_count * remote_iters_per_thread;
    assert_eq!(total_decoded_rows, expected_total_rows);
    assert_eq!(rpc_opens.len() as u64, expected_iters);
    assert_eq!(db_opens.len() as u64, expected_iters);
    assert_eq!(leaf_events.len() as u64, expected_iters);
    assert!(seen_routes.contains("local_ingest"));
    assert!(seen_routes.contains("remote_ingest"));

    // Verify exact nested parent-child links & extra values across both local & remote rows.
    let mut local_leaf_count = 0u64;
    let mut remote_leaf_count = 0u64;
    for (db_stamp, (rpc_stamp, table)) in &db_opens {
        let (_req_id, route, origin) = rpc_opens
            .get(rpc_stamp)
            .expect("db_fetch.related must reference a decoded compio_rpc Open stamp");
        if origin == "local" {
            assert_eq!(route, "local_ingest");
            assert_eq!(table, "local_items");
        } else {
            assert_eq!(origin, "remote");
            assert_eq!(route, "remote_ingest");
            assert_eq!(table, "remote_items");
        }
        assert!(*db_stamp != *rpc_stamp);
    }
    for (parent_db_stamp, bytes_val, codec, delta) in &leaf_events {
        assert_eq!(codec, "arrow_ipc");
        let (rpc_stamp, _table) = db_opens
            .get(parent_db_stamp)
            .expect("leaf Event.related must reference a decoded db_fetch Open stamp");
        let (_req_id, _route, origin) = rpc_opens.get(rpc_stamp).unwrap();
        if origin == "local" {
            assert_eq!(*delta, -3);
            assert!(*bytes_val >= 128);
            local_leaf_count += 1;
        } else {
            assert_eq!(*delta, -7);
            assert!(*bytes_val >= 256);
            remote_leaf_count += 1;
        }
    }
    assert_eq!(local_leaf_count, local_iters);
    assert_eq!(
        remote_leaf_count,
        remote_threads_count * remote_iters_per_thread
    );

    // Verify FNV-1a64 checksum catches payload tampering.
    let mut corrupted = std::fs::read(&wal_path).unwrap();
    let last_idx = corrupted.len() - 1;
    corrupted[last_idx] ^= 0xFF;
    let bad_path = temp.path().join("corrupted.rwal");
    std::fs::write(&bad_path, corrupted).unwrap();
    let err = read_compio_arrow_wal(&bad_path)
        .expect_err("corrupted WAL frame must fail checksum validation");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn local_only_sink_without_binding_reports_explicit_error_and_counts_drop() {
    reset_thread_state();
    assert!(!is_compio_local_sink_bound());

    // 1. Direct try_emit_local returns Err(LocalEmitError::MissingBinding) and accounts drops.
    let sink = ZonalEmitSink::local_only();
    let slot = EventSlot {
        site: TracingSite(trace_capture::follows_from_metadata()),
        timestamp: 0,
        stamp: 1,
        related: 0,
        v0: 0,
        v1: 0,
        spill_bytes: 0,
        spill_fields: 0,
        kind: Kind::Event,
        idx0: 0,
        tag0: trace_event::ScalarTag::Empty,
        idx1: 0,
        tag1: trace_event::ScalarTag::Empty,
        count: 0,
        _pad: [0; 7],
    };
    assert_eq!(
        sink.try_emit_local(slot, &[]),
        Err(LocalEmitError::MissingBinding)
    );
    assert_eq!(sink.missing_local_binding_drops(), 1);
    assert_eq!(sink.drops().closed.load(Ordering::Relaxed), 1);
    assert_eq!(sink.drops().total_dropped(), 1);

    // 2. ZonalTracingSubscriber::local_only without binding accounts every attempted slot.
    let sub = ZonalTracingSubscriber::local_only(NoClock, true);
    let sub_missing = sub.missing_local_binding_counter();
    let sub_drops = sub.drop_stats();
    tracing::subscriber::with_default(sub, || {
        let s = tracing::info_span!("unbound_span", k = 1u64);
        let _g = s.enter();
        tracing::info!(msg = "should_be_counted_as_dropped");
    });
    // Open + Enter + Event + Exit + Close = 5 slots.
    assert_eq!(sub_missing.load(Ordering::Relaxed), 5);
    assert_eq!(sub_drops.closed.load(Ordering::Relaxed), 5);
    assert_eq!(sub_drops.total_dropped(), 5);

    // 3. ZonalTracingLayer::local_only without binding accounts every attempted slot.
    let layer = ZonalTracingLayer::local_only(NoClock, true);
    let layer_missing = layer.missing_local_binding_counter();
    let layer_drops = layer.drop_stats();
    let subscriber = tracing_subscriber::registry().with(layer);
    tracing::subscriber::with_default(subscriber, || {
        let s = tracing::info_span!("unbound_layer_span", k = 2u64);
        let _g = s.enter();
        tracing::info!(msg = "layer_drop");
    });
    assert_eq!(layer_missing.load(Ordering::Relaxed), 5);
    assert_eq!(layer_drops.closed.load(Ordering::Relaxed), 5);
    assert_eq!(layer_drops.total_dropped(), 5);

    // 4. Binding a thread-local CompioLocalSinkGuard makes try_emit_local succeed,
    //    and dropping the guard restores explicit LocalEmitError::MissingBinding errors.
    let bundle = new_compio_core::<EventSlot<TracingSite>>(64, 4096, Config::fixed(2, 16, 256));
    {
        let _guard = enter_compio_local_sink(bundle.local_endpoint.clone());
        assert!(is_compio_local_sink_bound());
        assert_eq!(sink.try_emit_local(slot, &[]), Ok(()));
        assert_eq!(sink.missing_local_binding_drops(), 1);
        assert_eq!(bundle.local_endpoint.local_bypass().pending_len(), 1);
    }
    assert!(!is_compio_local_sink_bound());
    assert_eq!(
        sink.try_emit_local(slot, &[]),
        Err(LocalEmitError::MissingBinding)
    );
    assert_eq!(sink.missing_local_binding_drops(), 2);
    assert_eq!(sink.drops().total_dropped(), 2);
    reset_thread_state();
}

fn make_test_slot(stamp: u64) -> EventSlot<TracingSite> {
    EventSlot {
        site: TracingSite(trace_capture::follows_from_metadata()),
        timestamp: 0,
        stamp,
        related: 0,
        v0: 0,
        v1: 0,
        spill_bytes: 0,
        spill_fields: 0,
        kind: Kind::Event,
        idx0: 0,
        tag0: trace_event::ScalarTag::Empty,
        idx1: 0,
        tag1: trace_event::ScalarTag::Empty,
        count: 0,
        _pad: [0; 7],
    }
}

#[test]
fn try_emit_local_distinguishes_admitted_missing_full_and_closed_matching_ipc() {
    reset_thread_state();
    assert!(!is_compio_local_sink_bound());

    let temp = TempTestDir::new("z5-local-emit-dispositions");
    let wal_path = temp.path().join("z5_dispositions.rwal");
    let (rt, driver_type) = create_compio_runtime().expect("create compio runtime");
    let wal_path_run = wal_path.clone();

    let admitted_stamps: Vec<u64> = rt.block_on(async move {
        let sink = ZonalEmitSink::local_only();

        // 1. Unbound -> MissingBinding, refusal counted exactly once.
        assert_eq!(
            sink.try_emit_local(make_test_slot(100), &[]),
            Err(LocalEmitError::MissingBinding)
        );
        assert_eq!(sink.missing_local_binding_drops(), 1);
        assert_eq!(sink.drops().closed.load(Ordering::Relaxed), 1);
        assert_eq!(sink.drops().total_dropped(), 1);

        // 2. Bound with capacity-1 local ring + capacity-1 remote mailbox (drain loop not started yet).
        let bundle =
            new_compio_core::<EventSlot<TracingSite>>(1, 64, Config::fixed(1, 1, 64));
        let _sink_guard = enter_compio_local_sink(bundle.local_endpoint.clone());

        let mut admitted = Vec::new();

        // Oversized spill (> 64 bytes) -> SpillTooLarge, counted exactly once.
        let oversized = [0xABu8; 65];
        assert_eq!(
            sink.try_emit_local(make_test_slot(1000), &oversized),
            Err(LocalEmitError::SpillTooLarge)
        );
        assert_eq!(sink.drops().spill_too_large.load(Ordering::Relaxed), 1);
        assert_eq!(sink.drops().total_dropped(), 2);

        // 1st try_emit_local -> Ok(()) (fills the 1-slot local bypass ring).
        assert_eq!(sink.try_emit_local(make_test_slot(101), &[]), Ok(()));
        admitted.push(101);
        assert_eq!(sink.local_bypass_emits(), 1);
        assert_eq!(sink.remote_pool_emits(), 0);
        assert_eq!(sink.drops().total_dropped(), 2);

        // 2nd try_emit_local -> Ok(()) (local full -> fills the 1-slot remote mailbox).
        assert_eq!(sink.try_emit_local(make_test_slot(102), &[]), Ok(()));
        admitted.push(102);
        assert_eq!(sink.local_bypass_emits(), 1);
        assert_eq!(sink.remote_pool_emits(), 1);
        assert_eq!(sink.drops().total_dropped(), 2);

        // 3rd try_emit_local -> Err(LocalEmitError::Full) (NEVER Ok(())!), refusal counted once.
        assert_eq!(
            sink.try_emit_local(make_test_slot(103), &[]),
            Err(LocalEmitError::Full)
        );
        assert_eq!(sink.local_bypass_emits(), 1);
        assert_eq!(sink.remote_pool_emits(), 1);
        let full_drops = sink.drops().no_grant.load(Ordering::Relaxed)
            + sink.drops().busy.load(Ordering::Relaxed);
        assert_eq!(full_drops, 1);
        assert_eq!(sink.drops().total_dropped(), 3);

        // 3. Run drain loop, flush, and stop.
        let wal_queue = Rc::new(RefCell::new(LocalWalQueue::new(4, 16 * 1024, 4096)));
        let proc = CompioArrowWalProcessor::new(&[], 16, wal_queue.clone(), false);
        let local_for_drain = bundle.local_endpoint.local_bypass().clone();
        let ctrl = bundle.control.clone();
        let reader = bundle.reader;

        let drain_task = compio::runtime::spawn(async move {
            run_compio_drain_loop(
                driver_type,
                local_for_drain,
                reader,
                proc,
                wal_queue,
                &wal_path_run,
                PollBudget::default(),
                ctrl,
            )
            .await
        });

        let covered = bundle
            .control
            .request_flush()
            .await
            .expect("flush should cover the 2 admitted rows");
        assert_eq!(covered, 2);

        bundle.control.request_stop();
        let (finished_proc, stats) = drain_task.await.expect("join drain").expect("drain ok");
        assert_eq!(stats.local_rows, 1);
        assert_eq!(stats.remote_rows, 1);
        assert_eq!(finished_proc.rows_encoded(), 2);

        // 4. After stop -> 4th try_emit_local returns Err(LocalEmitError::Closed), counted once.
        assert_eq!(
            sink.try_emit_local(make_test_slot(104), &[]),
            Err(LocalEmitError::Closed)
        );
        assert_eq!(sink.drops().closed.load(Ordering::Relaxed), 2);
        assert_eq!(sink.drops().total_dropped(), 4);
        assert_eq!(bundle.local_endpoint.local_bypass().pending_len(), 0);

        admitted
    });

    reset_thread_state();

    // 5. Decode Arrow IPC WAL and assert exact 1-to-1 match with admitted Ok(()) rows.
    let decoded_batches =
        read_compio_arrow_wal(&wal_path).expect("decode Arrow IPC WAL after Z5 run");
    let mut decoded_stamps = Vec::new();
    for batch in &decoded_batches {
        let stamps = batch
            .column_by_name("stamp")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            decoded_stamps.push(stamps.value(row));
        }
    }
    decoded_stamps.sort_unstable();
    assert_eq!(decoded_stamps, admitted_stamps);
    assert_eq!(decoded_stamps.len(), 2);
}

struct FailingWalWriter {
    error_message: &'static str,
}

impl CompioWalWriter for FailingWalWriter {
    async fn write_frame_at(&mut self, buf: Vec<u8>, _offset: u64) -> BufResult<(), Vec<u8>> {
        BufResult(
            Err(io::Error::new(io::ErrorKind::BrokenPipe, self.error_message)),
            buf,
        )
    }

    async fn sync_data(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn close(self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn drain_loop_stop_and_io_failure_close_both_paths_and_resolve_flushes() {
    reset_thread_state();
    let temp = TempTestDir::new("z6-stop-and-io-failure");
    let wal_path_a = temp.path().join("z6_normal_stop.rwal");
    let dir_as_wal_path = temp.path().join("existing_dir_not_a_file");
    std::fs::create_dir_all(&dir_as_wal_path).expect("create dir for EISDIR test");

    let (rt, driver_type) = create_compio_runtime().expect("create compio runtime");
    let wal_path_a_run = wal_path_a.clone();
    let dir_as_wal_path_run = dir_as_wal_path.clone();

    rt.block_on(async move {
        // ---- Case A: Normal stop closes BOTH admission paths and resolves late flushes ----
        {
            let bundle =
                new_compio_core::<EventSlot<TracingSite>>(8, 4096, Config::fixed(2, 8, 4096));
            let wal_queue = Rc::new(RefCell::new(LocalWalQueue::new(4, 16 * 1024, 4096)));
            let proc = CompioArrowWalProcessor::new(&[], 16, wal_queue.clone(), false);
            let local_for_drain = bundle.local_endpoint.local_bypass().clone();
            let ctrl = bundle.control.clone();
            let reader = bundle.reader;

            let drain_task = compio::runtime::spawn(async move {
                run_compio_drain_loop(
                    driver_type,
                    local_for_drain,
                    reader,
                    proc,
                    wal_queue,
                    &wal_path_a_run,
                    PollBudget::default(),
                    ctrl,
                )
                .await
            });

            let sink = ZonalEmitSink::local_only();
            let _guard = enter_compio_local_sink(bundle.local_endpoint.clone());

            // Emit 1 local row and 1 remote row.
            assert_eq!(sink.try_emit_local(make_test_slot(201), &[]), Ok(()));
            let mut remote_cursor = Cursor::default();
            bundle
                .remote_mailbox
                .try_emit(&mut remote_cursor, make_test_slot(202), &[])
                .expect("remote row admitted before stop");

            let covered = bundle
                .control
                .request_flush()
                .await
                .expect("flush before stop succeeds");
            assert_eq!(covered, 2);

            // Emit one more row, register a pending flush, and immediately request stop:
            // the pending flush must resolve to the covered boundary (3), while any late
            // flush after exit resolves immediately with Err(CompioFlushError::Stopped).
            assert_eq!(sink.try_emit_local(make_test_slot(205), &[]), Ok(()));
            let pending_at_stop = bundle.control.request_flush();
            bundle.control.request_stop();
            let (_finished_proc, stats) =
                drain_task.await.expect("join drain").expect("drain stop ok");
            assert_eq!(stats.local_rows, 2);
            assert_eq!(stats.remote_rows, 1);
            assert_eq!(pending_at_stop.await, Ok(3));

            // Both admission paths MUST be closed after drain-loop exit.
            assert!(bundle.local_endpoint.local_bypass().is_closed());
            assert!(bundle.remote_mailbox.is_closed());
            assert_eq!(
                sink.try_emit_local(make_test_slot(203), &[]),
                Err(LocalEmitError::Closed)
            );
            assert_eq!(bundle.local_endpoint.local_bypass().pending_len(), 0);
            assert_eq!(
                bundle
                    .remote_mailbox
                    .try_emit(&mut remote_cursor, make_test_slot(204), &[]),
                Err(Refusal::Closed)
            );

            // Late flush MUST resolve immediately with Err(CompioFlushError::Stopped), never hang.
            assert_eq!(
                bundle.control.request_flush().await,
                Err(CompioFlushError::Stopped)
            );
        }

        // ---- Case B1: WAL write I/O failure mid-loop while a flush is pending ----
        {
            let bundle =
                new_compio_core::<EventSlot<TracingSite>>(8, 4096, Config::fixed(2, 8, 4096));
            let wal_queue = Rc::new(RefCell::new(LocalWalQueue::new(4, 16 * 1024, 4096)));
            let proc = CompioArrowWalProcessor::new(&[], 16, wal_queue.clone(), false);
            let local_for_drain = bundle.local_endpoint.local_bypass().clone();
            let ctrl = bundle.control.clone();
            let reader = bundle.reader;

            let drain_task = compio::runtime::spawn(async move {
                run_compio_drain_loop_with_writer(
                    driver_type,
                    local_for_drain,
                    reader,
                    proc,
                    wal_queue,
                    FailingWalWriter {
                        error_message: "injected wal write failure",
                    },
                    PollBudget::default(),
                    ctrl,
                )
                .await
            });

            // Let the drain loop start and reach its idle wait.
            yield_now().await;

            let sink = ZonalEmitSink::local_only();
            let _guard = enter_compio_local_sink(bundle.local_endpoint.clone());
            assert_eq!(sink.try_emit_local(make_test_slot(301), &[]), Ok(()));

            // Register a pending flush BEFORE the failing WAL write executes.
            let pending_flush = bundle.control.request_flush();

            let drain_err = drain_task
                .await
                .expect("join drain")
                .err()
                .expect("drain loop must return the WAL I/O error");
            assert_eq!(drain_err.kind(), io::ErrorKind::BrokenPipe);

            // Both admission paths MUST be closed immediately on I/O failure.
            assert!(bundle.local_endpoint.local_bypass().is_closed());
            assert!(bundle.remote_mailbox.is_closed());
            assert_eq!(
                sink.try_emit_local(make_test_slot(302), &[]),
                Err(LocalEmitError::Closed)
            );
            let mut remote_cursor = Cursor::default();
            assert_eq!(
                bundle
                    .remote_mailbox
                    .try_emit(&mut remote_cursor, make_test_slot(303), &[]),
                Err(Refusal::Closed)
            );

            // Both the in-flight pending flush AND a late flush resolve with Err(Io(_)).
            match pending_flush.await {
                Err(CompioFlushError::Io(msg)) => {
                    assert!(
                        msg.contains("injected wal write failure"),
                        "unexpected Io message: {msg}"
                    );
                }
                other => panic!("expected pending flush Err(Io), got {other:?}"),
            }
            match bundle.control.request_flush().await {
                Err(CompioFlushError::Io(msg)) => {
                    assert!(
                        msg.contains("injected wal write failure"),
                        "unexpected late Io message: {msg}"
                    );
                }
                other => panic!("expected late flush Err(Io), got {other:?}"),
            }
        }

        // ---- Case B2: Real OS File::create I/O failure through run_compio_drain_loop ----
        {
            let bundle =
                new_compio_core::<EventSlot<TracingSite>>(8, 4096, Config::fixed(2, 8, 4096));
            let wal_queue = Rc::new(RefCell::new(LocalWalQueue::new(4, 16 * 1024, 4096)));
            let proc = CompioArrowWalProcessor::new(&[], 16, wal_queue.clone(), false);
            let local_for_drain = bundle.local_endpoint.local_bypass().clone();
            let ctrl = bundle.control.clone();
            let reader = bundle.reader;

            let pending_flush = bundle.control.request_flush();
            let drain_res = run_compio_drain_loop(
                driver_type,
                local_for_drain,
                reader,
                proc,
                wal_queue,
                &dir_as_wal_path_run,
                PollBudget::default(),
                ctrl,
            )
            .await;
            assert!(drain_res.is_err(), "opening a directory as WAL must fail");

            let sink = ZonalEmitSink::local_only();
            let _guard = enter_compio_local_sink(bundle.local_endpoint.clone());
            assert_eq!(
                sink.try_emit_local(make_test_slot(401), &[]),
                Err(LocalEmitError::Closed)
            );
            let mut remote_cursor = Cursor::default();
            assert_eq!(
                bundle
                    .remote_mailbox
                    .try_emit(&mut remote_cursor, make_test_slot(402), &[]),
                Err(Refusal::Closed)
            );
            assert!(matches!(
                pending_flush.await,
                Err(CompioFlushError::Io(_))
            ));
            assert!(matches!(
                bundle.control.request_flush().await,
                Err(CompioFlushError::Io(_))
            ));
        }
    });

    reset_thread_state();

    // Case A WAL must contain exactly the 3 rows emitted before stop.
    let decoded_a = read_compio_arrow_wal(&wal_path_a).expect("decode Case A WAL");
    let rows_a: usize = decoded_a.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows_a, 3);
}
