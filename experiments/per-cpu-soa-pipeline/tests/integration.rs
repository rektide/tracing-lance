#![deny(unsafe_code)]

use arrow_array::{
    Array, ArrayRef, RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int64Type, UInt8Type, UInt16Type, UInt64Type},
};
use per_cpu_soa_pipeline::{
    BatchTapLease, CapacityMode, DeliveryPolicy, DropBytes, DropUnknowns, ExtraValueTag,
    LEVEL_ERROR, LEVEL_INFO, LEVEL_TRACE, RecvTileResult, Refusal, SoaColumnSpec, SoaDirectSink,
    SoaFlightRecorder, SoaFlightRecorderConfig, SoaTileArrowConverter, SoaTilePool,
    SoaTracingLayer, SoaTracingSubscriber, SoaWeaveSpan, TILE_ROWS, WidenNonNegativeI64, batch_tap,
    cpu_probe, decode_extra_row, emit_direct_mixed, headroom_batch_tap, headroom_owned_batch_tap,
    num_logical_cpus, probe_rseq, reset_thread_state, spawn_arrow_consumer,
    spawn_flight_recorder_consumer, with_local_soa_direct,
};
use std::{
    collections::HashSet,
    fmt,
    panic::{self, AssertUnwindSafe},
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use trace_clock_rdtsc::RdtscClock;
use trace_event::{ClockCalibration, Kind, NoClock};
use tracing::{Event, Subscriber, dispatcher};
use tracing_subscriber::{
    Layer, layer::Context, layer::SubscriberExt, registry::LookupSpan,
};

#[derive(Debug)]
struct CustomErr {
    #[allow(dead_code)]
    code: u32,
}

fn collect_all_rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

#[derive(Debug)]
struct DecodedRow {
    stamp: u64,
    related: u64,
    kind: u8,
    level: u8,
    callsite: String,
    status: Option<u64>,
    latency_us: Option<u64>,
    ok: Option<bool>,
    route: Option<String>,
    user: Option<String>,
    extra: Option<Vec<(String, String, ExtraValueTag)>>,
}

fn decode_batches(batches: &[RecordBatch]) -> Vec<DecodedRow> {
    let mut out = Vec::new();
    for b in batches {
        let stamps = b.column_by_name("stamp").unwrap().as_primitive::<UInt64Type>();
        let relateds = b.column_by_name("related").unwrap().as_primitive::<UInt64Type>();
        let kinds = b.column_by_name("kind").unwrap().as_primitive::<UInt8Type>();
        let levels = b.column_by_name("level").unwrap().as_primitive::<UInt8Type>();
        let callsite_dict = b
            .column_by_name("callsite")
            .unwrap()
            .as_dictionary::<UInt16Type>();
        let callsite_vals = callsite_dict.values().as_string::<i32>();

        let status = b.column_by_name("status").unwrap().as_primitive::<UInt64Type>();
        let latency = b
            .column_by_name("latency_us")
            .unwrap()
            .as_primitive::<UInt64Type>();
        let ok = b.column_by_name("ok").unwrap().as_boolean();
        let route = b.column_by_name("route").unwrap().as_string::<i32>();
        let user = b.column_by_name("user").unwrap().as_string::<i32>();
        let extra = b.column_by_name("extra").unwrap();

        for r in 0..b.num_rows() {
            let cs_key = callsite_dict.keys().value(r) as usize;
            let decoded_extra = (!extra.is_null(r)).then(|| {
                decode_extra_row(extra, r)
                    .into_iter()
                    .map(|(k, v, tag)| (k.to_owned(), v.to_owned(), tag))
                    .collect()
            });
            out.push(DecodedRow {
                stamp: stamps.value(r),
                related: relateds.value(r),
                kind: kinds.value(r),
                level: levels.value(r),
                callsite: callsite_vals.value(cs_key).to_owned(),
                status: (!status.is_null(r)).then(|| status.value(r)),
                latency_us: (!latency.is_null(r)).then(|| latency.value(r)),
                ok: (!ok.is_null(r)).then(|| ok.value(r)),
                route: (!route.is_null(r)).then(|| route.value(r).to_owned()),
                user: (!user.is_null(r)).then(|| user.value(r).to_owned()),
                extra: decoded_extra,
            });
        }
    }
    out
}

fn ex(k: &str, v: &str, tag: ExtraValueTag) -> (String, String, ExtraValueTag) {
    (k.to_owned(), v.to_owned(), tag)
}

fn emit_sample_tracing_workload() {
    let outer = tracing::info_span!(
        "http_request",
        route = "/api/v1/orders",
        status = tracing::field::Empty,
        region = "us-east"
    );
    let _outer_enter = outer.enter();

    let inner = tracing::info_span!("db_query", user = "alice", shard = 7_u64);
    let _inner_enter = inner.enter();

    let err = CustomErr { code: 42 };
    tracing::info!(
        status = 200_u64,
        latency_us = 137_u64,
        ok = true,
        route = "/api/v1/orders",
        user = "alice",
        region = "us-east",
        retries = 3_u64,
        msg = "hello",
        err = ?err,
    );

    outer.record("status", 201_u64);
}

fn verify_sample_workload_rows(rows: &[DecodedRow]) {
    // Expected lifecycle sequence:
    // 0: Open(http_request)
    // 1: Enter(http_request)
    // 2: Open(db_query)  -- related == row[0].stamp
    // 3: Enter(db_query) -- related == row[2].stamp
    // 4: Event(info!)    -- related == row[2].stamp
    // 5: Record(outer.record("status", 201)) -- related == row[0].stamp
    // 6: Exit(db_query)
    // 7: Close(db_query)
    // 8: Exit(http_request)
    // 9: Close(http_request)
    assert_eq!(rows.len(), 10, "expected 10 lifecycle/event rows, got {rows:#?}");

    let open_outer = &rows[0];
    assert_eq!(open_outer.kind, Kind::Open as u8);
    assert_eq!(open_outer.level, LEVEL_INFO);
    assert_eq!(open_outer.related, 0);
    assert_eq!(open_outer.route.as_deref(), Some("/api/v1/orders"));
    assert_eq!(open_outer.status, None, "Empty field must be null");
    assert_eq!(open_outer.latency_us, None);
    assert_eq!(open_outer.ok, None);
    assert_eq!(open_outer.user, None);
    assert_eq!(
        open_outer.extra.as_deref(),
        Some(&[ex("region", "us-east", ExtraValueTag::Utf8)][..])
    );
    assert!(open_outer.callsite.ends_with("::http_request"));

    let enter_outer = &rows[1];
    assert_eq!(enter_outer.kind, Kind::Enter as u8);
    assert_eq!(enter_outer.related, open_outer.stamp);
    assert_eq!(enter_outer.route, None);
    assert_eq!(enter_outer.extra, None);

    let open_inner = &rows[2];
    assert_eq!(open_inner.kind, Kind::Open as u8);
    assert_eq!(
        open_inner.related, open_outer.stamp,
        "nested span must link parent stamp"
    );
    assert_eq!(open_inner.user.as_deref(), Some("alice"));
    assert_eq!(open_inner.route, None);
    assert_eq!(
        open_inner.extra.as_deref(),
        Some(&[ex("shard", "7", ExtraValueTag::U64)][..])
    );

    let enter_inner = &rows[3];
    assert_eq!(enter_inner.kind, Kind::Enter as u8);
    assert_eq!(enter_inner.related, open_inner.stamp);

    let ev = &rows[4];
    assert_eq!(ev.kind, Kind::Event as u8);
    assert_eq!(ev.level, LEVEL_INFO);
    assert_eq!(
        ev.related, open_inner.stamp,
        "event inside nested span must link inner span stamp"
    );
    assert_eq!(ev.status, Some(200));
    assert_eq!(ev.latency_us, Some(137));
    assert_eq!(ev.ok, Some(true));
    assert_eq!(ev.route.as_deref(), Some("/api/v1/orders"));
    assert_eq!(ev.user.as_deref(), Some("alice"));
    let extra = ev
        .extra
        .as_deref()
        .expect("dynamic typed extra must be populated");
    assert_eq!(
        extra,
        &[
            ex("region", "us-east", ExtraValueTag::Utf8),
            ex("retries", "3", ExtraValueTag::U64),
            ex("msg", "hello", ExtraValueTag::Utf8),
            ex("err", "CustomErr { code: 42 }", ExtraValueTag::Utf8),
        ]
    );

    let rec = &rows[5];
    assert_eq!(rec.kind, Kind::Record as u8);
    assert_eq!(rec.related, open_outer.stamp);
    assert_eq!(rec.status, Some(201));
    assert_eq!(rec.latency_us, None);
    assert_eq!(rec.extra, None);

    assert_eq!(rows[6].kind, Kind::Exit as u8);
    assert_eq!(rows[6].related, open_inner.stamp);
    assert_eq!(rows[7].kind, Kind::Close as u8);
    assert_eq!(rows[7].related, open_inner.stamp);
    assert_eq!(rows[8].kind, Kind::Exit as u8);
    assert_eq!(rows[8].related, open_outer.stamp);
    assert_eq!(rows[9].kind, Kind::Close as u8);
    assert_eq!(rows[9].related, open_outer.stamp);
}

#[test]
fn tracing_subscriber_known_and_unknown_fields_end_to_end() {
    reset_thread_state();
    let probe = probe_rseq();
    assert!(probe.cpu_id < 4096);

    let clock = RdtscClock::new();
    let pool = SoaTilePool::for_host(32, 64, DeliveryPolicy::Authoritative);
    let collected = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let collected_bg = Arc::clone(&collected);

    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
        collected_bg.lock().unwrap().push(batch);
    });

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);
    dispatcher::with_default(&dispatch, emit_sample_tracing_workload);

    pool.flush_and_close();
    let stats = consumer.join().unwrap();
    assert_eq!(stats.total_rows, 10);

    let batches = collected.lock().unwrap();
    let mut rows = decode_batches(&batches);
    rows.sort_by_key(|r| r.stamp);
    verify_sample_workload_rows(&rows);
    drop(batches);
    collected.lock().unwrap().clear();
    assert_eq!(pool.in_flight_batches(), 0);
}

struct CountingLayer {
    spans: Arc<AtomicUsize>,
    events: Arc<AtomicUsize>,
}

impl<S> Layer<S> for CountingLayer
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        _attrs: &tracing::span::Attributes<'_>,
        _id: &tracing::span::Id,
        _ctx: Context<'_, S>,
    ) {
        self.spans.fetch_add(1, Ordering::Relaxed);
    }

    fn on_event(&self, _event: &Event<'_>, _ctx: Context<'_, S>) {
        self.events.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn tracing_layer_with_registry_composition() {
    reset_thread_state();
    let clock = RdtscClock::new();
    let pool = SoaTilePool::for_host(32, 64, DeliveryPolicy::Authoritative);
    let collected = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let collected_bg = Arc::clone(&collected);

    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
        collected_bg.lock().unwrap().push(batch);
    });

    let span_counter = Arc::new(AtomicUsize::new(0));
    let event_counter = Arc::new(AtomicUsize::new(0));
    let subscriber = tracing_subscriber::registry()
        .with(CountingLayer {
            spans: Arc::clone(&span_counter),
            events: Arc::clone(&event_counter),
        })
        .with(SoaTracingLayer::new(Arc::clone(&pool), clock, true));

    let dispatch = dispatcher::Dispatch::new(subscriber);
    dispatcher::with_default(&dispatch, emit_sample_tracing_workload);

    pool.flush_and_close();
    let stats = consumer.join().unwrap();

    assert_eq!(span_counter.load(Ordering::Relaxed), 2);
    assert_eq!(event_counter.load(Ordering::Relaxed), 1);
    assert_eq!(stats.total_rows, 10);

    let batches = collected.lock().unwrap();
    let mut rows = decode_batches(&batches);
    rows.sort_by_key(|r| r.stamp);
    verify_sample_workload_rows(&rows);
}

#[test]
fn per_cpu_256_parked_threads_zero_stranding() {
    const PARKED_THREADS: usize = 240;
    const ACTIVE_THREADS: usize = 16;
    const EVENTS_PER_ACTIVE: usize = 100_000;
    const EXPECTED_TOTAL: usize = PARKED_THREADS + ACTIVE_THREADS * EVENTS_PER_ACTIVE;

    let clock = RdtscClock::new();
    let cpus = num_logical_cpus();
    // Deliberately keep max_tiles bounded well below 256 (only P + 32 = 48 tiles!)
    // to prove 240 parked threads strand ZERO tiles!
    let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 32, DeliveryPolicy::Authoritative);

    let total_rows_seen = Arc::new(AtomicUsize::new(0));
    let total_rows_bg = Arc::clone(&total_rows_seen);
    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
        total_rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
        // Drop `batch` immediately so tile recycles back to pool!
    });

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
    let dispatch = dispatcher::Dispatch::new(subscriber);

    let parked_done = Arc::new(AtomicUsize::new(0));
    let release_gate = Arc::new((Mutex::new(false), Condvar::new()));

    // 1. Spawn 240 parked threads: each emits 1 tracing::info! and sleeps indefinitely.
    let mut parked_handles = Vec::with_capacity(PARKED_THREADS);
    for tid in 0..PARKED_THREADS {
        let d = dispatch.clone();
        let done = Arc::clone(&parked_done);
        let gate = Arc::clone(&release_gate);
        parked_handles.push(thread::spawn(move || {
            dispatcher::with_default(&d, || {
                tracing::info!(
                    status = 200_u64,
                    latency_us = tid as u64,
                    ok = true,
                    route = "/parked",
                    user = "sleeper"
                );
            });
            done.fetch_add(1, Ordering::Release);
            let (mu, cv) = &*gate;
            let mut released = mu.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
        }));
    }

    // Wait until all 240 parked threads have emitted and entered sleep.
    while parked_done.load(Ordering::Acquire) < PARKED_THREADS {
        thread::yield_now();
    }

    // 2. Spawn 16 active threads emitting 1.6M tracing::info! events while the 240 sleep.
    let start_barrier = Arc::new(Barrier::new(ACTIVE_THREADS));
    let mut active_handles = Vec::with_capacity(ACTIVE_THREADS);
    for tid in 0..ACTIVE_THREADS {
        let d = dispatch.clone();
        let b = Arc::clone(&start_barrier);
        active_handles.push(thread::spawn(move || {
            b.wait();
            dispatcher::with_default(&d, || {
                for i in 0..EVENTS_PER_ACTIVE {
                    tracing::info!(
                        status = 200_u64,
                        latency_us = ((tid * 1000 + (i & 1023)) as u64),
                        ok = true,
                        route = "/active/hot",
                        user = "worker"
                    );
                }
            });
        }));
    }

    for h in active_handles {
        h.join().unwrap();
    }

    // Active tile slots MUST be strictly <= P even with 240 parked threads still asleep!
    let active_slots = pool.active_slot_count();
    assert!(
        active_slots <= pool.num_cpu_slots(),
        "active_slots={active_slots} exceeded P={}",
        pool.num_cpu_slots()
    );
    assert!(
        pool.allocated_tiles() <= cpus + 32,
        "allocated_tiles={} exceeded bounded pool",
        pool.allocated_tiles()
    );

    // Flush & close WHILE all 240 parked threads remain asleep!
    pool.flush_and_close();
    let stats = consumer.join().unwrap();

    assert_eq!(pool.dropped_events(), 0, "must be 100% lossless");
    assert_eq!(
        stats.total_rows, EXPECTED_TOTAL,
        "must recover every single active + parked row while 240 threads remain parked"
    );
    assert_eq!(total_rows_seen.load(Ordering::Relaxed), EXPECTED_TOTAL);
    assert_eq!(pool.in_flight_batches(), 0);

    // Now wake and cleanly join the 240 parked threads.
    {
        let (mu, cv) = &*release_gate;
        *mu.lock().unwrap() = true;
        cv.notify_all();
    }
    for h in parked_handles {
        h.join().unwrap();
    }
}

#[test]
fn soa_flight_recorder_zero_copy_pre_error_recovery() {
    reset_thread_state();
    const HEALTHY_EVENTS: usize = 50_000;
    const PRE_W: usize = 8;
    const POST_W: usize = 1;

    let clock = RdtscClock::new();
    // Single CPU slot for strict deterministic ordering of the 50k trace + 1 error sequence.
    let pool = SoaTilePool::new(1, PRE_W + 16, PRE_W + 32, DeliveryPolicy::Authoritative);
    let cfg = SoaFlightRecorderConfig {
        pre_trigger_tiles: PRE_W,
        post_trigger_tiles: POST_W,
        error_level_threshold: LEVEL_ERROR,
        latency_threshold: None,
    };

    let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let batches_bg = Arc::clone(&batches);
    let mut recorder = SoaFlightRecorder::new(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        cfg,
        move |b| batches_bg.lock().unwrap().push(b),
    );

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);

    // Phase 1: Emit 50,000 healthy tracing::trace! events and pump recorder.
    dispatcher::with_default(&dispatch, || {
        for i in 0..HEALTHY_EVENTS {
            tracing::trace!(
                status = 200_u64,
                latency_us = (10 + (i % 40)) as u64,
                ok = true,
                route = "/health",
                seq = i as u64,
            );
            if (i + 1) % 1024 == 0 {
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
        }
    });
    while let Some(tile) = pool.try_recv_tile() {
        recorder.on_tile(tile);
    }

    assert_eq!(
        batches.lock().unwrap().len(),
        0,
        "50,000 healthy TRACE events must build 0 Arrow RecordBatches"
    );
    assert_eq!(
        pool.in_flight_batches(),
        0,
        "healthy path must allocate 0 Arc<TileGuard>s"
    );
    assert!(recorder.stats().tiles_recycled_healthy >= 30);

    // Phase 2: Emit 1 single tracing::error! + 200 post-error TRACE events.
    dispatcher::with_default(&dispatch, || {
        tracing::error!(
            status = 500_u64,
            latency_us = 9999_u64,
            ok = false,
            route = "/boom",
            reason = "db_timeout"
        );
        for i in 0..200u64 {
            tracing::trace!(
                status = 200_u64,
                latency_us = 15_u64,
                ok = true,
                route = "/after",
                seq = (HEALTHY_EVENTS as u64) + 1 + i,
            );
        }
    });
    pool.flush_all();
    while let Some(tile) = pool.try_recv_tile() {
        recorder.on_tile(tile);
    }

    let stats = recorder.finish();
    assert_eq!(stats.triggers_fired, 1);
    assert_eq!(stats.metrics.total_events, (HEALTHY_EVENTS + 1 + 200) as u64);
    assert_eq!(stats.metrics.error_events, 1);
    assert_eq!(stats.metrics.latency_samples, (HEALTHY_EVENTS + 1 + 200) as u64);

    // Inspect materialized zero-copy Arrow RecordBatches WHILE keeping them alive.
    let emitted = batches.lock().unwrap();
    let num_batches = emitted.len();
    assert!(
        num_batches > PRE_W,
        "expected > {PRE_W} batches (pre-window + error tile), got {num_batches}",
    );
    assert_eq!(
        pool.in_flight_batches(),
        num_batches,
        "every materialized zero-copy RecordBatch must pin its backing tile"
    );

    let rows = decode_batches(&emitted);
    assert!(
        rows.len() > PRE_W * 1024,
        "must recover full trailing pre-error window (> {} rows), got {}",
        PRE_W * 1024,
        rows.len()
    );

    let trace_count = rows.iter().filter(|r| r.level == LEVEL_TRACE).count();
    let error_rows: Vec<&DecodedRow> = rows.iter().filter(|r| r.level == LEVEL_ERROR).collect();
    assert!(trace_count >= PRE_W * 1024);
    assert_eq!(error_rows.len(), 1);
    assert_eq!(error_rows[0].status, Some(500));
    assert_eq!(error_rows[0].latency_us, Some(9999));
    assert_eq!(error_rows[0].ok, Some(false));
    assert_eq!(error_rows[0].route.as_deref(), Some("/boom"));
    assert_eq!(
        error_rows[0].extra.as_deref(),
        Some(&[ex("reason", "db_timeout", ExtraValueTag::Utf8)][..])
    );

    let recycled_before_drop = pool.recycled_tiles();
    drop(emitted);
    batches.lock().unwrap().clear();

    // Dropping the RecordBatches must immediately recycle every materialized tile!
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(
        pool.recycled_tiles(),
        recycled_before_drop + num_batches,
        "all materialized tiles must recycle strictly when RecordBatches drop"
    );
}

#[test]
fn soa_tile_arc_lifecycle_safety() {
    reset_thread_state();
    let clock = RdtscClock::new();
    let pool = SoaTilePool::new(1, 2, 4, DeliveryPolicy::Authoritative);
    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), clock.calibration());

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);
    dispatcher::with_default(&dispatch, || {
        tracing::info!(
            status = 200_u64,
            latency_us = 42_u64,
            ok = true,
            route = "/lifecycle/check",
            user = "bob",
            tag = "pinned"
        );
    });
    pool.flush_all();
    let tile = pool.try_recv_tile().expect("sealed tile present");
    let batch = converter.seal_to_record_batch(tile);

    assert_eq!(pool.in_flight_batches(), 1);
    assert_eq!(pool.recycled_tiles(), 0);

    // Clone a single zero-copy ArrayRef (the typed `extra` ListArray) and drop the full RecordBatch.
    let cloned_extra: ArrayRef = Arc::clone(batch.column_by_name("extra").unwrap());
    let cloned_route: ArrayRef = Arc::clone(batch.column_by_name("route").unwrap());
    drop(batch);

    // Tile MUST stay pinned while ANY cloned ArrayRef is alive!
    assert_eq!(
        pool.in_flight_batches(),
        1,
        "holding a cloned ArrayRef must keep TileGuard pinned"
    );
    assert_eq!(pool.recycled_tiles(), 0);
    assert_eq!(cloned_route.as_string::<i32>().value(0), "/lifecycle/check");
    assert_eq!(
        decode_extra_row(&cloned_extra, 0),
        vec![("tag", "pinned", ExtraValueTag::Utf8)]
    );

    drop(cloned_route);
    assert_eq!(
        pool.in_flight_batches(),
        1,
        "second cloned ArrayRef must still keep TileGuard pinned"
    );
    assert_eq!(pool.recycled_tiles(), 0);

    // Dropping the final cloned ArrayRef triggers TileGuard::drop -> instant recycle!
    drop(cloned_extra);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.recycled_tiles(), 1);
}

#[test]
fn soa_weave_span_and_flight_recorder_background_consumer() {
    let clock = RdtscClock::new();
    let pool = SoaTilePool::new(1, 16, 32, DeliveryPolicy::Authoritative);
    let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), clock));
    let span_site = sink.register_site("app::http", "req", LEVEL_INFO);
    let err_site = sink.register_site("app::http", "fail", LEVEL_ERROR);

    let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let batches_bg = Arc::clone(&batches);
    let consumer = spawn_flight_recorder_consumer(
        Arc::clone(&pool),
        clock.calibration(),
        SoaFlightRecorderConfig {
            pre_trigger_tiles: 2,
            post_trigger_tiles: 0,
            error_level_threshold: LEVEL_ERROR,
            latency_threshold: None,
        },
        move |b| batches_bg.lock().unwrap().push(b),
    );

    with_local_soa_direct(Arc::clone(&sink), || {
        let span = SoaWeaveSpan::open_http(span_site, LEVEL_INFO, "/direct", 200);
        emit_direct_mixed(
            err_site,
            LEVEL_ERROR,
            503,
            1234,
            false,
            "/direct",
            "carol",
            "eu-west",
            2,
            "overload",
        );
        let span_stamp = span.stamp();
        assert_ne!(span_stamp, 0);
        drop(span);
    });

    pool.flush_and_close();
    let stats = consumer.join().unwrap();
    assert_eq!(stats.triggers_fired, 1);
    assert_eq!(stats.rows_materialized, 3);

    let emitted = batches.lock().unwrap();
    assert_eq!(collect_all_rows(&emitted), 3);
    let rows = decode_batches(&emitted);
    assert_eq!(rows[0].kind, Kind::Open as u8);
    assert_eq!(rows[1].kind, Kind::Event as u8);
    assert_eq!(rows[1].related, rows[0].stamp);
    assert_eq!(rows[1].status, Some(503));
    assert_eq!(rows[1].ok, Some(false));
    assert_eq!(rows[1].user.as_deref(), Some("carol"));
    assert_eq!(
        rows[1].extra.as_deref(),
        Some(
            &[
                ex("region", "eu-west", ExtraValueTag::Utf8),
                ex("retries", "2", ExtraValueTag::U64),
                ex("msg", "overload", ExtraValueTag::Utf8),
            ][..]
        )
    );
    assert_eq!(rows[2].kind, Kind::Close as u8);
    assert_eq!(rows[2].related, rows[0].stamp);
}

#[test]
fn single_pinned_cpu_burst_4080_into_4096_slots_zero_drops() {
    const BURST_ROWS: usize = 4_080;
    const MAX_TILES: usize = 4;

    let clock = RdtscClock::new();
    let pool = SoaTilePool::new(4, MAX_TILES, MAX_TILES, DeliveryPolicy::Observability);

    // Lazy CPU-slot claiming: before any emit, all 4 tiles sit in `free_tiles`
    // and 0 tiles are stranded in idle CPU slots; `max_tiles` is NOT inflated.
    assert_eq!(pool.num_cpu_slots(), 4);
    assert_eq!(pool.capacity_mode(), CapacityMode::Capped(MAX_TILES));
    assert_eq!(pool.max_tiles(), Some(MAX_TILES));
    assert_eq!(pool.allocated_tiles(), MAX_TILES);
    assert_eq!(pool.free_tiles(), MAX_TILES);
    assert_eq!(pool.active_slot_count(), 0);

    let pool_tx = Arc::clone(&pool);
    let emitter = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        cpu_probe::pin_current_thread(&[0]).expect("pin emitter thread to CPU 0");

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool_tx), clock, false);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            for i in 0..BURST_ROWS {
                tracing::info!(
                    status = 200_u64,
                    latency_us = i as u64,
                    ok = true,
                    route = "/burst",
                );
            }
        });
    });
    emitter.join().expect("emitter thread panicked");

    // Reader has been stopped the entire time: all 4,080 rows fit in 4 tiles
    // (3 full published tiles = 3,072 rows + 1 active partial tile = 1,008 rows).
    assert_eq!(pool.dropped_events(), 0, "expected 0 drops for 4,080 rows into 4,096 slots");
    assert_eq!(pool.allocated_tiles(), MAX_TILES, "max_tiles must remain strictly 4");
    assert_eq!(
        pool.active_slot_count(),
        1,
        "only the 1 active CPU holds a partial tile; 3 idle CPUs must strand 0 tiles"
    );
    assert_eq!(pool.published_tiles(), 3);
    assert_eq!(pool.free_tiles(), 0);

    // Flush the partial tile: idle `None` slots are skipped cleanly.
    pool.flush_all();
    assert_eq!(pool.active_slot_count(), 0);
    assert_eq!(pool.published_tiles(), MAX_TILES);

    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), clock.calibration());
    let mut batches = Vec::new();
    while let Some(tile) = pool.try_recv_tile() {
        batches.push(converter.seal_to_record_batch(tile));
    }
    assert_eq!(batches.len(), MAX_TILES);
    assert_eq!(collect_all_rows(&batches), BURST_ROWS);
    drop(batches);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), MAX_TILES);

    // Verify the cap is genuinely 4 tiles (4,096 slots), not silently bumped to P + 2:
    // emitting 4,097 rows with reader stopped admits 4,096 and drops exactly 1.
    let pool_cap = Arc::clone(&pool);
    let emitter2 = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        cpu_probe::pin_current_thread(&[0]).expect("pin emitter thread to CPU 0");

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool_cap), clock, false);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            for i in 0..(MAX_TILES * TILE_ROWS + 1) {
                tracing::info!(status = 200_u64, latency_us = i as u64, ok = true);
            }
        });
    });
    emitter2.join().expect("second emitter thread panicked");

    assert_eq!(pool.allocated_tiles(), MAX_TILES);
    assert_eq!(pool.dropped_events(), 1, "4,097th row must drop at exact 4,096-slot cap");
    pool.flush_all();
    let mut admitted = 0usize;
    while let Some(tile) = pool.try_recv_tile() {
        admitted += tile.len();
        pool.return_healthy_tile(tile);
    }
    assert_eq!(admitted, MAX_TILES * TILE_ROWS);
}

#[test]
fn uncapped_mode_grows_without_upfront_cap_and_reuses_tiles() {
    const WAVE_ROWS: usize = 10_000;
    const INITIAL_TILES: usize = 2;
    let expected_wave_tiles = WAVE_ROWS.div_ceil(TILE_ROWS);

    let clock = RdtscClock::new();
    let pool = SoaTilePool::new_uncapped(4, INITIAL_TILES, DeliveryPolicy::Observability);

    assert_eq!(pool.capacity_mode(), CapacityMode::Uncapped);
    assert_eq!(pool.max_tiles(), None);
    assert_eq!(pool.allocated_tiles(), INITIAL_TILES);
    assert_eq!(pool.free_tiles(), INITIAL_TILES);
    assert_eq!(pool.active_slot_count(), 0);

    // Wave 1: emit 10,000 rows on 1 pinned CPU with reader stopped.
    // Must dynamically grow past `initial_tiles = 2` with 0 drops.
    let pool_w1 = Arc::clone(&pool);
    let h1 = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        cpu_probe::pin_current_thread(&[0]).expect("pin wave 1 thread to CPU 0");

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool_w1), clock, false);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            for i in 0..WAVE_ROWS {
                tracing::info!(status = 200_u64, latency_us = i as u64, ok = true);
            }
        });
    });
    h1.join().expect("wave 1 thread panicked");

    pool.flush_all();
    assert_eq!(pool.dropped_events(), 0, "uncapped mode must not drop");
    let peak_after_wave1 = pool.allocated_tiles();
    assert!(
        peak_after_wave1 >= expected_wave_tiles,
        "expected dynamic growth to at least {expected_wave_tiles} tiles, got {peak_after_wave1}"
    );
    #[cfg(target_os = "linux")]
    assert_eq!(peak_after_wave1, expected_wave_tiles);

    // Drain & materialize zero-copy batches, then drop them so every tile recycles.
    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), clock.calibration());
    let mut wave1_batches = Vec::new();
    while let Some(tile) = pool.try_recv_tile() {
        wave1_batches.push(converter.seal_to_record_batch(tile));
    }
    assert_eq!(collect_all_rows(&wave1_batches), WAVE_ROWS);
    assert_eq!(pool.in_flight_batches(), wave1_batches.len());
    drop(wave1_batches);

    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), peak_after_wave1);
    let recycled_after_wave1 = pool.recycled_tiles();
    assert_eq!(recycled_after_wave1, peak_after_wave1);

    // Wave 2: emit another 10,000 rows with reader stopped.
    // Must reuse all freed tiles without allocating any additional tiles!
    let pool_w2 = Arc::clone(&pool);
    let h2 = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        cpu_probe::pin_current_thread(&[0]).expect("pin wave 2 thread to CPU 0");

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool_w2), clock, false);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            for i in 0..WAVE_ROWS {
                tracing::info!(status = 200_u64, latency_us = i as u64, ok = true);
            }
        });
    });
    h2.join().expect("wave 2 thread panicked");

    pool.flush_all();
    assert_eq!(pool.dropped_events(), 0);
    assert_eq!(
        pool.allocated_tiles(),
        peak_after_wave1,
        "wave 2 must reuse recycled tiles without allocating new ones"
    );

    let mut wave2_batches = Vec::new();
    while let Some(tile) = pool.try_recv_tile() {
        wave2_batches.push(converter.seal_to_record_batch(tile));
    }
    assert_eq!(collect_all_rows(&wave2_batches), WAVE_ROWS);
    drop(wave2_batches);

    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), peak_after_wave1);
    assert_eq!(pool.recycled_tiles(), recycled_after_wave1 * 2);
}

fn emit_typed_mismatch_and_valid_workload() {
    // Row 0: Every known-key typed column receives an incompatible or out-of-range value.
    tracing::info!(
        status = -3_i64,
        latency_us = -7.5_f64,
        ok = 42_u64,
        route = -99_i64,
        custom_neg = -99_i64,
    );

    // Row 1: Valid typed values matching their promoted Arrow column types.
    tracing::info!(
        status = 200_u64,
        latency_us = 42_u64,
        ok = true,
        route = "/checkout",
        custom_neg = -99_i64,
    );

    // Row 2: Additional incompatible types and non-finite / whole-number floats.
    tracing::info!(
        status = "timeout",
        latency_us = f64::NAN,
        ok = f64::INFINITY,
        route = true,
        user = -5_i64,
        neg_inf = f64::NEG_INFINITY,
        whole_f = 2.0_f64,
    );

    // Row 3: Out-of-range u128/i128 and zero i64 on boolean `ok`.
    tracing::info!(
        status = u128::MAX,
        latency_us = -1_i128,
        ok = 0_i64,
    );
}

fn verify_typed_mismatch_and_valid_rows(rows: &[DecodedRow]) {
    assert_eq!(rows.len(), 4, "expected 4 event rows, got {rows:#?}");

    // Row 0: All mismatched typed columns must stay NULL; exact values preserved in `extra`.
    let mismatch = &rows[0];
    assert_eq!(mismatch.kind, Kind::Event as u8);
    assert_eq!(mismatch.status, None, "negative i64 must not coerce to status=0");
    assert_eq!(mismatch.latency_us, None, "f64 must not coerce to latency_us");
    assert_eq!(mismatch.ok, None, "u64 must not coerce to ok bool");
    assert_eq!(mismatch.route, None, "i64 must not coerce to route utf8");
    assert_eq!(mismatch.user, None);
    assert_eq!(
        mismatch.extra.as_deref(),
        Some(
            &[
                ex("status", "-3", ExtraValueTag::I64),
                ex("latency_us", "-7.5", ExtraValueTag::F64),
                ex("ok", "42", ExtraValueTag::U64),
                ex("route", "-99", ExtraValueTag::I64),
                ex("custom_neg", "-99", ExtraValueTag::I64),
            ][..]
        )
    );

    // Row 1: Normal valid values populate typed columns cleanly while `custom_neg` goes to `extra`.
    let valid = &rows[1];
    assert_eq!(valid.kind, Kind::Event as u8);
    assert_eq!(valid.status, Some(200));
    assert_eq!(valid.latency_us, Some(42));
    assert_eq!(valid.ok, Some(true));
    assert_eq!(valid.route.as_deref(), Some("/checkout"));
    assert_eq!(valid.user, None);
    assert_eq!(
        valid.extra.as_deref(),
        Some(&[ex("custom_neg", "-99", ExtraValueTag::I64)][..])
    );

    // Row 2: String/bool/non-finite f64 mismatches stay NULL in typed columns and typed in `extra`.
    let edge = &rows[2];
    assert_eq!(edge.status, None);
    assert_eq!(edge.latency_us, None);
    assert_eq!(edge.ok, None);
    assert_eq!(edge.route, None);
    assert_eq!(edge.user, None);
    assert_eq!(
        edge.extra.as_deref(),
        Some(
            &[
                ex("status", "timeout", ExtraValueTag::Utf8),
                ex("latency_us", "NaN", ExtraValueTag::F64),
                ex("ok", "inf", ExtraValueTag::F64),
                ex("route", "true", ExtraValueTag::Bool),
                ex("user", "-5", ExtraValueTag::I64),
                ex("neg_inf", "-inf", ExtraValueTag::F64),
                ex("whole_f", "2", ExtraValueTag::F64),
            ][..]
        )
    );

    // Row 3: u128 overflow and negative i128 stay NULL in typed columns and lossless in `extra`.
    let wide = &rows[3];
    assert_eq!(wide.status, None);
    assert_eq!(wide.latency_us, None);
    assert_eq!(wide.ok, None);
    assert_eq!(
        wide.extra.as_deref(),
        Some(
            &[
                ex(
                    "status",
                    "340282366920938463463374607431768211455",
                    ExtraValueTag::Utf8,
                ),
                ex("latency_us", "-1", ExtraValueTag::Utf8),
                ex("ok", "0", ExtraValueTag::I64),
            ][..]
        )
    );
}

#[test]
fn lossless_typed_field_mismatches_preserve_exact_values_in_extra() {
    // 1. Front-End A: SoaTracingSubscriber (zero-Registry)
    {
        reset_thread_state();
        let clock = RdtscClock::new();
        let pool = SoaTilePool::new(1, 8, 16, DeliveryPolicy::Authoritative);
        let collected = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let collected_bg = Arc::clone(&collected);

        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
            collected_bg.lock().unwrap().push(batch);
        });

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, emit_typed_mismatch_and_valid_workload);

        pool.flush_and_close();
        let stats = consumer.join().unwrap();
        assert_eq!(stats.total_rows, 4);

        let batches = collected.lock().unwrap();
        let rows = decode_batches(&batches);
        verify_typed_mismatch_and_valid_rows(&rows);
    }

    // 2. Front-End B: SoaTracingLayer + tracing_subscriber::Registry
    {
        reset_thread_state();
        let clock = RdtscClock::new();
        let pool = SoaTilePool::new(1, 8, 16, DeliveryPolicy::Authoritative);
        let collected = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let collected_bg = Arc::clone(&collected);

        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
            collected_bg.lock().unwrap().push(batch);
        });

        let subscriber = tracing_subscriber::registry()
            .with(SoaTracingLayer::new(Arc::clone(&pool), clock, true));
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, emit_typed_mismatch_and_valid_workload);

        pool.flush_and_close();
        let stats = consumer.join().unwrap();
        assert_eq!(stats.total_rows, 4);

        let batches = collected.lock().unwrap();
        let rows = decode_batches(&batches);
        verify_typed_mismatch_and_valid_rows(&rows);
    }
}

#[test]
fn quiet_lane0_two_cpu_migration_recovers_parent_with_trigger_sweep() {
    let clock = NoClock;
    let pool = SoaTilePool::new(2, 16, 16, DeliveryPolicy::Observability);

    let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let batches_bg = Arc::clone(&batches);
    let mut recorder = SoaFlightRecorder::new(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        SoaFlightRecorderConfig::default(),
        move |b| batches_bg.lock().unwrap().push(b),
    )
    .with_trigger_pool_sweep(Arc::clone(&pool));

    // Run the exact `quiet-lane0` two-CPU schedule on a dedicated thread so the
    // test runner thread's affinity mask is untouched.
    let pool_tx = Arc::clone(&pool);
    let emitter = thread::spawn(move || {
        reset_thread_state();
        let subscriber = SoaTracingSubscriber::new(pool_tx, clock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            #[cfg(target_os = "linux")]
            let pin = |cpu: usize| {
                cpu_probe::pin_current_thread(&[cpu]).expect("pin emitter thread to CPU");
                assert_eq!(
                    cpu_probe::current_cpu_id(),
                    cpu,
                    "expected thread pinned to CPU {cpu}"
                );
            };

            #[cfg(target_os = "linux")]
            pin(1);
            let request = tracing::info_span!("request", route = "/checkout");

            #[cfg(target_os = "linux")]
            pin(0);
            tracing::error!(parent: &request, status = 503_u64);
            for _ in 1..3 * TILE_ROWS {
                tracing::info!(parent: None, status = 200_u64);
            }

            #[cfg(target_os = "linux")]
            pin(1);
            drop(request);
        });
    });
    emitter.join().expect("emitter thread panicked");

    // Process sealed tiles produced by CPU 0 while CPU 1's quiet partial tile
    // still resides in slot 1: the trigger sweep pulls it into the incident window
    // before post-trigger tiles from CPU 0 can crowd it out.
    while let Some(tile) = pool.try_recv_tile() {
        recorder.on_tile(tile);
    }
    pool.flush_and_close();
    while let Some(tile) = pool.try_recv_tile() {
        recorder.on_tile(tile);
    }
    let stats = recorder.finish();

    assert_eq!(pool.dropped_events(), 0, "expected 0 dropped events");
    assert_eq!(stats.triggers_fired, 1, "expected exactly 1 anomaly trigger");
    assert!(
        stats.quiet_sweep_tiles >= 1,
        "expected trigger-time quiet-lane sweep to capture CPU 1's partial tile, got {}",
        stats.quiet_sweep_tiles
    );
    assert_eq!(stats.quiet_sweep_busy_slots, 0);
    assert_eq!(stats.total_rows_ingested, (3 * TILE_ROWS + 2) as u64);

    let emitted = batches.lock().unwrap();
    let rows = decode_batches(&emitted);

    let open_rows: Vec<&DecodedRow> = rows
        .iter()
        .filter(|r| r.kind == Kind::Open as u8)
        .collect();
    let open_stamps: HashSet<u64> = open_rows.iter().map(|r| r.stamp).collect();
    let error_rows: Vec<&DecodedRow> = rows.iter().filter(|r| r.level == LEVEL_ERROR).collect();

    assert_eq!(error_rows.len(), 1, "expected 1 exported ERROR row");
    let err = error_rows[0];
    assert_eq!(err.status, Some(503));
    assert_ne!(err.related, 0, "ERROR row must carry its parent span stamp");
    assert!(
        open_stamps.contains(&err.related),
        "ERROR parent Open stamp {} missing from exported Arrow batches ({} opens present)",
        err.related,
        open_stamps.len()
    );
    let parent_open = open_rows
        .iter()
        .find(|r| r.stamp == err.related)
        .expect("parent Open row must be present");
    assert_eq!(parent_open.route.as_deref(), Some("/checkout"));

    drop(emitted);
    batches.lock().unwrap().clear();
    assert_eq!(pool.in_flight_batches(), 0);
}

#[test]
fn quiet_lane0_lone_error_becomes_visible_via_max_tile_age() {
    reset_thread_state();
    let clock = NoClock;
    let pool = SoaTilePool::new(2, 16, 16, DeliveryPolicy::Observability);

    let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let batches_bg = Arc::clone(&batches);
    let arrived = Arc::new((Mutex::new(false), Condvar::new()));
    let arrived_bg = Arc::clone(&arrived);

    let consumer = SoaFlightRecorder::new(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        SoaFlightRecorderConfig::default(),
        move |b| {
            batches_bg.lock().unwrap().push(b);
            let (mu, cv) = &*arrived_bg;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        },
    )
    .with_max_tile_age(Duration::from_millis(10))
    .spawn();

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);
    let emitted_at = Instant::now();
    dispatcher::with_default(&dispatch, || {
        tracing::error!(status = 503_u64);
    });

    // Zero subsequent traffic and ZERO manual `flush_all()`: the background
    // consumer must rotate the aged partial tile and emit the Arrow RecordBatch
    // automatically within 50 ms.
    let deadline = emitted_at + Duration::from_millis(50);
    let (mu, cv) = &*arrived;
    let mut ready = mu.lock().unwrap();
    while !*ready {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            break;
        };
        let (g, wait_res) = cv.wait_timeout(ready, remaining).unwrap();
        ready = g;
        if wait_res.timed_out() {
            break;
        }
    }
    assert!(
        *ready,
        "lone ERROR did not materialize via max_tile_age within 50 ms (elapsed {:?})",
        emitted_at.elapsed()
    );
    drop(ready);

    // Verify materialized batch BEFORE closing the pool.
    {
        let emitted = batches.lock().unwrap();
        assert_eq!(emitted.len(), 1, "expected 1 materialized batch");
        let rows = decode_batches(&emitted);
        assert_eq!(rows.len(), 1, "expected 1 ERROR row");
        assert_eq!(rows[0].kind, Kind::Event as u8);
        assert_eq!(rows[0].level, LEVEL_ERROR);
        assert_eq!(rows[0].status, Some(503));
    }

    pool.flush_and_close();
    let stats = consumer.join().unwrap();
    assert_eq!(pool.dropped_events(), 0);
    assert_eq!(stats.triggers_fired, 1);
    assert_eq!(stats.rows_materialized, 1);

    batches.lock().unwrap().clear();
    assert_eq!(pool.in_flight_batches(), 0);
}

#[test]
fn quiet_lane0_history_headroom_prevents_last_tile_starvation() {
    reset_thread_state();
    let clock = NoClock;
    // Exact `quiet-lane0` Control #3: 1 slot, 3 total tiles (Capped(3)), Observability, pre_window = 8.
    let pool = SoaTilePool::new(1, 3, 3, DeliveryPolicy::Observability);
    assert_eq!(pool.capacity_mode(), CapacityMode::Capped(3));

    let cfg = SoaFlightRecorderConfig {
        pre_trigger_tiles: 8,
        post_trigger_tiles: 2,
        error_level_threshold: LEVEL_ERROR,
        latency_threshold: None,
    };

    let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
    let batches_bg = Arc::clone(&batches);
    let mut recorder = SoaFlightRecorder::new(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        cfg,
        move |b| batches_bg.lock().unwrap().push(b),
    )
    .with_write_headroom(Arc::clone(&pool), 1);

    assert_eq!(recorder.effective_pre_trigger_tiles(), 2);

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);
    dispatcher::with_default(&dispatch, || {
        for _group in 0..3 {
            for _ in 0..TILE_ROWS {
                tracing::info!(status = 200_u64);
            }
            while let Some(tile) = pool.try_recv_tile() {
                recorder.on_tile(tile);
            }
        }
        // Trailing ERROR must still have a writable tile available (0 drops!).
        tracing::error!(status = 503_u64);
    });

    pool.flush_all();
    while let Some(tile) = pool.try_recv_tile() {
        recorder.on_tile(tile);
    }
    let stats = recorder.finish();

    assert_eq!(
        stats.total_rows_ingested,
        (3 * TILE_ROWS + 1) as u64,
        "expected all 3,073 rows ingested"
    );
    assert_eq!(pool.dropped_events(), 0, "headroom must prevent last-tile drop");
    assert_eq!(stats.triggers_fired, 1, "trailing ERROR must trigger export");
    assert!(
        stats.history_headroom_evictions > 0,
        "expected headroom clamping to evict at least 1 healthy history tile"
    );
    assert_eq!(
        stats.rows_materialized,
        (2 * TILE_ROWS + 1) as u64,
        "expected 2 pre-window tiles + 1 ERROR row = 2,049 rows exported"
    );

    let emitted = batches.lock().unwrap();
    let rows = decode_batches(&emitted);
    let error_rows: Vec<&DecodedRow> = rows.iter().filter(|r| r.level == LEVEL_ERROR).collect();
    assert_eq!(error_rows.len(), 1, "trailing ERROR must be exported");
    assert_eq!(error_rows[0].status, Some(503));

    drop(emitted);
    batches.lock().unwrap().clear();
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), 3);
}

#[test]
fn capped_soa_pool_headroom_batch_tap_isolates_required_from_50ms_stalled_optional() {
    const TOTAL_BATCHES: usize = 8;
    const TOTAL_ROWS: usize = TOTAL_BATCHES * TILE_ROWS;
    const MAX_TILES: usize = 4;
    const MIN_WRITE_HEADROOM: usize = 2;

    // Quick sanity check of `available_write_tiles` / `has_write_headroom` across capacity modes.
    let uncapped = SoaTilePool::new_uncapped(1, 2, DeliveryPolicy::Observability);
    assert_eq!(uncapped.available_write_tiles(), usize::MAX);
    assert!(uncapped.has_write_headroom(usize::MAX));

    let partial_capped = SoaTilePool::new(1, 2, MAX_TILES, DeliveryPolicy::Observability);
    assert_eq!(partial_capped.allocated_tiles(), 2);
    assert_eq!(partial_capped.free_tiles(), 2);
    assert_eq!(partial_capped.available_write_tiles(), MAX_TILES);
    assert!(partial_capped.has_write_headroom(MAX_TILES));
    assert!(!partial_capped.has_write_headroom(MAX_TILES + 1));

    let run_case = |policy: DeliveryPolicy, use_owned_helper: bool| {
        reset_thread_state();
        let clock = NoClock;
        let pool = SoaTilePool::new(1, MAX_TILES, MAX_TILES, policy);
        assert_eq!(pool.capacity_mode(), CapacityMode::Capped(MAX_TILES));
        assert_eq!(pool.available_write_tiles(), MAX_TILES);

        // Deliberately set tap queue capacity == entire pool size (4) so ONLY the
        // headroom guard prevents the stalled optional consumer from pinning all 4 tiles.
        let (tap_tx, tap_rx) = batch_tap(MAX_TILES);
        let tap_stats = tap_tx.stats();

        let optional_stalled = Arc::new(AtomicBool::new(false));
        let optional_stalled_bg = Arc::clone(&optional_stalled);
        let optional_batches = Arc::new(AtomicU64::new(0));
        let optional_rows = Arc::new(AtomicU64::new(0));
        let opt_batches_bg = Arc::clone(&optional_batches);
        let opt_rows_bg = Arc::clone(&optional_rows);

        let mut slept = false;
        let tap_handle = tap_rx.spawn(move |lease: BatchTapLease| {
            if !slept {
                slept = true;
                optional_stalled_bg.store(true, Ordering::Release);
                thread::sleep(Duration::from_millis(50));
            }
            opt_batches_bg.fetch_add(1, Ordering::Relaxed);
            opt_rows_bg.fetch_add(lease.num_rows() as u64, Ordering::Relaxed);
            drop(lease);
        });

        let required_batches = Arc::new(AtomicUsize::new(0));
        let required_rows = Arc::new(AtomicUsize::new(0));
        let req_batches_bg = Arc::clone(&required_batches);
        let req_rows_bg = Arc::clone(&required_rows);

        let consumer = if use_owned_helper {
            spawn_arrow_consumer(
                Arc::clone(&pool),
                ClockCalibration::identity(0),
                headroom_owned_batch_tap(
                    Arc::clone(&pool),
                    MIN_WRITE_HEADROOM,
                    move |batch: RecordBatch| {
                        req_batches_bg.fetch_add(1, Ordering::Relaxed);
                        req_rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
                    },
                    tap_tx,
                ),
            )
        } else {
            spawn_arrow_consumer(
                Arc::clone(&pool),
                ClockCalibration::identity(0),
                headroom_batch_tap(
                    Arc::clone(&pool),
                    MIN_WRITE_HEADROOM,
                    move |batch: Arc<RecordBatch>| {
                        req_batches_bg.fetch_add(1, Ordering::Relaxed);
                        req_rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
                    },
                    tap_tx,
                ),
            )
        };

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
        let dispatch = dispatcher::Dispatch::new(subscriber);

        // Prime batch 0 so the optional consumer enters its 50 ms stall deterministically.
        dispatcher::with_default(&dispatch, || {
            for seq in 0..TILE_ROWS {
                tracing::info!(status = 200_u64, latency_us = seq as u64, ok = true);
            }
        });
        while !optional_stalled.load(Ordering::Acquire) {
            thread::yield_now();
        }

        // Emit the remaining 7 * 1,024 = 7,168 rows (total 8,192 rows) while optional is stalled 50 ms.
        let started = Instant::now();
        dispatcher::with_default(&dispatch, || {
            for batch_idx in 1..TOTAL_BATCHES {
                if policy == DeliveryPolicy::Observability {
                    // Wait only if the consumer thread is momentarily still recycling a tile
                    // (bounded so a broken headroom guard cannot hide behind a spin loop).
                    let wait_deadline = Instant::now() + Duration::from_millis(100);
                    while pool.free_tiles() == 0 && Instant::now() < wait_deadline {
                        thread::yield_now();
                    }
                }
                for r in 0..TILE_ROWS {
                    let seq = (batch_idx * TILE_ROWS + r) as u64;
                    tracing::info!(status = 200_u64, latency_us = seq, ok = true);
                }
            }
        });

        pool.flush_and_close();
        let consumer_stats = consumer.join().expect("arrow consumer thread panicked");
        let elapsed = started.elapsed();

        assert_eq!(
            pool.dropped_events(),
            0,
            "policy={policy:?} use_owned={use_owned_helper}: expected 0 pool drops"
        );
        assert_eq!(
            consumer_stats.total_rows, TOTAL_ROWS,
            "policy={policy:?} use_owned={use_owned_helper}: consumer must emit all 8,192 rows"
        );
        assert_eq!(
            required_rows.load(Ordering::Relaxed),
            TOTAL_ROWS,
            "policy={policy:?} use_owned={use_owned_helper}: required must receive 8,192/8,192 rows"
        );
        assert_eq!(
            required_batches.load(Ordering::Relaxed),
            TOTAL_BATCHES,
            "policy={policy:?} use_owned={use_owned_helper}: required must receive all {TOTAL_BATCHES} batches"
        );
        assert!(
            elapsed < Duration::from_millis(25),
            "policy={policy:?} use_owned={use_owned_helper}: emit + required drain must not stall on 50ms optional consumer (elapsed={elapsed:?})"
        );

        let snap = tap_stats.snapshot();
        assert!(
            snap.headroom_drops > 0,
            "policy={policy:?} use_owned={use_owned_helper}: expected headroom_drops > 0, got {snap:?}"
        );
        assert_eq!(
            snap.forwarded_batches + snap.dropped_batches,
            TOTAL_BATCHES as u64,
            "policy={policy:?} use_owned={use_owned_helper}: forwarded + dropped batches must equal total: {snap:?}"
        );
        assert_eq!(
            snap.forwarded_rows + snap.dropped_rows,
            TOTAL_ROWS as u64,
            "policy={policy:?} use_owned={use_owned_helper}: forwarded + dropped rows must equal total: {snap:?}"
        );

        // Wait for the optional consumer to finish its 50 ms stall and release all leases.
        let _opt_worker = tap_handle.join();
        let final_snap = tap_stats.snapshot();
        assert_eq!(
            optional_batches.load(Ordering::Relaxed),
            final_snap.forwarded_batches,
            "policy={policy:?} use_owned={use_owned_helper}: optional must drain every forwarded batch"
        );
        assert_eq!(
            optional_rows.load(Ordering::Relaxed),
            final_snap.forwarded_rows,
            "policy={policy:?} use_owned={use_owned_helper}: optional must drain every forwarded row"
        );
        assert_eq!(
            pool.in_flight_batches(),
            0,
            "policy={policy:?} use_owned={use_owned_helper}: all in-flight batches must drop on join"
        );
        assert_eq!(
            pool.free_tiles(),
            pool.allocated_tiles(),
            "policy={policy:?} use_owned={use_owned_helper}: all 4/4 tiles must recycle cleanly"
        );
        assert_eq!(pool.allocated_tiles(), MAX_TILES);
        assert_eq!(pool.available_write_tiles(), MAX_TILES);
    };

    run_case(DeliveryPolicy::Observability, false);
    run_case(DeliveryPolicy::Authoritative, false);
    run_case(DeliveryPolicy::Observability, true);
    run_case(DeliveryPolicy::Authoritative, true);
}

#[test]
fn close_fences_in_flight_debug_formatter_and_rejects_post_close_writes() {
    struct PausedDebug {
        entered: Arc<(Mutex<bool>, Condvar)>,
        release: Arc<(Mutex<bool>, Condvar)>,
    }

    impl fmt::Debug for PausedDebug {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            {
                let (mu, cv) = &*self.entered;
                *mu.lock().unwrap() = true;
                cv.notify_all();
            }
            {
                let (mu, cv) = &*self.release;
                let mut released = mu.lock().unwrap();
                while !*released {
                    released = cv.wait(released).unwrap();
                }
            }
            f.write_str("in-flight-ok")
        }
    }

    let pool = SoaTilePool::new(2, 4, 4, DeliveryPolicy::Authoritative);
    let entered = Arc::new((Mutex::new(false), Condvar::new()));
    let release = Arc::new((Mutex::new(false), Condvar::new()));

    // Thread 1: first `tracing::info!` pauses inside its `Debug` formatter on
    // the cold path (holding a privately checked-out tile + offer gate).
    let pool_writer = Arc::clone(&pool);
    let entered_w = Arc::clone(&entered);
    let release_w = Arc::clone(&release);
    let writer_handle = thread::spawn(move || {
        reset_thread_state();
        let subscriber = SoaTracingSubscriber::new(pool_writer, NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        let paused = PausedDebug {
            entered: entered_w,
            release: release_w,
        };
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 200_u64, detail = ?paused);
        });
    });

    // Wait until Thread 1 is parked inside `PausedDebug::fmt`.
    {
        let (mu, cv) = &*entered;
        let mut inside = mu.lock().unwrap();
        while !*inside {
            inside = cv.wait(inside).unwrap();
        }
    }

    // Thread 2: initiate `flush_and_close()` while Thread 1 is mid-format.
    let pool_closer = Arc::clone(&pool);
    let close_handle = thread::spawn(move || {
        pool_closer.flush_and_close();
    });

    // Wait until admission is visibly closed across the striped gate.
    while !pool.is_closed() {
        thread::yield_now();
    }

    // Consumer MUST NOT observe EOF while Thread 1's in-flight write is still running.
    assert!(
        matches!(
            pool.recv_tile_timeout(Duration::from_millis(10)),
            RecvTileResult::Timeout
        ),
        "EOF must not be signaled while an in-flight Debug formatter is still active"
    );

    // A post-close write (both direct `emit_row` and `tracing::info!`) must be
    // refused immediately with `Refusal::Closed` and counted as dropped.
    let direct_site = pool.register_direct_site("test::close", "late", LEVEL_INFO);
    let direct_res = pool.emit_row(0, 1, 0, Kind::Event, LEVEL_INFO, direct_site, false, |w| {
        w.set_status(409);
    });
    assert_eq!(direct_res, Err(Refusal::Closed));
    assert_eq!(pool.dropped_events(), 1);

    {
        reset_thread_state();
        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 409_u64, detail = "post-close-during-drain");
        });
    }
    assert_eq!(pool.dropped_events(), 2);

    // Release Thread 1's paused `Debug` formatter so it finishes and settles.
    {
        let (mu, cv) = &*release;
        *mu.lock().unwrap() = true;
        cv.notify_all();
    }
    writer_handle.join().expect("writer thread panicked");
    close_handle.join().expect("closer thread panicked");

    // Another post-close `tracing::info!` AFTER `flush_and_close()` returned.
    {
        reset_thread_state();
        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 410_u64, detail = "post-close-after-eof");
        });
    }
    assert_eq!(pool.dropped_events(), 3);

    // Drain consumer: the in-flight first row MUST arrive BEFORE EOF, followed
    // strictly by `None`.
    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
    let mut batches = Vec::new();
    while let Some(tile) = pool.recv_tile() {
        batches.push(converter.convert(tile));
    }

    let rows = decode_batches(&batches);
    assert_eq!(
        rows.len(),
        1,
        "expected exactly the 1 in-flight row before EOF, got {rows:#?}"
    );
    assert_eq!(rows[0].status, Some(200));
    assert_eq!(
        rows[0].extra.as_deref(),
        Some(&[ex("detail", "in-flight-ok", ExtraValueTag::Utf8)][..])
    );

    // Calling `flush_all()` after EOF must yield ZERO rows.
    pool.flush_all();
    assert!(pool.try_recv_tile().is_none(), "no rows may appear after EOF");
    assert!(pool.recv_tile().is_none(), "consumer must remain at EOF");

    drop(batches);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), 4);

    // Part 2: Fast-path second-row `Debug` formatter (holding `slot.tile` lock
    // with NO rollover gate guard) must ALSO be fenced before consumer EOF!
    {
        let pool = SoaTilePool::new(1, 4, 4, DeliveryPolicy::Authoritative);
        let entered = Arc::new((Mutex::new(false), Condvar::new()));
        let release = Arc::new((Mutex::new(false), Condvar::new()));

        let pool_writer = Arc::clone(&pool);
        let entered_w = Arc::clone(&entered);
        let release_w = Arc::clone(&release);
        let writer_handle = thread::spawn(move || {
            reset_thread_state();
            let subscriber = SoaTracingSubscriber::new(pool_writer, NoClock, true);
            let dispatch = dispatcher::Dispatch::new(subscriber);
            let paused = PausedDebug {
                entered: entered_w,
                release: release_w,
            };
            dispatcher::with_default(&dispatch, || {
                // Row 1 installs an active tile into slot 0 (cold path).
                tracing::info!(status = 200_u64, detail = "row1-installed");
                // Row 2 hits the fast path directly inside `slot[0].tile.try_lock()`!
                tracing::info!(status = 201_u64, detail = ?paused);
            });
        });

        {
            let (mu, cv) = &*entered;
            let mut inside = mu.lock().unwrap();
            while !*inside {
                inside = cv.wait(inside).unwrap();
            }
        }

        let pool_closer = Arc::clone(&pool);
        let close_handle = thread::spawn(move || {
            pool_closer.flush_and_close();
        });

        while !pool.is_closed() {
            thread::yield_now();
        }

        // Consumer MUST NOT observe EOF while fast-path `Debug` formatter holds `slot[0]`.
        assert!(
            matches!(
                pool.recv_tile_timeout(Duration::from_millis(10)),
                RecvTileResult::Timeout
            ),
            "EOF must not be signaled while a fast-path Debug formatter holds slot.tile"
        );

        // Post-close emit must refuse immediately with `Refusal::Closed`.
        let direct_site = pool.register_direct_site("test::close_fast", "late", LEVEL_INFO);
        let direct_res =
            pool.emit_row(0, 1, 0, Kind::Event, LEVEL_INFO, direct_site, false, |w| {
                w.set_status(409);
            });
        assert_eq!(direct_res, Err(Refusal::Closed));
        assert_eq!(pool.dropped_events(), 1);

        // Release fast-path `Debug` formatter.
        {
            let (mu, cv) = &*release;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }
        writer_handle.join().expect("fast-path writer thread panicked");
        close_handle.join().expect("fast-path closer thread panicked");

        let mut converter =
            SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let mut batches = Vec::new();
        while let Some(tile) = pool.recv_tile() {
            batches.push(converter.convert(tile));
        }
        let rows = decode_batches(&batches);
        assert_eq!(
            rows.len(),
            2,
            "expected both installed row 1 and in-flight fast-path row 2 before EOF, got {rows:#?}"
        );
        assert_eq!(rows[0].status, Some(200));
        assert_eq!(rows[1].status, Some(201));
        assert_eq!(
            rows[1].extra.as_deref(),
            Some(&[ex("detail", "in-flight-ok", ExtraValueTag::Utf8)][..])
        );

        pool.flush_all();
        assert!(pool.try_recv_tile().is_none(), "no rows may appear after EOF");
        assert!(pool.recv_tile().is_none(), "consumer must remain at EOF");

        drop(batches);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }
}

#[test]
fn one_tile_two_cpus_authoritative_never_deadlocks() {
    for _round in 0..5 {
        let pool = SoaTilePool::new(2, 1, 1, DeliveryPolicy::Authoritative);
        assert_eq!(pool.num_cpu_slots(), 2);
        assert_eq!(pool.capacity_mode(), CapacityMode::Capped(1));

        let observed_statuses = Arc::new(Mutex::new(Vec::<u64>::new()));
        let observed_bg = Arc::clone(&observed_statuses);
        let consumer = spawn_arrow_consumer(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            move |batch| {
                let rows = decode_batches(&[batch]);
                let mut dst = observed_bg.lock().unwrap();
                for r in rows {
                    if let Some(s) = r.status {
                        dst.push(s);
                    }
                }
            },
        );

        let pool_tx = Arc::clone(&pool);
        let emitter = thread::spawn(move || {
            reset_thread_state();
            let subscriber = SoaTracingSubscriber::new(pool_tx, NoClock, true);
            let dispatch = dispatcher::Dispatch::new(subscriber);
            dispatcher::with_default(&dispatch, || {
                #[cfg(target_os = "linux")]
                if num_logical_cpus() >= 2 {
                    cpu_probe::pin_current_thread(&[0]).expect("pin to CPU 0");
                }
                tracing::info!(status = 201_u64);

                #[cfg(target_os = "linux")]
                if num_logical_cpus() >= 2 {
                    cpu_probe::pin_current_thread(&[1]).expect("pin to CPU 1");
                }
                let started = Instant::now();
                tracing::info!(status = 202_u64);
                let elapsed = started.elapsed();
                assert!(
                    elapsed < Duration::from_millis(50),
                    "second emit on CPU 1 with Capped(1) Authoritative stalled for {elapsed:?}"
                );
            });
        });
        emitter.join().expect("emitter thread panicked");

        pool.flush_and_close();
        let stats = consumer.join().expect("consumer thread panicked");

        assert_eq!(pool.dropped_events(), 0);
        assert_eq!(stats.total_rows, 2);
        let mut statuses = observed_statuses.lock().unwrap().clone();
        statuses.sort_unstable();
        assert_eq!(statuses, vec![201, 202]);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.ready_tile_count(), 0);
        assert_eq!(pool.credit_waiter_count(), 0);
        assert_eq!(pool.free_tiles(), 1);
    }
}

#[test]
fn authoritative_backpressure_keeps_full_tiles_without_one_row_storm() {
    const MAX_TILES: usize = 16;
    const PRODUCERS: usize = 8;
    const TOTAL_ROWS: usize = MAX_TILES * TILE_ROWS * 4; // 65,536 rows = 64 full tiles
    const ROWS_PER_PRODUCER: usize = TOTAL_ROWS / PRODUCERS;

    let pool = SoaTilePool::for_host(MAX_TILES, MAX_TILES, DeliveryPolicy::Authoritative);
    assert_eq!(pool.capacity_mode(), CapacityMode::Capped(MAX_TILES));
    assert_eq!(pool.ready_tile_count(), 0);
    assert_eq!(pool.credit_waiter_count(), 0);

    let max_ready_seen = Arc::new(AtomicUsize::new(0));
    let max_waiters_seen = Arc::new(AtomicUsize::new(0));
    let min_avail_seen = Arc::new(AtomicUsize::new(MAX_TILES));
    let full_batches = Arc::new(AtomicUsize::new(0));
    let one_row_batches = Arc::new(AtomicUsize::new(0));
    let max_ready_bg = Arc::clone(&max_ready_seen);
    let max_waiters_bg = Arc::clone(&max_waiters_seen);
    let min_avail_bg = Arc::clone(&min_avail_seen);
    let full_bg = Arc::clone(&full_batches);
    let one_row_bg = Arc::clone(&one_row_batches);
    let pool_obs = Arc::clone(&pool);

    // Deliberately slow consumer: sleeps 2 ms per tile to guarantee heavy
    // `credit_waiters > 0` backpressure across the entire run.
    let consumer = spawn_arrow_consumer(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        move |batch| {
            let n = batch.num_rows();
            if n == TILE_ROWS {
                full_bg.fetch_add(1, Ordering::Relaxed);
            } else if n == 1 {
                one_row_bg.fetch_add(1, Ordering::Relaxed);
            }
            thread::sleep(Duration::from_millis(2));
            max_ready_bg.fetch_max(pool_obs.ready_tile_count(), Ordering::Relaxed);
            max_waiters_bg.fetch_max(pool_obs.credit_waiter_count(), Ordering::Relaxed);
            min_avail_bg.fetch_min(pool_obs.available_write_tiles(), Ordering::Relaxed);
        },
    );

    let start_barrier = Arc::new(Barrier::new(PRODUCERS));
    let mut handles = Vec::with_capacity(PRODUCERS);
    for tid in 0..PRODUCERS {
        let pool_tx = Arc::clone(&pool);
        let barrier = Arc::clone(&start_barrier);
        handles.push(thread::spawn(move || {
            reset_thread_state();
            let subscriber = SoaTracingSubscriber::new(pool_tx, NoClock, false);
            let dispatch = dispatcher::Dispatch::new(subscriber);
            barrier.wait();
            dispatcher::with_default(&dispatch, || {
                for i in 0..ROWS_PER_PRODUCER {
                    tracing::info!(
                        status = 200_u64,
                        latency_us = ((tid * ROWS_PER_PRODUCER + i) & 0xffff) as u64,
                        ok = true,
                        route = "/wal/backpressure",
                    );
                }
            });
        }));
    }

    for h in handles {
        h.join().expect("producer thread panicked");
    }

    pool.flush_and_close();
    let stats = consumer.join().expect("consumer thread panicked");

    let avg_rows_per_tile = stats.total_rows as f64 / stats.total_batches as f64;
    let peak_ready = max_ready_seen.load(Ordering::Relaxed);
    let peak_waiters = max_waiters_seen.load(Ordering::Relaxed);
    let min_avail = min_avail_seen.load(Ordering::Relaxed);
    let full = full_batches.load(Ordering::Relaxed);
    let one_row = one_row_batches.load(Ordering::Relaxed);
    eprintln!(
        "authoritative_backpressure: rows={}, batches={} (full={}, one_row={}), published={}, avg_rows_per_tile={:.2}, peak_ready={}, peak_credit_waiters={}, min_available_write_tiles={}",
        stats.total_rows,
        stats.total_batches,
        full,
        one_row,
        pool.published_tiles(),
        avg_rows_per_tile,
        peak_ready,
        peak_waiters,
        min_avail,
    );

    assert_eq!(pool.dropped_events(), 0, "authoritative mode must drop 0 rows");
    assert_eq!(stats.total_rows, TOTAL_ROWS, "all 65,536 rows must be delivered");
    assert!(
        peak_waiters > 0,
        "test must exercise authoritative credit backpressure (peak_credit_waiters={peak_waiters})"
    );
    assert!(
        peak_ready > 0,
        "ready queue must accumulate full tiles under slow consumer (peak_ready={peak_ready})"
    );
    assert!(
        stats.total_batches <= 80,
        "expected <= 80 tiles (~64 full tiles), got {} tiles (avg {:.2} rows/tile) — partial-tile storm!",
        stats.total_batches,
        avg_rows_per_tile,
    );
    assert!(
        avg_rows_per_tile >= 800.0,
        "expected avg >= 800 rows/tile under backpressure, got {:.2} rows/tile across {} tiles",
        avg_rows_per_tile,
        stats.total_batches,
    );
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.ready_tile_count(), 0);
    assert_eq!(pool.credit_waiter_count(), 0);
    assert_eq!(pool.free_tiles(), MAX_TILES);
    assert_eq!(pool.available_write_tiles(), MAX_TILES);

    // Part 2: 16T fast zero-copy Arrow consumer under Capped(48) (Bench 3 shape)
    // must keep batch count tight (~total_rows / 1024, NOT 2.1x-2.6x inflated).
    {
        const PRODUCERS_16: usize = 16;
        const MAX_TILES_48: usize = 48;
        const ROWS_PER_T: usize = 32_768; // 524,288 total rows = 512 full tiles
        const TOTAL_16: usize = PRODUCERS_16 * ROWS_PER_T;
        const EXPECTED_FULL_TILES: usize = TOTAL_16 / TILE_ROWS; // 512

        let pool = SoaTilePool::for_host(MAX_TILES_48, MAX_TILES_48, DeliveryPolicy::Authoritative);
        let full_16 = Arc::new(AtomicUsize::new(0));
        let one_row_16 = Arc::new(AtomicUsize::new(0));
        let mid_16 = Arc::new(AtomicUsize::new(0));
        let full_16_bg = Arc::clone(&full_16);
        let one_row_16_bg = Arc::clone(&one_row_16);
        let mid_16_bg = Arc::clone(&mid_16);
        let consumer = spawn_arrow_consumer(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            move |batch| {
                let n = batch.num_rows();
                if n == TILE_ROWS {
                    full_16_bg.fetch_add(1, Ordering::Relaxed);
                } else if n == 1 {
                    one_row_16_bg.fetch_add(1, Ordering::Relaxed);
                } else {
                    mid_16_bg.fetch_add(1, Ordering::Relaxed);
                }
                std::hint::black_box(n);
            },
        );

        let barrier = Arc::new(Barrier::new(PRODUCERS_16));
        let mut hs = Vec::with_capacity(PRODUCERS_16);
        for tid in 0..PRODUCERS_16 {
            let p = Arc::clone(&pool);
            let b = Arc::clone(&barrier);
            hs.push(thread::spawn(move || {
                reset_thread_state();
                let sub = SoaTracingSubscriber::new(p, NoClock, false);
                let dispatch = dispatcher::Dispatch::new(sub);
                b.wait();
                dispatcher::with_default(&dispatch, || {
                    for i in 0..ROWS_PER_T {
                        tracing::info!(
                            status = 200_u64,
                            latency_us = ((tid * ROWS_PER_T + i) & 0xffff) as u64,
                            ok = true,
                            route = "/bench3/fast-consumer",
                        );
                    }
                });
            }));
        }
        for h in hs {
            h.join().expect("16T producer thread panicked");
        }
        pool.flush_and_close();
        let stats = consumer.join().expect("16T consumer thread panicked");
        let avg = stats.total_rows as f64 / stats.total_batches as f64;
        eprintln!(
            "authoritative_16t_capped48: rows={}, batches={} (ideal={}, full={}, one_row={}, mid={}), avg_rows_per_tile={:.2}, fallbacks={}",
            stats.total_rows,
            stats.total_batches,
            EXPECTED_FULL_TILES,
            full_16.load(Ordering::Relaxed),
            one_row_16.load(Ordering::Relaxed),
            mid_16.load(Ordering::Relaxed),
            avg,
            pool.slot_contention_fallbacks(),
        );

        let mid = mid_16.load(Ordering::Relaxed);
        assert_eq!(pool.dropped_events(), 0);
        assert_eq!(stats.total_rows, TOTAL_16);
        assert!(
            mid <= pool.num_cpu_slots() * 2,
            "16T Capped(48) partial mid-sized tile storm: mid={mid} (expected <= {})",
            pool.num_cpu_slots() * 2,
        );
        assert!(
            stats.total_batches <= EXPECTED_FULL_TILES + pool.num_cpu_slots() + 128,
            "16T Capped(48) batch count inflated to {} (expected ~{}, avg {:.2} rows/tile)",
            stats.total_batches,
            EXPECTED_FULL_TILES,
            avg,
        );
        assert!(
            avg >= 800.0,
            "16T Capped(48) avg rows/tile dropped to {:.2} across {} batches",
            avg,
            stats.total_batches,
        );
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), MAX_TILES_48);
    }
}

#[test]
fn unwinding_debug_formatter_returns_tile_credit_without_leak() {
    struct PanickingDebug;
    impl fmt::Debug for PanickingDebug {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("partial-before-panic")?;
            panic!("intentional panic inside Debug formatter");
        }
    }

    reset_thread_state();
    let pool = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);

    // 1. Cold-path unwind on the very first row of the sole tile in `Capped(1)`.
    let res = panic::catch_unwind(AssertUnwindSafe(|| {
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 500_u64, route = "/boom", err = ?PanickingDebug);
        });
    }));
    assert!(res.is_err(), "expected Debug formatter to panic");

    // Sole tile credit MUST be returned cleanly (0 leaks, 0 drops, 0 active tiles).
    assert_eq!(pool.allocated_tiles(), 1);
    assert_eq!(pool.free_tiles(), 1, "unwinding must return checked-out tile credit");
    assert_eq!(pool.active_slot_count(), 0);
    assert_eq!(pool.dropped_events(), 0);

    // 2. Next normal `info!` MUST succeed with 0 drops.
    dispatcher::with_default(&dispatch, || {
        tracing::info!(status = 200_u64, route = "/recovered", tag = "first");
    });
    assert_eq!(pool.dropped_events(), 0);

    // 3. Hot-path unwind on row 2 of the active partial tile must roll back row 2
    //    while preserving row 1 cleanly.
    let res2 = panic::catch_unwind(AssertUnwindSafe(|| {
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 502_u64, route = "/mid-boom", err = ?PanickingDebug);
        });
    }));
    assert!(res2.is_err());

    dispatcher::with_default(&dispatch, || {
        tracing::info!(status = 201_u64, route = "/after-hot-unwind", tag = "second");
    });
    assert_eq!(pool.dropped_events(), 0);

    pool.flush_and_close();
    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
    let mut batches = Vec::new();
    while let Some(tile) = pool.recv_tile() {
        batches.push(converter.convert(tile));
    }

    let rows = decode_batches(&batches);
    assert_eq!(rows.len(), 2, "expected only the 2 committed rows, got {rows:#?}");
    assert_eq!(rows[0].status, Some(200));
    assert_eq!(rows[0].route.as_deref(), Some("/recovered"));
    assert_eq!(
        rows[0].extra.as_deref(),
        Some(&[ex("tag", "first", ExtraValueTag::Utf8)][..])
    );
    assert_eq!(rows[1].status, Some(201));
    assert_eq!(rows[1].route.as_deref(), Some("/after-hot-unwind"));
    assert_eq!(
        rows[1].extra.as_deref(),
        Some(&[ex("tag", "second", ExtraValueTag::Utf8)][..])
    );

    drop(batches);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), 1);
}

#[test]
fn combined_recorder_and_tap_headroom_protects_last_tile_even_with_cloned_column() {
    #[derive(Clone, Copy, Debug)]
    enum OptionalRetention {
        Nothing,
        FirstLease,
        ClonedColumnLeaseDropped,
    }

    let run_case = |mode: OptionalRetention| {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 3, 3, DeliveryPolicy::Observability);
        let cfg = SoaFlightRecorderConfig {
            pre_trigger_tiles: 8,
            post_trigger_tiles: 0,
            error_level_threshold: LEVEL_ERROR,
            latency_threshold: None,
        };

        let (tap_tx, tap_rx) = batch_tap(4);
        let required_errors = Arc::new(AtomicUsize::new(0));
        let req_err_bg = Arc::clone(&required_errors);

        let mut recorder = SoaFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            cfg,
            headroom_batch_tap(
                Arc::clone(&pool),
                1,
                move |batch: Arc<RecordBatch>| {
                    let rows = decode_batches(&[(*batch).clone()]);
                    let errs = rows.iter().filter(|r| r.level == LEVEL_ERROR).count();
                    req_err_bg.fetch_add(errs, Ordering::Relaxed);
                    // Required callback immediately releases `batch`.
                },
                tap_tx,
            ),
        )
        .with_pool_write_headroom(1);

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);

        // 1. Flush first error into the tap.
        dispatcher::with_default(&dispatch, || {
            tracing::error!(status = 500_u64, route = "/err1");
        });
        pool.flush_all();
        while let Some(tile) = pool.try_recv_tile() {
            recorder.on_tile(tile);
        }

        let first_lease = tap_rx
            .try_recv()
            .expect("first error batch must be tapped while 2 writable tiles remain");

        let mut held_lease: Option<BatchTapLease> = None;
        let mut held_col: Option<ArrayRef> = None;
        match mode {
            OptionalRetention::Nothing => {
                drop(first_lease);
                assert_eq!(pool.in_flight_batches(), 0);
                assert_eq!(pool.free_tiles(), 3);
            }
            OptionalRetention::FirstLease => {
                held_lease = Some(first_lease);
                assert_eq!(pool.in_flight_batches(), 1);
                assert_eq!(pool.free_tiles(), 2);
            }
            OptionalRetention::ClonedColumnLeaseDropped => {
                let col = Arc::clone(first_lease.column_by_name("stamp").unwrap());
                drop(first_lease);
                held_col = Some(col);
                assert!(
                    tap_rx.try_recv().is_err(),
                    "no extra tap leases should be queued"
                );
                assert_eq!(
                    pool.in_flight_batches(),
                    1,
                    "cloned ArrayRef must still keep TileGuard pinned"
                );
                assert_eq!(pool.free_tiles(), 2);
            }
        }

        // 2. Emit and consume two full healthy tiles.
        dispatcher::with_default(&dispatch, || {
            for _tile_idx in 0..2 {
                for _ in 0..TILE_ROWS {
                    tracing::info!(status = 200_u64);
                }
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }

            // Dynamic single-owner headroom MUST preserve at least 1 writable tile!
            assert!(
                pool.available_write_tiles() >= 1,
                "mode={mode:?}: expected >= 1 writable tile before 2nd error, got free={}",
                pool.free_tiles()
            );

            // 3. Emit second error.
            tracing::error!(status = 503_u64, route = "/err2");
        });

        pool.flush_all();
        while let Some(tile) = pool.try_recv_tile() {
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();

        assert_eq!(
            stats.triggers_fired, 2,
            "mode={mode:?}: expected 2 triggers, got {stats:?}"
        );
        assert_eq!(
            pool.dropped_events(),
            0,
            "mode={mode:?}: expected 0 drops, got {}",
            pool.dropped_events()
        );
        assert_eq!(
            required_errors.load(Ordering::Relaxed),
            2,
            "mode={mode:?}: required callback must receive both errors"
        );

        // Drain any remaining tapped batches and release optional handles.
        while tap_rx.try_recv().is_ok() {}
        drop(held_lease);
        drop(held_col);
        drop(tap_rx);

        assert_eq!(pool.in_flight_batches(), 0, "mode={mode:?}: all tiles must unpin");
        assert_eq!(pool.free_tiles(), 3, "mode={mode:?}: all 3 tiles must recycle");
    };

    run_case(OptionalRetention::Nothing);
    run_case(OptionalRetention::FirstLease);
    run_case(OptionalRetention::ClonedColumnLeaseDropped);
}

#[test]
fn cross_pool_tile_rejected_without_corrupting_credits_or_sites() {
    let pool_a = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    let pool_b = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    assert_ne!(pool_a.pool_id(), pool_b.pool_id());

    // Register two distinct labels at the exact same local site index 0.
    let charge_site = pool_a.register_direct_site("billing", "charge", LEVEL_INFO);
    let refund_site = pool_b.register_direct_site("billing", "refund", LEVEL_INFO);
    assert_eq!(charge_site, 0);
    assert_eq!(refund_site, 0);

    pool_a
        .emit_row(1, 10, 0, Kind::Event, LEVEL_INFO, charge_site, false, |w| {
            w.set_status(200);
        })
        .expect("pool_a emit");
    pool_b
        .emit_row(2, 20, 0, Kind::Event, LEVEL_INFO, refund_site, false, |w| {
            w.set_status(201);
        })
        .expect("pool_b emit");

    pool_a.flush_all();
    pool_b.flush_all();

    let tile_a = pool_a.try_recv_tile().expect("pool_a sealed tile");
    let tile_b = pool_b.try_recv_tile().expect("pool_b sealed tile");
    assert_eq!(tile_a.pool_id(), pool_a.pool_id());
    assert_eq!(tile_b.pool_id(), pool_b.pool_id());
    assert_eq!(pool_a.free_tiles(), 0);
    assert_eq!(pool_a.allocated_tiles(), 1);
    assert_eq!(pool_b.free_tiles(), 0);
    assert_eq!(pool_b.allocated_tiles(), 1);

    let mut conv_a = SoaTileArrowConverter::new(Arc::clone(&pool_a), ClockCalibration::identity(0));
    let mut conv_b = SoaTileArrowConverter::new(Arc::clone(&pool_b), ClockCalibration::identity(0));

    // Passing pool B's `refund` tile to pool A's converter MUST be rejected
    // before interpreting sites or recycling into pool A.
    let err = conv_a
        .try_convert(tile_b)
        .expect_err("cross-pool tile must be rejected by try_convert");
    assert_eq!(err.expected_pool_id, pool_a.pool_id());
    assert_eq!(err.actual_pool_id, pool_b.pool_id());
    assert_eq!(conv_a.total_batches(), 0);
    assert_eq!(pool_a.free_tiles(), 0, "pool A must remain 0 free / 1 allocated");
    assert_eq!(pool_a.allocated_tiles(), 1);
    assert_eq!(pool_a.in_flight_batches(), 0);

    // Direct healthy-tile return into the wrong pool must also fail cleanly.
    let err2 = pool_a
        .try_return_healthy_tile(err.tile)
        .expect_err("cross-pool tile must be rejected by try_return_healthy_tile");
    assert_eq!(pool_a.free_tiles(), 0);
    assert_eq!(pool_a.allocated_tiles(), 1);

    // Returning/converting each tile with its own originating pool succeeds with
    // exact callsite labels and credit accounting.
    let batch_b = conv_b.try_convert(err2.tile).expect("pool B converts own tile");
    let rows_b = decode_batches(&[batch_b]);
    assert_eq!(rows_b.len(), 1);
    assert_eq!(rows_b[0].callsite, "billing::refund");
    assert_eq!(rows_b[0].status, Some(201));
    assert_eq!(pool_b.in_flight_batches(), 0);
    assert_eq!(pool_b.free_tiles(), 1);
    assert_eq!(pool_b.allocated_tiles(), 1);

    let batch_a = conv_a.try_convert(tile_a).expect("pool A converts own tile");
    let rows_a = decode_batches(&[batch_a]);
    assert_eq!(rows_a.len(), 1);
    assert_eq!(rows_a[0].callsite, "billing::charge");
    assert_eq!(rows_a[0].status, Some(200));
    assert_eq!(pool_a.in_flight_batches(), 0);
    assert_eq!(pool_a.free_tiles(), 1);
    assert_eq!(pool_a.allocated_tiles(), 1);
}

#[test]
fn typed_extra_preserves_control_characters_verbatim() {
    struct RawCtrlDebug;
    impl fmt::Debug for RawCtrlDebug {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a\u{0001}b")
        }
    }

    reset_thread_state();
    let pool = SoaTilePool::new(1, 4, 4, DeliveryPolicy::Authoritative);
    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
    let dispatch = dispatcher::Dispatch::new(subscriber);

    let ctrl_str = "a\u{0001}b";
    let nul_str = "nul\u{0000}end";
    let low_ctrls = "\u{0007}\u{0008}\u{000b}\u{000c}\u{001f}";
    let std_esc = "\n\r\t\"\\";

    dispatcher::with_default(&dispatch, || {
        tracing::info!(
            ctrl = ctrl_str,
            nul = nul_str,
            low = low_ctrls,
            std_esc = std_esc,
            dbg_ctrl = ?RawCtrlDebug,
        );
    });

    pool.flush_and_close();
    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
    let tile = pool.recv_tile().expect("tile present");
    let batch = converter.convert(tile);
    let rows = decode_batches(&[batch]);
    assert_eq!(rows.len(), 1);

    let extra = rows[0]
        .extra
        .as_deref()
        .expect("typed extra must be present");
    assert_eq!(
        extra,
        &[
            ex("ctrl", ctrl_str, ExtraValueTag::Utf8),
            ex("nul", nul_str, ExtraValueTag::Utf8),
            ex("low", low_ctrls, ExtraValueTag::Utf8),
            ex("std_esc", std_esc, ExtraValueTag::Utf8),
            ex("dbg_ctrl", "a\u{0001}b", ExtraValueTag::Utf8),
        ]
    );
}

#[test]
fn quiet_lane0_recovers_parent_across_all_three_publication_orders() {
    #[derive(Clone, Copy, Debug)]
    enum PubOrder {
        ProcessBeforeClose,
        CloseFirst,
        RotateZeroAgeFirst,
    }

    let run_order = |order: PubOrder| {
        let pool = SoaTilePool::new(2, 16, 16, DeliveryPolicy::Observability);
        let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let batches_bg = Arc::clone(&batches);
        let mut recorder = SoaFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            SoaFlightRecorderConfig::default(),
            move |b| batches_bg.lock().unwrap().push(b),
        )
        .with_pool_trigger_sweep();

        let pool_tx = Arc::clone(&pool);
        let emitter = thread::spawn(move || {
            reset_thread_state();
            let subscriber = SoaTracingSubscriber::new(pool_tx, NoClock, true);
            let dispatch = dispatcher::Dispatch::new(subscriber);
            dispatcher::with_default(&dispatch, || {
                #[cfg(target_os = "linux")]
                let pin = |cpu: usize| {
                    if num_logical_cpus() >= 2 {
                        cpu_probe::pin_current_thread(&[cpu]).expect("pin emitter thread to CPU");
                        assert_eq!(cpu_probe::current_cpu_id(), cpu);
                    }
                };

                #[cfg(target_os = "linux")]
                pin(1);
                let request = tracing::info_span!("request", route = "/checkout");

                #[cfg(target_os = "linux")]
                pin(0);
                tracing::error!(parent: &request, status = 503_u64);
                for _ in 1..3 * TILE_ROWS {
                    tracing::info!(parent: None, status = 200_u64);
                }

                #[cfg(target_os = "linux")]
                pin(1);
                drop(request);
            });
        });
        emitter.join().expect("emitter thread panicked");

        match order {
            PubOrder::ProcessBeforeClose => {
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
                pool.flush_and_close();
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
            PubOrder::CloseFirst => {
                pool.flush_and_close();
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
            PubOrder::RotateZeroAgeFirst => {
                pool.rotate_aged_tiles(Duration::ZERO);
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
                pool.flush_and_close();
                while let Some(tile) = pool.try_recv_tile() {
                    recorder.on_tile(tile);
                }
            }
        }

        let stats = recorder.finish();

        assert_eq!(pool.dropped_events(), 0, "order={order:?}: expected 0 drops");
        assert_eq!(stats.triggers_fired, 1, "order={order:?}: expected 1 trigger");
        assert_eq!(
            stats.total_rows_ingested,
            (3 * TILE_ROWS + 2) as u64,
            "order={order:?}: expected all 3,074 rows ingested"
        );
        assert_eq!(
            stats.unresolved_parent_links, 0,
            "order={order:?}: expected 0 unresolved parent links"
        );

        let emitted = batches.lock().unwrap();
        let rows = decode_batches(&emitted);
        let open_rows: Vec<&DecodedRow> = rows
            .iter()
            .filter(|r| r.kind == Kind::Open as u8)
            .collect();
        let open_stamps: HashSet<u64> = open_rows.iter().map(|r| r.stamp).collect();
        let error_rows: Vec<&DecodedRow> = rows.iter().filter(|r| r.level == LEVEL_ERROR).collect();

        assert_eq!(error_rows.len(), 1, "order={order:?}: expected 1 exported ERROR");
        let err = error_rows[0];
        assert_eq!(err.status, Some(503));
        assert_ne!(err.related, 0);
        assert!(
            open_stamps.contains(&err.related),
            "order={order:?}: ERROR parent Open stamp {} missing from exported batches",
            err.related
        );
        let parent_open = open_rows
            .iter()
            .find(|r| r.stamp == err.related)
            .expect("parent Open row must be present");
        assert_eq!(parent_open.route.as_deref(), Some("/checkout"));

        #[cfg(target_os = "linux")]
        if num_logical_cpus() >= 2 {
            match order {
                PubOrder::ProcessBeforeClose => {
                    assert!(
                        stats.quiet_sweep_tiles >= 1,
                        "ProcessBeforeClose should sweep quiet CPU 1 slot"
                    );
                }
                PubOrder::CloseFirst | PubOrder::RotateZeroAgeFirst => {
                    assert!(
                        stats.resolved_late_parent_tiles >= 1,
                        "order={order:?}: expected late parent tile resolution from ready_queue"
                    );
                }
            }
        }

        drop(emitted);
        batches.lock().unwrap().clear();
        assert_eq!(pool.in_flight_batches(), 0);
    };

    run_order(PubOrder::ProcessBeforeClose);
    run_order(PubOrder::CloseFirst);
    run_order(PubOrder::RotateZeroAgeFirst);
}

#[test]
fn custom_column_schema_and_envelope_only_tiles() {
    // 1. Envelope-only (`&[]` promoted columns) + typed `extra` + SoaFlightRecorder without `latency_us`.
    {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[],
            1,
            4,
            CapacityMode::Capped(4),
            DeliveryPolicy::Authoritative,
        );
        assert!(pool.columns().is_empty());
        assert_eq!(pool.schema().fields().len(), 7); // 6 envelope + extra

        let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let batches_bg = Arc::clone(&batches);
        let mut recorder = SoaFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            SoaFlightRecorderConfig {
                pre_trigger_tiles: 2,
                post_trigger_tiles: 0,
                error_level_threshold: LEVEL_ERROR,
                latency_threshold: Some(100), // absent latency_us column must not panic!
            },
            move |b| batches_bg.lock().unwrap().push(b),
        );

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            tracing::info!(pos = 3_i64, cnt = 3_u64, note = "a\u{0001}b");
            tracing::error!(status = 503_u64, ok = false);
        });

        pool.flush_and_close();
        while let Some(tile) = pool.recv_tile() {
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(stats.metrics.error_events, 1);
        assert_eq!(stats.metrics.latency_samples, 0);

        let emitted = batches.lock().unwrap();
        assert_eq!(emitted.len(), 1);
        let batch = &emitted[0];
        assert_eq!(batch.num_columns(), 7);
        assert_eq!(batch.num_rows(), 2);
        let extra = batch.column_by_name("extra").unwrap();
        assert_eq!(
            decode_extra_row(extra, 0),
            vec![
                ("pos", "3", ExtraValueTag::I64),
                ("cnt", "3", ExtraValueTag::U64),
                ("note", "a\u{0001}b", ExtraValueTag::Utf8),
            ]
        );
        assert_eq!(
            decode_extra_row(extra, 1),
            vec![
                ("status", "503", ExtraValueTag::U64),
                ("ok", "false", ExtraValueTag::Bool),
            ]
        );
        drop(emitted);
        batches.lock().unwrap().clear();
        assert_eq!(pool.in_flight_batches(), 0);
    }

    // 2. Custom `[SoaColumnSpec::i64("delta"), SoaColumnSpec::f64("ratio")]` schema
    //    verifying exact Arrow column types + `I64(3)` vs `U64(3)` preservation.
    {
        reset_thread_state();
        let custom_cols = [SoaColumnSpec::i64("delta"), SoaColumnSpec::f64("ratio")];
        let pool = SoaTilePool::with_columns(
            &custom_cols,
            1,
            4,
            CapacityMode::Capped(4),
            DeliveryPolicy::Authoritative,
        );
        assert_eq!(pool.columns(), &custom_cols);
        assert_eq!(pool.schema().fields().len(), 9); // 6 envelope + delta + ratio + extra

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            tracing::info!(delta = -42_i64, ratio = 0.75_f64, pos = 3_i64, cnt = 3_u64);
            // Mismatched types on promoted columns route losslessly into `extra`.
            tracing::info!(delta = "not_an_int", ratio = 12_u64, pos = 3_i64, cnt = 3_u64);
        });

        pool.flush_and_close();
        let mut converter =
            SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let tile = pool.recv_tile().expect("tile present");
        let batch = converter.convert(tile);

        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 9);
        assert!(batch.column_by_name("status").is_none());

        let delta = batch
            .column_by_name("delta")
            .unwrap()
            .as_primitive::<Int64Type>();
        let ratio = batch
            .column_by_name("ratio")
            .unwrap()
            .as_primitive::<Float64Type>();
        let extra = batch.column_by_name("extra").unwrap();

        assert!(!delta.is_null(0));
        assert_eq!(delta.value(0), -42);
        assert!(!ratio.is_null(0));
        assert_eq!(ratio.value(0), 0.75);
        assert_eq!(
            decode_extra_row(extra, 0),
            vec![
                ("pos", "3", ExtraValueTag::I64),
                ("cnt", "3", ExtraValueTag::U64),
            ]
        );

        assert!(delta.is_null(1));
        assert!(ratio.is_null(1));
        assert_eq!(
            decode_extra_row(extra, 1),
            vec![
                ("delta", "not_an_int", ExtraValueTag::Utf8),
                ("ratio", "12", ExtraValueTag::U64),
                ("pos", "3", ExtraValueTag::I64),
                ("cnt", "3", ExtraValueTag::U64),
            ]
        );

        drop(batch);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }
}

#[test]
fn drop_unknowns_extra_policy_skips_extras_and_emits_null_extra_column() {
    let run_case = |use_layer: bool| {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 4, 4, DeliveryPolicy::Authoritative);

        let emit = || {
            tracing::info!(
                status = 200_u64,
                latency_us = 55_u64,
                ok = true,
                route = "/fast",
                user = "alice",
                region = "us-east",
                retries = 4_u64,
                note = "should-be-dropped",
            );
            // Type mismatch on promoted `status` must ALSO be dropped under `DropUnknowns`.
            tracing::info!(
                status = -3_i64,
                latency_us = 10_u64,
                ok = false,
                extra_only = "dropped",
            );
        };

        if use_layer {
            let layer = SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)
                .with_extra_policy::<DropUnknowns>();
            let subscriber = tracing_subscriber::registry().with(layer);
            let dispatch = dispatcher::Dispatch::new(subscriber);
            dispatcher::with_default(&dispatch, emit);
        } else {
            let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true)
                .with_extra_policy::<DropUnknowns>();
            let dispatch = dispatcher::Dispatch::new(subscriber);
            dispatcher::with_default(&dispatch, emit);
        }

        pool.flush_and_close();
        let mut converter =
            SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let tile = pool.recv_tile().expect("tile present");
        let batch = converter.convert(tile);

        assert_eq!(batch.num_rows(), 2);
        let extra_col = batch.column_by_name("extra").unwrap();
        assert_eq!(
            extra_col.null_count(),
            batch.num_rows(),
            "DropUnknowns must emit an all-null extra column"
        );
        assert!(decode_extra_row(extra_col, 0).is_empty());
        assert!(decode_extra_row(extra_col, 1).is_empty());

        let rows = decode_batches(&[batch]);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].status, Some(200));
        assert_eq!(rows[0].latency_us, Some(55));
        assert_eq!(rows[0].ok, Some(true));
        assert_eq!(rows[0].route.as_deref(), Some("/fast"));
        assert_eq!(rows[0].user.as_deref(), Some("alice"));
        assert_eq!(rows[0].extra, None);

        assert_eq!(rows[1].status, None);
        assert_eq!(rows[1].latency_us, Some(10));
        assert_eq!(rows[1].ok, Some(false));
        assert_eq!(rows[1].extra, None);

        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    };

    run_case(false);
    run_case(true);
}

fn parse_cpu_list(list: &str) -> Option<Vec<usize>> {
    let mut cpus = Vec::new();
    for part in list.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        match part.split_once('-') {
            Some((lo, hi)) => {
                let lo = lo.trim().parse::<usize>().ok()?;
                let hi = hi.trim().parse::<usize>().ok()?;
                if lo > hi {
                    return None;
                }
                cpus.extend(lo..=hi);
            }
            None => cpus.push(part.parse::<usize>().ok()?),
        }
    }
    if cpus.is_empty() {
        return None;
    }
    cpus.sort_unstable();
    cpus.dedup();
    Some(cpus)
}

struct TestAffinityGuard {
    original: Vec<usize>,
}

impl TestAffinityGuard {
    fn capture() -> Self {
        #[cfg(target_os = "linux")]
        if let Ok(status) = std::fs::read_to_string("/proc/thread-self/status")
            && let Some(line) = status
                .lines()
                .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
            && let Some(cpus) = parse_cpu_list(line)
        {
            return Self { original: cpus };
        }
        Self {
            original: (0..num_logical_cpus()).collect(),
        }
    }

    fn available_cpus(&self) -> &[usize] {
        &self.original
    }

    fn pin_to(&self, cpu: usize) {
        cpu_probe::pin_current_thread(&[cpu]).expect("pin_current_thread failed");
    }
}

impl Drop for TestAffinityGuard {
    fn drop(&mut self) {
        if !self.original.is_empty() {
            let _ = cpu_probe::pin_current_thread(&self.original);
        }
    }
}

#[test]
fn pinned_optional_array_does_not_stop_other_cpu() {
    const WAIT: Duration = Duration::from_secs(1);
    let g = TestAffinityGuard::capture();
    let [a, b, ..] = g.available_cpus() else {
        panic!("pinned_optional_array_does_not_stop_other_cpu requires at least two allowed CPUs");
    };
    let (a, b) = (*a, *b);

    // Slots are indexed by cpu_id % slots. Use distinct slots even on sparse cpusets.
    let p = SoaTilePool::new(b + 1, 2, 2, DeliveryPolicy::Authoritative);
    let (tx, rx) = batch_tap(1);
    let h = spawn_arrow_consumer(
        Arc::clone(&p),
        ClockCalibration::identity(0),
        headroom_batch_tap(Arc::clone(&p), 1, drop, tx),
    );
    let d = dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&p), NoClock, true));

    g.pin_to(a);
    dispatcher::with_default(&d, || tracing::info!(status = 1_u64));
    p.flush_all();

    // Hold a cloned optional Arrow column (keeping tile 1 pinned in `in_flight_batches`)
    // while dropping the BatchTapLease so `rx.in_flight() == 0`.
    let column = rx.recv_timeout(WAIT).expect("first batch tapped").column(0).clone();
    assert_eq!(rx.in_flight(), 0);
    assert_eq!(p.in_flight_batches(), 1);

    // Leave a quiet partial tile on CPU `a`.
    dispatcher::with_default(&d, || tracing::info!(status = 2_u64));

    // A writer on CPU `b` must rotate CPU `a`'s quiet partial automatically via
    // credit relief and proceed without external rotation while `column` remains pinned.
    let (done, finish) = mpsc::channel();
    let writer = thread::spawn(move || {
        cpu_probe::pin_current_thread(&[b]).expect("pin writer to CPU b");
        dispatcher::with_default(&d, || tracing::info!(status = 3_u64));
        done.send(()).unwrap();
    });

    let progress = finish.recv_timeout(WAIT);
    let waiters = p.credit_waiter_count();
    if progress.is_err() {
        p.rotate_aged_tiles(Duration::ZERO);
        finish.recv_timeout(WAIT).unwrap();
    }
    writer.join().expect("writer thread panicked");
    p.flush_and_close();
    assert_eq!(h.join().expect("consumer panicked").total_rows, 3);
    drop(column);
    assert_eq!(p.in_flight_batches(), 0);
    assert_eq!(p.free_tiles(), 2);
    assert_eq!(p.dropped_events(), 0);
    assert!(
        progress.is_ok(),
        "writer on CPU b stalled behind pinned optional array (waiters={waiters})"
    );
}

struct PausedFormatter(Arc<Barrier>, Arc<Barrier>);
impl fmt::Debug for PausedFormatter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.wait();
        self.1.wait();
        f.write_str("ready")
    }
}

#[test]
fn slow_formatter_does_not_block_unrelated_peer_with_spares() {
    const WAIT: Duration = Duration::from_secs(1);

    // 1. Uncapped Observability with 1 CPU slot and 3 spare tiles: peer writes
    //    into a spare tile immediately without blocking on the paused formatter.
    {
        let p = SoaTilePool::new_uncapped(1, 4, DeliveryPolicy::Observability);
        let d = dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&p), NoClock, true));
        let d1 = d.clone();
        let enter = Arc::new(Barrier::new(2));
        let leave = Arc::new(Barrier::new(2));
        let pause = PausedFormatter(Arc::clone(&enter), Arc::clone(&leave));

        let first = thread::spawn(move || {
            dispatcher::with_default(&d1, || {
                tracing::info!(status = 1_u64);
                tracing::info!(name = ?pause);
            });
        });
        enter.wait();

        let (tx, rx) = mpsc::channel();
        let peer = thread::spawn(move || {
            dispatcher::with_default(&d, || {
                tracing::info!(status = 2_u64);
                tx.send(()).unwrap();
            });
        });

        let progress = rx.recv_timeout(WAIT);
        let spare = p.free_tiles();
        leave.wait();
        first.join().expect("first writer panicked");
        peer.join().expect("peer writer panicked");

        p.flush_and_close();
        let mut seen = 0usize;
        while let Some(tile) = p.recv_tile() {
            seen += tile.len();
            p.return_healthy_tile(tile);
        }
        assert!(
            progress.is_ok(),
            "peer waited for paused formatter with {spare} spare tiles"
        );
        assert_eq!(seen as u64 + p.dropped_events(), 3);
        assert_eq!(p.dropped_events(), 0, "spares available must absorb peer emit cleanly");
    }

    // 2. Capped(1) Observability with 0 spare tiles: peer still returns promptly
    //    with an explicit accounted refusal (`dropped_events == 1`) instead of blocking.
    {
        let p = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
        let d = dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&p), NoClock, true));
        let d1 = d.clone();
        let enter = Arc::new(Barrier::new(2));
        let leave = Arc::new(Barrier::new(2));
        let pause = PausedFormatter(Arc::clone(&enter), Arc::clone(&leave));

        let first = thread::spawn(move || {
            dispatcher::with_default(&d1, || {
                tracing::info!(status = 1_u64);
                tracing::info!(name = ?pause);
            });
        });
        enter.wait();

        let (tx, rx) = mpsc::channel();
        let peer = thread::spawn(move || {
            dispatcher::with_default(&d, || {
                tracing::info!(status = 2_u64);
                tx.send(()).unwrap();
            });
        });

        let progress = rx.recv_timeout(WAIT);
        leave.wait();
        first.join().expect("first writer panicked");
        peer.join().expect("peer writer panicked");

        p.flush_and_close();
        let mut seen = 0usize;
        while let Some(tile) = p.recv_tile() {
            seen += tile.len();
            p.return_healthy_tile(tile);
        }
        assert!(
            progress.is_ok(),
            "Observability peer blocked on paused formatter even with 0 spares"
        );
        assert_eq!(seen as u64 + p.dropped_events(), 3);
        assert_eq!(p.dropped_events(), 1);
    }
}

#[test]
fn cancelled_read_drop_and_unwind_return_tile_capacity() {
    const WAIT: Duration = Duration::from_secs(1);

    // 1. Ordinary `drop()` of a raw read tile on a 1-tile Observability budget.
    {
        let p = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
        tracing::subscriber::with_default(
            SoaTracingSubscriber::new(Arc::clone(&p), NoClock, true),
            || {
                tracing::info!(status = 200_u64);
                p.flush_all();
                let tile = p.try_recv_tile().expect("first tile ready");
                assert_eq!(p.allocated_tiles(), 1);
                assert_eq!(p.available_write_tiles(), 0);
                drop(tile);
                assert_eq!(p.allocated_tiles(), 0);
                assert_eq!(p.available_write_tiles(), 1);
                tracing::info!(status = 201_u64);
            },
        );
        p.flush_and_close();
        assert_eq!(p.dropped_events(), 0);
        let tile = p.try_recv_tile().expect("second tile delivered after drop");
        assert_eq!(tile.len(), 1);
        p.return_healthy_tile(tile);
        assert_eq!(p.free_tiles(), 1);
        assert_eq!(p.allocated_tiles(), 1);
    }

    // 2. Stack unwind (`panic!`) while holding a raw read tile on a 1-tile budget.
    {
        let p = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
        tracing::subscriber::with_default(
            SoaTracingSubscriber::new(Arc::clone(&p), NoClock, true),
            || {
                tracing::info!(status = 300_u64);
                p.flush_all();
                let tile = p.try_recv_tile().expect("first tile ready");
                let res = panic::catch_unwind(AssertUnwindSafe(move || {
                    let _held = tile;
                    panic!("simulated reader unwind");
                }));
                assert!(res.is_err());
                assert_eq!(p.allocated_tiles(), 0);
                assert_eq!(p.available_write_tiles(), 1);
                tracing::info!(status = 301_u64);
            },
        );
        p.flush_and_close();
        assert_eq!(p.dropped_events(), 0);
        let tile = p.try_recv_tile().expect("second tile delivered after unwind");
        assert_eq!(tile.len(), 1);
        p.return_healthy_tile(tile);
        assert_eq!(p.free_tiles(), 1);
        assert_eq!(p.allocated_tiles(), 1);
    }

    // 3. Dropping a raw read tile wakes a parked Authoritative writer immediately.
    {
        let p = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Authoritative);
        let d = dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&p), NoClock, true));
        dispatcher::with_default(&d, || tracing::info!(status = 400_u64));
        p.flush_all();
        let tile = p.try_recv_tile().expect("first tile ready");

        let (done, finish) = mpsc::channel();
        let writer = thread::spawn(move || {
            dispatcher::with_default(&d, || tracing::info!(status = 401_u64));
            done.send(()).unwrap();
        });

        let deadline = Instant::now() + WAIT;
        while p.credit_waiter_count() == 0 && Instant::now() < deadline {
            thread::yield_now();
        }
        assert_eq!(p.credit_waiter_count(), 1);

        drop(tile);
        finish
            .recv_timeout(WAIT)
            .expect("dropping raw read tile must wake parked Authoritative writer");
        writer.join().expect("writer thread panicked");

        p.flush_and_close();
        assert_eq!(p.dropped_events(), 0);
        let tile2 = p.try_recv_tile().expect("second tile delivered");
        assert_eq!(tile2.len(), 1);
        p.return_healthy_tile(tile2);
    }
}

fn drain_pool_batches(pool: &Arc<SoaTilePool>) -> Vec<RecordBatch> {
    pool.flush_and_close();
    let mut conv = SoaTileArrowConverter::new(Arc::clone(pool), ClockCalibration::identity(0));
    let mut batches = Vec::new();
    while let Some(tile) = pool.recv_tile() {
        batches.push(conv.convert(tile));
    }
    assert_eq!(pool.dropped_events(), 0);
    batches
}

#[test]
fn moved_uncloned_span_entered_before_record_preserves_both_updates() {
    for use_layer in [false, true] {
        reset_thread_state();
        let pool = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("status")],
            1,
            8,
            CapacityMode::Capped(8),
            DeliveryPolicy::Authoritative,
        );
        let dispatch = if use_layer {
            dispatcher::Dispatch::new(
                tracing_subscriber::registry()
                    .with(SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)),
            )
        } else {
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true))
        };

        let span = dispatcher::with_default(&dispatch, || {
            tracing::info_span!("checkout", stage = tracing::field::Empty)
        });
        thread::scope(|scope| {
            let d = dispatch.clone();
            scope.spawn(move || {
                reset_thread_state();
                dispatcher::with_default(&d, || {
                    let _enter = span.enter();
                    assert_eq!(
                        tracing::Span::current().metadata().map(|m| m.name()),
                        Some("checkout")
                    );
                    tracing::Span::current().record("stage", "via_current");
                    span.record("stage", "via_handle");
                    drop(_enter);
                    drop(span);
                });
                reset_thread_state();
            });
        });
        drop(dispatch);

        let batches = drain_pool_batches(&pool);
        let mut open_stamp = None;
        let mut stages = Vec::new();
        let mut seen_kinds = Vec::new();
        for batch in &batches {
            let stamps = batch.column_by_name("stamp").unwrap().as_primitive::<UInt64Type>();
            let related = batch.column_by_name("related").unwrap().as_primitive::<UInt64Type>();
            let kinds = batch.column_by_name("kind").unwrap().as_primitive::<UInt8Type>();
            let cs = batch.column_by_name("callsite").unwrap().as_dictionary::<UInt16Type>();
            let cs_vals = cs.values().as_string::<i32>();
            let extra = batch.column_by_name("extra").unwrap();
            for row in 0..batch.num_rows() {
                let label = cs_vals.value(usize::from(cs.keys().value(row)));
                assert!(
                    label.ends_with("::checkout"),
                    "use_layer={use_layer}: expected checkout callsite, got {label}"
                );
                let k = kinds.value(row);
                seen_kinds.push(k);
                if k == Kind::Open as u8 {
                    open_stamp = Some(stamps.value(row));
                } else if k == Kind::Record as u8 {
                    assert_eq!(Some(related.value(row)), open_stamp);
                    for (key, val, tag) in decode_extra_row(extra, row) {
                        if key == "stage" {
                            assert_eq!(tag, ExtraValueTag::Utf8);
                            stages.push(val.to_owned());
                        }
                    }
                }
            }
        }
        assert_eq!(stages, vec!["via_current", "via_handle"], "use_layer={use_layer}");
        assert!(seen_kinds.contains(&(Kind::Enter as u8)));
        assert!(seen_kinds.contains(&(Kind::Exit as u8)));
        assert!(seen_kinds.contains(&(Kind::Close as u8)));
    }
}

#[test]
fn int_policy_strict_preserves_signed_and_widen_promotes_non_negative() {
    for use_layer in [false, true] {
        // 1. Default `StrictInts`: positive `status = 3_i64` leaves U64 column NULL and
        //    spills `(status, "3", ExtraValueTag::I64)` into `extra`.
        {
            reset_thread_state();
            let pool = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
            let dispatch = if use_layer {
                dispatcher::Dispatch::new(
                    tracing_subscriber::registry()
                        .with(SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)),
                )
            } else {
                dispatcher::Dispatch::new(SoaTracingSubscriber::new(
                    Arc::clone(&pool),
                    NoClock,
                    true,
                ))
            };
            dispatcher::with_default(&dispatch, || {
                tracing::info!(status = 3_i64);
                tracing::info!(status = -5_i64);
                tracing::info!(status = 7_u64);
            });
            drop(dispatch);

            let rows = decode_batches(&drain_pool_batches(&pool));
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0].status, None);
            assert_eq!(
                rows[0].extra.as_deref(),
                Some(&[ex("status", "3", ExtraValueTag::I64)][..])
            );
            assert_eq!(rows[1].status, None);
            assert_eq!(
                rows[1].extra.as_deref(),
                Some(&[ex("status", "-5", ExtraValueTag::I64)][..])
            );
            assert_eq!(rows[2].status, Some(7));
            assert_eq!(rows[2].extra, None);
        }

        // 2. Opt-in `WidenNonNegativeI64`: `status = 3_i64` promotes to U64(3) while
        //    negative `status = -5_i64` still spills cleanly as I64(-5).
        {
            reset_thread_state();
            let pool = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
            let dispatch = if use_layer {
                dispatcher::Dispatch::new(
                    tracing_subscriber::registry().with(
                        SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)
                            .with_int_policy::<WidenNonNegativeI64>(),
                    ),
                )
            } else {
                dispatcher::Dispatch::new(
                    SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true)
                        .with_int_policy::<WidenNonNegativeI64>(),
                )
            };
            dispatcher::with_default(&dispatch, || {
                tracing::info!(status = 3_i64);
                tracing::info!(status = -5_i64);
                tracing::info!(status = 7_u64);
            });
            drop(dispatch);

            let rows = decode_batches(&drain_pool_batches(&pool));
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0].status, Some(3));
            assert_eq!(rows[0].extra, None);
            assert_eq!(rows[1].status, None);
            assert_eq!(
                rows[1].extra.as_deref(),
                Some(&[ex("status", "-5", ExtraValueTag::I64)][..])
            );
            assert_eq!(rows[2].status, Some(7));
            assert_eq!(rows[2].extra, None);
        }
    }
}

#[test]
fn repeated_promoted_key_and_mixed_fallback_preserve_order() {
    for use_layer in [false, true] {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
        let dispatch = if use_layer {
            dispatcher::Dispatch::new(
                tracing_subscriber::registry()
                    .with(SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)),
            )
        } else {
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true))
        };

        dispatcher::with_default(&dispatch, || {
            // Case 1: duplicate promoted u64 -> [U64(1), U64(2)]
            tracing::info!(status = 1_u64, status = 2_u64);
            // Case 2: promoted u64 then mismatched i64 -> [U64(1), I64(-3)]
            tracing::info!(status = 1_u64, status = -3_i64);
            // Case 3: mismatched i64 then promoted u64 -> both in extra -> [I64(-3), U64(1)]
            tracing::info!(status = -3_i64, status = 1_u64);
        });
        drop(dispatch);

        let rows = decode_batches(&drain_pool_batches(&pool));
        assert_eq!(rows.len(), 3);

        // Row 0: 1 in promoted column, 2 in extra -> decoded [U64(1), U64(2)].
        assert_eq!(rows[0].status, Some(1));
        assert_eq!(
            rows[0].extra.as_deref(),
            Some(&[ex("status", "2", ExtraValueTag::U64)][..])
        );

        // Row 1: 1 in promoted column, -3 in extra -> decoded [U64(1), I64(-3)].
        assert_eq!(rows[1].status, Some(1));
        assert_eq!(
            rows[1].extra.as_deref(),
            Some(&[ex("status", "-3", ExtraValueTag::I64)][..])
        );

        // Row 2: promoted column MUST stay NULL so -3 precedes 1 in extra -> [I64(-3), U64(1)].
        assert_eq!(rows[2].status, None);
        assert_eq!(
            rows[2].extra.as_deref(),
            Some(
                &[
                    ex("status", "-3", ExtraValueTag::I64),
                    ex("status", "1", ExtraValueTag::U64),
                ][..]
            )
        );
    }
}

#[test]
fn bytes_policy_captures_typed_bytes_and_drop_bytes_opts_out() {
    for use_layer in [false, true] {
        // 1. Default `CaptureBytes`: captures exact hex-encoded byte slice with ExtraValueTag::Bytes,
        //    and preserves occurrence order if a bytes value precedes a promoted value on the same key.
        {
            reset_thread_state();
            let pool = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
            let dispatch = if use_layer {
                dispatcher::Dispatch::new(
                    tracing_subscriber::registry()
                        .with(SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)),
                )
            } else {
                dispatcher::Dispatch::new(SoaTracingSubscriber::new(
                    Arc::clone(&pool),
                    NoClock,
                    true,
                ))
            };
            dispatcher::with_default(&dispatch, || {
                tracing::info!(bytes = &[1_u8, 2, 255][..]);
                tracing::info!(status = &[0x0a_u8, 0xff][..], status = 9_u64);
            });
            drop(dispatch);

            let rows = decode_batches(&drain_pool_batches(&pool));
            assert_eq!(rows.len(), 2);
            assert_eq!(
                rows[0].extra.as_deref(),
                Some(&[ex("bytes", "[01, 02, ff]", ExtraValueTag::Bytes)][..])
            );
            assert_eq!(rows[1].status, None);
            assert_eq!(
                rows[1].extra.as_deref(),
                Some(
                    &[
                        ex("status", "[0a, ff]", ExtraValueTag::Bytes),
                        ex("status", "9", ExtraValueTag::U64),
                    ][..]
                )
            );
        }

        // 2. Opt-out `DropBytes`: compiles away `record_bytes` while keeping other fields intact.
        {
            reset_thread_state();
            let pool = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
            let dispatch = if use_layer {
                dispatcher::Dispatch::new(
                    tracing_subscriber::registry().with(
                        SoaTracingLayer::new(Arc::clone(&pool), NoClock, true)
                            .with_bytes_policy::<DropBytes>(),
                    ),
                )
            } else {
                dispatcher::Dispatch::new(
                    SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true)
                        .with_bytes_policy::<DropBytes>(),
                )
            };
            dispatcher::with_default(&dispatch, || {
                tracing::info!(bytes = &[1_u8, 2, 255][..], status = 200_u64);
            });
            drop(dispatch);

            let rows = decode_batches(&drain_pool_batches(&pool));
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].status, Some(200));
            assert_eq!(rows[0].extra, None);
        }
    }
}

#[test]
fn application_column_origin_thread_allowed_while_envelope_names_rejected() {
    // 1. `origin_thread` is NOT a Column envelope column and MUST work as a promoted application column.
    reset_thread_state();
    let pool = SoaTilePool::with_columns(
        &[SoaColumnSpec::u64("origin_thread")],
        1,
        4,
        CapacityMode::Capped(4),
        DeliveryPolicy::Authoritative,
    );
    let dispatch =
        dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
    dispatcher::with_default(&dispatch, || {
        tracing::info!(origin_thread = 98_u64);
    });
    drop(dispatch);

    let batches = drain_pool_batches(&pool);
    assert_eq!(batches.len(), 1);
    let col = batches[0]
        .column_by_name("origin_thread")
        .expect("origin_thread application column must exist")
        .as_primitive::<UInt64Type>();
    assert_eq!(col.len(), 1);
    assert_eq!(col.value(0), 98);

    // 2. Column's own reserved envelope/extra names MUST be rejected.
    for reserved in [
        "timestamp",
        "stamp",
        "related",
        "kind",
        "level",
        "callsite",
        "extra",
    ] {
        let res = panic::catch_unwind(|| {
            let _ = SoaTilePool::with_columns(
                &[SoaColumnSpec::u64(reserved)],
                1,
                2,
                CapacityMode::Capped(2),
                DeliveryPolicy::Authoritative,
            );
        });
        assert!(res.is_err(), "reserved column `{reserved}` must be rejected");
    }

    // 3. Duplicate promoted column names MUST be rejected.
    let dup = panic::catch_unwind(|| {
        let _ = SoaTilePool::with_columns(
            &[SoaColumnSpec::u64("dup"), SoaColumnSpec::u64("dup")],
            1,
            2,
            CapacityMode::Capped(2),
            DeliveryPolicy::Authoritative,
        );
    });
    assert!(dup.is_err(), "duplicate promoted columns must be rejected");
}

#[test]
fn nested_incident_recovers_ancestor_and_reports_evicted_context() {
    // Part 1: Nested `root (CPU b) -> child (CPU a) -> ERROR (CPU a)` with 3 tiles of traffic
    // on CPU a; `root` sits on quiet CPU b and MUST be recovered via unresolved parent tracking
    // (`broken == 0`, `unresolved_parent_links == 0`).
    {
        let pool = SoaTilePool::new(2, 16, 16, DeliveryPolicy::Authoritative);
        let pool_tx = Arc::clone(&pool);
        let emitter = thread::spawn(move || {
            reset_thread_state();
            let dispatch =
                dispatcher::Dispatch::new(SoaTracingSubscriber::new(pool_tx, NoClock, true));
            dispatcher::with_default(&dispatch, || {
                #[cfg(target_os = "linux")]
                let pin = |cpu: usize| {
                    cpu_probe::pin_current_thread(&[cpu]).expect("pin emitter thread to CPU");
                    assert_eq!(cpu_probe::current_cpu_id(), cpu);
                };

                #[cfg(target_os = "linux")]
                pin(1);
                let root = tracing::info_span!(parent: None, "root");
                #[cfg(target_os = "linux")]
                pin(0);
                let child = tracing::info_span!(parent: &root, "child");
                tracing::error!(parent: &child, status = 503_u64);
                drop(child);
                for _ in 3..3 * TILE_ROWS {
                    tracing::info!(parent: None, status = 200_u64);
                }
                #[cfg(target_os = "linux")]
                pin(1);
                drop(root);
            });
        });
        emitter.join().expect("emitter thread panicked");

        pool.flush_and_close();
        let mut out = Vec::new();
        let mut recorder = SoaFlightRecorder::new(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            SoaFlightRecorderConfig::default(),
            |batch| out.push(batch),
        )
        .with_pool_trigger_sweep();
        while let Some(tile) = pool.recv_tile() {
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();
        assert_eq!(stats.total_rows_ingested, 3074);
        assert_eq!(stats.triggers_fired, 1);
        assert_eq!(pool.dropped_events(), 0);
        assert_eq!(stats.unresolved_parent_links, 0);

        let rows = decode_batches(&out);
        let open_stamps: HashSet<u64> = rows
            .iter()
            .filter(|r| r.kind == Kind::Open as u8)
            .map(|r| r.stamp)
            .collect();
        let broken = rows
            .iter()
            .filter(|r| r.related != 0 && !open_stamps.contains(&r.related))
            .count();
        assert_eq!(broken, 0, "root ancestor must be recovered for child");
    }

    // Part 2: When an ancestor `root` is genuinely evicted from a 1-tile pre-trigger window
    // BEFORE `child` and `ERROR` trigger on a later tile, `unresolved_parent_links` MUST be > 0.
    {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 16, 16, DeliveryPolicy::Authoritative);
        let dispatch =
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        dispatcher::with_default(&dispatch, || {
            let root = tracing::info_span!(parent: None, "evicted_root");
            // Fill 3 full healthy tiles so `evicted_root`'s tile is evicted from `pre_trigger_tiles = 1`.
            for _ in 0..3 * TILE_ROWS {
                tracing::info!(parent: None, status = 200_u64);
            }
            let child = tracing::info_span!(parent: &root, "child_after_eviction");
            tracing::error!(parent: &child, status = 503_u64);
            drop(child);
            drop(root);
        });
        drop(dispatch);

        pool.flush_and_close();
        let mut out = Vec::new();
        let cfg = SoaFlightRecorderConfig {
            pre_trigger_tiles: 1,
            post_trigger_tiles: 0,
            error_level_threshold: LEVEL_ERROR,
            latency_threshold: None,
        };
        let mut recorder =
            SoaFlightRecorder::new(Arc::clone(&pool), ClockCalibration::identity(0), cfg, |b| {
                out.push(b)
            });
        while let Some(tile) = pool.recv_tile() {
            recorder.on_tile(tile);
        }
        let stats = recorder.finish();
        assert_eq!(stats.triggers_fired, 1);
        assert!(
            stats.unresolved_parent_links >= 1,
            "evicted ancestor must be reported via unresolved_parent_links > 0, got {:?}",
            stats
        );
    }
}
