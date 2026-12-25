#![deny(unsafe_code)]

use arrow_array::{
    Array, ArrayRef, RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int64Type, UInt8Type, UInt16Type, UInt64Type},
};
use std::{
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
use trace_column::{
    BatchTapLease, CapacityMode, DeliveryPolicy, DropBytes, DropUnknowns, ExtraValueTag,
    LEVEL_ERROR, LEVEL_INFO, RecvTileResult, Refusal, SoaColumnSpec, SoaDirectSink,
    SoaTileArrowConverter, SoaTilePool, SoaTracingLayer, SoaTracingSubscriber, SoaWeaveSpan,
    TILE_ROWS, WidenNonNegativeI64, batch_tap, decode_extra_row, detach_record_batch,
    emit_direct_event, emit_direct_mixed, headroom_batch_tap, headroom_owned_batch_tap,
    reset_thread_state, spawn_arrow_consumer, with_local_soa_direct,
};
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

#[derive(Debug, PartialEq)]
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
    assert_eq!(
        ev.extra.as_deref(),
        Some(
            &[
                ex("region", "us-east", ExtraValueTag::Utf8),
                ex("retries", "3", ExtraValueTag::U64),
                ex("msg", "hello", ExtraValueTag::Utf8),
                ex("err", "CustomErr { code: 42 }", ExtraValueTag::Utf8),
            ][..]
        )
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
fn custom_column_schema_and_envelope_only_tiles() {
    // 1. Envelope-only via `SoaTilePool::envelope_only` (zero promoted columns).
    {
        reset_thread_state();
        let pool = SoaTilePool::envelope_only(
            1,
            4,
            CapacityMode::Capped(4),
            DeliveryPolicy::Authoritative,
        );
        assert!(pool.columns().is_empty());
        assert_eq!(pool.schema().fields().len(), 7); // 6 envelope + extra

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            tracing::info!(pos = 3_i64, cnt = 3_u64, note = "a\u{0001}b");
            tracing::error!(status = 503_u64, ok = false);
        });

        let batches = drain_pool_batches(&pool);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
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
        drop(batches);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }

    // 2. Custom `[I64, F64, Bool, Utf8]` promoted columns + typed fallback to `extra`.
    {
        reset_thread_state();
        let custom_cols = [
            SoaColumnSpec::i64("delta"),
            SoaColumnSpec::f64("ratio"),
            SoaColumnSpec::bool("cached"),
            SoaColumnSpec::utf8("tenant"),
        ];
        let pool = SoaTilePool::with_columns(
            &custom_cols,
            1,
            4,
            CapacityMode::Capped(4),
            DeliveryPolicy::Authoritative,
        );
        assert_eq!(pool.columns(), &custom_cols);
        assert_eq!(pool.schema().fields().len(), 11); // 6 envelope + 4 promoted + extra

        let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true);
        let dispatch = dispatcher::Dispatch::new(subscriber);
        dispatcher::with_default(&dispatch, || {
            tracing::info!(
                delta = -42_i64,
                ratio = 0.75_f64,
                cached = true,
                tenant = "acme",
                pos = 3_i64,
                cnt = 3_u64,
            );
            tracing::info!(
                delta = "not_an_int",
                ratio = 12_u64,
                cached = 1_u64,
                tenant = -5_i64,
                pos = 3_i64,
                cnt = 3_u64,
            );
        });

        let batches = drain_pool_batches(&pool);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 11);
        assert!(batch.column_by_name("status").is_none());

        let delta = batch.column_by_name("delta").unwrap().as_primitive::<Int64Type>();
        let ratio = batch.column_by_name("ratio").unwrap().as_primitive::<Float64Type>();
        let cached = batch.column_by_name("cached").unwrap().as_boolean();
        let tenant = batch.column_by_name("tenant").unwrap().as_string::<i32>();
        let extra = batch.column_by_name("extra").unwrap();

        assert_eq!(delta.value(0), -42);
        assert_eq!(ratio.value(0), 0.75);
        assert!(cached.value(0));
        assert_eq!(tenant.value(0), "acme");
        assert_eq!(
            decode_extra_row(extra, 0),
            vec![
                ("pos", "3", ExtraValueTag::I64),
                ("cnt", "3", ExtraValueTag::U64),
            ]
        );

        assert!(delta.is_null(1));
        assert!(ratio.is_null(1));
        assert!(cached.is_null(1));
        assert!(tenant.is_null(1));
        assert_eq!(
            decode_extra_row(extra, 1),
            vec![
                ("delta", "not_an_int", ExtraValueTag::Utf8),
                ("ratio", "12", ExtraValueTag::U64),
                ("cached", "1", ExtraValueTag::U64),
                ("tenant", "-5", ExtraValueTag::I64),
                ("pos", "3", ExtraValueTag::I64),
                ("cnt", "3", ExtraValueTag::U64),
            ]
        );

        drop(batches);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }
}

#[test]
fn soa_tile_arc_lifecycle_safety_and_detach_record_batch() {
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

    // 1. Detaching copies buffers into standalone Arrow allocations; dropping the
    //    source zero-copy batch releases `TileGuard` immediately while detached data stays valid.
    let detached = detach_record_batch(&batch);
    let expected_rows = decode_batches(std::slice::from_ref(&batch));

    // Clone zero-copy ArrayRefs from original batch and drop original batch.
    let cloned_extra: ArrayRef = Arc::clone(batch.column_by_name("extra").unwrap());
    let cloned_route: ArrayRef = Arc::clone(batch.column_by_name("route").unwrap());
    drop(batch);

    // Tile MUST stay pinned while ANY cloned zero-copy ArrayRef is alive.
    assert_eq!(pool.in_flight_batches(), 1);
    assert_eq!(pool.recycled_tiles(), 0);
    assert_eq!(cloned_route.as_string::<i32>().value(0), "/lifecycle/check");
    assert_eq!(
        decode_extra_row(&cloned_extra, 0),
        vec![("tag", "pinned", ExtraValueTag::Utf8)]
    );

    drop(cloned_route);
    assert_eq!(pool.in_flight_batches(), 1);
    assert_eq!(pool.recycled_tiles(), 0);

    // Dropping the final zero-copy ArrayRef immediately recycles the tile EVEN WHILE `detached` is alive!
    drop(cloned_extra);
    assert_eq!(
        pool.in_flight_batches(),
        0,
        "detached RecordBatch must not pin TileGuard"
    );
    assert_eq!(pool.recycled_tiles(), 1);

    // Verify detached batch decodes identically after the backing tile has been recycled and reused!
    dispatcher::with_default(&dispatch, || {
        tracing::info!(
            status = 500_u64,
            latency_us = 999_u64,
            ok = false,
            route = "/overwritten",
            user = "eve",
            tag = "reused"
        );
    });
    pool.flush_all();
    let tile2 = pool.try_recv_tile().expect("reused tile present");
    let _batch2 = converter.convert(tile2);

    let detached_rows = decode_batches(&[detached]);
    assert_eq!(detached_rows, expected_rows);
    assert_eq!(detached_rows[0].status, Some(200));
    assert_eq!(detached_rows[0].route.as_deref(), Some("/lifecycle/check"));
    assert_eq!(
        detached_rows[0].extra.as_deref(),
        Some(&[ex("tag", "pinned", ExtraValueTag::Utf8)][..])
    );
}

#[test]
fn cross_pool_tile_rejected_without_corrupting_credits_or_sites() {
    let pool_a = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    let pool_b = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    assert_ne!(pool_a.pool_id(), pool_b.pool_id());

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

    let mut conv_a = SoaTileArrowConverter::new(Arc::clone(&pool_a), ClockCalibration::identity(0));
    let mut conv_b = SoaTileArrowConverter::new(Arc::clone(&pool_b), ClockCalibration::identity(0));

    let err = conv_a
        .try_convert(tile_b)
        .expect_err("cross-pool tile must be rejected by try_convert");
    assert_eq!(err.expected_pool_id, pool_a.pool_id());
    assert_eq!(err.actual_pool_id, pool_b.pool_id());
    assert_eq!(conv_a.total_batches(), 0);
    assert_eq!(pool_a.free_tiles(), 0);
    assert_eq!(pool_a.allocated_tiles(), 1);
    assert_eq!(pool_a.in_flight_batches(), 0);

    let err2 = pool_a
        .try_return_healthy_tile(err.tile)
        .expect_err("cross-pool tile must be rejected by try_return_healthy_tile");
    assert_eq!(pool_a.free_tiles(), 0);
    assert_eq!(pool_a.allocated_tiles(), 1);

    let batch_b = conv_b.try_convert(err2.tile).expect("pool B converts own tile");
    let rows_b = decode_batches(&[batch_b]);
    assert_eq!(rows_b.len(), 1);
    assert_eq!(rows_b[0].callsite, "billing::refund");
    assert_eq!(rows_b[0].status, Some(201));
    assert_eq!(pool_b.in_flight_batches(), 0);
    assert_eq!(pool_b.free_tiles(), 1);

    let batch_a = conv_a.try_convert(tile_a).expect("pool A converts own tile");
    let rows_a = decode_batches(&[batch_a]);
    assert_eq!(rows_a.len(), 1);
    assert_eq!(rows_a[0].callsite, "billing::charge");
    assert_eq!(rows_a[0].status, Some(200));
    assert_eq!(pool_a.in_flight_batches(), 0);
    assert_eq!(pool_a.free_tiles(), 1);
}

#[test]
fn soa_weave_span_works_across_http_and_custom_schemas() {
    // 1. HTTP default schema
    {
        reset_thread_state();
        let clock = RdtscClock::new();
        let pool = SoaTilePool::new(1, 8, 16, DeliveryPolicy::Authoritative);
        let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), clock));
        let span_site = sink.register_site("app::http", "req", LEVEL_INFO);
        let err_site = sink.register_site("app::http", "fail", LEVEL_ERROR);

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
            assert_ne!(span.stamp(), 0);
            drop(span);
        });

        let rows = decode_batches(&drain_pool_batches(&pool));
        assert_eq!(rows.len(), 3);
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

    // 2. Envelope-only schema with `SoaWeaveSpan::open_with` + `emit_direct_event`
    {
        reset_thread_state();
        let pool = SoaTilePool::envelope_only(
            1,
            4,
            CapacityMode::Capped(4),
            DeliveryPolicy::Authoritative,
        );
        let sink = Arc::new(SoaDirectSink::new(Arc::clone(&pool), NoClock));
        let span_site = sink.register_site("app::custom", "job", LEVEL_INFO);
        let ev_site = sink.register_site("app::custom", "step", LEVEL_INFO);
        let job_key = sink.intern_extra_key("job_id");

        with_local_soa_direct(Arc::clone(&sink), || {
            let span = SoaWeaveSpan::open_with(span_site, LEVEL_INFO, |w| {
                w.push_extra_u64(job_key, 42);
            });
            emit_direct_event(ev_site, LEVEL_INFO, |w| {
                w.push_extra_str(job_key, "done");
            });
            drop(span);
        });

        let batches = drain_pool_batches(&pool);
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_columns(), 7);
        assert_eq!(batches[0].num_rows(), 3);
        let extra = batches[0].column_by_name("extra").unwrap();
        assert_eq!(
            decode_extra_row(extra, 0),
            vec![("job_id", "42", ExtraValueTag::U64)]
        );
        assert_eq!(
            decode_extra_row(extra, 1),
            vec![("job_id", "done", ExtraValueTag::Utf8)]
        );
    }
}

#[test]
fn single_pinned_cpu_burst_4080_into_4096_slots_zero_drops() {
    const BURST_ROWS: usize = 4_080;
    const MAX_TILES: usize = 4;

    let clock = RdtscClock::new();
    let pool = SoaTilePool::new(4, MAX_TILES, MAX_TILES, DeliveryPolicy::Observability);

    assert_eq!(pool.num_cpu_slots(), 4);
    assert_eq!(pool.capacity_mode(), CapacityMode::Capped(MAX_TILES));
    assert_eq!(pool.max_tiles(), Some(MAX_TILES));
    assert_eq!(pool.allocated_tiles(), MAX_TILES);
    assert_eq!(pool.free_tiles(), MAX_TILES);
    assert_eq!(pool.active_slot_count(), 0);

    let pool_tx = Arc::clone(&pool);
    let emitter = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        trace_cpu_hint::pin_current_thread(&[0]).expect("pin emitter thread to CPU 0");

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

    assert_eq!(pool.dropped_events(), 0);
    assert_eq!(pool.allocated_tiles(), MAX_TILES);
    assert_eq!(pool.active_slot_count(), 1);
    assert_eq!(pool.published_tiles(), 3);
    assert_eq!(pool.free_tiles(), 0);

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

    let pool_cap = Arc::clone(&pool);
    let emitter2 = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        trace_cpu_hint::pin_current_thread(&[0]).expect("pin emitter thread to CPU 0");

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
    assert_eq!(pool.dropped_events(), 1);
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

    let pool_w1 = Arc::clone(&pool);
    let h1 = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        trace_cpu_hint::pin_current_thread(&[0]).expect("pin wave 1 thread to CPU 0");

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
    assert_eq!(pool.dropped_events(), 0);
    let peak_after_wave1 = pool.allocated_tiles();
    assert!(peak_after_wave1 >= expected_wave_tiles);
    #[cfg(target_os = "linux")]
    assert_eq!(peak_after_wave1, expected_wave_tiles);

    let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), clock.calibration());
    let mut wave1_batches = Vec::new();
    while let Some(tile) = pool.try_recv_tile() {
        wave1_batches.push(converter.seal_to_record_batch(tile));
    }
    assert_eq!(collect_all_rows(&wave1_batches), WAVE_ROWS);
    drop(wave1_batches);

    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), peak_after_wave1);
    let recycled_after_wave1 = pool.recycled_tiles();
    assert_eq!(recycled_after_wave1, peak_after_wave1);

    let pool_w2 = Arc::clone(&pool);
    let h2 = thread::spawn(move || {
        #[cfg(target_os = "linux")]
        trace_cpu_hint::pin_current_thread(&[0]).expect("pin wave 2 thread to CPU 0");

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
    assert_eq!(pool.allocated_tiles(), peak_after_wave1);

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

#[test]
fn per_cpu_256_parked_threads_zero_stranding() {
    const PARKED_THREADS: usize = 240;
    const ACTIVE_THREADS: usize = 16;
    const EVENTS_PER_ACTIVE: usize = 20_000;
    const EXPECTED_TOTAL: usize = PARKED_THREADS + ACTIVE_THREADS * EVENTS_PER_ACTIVE;

    let clock = RdtscClock::new();
    let cpus = trace_cpu_hint::possible_cpus();
    let pool = SoaTilePool::new(cpus, cpus + 16, cpus + 32, DeliveryPolicy::Authoritative);

    let total_rows_seen = Arc::new(AtomicUsize::new(0));
    let total_rows_bg = Arc::clone(&total_rows_seen);
    let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
        total_rows_bg.fetch_add(batch.num_rows(), Ordering::Relaxed);
    });

    let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), clock, false);
    let dispatch = dispatcher::Dispatch::new(subscriber);

    let parked_done = Arc::new(AtomicUsize::new(0));
    let release_gate = Arc::new((Mutex::new(false), Condvar::new()));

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

    while parked_done.load(Ordering::Acquire) < PARKED_THREADS {
        thread::yield_now();
    }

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

    let active_slots = pool.active_slot_count();
    assert!(active_slots <= pool.num_cpu_slots());
    assert!(pool.allocated_tiles() <= cpus + 32);

    pool.flush_and_close();
    let stats = consumer.join().unwrap();

    assert_eq!(pool.dropped_events(), 0);
    assert_eq!(stats.total_rows, EXPECTED_TOTAL);
    assert_eq!(total_rows_seen.load(Ordering::Relaxed), EXPECTED_TOTAL);
    assert_eq!(pool.in_flight_batches(), 0);

    {
        let (mu, cv) = &*release_gate;
        *mu.lock().unwrap() = true;
        cv.notify_all();
    }
    for h in parked_handles {
        h.join().unwrap();
    }
}

fn emit_typed_mismatch_and_valid_workload() {
    tracing::info!(
        status = -3_i64,
        latency_us = -7.5_f64,
        ok = 42_u64,
        route = -99_i64,
        custom_neg = -99_i64,
    );
    tracing::info!(
        status = 200_u64,
        latency_us = 42_u64,
        ok = true,
        route = "/checkout",
        custom_neg = -99_i64,
    );
    tracing::info!(
        status = "timeout",
        latency_us = f64::NAN,
        ok = f64::INFINITY,
        route = true,
        user = -5_i64,
        neg_inf = f64::NEG_INFINITY,
        whole_f = 2.0_f64,
    );
    tracing::info!(
        status = u128::MAX,
        latency_us = -1_i128,
        ok = 0_i64,
    );
}

fn verify_typed_mismatch_and_valid_rows(rows: &[DecodedRow]) {
    assert_eq!(rows.len(), 4);

    let mismatch = &rows[0];
    assert_eq!(mismatch.status, None);
    assert_eq!(mismatch.latency_us, None);
    assert_eq!(mismatch.ok, None);
    assert_eq!(mismatch.route, None);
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

    let valid = &rows[1];
    assert_eq!(valid.status, Some(200));
    assert_eq!(valid.latency_us, Some(42));
    assert_eq!(valid.ok, Some(true));
    assert_eq!(valid.route.as_deref(), Some("/checkout"));
    assert_eq!(
        valid.extra.as_deref(),
        Some(&[ex("custom_neg", "-99", ExtraValueTag::I64)][..])
    );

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
    for use_layer in [false, true] {
        reset_thread_state();
        let clock = RdtscClock::new();
        let pool = SoaTilePool::new(1, 8, 16, DeliveryPolicy::Authoritative);
        let collected = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let collected_bg = Arc::clone(&collected);

        let consumer = spawn_arrow_consumer(Arc::clone(&pool), clock.calibration(), move |batch| {
            collected_bg.lock().unwrap().push(batch);
        });

        let dispatch = if use_layer {
            dispatcher::Dispatch::new(
                tracing_subscriber::registry()
                    .with(SoaTracingLayer::new(Arc::clone(&pool), clock, true)),
            )
        } else {
            dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), clock, true))
        };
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

    let rows = decode_batches(&drain_pool_batches(&pool));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].extra.as_deref(),
        Some(
            &[
                ex("ctrl", ctrl_str, ExtraValueTag::Utf8),
                ex("nul", nul_str, ExtraValueTag::Utf8),
                ex("low", low_ctrls, ExtraValueTag::Utf8),
                ex("std_esc", std_esc, ExtraValueTag::Utf8),
                ex("dbg_ctrl", "a\u{0001}b", ExtraValueTag::Utf8),
            ][..]
        )
    );
}

#[test]
fn capped_soa_pool_headroom_batch_tap_isolates_required_from_50ms_stalled_optional() {
    const TOTAL_BATCHES: usize = 8;
    const TOTAL_ROWS: usize = TOTAL_BATCHES * TILE_ROWS;
    const MAX_TILES: usize = 4;
    const MIN_WRITE_HEADROOM: usize = 2;

    let uncapped = SoaTilePool::new_uncapped(1, 2, DeliveryPolicy::Observability);
    assert_eq!(uncapped.available_write_tiles(), usize::MAX);
    assert!(uncapped.has_write_headroom(usize::MAX));

    let partial_capped = SoaTilePool::new(1, 2, MAX_TILES, DeliveryPolicy::Observability);
    assert_eq!(partial_capped.available_write_tiles(), MAX_TILES);
    assert!(partial_capped.has_write_headroom(MAX_TILES));
    assert!(!partial_capped.has_write_headroom(MAX_TILES + 1));

    let run_case = |policy: DeliveryPolicy, use_owned_helper: bool| {
        reset_thread_state();
        let clock = NoClock;
        let pool = SoaTilePool::new(1, MAX_TILES, MAX_TILES, policy);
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

        dispatcher::with_default(&dispatch, || {
            for seq in 0..TILE_ROWS {
                tracing::info!(status = 200_u64, latency_us = seq as u64, ok = true);
            }
        });
        while !optional_stalled.load(Ordering::Acquire) {
            thread::yield_now();
        }

        let started = Instant::now();
        dispatcher::with_default(&dispatch, || {
            for batch_idx in 1..TOTAL_BATCHES {
                if policy == DeliveryPolicy::Observability {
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

        assert_eq!(pool.dropped_events(), 0);
        assert_eq!(consumer_stats.total_rows, TOTAL_ROWS);
        assert_eq!(required_rows.load(Ordering::Relaxed), TOTAL_ROWS);
        assert_eq!(required_batches.load(Ordering::Relaxed), TOTAL_BATCHES);
        assert!(
            elapsed < Duration::from_millis(35),
            "emit + required drain must not stall on 50ms optional consumer (elapsed={elapsed:?})"
        );

        let snap = tap_stats.snapshot();
        assert!(snap.headroom_drops > 0);
        assert_eq!(snap.forwarded_batches + snap.dropped_batches, TOTAL_BATCHES as u64);
        assert_eq!(snap.forwarded_rows + snap.dropped_rows, TOTAL_ROWS as u64);

        let _opt_worker = tap_handle.join();
        let final_snap = tap_stats.snapshot();
        assert_eq!(optional_batches.load(Ordering::Relaxed), final_snap.forwarded_batches);
        assert_eq!(optional_rows.load(Ordering::Relaxed), final_snap.forwarded_rows);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), MAX_TILES);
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

    // Part 1: Cold-path Debug formatter
    {
        let pool = SoaTilePool::new(2, 4, 4, DeliveryPolicy::Authoritative);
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
                tracing::info!(status = 200_u64, detail = ?paused);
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
        assert!(!pool.is_aborted());

        assert!(matches!(
            pool.recv_tile_timeout(Duration::from_millis(10)),
            RecvTileResult::Timeout
        ));

        let direct_site = pool.register_direct_site("test::close", "late", LEVEL_INFO);
        let direct_res = pool.emit_row(0, 1, 0, Kind::Event, LEVEL_INFO, direct_site, false, |w| {
            w.set_status(409);
        });
        assert_eq!(direct_res, Err(Refusal::Closed));
        assert_eq!(pool.dropped_events(), 1);

        {
            let (mu, cv) = &*release;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }
        writer_handle.join().expect("writer thread panicked");
        close_handle.join().expect("closer thread panicked");

        let mut converter =
            SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let mut batches = Vec::new();
        while let Some(tile) = pool.recv_tile() {
            batches.push(converter.convert(tile));
        }

        let rows = decode_batches(&batches);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, Some(200));
        assert_eq!(
            rows[0].extra.as_deref(),
            Some(&[ex("detail", "in-flight-ok", ExtraValueTag::Utf8)][..])
        );
        pool.flush_all();
        assert!(pool.try_recv_tile().is_none());
        assert!(pool.recv_tile().is_none());
        drop(batches);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }

    // Part 2: Fast-path Debug formatter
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
                tracing::info!(status = 200_u64, detail = "row1-installed");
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

        assert!(matches!(
            pool.recv_tile_timeout(Duration::from_millis(10)),
            RecvTileResult::Timeout
        ));

        {
            let (mu, cv) = &*release;
            *mu.lock().unwrap() = true;
            cv.notify_all();
        }
        writer_handle.join().expect("fast-path writer panicked");
        close_handle.join().expect("fast-path closer panicked");

        let mut converter =
            SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0));
        let mut batches = Vec::new();
        while let Some(tile) = pool.recv_tile() {
            batches.push(converter.convert(tile));
        }
        let rows = decode_batches(&batches);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].status, Some(200));
        assert_eq!(rows[1].status, Some(201));
        assert_eq!(
            rows[1].extra.as_deref(),
            Some(&[ex("detail", "in-flight-ok", ExtraValueTag::Utf8)][..])
        );
        drop(batches);
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }
}

#[test]
fn abort_wakes_blocked_authoritative_writers_and_consumer_panic_aborts_pool() {
    const WAIT: Duration = Duration::from_secs(1);

    // 1. Explicit `pool.abort()` wakes blocked `Authoritative` writers with `Refusal::Aborted`
    //    and unblocks consumers immediately.
    {
        let pool = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Authoritative);
        let site = pool.register_direct_site("test::abort", "emit", LEVEL_INFO);

        // Fill the sole tile and leave it sitting in the ready queue so the next write blocks.
        for i in 0..TILE_ROWS {
            pool.emit_row(i as u64, i as u64 + 1, 0, Kind::Event, LEVEL_INFO, site, false, |w| {
                w.set_status(200);
            })
            .expect("first tile fills");
        }
        assert_eq!(pool.ready_tile_count(), 1);
        assert_eq!(pool.free_tiles(), 0);

        let (tx, rx) = mpsc::channel();
        let pool_w = Arc::clone(&pool);
        let writer = thread::spawn(move || {
            let res = pool_w.emit_row(999, 999, 0, Kind::Event, LEVEL_INFO, site, false, |w| {
                w.set_status(503);
            });
            tx.send(res).unwrap();
        });

        let deadline = Instant::now() + WAIT;
        while pool.credit_waiter_count() == 0 && Instant::now() < deadline {
            thread::yield_now();
        }
        assert_eq!(pool.credit_waiter_count(), 1);

        // Reader fails unexpectedly and aborts the pool.
        pool.abort();
        assert!(pool.is_closed());
        assert!(pool.is_aborted());

        let refusal = rx
            .recv_timeout(WAIT)
            .expect("pool.abort() must wake blocked Authoritative writer immediately");
        assert_eq!(refusal, Err(Refusal::Aborted));
        writer.join().expect("writer thread panicked");

        // Subsequent writes refuse immediately with `Refusal::Aborted`.
        let post = pool.emit_row(1000, 1000, 0, Kind::Event, LEVEL_INFO, site, false, |_| {});
        assert_eq!(post, Err(Refusal::Aborted));
        assert_eq!(pool.dropped_events(), 2);

        // Consumer sees immediate EOF and queued tiles were reclaimed cleanly.
        assert!(pool.recv_tile().is_none());
        assert!(matches!(
            pool.recv_tile_timeout(Duration::from_millis(10)),
            RecvTileResult::Closed
        ));
        assert_eq!(pool.ready_tile_count(), 0);
        assert_eq!(pool.free_tiles(), 1);
    }

    // 2. If a background `spawn_arrow_consumer` callback panics, its unwind guard
    //    automatically calls `pool.abort()` so blocked `Authoritative` writers never hang.
    {
        let pool = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Authoritative);
        let site = pool.register_direct_site("test::consumer_panic", "emit", LEVEL_INFO);

        let consumer = spawn_arrow_consumer(
            Arc::clone(&pool),
            ClockCalibration::identity(0),
            |_batch| {
                panic!("simulated downstream sink failure");
            },
        );

        let (tx, rx) = mpsc::channel();
        let pool_w = Arc::clone(&pool);
        let writer = thread::spawn(move || {
            let mut saw_abort = false;
            for i in 0..(TILE_ROWS * 4) {
                match pool_w.emit_row(i as u64, i as u64 + 1, 0, Kind::Event, LEVEL_INFO, site, false, |_| {}) {
                    Ok(()) => {}
                    Err(Refusal::Aborted) => {
                        saw_abort = true;
                        break;
                    }
                    Err(other) => panic!("expected Refusal::Aborted after consumer panic, got {other:?}"),
                }
            }
            // Flush once in case the first tile wasn't full yet; consumer panics on first batch.
            if !saw_abort {
                pool_w.flush_all();
                let deadline = Instant::now() + WAIT;
                while !pool_w.is_aborted() && Instant::now() < deadline {
                    thread::yield_now();
                }
                if pool_w
                    .emit_row(0, 1, 0, Kind::Event, LEVEL_INFO, site, false, |_| {})
                    == Err(Refusal::Aborted)
                {
                    saw_abort = true;
                }
            }
            tx.send(saw_abort).unwrap();
        });

        let saw_abort = rx
            .recv_timeout(WAIT)
            .expect("writer must unblock when consumer panics");
        assert!(saw_abort);
        writer.join().expect("writer panicked");
        assert!(consumer.join().is_err(), "consumer should return Err on panic");
        assert!(pool.is_aborted());
    }
}

#[test]
fn one_tile_two_cpus_authoritative_never_deadlocks() {
    for _round in 0..5 {
        let pool = SoaTilePool::new(2, 1, 1, DeliveryPolicy::Authoritative);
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
                if trace_cpu_hint::possible_cpus() >= 2 {
                    trace_cpu_hint::pin_current_thread(&[0]).expect("pin to CPU 0");
                }
                tracing::info!(status = 201_u64);

                #[cfg(target_os = "linux")]
                if trace_cpu_hint::possible_cpus() >= 2 {
                    trace_cpu_hint::pin_current_thread(&[1]).expect("pin to CPU 1");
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
    const TOTAL_ROWS: usize = MAX_TILES * TILE_ROWS * 4;
    const ROWS_PER_PRODUCER: usize = TOTAL_ROWS / PRODUCERS;

    let pool = SoaTilePool::for_host(MAX_TILES, MAX_TILES, DeliveryPolicy::Authoritative);
    let max_ready_seen = Arc::new(AtomicUsize::new(0));
    let max_waiters_seen = Arc::new(AtomicUsize::new(0));
    let max_ready_bg = Arc::clone(&max_ready_seen);
    let max_waiters_bg = Arc::clone(&max_waiters_seen);
    let pool_obs = Arc::clone(&pool);

    let consumer = spawn_arrow_consumer(
        Arc::clone(&pool),
        ClockCalibration::identity(0),
        move |_batch| {
            thread::sleep(Duration::from_millis(2));
            max_ready_bg.fetch_max(pool_obs.ready_tile_count(), Ordering::Relaxed);
            max_waiters_bg.fetch_max(pool_obs.credit_waiter_count(), Ordering::Relaxed);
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
    assert_eq!(pool.dropped_events(), 0);
    assert_eq!(stats.total_rows, TOTAL_ROWS);
    assert!(max_waiters_seen.load(Ordering::Relaxed) > 0);
    assert!(max_ready_seen.load(Ordering::Relaxed) > 0);
    assert!(
        stats.total_batches <= 80,
        "expected <= 80 tiles, got {} (avg {:.2} rows/tile)",
        stats.total_batches,
        avg_rows_per_tile
    );
    assert!(avg_rows_per_tile >= 800.0);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), MAX_TILES);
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

    let res = panic::catch_unwind(AssertUnwindSafe(|| {
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 500_u64, route = "/boom", err = ?PanickingDebug);
        });
    }));
    assert!(res.is_err());

    assert_eq!(pool.allocated_tiles(), 1);
    assert_eq!(pool.free_tiles(), 1);
    assert_eq!(pool.active_slot_count(), 0);
    assert_eq!(pool.dropped_events(), 0);

    dispatcher::with_default(&dispatch, || {
        tracing::info!(status = 200_u64, route = "/recovered", tag = "first");
    });

    let res2 = panic::catch_unwind(AssertUnwindSafe(|| {
        dispatcher::with_default(&dispatch, || {
            tracing::info!(status = 502_u64, route = "/mid-boom", err = ?PanickingDebug);
        });
    }));
    assert!(res2.is_err());

    dispatcher::with_default(&dispatch, || {
        tracing::info!(status = 201_u64, route = "/after-hot-unwind", tag = "second");
    });

    let rows = decode_batches(&drain_pool_batches(&pool));
    assert_eq!(rows.len(), 2);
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
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.free_tiles(), 1);
}

#[test]
fn drop_unknowns_drops_payload_extras_but_preserves_follows_from_graph_edge() {
    for use_layer in [false, true] {
        reset_thread_state();
        let pool = SoaTilePool::new(1, 4, 4, DeliveryPolicy::Authoritative);

        let emit = || {
            let cause = tracing::info_span!("cause", secret = "dropped-span-extra");
            let effect = tracing::info_span!("effect", route = "/fast", extra_tag = "dropped");
            effect.follows_from(&cause);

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
            // Type mismatch on promoted `status` is also dropped under `DropUnknowns`.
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
            let dispatch = dispatcher::Dispatch::new(tracing_subscriber::registry().with(layer));
            dispatcher::with_default(&dispatch, emit);
        } else {
            let subscriber = SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true)
                .with_extra_policy::<DropUnknowns>();
            let dispatch = dispatcher::Dispatch::new(subscriber);
            dispatcher::with_default(&dispatch, emit);
        }

        let rows = decode_batches(&drain_pool_batches(&pool));
        // Sequence: Open(cause), Open(effect), Record(follows_from), Event(1), Event(2), Close(effect), Close(cause)
        let cause_open = rows
            .iter()
            .find(|r| r.kind == Kind::Open as u8 && r.callsite.ends_with("::cause"))
            .expect("cause Open row");
        let effect_open = rows
            .iter()
            .find(|r| r.kind == Kind::Open as u8 && r.callsite.ends_with("::effect"))
            .expect("effect Open row");

        // Payload unknowns on spans and events are dropped.
        assert_eq!(cause_open.extra, None, "use_layer={use_layer}");
        assert_eq!(effect_open.route.as_deref(), Some("/fast"));
        assert_eq!(effect_open.extra, None, "use_layer={use_layer}");

        // Structural `follows_from` causal graph edge MUST survive `DropUnknowns`!
        let follows_row = rows
            .iter()
            .find(|r| r.kind == Kind::Record as u8 && r.callsite.ends_with("::follows_from"))
            .expect("follows_from causal edge row must be emitted under DropUnknowns");
        assert_eq!(follows_row.related, effect_open.stamp, "use_layer={use_layer}");
        assert_eq!(
            follows_row.extra.as_deref(),
            Some(&[ex("follows_from", &cause_open.stamp.to_string(), ExtraValueTag::U64)][..]),
            "use_layer={use_layer}: follows_from edge target must be preserved with ExtraValueTag::U64"
        );

        let events: Vec<&DecodedRow> = rows.iter().filter(|r| r.kind == Kind::Event as u8).collect();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].status, Some(200));
        assert_eq!(events[0].latency_us, Some(55));
        assert_eq!(events[0].ok, Some(true));
        assert_eq!(events[0].route.as_deref(), Some("/fast"));
        assert_eq!(events[0].user.as_deref(), Some("alice"));
        assert_eq!(events[0].extra, None);

        assert_eq!(events[1].status, None);
        assert_eq!(events[1].latency_us, Some(10));
        assert_eq!(events[1].ok, Some(false));
        assert_eq!(events[1].extra, None);

        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.free_tiles(), 4);
    }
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
            original: (0..trace_cpu_hint::possible_cpus()).collect(),
        }
    }

    fn available_cpus(&self) -> &[usize] {
        &self.original
    }

    fn pin_to(&self, cpu: usize) {
        trace_cpu_hint::pin_current_thread(&[cpu]).expect("pin_current_thread failed");
    }
}

impl Drop for TestAffinityGuard {
    fn drop(&mut self) {
        if !self.original.is_empty() {
            let _ = trace_cpu_hint::pin_current_thread(&self.original);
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

    let column = rx.recv_timeout(WAIT).expect("first batch tapped").column(0).clone();
    assert_eq!(rx.in_flight(), 0);
    assert_eq!(p.in_flight_batches(), 1);

    dispatcher::with_default(&d, || tracing::info!(status = 2_u64));

    let (done, finish) = mpsc::channel();
    let writer = thread::spawn(move || {
        trace_cpu_hint::pin_current_thread(&[b]).expect("pin writer to CPU b");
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

    // 1. Uncapped Observability with spares available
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
        assert_eq!(p.dropped_events(), 0);
    }

    // 2. Capped(1) Observability with 0 spares -> explicit refusal without blocking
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
        assert!(progress.is_ok());
        assert_eq!(seen as u64 + p.dropped_events(), 3);
        assert_eq!(p.dropped_events(), 1);
    }
}

#[test]
fn cancelled_read_drop_and_unwind_return_tile_capacity() {
    const WAIT: Duration = Duration::from_secs(1);

    // 1. Drop of a raw read tile on a 1-tile Observability budget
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
    }

    // 2. Stack unwind while holding a raw read tile on a 1-tile budget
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
    }

    // 3. Dropping a raw read tile wakes a parked Authoritative writer immediately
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
                assert!(label.ends_with("::checkout"));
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
        // 1. Default `StrictInts`
        {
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

        // 2. Opt-in `WidenNonNegativeI64`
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
            tracing::info!(status = 1_u64, status = 2_u64);
            tracing::info!(status = 1_u64, status = -3_i64);
            tracing::info!(status = -3_i64, status = 1_u64);
        });
        drop(dispatch);

        let rows = decode_batches(&drain_pool_batches(&pool));
        assert_eq!(rows.len(), 3);

        assert_eq!(rows[0].status, Some(1));
        assert_eq!(
            rows[0].extra.as_deref(),
            Some(&[ex("status", "2", ExtraValueTag::U64)][..])
        );

        assert_eq!(rows[1].status, Some(1));
        assert_eq!(
            rows[1].extra.as_deref(),
            Some(&[ex("status", "-3", ExtraValueTag::I64)][..])
        );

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
        // 1. Default `CaptureBytes`
        {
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

        // 2. Opt-out `DropBytes`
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
fn per_subscriber_entered_span_stack_isolation_a_b_a() {
    reset_thread_state();
    let pool_a = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
    let pool_b = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
    let dispatch_a =
        dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool_a), NoClock, true));
    let dispatch_b =
        dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool_b), NoClock, true));

    dispatcher::with_default(&dispatch_a, || {
        let span_a = tracing::info_span!(parent: None, "span_a", owner = 1_u64);
        let _enter_a = span_a.enter();
        assert_eq!(
            tracing::Span::current().metadata().map(|m| m.name()),
            Some("span_a")
        );
        tracing::info!(phase = 1_u64);

        dispatcher::with_default(&dispatch_b, || {
            assert!(
                tracing::Span::current().is_none(),
                "SoaTracingSubscriber B must NOT observe A's current_span"
            );
            tracing::info!(phase = 2_u64);

            let span_b = tracing::info_span!("span_b", owner = 2_u64);
            let _enter_b = span_b.enter();
            assert_eq!(
                tracing::Span::current().metadata().map(|m| m.name()),
                Some("span_b")
            );
            tracing::info!(phase = 3_u64);
            drop(_enter_b);
            assert!(tracing::Span::current().is_none());
            drop(span_b);
        });

        assert_eq!(
            tracing::Span::current().metadata().map(|m| m.name()),
            Some("span_a")
        );
        tracing::info!(phase = 4_u64);
        drop(_enter_a);
        assert!(tracing::Span::current().is_none());
        drop(span_a);
    });
    drop(dispatch_a);
    drop(dispatch_b);

    let rows_a = decode_batches(&drain_pool_batches(&pool_a));
    let rows_b = decode_batches(&drain_pool_batches(&pool_b));

    let open_a = rows_a
        .iter()
        .find(|r| r.kind == Kind::Open as u8 && r.callsite.ends_with("::span_a"))
        .expect("span_a Open");
    let events_a: Vec<_> = rows_a.iter().filter(|r| r.kind == Kind::Event as u8).collect();
    assert_eq!(events_a.len(), 2);
    assert_eq!(events_a[0].related, open_a.stamp);
    assert_eq!(events_a[1].related, open_a.stamp);

    let open_b = rows_b
        .iter()
        .find(|r| r.kind == Kind::Open as u8 && r.callsite.ends_with("::span_b"))
        .expect("span_b Open");
    assert_eq!(
        open_b.related, 0,
        "Subscriber B's implicit-parent span must NOT borrow Subscriber A's span"
    );
    let events_b: Vec<_> = rows_b.iter().filter(|r| r.kind == Kind::Event as u8).collect();
    assert_eq!(events_b.len(), 2);
    assert_eq!(
        events_b[0].related, 0,
        "Subscriber B's implicit-parent event must export related == 0"
    );
    assert_eq!(events_b[1].related, open_b.stamp);
}

#[test]
fn ordinal_crossing_1_shl_36_preserves_distinct_stamps_and_live_spans() {
    let handle = thread::spawn(|| {
        const ORDINAL_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;
        reset_thread_state();
        let pool = SoaTilePool::new(1, 8, 8, DeliveryPolicy::Authoritative);
        let sub = Arc::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, true));
        let dispatch = dispatcher::Dispatch::from(Arc::clone(&sub));

        dispatcher::with_default(&dispatch, || {
            // Span A at ordinal 0 -> ord == 1 (fast path), kept LIVE across 1 << 36.
            trace_event::set_thread_ordinal_for_test(0);
            let span_a = tracing::info_span!(
                parent: None,
                "request",
                tag = "a",
                note = tracing::field::Empty
            );

            // Span B at ordinal (1 << 36) - 2 -> ord == (1 << 36) - 1 (last fast-path ordinal), kept LIVE.
            trace_event::set_thread_ordinal_for_test((1u64 << 36) - 2);
            let span_b = tracing::info_span!(
                parent: None,
                "request",
                tag = "b",
                note = tracing::field::Empty
            );
            assert_eq!(sub.active_overflow_spans(), 0);

            // Span C crosses 1 << 36 -> overflow path.
            let span_c = tracing::info_span!(
                parent: None,
                "request",
                tag = "c",
                note = tracing::field::Empty
            );
            assert_eq!(sub.active_overflow_spans(), 1);

            span_a.record("note", "upd_a");
            span_b.record("note", "upd_b");
            span_c.record("note", "upd_c");

            span_c.follows_from(&span_a);
            span_b.follows_from(&span_c);

            {
                let _ga = span_a.enter();
                let _gc = span_c.enter();
                assert_eq!(
                    tracing::Span::current().metadata().map(|m| m.name()),
                    Some("request")
                );
                tracing::error!(err_for = "c_implicit");
            }

            tracing::error!(parent: &span_a, err_for = "a");
            tracing::error!(parent: &span_b, err_for = "b");
            tracing::error!(parent: &span_c, err_for = "c");

            drop(span_a);
            drop(span_b);
            drop(span_c);
            assert_eq!(
                sub.active_overflow_spans(),
                0,
                "overflow span entry must be cleaned up on try_close"
            );
        });
        drop(dispatch);

        let rows = decode_batches(&drain_pool_batches(&pool));
        let extra_val = |row: &DecodedRow, key: &str| -> Option<String> {
            row.extra.as_ref()?.iter().find_map(|(k, v, _)| {
                (k == key).then(|| v.clone())
            })
        };

        let opens: Vec<_> = rows
            .iter()
            .filter(|r| r.kind == Kind::Open as u8 && r.callsite.ends_with("::request"))
            .collect();
        assert_eq!(opens.len(), 3);
        let open_a = opens
            .iter()
            .find(|r| extra_val(r, "tag").as_deref() == Some("a"))
            .unwrap();
        let open_b = opens
            .iter()
            .find(|r| extra_val(r, "tag").as_deref() == Some("b"))
            .unwrap();
        let open_c = opens
            .iter()
            .find(|r| extra_val(r, "tag").as_deref() == Some("c"))
            .unwrap();

        assert_ne!(open_a.stamp, open_b.stamp);
        assert_ne!(open_a.stamp, open_c.stamp);
        assert_ne!(open_b.stamp, open_c.stamp);
        assert_eq!(open_a.stamp & ORDINAL_MASK, 1);
        assert_eq!(open_b.stamp & ORDINAL_MASK, (1u64 << 36) - 1);
        assert_eq!(open_c.stamp & ORDINAL_MASK, 1u64 << 36);

        for (label, expected_stamp) in [
            ("a", open_a.stamp),
            ("b", open_b.stamp),
            ("c", open_c.stamp),
            ("c_implicit", open_c.stamp),
        ] {
            let ev = rows
                .iter()
                .find(|r| {
                    r.kind == Kind::Event as u8
                        && extra_val(r, "err_for").as_deref() == Some(label)
                })
                .unwrap_or_else(|| panic!("missing error event `{label}`"));
            assert_eq!(ev.related, expected_stamp);
        }

        for (upd, expected_stamp) in [
            ("upd_a", open_a.stamp),
            ("upd_b", open_b.stamp),
            ("upd_c", open_c.stamp),
        ] {
            let rec = rows
                .iter()
                .find(|r| {
                    r.kind == Kind::Record as u8
                        && extra_val(r, "note").as_deref() == Some(upd)
                })
                .unwrap_or_else(|| panic!("missing record `{upd}`"));
            assert_eq!(rec.related, expected_stamp);
        }

        let follows: Vec<(u64, u64)> = rows
            .iter()
            .filter(|r| r.kind == Kind::Record as u8 && r.callsite.ends_with("::follows_from"))
            .map(|r| {
                let target: u64 = extra_val(r, "follows_from").unwrap().parse().unwrap();
                (r.related, target)
            })
            .collect();
        assert_eq!(
            follows,
            vec![(open_c.stamp, open_a.stamp), (open_b.stamp, open_c.stamp)]
        );

        for expected_stamp in [open_a.stamp, open_b.stamp, open_c.stamp] {
            let closes: Vec<_> = rows
                .iter()
                .filter(|r| r.kind == Kind::Close as u8 && r.related == expected_stamp)
                .collect();
            assert_eq!(closes.len(), 1);
            assert!(closes[0].callsite.ends_with("::request"));
        }
    });
    handle.join().expect("F8 SoaTracingSubscriber thread panicked");
}

#[test]
fn soa_converter_stamps_capture_run_metadata_and_detach_preserves_it() {
    reset_thread_state();
    let pool = SoaTilePool::new(1, 4, 4, DeliveryPolicy::Authoritative);
    let dispatch =
        dispatcher::Dispatch::new(SoaTracingSubscriber::new(Arc::clone(&pool), NoClock, false));
    dispatcher::with_default(&dispatch, || {
        tracing::info!(status = 200_u64);
    });
    drop(dispatch);
    pool.flush_and_close();

    let mut conv = SoaTileArrowConverter::new(Arc::clone(&pool), ClockCalibration::identity(0))
        .with_capture_run_id("col-run-42");
    assert_eq!(
        conv.schema()
            .metadata()
            .get(trace_column::CAPTURE_RUN_METADATA_KEY)
            .map(String::as_str),
        Some("col-run-42")
    );
    let tile = pool.recv_tile().expect("sealed tile");
    let batch = conv.convert(tile);
    assert_eq!(
        batch
            .schema()
            .metadata()
            .get(trace_column::CAPTURE_RUN_METADATA_KEY)
            .map(String::as_str),
        Some("col-run-42")
    );
    let detached = detach_record_batch(&batch);
    assert_eq!(
        detached
            .schema()
            .metadata()
            .get(trace_column::CAPTURE_RUN_METADATA_KEY)
            .map(String::as_str),
        Some("col-run-42")
    );
}
