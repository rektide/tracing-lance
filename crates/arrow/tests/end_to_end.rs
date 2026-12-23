use arrow_array::{
    Array, BooleanArray, DictionaryArray, ListArray, RecordBatch, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt64Array, types::UInt16Type,
};
use std::{
    sync::{Arc, Mutex},
    thread,
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingLayer, TracingSite, reset_thread_cursor};
use trace_driver::{DriverHandle, ParkedWake, ShardedDriver};
use trace_event::{DirectSite, InstantClock, Kind, ScalarTag, SiteDescriptor, direct_event_2};
use trace_lease::{Config, Cursor, FanOut, ShardedPool, pool};
use trace_metrics::MetricsProcessor;
use tracing_subscriber::prelude::*;

static DIRECT_SITE: DirectSite = DirectSite {
    target: "demo::direct",
    name: "metric_tick",
    level: 2,
    fields: &["worker", "length"],
};

#[test]
fn full_stack_tracing_paired_spill_known_and_extra_symbols() {
    let (p, r) = pool(Config::growable(4, 16, 64, 1024));
    let layer = TracingLayer::single(
        p.clone(),
        InstantClock::new(),
        DeliveryPolicy::Authoritative,
        false,
    );
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let known = [
        KnownKey::u64("worker"),
        KnownKey::u64("length"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
    ];
    let arrow = ArrowProcessor::new(&known, 64, move |b| {
        b_out.lock().unwrap().push(b);
    });
    let metrics = MetricsProcessor::new("length", Some("ok"));
    let drv = DriverHandle::spawn(
        r,
        FanOut {
            first: arrow,
            second: metrics,
        },
        ParkedWake::default(),
        64,
    );

    tracing::dispatcher::with_default(&dispatch, || {
        let span = tracing::info_span!(
            parent: None,
            "http_req",
            worker = 3_u64,
            route = "/v1/orders",
            length = tracing::field::Empty,
            custom_tag = "canary"
        );
        span.record("length", 256_u64);
        tracing::info!(parent: &span, ok = true, length = 128_u64, extra_id = 77_u64);
    });
    reset_thread_cursor();

    let _ = drv.flush();
    let fanout = drv.shutdown();

    assert_eq!(drops.total_dropped(), 0);
    let snap = fanout.second.snapshot();
    assert_eq!(snap.matched_events, 2);
    assert_eq!(snap.sum, 384);
    assert_eq!(snap.ok_true, 1);

    let all = batches.lock().unwrap();
    let total_rows: usize = all.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 4); // Open, Record, Event, Close

    let b = &all[0];
    let kinds = b
        .column_by_name("kind")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap();
    assert_eq!(kinds.value(0), Kind::Open as u8);

    let workers = b
        .column_by_name("worker")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(workers.value(0), 3);

    let routes = b
        .column_by_name("route")
        .unwrap()
        .as_any()
        .downcast_ref::<DictionaryArray<UInt16Type>>()
        .unwrap();
    let rvals = routes
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        rvals.value(usize::from(routes.keys().value(0))),
        "/v1/orders"
    );

    let oks = b
        .column_by_name("ok")
        .unwrap()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(oks.value(2));

    let extra = b
        .column_by_name("extra")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let row0 = extra.value(0);
    let st0 = row0.as_any().downcast_ref::<StructArray>().unwrap();
    let sym0 = st0
        .column(0)
        .as_any()
        .downcast_ref::<UInt16Array>()
        .unwrap()
        .value(0);
    let val0 = st0
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0);
    assert_eq!(fanout.first.extra_keys().lookup(sym0), Some("custom_tag"));
    assert_eq!(val0, "canary");
}

#[test]
fn sharded_four_consumer_tracing_and_direct_emitters() {
    const SHARDS: usize = 4;
    const THREADS: usize = 16;
    const CYCLES: usize = 250;

    let (sharded, readers) = ShardedPool::new(SHARDS, Config::growable(8, 32, 128, 8192));
    let layer = TracingLayer::sharded(
        sharded.clone(),
        InstantClock::new(),
        DeliveryPolicy::Authoritative,
        false,
    );
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let known = [
        KnownKey::u64("worker"),
        KnownKey::u64("length"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
    ];
    let driver = ShardedDriver::spawn(
        readers,
        |_shard| FanOut {
            first: ArrowProcessor::new(&known, 512, |_| {}),
            second: MetricsProcessor::new("length", Some("ok")),
        },
        ParkedWake::default(),
        128,
    );

    thread::scope(|s| {
        for tid in 0..THREADS {
            let dispatch = &dispatch;
            s.spawn(move || {
                tracing::dispatcher::with_default(dispatch, || {
                    for i in 0..CYCLES {
                        let span = tracing::info_span!(
                            parent: None,
                            "req",
                            worker = tid as u64,
                            route = "/api/items"
                        );
                        tracing::info!(parent: &span, ok = true, length = (i + 1) as u64);
                    }
                });
                reset_thread_cursor();
            });
        }
    });

    let _ = driver.flush_all();
    let procs = driver.shutdown_all();
    assert_eq!(drops.total_dropped(), 0);
    let total_arrow: usize = procs.iter().map(|p| p.first.total_rows()).sum();
    let total_metric_events: u64 = procs.iter().map(|p| p.second.snapshot().matched_events).sum();
    assert_eq!(total_arrow, THREADS * CYCLES * 3);
    assert_eq!(total_metric_events, (THREADS * CYCLES) as u64);

    // Direct non-tracing emitter through the exact same Arrow + Metrics processors!
    let (dp, dr) = pool(Config::growable(4, 8, 64, 0));
    let ddrv = DriverHandle::spawn(
        dr,
        FanOut {
            first: ArrowProcessor::new(&known, 64, |_| {}),
            second: MetricsProcessor::new("length", None),
        },
        ParkedWake::default(),
        64,
    );
    let clock = InstantClock::new();
    let mut cur = Cursor::default();
    for i in 1..=10u64 {
        let ev = direct_event_2(
            &DIRECT_SITE,
            &clock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, 0),
            (1, ScalarTag::U64, i),
        );
        dp.emit_blocking(&mut cur, ev, &[]).unwrap();
    }
    let dfan = ddrv.shutdown();
    assert_eq!(dfan.first.total_rows(), 10);
    assert_eq!(dfan.second.snapshot().sum, 55);
}

#[test]
fn site_descriptor_source_location_for_tracing_and_direct_sites() {
    assert_eq!((&DIRECT_SITE).source_location(), (None, None));

    let (p, mut r) = pool(Config::fixed(2, 16, 256));
    let layer = TracingLayer::single(
        p,
        InstantClock::new(),
        DeliveryPolicy::Authoritative,
        false,
    );
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let expected_line = line!() + 2;
    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(ok = true, "source location probe");
    });
    reset_thread_cursor();

    let mut captured: Vec<(Option<&'static str>, Option<u32>)> = Vec::new();
    let mut cut = r.cut();
    let drained = cut.drain_all(
        16,
        &mut |items: &[trace_event::EventSlot<TracingSite>], _: &[u8]| {
            for slot in items {
                captured.push(slot.site.source_location());
            }
        },
    );
    assert_eq!(drained, 1);
    assert_eq!(captured.len(), 1);
    let (file, line) = captured[0];
    assert!(
        file.is_some_and(|f| f.ends_with("end_to_end.rs")),
        "unexpected file: {file:?}"
    );
    assert_eq!(line, Some(expected_line));
}
