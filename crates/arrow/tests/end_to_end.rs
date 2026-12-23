use arrow_array::{
    Array, BooleanArray, DictionaryArray, ListArray, RecordBatch, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt64Array, types::UInt16Type,
};
use std::{
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingLayer, TracingSite, reset_thread_cursor};
use trace_driver::{DriverHandle, ParkedWake, ShardedDriver};
use trace_event::{
    DirectSite, EventSlot, InstantClock, Kind, ScalarTag, SiteDescriptor, direct_event_2,
};
use trace_lease::{Config, Cursor, FanOut, Processor, ShardedPool, pool};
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

#[test]
fn known_key_type_mismatch_preserves_signed_and_typed_values_in_extra() {
    let (p, r) = pool(Config::growable(4, 16, 64, 1024));
    let layer = TracingLayer::single(
        p,
        InstantClock::new(),
        DeliveryPolicy::Authoritative,
        false,
    );
    let drops = layer.drop_stats();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let known = [
        KnownKey::u64("status"),
        KnownKey::u64("latency_us"),
        KnownKey::bool("ok"),
    ];
    let arrow = ArrowProcessor::new(&known, 64, move |b| {
        b_out.lock().unwrap().push(b);
    });
    let drv = DriverHandle::spawn(r, arrow, ParkedWake::default(), 64);

    tracing::dispatcher::with_default(&dispatch, || {
        // First two fields go inline (`v0`, `v1`); `ok` and `custom_neg` spill.
        tracing::info!(
            status = -3_i64,
            latency_us = -7.5_f64,
            ok = 42_u64,
            custom_neg = -99_i64,
            "typed mismatch probe"
        );
        // Also cover a spilled string mismatch against a typed known column and an inline bool mismatch.
        tracing::info!(
            status = true,
            latency_us = "timeout",
            "second mismatch probe"
        );
    });
    reset_thread_cursor();

    let _ = drv.flush();
    let proc = drv.shutdown();
    assert_eq!(drops.total_dropped(), 0);

    let all = batches.lock().unwrap();
    assert_eq!(all.len(), 1);
    let b = &all[0];
    assert_eq!(b.num_rows(), 2);

    let statuses = b
        .column_by_name("status")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let latencies = b
        .column_by_name("latency_us")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let oks = b
        .column_by_name("ok")
        .unwrap()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();

    // Known typed columns must stay NULL on type mismatch (zero silent coercion).
    assert!(statuses.is_null(0));
    assert!(latencies.is_null(0));
    assert!(oks.is_null(0));
    assert!(statuses.is_null(1));
    assert!(latencies.is_null(1));
    assert!(oks.is_null(1));

    let extra = b
        .column_by_name("extra")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let row_extras = |row_idx: usize| -> Vec<(String, String)> {
        let row = extra.value(row_idx);
        let st = row.as_any().downcast_ref::<StructArray>().unwrap();
        let syms = st
            .column(0)
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        let vals = st
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..st.len())
            .map(|i| {
                (
                    proc.extra_keys().lookup(syms.value(i)).unwrap().to_owned(),
                    vals.value(i).to_owned(),
                )
            })
            .collect()
    };

    let row0 = row_extras(0);
    assert!(
        row0.contains(&("status".to_owned(), "-3".to_owned())),
        "row0 extras: {row0:?}"
    );
    assert!(
        row0.contains(&("latency_us".to_owned(), "-7.5".to_owned())),
        "row0 extras: {row0:?}"
    );
    assert!(
        row0.contains(&("ok".to_owned(), "42".to_owned())),
        "row0 extras: {row0:?}"
    );
    assert!(
        row0.contains(&("custom_neg".to_owned(), "-99".to_owned())),
        "row0 extras: {row0:?}"
    );

    let row1 = row_extras(1);
    assert!(
        row1.contains(&("status".to_owned(), "true".to_owned())),
        "row1 extras: {row1:?}"
    );
    assert!(
        row1.contains(&("latency_us".to_owned(), "timeout".to_owned())),
        "row1 extras: {row1:?}"
    );
}

#[test]
fn max_batch_age_flushes_lone_row_on_idle_without_sliding() {
    let known = [KnownKey::u64("worker"), KnownKey::u64("length")];
    let clock = InstantClock::new();
    let make_ev = |len: u64| {
        direct_event_2(
            &DIRECT_SITE,
            &clock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, 1),
            (1, ScalarTag::U64, len),
        )
    };

    let idle = |p: &mut dyn Processor<EventSlot<&'static DirectSite>>| p.on_idle();

    // 1. Default max_batch_age = None: on_idle() after 15 ms does NOT flush a 1-row partial batch.
    let default_batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let db_out = default_batches.clone();
    let mut default_proc = ArrowProcessor::new(&known, 64, move |b| {
        db_out.lock().unwrap().push(b);
    });
    default_proc.on_batch(&[make_ev(10)], &[]);
    thread::sleep(Duration::from_millis(15));
    idle(&mut default_proc);
    assert_eq!(default_batches.lock().unwrap().len(), 0);
    default_proc.flush();
    {
        let b = default_batches.lock().unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].num_rows(), 1);
    }

    // 2. Opt-in max_batch_age = 15 ms: immediate on_idle() does NOT flush; waiting 20 ms flushes
    //    the 1-row batch and resets first_row_at so subsequent on_idle() emits nothing.
    let aged_batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let ab_out = aged_batches.clone();
    let mut aged_proc = ArrowProcessor::new(&known, 64, move |b| {
        ab_out.lock().unwrap().push(b);
    })
    .with_max_batch_age(Duration::from_millis(15));
    aged_proc.on_batch(&[make_ev(20)], &[]);
    idle(&mut aged_proc);
    assert_eq!(aged_batches.lock().unwrap().len(), 0);

    thread::sleep(Duration::from_millis(20));
    idle(&mut aged_proc);
    {
        let b = aged_batches.lock().unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].num_rows(), 1);
    }

    // Subsequent on_idle() calls after flush must not emit empty batches.
    thread::sleep(Duration::from_millis(20));
    idle(&mut aged_proc);
    assert_eq!(aged_batches.lock().unwrap().len(), 1);

    // 3. Non-sliding deadline: row 1 at t=0, row 2 at t=10ms, on_idle() at t=20ms flushes both
    //    rows (deadline measured from row 1, not reset by row 2).
    aged_proc.on_batch(&[make_ev(30)], &[]);
    idle(&mut aged_proc);
    assert_eq!(aged_batches.lock().unwrap().len(), 1);

    thread::sleep(Duration::from_millis(10));
    aged_proc.on_batch(&[make_ev(40)], &[]);
    assert_eq!(aged_batches.lock().unwrap().len(), 1);

    thread::sleep(Duration::from_millis(10));
    idle(&mut aged_proc);
    {
        let b = aged_batches.lock().unwrap();
        assert_eq!(b.len(), 2);
        assert_eq!(b[1].num_rows(), 2);
    }

    // Subsequent on_idle() after second flush emits nothing.
    idle(&mut aged_proc);
    assert_eq!(aged_batches.lock().unwrap().len(), 2);
}
