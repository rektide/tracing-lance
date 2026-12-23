use crate::{
    arrow_proc::{ArrowProcessor, KnownKey},
    event::{Capture, CompactEvent, Kind},
    metrics_proc::MetricsProcessor,
    pool::{self, Config, Cursor, FanOut},
};
use arrow_array::{
    Array, BooleanArray, DictionaryArray, ListArray, RecordBatch, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt64Array, types::UInt16Type,
};
use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};
use tracing_subscriber::prelude::*;

thread_local! {
    static TEST_CURSOR: RefCell<Cursor> = RefCell::default();
}

#[test]
fn deferred_callsite_plan_known_keys_extra_symbols_and_fanout() {
    let (pool, mut reader) = pool::pool::<CompactEvent>(Config::growable(4, 16, 32));
    let pool_tx = pool.clone();

    let capture = Capture::new(false, move |mut row| {
        TEST_CURSOR.with_borrow_mut(|c| {
            while let Err((_, r)) = pool_tx.offer(c, row) {
                row = r;
                thread::yield_now();
            }
        });
    });
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));

    tracing::dispatcher::with_default(&dispatch, || {
        // Span with 2 known keys + 1 sparse empty field recorded later + 1 unknown ad-hoc key!
        let span = tracing::info_span!(
            parent: None,
            "http_req",
            worker = 7_u64,
            route = "/api/v1/items",
            length = tracing::field::Empty,
            custom_tag = "canary"
        );
        // Record sparse known field `length` after open (field index 2!)
        span.record("length", 512_u64);
        // Event with known `ok` + `length` + unknown `extra_num`
        tracing::info!(parent: &span, ok = true, length = 128_u64, extra_num = 99_u64);
        // Second event with ok = false
        tracing::info!(parent: &span, ok = false, length = 256_u64);
        // Dropping `span` emits Close
    });
    TEST_CURSOR.take();

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let batches_out = batches.clone();
    let known = vec![
        KnownKey::u64("worker"),
        KnownKey::u64("length"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
    ];

    let arrow = ArrowProcessor::new(known, 64, move |batch| {
        batches_out.lock().unwrap().push(batch);
    });
    let metrics = MetricsProcessor::new("length", Some("ok"));
    let mut fanout = FanOut {
        first: arrow,
        second: metrics,
    };

    assert!(reader.try_seal());
    while pool.free_blocks() < pool.allocated_blocks() {
        reader.sweep_active(64, true, &mut fanout);
    }
    fanout.first.flush();

    // Verify MetricsProcessor (running on the exact same &[CompactEvent] slices!)
    let snap = fanout.second.snapshot();
    // 3 matching events: Record(length=512), Event1(length=128, ok=true), Event2(length=256, ok=false)
    assert_eq!(snap.matched_events, 3);
    assert_eq!(snap.sum, 512 + 128 + 256);
    assert_eq!(snap.min, 128);
    assert_eq!(snap.max, 512);
    assert_eq!(snap.ok_true, 1);
    assert_eq!(snap.ok_false, 1);
    // Open (length was Empty) and Close were skipped!
    assert_eq!(snap.skipped_events, 2);

    // Verify Arrow RecordBatch contents cell-by-cell!
    let all = batches.lock().unwrap();
    assert_eq!(all.len(), 1);
    let b = &all[0];
    // 5 rows: Open, Record, Event1, Event2, Close
    assert_eq!(b.num_rows(), 5);

    let kinds = b.column_by_name("kind").unwrap().as_any().downcast_ref::<UInt8Array>().unwrap();
    assert_eq!(
        kinds.values(),
        &[
            Kind::Open as u8,
            Kind::Record as u8,
            Kind::Event as u8,
            Kind::Event as u8,
            Kind::Close as u8
        ]
    );

    // Callsite dictionary interned lazily from &'static Metadata pointers
    let cs = b
        .column_by_name("callsite")
        .unwrap()
        .as_any()
        .downcast_ref::<DictionaryArray<UInt16Type>>()
        .unwrap();
    let cs_vals = cs.values().as_any().downcast_ref::<StringArray>().unwrap();
    let cs0 = cs_vals.value(usize::from(cs.keys().value(0)));
    assert!(cs0.ends_with("::http_req"), "unexpected callsite: {cs0}");

    // Promoted typed known columns
    let workers = b.column_by_name("worker").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
    assert_eq!(workers.value(0), 7);
    assert!(workers.is_null(1));
    assert!(workers.is_null(4));

    let lengths = b.column_by_name("length").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
    assert!(lengths.is_null(0)); // Empty at Open
    assert_eq!(lengths.value(1), 512); // Sparse Record!
    assert_eq!(lengths.value(2), 128);
    assert_eq!(lengths.value(3), 256);
    assert!(lengths.is_null(4));

    let oks = b.column_by_name("ok").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
    assert!(oks.is_null(0));
    assert!(oks.is_null(1));
    assert!(oks.value(2));
    assert!(!oks.value(3));
    assert!(oks.is_null(4));

    let routes = b
        .column_by_name("route")
        .unwrap()
        .as_any()
        .downcast_ref::<DictionaryArray<UInt16Type>>()
        .unwrap();
    let route_vals = routes.values().as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(route_vals.value(usize::from(routes.keys().value(0))), "/api/v1/items");
    assert!(routes.is_null(1));

    // Unrecognized keys encoded to symbol IDs in `extra` column!
    let extra = b.column_by_name("extra").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert!(!extra.is_null(0)); // custom_tag = "canary"
    assert!(extra.is_null(1));
    assert!(!extra.is_null(2)); // extra_num = 99
    assert!(extra.is_null(3));
    assert!(extra.is_null(4));

    let row0_extra = extra.value(0);
    let row0_struct = row0_extra.as_any().downcast_ref::<StructArray>().unwrap();
    let sym0 = row0_struct.column(0).as_any().downcast_ref::<UInt16Array>().unwrap().value(0);
    let val0 = row0_struct.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0);
    assert_eq!(fanout.first.extra_keys().lookup(sym0), Some("custom_tag"));
    assert_eq!(val0, "canary");

    let row2_extra = extra.value(2);
    let row2_struct = row2_extra.as_any().downcast_ref::<StructArray>().unwrap();
    let sym2 = row2_struct.column(0).as_any().downcast_ref::<UInt16Array>().unwrap().value(0);
    let val2 = row2_struct.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0);
    assert_eq!(fanout.first.extra_keys().lookup(sym2), Some("extra_num"));
    assert_eq!(val2, "99");
}

#[test]
fn sixteen_thread_end_to_end_arrow_exact_conservation_and_order() {
    const THREADS: usize = 16;
    const CYCLES: usize = 500;
    let (pool, mut reader) = pool::pool::<CompactEvent>(Config::growable(8, 32, 32));
    let pool_tx = pool.clone();

    let capture = Capture::new(false, move |mut row| {
        TEST_CURSOR.with_borrow_mut(|c| {
            while let Err((_, r)) = pool_tx.offer(c, row) {
                row = r;
                thread::yield_now();
            }
        });
    });
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));
    let done = AtomicUsize::new(0);

    let known = vec![
        KnownKey::u64("worker"),
        KnownKey::u64("item"),
        KnownKey::bool("ok"),
        KnownKey::u64("length"),
    ];

    let mut expected_item = [0u64; THREADS];
    let mut total_rows = 0usize;

    let arrow = ArrowProcessor::new(known, 512, |batch| {
        total_rows += batch.num_rows();
        let kinds = batch.column_by_name("kind").unwrap().as_any().downcast_ref::<UInt8Array>().unwrap();
        let workers = batch.column_by_name("worker").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        let items = batch.column_by_name("item").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        for i in 0..batch.num_rows() {
            if kinds.value(i) == Kind::Open as u8 {
                let w = workers.value(i) as usize;
                let it = items.value(i);
                assert_eq!(
                    it, expected_item[w],
                    "out-of-order span open for worker {w}: got {it}, expected {}",
                    expected_item[w]
                );
                expected_item[w] += 1;
            }
        }
    });
    let metrics = MetricsProcessor::new("length", Some("ok"));
    let mut fanout = FanOut {
        first: arrow,
        second: metrics,
    };

    thread::scope(|s| {
        for id in 0..THREADS {
            let (dispatch, done) = (&dispatch, &done);
            s.spawn(move || {
                tracing::dispatcher::with_default(dispatch, || {
                    for n in 0..CYCLES {
                        let span = tracing::info_span!(parent: None, "req", worker = id as u64, item = n as u64);
                        tracing::info!(parent: &span, ok = true, length = 64_u64);
                    }
                });
                TEST_CURSOR.take();
                done.fetch_add(1, Ordering::Release);
            });
        }

        loop {
            let finished = done.load(Ordering::Acquire) == THREADS;
            let got = reader.sweep_active(32, finished, &mut fanout);
            if got == 0 && finished && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
            if got == 0 {
                thread::yield_now();
            }
        }
    });

    fanout.first.flush();
    let snap = fanout.second.snapshot();
    drop(fanout);
    assert_eq!(total_rows, THREADS * CYCLES * 3);
    assert_eq!(expected_item, [CYCLES as u64; THREADS]);
    assert_eq!(snap.matched_events, (THREADS * CYCLES) as u64);
    assert_eq!(snap.sum, (THREADS * CYCLES * 64) as u64);
    assert_eq!(snap.ok_true, (THREADS * CYCLES) as u64);
    assert!(pool.allocated_blocks() >= 8);
}
