use crate::{
    arrow::{ArrowSpillProcessor, KnownKey},
    clock::InstantClock,
    driver::{DriverHandle, ParkedWake},
    event::{DirectSite, EventSlot, Kind, ScalarTag, TracingCapture, direct_event_2},
    pool::{self, Config, Cursor, Refusal, SpillProcessor},
};
use arrow_array::{
    Array, DictionaryArray, RecordBatch, StringArray, UInt64Array, types::UInt16Type,
};
use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tracing_subscriber::prelude::*;

thread_local! {
    static TEST_CUR: RefCell<Cursor> = RefCell::default();
}

static DIRECT_TEST_SITE: DirectSite = DirectSite {
    target: "app::direct",
    name: "tick",
    level: 2,
    fields: &["worker", "length"],
};

#[test]
fn paired_rtrb_spill_roundtrip_including_wrap_and_origin_thread() {
    // Deliberately tiny spill ring (128 bytes) so multiple string events force wrap & block spill!
    let (pool, mut reader) = pool::pool(Config::growable(2, 8, 16, 128));
    let pool_tx = pool.clone();

    let capture = TracingCapture::new(InstantClock::new(), false, move |slot, spill| {
        TEST_CUR.with_borrow_mut(|c| {
            pool_tx.emit_blocking(c, slot, spill).unwrap();
        });
    });
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(capture));

    let batches: Arc<Mutex<Vec<RecordBatch>>> = Arc::new(Mutex::new(Vec::new()));
    let b_out = batches.clone();
    let known = [
        KnownKey::u64("worker"),
        KnownKey::u64("length"),
        KnownKey::dict_str("route"),
        KnownKey::dict_str("user"),
    ];
    let mut arrow = ArrowSpillProcessor::new(&known, 64, move |b| {
        b_out.lock().unwrap().push(b);
    });

    tracing::dispatcher::with_default(&dispatch, || {
        for i in 0..20u64 {
            let route = format!("/api/v1/items/{i}");
            let user = format!("alice-{i}");
            tracing::info!(worker = i, length = i * 10, route = route.as_str(), user = user.as_str());
            // Interleave partial drains so the paired `rtrb<u8>` ring wraps around!
            if i % 3 == 0 {
                reader.sweep_active(8, false, &mut arrow);
            }
        }
    });
    TEST_CUR.take();

    while !reader.try_seal() {
        reader.sweep_active(16, true, &mut arrow);
    }
    while pool.free_blocks() < pool.allocated_blocks() {
        reader.sweep_active(16, true, &mut arrow);
    }
    arrow.flush();

    assert_eq!(arrow.total_rows(), 20);
    let all = batches.lock().unwrap();
    let mut seen_routes = Vec::new();
    let mut seen_users = Vec::new();
    let mut seen_workers = Vec::new();
    for b in all.iter() {
        let w = b.column_by_name("worker").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        let r = b.column_by_name("route").unwrap().as_any().downcast_ref::<DictionaryArray<UInt16Type>>().unwrap();
        let r_vals = r.values().as_any().downcast_ref::<StringArray>().unwrap();
        let u = b.column_by_name("user").unwrap().as_any().downcast_ref::<DictionaryArray<UInt16Type>>().unwrap();
        let u_vals = u.values().as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..b.num_rows() {
            seen_workers.push(w.value(i));
            seen_routes.push(r_vals.value(usize::from(r.keys().value(i))).to_owned());
            seen_users.push(u_vals.value(usize::from(u.keys().value(i))).to_owned());
        }
    }
    for i in 0..20usize {
        assert_eq!(seen_workers[i], i as u64);
        assert_eq!(seen_routes[i], format!("/api/v1/items/{i}"));
        assert_eq!(seen_users[i], format!("alice-{i}"));
    }
}

#[test]
fn dual_delivery_try_emit_drops_while_emit_blocking_waits_for_credit() {
    // Fixed 2 blocks x 2 slots = 4 total capacity
    let (pool, mut reader) = pool::pool(Config::growable(2, 2, 2, 64));
    let clock = InstantClock::new();
    let mut c = Cursor::default();

    // Fill all 4 slots while reader is stopped
    for i in 0..4u64 {
        let ev = direct_event_2(
            &DIRECT_TEST_SITE,
            &clock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, 1),
            (1, ScalarTag::U64, i),
        );
        assert!(pool.try_emit(&mut c, ev, &[]).is_ok());
    }
    // Observability contract (`try_emit`): immediately returns `NoGrant`, never blocks!
    let ev5 = direct_event_2(
        &DIRECT_TEST_SITE,
        &clock,
        Kind::Event,
        0,
        (0, ScalarTag::U64, 1),
        (1, ScalarTag::U64, 4),
    );
    assert_eq!(pool.try_emit(&mut c, ev5, &[]), Err(Refusal::NoGrant));

    // Authoritative contract (`emit_blocking`): blocks until reader frees credit, then delivers!
    let pool_bg = pool.clone();
    let handle = thread::spawn(move || {
        pool_bg.emit_blocking(&mut c, ev5, &[]).unwrap();
    });

    thread::sleep(Duration::from_millis(5));
    struct Counter(usize);
    impl SpillProcessor<&'static DirectSite> for Counter {
        fn on_batch(&mut self, events: &[EventSlot<&'static DirectSite>], _: &[u8]) {
            self.0 += events.len();
        }
    }
    let mut counter = Counter(0);
    reader.sweep_active(4, true, &mut counter);
    handle.join().unwrap();
    reader.sweep_active(4, true, &mut counter);
    assert_eq!(counter.0, 5);
}

#[test]
fn parked_wake_and_finite_cut_under_continuous_traffic() {
    let (pool, reader) = pool::pool(Config::growable(8, 32, 64, 256));
    let clock = InstantClock::new();

    struct CountProc(usize);
    impl SpillProcessor<&'static DirectSite> for CountProc {
        fn on_batch(&mut self, events: &[EventSlot<&'static DirectSite>], _: &[u8]) {
            self.0 += events.len();
        }
    }

    let driver = DriverHandle::spawn(reader, CountProc(0), ParkedWake::default(), 64);

    // 1. Let the reader park completely, emit 1 row, verify fast wake + flush receipt!
    thread::sleep(Duration::from_millis(10));
    let mut c = Cursor::default();
    let ev = direct_event_2(
        &DIRECT_TEST_SITE,
        &clock,
        Kind::Event,
        0,
        (0, ScalarTag::U64, 0),
        (1, ScalarTag::U64, 42),
    );
    let t0 = Instant::now();
    pool.emit_blocking(&mut c, ev, &[]).unwrap();
    let _ = driver.flush();
    assert!(
        t0.elapsed() < Duration::from_millis(50),
        "ParkedWake flush took too long: {:?}",
        t0.elapsed()
    );

    // 2. Now hammer the pool from 4 continuous background threads while calling `driver.flush()`!
    //    Finite `cut()` MUST terminate promptly even while writers never stop!
    let stop = Arc::new(AtomicBool::new(false));
    let emitted = Arc::new(AtomicUsize::new(1));
    let writers: Vec<_> = (0..4)
        .map(|tid| {
            let (pool, stop, emitted) = (pool.clone(), stop.clone(), emitted.clone());
            thread::spawn(move || {
                let mut cur = Cursor::default();
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let row = direct_event_2(
                        &DIRECT_TEST_SITE,
                        &clock,
                        Kind::Event,
                        0,
                        (0, ScalarTag::U64, tid),
                        (1, ScalarTag::U64, seq),
                    );
                    if pool.try_emit(&mut cur, row, &[]).is_ok() {
                        emitted.fetch_add(1, Ordering::Relaxed);
                        seq += 1;
                    } else {
                        thread::yield_now();
                    }
                }
            })
        })
        .collect();

    thread::sleep(Duration::from_millis(5));
    let cut_start = Instant::now();
    let _ = driver.flush();
    let cut_elapsed = cut_start.elapsed();
    assert!(
        cut_elapsed < Duration::from_millis(200),
        "finite cut starved under continuous load: {cut_elapsed:?}"
    );

    stop.store(true, Ordering::Release);
    for w in writers {
        w.join().unwrap();
    }
    let final_proc = driver.shutdown();
    assert_eq!(final_proc.0, emitted.load(Ordering::Relaxed));
}

#[test]
fn multi_shard_four_arrow_consumers_exact_conservation() {
    const SHARDS: usize = 4;
    const WRITERS: usize = 16;
    const PER_WRITER: usize = 1_000;
    let clock = InstantClock::new();

    let known = [KnownKey::u64("worker"), KnownKey::u64("length")];
    let mut pools = Vec::with_capacity(SHARDS);
    let mut drivers = Vec::with_capacity(SHARDS);

    for _ in 0..SHARDS {
        let (p, r) = pool::pool(Config::growable(8, 32, 128, 256));
        let proc = ArrowSpillProcessor::new(&known, 512, |_| {});
        let drv = DriverHandle::spawn(r, proc, ParkedWake::default(), 128);
        pools.push(p);
        drivers.push(drv);
    }

    thread::scope(|s| {
        for tid in 0..WRITERS {
            let shard_pool = pools[tid % SHARDS].clone();
            s.spawn(move || {
                let mut cur = Cursor::default();
                for seq in 0..PER_WRITER as u64 {
                    let ev = direct_event_2(
                        &DIRECT_TEST_SITE,
                        &clock,
                        Kind::Event,
                        0,
                        (0, ScalarTag::U64, tid as u64),
                        (1, ScalarTag::U64, seq),
                    );
                    shard_pool.emit_blocking(&mut cur, ev, &[]).unwrap();
                }
            });
        }
    });

    let total: usize = drivers.into_iter().map(|d| d.shutdown().total_rows()).sum();
    assert_eq!(total, WRITERS * PER_WRITER);
}
