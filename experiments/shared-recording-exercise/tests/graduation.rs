//! Acceptance probes for design/architecture/defects.md. The ignored cases
//! assert the *desired* result; enable each permanently with its repair.
#![forbid(unsafe_code)]

use per_cpu_soa_pipeline::{
    CapacityMode, DeliveryPolicy, SoaColumnSpec, SoaFlightRecorder, SoaFlightRecorderConfig, SoaTileArrowConverter, SoaTilePool, SoaTracingLayer,
    SoaTracingSubscriber, TILE_ROWS, batch_tap, headroom_batch_tap, pin_current_thread, spawn_arrow_consumer,
};
use shared_recording_exercise::{
    AffinityGuard,
    model::{NormalizedKind, NormalizedObservation, TypedValue, count_broken_parent_links, normalize_column_batches, normalize_row_batches},
};
use std::{
    fmt,
    sync::{Arc, Barrier, mpsc},
    thread,
    time::Duration,
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy as RowPolicy, RingweaveSubscriber, TracingLayer};
use trace_event::{ClockCalibration, NoClock};
use trace_lease::{Config, pool};
use tracing::dispatcher::{Dispatch, with_default};
use tracing_subscriber::prelude::*;

const WAIT: Duration = Duration::from_secs(1);

fn cpus(guard: &AffinityGuard) -> (usize, usize) {
    let [a, b, ..] = guard.available_cpus() else {
        panic!("this probe requires two allowed CPUs");
    };
    (*a, *b)
}

#[test]
#[ignore = "C1: a retained optional array must not inhibit unrelated credit relief"]
fn pinned_array_does_not_stop_other_cpu() {
    let g = AffinityGuard::capture();
    let (a, b) = cpus(&g);
    // Slots are indexed by cpu_id % slots. Use distinct slots even on sparse cpusets.
    let p = SoaTilePool::new(b + 1, 2, 2, DeliveryPolicy::Authoritative);
    let (tx, rx) = batch_tap(1);
    let h = spawn_arrow_consumer(p.clone(), ClockCalibration::identity(0), headroom_batch_tap(p.clone(), 1, drop, tx));
    let d = Dispatch::new(SoaTracingSubscriber::new(p.clone(), NoClock, true));
    g.pin_to(a);
    with_default(&d, || tracing::info!(status = 1_u64));
    p.flush_all();
    let column = rx.recv_timeout(WAIT).unwrap().column(0).clone();
    assert_eq!(rx.in_flight(), 0);
    with_default(&d, || tracing::info!(status = 2_u64));
    let (done, finish) = mpsc::channel();
    let writer = thread::spawn(move || {
        pin_current_thread(&[b]).unwrap();
        with_default(&d, || tracing::info!(status = 3_u64));
        done.send(()).unwrap();
    });
    let progress = finish.recv_timeout(WAIT);
    let waiters = p.credit_waiter_count();
    if progress.is_err() {
        // Release the stuck producer before asserting failure. Keep the array pinned.
        p.rotate_aged_tiles(Duration::ZERO);
        finish.recv_timeout(WAIT).unwrap();
    }
    writer.join().unwrap();
    p.flush_and_close();
    assert_eq!(h.join().unwrap().total_rows, 3);
    drop(column);
    assert!(progress.is_ok(), "needed external rotation; waiters={waiters}");
}

struct Paused(Arc<Barrier>, Arc<Barrier>);
impl fmt::Debug for Paused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.wait();
        self.1.wait();
        f.write_str("ready")
    }
}

#[test]
#[ignore = "C2: nonblocking producer must return while a peer's formatter is paused"]
fn slow_formatter_does_not_block_peer() {
    let p = SoaTilePool::new_uncapped(1, 4, DeliveryPolicy::Observability);
    let d = Dispatch::new(SoaTracingSubscriber::new(p.clone(), NoClock, true));
    let d1 = d.clone();
    let enter = Arc::new(Barrier::new(2));
    let leave = Arc::new(Barrier::new(2));
    let pause = Paused(enter.clone(), leave.clone());
    let first = thread::spawn(move || {
        with_default(&d1, || {
            tracing::info!(status = 1_u64);
            tracing::info!(name = ?pause);
        })
    });
    enter.wait();
    let (tx, rx) = mpsc::channel();
    let peer = thread::spawn(move || {
        with_default(&d, || {
            tracing::info!(status = 2_u64);
            tx.send(()).unwrap();
        })
    });
    let progress = rx.recv_timeout(WAIT);
    let spare = p.free_tiles();
    leave.wait();
    first.join().unwrap();
    peer.join().unwrap();
    p.flush_and_close();
    let mut seen = 0;
    while let Some(tile) = p.recv_tile() {
        seen += tile.len();
        p.return_healthy_tile(tile);
    }
    assert_eq!(seen as u64 + p.dropped_events(), 3);
    assert!(progress.is_ok(), "peer waited for formatter with {spare} spare tiles");
}

#[test]
#[ignore = "C3: cancelling a read should release the tile credit"]
fn cancelled_read_returns_capacity() {
    let p = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    tracing::subscriber::with_default(SoaTracingSubscriber::new(p.clone(), NoClock, true), || {
        tracing::info!(status = 200_u64);
        p.flush_all();
        drop(p.try_recv_tile().unwrap());
        tracing::info!(status = 201_u64);
    });
    p.flush_and_close();
    assert_eq!(p.dropped_events(), 0);
    assert_eq!(p.try_recv_tile().unwrap().len(), 1);
}

#[test]
#[ignore = "C4: accepted batches must not sit behind EOF"]
fn close_during_tap_admission() {
    let p = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    tracing::subscriber::with_default(SoaTracingSubscriber::new(p.clone(), NoClock, false), || tracing::info!(x = 1u64));
    p.flush_and_close();
    let mut c = SoaTileArrowConverter::new(p.clone(), ClockCalibration::identity(0));
    let batch = Arc::new(c.convert(p.try_recv_tile().unwrap()));
    let (tx, rx) = batch_tap(1);
    let tx2 = tx.clone();
    let sent = tx.try_tap_if(&batch, || {
        tx2.close();
        true
    });
    drop(batch);
    let received = rx.try_recv().is_ok();
    assert_eq!(sent, received, "tap must either refuse or drain the accepted batch");
    assert_eq!(tx.in_flight(), 0);
    assert_eq!(p.in_flight_batches(), 0);
}

fn moved_span(d: &Dispatch) {
    let s = with_default(d, || tracing::info_span!("checkout", stage = tracing::field::Empty));
    thread::scope(|scope| {
        scope.spawn(move || {
            with_default(d, || {
                let _enter = s.enter();
                tracing::Span::current().record("stage", "via_current");
                s.record("stage", "via_handle");
            })
        });
    });
}

fn row(registry: bool, run: impl FnOnce(&Dispatch)) -> Vec<NormalizedObservation> {
    let (p, mut r) = pool(Config::fixed(8, 64, 2048));
    let d = if registry {
        Dispatch::new(tracing_subscriber::registry().with(TracingLayer::single(p, NoClock, RowPolicy::Authoritative, true)))
    } else {
        Dispatch::new(RingweaveSubscriber::new(p, NoClock, RowPolicy::Authoritative).with_render_debug(true))
    };
    run(&d);
    drop(d);
    let mut batches = vec![];
    let mut a = ArrowProcessor::new(&[KnownKey::u64("status")], 64, |b| batches.push(b));
    r.cut().drain_all(64, &mut a);
    drop(a);
    drop(r);
    normalize_row_batches(&batches)
}

fn column(registry: bool, key: &'static str, run: impl FnOnce(&Dispatch)) -> Vec<NormalizedObservation> {
    let p = SoaTilePool::with_columns(&[SoaColumnSpec::u64(key)], 1, 8, CapacityMode::Capped(8), DeliveryPolicy::Authoritative);
    let d = if registry {
        Dispatch::new(tracing_subscriber::registry().with(SoaTracingLayer::new(p.clone(), NoClock, true)))
    } else {
        Dispatch::new(SoaTracingSubscriber::new(p.clone(), NoClock, true))
    };
    run(&d);
    drop(d);
    p.flush_and_close();
    let mut c = SoaTileArrowConverter::new(p.clone(), ClockCalibration::identity(0));
    let mut batches = vec![];
    while let Some(tile) = p.recv_tile() {
        batches.push(c.convert(tile));
    }
    assert_eq!(p.dropped_events(), 0);
    drop(c);
    drop(p);
    normalize_column_batches(&batches)
}

fn check_updates(obs: Vec<NormalizedObservation>) {
    let stages: Vec<_> = obs
        .iter()
        .filter(|o| o.kind == NormalizedKind::Record)
        .filter_map(|o| o.field("stage").cloned())
        .collect();
    assert_eq!(stages, [TypedValue::Str("via_current".into()), TypedValue::Str("via_handle".into())]);
}

#[test]
#[ignore = "F1: moved span metadata must survive enter before record"]
fn row_subscriber_after_move() {
    check_updates(row(true, moved_span));
    check_updates(row(false, moved_span));
}

#[test]
#[ignore = "F1: moved span metadata must survive enter before record"]
fn column_subscriber_after_move() {
    check_updates(column(true, "status", moved_span));
    check_updates(column(false, "status", moved_span));
}

// Feed real callbacks. Constructing Arrow by hand bypasses the bug under test.
fn check_field(emit: fn(), key: &str, expected: &[TypedValue]) {
    let run = |d: &Dispatch| with_default(d, emit);
    for obs in [row(true, run), column(true, "status", run)] {
        assert_eq!(obs.len(), 1);
        assert_eq!(obs[0].fields_named(key), expected.iter().collect::<Vec<_>>());
    }
}

#[test]
#[ignore = "F2: retain signed type when the promoted destination is unsigned"]
fn positive_signed_promotion() {
    check_field(|| tracing::info!(status = 3_i64), "status", &[TypedValue::I64(3)]);
}

#[test]
#[ignore = "F3: repeated promoted keys must preserve both occurrences"]
fn repeated_promoted_key() {
    check_field(
        || tracing::info!(status = 1_u64, status = 2_u64),
        "status",
        &[TypedValue::U64(1), TypedValue::U64(2)],
    );
}

#[test]
#[ignore = "F4: bytes must not be debug text"]
fn bytes_keep_their_tag() {
    check_field(|| tracing::info!(bytes = &[1_u8, 2, 255][..]), "bytes", &[TypedValue::Bytes(vec![1, 2, 255])]);
}

#[test]
#[ignore = "F5: accepted user columns must not disappear in normalization"]
fn origin_thread_is_an_application_field_in_column() {
    let obs = column(true, "origin_thread", |d| with_default(d, || tracing::info!(origin_thread = 98_u64)));
    assert_eq!(obs.len(), 1);
    assert_eq!(obs[0].field("origin_thread"), Some(&TypedValue::U64(98)));
}

#[test]
#[ignore = "I1: account for ancestors of a child already present with its error"]
fn nested_incident_reports_missing_context() {
    let affinity = AffinityGuard::capture();
    let (a, b) = cpus(&affinity);
    let p = SoaTilePool::new(b + 1, 16, 16, DeliveryPolicy::Authoritative);
    tracing::subscriber::with_default(SoaTracingSubscriber::new(p.clone(), NoClock, true), || {
        affinity.pin_to(b);
        let root = tracing::info_span!(parent: None, "root");
        affinity.pin_to(a);
        let child = tracing::info_span!(parent: &root, "child");
        tracing::error!(parent: &child, status = 503_u64);
        drop(child);
        for _ in 3..3 * TILE_ROWS {
            tracing::info!(parent: None, status = 200_u64);
        }
        affinity.pin_to(b);
        drop(root);
    });
    p.flush_and_close();
    let mut out = Vec::new();
    let mut recorder =
        SoaFlightRecorder::new(p.clone(), ClockCalibration::identity(0), SoaFlightRecorderConfig::default(), |b| out.push(b)).with_pool_trigger_sweep();
    while let Some(t) = p.recv_tile() {
        recorder.on_tile(t);
    }
    let stats = recorder.finish();
    let obs = normalize_column_batches(&out);
    assert_eq!(stats.total_rows_ingested, 3074);
    assert_eq!(stats.triggers_fired, 1);
    assert_eq!(p.dropped_events(), 0);
    let broken = count_broken_parent_links(&obs);
    assert!(broken == 0 || stats.unresolved_parent_links > 0, "{broken} broken links but zero reported");
}
