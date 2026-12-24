//! Acceptance probes for design/architecture/defects.md. The ignored cases
//! assert the *desired* result; enable each permanently with its repair.
#![forbid(unsafe_code)]

use per_cpu_soa_pipeline::{
    CapacityMode, DeliveryPolicy, SoaColumnSpec, SoaFlightRecorder, SoaFlightRecorderConfig, SoaTileArrowConverter, SoaTilePool, SoaTracingLayer,
    SoaTracingSubscriber, TILE_ROWS,
};
use shared_recording_exercise::{
    AffinityGuard,
    model::{NormalizedKind, NormalizedObservation, TypedValue, count_broken_parent_links, normalize_column_batches, normalize_row_batches},
};
use std::thread;
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy as RowPolicy, RingweaveSubscriber, TracingLayer};
use trace_event::{ClockCalibration, NoClock};
use trace_lease::{Config, pool};
use tracing::dispatcher::{Dispatch, with_default};
use tracing_subscriber::prelude::*;

fn cpus(guard: &AffinityGuard) -> (usize, usize) {
    let [a, b, ..] = guard.available_cpus() else {
        panic!("this probe requires two allowed CPUs");
    };
    (*a, *b)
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
