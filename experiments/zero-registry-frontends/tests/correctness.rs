use std::{
    collections::HashMap,
    sync::{
        Arc, Barrier,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
    thread,
};
use trace_capture::{DeliveryPolicy, TracingLayer, TracingSite};
use trace_clock_rdtsc::RdtscClock;
use trace_driver::{ParkedWake, ShardedDriver};
use trace_event::{
    DirectSite, EventSlot, Kind, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields,
};
use trace_lease::{Config, Processor, ShardedPool, pool};
use tracing::level_filters::LevelFilter;
use tracing_subscriber::prelude::*;
use zero_registry_frontends::{
    native::{
        DirectSink, TapSite, WeaveSpan, current_parent, emit_event_2, emit_event_str2,
        tap_event_2, tap_event_2_lazy, with_local_direct,
    },
    subscriber::{RingweaveSubscriber, follows_from_metadata, reset_thread_state},
};

#[derive(Clone, Debug, PartialEq, Eq)]
struct DecodedRow {
    kind: Kind,
    target: &'static str,
    name: &'static str,
    stamp: u64,
    related: u64,
    scalars: Vec<(u8, ScalarTag, u64)>,
    spills: Vec<(u8, SpillTag, Vec<u8>)>,
}

#[derive(Default)]
struct Collector {
    rows: Vec<DecodedRow>,
}

impl<S: SiteDescriptor> Processor<EventSlot<S>> for Collector {
    fn on_batch(&mut self, items: &[EventSlot<S>], spill_bytes: &[u8]) {
        let mut off = 0usize;
        for slot in items {
            let sb = usize::from(slot.spill_bytes);
            let slice = &spill_bytes[off..off + sb];
            off += sb;

            let mut scalars = Vec::new();
            if slot.count >= 1 {
                scalars.push((slot.idx0, slot.tag0, slot.v0));
            }
            if slot.count >= 2 {
                scalars.push((slot.idx1, slot.tag1, slot.v1));
            }

            let mut spills = Vec::new();
            if !slice.is_empty() {
                decode_spill_fields(slice, |idx, tag, bytes| {
                    spills.push((idx, tag, bytes.to_vec()));
                });
            }

            let (target, name) = slot.site.target_name();
            self.rows.push(DecodedRow {
                kind: slot.kind,
                target,
                name,
                stamp: slot.stamp,
                related: slot.related,
                scalars,
                spills,
            });
        }
    }
}

/// Normalize opaque `stamp`/`related` keys into logical 1-based span indices
/// so two runs (e.g. `Registry + TracingLayer` vs `RingweaveSubscriber`) can be
/// compared structurally for exact semantic equivalence.
#[derive(Debug, PartialEq, Eq)]
struct NormalizedRow {
    kind: Kind,
    target: &'static str,
    name: &'static str,
    logical_span: usize,
    logical_related: usize,
    scalars: Vec<(u8, ScalarTag, u64)>,
    spills: Vec<(u8, SpillTag, Vec<u8>)>,
}

fn normalize(rows: &[DecodedRow]) -> Vec<NormalizedRow> {
    let mut span_ids: HashMap<u64, usize> = HashMap::new();
    let mut next_id = 1usize;
    rows.iter()
        .map(|r| {
            let logical_span = if r.kind == Kind::Open {
                let id = next_id;
                next_id += 1;
                span_ids.insert(r.stamp, id);
                id
            } else {
                0
            };
            let logical_related = if r.related == 0 {
                0
            } else {
                *span_ids
                    .get(&r.related)
                    .expect("related stamp must reference an opened span")
            };
            NormalizedRow {
                kind: r.kind,
                target: r.target,
                name: r.name,
                logical_span,
                logical_related,
                scalars: r.scalars.clone(),
                spills: r.spills.clone(),
            }
        })
        .collect()
}

fn run_nested_and_record_scenario() {
    let parent = tracing::info_span!(
        "parent_op",
        req_id = 42_u64,
        route = "/v1/pay",
        status = tracing::field::Empty,
        note = tracing::field::Empty
    );
    let _pg = parent.enter();
    assert_eq!(
        tracing::Span::current().metadata().map(|m| m.name()),
        Some("parent_op")
    );

    parent.record("status", 200_u64);
    parent.record("note", "ok_recorded");
    // Empty record should be ignored by both front-ends.
    parent.record("nonexistent_field", 999_u64);

    let child = tracing::info_span!("child_op", ok = true, delta = -7_i64);
    {
        let _cg = child.enter();
        assert_eq!(
            tracing::Span::current().metadata().map(|m| m.name()),
            Some("child_op")
        );
        tracing::info!(user = "u_12345", msg = "ok", bytes = 512_u64);
    }
    drop(child);

    assert_eq!(
        tracing::Span::current().metadata().map(|m| m.name()),
        Some("parent_op")
    );
    drop(_pg);
    assert!(tracing::Span::current().is_none());
    drop(parent);
}

#[test]
fn ringweave_subscriber_matches_registry_semantics() {
    let clock = RdtscClock::new();

    // 1. Run under Registry + TracingLayer
    let registry_rows = {
        let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(8, 256, 16 * 1024));
        let layer = TracingLayer::single(p, clock, DeliveryPolicy::Authoritative, false);
        let sub = tracing_subscriber::registry().with(layer);
        trace_capture::reset_thread_cursor();
        tracing::subscriber::with_default(sub, run_nested_and_record_scenario);
        let mut col = Collector::default();
        while r.sweep_active(256, true, &mut col) > 0 {}
        col.rows
    };

    // 2. Run under RingweaveSubscriber (zero Registry!)
    let ringweave_rows = {
        let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(8, 256, 16 * 1024));
        let sub = RingweaveSubscriber::single(p, clock, DeliveryPolicy::Authoritative, false);
        reset_thread_state();
        tracing::subscriber::with_default(sub, run_nested_and_record_scenario);
        let mut col = Collector::default();
        while r.sweep_active(256, true, &mut col) > 0 {}
        col.rows
    };

    let norm_reg = normalize(&registry_rows);
    let norm_rw = normalize(&ringweave_rows);

    assert_eq!(norm_rw, norm_reg);
    // Sanity check exact lifecycle sequence:
    // Open(parent), Enter(parent), Record(status), Record(note),
    // Open(child), Enter(child), Event, Exit(child), Close(child),
    // Exit(parent), Close(parent)
    let kinds: Vec<Kind> = norm_rw.iter().map(|r| r.kind).collect();
    assert_eq!(
        kinds,
        vec![
            Kind::Open,
            Kind::Enter,
            Kind::Record,
            Kind::Record,
            Kind::Open,
            Kind::Enter,
            Kind::Event,
            Kind::Exit,
            Kind::Close,
            Kind::Exit,
            Kind::Close,
        ]
    );
    // Child Open must point to Parent (logical span 1), Event must point to Child (logical span 2).
    assert_eq!(norm_rw[4].logical_related, 1);
    assert_eq!(norm_rw[6].logical_related, 2);
}

#[test]
fn ringweave_follows_from_records_causal_link() {
    let clock = RdtscClock::new();
    let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(4, 64, 4096));
    let sub = RingweaveSubscriber::single(p, clock, DeliveryPolicy::Authoritative, false);
    reset_thread_state();

    tracing::subscriber::with_default(sub, || {
        let cause = tracing::info_span!("cause");
        let effect = tracing::info_span!("effect");
        effect.follows_from(&cause);
        drop(effect);
        drop(cause);
    });

    let mut col = Collector::default();
    while r.sweep_active(64, true, &mut col) > 0 {}

    let cause_open = col
        .rows
        .iter()
        .find(|r| r.kind == Kind::Open && r.name == "cause")
        .unwrap();
    let effect_open = col
        .rows
        .iter()
        .find(|r| r.kind == Kind::Open && r.name == "effect")
        .unwrap();
    let ff = col
        .rows
        .iter()
        .find(|r| r.kind == Kind::Record && r.name == follows_from_metadata().name())
        .expect("follows_from record must be emitted");

    assert_eq!(ff.related, effect_open.stamp);
    assert_eq!(ff.scalars, vec![(0, ScalarTag::U64, cause_open.stamp)]);
}

#[test]
fn ringweave_cloned_spans_across_threads_close_exactly_once() {
    let clock = RdtscClock::new();
    let (pool, readers) =
        ShardedPool::<EventSlot<TracingSite>>::new(2, Config::growable(8, 32, 256, 8192));
    let driver = ShardedDriver::spawn(
        readers,
        |_| Collector::default(),
        ParkedWake::default(),
        256,
    );
    let sub = Arc::new(RingweaveSubscriber::sharded(
        pool,
        clock,
        DeliveryPolicy::Authoritative,
        false,
    ));
    let dispatch = tracing::Dispatch::from(sub.clone());

    const WORKERS: usize = 4;
    let main_dropped = Arc::new(Barrier::new(WORKERS + 1));

    let clones: Vec<tracing::Span> = tracing::dispatcher::with_default(&dispatch, || {
        reset_thread_state();
        let root = tracing::info_span!(
            "shared_async_span",
            req = 77_u64,
            worker_tag = tracing::field::Empty
        );
        let cs: Vec<_> = (0..WORKERS).map(|_| root.clone()).collect();
        // Exercise re-clone after drop too (refs: 5 -> 6 -> 5).
        let extra = root.clone();
        drop(extra);
        assert_eq!(sub.active_cloned_spans(), 1);
        // Drop the original handle BEFORE workers finish!
        drop(root);
        cs
    });

    thread::scope(|s| {
        for (idx, span) in clones.into_iter().enumerate() {
            let d = dispatch.clone();
            let b = main_dropped.clone();
            s.spawn(move || {
                tracing::dispatcher::with_default(&d, || {
                    reset_thread_state();
                    b.wait();
                    let _g = span.enter();
                    span.record("worker_tag", idx as u64);
                    tracing::info!(worker = idx as u64);
                    drop(_g);
                    drop(span);
                });
            });
        }
        main_dropped.wait();
    });

    assert_eq!(
        sub.active_cloned_spans(),
        0,
        "all cloned span entries must be cleaned up after final drop"
    );

    let collectors = driver.shutdown_all();
    let all_rows: Vec<DecodedRow> = collectors.into_iter().flat_map(|c| c.rows).collect();

    let opens: Vec<_> = all_rows
        .iter()
        .filter(|r| r.kind == Kind::Open && r.name == "shared_async_span")
        .collect();
    assert_eq!(opens.len(), 1);
    let span_key = opens[0].stamp;

    let closes: Vec<_> = all_rows
        .iter()
        .filter(|r| r.kind == Kind::Close && r.related == span_key)
        .collect();
    assert_eq!(
        closes.len(),
        1,
        "cloned span must emit exactly ONE Kind::Close"
    );
    assert_eq!(closes[0].name, "shared_async_span");

    let events: Vec<_> = all_rows
        .iter()
        .filter(|r| r.kind == Kind::Event && r.related == span_key)
        .collect();
    assert_eq!(events.len(), WORKERS);

    let records: Vec<_> = all_rows
        .iter()
        .filter(|r| r.kind == Kind::Record && r.related == span_key)
        .collect();
    assert_eq!(records.len(), WORKERS);
    for rec in records {
        assert_eq!(rec.name, "shared_async_span");
    }
}

#[test]
fn ringweave_16_thread_lossless_conservation_and_parent_linkage() {
    const THREADS: usize = 16;
    const CYCLES: usize = 2_000;
    let expected_rows = THREADS * CYCLES * 3;

    let clock = RdtscClock::new();
    let (pool, readers) =
        ShardedPool::<EventSlot<TracingSite>>::new(4, Config::growable(16, 64, 1024, 4096));
    let driver = ShardedDriver::spawn(
        readers,
        |_| Collector::default(),
        ParkedWake::default(),
        512,
    );
    let sub = RingweaveSubscriber::sharded(pool, clock, DeliveryPolicy::Authoritative, false);
    let drops = sub.drop_stats();
    let dispatch = tracing::Dispatch::new(sub);
    let go = Barrier::new(THREADS);

    thread::scope(|s| {
        for tid in 0..THREADS {
            let d = dispatch.clone();
            let go = &go;
            s.spawn(move || {
                tracing::dispatcher::with_default(&d, || {
                    reset_thread_state();
                    go.wait();
                    for seq in 0..CYCLES as u64 {
                        let span = tracing::info_span!(
                            parent: None,
                            "stress_req",
                            worker = tid as u64,
                            ok = true
                        );
                        tracing::info!(parent: &span, seq = seq, delta = -1_i64);
                        drop(span);
                    }
                });
            });
        }
    });

    let collectors = driver.shutdown_all();
    assert_eq!(drops.total_dropped(), 0);
    let rows: Vec<DecodedRow> = collectors.into_iter().flat_map(|c| c.rows).collect();
    assert_eq!(rows.len(), expected_rows);

    let mut span_counts: HashMap<u64, (u8, u8, u8)> = HashMap::with_capacity(THREADS * CYCLES);
    for row in &rows {
        match row.kind {
            Kind::Open => {
                assert_eq!(row.related, 0);
                let e = span_counts.entry(row.stamp).or_default();
                e.0 += 1;
            }
            Kind::Event => {
                assert_ne!(row.related, 0);
                let e = span_counts.entry(row.related).or_default();
                e.1 += 1;
            }
            Kind::Close => {
                assert_ne!(row.related, 0);
                let e = span_counts.entry(row.related).or_default();
                e.2 += 1;
            }
            other => panic!("unexpected kind {other:?}"),
        }
    }

    assert_eq!(span_counts.len(), THREADS * CYCLES);
    for (&stamp, &counts) in &span_counts {
        assert_eq!(
            counts,
            (1, 1, 1),
            "span {stamp:#x} expected (1 open, 1 event, 1 close), got {counts:?}"
        );
    }
}

#[test]
fn ringweave_level_filter_and_tap_gate() {
    let clock = RdtscClock::new();
    let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(4, 64, 4096));
    let gate = Arc::new(AtomicU8::new(0));
    let sub = RingweaveSubscriber::single(p, clock, DeliveryPolicy::Authoritative, false)
        .with_max_level(LevelFilter::INFO)
        .with_tap_gate(gate.clone());

    reset_thread_state();
    tracing::subscriber::with_default(sub, || {
        // Gate closed -> nothing emitted even at INFO.
        tracing::info!(v = 1_u64);
        tracing::trace!(v = 2_u64);

        // Open gate -> INFO emitted, TRACE still filtered by max_level.
        gate.store(1, Ordering::Relaxed);
        tracing::info!(v = 3_u64);
        tracing::trace!(v = 4_u64);

        // Close gate again -> suppressed again.
        gate.store(0, Ordering::Relaxed);
        tracing::info!(v = 5_u64);
    });

    let mut col = Collector::default();
    while r.sweep_active(64, true, &mut col) > 0 {}
    assert_eq!(col.rows.len(), 1);
    assert_eq!(col.rows[0].scalars, vec![(0, ScalarTag::U64, 3)]);
}

static TEST_OUTER_SITE: DirectSite = DirectSite {
    target: "test::weave",
    name: "outer",
    level: 2,
    fields: &["req", "ok"],
};
static TEST_INNER_SITE: DirectSite = DirectSite {
    target: "test::weave",
    name: "inner",
    level: 2,
    fields: &["route", "status"],
};
static TEST_EVENT_SITE: DirectSite = DirectSite {
    target: "test::weave",
    name: "ev",
    level: 2,
    fields: &["user", "msg"],
};
static TEST_TAP_SITE: TapSite = TapSite::new(
    "test::tap",
    "probe",
    0,
    &["a", "b"],
    0,
);

#[test]
fn weave_span_size_nesting_and_spill_encoding() {
    assert_eq!(size_of::<WeaveSpan>(), 16);

    let clock = RdtscClock::new();
    let (p, mut r) = pool::<EventSlot<&'static DirectSite>>(Config::fixed(4, 64, 8192));
    let sink = Arc::new(DirectSink::single(p, clock, DeliveryPolicy::Authoritative));

    let long_str = "x".repeat(300); // forces >256B heap-scratch fallback path

    let (outer_stamp, inner_stamp) = with_local_direct(sink, || {
        assert_eq!(current_parent(), 0);
        let outer = WeaveSpan::open_2(
            &TEST_OUTER_SITE,
            (0, ScalarTag::U64, 100),
            (1, ScalarTag::Bool, 1),
        );
        let os = outer.stamp();
        assert_ne!(os, 0);
        assert_eq!(current_parent(), os);

        let inner = WeaveSpan::open_str_u64(&TEST_INNER_SITE, (0, "/v1/pay"), (1, 200));
        let is = inner.stamp();
        assert_eq!(inner.prev_parent(), os);
        assert_eq!(current_parent(), is);

        emit_event_str2(&TEST_EVENT_SITE, (0, "u_12345"), (1, "ok"));
        emit_event_str2(&TEST_EVENT_SITE, (0, &long_str), (1, "fallback"));

        drop(inner);
        assert_eq!(current_parent(), os);

        emit_event_2(
            &TEST_EVENT_SITE,
            (0, ScalarTag::U64, 9),
            (1, ScalarTag::I64, (-3_i64) as u64),
        );

        drop(outer);
        assert_eq!(current_parent(), 0);
        (os, is)
    });

    let mut col = Collector::default();
    while r.sweep_active(64, true, &mut col) > 0 {}

    assert_eq!(col.rows.len(), 7);
    // 0: Open(outer)
    assert_eq!(col.rows[0].kind, Kind::Open);
    assert_eq!(col.rows[0].stamp, outer_stamp);
    assert_eq!(col.rows[0].related, 0);
    assert_eq!(
        col.rows[0].scalars,
        vec![(0, ScalarTag::U64, 100), (1, ScalarTag::Bool, 1)]
    );

    // 1: Open(inner) with stack spill
    assert_eq!(col.rows[1].kind, Kind::Open);
    assert_eq!(col.rows[1].stamp, inner_stamp);
    assert_eq!(col.rows[1].related, outer_stamp);
    assert_eq!(col.rows[1].scalars, vec![(1, ScalarTag::U64, 200)]);
    assert_eq!(
        col.rows[1].spills,
        vec![(0, SpillTag::Utf8, b"/v1/pay".to_vec())]
    );

    // 2: Event(str2 short stack spill)
    assert_eq!(col.rows[2].kind, Kind::Event);
    assert_eq!(col.rows[2].related, inner_stamp);
    assert_eq!(
        col.rows[2].spills,
        vec![
            (0, SpillTag::Utf8, b"u_12345".to_vec()),
            (1, SpillTag::Utf8, b"ok".to_vec()),
        ]
    );

    // 3: Event(str2 >256B fallback spill)
    assert_eq!(col.rows[3].kind, Kind::Event);
    assert_eq!(col.rows[3].related, inner_stamp);
    assert_eq!(
        col.rows[3].spills,
        vec![
            (0, SpillTag::Utf8, long_str.as_bytes().to_vec()),
            (1, SpillTag::Utf8, b"fallback".to_vec()),
        ]
    );

    // 4: Close(inner)
    assert_eq!(col.rows[4].kind, Kind::Close);
    assert_eq!(col.rows[4].related, inner_stamp);

    // 5: Event(scalar) in outer
    assert_eq!(col.rows[5].kind, Kind::Event);
    assert_eq!(col.rows[5].related, outer_stamp);
    assert_eq!(
        col.rows[5].scalars,
        vec![(0, ScalarTag::U64, 9), (1, ScalarTag::I64, (-3_i64) as u64)]
    );

    // 6: Close(outer)
    assert_eq!(col.rows[6].kind, Kind::Close);
    assert_eq!(col.rows[6].related, outer_stamp);
}

#[test]
fn weave_16_thread_lossless_conservation() {
    const THREADS: usize = 16;
    const CYCLES: usize = 2_000;
    let expected_rows = THREADS * CYCLES * 3;

    let clock = RdtscClock::new();
    let (pool, readers) = ShardedPool::<EventSlot<&'static DirectSite>>::new(
        4,
        Config::growable(16, 64, 1024, 4096),
    );
    let driver = ShardedDriver::spawn(
        readers,
        |_| Collector::default(),
        ParkedWake::default(),
        512,
    );
    let sink = Arc::new(DirectSink::sharded(pool, clock, DeliveryPolicy::Authoritative));
    let drops = sink.drop_stats();
    let go = Barrier::new(THREADS);

    thread::scope(|s| {
        for tid in 0..THREADS {
            let sink = sink.clone();
            let go = &go;
            s.spawn(move || {
                with_local_direct(sink, || {
                    go.wait();
                    for seq in 0..CYCLES as u64 {
                        let _span = WeaveSpan::open_2(
                            &TEST_OUTER_SITE,
                            (0, ScalarTag::U64, tid as u64),
                            (1, ScalarTag::Bool, 1),
                        );
                        emit_event_2(
                            &TEST_EVENT_SITE,
                            (0, ScalarTag::U64, seq),
                            (1, ScalarTag::I64, -1_i64 as u64),
                        );
                    }
                });
            });
        }
    });

    let collectors = driver.shutdown_all();
    assert_eq!(drops.total_dropped(), 0);
    let rows: Vec<DecodedRow> = collectors.into_iter().flat_map(|c| c.rows).collect();
    assert_eq!(rows.len(), expected_rows);

    let mut span_counts: HashMap<u64, (u8, u8, u8)> = HashMap::with_capacity(THREADS * CYCLES);
    for row in &rows {
        match row.kind {
            Kind::Open => {
                assert_eq!(row.related, 0);
                span_counts.entry(row.stamp).or_default().0 += 1;
            }
            Kind::Event => {
                assert_ne!(row.related, 0);
                span_counts.entry(row.related).or_default().1 += 1;
            }
            Kind::Close => {
                assert_ne!(row.related, 0);
                span_counts.entry(row.related).or_default().2 += 1;
            }
            other => panic!("unexpected kind {other:?}"),
        }
    }
    assert_eq!(span_counts.len(), THREADS * CYCLES);
    for (&stamp, &counts) in &span_counts {
        assert_eq!(counts, (1, 1, 1), "span {stamp:#x} counts={counts:?}");
    }
}

#[test]
fn tap_site_dynamic_toggle_on_and_off() {
    let clock = RdtscClock::new();
    let (p, mut r) = pool::<EventSlot<&'static DirectSite>>(Config::fixed(4, 64, 4096));
    let sink = Arc::new(DirectSink::single(p, clock, DeliveryPolicy::Authoritative));
    let lazy_evals = AtomicUsize::new(0);

    TEST_TAP_SITE.set_mask(0);

    with_local_direct(sink, || {
        // Off: zero emissions, lazy closure never evaluated, disabled span is a no-op.
        tap_event_2(
            &TEST_TAP_SITE,
            (0, ScalarTag::U64, 1),
            (1, ScalarTag::U64, 2),
        );
        tap_event_2_lazy(&TEST_TAP_SITE, || {
            lazy_evals.fetch_add(1, Ordering::Relaxed);
            ((0, ScalarTag::U64, 10), (1, ScalarTag::U64, 20))
        });
        let dormant_span = WeaveSpan::open_tap_2(
            &TEST_TAP_SITE,
            (0, ScalarTag::U64, 3),
            (1, ScalarTag::U64, 4),
        );
        assert!(dormant_span.is_disabled());
        assert_eq!(current_parent(), 0);
        drop(dormant_span);

        // Turn on bit 0 & bit 2.
        TEST_TAP_SITE.enable_bits(0b0101);
        assert!(TEST_TAP_SITE.is_enabled());
        assert_eq!(TEST_TAP_SITE.mask(), 0b0101);

        let active_span = WeaveSpan::open_tap_2(
            &TEST_TAP_SITE,
            (0, ScalarTag::U64, 30),
            (1, ScalarTag::U64, 40),
        );
        assert!(!active_span.is_disabled());
        assert_eq!(current_parent(), active_span.stamp());

        tap_event_2_lazy(&TEST_TAP_SITE, || {
            lazy_evals.fetch_add(1, Ordering::Relaxed);
            ((0, ScalarTag::U64, 50), (1, ScalarTag::U64, 60))
        });
        drop(active_span);
        assert_eq!(current_parent(), 0);

        // Turn off again.
        TEST_TAP_SITE.disable_bits(0b0101);
        assert!(!TEST_TAP_SITE.is_enabled());
        tap_event_2(
            &TEST_TAP_SITE,
            (0, ScalarTag::U64, 99),
            (1, ScalarTag::U64, 100),
        );
    });

    assert_eq!(lazy_evals.load(Ordering::Relaxed), 1);

    let mut col = Collector::default();
    while r.sweep_active(64, true, &mut col) > 0 {}

    // Only the active span Open + lazy Event + span Close = 3 rows.
    assert_eq!(col.rows.len(), 3);
    assert_eq!(col.rows[0].kind, Kind::Open);
    assert_eq!(col.rows[1].kind, Kind::Event);
    assert_eq!(col.rows[1].related, col.rows[0].stamp);
    assert_eq!(col.rows[2].kind, Kind::Close);
    assert_eq!(col.rows[2].related, col.rows[0].stamp);
}
