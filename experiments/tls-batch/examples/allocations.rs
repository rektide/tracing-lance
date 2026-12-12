//! Count requested heap bytes separately from the throughput comparison.
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};
use std::{alloc::System, hint::black_box};
use tls_batch::{Capture, Geometry, Observation, Opaque, Reader, Reject, pool};
use tracing_subscriber::prelude::*;

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn event() {
    tracing::info!(n = 42_u64, text = "inline", "hello {}", black_box(1));
}

fn cycle() {
    let span = tracing::info_span!("request", label = "green");
    tracing::info!(parent: &span, ok = true, length = 64_u64);
}

fn drain(reader: &mut Reader<Observation>, batch: &mut Vec<Observation>) -> usize {
    let mut cut = reader.cut();
    let n = cut.remaining();
    while cut.visit(batch).is_some() {
        black_box(batch.as_slice());
        batch.clear();
    }
    n
}

fn main() {
    let geometry = Geometry {
        blocks: 64,
        rows_per_block: 64,
        quantum: 32,
        probes: 4,
    };
    let mut region = Region::new(GLOBAL);
    let (tx, mut reader) = pool(geometry);
    let setup = region.change_and_reset();
    let mut batch = Vec::with_capacity(geometry.quantum);
    let output = region.change();
    let ingress = tx.clone();
    let layer = Capture::new(Opaque::Render, move |row| ingress.offer(row).unwrap());
    let subscriber = tracing_subscriber::registry().with(layer);
    let (events, spans, seed) = tracing::subscriber::with_default(subscriber, || {
        // Warm the two callsites, registry and TLS. No printing inside regions.
        event();
        cycle();
        assert_eq!(drain(&mut reader, &mut batch), 4);
        region.reset();
        for _ in 0..1000 {
            event();
        }
        assert_eq!(drain(&mut reader, &mut batch), 1000);
        let events = region.change_and_reset();
        for _ in 0..1000 {
            cycle();
        }
        assert_eq!(drain(&mut reader, &mut batch), 3000);
        let spans = region.change();
        event();
        let mut cut = reader.cut();
        while cut.visit(&mut batch).is_some() {}
        (events, spans, batch.pop().unwrap())
    });
    // No consumer progress until the full offer fails.
    region.reset();
    let slots = geometry.blocks * geometry.rows_per_block;
    for _ in 0..slots {
        tx.offer(black_box(seed.clone())).unwrap();
    }
    assert_eq!(tx.offer(seed), Err(Reject::FullWindow));
    assert_eq!(drain(&mut reader, &mut batch), slots);
    let fill = region.change();
    println!("pool (model {} B): {setup:?}", geometry.heap_bytes::<Observation>());
    println!("output: {output:?}");
    println!("fill/reject/cut/drain: {fill:?}");
    println!("1,000 warm events: {events:?}");
    println!("1,000 warm open/event/close: {spans:?}");
}
