use super::*;
use std::{sync::mpsc::sync_channel, thread};

const SMALL: Geometry = Geometry {
    blocks: 2,
    rows_per_block: 3,
    probes: 2,
    quantum: 2,
};

fn route(hint: usize) -> Cell<Route> {
    Cell::new(Route { hint, stride: 1 })
}

#[test]
fn drain_before_commit_and_before_unlock() {
    let (tx, mut reader) = pool(SMALL);
    let (pause, paused) = sync_channel(0);
    let (resume, go) = sync_channel(0);
    thread::scope(|scope| {
        let writer = &tx;
        let handle = scope.spawn(move || {
            writer.offer_at(&route(0), 1).unwrap();
            let mut loan = writer.0.loans[0].0.try_lock().unwrap();
            assert!(!writer.0.closed.load(Ordering::Acquire));
            // Use the public safe split form of push to force a pause *in*
            // the write, with an initialized but unpublished successor.
            let mut chunk = loan.write_chunk(1).unwrap();
            chunk.as_mut_slices().0[0] = 2;
            pause.send(()).unwrap();
            go.recv().unwrap();
            chunk.commit_all();
            pause.send(()).unwrap();
            go.recv().unwrap();
            drop(loan);
        });
        paused.recv().unwrap();
        let mut out = Vec::with_capacity(4);
        // This contender can reach a spare, not the half-written block.
        tx.offer_at(&route(0), 3).unwrap();
        let mut cut = reader.cut();
        assert_eq!(cut.remaining(), 2);
        while cut.visit(&mut out).is_some() {}
        assert_eq!(out, [1, 3]);
        assert!(!reader.try_seal());
        assert_eq!(tx.offer(4), Err(Reject::Closed));
        assert_eq!(reader.visit(&mut out).rows, 0);
        resume.send(()).unwrap();
        paused.recv().unwrap();
        assert!(!reader.try_seal()); // visibility does not confer reuse
        assert_eq!(reader.visit(&mut out).rows, 0);
        assert_eq!(reader.visit(&mut out).rows, 1);
        assert_eq!(out, [1, 3, 2]);
        resume.send(()).unwrap();
        handle.join().unwrap();
        assert!(reader.try_seal());
        assert_eq!(reader.cut().remaining(), 0);
    });
}

#[test]
fn idle_live_thread_pins_nothing_even_when_its_hint_is_reused() {
    let (tx, mut reader) = pool(SMALL);
    let (pause, paused) = sync_channel(0);
    let (resume, go) = sync_channel(0);
    thread::scope(|scope| {
        let writer = &tx;
        let handle = scope.spawn(move || {
            writer.offer(99).unwrap();
            pause.send(()).unwrap();
            go.recv().unwrap();
            writer.offer(100)
        });
        paused.recv().unwrap();
        let mut out = Vec::with_capacity(8);
        for _ in 0..SMALL.blocks {
            reader.visit(&mut out);
        }
        assert_eq!(out, [99]);
        for n in 1..=6 {
            tx.offer(n).unwrap();
        }
        assert_eq!(tx.offer(7), Err(Reject::FullPass));
        assert!(reader.try_seal());
        let mut cut = reader.cut();
        while cut.visit(&mut out).is_some() {}
        out.sort_unstable();
        assert_eq!(out, [1, 2, 3, 4, 5, 6, 99]);
        resume.send(()).unwrap();
        assert_eq!(handle.join().unwrap(), Err(Reject::Closed));
    });
}

#[test]
fn cut_is_finite_across_wrap_and_excludes_subsequent_offers() {
    let (tx, mut reader) = pool(SMALL);
    let home = route(0);
    for n in 1..=4 {
        tx.offer_at(&home, n).unwrap();
    }
    let mut out = Vec::with_capacity(8);
    let mut cut = reader.cut();
    assert_eq!(cut.visit(&mut out), Some(Turn { block: 0, rows: 2 }));
    tx.offer_at(&route(0), 5).unwrap();
    tx.offer_at(&home, 6).unwrap();
    while cut.visit(&mut out).is_some() {}
    assert_eq!(out, [1, 2, 4, 3]); // the spill can overtake the first block
    let mut cut = reader.cut();
    while cut.visit(&mut out).is_some() {}
    assert_eq!(out, [1, 2, 4, 3, 6, 5]);
}

#[test]
fn saturated_neighbor_cannot_starve_a_quiet_tail() {
    let (tx, mut reader) = pool(Geometry { quantum: 1, ..SMALL });
    let mut out = Vec::with_capacity(8);
    for _ in 0..32 {
        out.clear();
        tx.offer_at(&route(0), 1).unwrap();
        tx.offer_at(&route(1), 2).unwrap();
        reader.visit(&mut out);
        tx.offer_at(&route(0), 3).unwrap();
        reader.visit(&mut out);
        assert_eq!(out, [1, 2]);
        reader.visit(&mut out);
        assert_eq!(out[2], 3);
        reader.visit(&mut out);
    }
}

#[test]
fn suspended_loan_can_deny_space_but_not_stall_a_probe() {
    let (tx, mut reader) = pool(Geometry {
        probes: 1,
        rows_per_block: 1,
        ..SMALL
    });
    let home = route(0);
    let held = tx.0.loans[0].0.try_lock().unwrap();
    assert_eq!(tx.offer_at(&home, 0), Err(Reject::Busy));
    tx.offer_at(&home, 1).unwrap();
    drop(held);
    assert_eq!(tx.offer_at(&home, 2), Err(Reject::FullWindow));
    tx.offer_at(&home, 3).unwrap();
    assert_eq!(reader.cut().remaining(), 2);
}

#[test]
fn real_cross_thread_close_can_arrive_before_open() {
    use crate::{Capture, Kind, Opaque};
    use tracing_subscriber::prelude::*;

    let (tx, mut reader) = pool(SMALL);
    // Force these otherwise legal TLS choices regardless of test scheduling.
    let subscriber = tracing_subscriber::registry().with(Capture::new(Opaque::Omit, move |row| {
        tx.offer_at(&route(usize::from(row.kind == Kind::Open)), row).unwrap();
    }));
    tracing::subscriber::with_default(subscriber, || {
        let span = tracing::info_span!("mobile");
        thread::spawn(move || drop(span)).join().unwrap();
    });
    let mut rows = Vec::with_capacity(2);
    reader.visit(&mut rows);
    reader.visit(&mut rows);
    assert_eq!([rows[0].kind, rows[1].kind], [Kind::Close, Kind::Open]);
    assert_ne!(rows[0].stamp.thread, rows[1].stamp.thread);
    assert_eq!(rows[0].subject, Some(rows[1].stamp));
}

#[test]
fn a_four_full_miss_with_3840_free_slots() {
    let g = Geometry {
        blocks: 64,
        rows_per_block: 64,
        probes: 4,
        quantum: 32,
    };
    let (tx, mut reader) = pool(g);
    let (ready, fixed) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    thread::scope(|scope| {
        let resume = resume; // also disconnect the gate on assertion failure
        let source = &tx;
        scope.spawn(move || {
            let sequential = route(0);
            for n in 0..256 {
                source.offer_at(&sequential, n).unwrap();
            }
            ready.send(()).unwrap();
            paused.recv().unwrap();
        });
        fixed.recv().unwrap();
        // No reader progress, no concurrent writers; both have the same
        // view regardless of when individual heads are read.
        let mut probes = Probes::default();
        let cursor = route(0);
        assert_eq!(tx.search::<true>(&cursor, 256, &mut probes), Err(Reject::FullWindow));
        assert_eq!((probes.full, probes.busy, probes.accepted), (4, 0, None));
        assert_eq!(g.blocks * g.rows_per_block - reader.cut().remaining(), 3840);
        assert_eq!(cursor.get().hint, 4);
        tx.offer_at(&cursor, 257).unwrap();
        let mut out = Vec::with_capacity(32);
        let (turn, visible) = reader.visit_profiled(&mut out);
        assert_eq!((turn.rows, visible), (32, 64));
        resume.send(()).unwrap();
    });
}

#[test]
fn mixed_probes_are_visible_on_both_success_and_rejection() {
    let (tx, _reader) = pool(Geometry {
        blocks: 4,
        rows_per_block: 1,
        probes: 3,
        quantum: 1,
    });
    tx.offer_at(&route(0), 0).unwrap();
    let _held = tx.0.loans[1].0.try_lock().unwrap();
    let mut hit = Probes::default();
    tx.search::<true>(&route(0), 1, &mut hit).unwrap();
    assert_eq!((hit.full, hit.busy, hit.accepted), (1, 1, Some(2)));
    let mut miss = Probes::default();
    assert_eq!(tx.search::<true>(&route(0), 2, &mut miss), Err(Reject::Busy));
    assert_eq!((miss.full, miss.busy, miss.accepted), (2, 1, None));
}

#[test]
fn suspended_read_keeps_the_moved_slot_until_head_release() {
    let (tx, mut reader) = pool(Geometry { rows_per_block: 1, ..SMALL });
    tx.offer_at(&route(0), 10).unwrap();
    let (ready, fixed) = sync_channel(0);
    let (release, paused) = sync_channel(0);
    thread::scope(|scope| {
        let release = release;
        let rx = &mut reader.heads[0].rx;
        let consumer = scope.spawn(move || {
            // Pause between moving out the value and publishing the new head,
            // the two sides of the ordinary `extend(read_chunk(..))`.
            let mut chunk = rx.read_chunk(1).unwrap().into_iter();
            assert_eq!(chunk.next(), Some(10));
            ready.send(()).unwrap();
            paused.recv().unwrap();
            drop(chunk);
        });
        fixed.recv().unwrap();
        let mut paths = Probes::default();
        tx.search::<true>(&route(0), 20, &mut paths).unwrap();
        assert_eq!((paths.full, paths.accepted), (1, Some(1)));
        assert_eq!(tx.offer(30), Err(Reject::FullPass));
        release.send(()).unwrap();
        consumer.join().unwrap();
    });
    tx.offer_at(&route(0), 40).unwrap();
    let mut out = Vec::with_capacity(2);
    reader.visit(&mut out);
    reader.visit(&mut out);
    assert_eq!(out, [40, 20]);
}
