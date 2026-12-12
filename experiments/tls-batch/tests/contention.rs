use std::{
    sync::{Arc, Barrier},
    thread,
};
use tls_batch::{Geometry, Reject, pool};

const SMALL: Geometry = Geometry {
    blocks: 8,
    rows_per_block: 7,
    probes: 3,
    quantum: 2,
};

#[test]
fn account_for_every_success_through_concurrent_cuts_and_reuse() {
    let (tx, mut reader) = pool(SMALL);
    let start = Barrier::new(17);
    let produce = |thread| {
        let mut accepted = Vec::new();
        start.wait();
        for i in 0..5000 {
            let id = (thread, i);
            match tx.offer(id) {
                Ok(()) => accepted.push(id),
                Err(Reject::Busy | Reject::FullWindow) => {}
                other => panic!("unexpected offer {other:?}"),
            }
        }
        accepted
    };
    thread::scope(|scope| {
        let writers: Vec<_> = (0..16).map(|n| scope.spawn(move || produce(n))).collect();
        let mut actual = Vec::new();
        let mut batch = Vec::with_capacity(3);
        start.wait();
        loop {
            let done = writers.iter().all(thread::ScopedJoinHandle::is_finished);
            let mut cut = reader.cut();
            let target = cut.remaining();
            assert!(target <= SMALL.blocks * SMALL.rows_per_block);
            let before = actual.len();
            while let Some(turn) = cut.visit(&mut batch) {
                assert!(turn.rows <= SMALL.quantum);
                if batch.len() == batch.capacity() {
                    actual.append(&mut batch);
                }
            }
            actual.append(&mut batch);
            assert_eq!(actual.len() - before, target);
            if done {
                break;
            }
            thread::yield_now();
        }
        let mut expected: Vec<_> = writers.into_iter().flat_map(|w| w.join().unwrap()).collect();
        assert!(reader.try_seal());
        // Join synchronizes with all writers, including a completion racing
        // the last cut. Finish from the final sealed prefix.
        let mut cut = reader.cut();
        while cut.visit(&mut batch).is_some() {
            actual.append(&mut batch);
        }
        actual.sort_unstable();
        expected.sort_unstable();
        assert!(!expected.is_empty());
        assert_eq!(actual, expected);
    });
}

#[test]
fn churn_does_not_need_thread_retirement_or_new_blocks() {
    let (tx, mut reader) = pool(SMALL);
    let mut out = Vec::with_capacity(8);
    for round in 0..32 {
        let expected = thread::scope(|s| {
            let tx = &tx;
            let writers: Vec<_> = (0..8).map(|id| s.spawn(move || tx.offer((round, id)).map(|_| (round, id)))).collect();
            writers.into_iter().filter_map(|w| w.join().unwrap().ok()).collect::<Vec<_>>()
        });
        // Producers have exited and the same blocks have wrapped many times.
        let mut cut = reader.cut();
        while cut.visit(&mut out).is_some() {}
        out.sort_unstable();
        assert!(!expected.is_empty());
        assert_eq!(out, expected);
        out.clear();
    }
}

#[test]
fn abandonment_is_not_a_receipt_and_a_tls_hint_does_not_retain_a_run() {
    let (tx, reader) = pool(SMALL);
    let row = Arc::new(());
    let held = Arc::downgrade(&row);
    tx.offer(row).unwrap();
    drop(reader);
    assert_eq!(tx.offer(Arc::new(())), Err(Reject::Closed));
    assert!(held.upgrade().is_some()); // producer handles still own the pool
    drop(tx);
    assert!(held.upgrade().is_none()); // the offering thread is still alive

    // Even if the cached index is out of range in this run, it is only a hint.
    let (new, mut reader) = pool(Geometry { blocks: 1, probes: 1, ..SMALL });
    new.offer(42).unwrap();
    let mut out = Vec::with_capacity(1);
    reader.visit(&mut out);
    assert_eq!(out, [42]);
}
