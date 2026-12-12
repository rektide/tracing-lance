use super::*;
use std::{sync::Barrier, thread};

#[test]
fn no_probe_window_and_refusal_keeps_the_owned_row() {
    let (pool, mut reader) = pool(64, 64);
    let mut stream = Cursor::default();
    for n in 0..4096 {
        let result = pool.offer(&mut stream, n.to_string()).unwrap();
        if n == 256 {
            assert_eq!(result, Admission::Granted(4));
            assert_eq!(pool.free_blocks(), 59);
        }
    }
    let last = String::from("retry me");
    let addr = last.as_ptr();
    let (refusal, last) = pool.offer(&mut stream, last).unwrap_err();
    assert_eq!(refusal, Refusal::NoGrant);
    assert_eq!(last.as_ptr(), addr);
    let mut out = Vec::with_capacity(4097);
    assert!(reader.visit(&mut out, 64, false).retired);
    assert_eq!(pool.offer(&mut stream, last), Ok(Admission::Granted(0)));
    for _ in 0..64 {
        reader.visit(&mut out, 64, true);
    }
    for (i, value) in out[..4096].iter().enumerate() {
        assert_eq!(value, &i.to_string());
    }
    assert_eq!(out[4096].as_ptr(), addr);
    assert_eq!(pool.free_blocks(), 64);
}

#[test]
fn one_stream_survives_reversed_scan_and_cross_thread_handoff() {
    let (pool, mut reader) = pool(2, 2);
    let mut stream = Cursor::default();
    let mut out = Vec::with_capacity(4);
    reader.visit(&mut out, 2, false); // next visit will see the successor first
    pool.offer(&mut stream, "open").unwrap();
    pool.offer(&mut stream, "update").unwrap();
    thread::scope(|s| {
        s.spawn(|| pool.offer(&mut stream, "close").unwrap()).join().unwrap();
    });
    assert!(reader.visit(&mut out, 2, false).waiting_for_prior);
    for _ in 0..2 {
        reader.visit(&mut out, 2, true);
    }
    assert_eq!(out, ["open", "update", "close"]);
}

#[test]
fn successor_does_not_wait_for_recycling_after_full_predecessor_drains() {
    let (pool, mut reader) = pool(2, 1);
    let mut cursor = Cursor::default();
    pool.offer(&mut cursor, 1).unwrap();
    pool.offer(&mut cursor, 2).unwrap();
    // Simulate a dormant old cursor paused inside ticket validation.
    let held = pool.blocks[0].loan.try_lock().unwrap();
    let mut out = Vec::with_capacity(3);
    assert!(!reader.visit(&mut out, 1, false).retired);
    assert!(reader.visit(&mut out, 1, false).retired);
    assert_eq!(out, [1, 2]);
    assert_eq!(pool.free_blocks(), 1);
    drop(held);
    assert!(reader.visit(&mut out, 1, false).retired);
}

#[test]
fn sleeping_writer_does_not_own_capacity_or_alias_its_successor() {
    let (pool, mut reader) = pool(1, 4);
    let gate = Barrier::new(2);
    let mut out = Vec::with_capacity(3);
    thread::scope(|s| {
        s.spawn(|| {
            let mut old = Cursor::default();
            pool.offer(&mut old, 1).unwrap();
            gate.wait();
            gate.wait();
            assert_eq!(pool.offer(&mut old, 3), Err((Refusal::NoGrant, 3)));
            gate.wait();
            gate.wait();
            pool.offer(&mut old, 3).unwrap();
        });
        gate.wait();
        assert!(reader.visit(&mut out, 1, true).retired);
        assert_eq!(out, [1]);
        pool.offer(&mut Cursor::default(), 2).unwrap();
        gate.wait();
        gate.wait();
        assert!(reader.visit(&mut out, 1, true).retired);
        gate.wait();
    });
    reader.visit(&mut out, 1, true);
    assert_eq!(out, [1, 2, 3]);
}

#[test]
fn committed_prefix_is_readable_during_uncommitted_write() {
    let (pool, mut reader) = pool(2, 3);
    let mut cursor = Cursor::default();
    pool.offer(&mut cursor, 1u64).unwrap();
    let gate = Barrier::new(2);
    let mut out = Vec::with_capacity(3);
    thread::scope(|s| {
        s.spawn(|| {
            let mut loan = pool.blocks[0].loan.try_lock().unwrap();
            let mut write = loan.tx.write_chunk(1).unwrap();
            write.as_mut_slices().0[0] = 2;
            gate.wait();
            gate.wait();
            write.commit_all();
            gate.wait();
            gate.wait();
        });
        gate.wait();
        assert!(!reader.visit(&mut out, 3, true).retired);
        assert_eq!(out, [1]);
        pool.offer(&mut Cursor::default(), 3).unwrap();
        reader.visit(&mut out, 3, true);
        assert_eq!(out, [1, 3]);
        gate.wait();
        gate.wait();
        assert!(!reader.visit(&mut out, 3, true).retired);
        gate.wait();
    });
    assert_eq!(out, [1, 3, 2]);
    out.clear();
    reader.visit(&mut out, 1, true);
    assert!(reader.visit(&mut out, 1, true).retired);
    assert_eq!(pool.free_blocks(), 2);
}

#[test]
fn no_grant_can_mean_partial_blocks_not_saturation() {
    let (pool, mut reader) = pool(4, 64);
    for _ in 0..4 {
        pool.offer(&mut Cursor::default(), 1).unwrap();
    }
    let mut next = Cursor::default();
    assert_eq!(pool.offer(&mut next, 2), Err((Refusal::NoGrant, 2)));
    let mut out = Vec::with_capacity(5);
    reader.visit(&mut out, 64, true);
    pool.offer(&mut next, 2).unwrap();
}

#[test]
fn returned_rows_retry_in_order_with_a_small_pool() {
    let (pool, mut reader) = pool(5, 7);
    let mut expected = [0; 12];
    let mut out = Vec::with_capacity(3);
    thread::scope(|s| {
        let threads: Vec<_> = (0..12)
            .map(|id| {
                let tx = &pool;
                s.spawn(move || {
                    let mut cursor = Cursor::default();
                    for i in 0..2000 {
                        let mut row = (id, i);
                        while let Err((err, returned)) = tx.offer(&mut cursor, row) {
                            assert!(matches!(err, Refusal::Busy | Refusal::NoGrant));
                            row = returned;
                            thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        let mut visits = 0;
        while threads.iter().any(|t| !t.is_finished()) || pool.free_blocks() != 5 {
            visits += 1;
            let t = reader.visit(&mut out, 3, visits % 16 < 5);
            for (id, i) in out.drain(..) {
                assert_eq!(expected[id], i);
                expected[id] += 1;
            }
            if t.rows == 0 {
                thread::yield_now()
            }
        }
    });
    assert_eq!(expected, [2000; 12]);
}
