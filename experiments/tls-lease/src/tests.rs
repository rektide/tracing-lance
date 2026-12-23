use crate::{hazard_lease, safe_grants};
use std::{
    sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

#[test]
fn safe_grants_order_and_zero_copy_slices() {
    let (pool, mut reader) = safe_grants::pool(2, 2);
    let mut cursor = safe_grants::Cursor::default();
    let mut out = Vec::new();
    // Advance next so successor block is visited first.
    reader.visit_slices(2, false, |s1, s2| {
        out.extend_from_slice(s1);
        out.extend_from_slice(s2);
    });
    pool.offer(&mut cursor, 10u64).unwrap();
    pool.offer(&mut cursor, 20u64).unwrap();
    thread::scope(|s| {
        s.spawn(|| pool.offer(&mut cursor, 30u64).unwrap())
            .join()
            .unwrap();
    });
    assert!(
        reader
            .visit_slices(2, false, |s1, s2| {
                out.extend_from_slice(s1);
                out.extend_from_slice(s2);
            })
            .waiting_for_prior
    );
    for _ in 0..3 {
        reader.sweep_active(2, true, |s1, s2| {
            out.extend_from_slice(s1);
            out.extend_from_slice(s2);
        });
    }
    assert_eq!(out, [10, 20, 30]);
    assert_eq!(pool.free_blocks(), 2);
}

#[test]
fn hazard_lease_refusal_keeps_owned_value_and_order() {
    let cfg = hazard_lease::Config::fixed(4, 4);
    let (pool, mut reader) = hazard_lease::pool(cfg);
    let mut stream = hazard_lease::Cursor::default();
    for n in 0..16 {
        pool.offer(&mut stream, n.to_string()).unwrap();
    }
    let last = String::from("keep-my-alloc");
    let addr = last.as_ptr();
    let (refusal, last) = pool.offer(&mut stream, last).unwrap_err();
    assert_eq!(refusal, hazard_lease::Refusal::NoGrant);
    assert_eq!(last.as_ptr(), addr);

    let mut out = Vec::new();
    reader.sweep_active(4, false, |s1, s2| {
        out.extend(s1.iter().cloned());
        out.extend(s2.iter().cloned());
    });
    assert_eq!(out.len(), 16);
    assert_eq!(pool.free_blocks(), 4);
    // Full retirement requires zero membarriers!
    assert_eq!(reader.stats().membarriers, 0);
    assert_eq!(reader.stats().full_retires, 4);

    pool.offer(&mut stream, last).unwrap();
    reader.sweep_active(4, true, |s1, s2| {
        out.extend(s1.iter().cloned());
        out.extend(s2.iter().cloned());
    });
    assert_eq!(out.len(), 17);
    assert_eq!(out[16], "keep-my-alloc");
    assert_eq!(reader.stats().membarriers, 1);
    assert_eq!(pool.free_blocks(), 4);
}

#[test]
fn hazard_lease_parked_writer_recalled_and_reused_safely() {
    // 1 block of depth 4: forces reuse of the exact same physical block by a new writer
    // while the old writer is parked and later wakes up with a stale Cursor!
    let cfg = hazard_lease::Config::fixed(1, 4);
    let (pool, mut reader) = hazard_lease::pool(cfg);
    let gate = Barrier::new(2);
    let mut out = Vec::new();

    thread::scope(|s| {
        s.spawn(|| {
            let mut old = hazard_lease::Cursor::default();
            pool.offer(&mut old, 1u64).unwrap();
            gate.wait(); // 1: parked while reader recalls & new writer takes block 0
            gate.wait(); // 2: wake up while new writer holds block 0 (new generation!)
            assert_eq!(
                pool.offer(&mut old, 3),
                Err((hazard_lease::Refusal::NoGrant, 3))
            );
            gate.wait(); // 3: let reader recall block 0 again
            gate.wait(); // 4: now block 0 is free again; old cursor gets new grant
            pool.offer(&mut old, 3).unwrap();
        });

        gate.wait(); // 1
        reader.sweep_active(4, true, |s1, s2| {
            out.extend_from_slice(s1);
            out.extend_from_slice(s2);
        });
        assert_eq!(out, [1]);
        assert_eq!(pool.free_blocks(), 1);

        // New writer claims the exact same physical block 0!
        pool.offer(&mut hazard_lease::Cursor::default(), 2).unwrap();
        gate.wait(); // 2
        gate.wait(); // 3

        reader.sweep_active(4, true, |s1, s2| {
            out.extend_from_slice(s1);
            out.extend_from_slice(s2);
        });
        assert_eq!(out, [1, 2]);
        assert_eq!(pool.free_blocks(), 1);
        gate.wait(); // 4
    });

    reader.sweep_active(4, true, |s1, s2| {
        out.extend_from_slice(s1);
        out.extend_from_slice(s2);
    });
    assert_eq!(out, [1, 2, 3]);
    assert_eq!(pool.free_blocks(), 1);
}

#[test]
fn hazard_lease_committed_prefix_drains_while_writer_pinned_mid_push() {
    let cfg = hazard_lease::Config::fixed(2, 4);
    let (pool, mut reader) = hazard_lease::pool(cfg);
    let mut cursor = hazard_lease::Cursor::default();
    pool.offer(&mut cursor, 100u64).unwrap();
    let gate = Barrier::new(2);
    let mut out = Vec::new();

    thread::scope(|s| {
        s.spawn(|| {
            // Simulate a writer pinned mid-push (between writing slot and committing tail).
            let ticket = 1u64 << 16;
            pool.test_write_end_uncommitted(0, ticket, |tx| {
                let mut chunk = tx.write_chunk(1).unwrap();
                chunk.as_mut_slices().0[0] = 200;
                gate.wait(); // 1: reader drains prefix [100] and attempts recall while pinned!
                gate.wait(); // 2: commit row 200 while still pinned
                chunk.commit_all();
                gate.wait(); // 3: reader drains [200], still cannot recycle while pinned!
                gate.wait(); // 4: exit closure -> unpins!
            });
        });

        gate.wait(); // 1
        reader.sweep_active(4, true, |s1, s2| {
            out.extend_from_slice(s1);
            out.extend_from_slice(s2);
        });
        // Earlier committed prefix [100] drained, block 0 NOT recycled because writer is pinned!
        assert_eq!(out, [100]);
        assert_eq!(pool.free_blocks(), 1); // only block 1 is free

        // Another writer can still use block 1 independently!
        pool.offer(&mut hazard_lease::Cursor::default(), 300)
            .unwrap();
        gate.wait(); // 2
        gate.wait(); // 3

        reader.sweep_active(4, true, |s1, s2| {
            out.extend_from_slice(s1);
            out.extend_from_slice(s2);
        });
        assert_eq!(out, [100, 200, 300]);
        // Block 1 retired, block 0 STILL pinned so not recycled yet!
        assert_eq!(pool.free_blocks(), 1);
        gate.wait(); // 4
    });

    // Writer unpinned! Next sweep retires block 0 without needing another membarrier.
    let mb_before = reader.stats().membarriers;
    reader.sweep_active(4, false, |s1, s2| {
        out.extend_from_slice(s1);
        out.extend_from_slice(s2);
    });
    assert_eq!(pool.free_blocks(), 2);
    assert_eq!(reader.stats().membarriers, mb_before);
}

#[test]
fn hazard_lease_grows_zero_copy_via_boxcar_and_recalls_by_age() {
    let cfg = hazard_lease::Config {
        initial_blocks: 2,
        max_blocks: 8,
        depth: 4,
        pressure_watermark: 1,
        idle_recall_sweeps: 3,
    };
    let (pool, mut reader) = hazard_lease::pool(cfg);
    assert_eq!(pool.allocated_blocks(), 2);

    // 6 distinct quiet cursors force dynamic growth from 2 -> 6 blocks without drops!
    let mut cursors: Vec<_> = (0..6).map(|_| hazard_lease::Cursor::default()).collect();
    for (i, c) in cursors.iter_mut().enumerate() {
        pool.offer(c, i as u64).unwrap();
    }
    assert_eq!(pool.allocated_blocks(), 6);
    assert_eq!(pool.free_blocks(), 0);

    let mut out = Vec::new();
    // Sweep 1: adopts grown heads and drains all 6 rows (blocks active this sweep).
    reader.sweep_active(4, false, |s1, s2| {
        out.extend_from_slice(s1);
        out.extend_from_slice(s2);
    });
    out.sort_unstable();
    assert_eq!(out, [0, 1, 2, 3, 4, 5]);
    // Sweep 2: blocks are now quiet (`idle_sweeps == 1`) while under pressure -> recalled in 1 membarrier!
    reader.sweep_active(4, false, |_, _| {});
    assert_eq!(pool.free_blocks(), 6);
    assert!(reader.stats().pressure_sweeps >= 1);

    // Now test pure age-based recall with NO pressure (1 quiet writer, 5 free blocks).
    pool.offer(&mut cursors[0], 99).unwrap();
    out.clear();
    // Sweep 1 drains 99 (idle_sweeps = 0).
    reader.sweep_active(4, false, |s1, s2| {
        out.extend_from_slice(s1);
        out.extend_from_slice(s2);
    });
    assert_eq!(out, [99]);
    assert_eq!(pool.free_blocks(), 5);
    // Sweeps 2 & 3: idle_sweeps = 1, 2 (not recalled yet).
    reader.sweep_active(4, false, |_, _| {});
    reader.sweep_active(4, false, |_, _| {});
    assert_eq!(pool.free_blocks(), 5);
    // Sweep 4: idle_sweeps == 3 -> age-based recall reclaims it!
    reader.sweep_active(4, false, |_, _| {});
    assert_eq!(pool.free_blocks(), 6);
}

#[test]
fn hazard_lease_16_thread_stress_exact_conservation_and_order() {
    const THREADS: usize = 16;
    const PER_THREAD: usize = 4_000;
    let cfg = hazard_lease::Config {
        initial_blocks: 8,
        max_blocks: 24,
        depth: 16,
        pressure_watermark: 4,
        idle_recall_sweeps: 4,
    };
    let (pool, mut reader) = hazard_lease::pool(cfg);
    let done = AtomicUsize::new(0);
    let mut expected = [0usize; THREADS];
    let mut total_seen = 0usize;

    thread::scope(|s| {
        for tid in 0..THREADS {
            let pool = &pool;
            let done = &done;
            s.spawn(move || {
                let mut cursor = hazard_lease::Cursor::default();
                for seq in 0..PER_THREAD {
                    let mut row = (tid, seq);
                    while let Err((refusal, returned)) = pool.offer(&mut cursor, row) {
                        assert_eq!(refusal, hazard_lease::Refusal::NoGrant);
                        row = returned;
                        thread::yield_now();
                    }
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        let mut sweeps = 0usize;
        loop {
            let finished = done.load(Ordering::Acquire) == THREADS;
            sweeps += 1;
            let drained = reader.sweep_active(8, finished || sweeps.is_multiple_of(32), |s1, s2| {
                for &(tid, seq) in s1.iter().chain(s2.iter()) {
                    assert_eq!(
                        seq, expected[tid],
                        "out-of-order row for cursor {tid}: got {seq}, expected {}",
                        expected[tid]
                    );
                    expected[tid] += 1;
                    total_seen += 1;
                }
            });
            if drained == 0 && finished && pool.free_blocks() == pool.allocated_blocks() {
                break;
            }
            if drained == 0 {
                thread::yield_now();
            }
        }
    });

    assert_eq!(total_seen, THREADS * PER_THREAD);
    assert_eq!(expected, [PER_THREAD; THREADS]);
    assert_eq!(pool.free_blocks(), pool.allocated_blocks());
}

#[test]
fn hazard_lease_stale_pin_does_not_block_other_tickets() {
    let cfg = hazard_lease::Config::fixed(2, 4);
    let (pool, mut reader) = hazard_lease::pool(cfg);
    pool.test_pin_ticket_raw(999u64 << 16);
    pool.offer(&mut hazard_lease::Cursor::default(), 42u64)
        .unwrap();
    let mut got = Vec::new();
    reader.sweep_active(4, true, |s1, s2| {
        got.extend_from_slice(s1);
        got.extend_from_slice(s2);
    });
    assert_eq!(got, [42]);
    assert_eq!(pool.free_blocks(), 2);
    pool.test_pin_ticket_raw(0);
}
