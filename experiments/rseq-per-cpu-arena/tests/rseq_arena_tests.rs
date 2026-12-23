#![deny(unsafe_code)]

use rseq_per_cpu_arena::{
    ArenaConfig, ArenaMode, EmitError, current_cpu_id, current_mm_cid, num_possible_cpus,
    per_cpu_arena, probe_rseq, reset_current_thread_affinity, set_current_thread_affinity,
};
use std::{
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
};

/// 64-byte cache-line-aligned payload matching `trace_event::EventSlot` size,
/// carrying deterministic integrity words across all 64 bytes to catch any torn
/// writes or ABA slot aliasing.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CheckedSlot {
    tid: u64,
    seq: u64,
    w2: u64,
    w3: u64,
    w4: u64,
    w5: u64,
    w6: u64,
    checksum: u64,
}

const _: () = assert!(size_of::<CheckedSlot>() == 64);

impl CheckedSlot {
    #[inline]
    fn new(tid: u64, seq: u64) -> Self {
        let w2 = tid.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ seq;
        let w3 = seq.wrapping_mul(0xBF58_476D_1CE4_E5B9) ^ tid.rotate_left(17);
        let w4 = w2.wrapping_add(w3);
        let w5 = w3 ^ 0xA5A5_5A5A_F0F0_0F0F;
        let w6 = (tid << 32) | (seq & 0xFFFF_FFFF);
        let checksum = tid ^ seq ^ w2 ^ w3 ^ w4 ^ w5 ^ w6 ^ 0xDEAD_BEEF_CAFE_BABEu64;
        Self {
            tid,
            seq,
            w2,
            w3,
            w4,
            w5,
            w6,
            checksum,
        }
    }

    #[inline]
    fn verify(&self) {
        let expected = Self::new(self.tid, self.seq);
        assert_eq!(
            *self, expected,
            "corrupted or torn 64B slot for tid={} seq={}",
            self.tid, self.seq
        );
    }
}

/// Exact bitset tracker verifying every `(tid, seq)` in `0..threads x 0..per_thread`
/// is observed strictly once (zero drops, zero duplicates).
struct ExactConservationTracker {
    per_thread: usize,
    words_per_thread: usize,
    bits: Vec<u64>,
    received: usize,
}

impl ExactConservationTracker {
    fn new(threads: usize, per_thread: usize) -> Self {
        let words_per_thread = per_thread.div_ceil(64);
        Self {
            per_thread,
            words_per_thread,
            bits: vec![0u64; threads * words_per_thread],
            received: 0,
        }
    }

    #[inline]
    fn record(&mut self, slot: &CheckedSlot) {
        slot.verify();
        let tid = slot.tid as usize;
        let seq = slot.seq as usize;
        assert!(
            seq < self.per_thread,
            "out-of-range seq={seq} for tid={tid} (max {})",
            self.per_thread
        );
        let idx = tid * self.words_per_thread + (seq >> 6);
        let mask = 1u64 << (seq & 63);
        assert_eq!(
            self.bits[idx] & mask,
            0,
            "DUPLICATE event observed: tid={tid}, seq={seq}"
        );
        self.bits[idx] |= mask;
        self.received += 1;
    }

    fn assert_complete(&self, threads: usize) {
        let expected_total = threads * self.per_thread;
        assert_eq!(
            self.received, expected_total,
            "row conservation failed: received {} != expected {expected_total}",
            self.received
        );
        for tid in 0..threads {
            let base = tid * self.words_per_thread;
            let full_words = self.per_thread / 64;
            let rem_bits = self.per_thread % 64;
            for w in 0..full_words {
                assert_eq!(
                    self.bits[base + w],
                    u64::MAX,
                    "missing events for tid={tid} in word {w}: {:#018x}",
                    self.bits[base + w]
                );
            }
            if rem_bits > 0 {
                let want = (1u64 << rem_bits) - 1;
                assert_eq!(
                    self.bits[base + full_words],
                    want,
                    "missing tail events for tid={tid}: {:#018x} != {:#018x}",
                    self.bits[base + full_words],
                    want
                );
            }
        }
    }
}

#[test]
fn test_rseq_probe_and_basic_single_thread() {
    let probe = probe_rseq();
    eprintln!("[probe] {probe:?}");

    assert!(probe.active, "glibc rseq must be active on Linux >= 4.18");
    assert!(
        probe.rseq_size >= 32,
        "expected __rseq_size >= 32, got {}",
        probe.rseq_size
    );
    assert!(probe.cpu_id >= 0, "expected cpu_id >= 0, got {}", probe.cpu_id);
    assert!(
        (probe.cpu_id as usize) < probe.possible_cpus,
        "cpu_id {} >= possible_cpus {}",
        probe.cpu_id,
        probe.possible_cpus
    );
    assert!(
        probe.mm_cid_supported,
        "expected mm_cid active on Linux 7.3, got probe={probe:?}"
    );
    assert!(current_cpu_id().is_some());
    assert!(current_mm_cid().is_some());

    // Exercise all three modes: single-thread emit, wraparound across multiple
    // laps, full-ring refusal + intact return, and zero-copy slice drain.
    for mode in [ArenaMode::RseqCpu, ArenaMode::RseqMmCid, ArenaMode::AtomicCpu] {
        // Pin thread to CPU 0 briefly to deterministically fill a 64-slot ring.
        let pinned = set_current_thread_affinity(0);
        let (arena, mut consumer) =
            per_cpu_arena::<CheckedSlot>(ArenaConfig::with_capacity_and_mode(64, mode))
                .expect("rseq arena creation must succeed");

        assert_eq!(arena.num_arenas(), num_possible_cpus());
        assert_eq!(arena.ring_capacity(), 64);

        // Fill all 64 slots on CPU 0 (or mm_cid 0).
        for seq in 0..64u64 {
            arena
                .try_emit(CheckedSlot::new(0, seq))
                .expect("room available for first 64 slots");
        }

        // 65th slot must refuse with Full and return payload intact.
        let overflow = CheckedSlot::new(0, 64);
        let err = arena.try_emit(overflow).expect_err("ring must be full");
        assert!(matches!(err.0, EmitError::Full { .. }), "got {:?}", err.0);
        assert_eq!(err.1, overflow);

        // Drain 20 slots (forcing ring wraparound on next 20 emits!).
        let mut drained = Vec::new();
        let n = consumer.sweep(20, |slice| drained.extend_from_slice(slice));
        assert_eq!(n, 20);
        for (i, slot) in drained.iter().enumerate() {
            assert_eq!(*slot, CheckedSlot::new(0, i as u64));
        }

        // Emit 20 more slots (wrapping indices 0..20 on lap 2!).
        for seq in 64..84u64 {
            arena
                .try_emit(CheckedSlot::new(0, seq))
                .expect("20 slots freed after partial drain");
        }

        // Drain the remaining 64 slots across the ring wrap boundary.
        let n2 = consumer.drain_until_quiescent(128, |slice| drained.extend_from_slice(slice));
        assert_eq!(n2, 64);
        assert_eq!(drained.len(), 84);
        for (i, slot) in drained.iter().enumerate() {
            assert_eq!(*slot, CheckedSlot::new(0, i as u64));
        }
        assert_eq!(consumer.pending_reserved(), 0);

        if pinned {
            reset_current_thread_affinity(probe.possible_cpus);
        }
    }
}

fn run_oversubscribed_torture(mode: ArenaMode) {
    const THREADS: usize = 64;
    const PER_THREAD: usize = 100_000;
    const RING_CAP: usize = 4096;

    let cpus = num_possible_cpus();
    let (arena, mut consumer) =
        per_cpu_arena::<CheckedSlot>(ArenaConfig::with_capacity_and_mode(RING_CAP, mode))
            .expect("rseq arena creation must succeed");

    let start_barrier = Arc::new(Barrier::new(THREADS + 1));
    let done_producers = Arc::new(AtomicUsize::new(0));
    let mut tracker = ExactConservationTracker::new(THREADS, PER_THREAD);

    thread::scope(|s| {
        for tid in 0..THREADS {
            let arena = arena.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                // Start clustered onto a small rotating subset of CPUs so 64
                // threads fight for the same physical cores and force heavy
                // preemptions & migrations right inside the rseq CS!
                let mut target_cpu = tid % cpus.clamp(1, 4);
                set_current_thread_affinity(target_cpu);
                barrier.wait();

                for seq in 0..PER_THREAD {
                    arena
                        .emit_blocking(CheckedSlot::new(tid as u64, seq as u64))
                        .expect("consumer alive");

                    // Periodically migrate across CPUs and yield mid-burst to
                    // force real kernel preemption/migration rseq aborts.
                    if (seq & 511) == 511 {
                        target_cpu = (target_cpu + 1 + (tid & 3)) % cpus;
                        set_current_thread_affinity(target_cpu);
                    } else if (seq & 127) == 127 {
                        thread::yield_now();
                    }
                }
                reset_current_thread_affinity(cpus);
                done.fetch_add(1, Ordering::Release);
            });
        }

        // Release all 64 producer threads simultaneously.
        start_barrier.wait();

        loop {
            let got = consumer.sweep(512, |slice| {
                for slot in slice {
                    tracker.record(slot);
                }
            });
            if got == 0 {
                if done_producers.load(Ordering::Acquire) == THREADS {
                    break;
                }
                thread::yield_now();
            }
        }

        consumer.drain_until_quiescent(1024, |slice| {
            for slot in slice {
                tracker.record(slot);
            }
        });
    });

    tracker.assert_complete(THREADS);
    let stats = arena.stats();
    let total_events = (THREADS * PER_THREAD) as u64;
    let abort_rate_pct = (stats.total_rseq_aborts as f64) * 100.0 / (total_events as f64);
    eprintln!(
        "[torture {mode:?}] events={total_events} rseq_aborts={} ({abort_rate_pct:.5}%) full_retries={} arenas={} mem={:.2} MiB",
        stats.total_rseq_aborts,
        stats.total_full_retries,
        stats.num_arenas,
        stats.memory_bytes as f64 / (1024.0 * 1024.0),
    );
    assert!(
        stats.total_rseq_aborts > 0,
        "expected real kernel rseq aborts > 0 under 64-thread migration torture ({mode:?}), got 0"
    );
}

#[test]
fn test_forced_preemption_and_migration_torture() {
    run_oversubscribed_torture(ArenaMode::RseqCpu);
}

#[test]
fn test_forced_preemption_and_migration_torture_mm_cid() {
    run_oversubscribed_torture(ArenaMode::RseqMmCid);
}

#[test]
fn test_split_4_consumers_exact_conservation() {
    const THREADS: usize = 16;
    const PER_THREAD: usize = 50_000;
    const RING_CAP: usize = 4096;

    let (arena, consumer) = per_cpu_arena::<CheckedSlot>(ArenaConfig::with_capacity_and_mode(
        RING_CAP,
        ArenaMode::RseqCpu,
    ))
    .expect("rseq arena creation must succeed");

    let consumers = consumer.split(4);
    assert_eq!(consumers.len(), 4);

    let done_producers = Arc::new(AtomicUsize::new(0));
    let start_barrier = Arc::new(Barrier::new(THREADS + 1));

    let shard_counts: Vec<usize> = thread::scope(|s| {
        let mut ch = Vec::new();
        for mut cons in consumers {
            let done = done_producers.clone();
            ch.push(s.spawn(move || {
                let mut local = 0usize;
                let mut xor_acc = 0u64;
                loop {
                    let got = cons.sweep(512, |slice| {
                        for slot in slice {
                            slot.verify();
                            xor_acc ^= slot.checksum;
                            local += 1;
                        }
                    });
                    if got == 0 {
                        if done.load(Ordering::Acquire) == THREADS {
                            break;
                        }
                        thread::yield_now();
                    }
                }
                cons.drain_until_quiescent(1024, |slice| {
                    for slot in slice {
                        slot.verify();
                        xor_acc ^= slot.checksum;
                        local += 1;
                    }
                });
                (local, xor_acc)
            }));
        }

        for tid in 0..THREADS {
            let arena = arena.clone();
            let barrier = start_barrier.clone();
            let done = done_producers.clone();
            s.spawn(move || {
                barrier.wait();
                for seq in 0..PER_THREAD {
                    arena
                        .emit_blocking(CheckedSlot::new(tid as u64, seq as u64))
                        .expect("consumers alive");
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        start_barrier.wait();
        let mut total_xor = 0u64;
        let mut counts = Vec::new();
        for h in ch {
            let (cnt, x) = h.join().unwrap();
            counts.push(cnt);
            total_xor ^= x;
        }
        let mut expected_xor = 0u64;
        for tid in 0..THREADS {
            for seq in 0..PER_THREAD {
                expected_xor ^= CheckedSlot::new(tid as u64, seq as u64).checksum;
            }
        }
        assert_eq!(total_xor, expected_xor, "XOR checksum mismatch across 4 split consumers");
        counts
    });

    let total: usize = shard_counts.iter().sum();
    assert_eq!(total, THREADS * PER_THREAD);
}

#[test]
fn test_parked_thread_stranding() {
    const PARKED_THREADS: usize = 240;
    const ACTIVE_THREADS: usize = 16;
    const ACTIVE_PER_THREAD: usize = 100_000;
    const RING_CAP: usize = 4096;

    let cpus = num_possible_cpus();
    let (arena, mut consumer) = per_cpu_arena::<CheckedSlot>(ArenaConfig::with_capacity_and_mode(
        RING_CAP,
        ArenaMode::RseqCpu,
    ))
    .expect("rseq arena creation must succeed");

    let parked_emitted = Arc::new(AtomicUsize::new(0));
    let active_done = Arc::new(AtomicUsize::new(0));
    let release_parked = Arc::new((Mutex::new(false), Condvar::new()));
    let active_start = Arc::new(Barrier::new(ACTIVE_THREADS + 1));

    let mut parked_seen = vec![false; PARKED_THREADS];
    let mut active_tracker = ExactConservationTracker::new(ACTIVE_THREADS, ACTIVE_PER_THREAD);
    let parked_verified = AtomicBool::new(false);

    thread::scope(|s| {
        // 1. Spawn 240 threads that emit 1 event each and park indefinitely.
        for pid in 0..PARKED_THREADS {
            let arena = arena.clone();
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            s.spawn(move || {
                // Encode parked thread IDs with high bit set in tid so we can
                // distinguish them cleanly from active threads.
                arena
                    .emit_blocking(CheckedSlot::new(0x1000_0000 + pid as u64, 0))
                    .expect("consumer alive");
                emitted.fetch_add(1, Ordering::Release);

                // Park indefinitely until the test finishes draining & verifying!
                let (mu, cv) = &*gate;
                let mut done = mu.lock().unwrap();
                while !*done {
                    done = cv.wait(done).unwrap();
                }
            });
        }

        // Wait until all 240 parked threads have emitted their 1 event.
        while parked_emitted.load(Ordering::Acquire) < PARKED_THREADS {
            thread::yield_now();
        }

        // 2. Spawn 16 active threads emitting 100k events each while the 240 stay parked!
        for aid in 0..ACTIVE_THREADS {
            let arena = arena.clone();
            let start = active_start.clone();
            let done = active_done.clone();
            s.spawn(move || {
                start.wait();
                for seq in 0..ACTIVE_PER_THREAD {
                    arena
                        .emit_blocking(CheckedSlot::new(aid as u64, seq as u64))
                        .expect("consumer alive");
                }
                done.fetch_add(1, Ordering::Release);
            });
        }

        active_start.wait();

        let mut handle_slice = |slice: &[CheckedSlot]| {
            for slot in slice {
                slot.verify();
                if slot.tid >= 0x1000_0000 {
                    let pid = (slot.tid - 0x1000_0000) as usize;
                    assert_eq!(slot.seq, 0);
                    assert!(!parked_seen[pid], "duplicate parked event for pid={pid}");
                    parked_seen[pid] = true;
                } else {
                    active_tracker.record(slot);
                }
            }
        };

        loop {
            let got = consumer.sweep(512, &mut handle_slice);
            if got == 0 {
                if active_done.load(Ordering::Acquire) == ACTIVE_THREADS {
                    break;
                }
                thread::yield_now();
            }
        }

        consumer.drain_until_quiescent(1024, &mut handle_slice);

        // Verify ALL 240 parked-thread events + 1.6M active events drained
        // WHILE the 240 parked threads are STILL asleep!
        assert!(
            parked_seen.iter().all(|&seen| seen),
            "some parked-thread events were stranded! seen={}/{}",
            parked_seen.iter().filter(|&&x| x).count(),
            PARKED_THREADS
        );
        active_tracker.assert_complete(ACTIVE_THREADS);
        assert_eq!(
            arena.num_arenas(),
            cpus,
            "arena count must remain strictly P ({cpus}), never O(256 threads)"
        );
        parked_verified.store(true, Ordering::Release);

        // Now release the 240 parked threads so scope can exit cleanly.
        let (mu, cv) = &*release_parked;
        *mu.lock().unwrap() = true;
        cv.notify_all();
    });

    assert!(parked_verified.load(Ordering::Acquire));
    eprintln!(
        "[parked-stranding] 240 parked + 16x100k active = {} events drained while parked; arenas={} (strictly P, 0 recall needed); aborts={}",
        PARKED_THREADS + ACTIVE_THREADS * ACTIVE_PER_THREAD,
        arena.num_arenas(),
        arena.total_rseq_aborts(),
    );
}
