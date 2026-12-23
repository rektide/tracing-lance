//! Two-phase commit per-CPU ring arena built on Linux `rseq(2)`.
//!
//! This module contains **zero `unsafe` code** (`#![deny(unsafe_code)]` at crate
//! root). All x86_64 `rseq` assembly and lock-free slot storage live strictly
//! inside `crate::rseq_arch`.
//!
//! # Two-Phase Commit Protocol (Linux Ftrace / Aeron Pattern)
//! 1. **Phase 1 — `rseq` Slot Reservation (`0` atomic RMWs, `0` locks):**
//!    Inside a ~15-instruction restartable sequence, the emitter reads the
//!    kernel-maintained logical CPU ID (`rseq.cpu_id`, or `rseq.mm_cid`), checks
//!    capacity against CPU-local `cached_tail` (refreshing from consumer `tail`
//!    only when needed), and advances `arena[cpu].head` with a single plain
//!    non-atomic store. If preempted or migrated anywhere before that store,
//!    the kernel redirects execution to `abort_ip` (`RSEQ_SIG`-guarded), and we
//!    increment the abort counter and retry on the new core.
//! 2. **Phase 2 — Payload Write + Release Commit (`0` atomic RMWs):**
//!    Outside the `rseq` critical section, the emitter writes its 64-byte
//!    payload into `arena[cpu].slots[seq & mask]` and publishes readiness via
//!    `commit_seq[seq & mask].store(seq + 1, Ordering::Release)`.
//! 3. **Non-Blocking Zero-Copy Consumer Sweep:**
//!    The single consumer sweeps all `P` arenas, scanning contiguous committed
//!    prefixes (`commit_seq[idx].load(Ordering::Acquire) == tail + 1`), passing
//!    `&[T]` slices zero-copy to the caller's callback, and advancing
//!    `arena[cpu].tail.store(new_tail, Ordering::Release)`.
//!
//! # Preemption Between Phase 1 and Phase 2
//! If an emitter thread is preempted *after* Phase 1 (`rseq` reserve) and
//! *before* Phase 2 (`commit_seq` store), its slot's `commit_seq` still holds
//! the previous lap's sequence number (`!= tail + 1`). The consumer does **not**
//! spin or block: it immediately stops draining that CPU's ring at the
//! uncommitted slot and moves on to the remaining `P - 1` CPU arenas, returning
//! on the next sweep once the preempted thread resumes and finishes its ~10 ns
//! payload write and Release store.

use crate::rseq_arch::{
    self, ArenaMode, RawConsumer, RawProducer, ReserveOutcome, RseqProbe, new_raw_ring,
};
use std::sync::Arc;

/// Configuration for [`PerCpuArena`].
#[derive(Clone, Copy, Debug)]
pub struct ArenaConfig {
    /// Number of per-CPU arenas (`P`). Defaults to `num_possible_cpus()`.
    pub num_arenas: usize,
    /// Power-of-two slot capacity per CPU arena (default: `8192`).
    pub ring_capacity: usize,
    /// Reservation strategy (`RseqCpu`, `RseqMmCid`, or `AtomicCpu` baseline).
    pub mode: ArenaMode,
}

impl Default for ArenaConfig {
    fn default() -> Self {
        Self {
            num_arenas: rseq_arch::num_possible_cpus(),
            ring_capacity: 8192,
            mode: ArenaMode::RseqCpu,
        }
    }
}

impl ArenaConfig {
    /// Construct a config with the host's possible CPU count (`P`), given
    /// power-of-two `ring_capacity`, and reservation `mode`.
    pub fn with_capacity_and_mode(ring_capacity: usize, mode: ArenaMode) -> Self {
        Self {
            num_arenas: rseq_arch::num_possible_cpus(),
            ring_capacity,
            mode,
        }
    }
}

/// Receipt returned on a successful emission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmitReceipt {
    /// Arena index (`cpu_id` or `mm_cid`) that absorbed the event.
    pub cpu: usize,
    /// Monotonic sequence number within that arena.
    pub seq: u64,
}

/// Error returned when an emission cannot be admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmitError {
    /// The current CPU's ring arena is full (all `ring_capacity` slots occupied).
    Full { cpu: usize },
    /// The consumer closed or dropped the arena.
    Closed,
    /// `rseq` is not active or returned an out-of-range CPU / `mm_cid`.
    RseqUnavailable,
}

/// Runtime telemetry snapshot for a [`PerCpuArena`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArenaStats {
    pub num_arenas: usize,
    pub ring_capacity: usize,
    pub mode: ArenaMode,
    pub total_rseq_aborts: u64,
    pub total_full_retries: u64,
    pub memory_bytes: usize,
}

/// Shared multi-producer handle to `P` per-CPU lock-free ring arenas.
pub struct PerCpuArena<T: Copy + Send + 'static> {
    raw: Arc<RawProducer<T>>,
    mode: ArenaMode,
}

/// Exclusive single-consumer handle draining all `P` per-CPU ring arenas.
pub struct ArenaConsumer<T: Copy + Send + 'static> {
    raw: RawConsumer<T>,
    producer: Arc<PerCpuArena<T>>,
}

/// Create a paired `(Arc<PerCpuArena<T>>, ArenaConsumer<T>)`.
///
/// Validates that glibc `rseq` is active and that `config.num_arenas` covers
/// all possible CPUs on this host.
pub fn per_cpu_arena<T: Copy + Send + 'static>(
    config: ArenaConfig,
) -> Result<(Arc<PerCpuArena<T>>, ArenaConsumer<T>), EmitError> {
    let probe: RseqProbe = rseq_arch::probe_rseq();
    if !probe.active {
        return Err(EmitError::RseqUnavailable);
    }
    if config.mode == ArenaMode::RseqMmCid && !probe.mm_cid_supported {
        return Err(EmitError::RseqUnavailable);
    }
    assert!(
        config.num_arenas >= probe.possible_cpus,
        "num_arenas ({}) must be >= possible_cpus ({})",
        config.num_arenas,
        probe.possible_cpus
    );

    let (raw_prod, raw_cons) = new_raw_ring::<T>(config.num_arenas, config.ring_capacity);
    let producer = Arc::new(PerCpuArena {
        raw: raw_prod,
        mode: config.mode,
    });
    let consumer = ArenaConsumer {
        raw: raw_cons,
        producer: producer.clone(),
    };
    Ok((producer, consumer))
}

impl<T: Copy + Send + 'static> PerCpuArena<T> {
    #[inline]
    pub fn mode(&self) -> ArenaMode {
        self.mode
    }

    #[inline]
    pub fn num_arenas(&self) -> usize {
        self.raw.num_arenas()
    }

    #[inline]
    pub fn ring_capacity(&self) -> usize {
        self.raw.capacity()
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.raw.is_closed()
    }

    /// Snapshot runtime stats (including verified kernel `rseq` abort count).
    pub fn stats(&self) -> ArenaStats {
        ArenaStats {
            num_arenas: self.raw.num_arenas(),
            ring_capacity: self.raw.capacity(),
            mode: self.mode,
            total_rseq_aborts: self.raw.total_aborts(),
            total_full_retries: self.raw.total_full_retries(),
            memory_bytes: self.raw.memory_bytes(),
        }
    }

    /// Total kernel `rseq` aborts observed and safely recovered so far.
    #[inline]
    pub fn total_rseq_aborts(&self) -> u64 {
        self.raw.total_aborts()
    }

    /// Non-blocking observability emit: automatically retries kernel `rseq`
    /// aborts, returns `Err((EmitError::Full { cpu }, value))` intact if the
    /// local CPU arena is full.
    #[inline(always)]
    pub fn try_emit(&self, value: T) -> Result<EmitReceipt, (EmitError, T)> {
        if self.raw.is_closed() {
            return Err((EmitError::Closed, value));
        }
        loop {
            match self.raw.reserve(self.mode) {
                ReserveOutcome::Reserved { cpu, seq } => {
                    self.raw.write_and_commit(cpu, seq, value);
                    return Ok(EmitReceipt { cpu, seq });
                }
                ReserveOutcome::Aborted => {
                    self.raw.record_abort();
                }
                ReserveOutcome::Full { cpu } => {
                    return Err((EmitError::Full { cpu }, value));
                }
                ReserveOutcome::InvalidCpu => {
                    return Err((EmitError::RseqUnavailable, value));
                }
            }
        }
    }

    /// Authoritative lossless emit: retries on `rseq` aborts immediately and
    /// spins/yields on full-ring backpressure until admitted or closed.
    #[inline]
    pub fn emit_blocking(&self, mut value: T) -> Result<EmitReceipt, EmitError> {
        let mut spins = 0u32;
        loop {
            match self.try_emit(value) {
                Ok(receipt) => return Ok(receipt),
                Err((EmitError::Full { cpu }, v)) => {
                    value = v;
                    self.raw.record_full_retry(cpu);
                    if spins < 16 {
                        std::hint::spin_loop();
                        spins += 1;
                    } else {
                        std::thread::yield_now();
                        spins = 0;
                    }
                }
                Err((e, _)) => return Err(e),
            }
        }
    }
}

impl<T: Copy + Send + 'static> ArenaConsumer<T> {
    #[inline]
    pub fn producer(&self) -> &Arc<PerCpuArena<T>> {
        &self.producer
    }

    #[inline]
    pub fn num_arenas(&self) -> usize {
        self.raw.num_arenas()
    }

    /// Partition this consumer across `parts` disjoint consumer handles, each
    /// owning a non-overlapping subset of the `P` CPU arenas.
    pub fn split(self, parts: usize) -> Vec<Self> {
        let producer = self.producer;
        self.raw
            .split(parts)
            .into_iter()
            .map(|raw| Self {
                raw,
                producer: producer.clone(),
            })
            .collect()
    }

    pub fn close(&self) {
        self.raw.close();
    }

    /// Sweep all owned per-CPU arenas once, draining up to `max_per_arena`
    /// committed slots from each arena in zero-copy `&[T]` batches.
    ///
    /// Returns the total number of slots drained across all owned arenas.
    #[inline]
    pub fn sweep<F: FnMut(&[T])>(&mut self, max_per_arena: usize, mut on_batch: F) -> usize {
        let mut total = 0usize;
        for cpu in self.raw.arena_range() {
            total += self.raw.drain_arena(cpu, max_per_arena, &mut on_batch);
        }
        total
    }

    /// Count reserved-but-undrained slots (`sum(head - tail)`) across all arenas.
    #[inline]
    pub fn pending_reserved(&self) -> u64 {
        self.raw.pending_reserved()
    }

    /// Drain all arenas repeatedly until zero reserved slots remain (`pending_reserved() == 0`).
    /// Call only after all emitters have stopped emitting (or quiesced).
    pub fn drain_until_quiescent<F: FnMut(&[T])>(
        &mut self,
        max_per_arena: usize,
        mut on_batch: F,
    ) -> usize {
        let mut total = 0usize;
        loop {
            let got = self.sweep(max_per_arena, &mut on_batch);
            total += got;
            if got == 0 {
                if self.pending_reserved() == 0 {
                    break;
                }
                std::thread::yield_now();
            }
        }
        total
    }
}
