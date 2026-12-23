//! Wave 1 Experiment 1 — Linux `rseq(2)` Per-CPU Ring Arenas.
//!
//! Isolates all x86_64 `rseq` inline/global assembly and lock-free slot storage
//! inside `#[allow(unsafe_code)] mod rseq_arch;` while enforcing
//! `#![deny(unsafe_code)]` across the rest of the crate.

#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod rseq_arch;

pub mod arena;

pub use arena::{
    ArenaConfig, ArenaConsumer, ArenaStats, EmitError, EmitReceipt, PerCpuArena, per_cpu_arena,
};
pub use rseq_arch::{
    ArenaMode, MIN_RSEQ_SIZE, RSEQ_SIG, RseqProbe, current_cpu_id, current_mm_cid,
    num_possible_cpus, probe_rseq, reset_current_thread_affinity, set_current_thread_affinity,
};
