//! Zero-`unsafe` CPU-hint compatibility shim backed by [`trace_cpu_hint`].
//!
//! All low-level platform intrinsics (`rseq`, `sched_getcpu`,
//! `sched_setaffinity`) live in the shared workspace leaf crate
//! `trace-cpu-hint`.

pub use trace_cpu_hint::{
    CpuProbe, HintBackend, current_cpu_and_node, current_cpu_id, pin_current_thread,
    possible_cpus, probe,
};

/// Diagnostic snapshot of glibc's per-thread `rseq` registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RseqProbeInfo {
    pub active: bool,
    pub cpu_id: u32,
    pub rseq_size: u32,
    pub rseq_offset: isize,
}

/// Probe glibc `rseq` availability and report diagnostic info.
pub fn probe_rseq() -> RseqProbeInfo {
    let info = trace_cpu_hint::probe();
    RseqProbeInfo {
        active: info.rseq_active,
        cpu_id: trace_cpu_hint::current_cpu_id() as u32,
        rseq_size: info.rseq_size,
        rseq_offset: info.rseq_offset,
    }
}

/// Upper bound on logical CPU IDs on this host (always >= 1).
#[inline]
pub fn num_logical_cpus() -> usize {
    trace_cpu_hint::possible_cpus()
}
