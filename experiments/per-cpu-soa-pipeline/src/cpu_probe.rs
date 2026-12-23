//! Isolated glibc `rseq.cpu_id` probe (~0.5 ns on x86_64 Linux) with
//! automatic fallback to `libc::sched_getcpu()`.

const MIN_RSEQ_SIZE: u32 = 8;

/// Minimal prefix of Linux `struct rseq` needed for `cpu_id` (offset 4).
#[repr(C, align(32))]
#[allow(dead_code)]
struct RseqHead {
    cpu_id_start: u32,
    cpu_id: u32,
}

/// Diagnostic snapshot of glibc's per-thread `rseq` registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RseqProbeInfo {
    pub active: bool,
    pub cpu_id: u32,
    pub rseq_size: u32,
    pub rseq_offset: isize,
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
unsafe extern "C" {
    static __rseq_offset: isize;
    static __rseq_size: u32;
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn current_rseq_head() -> *const RseqHead {
    let tp: *const u8;
    // SAFETY: On x86_64 Linux glibc, `%fs:0` stores the calling thread's TCB
    // pointer, and `__rseq_offset` is a read-only symbol set before `main`.
    unsafe {
        core::arch::asm!(
            "mov {}, fs:[0]",
            out(reg) tp,
            options(nostack, pure, readonly, preserves_flags),
        );
        tp.wrapping_byte_offset(__rseq_offset).cast::<RseqHead>()
    }
}

#[cold]
#[inline(never)]
fn fallback_cpu_id() -> u32 {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `sched_getcpu` is thread-safe and takes no pointer arguments.
        let c = unsafe { libc::sched_getcpu() };
        if c >= 0 { c as u32 } else { 0 }
    }
    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

/// Read the calling thread's current logical CPU ID (~0.5 ns via glibc `rseq`,
/// falling back to `sched_getcpu` when `rseq` is unavailable).
#[inline(always)]
pub fn current_cpu_id() -> u32 {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `__rseq_size >= 8` guarantees `RseqHead::cpu_id` is mapped in
        // the calling thread's TCB; volatile read observes live kernel updates.
        unsafe {
            if __rseq_size >= MIN_RSEQ_SIZE {
                let ptr = current_rseq_head();
                let cpu = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
                if cpu >= 0 {
                    return cpu as u32;
                }
            }
        }
        fallback_cpu_id()
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        fallback_cpu_id()
    }
}

/// Probe glibc `rseq` availability and report diagnostic info.
pub fn probe_rseq() -> RseqProbeInfo {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `__rseq_offset` and `__rseq_size` are static glibc ABI symbols.
        let (rseq_offset, rseq_size) = unsafe { (__rseq_offset, __rseq_size) };
        if rseq_size >= MIN_RSEQ_SIZE {
            let ptr = current_rseq_head();
            // SAFETY: `rseq_size >= 8` covers `cpu_id` in the calling thread's TCB.
            let cpu = unsafe { core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32 };
            if cpu >= 0 {
                return RseqProbeInfo {
                    active: true,
                    cpu_id: cpu as u32,
                    rseq_size,
                    rseq_offset,
                };
            }
        }
        RseqProbeInfo {
            active: false,
            cpu_id: fallback_cpu_id(),
            rseq_size,
            rseq_offset,
        }
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        RseqProbeInfo {
            active: false,
            cpu_id: fallback_cpu_id(),
            rseq_size: 0,
            rseq_offset: 0,
        }
    }
}

/// Number of online logical CPUs on this host (always >= 1).
pub fn num_logical_cpus() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}
