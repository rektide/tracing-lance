//! Isolated OS/hardware CPU-hint intrinsics (`#[allow(unsafe_code)]` boundary).
//!
//! All `unsafe` in `trace-cpu-hint` lives strictly inside this module:
//! - Reading glibc's per-thread `struct rseq` (`cpu_id` @ 4, `node_id` @ 20)
//!   via `%fs:0 + __rseq_offset` (x86_64) or `tpidr_el0 + __rseq_offset` (aarch64).
//! - Calling `libc::sched_getcpu()` as a Linux fallback when `rseq` is inactive.
//! - Calling `libc::sched_setaffinity()` for deterministic thread pinning on Linux.

use std::io;

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod rseq {
    use core::ptr::{addr_of, read_volatile};

    const MIN_RSEQ_CPU_SIZE: u32 = 8;
    const MIN_RSEQ_NODE_SIZE: u32 = 24;

    /// Userspace layout of Linux `struct rseq` (`/usr/include/linux/rseq.h`).
    #[repr(C, align(32))]
    #[allow(dead_code)]
    struct RseqAbi {
        cpu_id_start: u32,
        cpu_id: u32,
        rseq_cs: u64,
        flags: u32,
        node_id: u32,
        mm_cid: u32,
        slice_ctrl: u32,
    }

    const _: () = {
        assert!(core::mem::offset_of!(RseqAbi, cpu_id) == 4);
        assert!(core::mem::offset_of!(RseqAbi, node_id) == 20);
    };

    unsafe extern "C" {
        static __rseq_offset: isize;
        static __rseq_size: u32;
    }

    #[inline(always)]
    fn current_rseq_ptr() -> *const RseqAbi {
        let tp: *const u8;
        // SAFETY: On Linux glibc, `%fs:0` (x86_64) / `tpidr_el0` (aarch64) holds
        // the calling thread's TCB pointer (constant for the thread's lifetime),
        // and `__rseq_offset` is a read-only symbol initialized before `main`.
        unsafe {
            #[cfg(target_arch = "x86_64")]
            core::arch::asm!(
                "mov {}, fs:[0]",
                out(reg) tp,
                options(nostack, pure, readonly, preserves_flags),
            );
            #[cfg(target_arch = "aarch64")]
            core::arch::asm!(
                "mrs {}, tpidr_el0",
                out(reg) tp,
                options(nomem, nostack, pure, preserves_flags),
            );
            tp.wrapping_byte_offset(__rseq_offset).cast::<RseqAbi>()
        }
    }

    pub(crate) fn meta() -> (u32, isize) {
        // SAFETY: `__rseq_size` and `__rseq_offset` are static glibc ABI symbols.
        unsafe { (__rseq_size, __rseq_offset) }
    }

    #[inline(always)]
    pub(crate) fn try_cpu_id() -> Option<usize> {
        // SAFETY: `__rseq_size >= 8` guarantees `cpu_id` (offset 4) is mapped in
        // the calling thread's `struct rseq`; volatile load observes live kernel updates.
        unsafe {
            if __rseq_size < MIN_RSEQ_CPU_SIZE {
                return None;
            }
            let ptr = current_rseq_ptr();
            let cpu = read_volatile(addr_of!((*ptr).cpu_id)) as i32;
            usize::try_from(cpu).ok()
        }
    }

    #[inline(always)]
    pub(crate) fn try_cpu_and_node() -> Option<(usize, usize)> {
        // SAFETY: `__rseq_size >= 24` guarantees both `cpu_id` (offset 4) and
        // `node_id` (offset 20) are mapped in the calling thread's `struct rseq`.
        unsafe {
            if __rseq_size < MIN_RSEQ_NODE_SIZE {
                return None;
            }
            let ptr = current_rseq_ptr();
            let cpu = read_volatile(addr_of!((*ptr).cpu_id)) as i32;
            let cpu = usize::try_from(cpu).ok()?;
            let node = read_volatile(addr_of!((*ptr).node_id)) as usize;
            Some((cpu, node))
        }
    }
}

#[cfg(not(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
mod rseq {
    pub(crate) fn meta() -> (u32, isize) {
        (0, 0)
    }

    #[inline(always)]
    pub(crate) fn try_cpu_id() -> Option<usize> {
        None
    }

    #[inline(always)]
    pub(crate) fn try_cpu_and_node() -> Option<(usize, usize)> {
        None
    }
}

pub(crate) use rseq::{
    meta as rseq_meta, try_cpu_and_node as try_rseq_cpu_and_node, try_cpu_id as try_rseq_cpu_id,
};

/// Query the calling thread's CPU via `libc::sched_getcpu` on Linux.
#[cold]
#[inline(never)]
pub(crate) fn sched_getcpu() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `sched_getcpu` is thread-safe and takes no pointer arguments.
        let cpu = unsafe { libc::sched_getcpu() };
        usize::try_from(cpu).ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

/// Pin the calling OS thread to the given logical CPU set via `sched_setaffinity`.
pub(crate) fn pin_current_thread(cpus: &[usize]) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        if cpus.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot pin thread to an empty CPU set",
            ));
        }
        // SAFETY: `cpu_set_t` is POD, initialized via `CPU_ZERO`, bounds-checked
        // against `CPU_SETSIZE`, and `sched_setaffinity(0, ...)` targets only the
        // calling thread.
        unsafe {
            let mut set: libc::cpu_set_t = core::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            let mut any = false;
            for &cpu in cpus {
                if cpu < libc::CPU_SETSIZE as usize {
                    libc::CPU_SET(cpu, &mut set);
                    any = true;
                }
            }
            if !any {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "no valid CPU IDs < CPU_SETSIZE",
                ));
            }
            if libc::sched_setaffinity(0, core::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpus;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "thread CPU pinning is only supported on Linux",
        ))
    }
}
