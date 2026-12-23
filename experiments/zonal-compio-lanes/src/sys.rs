//! Isolated hardware CPU/NUMA probe and thread-affinity wrappers (`#[allow(unsafe_code)]`).
//!
//! This module is the ONLY place in `zonal-compio-lanes` that uses `unsafe`.
//! All topology routing, elastic lane orchestration, `compio` proactor loops,
//! and affixed `tracing` front-ends compile under `#![deny(unsafe_code)]`.

use std::{io, mem::size_of};

/// Minimum `struct rseq` size covering `cpu_id` (offset 4) and `node_id` (offset 20).
const MIN_RSEQ_SIZE: u32 = 24;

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

/// Diagnostic probe of glibc's automatic per-thread `rseq` registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RseqInfo {
    pub active: bool,
    pub cpu_id: u32,
    pub node_id: u32,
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
fn thread_pointer() -> *const u8 {
    let tp: *const u8;
    // SAFETY: On x86_64 Linux glibc, `%fs:0` holds the thread's own TCB pointer,
    // which is constant for the entire lifetime of the OS thread.
    unsafe {
        core::arch::asm!(
            "mov {}, fs:[0]",
            out(reg) tp,
            options(nostack, pure, readonly, preserves_flags),
        );
    }
    tp
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn current_rseq_ptr() -> *const RseqAbi {
    // SAFETY: `__rseq_offset` is a read-only glibc symbol initialized before `main`.
    let offset = unsafe { __rseq_offset };
    thread_pointer()
        .wrapping_byte_offset(offset)
        .cast::<RseqAbi>()
}

/// Probe glibc `rseq` status and read the current `(cpu_id, node_id)`.
pub fn probe_rseq() -> RseqInfo {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `__rseq_offset` and `__rseq_size` are static glibc ABI symbols.
        let (rseq_offset, rseq_size) = unsafe { (__rseq_offset, __rseq_size) };
        if rseq_size >= MIN_RSEQ_SIZE {
            let ptr = current_rseq_ptr();
            // SAFETY: `rseq_size >= 24` guarantees `cpu_id` and `node_id` lie within
            // the current thread's mapped `struct rseq`. Volatile loads observe live
            // kernel updates without compiler caching.
            let (cpu, node) = unsafe {
                let c = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
                let n = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).node_id));
                (c, n)
            };
            if cpu >= 0 {
                return RseqInfo {
                    active: true,
                    cpu_id: cpu as u32,
                    node_id: node,
                    rseq_size,
                    rseq_offset,
                };
            }
        }
        let (cpu_id, node_id) = fallback_cpu_and_node();
        RseqInfo {
            active: false,
            cpu_id,
            node_id,
            rseq_size,
            rseq_offset,
        }
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        let (cpu_id, node_id) = fallback_cpu_and_node();
        RseqInfo {
            active: false,
            cpu_id,
            node_id,
            rseq_size: 0,
            rseq_offset: 0,
        }
    }
}

#[cold]
#[inline(never)]
fn fallback_cpu_and_node() -> (u32, u32) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `sched_getcpu` is thread-safe and has no pointer arguments.
        let c = unsafe { libc::sched_getcpu() };
        (if c >= 0 { c as u32 } else { 0 }, 0)
    }
    #[cfg(not(target_os = "linux"))]
    {
        (0, 0)
    }
}

/// Ultra-fast (~0.3 ns) read of the current logical CPU ID via glibc's `rseq`
/// TLS area, with automatic fallback to `libc::sched_getcpu`.
#[inline(always)]
pub fn current_cpu_id() -> u32 {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: Reading `__rseq_size` and volatile-reading the calling thread's
        // `rseq.cpu_id` is race-free and requires zero syscalls.
        unsafe {
            if __rseq_size >= MIN_RSEQ_SIZE {
                let ptr = current_rseq_ptr();
                let cpu = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
                if cpu >= 0 {
                    return cpu as u32;
                }
            }
        }
        fallback_cpu_and_node().0
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        fallback_cpu_and_node().0
    }
}

/// Ultra-fast (~0.3 ns) read of `(cpu_id, node_id)` via glibc's `rseq` TLS area,
/// with automatic fallback to `libc::sched_getcpu`.
#[inline(always)]
pub fn current_cpu_and_node() -> (u32, u32) {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `rseq_size >= 24` covers both `cpu_id` (offset 4) and `node_id` (offset 20).
        unsafe {
            if __rseq_size >= MIN_RSEQ_SIZE {
                let ptr = current_rseq_ptr();
                let cpu = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
                if cpu >= 0 {
                    let node = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).node_id));
                    return (cpu as u32, node);
                }
            }
        }
        fallback_cpu_and_node()
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        fallback_cpu_and_node()
    }
}

/// Pin the calling OS thread to the given logical CPU set via `sched_setaffinity`.
pub fn pin_current_thread(cpus: &[usize]) -> io::Result<()> {
    if cpus.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cannot pin thread to an empty CPU set",
        ));
    }
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `cpu_set_t` is POD, initialized with `CPU_ZERO`, bounds-checked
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
            if libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpus;
        Ok(())
    }
}

/// Read the calling OS thread's current affinity mask via `sched_getaffinity`.
pub fn get_current_thread_affinity(max_cpus: usize) -> io::Result<Vec<usize>> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `cpu_set_t` is POD and `sched_getaffinity(0, ...)` writes only to `set`.
        let set = unsafe {
            let mut set: libc::cpu_set_t = core::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            if libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), &mut set) != 0 {
                return Err(io::Error::last_os_error());
            }
            set
        };
        let limit = max_cpus.min(libc::CPU_SETSIZE as usize);
        let mut out = Vec::with_capacity(limit);
        for cpu in 0..limit {
            // SAFETY: `cpu < CPU_SETSIZE`.
            if unsafe { libc::CPU_ISSET(cpu, &set) } {
                out.push(cpu);
            }
        }
        Ok(out)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok((0..max_cpus.max(1)).collect())
    }
}

/// Number of logical CPUs available on this host.
pub fn num_logical_cpus() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}
