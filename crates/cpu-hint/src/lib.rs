//! Lightweight, zero-syscall hardware CPU/NUMA hint crate.
//!
//! # Architecture
//! - **Isolated `unsafe` boundary**: This crate sets `#![deny(unsafe_code)]` and
//!   confines all platform intrinsics (`rseq` TCB load, `sched_getcpu`,
//!   `sched_setaffinity`) strictly to `#[allow(unsafe_code)] mod arch`.
//! - **Sub-nanosecond fast path**: On Linux x86_64 and AArch64 with glibc's
//!   automatic per-thread `rseq` registration, [`current_cpu_id`] reads `cpu_id`
//!   at offset `4` (~0.5 ns, 0 syscalls) and [`current_cpu_and_node`] reads
//!   `(cpu_id @ 4, node_id @ 20)` when `rseq_size >= 24`.
//! - **Graceful fallback**: Falls back cleanly to `libc::sched_getcpu()` on
//!   Linux without active `rseq`, and to a stable per-thread TLS hash modulo
//!   [`possible_cpus`] on non-Linux platforms.

#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod arch;

use std::{
    io,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

/// Active CPU-hint backend selected for the current platform and thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HintBackend {
    /// Userspace read of glibc's per-thread `struct rseq` (`cpu_id` / `node_id`).
    LinuxRseq,
    /// Linux `libc::sched_getcpu()` vDSO/syscall fallback.
    LinuxSchedGetCpu,
    /// Stable per-thread TLS seed hash modulo [`possible_cpus`].
    PortableThreadHash,
}

/// Diagnostic snapshot of CPU-hint availability on the current host and thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuProbe {
    pub backend: HintBackend,
    pub rseq_active: bool,
    pub rseq_size: u32,
    pub rseq_offset: isize,
    pub possible_cpus: usize,
}

static POSSIBLE_CPUS: OnceLock<usize> = OnceLock::new();
static NEXT_THREAD_SEED: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static THREAD_HASH: u64 = {
        let seed = NEXT_THREAD_SEED.fetch_add(1, Ordering::Relaxed);
        mix_thread_seed(seed)
    };
}

/// Probe the current host and thread for `rseq`, fallback backend, and CPU count.
pub fn probe() -> CpuProbe {
    let possible = possible_cpus();
    let (rseq_size, rseq_offset) = arch::rseq_meta();
    let rseq_active = arch::try_rseq_cpu_id().is_some();
    let backend = if rseq_active {
        HintBackend::LinuxRseq
    } else if arch::sched_getcpu().is_some() {
        HintBackend::LinuxSchedGetCpu
    } else {
        HintBackend::PortableThreadHash
    };
    CpuProbe {
        backend,
        rseq_active,
        rseq_size,
        rseq_offset,
        possible_cpus: possible,
    }
}

/// Upper bound on logical CPU IDs on this host (always `>= 1`).
///
/// On Linux, inspects `/sys/devices/system/cpu/possible` (so `current_cpu_id() < possible_cpus()`
/// holds even under `taskset` or cgroup quotas) and falls back to
/// [`std::thread::available_parallelism`]. Cached after the first call.
pub fn possible_cpus() -> usize {
    *POSSIBLE_CPUS.get_or_init(detect_possible_cpus)
}

/// Read the calling thread's current logical CPU ID hint.
///
/// Uses glibc's per-thread `rseq.cpu_id` (~0.5 ns, zero syscalls) on supported
/// Linux targets, falling back to `libc::sched_getcpu()` on Linux without `rseq`
/// and to a stable per-thread TLS hash modulo [`possible_cpus`] elsewhere.
#[inline]
pub fn current_cpu_id() -> usize {
    if let Some(cpu) = arch::try_rseq_cpu_id() {
        return cpu;
    }
    fallback_cpu_id()
}

/// Read the calling thread's current `(cpu_id, node_id)` hint.
///
/// Reads `(cpu_id @ 4, node_id @ 20)` from glibc's `struct rseq` when
/// `rseq_size >= 24`, falling back to `(current_cpu_id(), 0)`.
#[inline]
pub fn current_cpu_and_node() -> (usize, usize) {
    if let Some(pair) = arch::try_rseq_cpu_and_node() {
        return pair;
    }
    (current_cpu_id(), 0)
}

/// Pin the calling OS thread to the given logical CPU set.
///
/// Backed by `sched_setaffinity(2)` on Linux. Returns [`io::ErrorKind::InvalidInput`]
/// for an empty or out-of-range CPU slice on Linux, and [`io::ErrorKind::Unsupported`]
/// on non-Linux platforms.
pub fn pin_current_thread(cpus: &[usize]) -> io::Result<()> {
    arch::pin_current_thread(cpus)
}

#[cold]
#[inline(never)]
fn fallback_cpu_id() -> usize {
    if let Some(cpu) = arch::sched_getcpu() {
        return cpu;
    }
    portable_thread_cpu_id(possible_cpus())
}

#[inline]
fn mix_thread_seed(seed: u64) -> u64 {
    let mut z = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Stable per-thread CPU hint in `0..cpu_count.max(1)` used on non-Linux targets.
#[inline]
pub(crate) fn portable_thread_cpu_id(cpu_count: usize) -> usize {
    let hash = THREAD_HASH.try_with(|&h| h).unwrap_or(0);
    (hash as usize) % cpu_count.max(1)
}

fn detect_possible_cpus() -> usize {
    let avail = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    #[cfg(target_os = "linux")]
    {
        let sysfs = std::fs::read_to_string("/sys/devices/system/cpu/possible")
            .ok()
            .and_then(|s| parse_cpu_list_upper_bound(&s))
            .unwrap_or(0);
        sysfs.max(avail).max(1)
    }
    #[cfg(not(target_os = "linux"))]
    {
        avail.max(1)
    }
}

/// Parse Linux sysfs CPU list format (e.g. `"0-15"`, `"0,2,4-7"`) into `max_id + 1`.
#[cfg(any(target_os = "linux", test))]
fn parse_cpu_list_upper_bound(list: &str) -> Option<usize> {
    let mut max_id: Option<usize> = None;
    for part in list.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let end = match part.split_once('-') {
            Some((_, hi)) => hi.trim().parse::<usize>().ok()?,
            None => part.parse::<usize>().ok()?,
        };
        max_id = Some(max_id.map_or(end, |prev| prev.max(end)));
    }
    max_id.and_then(|id| id.checked_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn probe_and_bounds_are_consistent() {
        let info = probe();
        assert!(info.possible_cpus >= 1);
        assert_eq!(info.possible_cpus, possible_cpus());

        let cpu = current_cpu_id();
        assert!(
            cpu < info.possible_cpus,
            "cpu={cpu} must be < possible_cpus={}",
            info.possible_cpus
        );

        let (cpu2, _node) = current_cpu_and_node();
        assert!(cpu2 < info.possible_cpus);

        #[cfg(all(
            target_os = "linux",
            target_env = "gnu",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        {
            assert!(info.rseq_active, "expected active glibc rseq on this host: {info:?}");
            assert_eq!(info.backend, HintBackend::LinuxRseq);
            assert!(info.rseq_size >= 8, "unexpected rseq_size={}", info.rseq_size);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pinning_moves_thread_and_updates_rseq_cpu_id() {
        let n = possible_cpus();
        let h0 = thread::spawn(|| {
            pin_current_thread(&[0]).expect("pin to cpu 0");
            assert_eq!(current_cpu_id(), 0);
            let (cpu, _node) = current_cpu_and_node();
            assert_eq!(cpu, 0);
        });
        h0.join().expect("cpu 0 thread panicked");

        if n >= 2 {
            let h1 = thread::spawn(|| {
                pin_current_thread(&[1]).expect("pin to cpu 1");
                assert_eq!(current_cpu_id(), 1);
                let (cpu, _node) = current_cpu_and_node();
                assert_eq!(cpu, 1);
            });
            h1.join().expect("cpu 1 thread panicked");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pin_rejects_empty_cpu_set() {
        let err = pin_current_thread(&[]).expect_err("empty CPU set must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn portable_thread_hash_fallback_is_deterministic_and_bounded() {
        let n = 16;
        let first = portable_thread_cpu_id(n);
        assert!(first < n);
        for _ in 0..64 {
            assert_eq!(portable_thread_cpu_id(n), first);
        }
        assert_eq!(portable_thread_cpu_id(0), 0);
        assert_eq!(portable_thread_cpu_id(1), 0);

        // Distinct seeds mix deterministically and span multiple buckets.
        assert_eq!(mix_thread_seed(42), mix_thread_seed(42));
        let mut seen = std::collections::HashSet::new();
        for seed in 1..=64 {
            seen.insert((mix_thread_seed(seed) as usize) % n);
        }
        assert!(seen.len() >= 8, "expected well-distributed hashes, got {seen:?}");

        // Distinct OS threads stay internally stable across repeated reads.
        let handle = thread::spawn(move || {
            let a = portable_thread_cpu_id(n);
            let b = portable_thread_cpu_id(n);
            assert_eq!(a, b);
            assert!(a < n);
        });
        handle.join().expect("worker thread panicked");
    }

    #[test]
    fn parse_cpu_list_handles_ranges_and_lists() {
        assert_eq!(parse_cpu_list_upper_bound("0\n"), Some(1));
        assert_eq!(parse_cpu_list_upper_bound("0-15\n"), Some(16));
        assert_eq!(parse_cpu_list_upper_bound("0-3,8-11"), Some(12));
        assert_eq!(parse_cpu_list_upper_bound("0,2,4,6"), Some(7));
        assert_eq!(parse_cpu_list_upper_bound(""), None);
        assert_eq!(parse_cpu_list_upper_bound("bad"), None);
    }
}
