//! Safe hardware CPU/NUMA probe and thread-affinity wrappers delegating to
//! `trace-cpu-hint`.
//!
//! This module contains zero `unsafe` code (crate root enforces
//! `#![forbid(unsafe_code)]`).

use std::io;

/// Diagnostic probe of glibc's automatic per-thread `rseq` registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RseqInfo {
    pub active: bool,
    pub cpu_id: u32,
    pub node_id: u32,
    pub rseq_size: u32,
    pub rseq_offset: isize,
}

/// Probe glibc `rseq` status and read the current `(cpu_id, node_id)`.
pub fn probe_rseq() -> RseqInfo {
    let probe = trace_cpu_hint::probe();
    let (cpu_id, node_id) = trace_cpu_hint::current_cpu_and_node();
    RseqInfo {
        active: probe.rseq_active,
        cpu_id: cpu_id as u32,
        node_id: node_id as u32,
        rseq_size: probe.rseq_size,
        rseq_offset: probe.rseq_offset,
    }
}

/// Ultra-fast (~0.5 ns) read of the current logical CPU ID via `trace-cpu-hint`.
#[inline(always)]
pub fn current_cpu_id() -> u32 {
    trace_cpu_hint::current_cpu_id() as u32
}

/// Ultra-fast (~0.5 ns) read of `(cpu_id, node_id)` via `trace-cpu-hint`.
#[inline(always)]
pub fn current_cpu_and_node() -> (u32, u32) {
    let (cpu, node) = trace_cpu_hint::current_cpu_and_node();
    (cpu as u32, node as u32)
}

/// Pin the calling OS thread to the given logical CPU set via `trace-cpu-hint`.
pub fn pin_current_thread(cpus: &[usize]) -> io::Result<()> {
    trace_cpu_hint::pin_current_thread(cpus)
}

/// Read the calling OS thread's current affinity mask.
///
/// On Linux, reads `Cpus_allowed_list` from `/proc/thread-self/status` without
/// `unsafe` code, returning sorted logical CPU IDs strictly less than `max_cpus`.
pub fn get_current_thread_affinity(max_cpus: usize) -> io::Result<Vec<usize>> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/thread-self/status")?;
        let list = status
            .lines()
            .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing Cpus_allowed_list in /proc/thread-self/status",
                )
            })?;
        parse_cpu_list_bounded(list, max_cpus).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid Cpus_allowed_list in /proc/thread-self/status",
            )
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok((0..max_cpus.max(1)).collect())
    }
}

/// Number of logical CPUs available on this host.
pub fn num_logical_cpus() -> usize {
    trace_cpu_hint::possible_cpus()
}

#[cfg(any(target_os = "linux", test))]
fn parse_cpu_list_bounded(text: &str, max_cpus: usize) -> Option<Vec<usize>> {
    let mut out = Vec::new();
    for part in text.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((lo, hi)) = part.split_once('-') {
            let lo = lo.trim().parse::<usize>().ok()?;
            let hi = hi.trim().parse::<usize>().ok()?;
            if lo > hi {
                return None;
            }
            if lo < max_cpus {
                let end = hi.min(max_cpus - 1);
                out.extend(lo..=end);
            }
        } else {
            let cpu = part.parse::<usize>().ok()?;
            if cpu < max_cpus {
                out.push(cpu);
            }
        }
    }
    out.sort_unstable();
    out.dedup();
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_cpu_list_bounded_handles_ranges_and_limits() {
        assert_eq!(parse_cpu_list_bounded("0-3\n", 16), Some(vec![0, 1, 2, 3]));
        assert_eq!(parse_cpu_list_bounded("0-7", 4), Some(vec![0, 1, 2, 3]));
        assert_eq!(
            parse_cpu_list_bounded("0,2,4-6,9", 8),
            Some(vec![0, 2, 4, 5, 6])
        );
        assert_eq!(parse_cpu_list_bounded("0-15", 0), Some(vec![]));
        assert_eq!(parse_cpu_list_bounded("5-2", 16), None);
        assert_eq!(parse_cpu_list_bounded("bad", 16), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn get_current_thread_affinity_reflects_pin() {
        let ncpus = num_logical_cpus();
        let target = if ncpus >= 2 { vec![0, 1] } else { vec![0] };
        let expected = target.clone();
        std::thread::spawn(move || {
            pin_current_thread(&target).expect("pin thread");
            let mask = get_current_thread_affinity(ncpus).expect("read affinity");
            assert_eq!(mask, expected);
        })
        .join()
        .expect("affinity worker thread panicked");
    }
}
