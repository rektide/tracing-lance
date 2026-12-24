//! Independent hardware zone & CPU placement map.
//!
//! This module has **zero** dependency on `trace-lease`, elastic workers, or
//! `compio`, allowing both Row (`trace-lease`) and Column (`trace-column`)
//! engines to share a single O(1) CPU-to-zone topology table and safe
//! CPU-hint / affinity wrappers backed by `trace-cpu-hint`.
//!
//! Note on hardware qualification: synthetic zone partitions created via
//! [`HardwareTopology::synthetic_zones`] (or single-L3 hosts discovered via
//! [`HardwareTopology::discover_linux`]) exercise routing logic and software
//! lane placement, but do not by themselves qualify physical multi-socket NUMA
//! locality.

use std::io;

/// Maximum logical CPU ID indexed directly in O(1) by [`HardwareTopology`].
pub const MAX_CPUS: usize = 1024;

/// Compact zero-based identifier of a hardware coherence or affinity zone.
pub type ZoneId = u16;

/// Diagnostic snapshot of glibc's automatic per-thread `rseq` registration
/// alongside the current `(cpu_id, node_id)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RseqInfo {
    pub active: bool,
    pub cpu_id: u32,
    pub node_id: u32,
    pub rseq_size: u32,
    pub rseq_offset: isize,
}

/// Probe `rseq` status and read the current `(cpu_id, node_id)` via `trace-cpu-hint`.
pub fn probe_rseq() -> RseqInfo {
    let probe = trace_cpu_hint::probe();
    let (cpu_id, node_id) = trace_cpu_and_node();
    RseqInfo {
        active: probe.rseq_active,
        cpu_id,
        node_id,
        rseq_size: probe.rseq_size,
        rseq_offset: probe.rseq_offset,
    }
}

/// Fast (~0.5 ns) read of the current logical CPU ID via `trace-cpu-hint`.
#[inline(always)]
pub fn current_cpu_id() -> u32 {
    trace_cpu_hint::current_cpu_id() as u32
}

/// Fast (~0.5 ns) read of `(cpu_id, node_id)` via `trace-cpu-hint`.
#[inline(always)]
pub fn current_cpu_and_node() -> (u32, u32) {
    trace_cpu_and_node()
}

#[inline(always)]
fn trace_cpu_and_node() -> (u32, u32) {
    let (cpu, node) = trace_cpu_hint::current_cpu_and_node();
    (cpu as u32, node as u32)
}

/// Upper bound on logical CPU IDs available on this host (`>= 1`).
pub fn possible_cpus() -> usize {
    trace_cpu_hint::possible_cpus()
}

/// Pin the calling OS thread to the given logical CPU set via `trace-cpu-hint`.
pub fn pin_current_thread(cpus: &[usize]) -> io::Result<()> {
    trace_cpu_hint::pin_current_thread(cpus)
}

/// Read the calling OS thread's current allowed logical CPU list bounded by
/// [`possible_cpus`].
///
/// On Linux, parses `Cpus_allowed_list` from `/proc/thread-self/status` safely
/// with zero `unsafe` code. On non-Linux platforms, returns `0..possible_cpus()`.
pub fn allowed_cpus() -> io::Result<Vec<usize>> {
    allowed_cpus_bounded(possible_cpus())
}

/// Read the calling OS thread's current allowed logical CPU list, returning
/// sorted unique logical CPU IDs strictly less than `max_cpus`.
pub fn allowed_cpus_bounded(max_cpus: usize) -> io::Result<Vec<usize>> {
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

/// Static description of one hardware coherence/affinity zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneSpec {
    pub id: ZoneId,
    pub cpus: Vec<usize>,
    pub numa_node: u32,
}

/// Immutable O(1) CPU-to-Zone lookup table plus per-zone CPU affinity sets.
#[derive(Clone, Debug)]
pub struct HardwareTopology {
    zones: Vec<ZoneSpec>,
    cpu_to_zone: Box<[ZoneId; MAX_CPUS]>,
    num_cpus: usize,
}

impl HardwareTopology {
    /// Construct a single global zone containing `0..num_cpus`.
    pub fn single_global(num_cpus: usize) -> Self {
        let num_cpus = num_cpus.clamp(1, MAX_CPUS);
        Self::from_zones(vec![ZoneSpec {
            id: 0,
            cpus: (0..num_cpus).collect(),
            numa_node: 0,
        }])
    }

    /// Partition `0..num_cpus` into `num_zones` contiguous synthetic zones
    /// (e.g. 2 zones of 8 CPUs or 4 zones of 4 CPUs on a 16-CPU host).
    ///
    /// Synthetic zones are useful for deterministic routing tests and software
    /// sharding; they do not imply distinct physical NUMA or L3 domains.
    pub fn synthetic_zones(num_cpus: usize, num_zones: usize) -> Self {
        let num_cpus = num_cpus.clamp(1, MAX_CPUS);
        let num_zones = num_zones.clamp(1, num_cpus);
        let base = num_cpus / num_zones;
        let rem = num_cpus % num_zones;
        let mut zones = Vec::with_capacity(num_zones);
        let mut next_cpu = 0usize;
        for z in 0..num_zones {
            let count = base + usize::from(z < rem);
            let cpus: Vec<usize> = (next_cpu..next_cpu + count).collect();
            next_cpu += count;
            zones.push(ZoneSpec {
                id: z as ZoneId,
                cpus,
                numa_node: z as u32,
            });
        }
        Self::from_zones(zones)
    }

    /// Build a topology directly from explicit [`ZoneSpec`] entries.
    ///
    /// Panics if `zones` is empty or if `spec.id as usize != idx`.
    pub fn from_zones(zones: Vec<ZoneSpec>) -> Self {
        assert!(!zones.is_empty(), "HardwareTopology requires >= 1 zone");
        let mut cpu_to_zone = Box::new([0 as ZoneId; MAX_CPUS]);
        let mut max_cpu = 0usize;
        for (idx, spec) in zones.iter().enumerate() {
            assert_eq!(
                spec.id as usize, idx,
                "ZoneSpec::id must match contiguous zone index"
            );
            for &cpu in &spec.cpus {
                if cpu < MAX_CPUS {
                    cpu_to_zone[cpu] = spec.id;
                    max_cpu = max_cpu.max(cpu + 1);
                }
            }
        }
        Self {
            zones,
            cpu_to_zone,
            num_cpus: max_cpu.max(1),
        }
    }

    /// Discover Linux L3 cache domains intersected with current thread affinity,
    /// falling back gracefully to [`HardwareTopology::single_global`].
    pub fn discover_linux() -> Self {
        let num_cpus = possible_cpus().clamp(1, MAX_CPUS);
        let allowed =
            allowed_cpus_bounded(num_cpus).unwrap_or_else(|_| (0..num_cpus).collect());
        if allowed.is_empty() {
            return Self::single_global(num_cpus);
        }

        let mut domain_groups: Vec<Vec<usize>> = Vec::new();
        let mut seen_cpus = vec![false; num_cpus];

        for &cpu in &allowed {
            if cpu >= num_cpus || seen_cpus[cpu] {
                continue;
            }
            let shared = read_l3_shared_cpus(cpu)
                .map(|list| {
                    list.into_iter()
                        .filter(|c| *c < num_cpus && allowed.contains(c))
                        .collect::<Vec<_>>()
                })
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| vec![cpu]);
            for &c in &shared {
                seen_cpus[c] = true;
            }
            domain_groups.push(shared);
        }

        if domain_groups.is_empty() {
            return Self::single_global(num_cpus);
        }

        let zones = domain_groups
            .into_iter()
            .enumerate()
            .map(|(i, mut cpus)| {
                cpus.sort_unstable();
                cpus.dedup();
                ZoneSpec {
                    id: i as ZoneId,
                    cpus,
                    numa_node: 0,
                }
            })
            .collect();
        Self::from_zones(zones)
    }

    /// Return the [`ZoneId`] assigned to logical CPU `cpu` in O(1).
    #[inline(always)]
    pub fn zone_for_cpu(&self, cpu: u32) -> ZoneId {
        let idx = cpu as usize;
        if idx < MAX_CPUS {
            self.cpu_to_zone[idx]
        } else {
            0
        }
    }

    /// Return the [`ZoneId`] for the calling thread's current CPU hint.
    #[inline(always)]
    pub fn current_zone(&self) -> ZoneId {
        self.zone_for_cpu(current_cpu_id())
    }

    /// Return all configured [`ZoneSpec`] entries.
    #[inline]
    pub fn zones(&self) -> &[ZoneSpec] {
        &self.zones
    }

    /// Return the [`ZoneSpec`] for `zone`.
    #[inline]
    pub fn zone_spec(&self, zone: usize) -> &ZoneSpec {
        &self.zones[zone]
    }

    /// Number of configured zones (`>= 1`).
    #[inline]
    pub fn zone_count(&self) -> usize {
        self.zones.len()
    }

    /// Upper bound on mapped logical CPU IDs (`>= 1`).
    #[inline]
    pub fn num_cpus(&self) -> usize {
        self.num_cpus
    }
}

/// Strategy controlling how a producer selects its target [`ZoneId`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum RoutingMode {
    /// Sample `trace-cpu-hint` (`rseq` / `sched_getcpu`) once per grant boundary
    /// and route to `topology.zone_for_cpu(cpu)`.
    #[default]
    GrantBoundaryRseq,
    /// Bind once on first emit via per-thread seed modulo `zone_count` and
    /// never re-sample CPU affinity.
    StaticTls,
    /// Always route to a fixed zone (clamped to `zone_count - 1`).
    PinnedZone(ZoneId),
}

fn read_l3_shared_cpus(cpu: usize) -> Option<Vec<usize>> {
    for index in 0..8 {
        let base = format!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}");
        let level = std::fs::read_to_string(format!("{base}/level")).ok()?;
        if level.trim() == "3" {
            let list = std::fs::read_to_string(format!("{base}/shared_cpu_list")).ok()?;
            return parse_cpu_list_bounded(&list, MAX_CPUS);
        }
    }
    None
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

    #[test]
    fn synthetic_zones_and_from_zones_map_cpus_in_o1() {
        let topo = HardwareTopology::synthetic_zones(8, 2);
        assert_eq!(topo.zone_count(), 2);
        assert_eq!(topo.num_cpus(), 8);
        assert_eq!(topo.zone_spec(0).cpus, vec![0, 1, 2, 3]);
        assert_eq!(topo.zone_spec(1).cpus, vec![4, 5, 6, 7]);
        for c in 0..4u32 {
            assert_eq!(topo.zone_for_cpu(c), 0);
        }
        for c in 4..8u32 {
            assert_eq!(topo.zone_for_cpu(c), 1);
        }
        assert_eq!(topo.zone_for_cpu(MAX_CPUS as u32 + 10), 0);

        let single = HardwareTopology::single_global(4);
        assert_eq!(single.zone_count(), 1);
        assert_eq!(single.zone_for_cpu(3), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn allowed_cpus_reflects_pin_current_thread() {
        let allowed = allowed_cpus().expect("read initial allowed CPUs");
        assert!(!allowed.is_empty());
        let target: Vec<usize> = allowed.iter().copied().take(2).collect();
        let expected = target.clone();
        std::thread::spawn(move || {
            pin_current_thread(&target).expect("pin worker thread");
            let mask = allowed_cpus().expect("read worker allowed CPUs");
            assert_eq!(mask, expected);
        })
        .join()
        .expect("affinity worker thread panicked");
    }
}
