//! Hardware-aware topology map, virtual-lane `ZonalPool<T>`, and grant-boundary
//! `rseq` CPU sampling (`ZonalCursor`).
//!
//! 100% safe Rust (`#![deny(unsafe_code)]`).

use crate::sys;
use std::sync::{
    Arc,
    atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering},
};
use trace_lease::{Admission, Config, Cursor, Pool, Reader, Refusal, SpillSized, pool};

/// Maximum logical CPU ID indexed directly in O(1) by [`HardwareTopology`].
pub const MAX_CPUS: usize = 1024;

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);
static LANE_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_LANE_SEED: usize = LANE_SEED.fetch_add(1, Ordering::Relaxed);
}

#[inline(always)]
fn thread_lane_seed() -> usize {
    THREAD_LANE_SEED.with(|s| *s)
}

/// Static description of one hardware coherence/affinity zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ZoneSpec {
    pub id: u16,
    pub cpus: Vec<usize>,
    pub numa_node: u32,
}

/// Immutable O(1) CPU-to-Zone lookup table plus per-zone CPU affinity sets.
#[derive(Clone, Debug)]
pub struct HardwareTopology {
    zones: Vec<ZoneSpec>,
    cpu_to_zone: Box<[u16; MAX_CPUS]>,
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
    /// (e.g., 2 zones of 8 CPUs or 4 zones of 4 CPUs on a 16-CPU host).
    pub fn uniform_zones(num_cpus: usize, num_zones: usize) -> Self {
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
                id: z as u16,
                cpus,
                numa_node: z as u32,
            });
        }
        Self::from_zones(zones)
    }

    /// Build a topology directly from explicit [`ZoneSpec`] entries.
    pub fn from_zones(zones: Vec<ZoneSpec>) -> Self {
        assert!(!zones.is_empty(), "HardwareTopology requires >= 1 zone");
        let mut cpu_to_zone = Box::new([0u16; MAX_CPUS]);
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
        let num_cpus = sys::num_logical_cpus().clamp(1, MAX_CPUS);
        let allowed = sys::get_current_thread_affinity(num_cpus)
            .unwrap_or_else(|_| (0..num_cpus).collect());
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
                    id: i as u16,
                    cpus,
                    numa_node: 0,
                }
            })
            .collect();
        Self::from_zones(zones)
    }

    #[inline(always)]
    pub fn zone_for_cpu(&self, cpu: u32) -> u16 {
        let idx = cpu as usize;
        if idx < MAX_CPUS {
            self.cpu_to_zone[idx]
        } else {
            0
        }
    }

    #[inline]
    pub fn zones(&self) -> &[ZoneSpec] {
        &self.zones
    }

    #[inline]
    pub fn zone_count(&self) -> usize {
        self.zones.len()
    }

    #[inline]
    pub fn num_cpus(&self) -> usize {
        self.num_cpus
    }
}

fn read_l3_shared_cpus(cpu: usize) -> Option<Vec<usize>> {
    for index in 0..8 {
        let base = format!("/sys/devices/system/cpu/cpu{cpu}/cache/index{index}");
        let level = std::fs::read_to_string(format!("{base}/level")).ok()?;
        if level.trim() == "3" {
            let list = std::fs::read_to_string(format!("{base}/shared_cpu_list")).ok()?;
            return parse_cpu_list(&list);
        }
    }
    None
}

fn parse_cpu_list(text: &str) -> Option<Vec<usize>> {
    let mut out = Vec::new();
    for part in text.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((lo, hi)) = part.split_once('-') {
            let lo = lo.trim().parse::<usize>().ok()?;
            let hi = hi.trim().parse::<usize>().ok()?;
            for c in lo..=hi {
                out.push(c);
            }
        } else {
            out.push(part.parse::<usize>().ok()?);
        }
    }
    Some(out)
}

/// Strategy used by [`ZonalPool`] when a [`ZonalCursor`] hits a block-grant boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum RoutingMode {
    /// Sample `rseq` `cpu_id` (~0.3 ns) once per block grant (`remaining == 0`)
    /// and route to `cpu_to_zone[cpu]`. Amortized cost: ~0.0003 ns/event!
    #[default]
    GrantBoundaryRseq,
    /// Baseline comparison: bind once on first emit via `thread_seed % zones`
    /// and never re-sample CPU affinity.
    StaticTls,
    /// Fixed zone override (for explicitly pinned worker pools).
    PinnedZone(u16),
}

struct ZoneLanes<T: SpillSized> {
    spec: ZoneSpec,
    lanes: Vec<Arc<Pool<T>>>,
    /// Number of active virtual lanes accepting new block grants (`1..=V`).
    /// Starts at `1` so 100% of quiet/low-rate traffic funnels into Lane 0!
    active_emitter_lanes: AtomicU16,
}

/// Multi-zone, multi-virtual-lane producer router above `trace_lease::Pool<T>`.
pub struct ZonalPool<T: SpillSized> {
    id: u64,
    topology: HardwareTopology,
    zones: Vec<ZoneLanes<T>>,
    lanes_per_zone: usize,
    depth: usize,
    spill_bytes_per_block: usize,
    routing: RoutingMode,
}

/// Per-emitter cursor caching `(zone_id, lane_id, inner Cursor)` and tracking
/// `remaining` slots and `spill_remaining` bytes until the next block-grant
/// boundary.
///
/// On the hot path (`remaining > 0`, `spill_bytes.len() <= spill_remaining`,
/// and `lane_id < active_emitter_lanes`), emitting performs **zero** topology
/// lookups and **zero** `rseq` reads.
#[derive(Default)]
pub struct ZonalCursor {
    bound_pool_id: u64,
    zone_id: u16,
    lane_id: u16,
    remaining: usize,
    spill_remaining: usize,
    inner: Cursor,
    /// Total block-grant boundary evaluations performed by this cursor.
    pub grants: u64,
    /// Number of zone migrations detected and re-homed on grant boundaries.
    pub migrations: u64,
    /// Number of intra-zone virtual-lane switches (e.g., elastic scale-up/down).
    pub lane_switches: u64,
}

impl ZonalCursor {
    #[inline]
    pub fn current_zone(&self) -> u16 {
        self.zone_id
    }

    #[inline]
    pub fn current_lane(&self) -> u16 {
        self.lane_id
    }

    #[inline]
    pub fn reset(&mut self) {
        self.bound_pool_id = 0;
        self.zone_id = 0;
        self.lane_id = 0;
        self.remaining = 0;
        self.spill_remaining = 0;
        self.inner = Cursor::default();
    }
}

/// Create a [`ZonalPool<T>`] paired with `readers[zone][lane]` for `Z` zones × `V` lanes.
///
/// Each zone starts with `active_emitter_lanes = 1` so low-rate traffic funnels
/// cleanly into Lane 0 until elastic scale-up activates `1..V`.
pub fn zonal_pool<T: SpillSized>(
    topology: HardwareTopology,
    lanes_per_zone: usize,
    pool_config: Config,
    routing: RoutingMode,
) -> (Arc<ZonalPool<T>>, Vec<Vec<Reader<T>>>) {
    assert!(lanes_per_zone >= 1, "lanes_per_zone must be >= 1");
    let mut zones = Vec::with_capacity(topology.zone_count());
    let mut readers = Vec::with_capacity(topology.zone_count());

    for spec in topology.zones().iter().cloned() {
        let mut lane_pools = Vec::with_capacity(lanes_per_zone);
        let mut lane_readers = Vec::with_capacity(lanes_per_zone);
        for _ in 0..lanes_per_zone {
            let (p, r) = pool::<T>(pool_config);
            lane_pools.push(p);
            lane_readers.push(r);
        }
        zones.push(ZoneLanes {
            spec,
            lanes: lane_pools,
            active_emitter_lanes: AtomicU16::new(1),
        });
        readers.push(lane_readers);
    }

    let zp = Arc::new(ZonalPool {
        id: NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed),
        topology,
        zones,
        lanes_per_zone,
        depth: pool_config.depth,
        spill_bytes_per_block: pool_config.spill_bytes_per_block,
        routing,
    });
    (zp, readers)
}

impl<T: SpillSized> ZonalPool<T> {
    #[inline]
    pub fn id(&self) -> u64 {
        self.id
    }

    #[inline]
    pub fn topology(&self) -> &HardwareTopology {
        &self.topology
    }

    #[inline]
    pub fn zone_count(&self) -> usize {
        self.zones.len()
    }

    #[inline]
    pub fn lanes_per_zone(&self) -> usize {
        self.lanes_per_zone
    }

    #[inline]
    pub fn zone_spec(&self, zone: usize) -> &ZoneSpec {
        &self.zones[zone].spec
    }

    #[inline]
    pub fn lane_pool(&self, zone: usize, lane: usize) -> &Arc<Pool<T>> {
        &self.zones[zone].lanes[lane]
    }

    #[inline]
    pub fn active_lanes(&self, zone: usize) -> u16 {
        self.zones[zone].active_emitter_lanes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn set_active_lanes(&self, zone: usize, count: u16) {
        let clamped = count.clamp(1, self.lanes_per_zone as u16);
        self.zones[zone]
            .active_emitter_lanes
            .store(clamped, Ordering::Release);
    }

    #[inline]
    pub fn routing(&self) -> RoutingMode {
        self.routing
    }

    #[inline(always)]
    fn can_fast_path(&self, cursor: &ZonalCursor, spill_len: usize) -> bool {
        cursor.bound_pool_id == self.id
            && cursor.remaining > 0
            && spill_len <= cursor.spill_remaining
            && cursor.lane_id
                < self.zones[cursor.zone_id as usize]
                    .active_emitter_lanes
                    .load(Ordering::Acquire)
    }

    /// Non-blocking observability emit with zero hot-path topology lookups.
    #[inline(always)]
    pub fn try_emit(
        &self,
        cursor: &mut ZonalCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, Refusal> {
        if self.can_fast_path(cursor, spill_bytes.len()) {
            let pool = &self.zones[cursor.zone_id as usize].lanes[cursor.lane_id as usize];
            match pool.try_emit(&mut cursor.inner, row, spill_bytes) {
                Ok(Admission::Continued(blk)) => {
                    cursor.remaining -= 1;
                    cursor.spill_remaining = cursor
                        .spill_remaining
                        .saturating_sub(spill_bytes.len());
                    return Ok(Admission::Continued(blk));
                }
                Ok(Admission::Granted(blk)) => {
                    // Block was recalled early by reader.
                    let active = self.zones[cursor.zone_id as usize]
                        .active_emitter_lanes
                        .load(Ordering::Acquire);
                    if cursor.lane_id < active {
                        cursor.remaining = self.depth.saturating_sub(1);
                        cursor.spill_remaining = self
                            .spill_bytes_per_block
                            .saturating_sub(spill_bytes.len());
                    } else {
                        cursor.remaining = 0;
                        cursor.spill_remaining = 0;
                    }
                    cursor.grants += 1;
                    return Ok(Admission::Granted(blk));
                }
                Err(Refusal::WrongRun) => {
                    cursor.remaining = 0;
                    cursor.spill_remaining = 0;
                    cursor.inner = Cursor::default();
                    return Err(Refusal::WrongRun);
                }
                Err(e) => return Err(e),
            }
        }
        self.emit_on_grant_boundary(cursor, row, spill_bytes, false)
    }

    /// Authoritative blocking emit with zero hot-path topology lookups.
    #[inline(always)]
    pub fn emit_blocking(
        &self,
        cursor: &mut ZonalCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<Admission, Refusal> {
        if self.can_fast_path(cursor, spill_bytes.len()) {
            let pool = &self.zones[cursor.zone_id as usize].lanes[cursor.lane_id as usize];
            match pool.emit_blocking(&mut cursor.inner, row, spill_bytes) {
                Ok(Admission::Continued(blk)) => {
                    cursor.remaining -= 1;
                    cursor.spill_remaining = cursor
                        .spill_remaining
                        .saturating_sub(spill_bytes.len());
                    return Ok(Admission::Continued(blk));
                }
                Ok(Admission::Granted(blk)) => {
                    // Block was recalled early by reader.
                    let active = self.zones[cursor.zone_id as usize]
                        .active_emitter_lanes
                        .load(Ordering::Acquire);
                    if cursor.lane_id < active {
                        cursor.remaining = self.depth.saturating_sub(1);
                        cursor.spill_remaining = self
                            .spill_bytes_per_block
                            .saturating_sub(spill_bytes.len());
                    } else {
                        cursor.remaining = 0;
                        cursor.spill_remaining = 0;
                    }
                    cursor.grants += 1;
                    return Ok(Admission::Granted(blk));
                }
                Err(Refusal::WrongRun) => {
                    cursor.remaining = 0;
                    cursor.spill_remaining = 0;
                    cursor.inner = Cursor::default();
                    return Err(Refusal::WrongRun);
                }
                Err(e) => return Err(e),
            }
        }
        self.emit_on_grant_boundary(cursor, row, spill_bytes, true)
    }

    #[cold]
    fn emit_on_grant_boundary(
        &self,
        cursor: &mut ZonalCursor,
        row: T,
        spill_bytes: &[u8],
        blocking: bool,
    ) -> Result<Admission, Refusal> {
        let seed = thread_lane_seed();
        let first_bind = cursor.bound_pool_id != self.id;

        let target_zone: u16 = match self.routing {
            RoutingMode::GrantBoundaryRseq => {
                let cpu = sys::current_cpu_id();
                self.topology.zone_for_cpu(cpu)
            }
            RoutingMode::StaticTls => {
                if first_bind {
                    (seed % self.zones.len()) as u16
                } else {
                    cursor.zone_id
                }
            }
            RoutingMode::PinnedZone(z) => z.min((self.zones.len() - 1) as u16),
        };

        let active = self.zones[target_zone as usize]
            .active_emitter_lanes
            .load(Ordering::Acquire)
            .max(1) as usize;
        let target_lane = (seed % active) as u16;

        if first_bind {
            cursor.bound_pool_id = self.id;
            cursor.zone_id = target_zone;
            cursor.lane_id = target_lane;
            cursor.remaining = 0;
            cursor.spill_remaining = 0;
            cursor.inner = Cursor::default();
        } else if target_zone != cursor.zone_id || target_lane != cursor.lane_id {
            if target_zone != cursor.zone_id {
                cursor.migrations += 1;
            }
            if target_lane != cursor.lane_id {
                cursor.lane_switches += 1;
            }
            cursor.zone_id = target_zone;
            cursor.lane_id = target_lane;
            cursor.remaining = 0;
            cursor.spill_remaining = 0;
            cursor.inner = Cursor::default();
        }

        let pool = &self.zones[cursor.zone_id as usize].lanes[cursor.lane_id as usize];
        let res = if blocking {
            pool.emit_blocking(&mut cursor.inner, row, spill_bytes)
        } else {
            pool.try_emit(&mut cursor.inner, row, spill_bytes)
        };

        match res {
            Ok(Admission::Granted(blk)) => {
                cursor.grants += 1;
                cursor.remaining = self.depth.saturating_sub(1);
                cursor.spill_remaining = self
                    .spill_bytes_per_block
                    .saturating_sub(spill_bytes.len());
                Ok(Admission::Granted(blk))
            }
            Ok(Admission::Continued(blk)) => {
                cursor.remaining = cursor.remaining.saturating_sub(1);
                cursor.spill_remaining = cursor
                    .spill_remaining
                    .saturating_sub(spill_bytes.len());
                Ok(Admission::Continued(blk))
            }
            Err(Refusal::WrongRun) => {
                cursor.remaining = 0;
                cursor.spill_remaining = 0;
                cursor.inner = Cursor::default();
                Err(Refusal::WrongRun)
            }
            Err(e) => {
                cursor.remaining = 0;
                cursor.spill_remaining = 0;
                Err(e)
            }
        }
    }
}
