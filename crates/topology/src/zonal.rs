//! Zonal virtual-lane routing above `trace_lease::Pool<T>`.
//!
//! [`ZonalPool<T>`] organizes `Z` hardware zones × `V` virtual lanes per zone
//! and pairs with a per-emitter [`ZonalCursor`]:
//! - On the hot path (`remaining > 0`, `spill_bytes.len() <= spill_remaining`,
//!   and `lane_id < active_emitter_lanes`), emitting performs **zero** topology
//!   lookups and **zero** `rseq` reads.
//! - On every block-grant boundary — including both slot rollovers and spill
//!   rollovers (Z1) — [`ZonalCursor`] re-evaluates CPU locality under
//!   [`RoutingMode::GrantBoundaryRseq`].
//! - If a zone scales down `active_emitter_lanes`, stale cursors whose
//!   `lane_id >= active_emitter_lanes` immediately leave the fast path and
//!   re-home onto an active lane (Z2).

use crate::placement::{self, HardwareTopology, RoutingMode, ZoneId, ZoneSpec};
use std::sync::{
    Arc,
    atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering},
};
use trace_lease::{Admission, Config, Cursor, Pool, Reader, Refusal, SpillSized, pool};

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);
static LANE_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_LANE_SEED: usize = LANE_SEED.fetch_add(1, Ordering::Relaxed);
}

#[inline(always)]
fn thread_lane_seed() -> usize {
    THREAD_LANE_SEED.with(|s| *s)
}

struct ZoneLanes<T: SpillSized> {
    spec: ZoneSpec,
    lanes: Vec<Arc<Pool<T>>>,
    /// Number of active virtual lanes accepting new block grants (`1..=V`).
    /// Starts at `1` so quiet/low-rate traffic consolidates into Lane 0.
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
#[derive(Default)]
pub struct ZonalCursor {
    bound_pool_id: u64,
    zone_id: ZoneId,
    lane_id: u16,
    remaining: usize,
    spill_remaining: usize,
    inner: Cursor,
    /// Total block-grant boundary evaluations performed by this cursor.
    pub grants: u64,
    /// Number of zone migrations detected and re-homed on grant boundaries.
    pub migrations: u64,
    /// Number of intra-zone virtual-lane switches (e.g. elastic scale-up/down).
    pub lane_switches: u64,
}

impl ZonalCursor {
    #[inline]
    pub fn current_zone(&self) -> ZoneId {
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

/// Create a [`ZonalPool<T>`] paired with `readers[zone][lane]` for `Z` zones ×
/// `V` lanes.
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

    /// Current number of active emitter lanes in `zone` (`1..=lanes_per_zone`).
    #[inline]
    pub fn active_emitter_lanes(&self, zone: usize) -> u16 {
        self.zones[zone]
            .active_emitter_lanes
            .load(Ordering::Acquire)
    }

    /// Update the active emitter lane count in `zone` (clamped to `1..=lanes_per_zone`).
    #[inline]
    pub fn set_active_emitter_lanes(&self, zone: usize, count: u16) {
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

    #[inline]
    fn handle_early_fast_path_grant(&self, cursor: &mut ZonalCursor, spill_len: usize) {
        // Block was recalled early by reader and a fresh block was granted on
        // the current lane. Re-check active lane count AND current zone under
        // GrantBoundaryRseq so a migrated or retired cursor re-homes on the
        // very next emit instead of staying pinned for a full block.
        let active = self.zones[cursor.zone_id as usize]
            .active_emitter_lanes
            .load(Ordering::Acquire);
        let zone_still_matches = match self.routing {
            RoutingMode::GrantBoundaryRseq => {
                self.topology.zone_for_cpu(placement::current_cpu_id()) == cursor.zone_id
            }
            RoutingMode::StaticTls | RoutingMode::PinnedZone(_) => true,
        };
        if cursor.lane_id < active && zone_still_matches {
            cursor.remaining = self.depth.saturating_sub(1);
            cursor.spill_remaining = self.spill_bytes_per_block.saturating_sub(spill_len);
        } else {
            cursor.remaining = 0;
            cursor.spill_remaining = 0;
        }
        cursor.grants += 1;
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
                    self.handle_early_fast_path_grant(cursor, spill_bytes.len());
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
                    self.handle_early_fast_path_grant(cursor, spill_bytes.len());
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

        let target_zone: ZoneId = match self.routing {
            RoutingMode::GrantBoundaryRseq => {
                let cpu = placement::current_cpu_id();
                self.topology.zone_for_cpu(cpu)
            }
            RoutingMode::StaticTls => {
                if first_bind {
                    (seed % self.zones.len()) as ZoneId
                } else {
                    cursor.zone_id
                }
            }
            RoutingMode::PinnedZone(z) => z.min((self.zones.len() - 1) as ZoneId),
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
