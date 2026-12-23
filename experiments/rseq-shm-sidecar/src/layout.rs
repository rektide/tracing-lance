//! Single-region `MAP_SHARED` $P$-CPU binary layout, zero-TOCTOU superblock
//! validation, 64-byte slot packing, and payload integrity checksums.
//!
//! 100% safe Rust over [`crate::shm_sys::ShmRegion`].

use crate::shm_sys::{ARENA_HEADER_STRIDE, ShmRegion, num_possible_cpus};
use std::{io, sync::atomic::Ordering};

pub const SHM_MAGIC: u64 = 0x5253_5153_484D_3032; // "RSQSHM02"
pub const SHM_VERSION: u64 = 1;
pub const SUPERBLOCK_SIZE: usize = 4096;
pub const SLOT_SIZE: usize = 64;
pub const WRITING_BIT: u64 = 1u64 << 63;

pub const SYM_ENTRY_HEADER_SIZE: usize = 24;
pub const SYM_READY_FLAG: u16 = 0xA55A;

pub const MAX_SPILL_RING_BYTES: usize = 8 * 1024 * 1024; // 8 MiB (<= 2^23, divides 2^24)
pub const MAX_SITE_ID: u32 = (1u32 << 20) - 1;

// Superblock immutable geometry (cache lines 0..128)
pub const OFF_MAGIC: usize = 0;
pub const OFF_VERSION: usize = 8;
pub const OFF_TOTAL_SIZE: usize = 16;
pub const OFF_NUM_CPUS: usize = 24;
pub const OFF_SLOTS_PER_CPU: usize = 32;
pub const OFF_SPILL_BYTES_PER_CPU: usize = 40;
pub const OFF_SYM_INDEX_OFFSET: usize = 48;
pub const OFF_SYM_MAX_SITES: usize = 56;
pub const OFF_SYM_ARENA_OFFSET: usize = 64;
pub const OFF_SYM_ARENA_CAPACITY: usize = 72;
pub const OFF_ARENAS_HEADERS_OFFSET: usize = 80;
pub const OFF_ARENAS_SLOTS_OFFSET: usize = 88;
pub const OFF_ARENAS_SPILL_OFFSET: usize = 96;
pub const OFF_SLOT_SIZE: usize = 104;
pub const OFF_ARENA_HEADER_STRIDE: usize = 112;

// Superblock mutable atomic state (isolated on cache line 128..256)
pub const OFF_SYM_COUNT: usize = 128;
pub const OFF_SYM_WRITE_OFFSET: usize = 136; // AtomicU32
pub const OFF_HOST_PID: usize = 144; // AtomicU64
pub const OFF_HOST_HEARTBEAT: usize = 152; // AtomicU64
pub const OFF_HOST_EXITED: usize = 160; // AtomicU32
pub const OFF_HOST_READY: usize = 164; // AtomicU32
pub const OFF_HOST_MODE: usize = 168; // AtomicU64

// Per-CPU ArenaHeader field offsets (stride = 256 bytes)
pub const HDR_PACKED_HEAD: usize = 0;
pub const HDR_CACHED_PACKED_TAIL: usize = 8;
pub const HDR_RSEQ_ABORTS: usize = 16;
pub const HDR_FULL_RETRIES: usize = 24;
pub const HDR_PACKED_TAIL: usize = 128;

// Slot flags
pub const SLOT_FLAG_SPILL_TRUNCATED: u8 = 0x01;

/// Configuration for creating a single-region `MAP_SHARED` $P$-CPU SHM arena.
#[derive(Clone, Copy, Debug)]
pub struct ShmConfig {
    /// Fixed number of per-CPU arenas (`P`, typically logical CPU count).
    pub num_cpus: usize,
    /// Slot count per CPU arena (power of 2 >= 2, e.g. 4096).
    pub slots_per_cpu: usize,
    /// Circular spill byte ring capacity per CPU (power of 2 in `4096..=8 MiB`).
    pub spill_bytes_per_cpu: usize,
    /// Maximum registered callsites in `ShmSymbolTable`.
    pub sym_max_sites: usize,
    /// Append-only symbol byte arena capacity.
    pub sym_arena_capacity: usize,
}

impl Default for ShmConfig {
    fn default() -> Self {
        Self {
            num_cpus: num_possible_cpus(),
            slots_per_cpu: 4096,
            spill_bytes_per_cpu: 256 * 1024,
            sym_max_sites: 1024,
            sym_arena_capacity: 256 * 1024,
        }
    }
}

/// Validated immutable geometry of a single `MAP_SHARED` $P$-CPU region.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShmLayout {
    pub total_size: usize,
    pub num_cpus: usize,
    pub slots_per_cpu: usize,
    pub spill_bytes_per_cpu: usize,
    pub sym_index_offset: usize,
    pub sym_max_sites: usize,
    pub sym_arena_offset: usize,
    pub sym_arena_capacity: usize,
    pub arenas_headers_offset: usize,
    pub arenas_slots_offset: usize,
    pub arenas_spill_offset: usize,
}

#[derive(Debug)]
pub enum ShmError {
    Io(io::Error),
    InvalidConfig(&'static str),
    CorruptHeader(&'static str),
    CorruptSymbol(&'static str),
    SymbolTableFull,
    SymbolArenaFull,
    RseqUnavailable,
}

impl From<io::Error> for ShmError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl std::fmt::Display for ShmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "shm I/O error: {e}"),
            Self::InvalidConfig(m) => write!(f, "invalid shm config: {m}"),
            Self::CorruptHeader(m) => write!(f, "corrupt shm superblock: {m}"),
            Self::CorruptSymbol(m) => write!(f, "corrupt shm symbol entry: {m}"),
            Self::SymbolTableFull => write!(f, "shm symbol table full"),
            Self::SymbolArenaFull => write!(f, "shm symbol arena full"),
            Self::RseqUnavailable => write!(f, "Linux rseq(2) not active on current thread"),
        }
    }
}

impl std::error::Error for ShmError {}

#[inline]
fn align_up(v: usize, align: usize) -> Option<usize> {
    v.checked_add(align - 1).map(|x| x & !(align - 1))
}

impl ShmLayout {
    pub fn compute(cfg: ShmConfig) -> Result<Self, ShmError> {
        if cfg.num_cpus == 0 || cfg.num_cpus > 4096 {
            return Err(ShmError::InvalidConfig("num_cpus must be in 1..=4096"));
        }
        if cfg.slots_per_cpu < 2 || !cfg.slots_per_cpu.is_power_of_two() {
            return Err(ShmError::InvalidConfig(
                "slots_per_cpu must be a power of 2 >= 2",
            ));
        }
        if cfg.spill_bytes_per_cpu < 4096
            || cfg.spill_bytes_per_cpu > MAX_SPILL_RING_BYTES
            || !cfg.spill_bytes_per_cpu.is_power_of_two()
        {
            return Err(ShmError::InvalidConfig(
                "spill_bytes_per_cpu must be a power of 2 in 4096..=8 MiB",
            ));
        }
        if cfg.sym_max_sites == 0 || cfg.sym_max_sites > MAX_SITE_ID as usize {
            return Err(ShmError::InvalidConfig(
                "sym_max_sites must be in 1..=1048575",
            ));
        }
        if cfg.sym_arena_capacity < 64 || cfg.sym_arena_capacity > u32::MAX as usize {
            return Err(ShmError::InvalidConfig(
                "sym_arena_capacity must be in 64..=u32::MAX",
            ));
        }

        let sym_index_offset = SUPERBLOCK_SIZE;
        let sym_index_bytes = cfg
            .sym_max_sites
            .checked_mul(8)
            .ok_or(ShmError::InvalidConfig("sym_index_bytes overflow"))?;
        let sym_arena_offset = align_up(
            sym_index_offset
                .checked_add(sym_index_bytes)
                .ok_or(ShmError::InvalidConfig("sym_arena_offset overflow"))?,
            64,
        )
        .ok_or(ShmError::InvalidConfig("sym_arena align overflow"))?;
        let sym_arena_capacity = align_up(cfg.sym_arena_capacity, 64)
            .ok_or(ShmError::InvalidConfig("sym_arena_capacity align overflow"))?;

        let arenas_headers_offset = align_up(
            sym_arena_offset
                .checked_add(sym_arena_capacity)
                .ok_or(ShmError::InvalidConfig("arenas_headers_offset overflow"))?,
            ARENA_HEADER_STRIDE,
        )
        .ok_or(ShmError::InvalidConfig("arenas_headers align overflow"))?;
        let headers_bytes = cfg
            .num_cpus
            .checked_mul(ARENA_HEADER_STRIDE)
            .ok_or(ShmError::InvalidConfig("headers_bytes overflow"))?;

        let arenas_slots_offset = align_up(
            arenas_headers_offset
                .checked_add(headers_bytes)
                .ok_or(ShmError::InvalidConfig("arenas_slots_offset overflow"))?,
            64,
        )
        .ok_or(ShmError::InvalidConfig("arenas_slots align overflow"))?;
        let slots_bytes = cfg
            .num_cpus
            .checked_mul(cfg.slots_per_cpu)
            .and_then(|n| n.checked_mul(SLOT_SIZE))
            .ok_or(ShmError::InvalidConfig("slots_bytes overflow"))?;

        let arenas_spill_offset = align_up(
            arenas_slots_offset
                .checked_add(slots_bytes)
                .ok_or(ShmError::InvalidConfig("arenas_spill_offset overflow"))?,
            64,
        )
        .ok_or(ShmError::InvalidConfig("arenas_spill align overflow"))?;
        let spill_bytes = cfg
            .num_cpus
            .checked_mul(cfg.spill_bytes_per_cpu)
            .ok_or(ShmError::InvalidConfig("spill_bytes overflow"))?;

        let total_size = align_up(
            arenas_spill_offset
                .checked_add(spill_bytes)
                .ok_or(ShmError::InvalidConfig("total_size overflow"))?,
            4096,
        )
        .ok_or(ShmError::InvalidConfig("total_size align overflow"))?;

        Ok(Self {
            total_size,
            num_cpus: cfg.num_cpus,
            slots_per_cpu: cfg.slots_per_cpu,
            spill_bytes_per_cpu: cfg.spill_bytes_per_cpu,
            sym_index_offset,
            sym_max_sites: cfg.sym_max_sites,
            sym_arena_offset,
            sym_arena_capacity,
            arenas_headers_offset,
            arenas_slots_offset,
            arenas_spill_offset,
        })
    }

    #[inline(always)]
    pub const fn arena_header_offset(&self, cpu: usize) -> usize {
        self.arenas_headers_offset + cpu * ARENA_HEADER_STRIDE
    }

    #[inline(always)]
    pub const fn slot_offset(&self, cpu: usize, slot_idx: usize) -> usize {
        self.arenas_slots_offset + (cpu * self.slots_per_cpu + slot_idx) * SLOT_SIZE
    }

    #[inline(always)]
    pub const fn spill_ring_base(&self, cpu: usize) -> usize {
        self.arenas_spill_offset + cpu * self.spill_bytes_per_cpu
    }
}

pub fn initialize_superblock(region: &ShmRegion, layout: ShmLayout) -> Result<(), ShmError> {
    region.store_u64(OFF_VERSION, SHM_VERSION, Ordering::Relaxed);
    region.store_u64(OFF_TOTAL_SIZE, layout.total_size as u64, Ordering::Relaxed);
    region.store_u64(OFF_NUM_CPUS, layout.num_cpus as u64, Ordering::Relaxed);
    region.store_u64(
        OFF_SLOTS_PER_CPU,
        layout.slots_per_cpu as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_SPILL_BYTES_PER_CPU,
        layout.spill_bytes_per_cpu as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_SYM_INDEX_OFFSET,
        layout.sym_index_offset as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_SYM_MAX_SITES,
        layout.sym_max_sites as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_SYM_ARENA_OFFSET,
        layout.sym_arena_offset as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_SYM_ARENA_CAPACITY,
        layout.sym_arena_capacity as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_ARENAS_HEADERS_OFFSET,
        layout.arenas_headers_offset as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_ARENAS_SLOTS_OFFSET,
        layout.arenas_slots_offset as u64,
        Ordering::Relaxed,
    );
    region.store_u64(
        OFF_ARENAS_SPILL_OFFSET,
        layout.arenas_spill_offset as u64,
        Ordering::Relaxed,
    );
    region.store_u64(OFF_SLOT_SIZE, SLOT_SIZE as u64, Ordering::Relaxed);
    region.store_u64(
        OFF_ARENA_HEADER_STRIDE,
        ARENA_HEADER_STRIDE as u64,
        Ordering::Relaxed,
    );

    region.store_u64(OFF_SYM_COUNT, 0, Ordering::Relaxed);
    region.store_u32(OFF_SYM_WRITE_OFFSET, 0, Ordering::Relaxed);
    region.store_u64(OFF_HOST_PID, 0, Ordering::Relaxed);
    region.store_u64(OFF_HOST_HEARTBEAT, 0, Ordering::Relaxed);
    region.store_u32(OFF_HOST_EXITED, 0, Ordering::Relaxed);
    region.store_u32(OFF_HOST_READY, 0, Ordering::Relaxed);
    region.store_u64(OFF_HOST_MODE, 0, Ordering::Relaxed);

    // Publish magic LAST with Release so any attaching sidecar observes initialized geometry.
    region.store_u64(OFF_MAGIC, SHM_MAGIC, Ordering::Release);
    Ok(())
}

/// Hardened zero-TOCTOU superblock validator: loads every geometry word ONCE
/// into local stack registers and validates alignment and non-overlap.
pub fn validate_superblock(region: &ShmRegion) -> Result<ShmLayout, ShmError> {
    if region.len() < SUPERBLOCK_SIZE {
        return Err(ShmError::CorruptHeader("mapping smaller than superblock"));
    }
    let load_usize = |off: usize, msg: &'static str| -> Result<usize, ShmError> {
        let raw = region
            .load_u64(off, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader(msg))?;
        usize::try_from(raw).map_err(|_| ShmError::CorruptHeader(msg))
    };

    let magic = region
        .load_u64(OFF_MAGIC, Ordering::Acquire)
        .ok_or(ShmError::CorruptHeader("cannot read magic"))?;
    if magic != SHM_MAGIC {
        return Err(ShmError::CorruptHeader("magic mismatch"));
    }
    let version = region
        .load_u64(OFF_VERSION, Ordering::Acquire)
        .ok_or(ShmError::CorruptHeader("cannot read version"))?;
    if version != SHM_VERSION {
        return Err(ShmError::CorruptHeader("unsupported version"));
    }

    let total_size = load_usize(OFF_TOTAL_SIZE, "invalid total_size")?;
    let num_cpus = load_usize(OFF_NUM_CPUS, "invalid num_cpus")?;
    let slots_per_cpu = load_usize(OFF_SLOTS_PER_CPU, "invalid slots_per_cpu")?;
    let spill_bytes_per_cpu = load_usize(OFF_SPILL_BYTES_PER_CPU, "invalid spill_bytes_per_cpu")?;
    let sym_index_offset = load_usize(OFF_SYM_INDEX_OFFSET, "invalid sym_index_offset")?;
    let sym_max_sites = load_usize(OFF_SYM_MAX_SITES, "invalid sym_max_sites")?;
    let sym_arena_offset = load_usize(OFF_SYM_ARENA_OFFSET, "invalid sym_arena_offset")?;
    let sym_arena_capacity = load_usize(OFF_SYM_ARENA_CAPACITY, "invalid sym_arena_capacity")?;
    let arenas_headers_offset =
        load_usize(OFF_ARENAS_HEADERS_OFFSET, "invalid arenas_headers_offset")?;
    let arenas_slots_offset = load_usize(OFF_ARENAS_SLOTS_OFFSET, "invalid arenas_slots_offset")?;
    let arenas_spill_offset = load_usize(OFF_ARENAS_SPILL_OFFSET, "invalid arenas_spill_offset")?;
    let slot_size = load_usize(OFF_SLOT_SIZE, "invalid slot_size")?;
    let stride = load_usize(OFF_ARENA_HEADER_STRIDE, "invalid arena_header_stride")?;

    if slot_size != SLOT_SIZE || stride != ARENA_HEADER_STRIDE {
        return Err(ShmError::CorruptHeader("unexpected slot or header stride"));
    }
    if total_size < SUPERBLOCK_SIZE || total_size > region.len() {
        return Err(ShmError::CorruptHeader("total_size out of mapping bounds"));
    }
    if num_cpus == 0 || num_cpus > 4096 {
        return Err(ShmError::CorruptHeader("num_cpus out of range"));
    }
    if slots_per_cpu < 2 || !slots_per_cpu.is_power_of_two() {
        return Err(ShmError::CorruptHeader("slots_per_cpu not power of 2"));
    }
    if !(4096..=MAX_SPILL_RING_BYTES).contains(&spill_bytes_per_cpu)
        || !spill_bytes_per_cpu.is_power_of_two()
    {
        return Err(ShmError::CorruptHeader("spill_bytes_per_cpu invalid"));
    }
    if sym_max_sites == 0 || sym_max_sites > MAX_SITE_ID as usize {
        return Err(ShmError::CorruptHeader("sym_max_sites out of range"));
    }
    if sym_index_offset < SUPERBLOCK_SIZE
        || !sym_index_offset.is_multiple_of(8)
        || !sym_arena_offset.is_multiple_of(8)
        || !arenas_headers_offset.is_multiple_of(ARENA_HEADER_STRIDE)
        || !arenas_slots_offset.is_multiple_of(64)
        || !arenas_spill_offset.is_multiple_of(64)
    {
        return Err(ShmError::CorruptHeader("misaligned section offset"));
    }

    let sym_index_end = sym_max_sites
        .checked_mul(8)
        .and_then(|n| sym_index_offset.checked_add(n))
        .ok_or(ShmError::CorruptHeader("sym_index overflow"))?;
    let sym_arena_end = sym_arena_offset
        .checked_add(sym_arena_capacity)
        .ok_or(ShmError::CorruptHeader("sym_arena overflow"))?;
    let headers_end = num_cpus
        .checked_mul(ARENA_HEADER_STRIDE)
        .and_then(|n| arenas_headers_offset.checked_add(n))
        .ok_or(ShmError::CorruptHeader("headers bounds overflow"))?;
    let slots_end = num_cpus
        .checked_mul(slots_per_cpu)
        .and_then(|n| n.checked_mul(SLOT_SIZE))
        .and_then(|n| arenas_slots_offset.checked_add(n))
        .ok_or(ShmError::CorruptHeader("slots bounds overflow"))?;
    let spill_end = num_cpus
        .checked_mul(spill_bytes_per_cpu)
        .and_then(|n| arenas_spill_offset.checked_add(n))
        .ok_or(ShmError::CorruptHeader("spill bounds overflow"))?;

    if sym_index_end > sym_arena_offset
        || sym_arena_end > arenas_headers_offset
        || headers_end > arenas_slots_offset
        || slots_end > arenas_spill_offset
        || spill_end > total_size
    {
        return Err(ShmError::CorruptHeader(
            "sections overlap or exceed total_size",
        ));
    }

    Ok(ShmLayout {
        total_size,
        num_cpus,
        slots_per_cpu,
        spill_bytes_per_cpu,
        sym_index_offset,
        sym_max_sites,
        sym_arena_offset,
        sym_arena_capacity,
        arenas_headers_offset,
        arenas_slots_offset,
        arenas_spill_offset,
    })
}

/// Fast 32-bit integrity checksum over slot sequence, 7 payload words (excluding
/// the top 32 bits of `words[6]` where the checksum itself lives), and spill bytes.
#[inline]
pub fn slot_checksum(seq: u64, words: &[u64; 7], spill: &[u8]) -> u32 {
    let mut h = 0x811C_9DC5_u64 ^ seq;
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[0];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[1];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[2];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[3];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[4];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[5];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ (words[6] & 0xFFFF_FFFF);
    let mut i = 0usize;
    while i + 8 <= spill.len() {
        let chunk = u64::from_le_bytes(spill[i..i + 8].try_into().unwrap());
        h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ chunk;
        i += 8;
    }
    while i < spill.len() {
        h = h.wrapping_mul(0x0100_0193).rotate_left(7) ^ u64::from(spill[i]);
        i += 1;
    }
    ((h >> 32) ^ h) as u32
}

/// 32-bit checksum over a `ShmSymbolTable` entry header fields and UTF-8 payload.
#[inline]
pub fn symbol_checksum(
    site_id: u32,
    level: u8,
    field_count: u8,
    line: u32,
    payload: &[u8],
) -> u32 {
    let mut h = 0x811C_9DC5_u32
        ^ site_id
        ^ (u32::from(level) << 16)
        ^ (u32::from(field_count) << 24)
        ^ line.rotate_left(7);
    for &b in payload {
        h ^= u32::from(b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

/// Bit-pack `w5` (`meta0`) for a 64-byte `ShmEventSlot`:
/// - `0..20`:  `site_id` (20 bits)
/// - `20..23`: `kind` (3 bits)
/// - `23..26`: `level` (3 bits)
/// - `26..28`: `count` (2 bits)
/// - `28..31`: `tag0` (3 bits)
/// - `31..34`: `tag1` (3 bits)
/// - `34..40`: `idx0` (6 bits)
/// - `40..46`: `idx1` (6 bits)
/// - `46..48`: `flags` (2 bits)
/// - `48..64`: `spill_len` (16 bits)
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub const fn pack_meta0(
    site_id: u32,
    kind: u8,
    level: u8,
    count: u8,
    tag0: u8,
    tag1: u8,
    idx0: u8,
    idx1: u8,
    flags: u8,
    spill_len: u16,
) -> u64 {
    (site_id as u64 & 0xF_FFFF)
        | ((kind as u64 & 0x7) << 20)
        | ((level as u64 & 0x7) << 23)
        | ((count as u64 & 0x3) << 26)
        | ((tag0 as u64 & 0x7) << 28)
        | ((tag1 as u64 & 0x7) << 31)
        | ((idx0 as u64 & 0x3F) << 34)
        | ((idx1 as u64 & 0x3F) << 40)
        | ((flags as u64 & 0x3) << 46)
        | ((spill_len as u64) << 48)
}

#[inline(always)]
pub const fn unpack_meta0(w: u64) -> (u32, u8, u8, u8, u8, u8, u8, u8, u8, u16) {
    let site_id = (w & 0xF_FFFF) as u32;
    let kind = ((w >> 20) & 0x7) as u8;
    let level = ((w >> 23) & 0x7) as u8;
    let count = ((w >> 26) & 0x3) as u8;
    let tag0 = ((w >> 28) & 0x7) as u8;
    let tag1 = ((w >> 31) & 0x7) as u8;
    let idx0 = ((w >> 34) & 0x3F) as u8;
    let idx1 = ((w >> 40) & 0x3F) as u8;
    let flags = ((w >> 46) & 0x3) as u8;
    let spill_len = (w >> 48) as u16;
    (
        site_id, kind, level, count, tag0, tag1, idx0, idx1, flags, spill_len,
    )
}
