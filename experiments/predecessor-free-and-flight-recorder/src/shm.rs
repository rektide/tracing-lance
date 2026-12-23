//! Axis 5: `MAP_SHARED` / `memfd_create` out-of-process crash-surviving ring
//! buffer + append-only `SymbolSegment` (zero raw pointers) + hardened
//! untrusted-SHM reader.
//!
//! # Zero-Pointer, Zero-TOCTOU, Crash-Safe Wire Design
//! - **Zero raw pointers in SHM:** Every event carries `site_id: u32` indexing
//!   into an offset-addressed append-only `SymbolSegment`.
//! - **Two-phase seqlock slot commit:** Writers store `seq | WRITING_BIT`
//!   (`Release`), write 7 aligned payload words (including a 32-bit integrity
//!   checksum), and publish `commit_seq = seq` (`Release`). If `SIGKILL` hits
//!   at any instruction mid-write, `commit_seq` still holds `seq | WRITING_BIT`
//!   (or a stale lap sequence), so the reader cleanly skips the half-written
//!   slot while recovering 100% of committed events.
//! - **Zero TOCTOU in reader:** Header bounds and symbol offsets are read ONCE
//!   into private stack registers and validated with checked arithmetic before
//!   any volatile copy into private memory.

use crate::shm_mmap::{self, ShmMapping};
use std::{
    io,
    os::fd::RawFd,
    path::Path,
    sync::atomic::Ordering,
};

pub const SHM_MAGIC: u64 = 0x5257_5348_4D30_3031; // "RWSHM001"
pub const SHM_VERSION: u32 = 1;
pub const SLOT_SIZE: usize = 64;
pub const WRITING_BIT: u64 = 1u64 << 63;
pub const MAX_SEQ: u64 = WRITING_BIT - 1;

// Header immutable metadata offsets (cache line 0..128)
const OFF_MAGIC: usize = 0;
const OFF_VERSION_FLAGS: usize = 8;
const OFF_TOTAL_SIZE: usize = 16;
const OFF_SYM_INDEX_OFFSET: usize = 24;
const OFF_SYM_MAX_SITES: usize = 32;
const OFF_SYM_ARENA_OFFSET: usize = 40;
const OFF_SYM_ARENA_CAP: usize = 48;
const OFF_RING_OFFSET: usize = 56;
const OFF_RING_SLOT_COUNT: usize = 64;
const OFF_RING_SLOT_SIZE: usize = 72;

// Header hot atomic state offsets (isolated on cache line 128..256)
const OFF_WRITE_SEQ: usize = 128;
const OFF_COMMITTED_HINT: usize = 136;
const OFF_SYM_WRITE_POS: usize = 144;
const OFF_SYM_COUNT: usize = 152;
const OFF_PRODUCER_PID: usize = 160;
const OFF_HEARTBEAT: usize = 168;

const HEADER_SIZE: usize = 256;
const SYM_ENTRY_HEADER_SIZE: usize = 16;
const SEQ_MASK_48: u64 = (1u64 << 48) - 1;

/// Configuration for creating a new shared-memory flight-recorder region.
#[derive(Clone, Copy, Debug)]
pub struct ShmConfig {
    /// Number of 64-byte event slots in the ring (MUST be a power of 2).
    pub ring_slot_count: usize,
    /// Maximum registered callsites in `SymbolSegment`.
    pub max_sites: usize,
    /// Byte capacity of the append-only UTF-8 symbol arena.
    pub sym_arena_bytes: usize,
}

impl Default for ShmConfig {
    fn default() -> Self {
        Self {
            ring_slot_count: 65_536, // 4 MiB ring
            max_sites: 1024,
            sym_arena_bytes: 256 * 1024,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ShmLayout {
    total_size: usize,
    sym_index_offset: usize,
    sym_max_sites: usize,
    sym_arena_offset: usize,
    sym_arena_cap: usize,
    ring_offset: usize,
    ring_slot_count: usize,
}

impl ShmLayout {
    fn compute(cfg: ShmConfig) -> Result<Self, ShmError> {
        if cfg.ring_slot_count < 2 || !cfg.ring_slot_count.is_power_of_two() {
            return Err(ShmError::InvalidConfig("ring_slot_count must be power of 2 >= 2"));
        }
        if cfg.max_sites == 0 || cfg.max_sites > 65_536 {
            return Err(ShmError::InvalidConfig("max_sites must be in 1..=65536"));
        }
        if cfg.sym_arena_bytes < 64 {
            return Err(ShmError::InvalidConfig("sym_arena_bytes must be >= 64"));
        }

        let align_up = |v: usize, align: usize| -> Option<usize> {
            v.checked_add(align - 1).map(|x| x & !(align - 1))
        };

        let sym_index_offset = HEADER_SIZE;
        let sym_index_bytes = cfg
            .max_sites
            .checked_mul(8)
            .ok_or(ShmError::InvalidConfig("sym_index overflow"))?;
        let sym_arena_offset = align_up(
            sym_index_offset
                .checked_add(sym_index_bytes)
                .ok_or(ShmError::InvalidConfig("sym_arena_offset overflow"))?,
            64,
        )
        .ok_or(ShmError::InvalidConfig("align overflow"))?;

        let sym_arena_cap = align_up(cfg.sym_arena_bytes, 64)
            .ok_or(ShmError::InvalidConfig("sym_arena_cap overflow"))?;

        let ring_offset = align_up(
            sym_arena_offset
                .checked_add(sym_arena_cap)
                .ok_or(ShmError::InvalidConfig("ring_offset overflow"))?,
            64,
        )
        .ok_or(ShmError::InvalidConfig("ring align overflow"))?;

        let ring_bytes = cfg
            .ring_slot_count
            .checked_mul(SLOT_SIZE)
            .ok_or(ShmError::InvalidConfig("ring_bytes overflow"))?;
        let total_size = align_up(
            ring_offset
                .checked_add(ring_bytes)
                .ok_or(ShmError::InvalidConfig("total_size overflow"))?,
            4096,
        )
        .ok_or(ShmError::InvalidConfig("total align overflow"))?;

        Ok(Self {
            total_size,
            sym_index_offset,
            sym_max_sites: cfg.max_sites,
            sym_arena_offset,
            sym_arena_cap,
            ring_offset,
            ring_slot_count: cfg.ring_slot_count,
        })
    }
}

#[derive(Debug)]
pub enum ShmError {
    Io(io::Error),
    InvalidConfig(&'static str),
    CorruptHeader(&'static str),
    CorruptSymbol(&'static str),
    SymbolTableFull,
    SymbolArenaFull,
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
            Self::CorruptHeader(m) => write!(f, "corrupt shm header: {m}"),
            Self::CorruptSymbol(m) => write!(f, "corrupt shm symbol entry: {m}"),
            Self::SymbolTableFull => write!(f, "shm symbol table full"),
            Self::SymbolArenaFull => write!(f, "shm symbol arena full"),
        }
    }
}

impl std::error::Error for ShmError {}

/// Input payload for emitting a single 64-byte event into SHM.
#[derive(Clone, Copy, Debug)]
pub struct ShmEmitInput {
    pub timestamp: u64,
    pub emitter_id: u16,
    pub emitter_seq: u64,
    pub related: u64,
    pub v0: u64,
    pub v1: u64,
    pub site_id: u32,
    pub kind: u8,
    pub level: u8,
    pub tag0: u8,
    pub tag1: u8,
    pub idx0: u8,
    pub idx1: u8,
    pub count: u8,
}

/// Validated event decoded from shared memory into private reader memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShmEvent {
    pub ring_seq: u64,
    pub timestamp: u64,
    pub stamp: u64,
    pub related: u64,
    pub v0: u64,
    pub v1: u64,
    pub site_id: u32,
    pub kind: u8,
    pub level: u8,
    pub tag0: u8,
    pub tag1: u8,
    pub idx0: u8,
    pub idx1: u8,
    pub count: u8,
}

impl ShmEvent {
    #[inline]
    pub const fn emitter_id(&self) -> u16 {
        (self.stamp >> 48) as u16
    }

    #[inline]
    pub const fn emitter_seq(&self) -> u64 {
        self.stamp & SEQ_MASK_48
    }
}

/// Validated callsite descriptor read from the append-only `SymbolSegment`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShmSiteMeta {
    pub site_id: u32,
    pub level: u8,
    pub target: String,
    pub name: String,
    pub fields: Vec<String>,
}

/// Diagnostic summary returned by [`ShmReader::drain_live`] / [`ShmReader::drain_after_crash`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrainReport {
    pub observed_write_seq: u64,
    pub drained_events: u64,
    pub overwritten_before_read: u64,
    pub uncommitted_slots: u64,
    pub mid_write_crashed_slots: u64,
    pub torn_reads: u64,
    pub corrupted_checksums: u64,
    pub corrupted_site_ids: u64,
}

#[inline]
fn slot_checksum(seq: u64, words: &[u64; 7]) -> u32 {
    let mut h = 0x811C_9DC5_u64 ^ seq;
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[0];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[1];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[2];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[3];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[4];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ words[5];
    h = h.wrapping_mul(0x0100_0193).rotate_left(13) ^ (words[6] & 0x00FF_FFFF);
    ((h >> 32) ^ h) as u32
}

#[inline]
fn bytes_checksum(site_id: u32, level: u8, field_count: u8, payload: &[u8]) -> u32 {
    let mut h = 0x811C_9DC5_u32
        ^ site_id
        ^ (u32::from(level) << 16)
        ^ (u32::from(field_count) << 24);
    for &b in payload {
        h ^= u32::from(b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

#[inline]
fn pack_payload_words(seq: u64, ev: &ShmEmitInput) -> [u64; 7] {
    let stamp = ((ev.emitter_id as u64) << 48) | (ev.emitter_seq & SEQ_MASK_48);
    let w5 = u64::from(ev.site_id)
        | (u64::from(ev.kind) << 32)
        | (u64::from(ev.level) << 40)
        | (u64::from(ev.tag0) << 48)
        | (u64::from(ev.tag1) << 56);
    let meta_lo =
        u64::from(ev.idx0) | (u64::from(ev.idx1) << 8) | (u64::from(ev.count) << 16);
    let mut words = [ev.timestamp, stamp, ev.related, ev.v0, ev.v1, w5, meta_lo];
    let cksum = slot_checksum(seq, &words);
    words[6] = meta_lo | (u64::from(cksum) << 32);
    words
}

fn validate_header(mapping: &ShmMapping) -> Result<ShmLayout, ShmError> {
    if mapping.len() < HEADER_SIZE {
        return Err(ShmError::CorruptHeader("mapping smaller than header"));
    }
    // Read every header field ONCE into local registers (zero TOCTOU).
    let magic = mapping
        .atomic_load_u64(OFF_MAGIC, Ordering::Acquire)
        .ok_or(ShmError::CorruptHeader("cannot read magic"))?;
    if magic != SHM_MAGIC {
        return Err(ShmError::CorruptHeader("magic mismatch"));
    }
    let ver_flags = mapping
        .atomic_load_u64(OFF_VERSION_FLAGS, Ordering::Acquire)
        .ok_or(ShmError::CorruptHeader("cannot read version"))?;
    let version = ver_flags as u32;
    if version != SHM_VERSION {
        return Err(ShmError::CorruptHeader("unsupported version"));
    }

    let total_size = usize::try_from(
        mapping
            .atomic_load_u64(OFF_TOTAL_SIZE, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read total_size"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("total_size overflows usize"))?;
    if total_size < HEADER_SIZE || total_size > mapping.len() {
        return Err(ShmError::CorruptHeader("total_size out of mapping bounds"));
    }

    let sym_index_offset = usize::try_from(
        mapping
            .atomic_load_u64(OFF_SYM_INDEX_OFFSET, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read sym_index_offset"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("sym_index_offset overflow"))?;
    let sym_max_sites = usize::try_from(
        mapping
            .atomic_load_u64(OFF_SYM_MAX_SITES, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read sym_max_sites"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("sym_max_sites overflow"))?;
    let sym_arena_offset = usize::try_from(
        mapping
            .atomic_load_u64(OFF_SYM_ARENA_OFFSET, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read sym_arena_offset"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("sym_arena_offset overflow"))?;
    let sym_arena_cap = usize::try_from(
        mapping
            .atomic_load_u64(OFF_SYM_ARENA_CAP, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read sym_arena_cap"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("sym_arena_cap overflow"))?;
    let ring_offset = usize::try_from(
        mapping
            .atomic_load_u64(OFF_RING_OFFSET, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read ring_offset"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("ring_offset overflow"))?;
    let ring_slot_count = usize::try_from(
        mapping
            .atomic_load_u64(OFF_RING_SLOT_COUNT, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read ring_slot_count"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("ring_slot_count overflow"))?;
    let ring_slot_size = usize::try_from(
        mapping
            .atomic_load_u64(OFF_RING_SLOT_SIZE, Ordering::Acquire)
            .ok_or(ShmError::CorruptHeader("cannot read ring_slot_size"))?,
    )
    .map_err(|_| ShmError::CorruptHeader("ring_slot_size overflow"))?;

    if ring_slot_size != SLOT_SIZE {
        return Err(ShmError::CorruptHeader("unexpected ring_slot_size"));
    }
    if ring_slot_count < 2 || !ring_slot_count.is_power_of_two() {
        return Err(ShmError::CorruptHeader("ring_slot_count not power of 2"));
    }
    if sym_max_sites == 0 || sym_max_sites > 65_536 {
        return Err(ShmError::CorruptHeader("sym_max_sites out of range"));
    }
    if sym_index_offset < HEADER_SIZE
        || sym_index_offset % 8 != 0
        || sym_arena_offset % 8 != 0
        || ring_offset % 64 != 0
    {
        return Err(ShmError::CorruptHeader("misaligned section offset"));
    }

    let sym_index_end = sym_max_sites
        .checked_mul(8)
        .and_then(|n| sym_index_offset.checked_add(n))
        .ok_or(ShmError::CorruptHeader("sym_index bounds overflow"))?;
    let sym_arena_end = sym_arena_offset
        .checked_add(sym_arena_cap)
        .ok_or(ShmError::CorruptHeader("sym_arena bounds overflow"))?;
    let ring_end = ring_slot_count
        .checked_mul(SLOT_SIZE)
        .and_then(|n| ring_offset.checked_add(n))
        .ok_or(ShmError::CorruptHeader("ring bounds overflow"))?;

    if sym_index_end > sym_arena_offset || sym_arena_end > ring_offset || ring_end > total_size {
        return Err(ShmError::CorruptHeader("section overlap or out of bounds"));
    }

    Ok(ShmLayout {
        total_size,
        sym_index_offset,
        sym_max_sites,
        sym_arena_offset,
        sym_arena_cap,
        ring_offset,
        ring_slot_count,
    })
}

fn initialize_mapping(mapping: &ShmMapping, layout: ShmLayout) -> Result<(), ShmError> {
    // Write immutable geometry first, then publish SHM_MAGIC last with Release.
    mapping.atomic_store_u64(OFF_VERSION_FLAGS, u64::from(SHM_VERSION), Ordering::Relaxed);
    mapping.atomic_store_u64(OFF_TOTAL_SIZE, layout.total_size as u64, Ordering::Relaxed);
    mapping.atomic_store_u64(
        OFF_SYM_INDEX_OFFSET,
        layout.sym_index_offset as u64,
        Ordering::Relaxed,
    );
    mapping.atomic_store_u64(
        OFF_SYM_MAX_SITES,
        layout.sym_max_sites as u64,
        Ordering::Relaxed,
    );
    mapping.atomic_store_u64(
        OFF_SYM_ARENA_OFFSET,
        layout.sym_arena_offset as u64,
        Ordering::Relaxed,
    );
    mapping.atomic_store_u64(
        OFF_SYM_ARENA_CAP,
        layout.sym_arena_cap as u64,
        Ordering::Relaxed,
    );
    mapping.atomic_store_u64(OFF_RING_OFFSET, layout.ring_offset as u64, Ordering::Relaxed);
    mapping.atomic_store_u64(
        OFF_RING_SLOT_COUNT,
        layout.ring_slot_count as u64,
        Ordering::Relaxed,
    );
    mapping.atomic_store_u64(OFF_RING_SLOT_SIZE, SLOT_SIZE as u64, Ordering::Relaxed);

    mapping.atomic_store_u64(OFF_WRITE_SEQ, 0, Ordering::Relaxed);
    mapping.atomic_store_u64(OFF_COMMITTED_HINT, 0, Ordering::Relaxed);
    mapping.atomic_store_u64(OFF_SYM_WRITE_POS, 0, Ordering::Relaxed);
    mapping.atomic_store_u64(OFF_SYM_COUNT, 0, Ordering::Relaxed);
    mapping.atomic_store_u64(OFF_PRODUCER_PID, u64::from(std::process::id()), Ordering::Relaxed);
    mapping.atomic_store_u64(OFF_HEARTBEAT, 1, Ordering::Relaxed);

    mapping.atomic_store_u64(OFF_MAGIC, SHM_MAGIC, Ordering::Release);
    Ok(())
}

/// `MAP_SHARED` producer handle writing zero-pointer events and offset-addressed
/// callsite symbols into shared memory.
pub struct ShmProducer {
    mapping: ShmMapping,
    layout: ShmLayout,
    ring_mask: usize,
}

impl ShmProducer {
    /// Create a fresh file-backed `MAP_SHARED` region and initialize its header.
    pub fn create_file(path: &Path, cfg: ShmConfig) -> Result<Self, ShmError> {
        let layout = ShmLayout::compute(cfg)?;
        let mapping = ShmMapping::create_file(path, layout.total_size)?;
        initialize_mapping(&mapping, layout)?;
        Ok(Self {
            mapping,
            ring_mask: layout.ring_slot_count - 1,
            layout,
        })
    }

    /// Open an already-initialized file-backed `MAP_SHARED` region as producer
    /// (e.g., from a spawned child process).
    pub fn open_file(path: &Path) -> Result<Self, ShmError> {
        let mapping = ShmMapping::open_file(path, true)?;
        let layout = validate_header(&mapping)?;
        mapping.atomic_store_u64(OFF_PRODUCER_PID, u64::from(std::process::id()), Ordering::Release);
        Ok(Self {
            mapping,
            ring_mask: layout.ring_slot_count - 1,
            layout,
        })
    }

    /// Create an anonymous Linux `memfd_create` `MAP_SHARED` region.
    pub fn create_memfd(name: &str, cfg: ShmConfig) -> Result<Self, ShmError> {
        let layout = ShmLayout::compute(cfg)?;
        let mapping = ShmMapping::create_memfd(name, layout.total_size)?;
        initialize_mapping(&mapping, layout)?;
        Ok(Self {
            mapping,
            ring_mask: layout.ring_slot_count - 1,
            layout,
        })
    }

    /// Map an existing raw FD (such as a `memfd` shared across processes).
    pub fn from_borrowed_fd(fd: RawFd) -> Result<Self, ShmError> {
        let mapping = ShmMapping::mmap_borrowed_fd(fd, true)?;
        let layout = validate_header(&mapping)?;
        Ok(Self {
            mapping,
            ring_mask: layout.ring_slot_count - 1,
            layout,
        })
    }

    pub fn raw_fd(&self) -> Option<RawFd> {
        self.mapping.raw_fd()
    }

    pub fn total_bytes(&self) -> usize {
        self.layout.total_size
    }

    pub fn ring_slot_count(&self) -> usize {
        self.layout.ring_slot_count
    }

    pub fn touch_heartbeat(&self) {
        let _ = self.mapping.atomic_fetch_add_u64(OFF_HEARTBEAT, 1, Ordering::Release);
    }

    /// Register a callsite into the append-only `SymbolSegment` (zero raw pointers)
    /// and return its compact `u32` `site_id`.
    pub fn register_site(
        &self,
        target: &str,
        name: &str,
        level: u8,
        fields: &[&str],
    ) -> Result<u32, ShmError> {
        let target_bytes = target.as_bytes();
        let name_bytes = name.as_bytes();
        let mut fields_joined = Vec::new();
        for (i, f) in fields.iter().enumerate() {
            if i > 0 {
                fields_joined.push(0u8);
            }
            fields_joined.extend_from_slice(f.as_bytes());
        }

        let target_len = u16::try_from(target_bytes.len())
            .map_err(|_| ShmError::InvalidConfig("target name > u16::MAX"))?;
        let name_len = u16::try_from(name_bytes.len())
            .map_err(|_| ShmError::InvalidConfig("site name > u16::MAX"))?;
        let fields_len = u16::try_from(fields_joined.len())
            .map_err(|_| ShmError::InvalidConfig("fields > u16::MAX"))?;
        let field_count = u8::try_from(fields.len())
            .map_err(|_| ShmError::InvalidConfig("field_count > u8::MAX"))?;

        let raw_site_id = self
            .mapping
            .atomic_fetch_add_u64(OFF_SYM_COUNT, 1, Ordering::AcqRel)
            .ok_or(ShmError::CorruptHeader("cannot bump sym_count"))?;
        if (raw_site_id as usize) >= self.layout.sym_max_sites {
            return Err(ShmError::SymbolTableFull);
        }
        let site_id = raw_site_id as u32;

        let payload_len =
            usize::from(target_len) + usize::from(name_len) + usize::from(fields_len);
        let entry_len = (SYM_ENTRY_HEADER_SIZE + payload_len + 7) & !7;

        let entry_off = self
            .mapping
            .atomic_fetch_add_u64(OFF_SYM_WRITE_POS, entry_len as u64, Ordering::AcqRel)
            .ok_or(ShmError::CorruptHeader("cannot bump sym_write_pos"))?
            as usize;
        if entry_off
            .checked_add(entry_len)
            .is_none_or(|end| end > self.layout.sym_arena_cap)
        {
            return Err(ShmError::SymbolArenaFull);
        }

        let mut payload = Vec::with_capacity(payload_len);
        payload.extend_from_slice(target_bytes);
        payload.extend_from_slice(name_bytes);
        payload.extend_from_slice(&fields_joined);
        let cksum = bytes_checksum(site_id, level, field_count, &payload);

        let mut hdr = [0u8; SYM_ENTRY_HEADER_SIZE];
        hdr[0..4].copy_from_slice(&site_id.to_le_bytes());
        hdr[4] = level;
        hdr[5] = field_count;
        hdr[6..8].copy_from_slice(&target_len.to_le_bytes());
        hdr[8..10].copy_from_slice(&name_len.to_le_bytes());
        hdr[10..12].copy_from_slice(&fields_len.to_le_bytes());
        hdr[12..16].copy_from_slice(&cksum.to_le_bytes());

        let abs_off = self.layout.sym_arena_offset + entry_off;
        assert!(self.mapping.volatile_write_bytes(abs_off, &hdr));
        if !payload.is_empty() {
            assert!(
                self.mapping
                    .volatile_write_bytes(abs_off + SYM_ENTRY_HEADER_SIZE, &payload)
            );
        }

        // Publish `(entry_off + 1)` with Release AFTER all entry bytes are written.
        let index_off = self.layout.sym_index_offset + (site_id as usize) * 8;
        self.mapping
            .atomic_store_u64(index_off, (entry_off as u64) + 1, Ordering::Release);

        Ok(site_id)
    }

    /// Multi-producer-safe (`fetch_add`) crash-safe two-phase emit into `MAP_SHARED`.
    #[inline]
    pub fn emit(&self, ev: &ShmEmitInput) -> u64 {
        let prev = self
            .mapping
            .atomic_fetch_add_u64(OFF_WRITE_SEQ, 1, Ordering::Relaxed)
            .expect("valid write_seq offset");
        let seq = (prev + 1) & MAX_SEQ;
        self.write_slot(seq, ev);
        self.mapping
            .atomic_fetch_add_u64(OFF_COMMITTED_HINT, 1, Ordering::Release);
        seq
    }

    /// Single-producer zero-RMW fast emit into `MAP_SHARED` (uses caller's
    /// local `next_seq` counter and plain `Release` stores — zero `LOCK` prefixes).
    #[inline]
    pub fn emit_spsc(&self, next_seq: &mut u64, ev: &ShmEmitInput) -> u64 {
        *next_seq = (*next_seq + 1) & MAX_SEQ;
        let seq = *next_seq;
        self.mapping
            .atomic_store_u64(OFF_WRITE_SEQ, seq, Ordering::Release);
        self.write_slot(seq, ev);
        self.mapping
            .atomic_store_u64(OFF_COMMITTED_HINT, seq, Ordering::Release);
        seq
    }

    #[inline]
    fn write_slot(&self, seq: u64, ev: &ShmEmitInput) {
        let slot_idx = (seq as usize) & self.ring_mask;
        let slot_off = self.layout.ring_offset + slot_idx * SLOT_SIZE;
        let words = pack_payload_words(seq, ev);

        // Phase 1: Mark slot in-progress so any concurrent reader or crash sees WRITING_BIT.
        self.mapping
            .atomic_store_u64(slot_off, seq | WRITING_BIT, Ordering::Release);
        // Phase 2: Write 7 aligned payload words (56 bytes).
        let ok = self.mapping.volatile_write_u64_words(slot_off + 8, &words);
        debug_assert!(ok);
        // Phase 3: Publish committed sequence with Release ordering.
        self.mapping
            .atomic_store_u64(slot_off, seq, Ordering::Release);
    }

    /// Test-only helper to simulate arbitrary memory corruption or a mid-write crash.
    #[cfg(test)]
    pub(crate) fn raw_corrupt_u64(&self, offset: usize, val: u64) {
        let _ = self.mapping.atomic_store_u64(offset, val, Ordering::SeqCst);
    }
}

/// Hardened untrusted-SHM reader. Validates all header bounds once and never
/// double-reads shared indices or lengths (zero TOCTOU).
pub struct ShmReader {
    mapping: ShmMapping,
    layout: ShmLayout,
    ring_mask: usize,
    next_seq: u64,
}

impl ShmReader {
    /// Open and validate an existing file-backed `MAP_SHARED` region read-only.
    pub fn open_file(path: &Path) -> Result<Self, ShmError> {
        let mapping = ShmMapping::open_file(path, false)?;
        let layout = validate_header(&mapping)?;
        Ok(Self {
            mapping,
            ring_mask: layout.ring_slot_count - 1,
            layout,
            next_seq: 1,
        })
    }

    /// Attach read-only to an existing `memfd` / file descriptor.
    pub fn from_borrowed_fd(fd: RawFd) -> Result<Self, ShmError> {
        let mapping = ShmMapping::mmap_borrowed_fd(fd, false)?;
        let layout = validate_header(&mapping)?;
        Ok(Self {
            mapping,
            ring_mask: layout.ring_slot_count - 1,
            layout,
            next_seq: 1,
        })
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn ring_slot_count(&self) -> usize {
        self.layout.ring_slot_count
    }

    pub fn live_write_seq(&self) -> u64 {
        self.mapping
            .atomic_load_u64(OFF_WRITE_SEQ, Ordering::Acquire)
            .unwrap_or(0)
            & MAX_SEQ
    }

    pub fn live_committed_hint(&self) -> u64 {
        self.mapping
            .atomic_load_u64(OFF_COMMITTED_HINT, Ordering::Acquire)
            .unwrap_or(0)
    }

    pub fn registered_site_count(&self) -> usize {
        let raw = self
            .mapping
            .atomic_load_u64(OFF_SYM_COUNT, Ordering::Acquire)
            .unwrap_or(0) as usize;
        raw.min(self.layout.sym_max_sites)
    }

    /// Hardened zero-TOCTOU symbol lookup by `site_id`.
    pub fn read_site(&self, site_id: u32) -> Result<Option<ShmSiteMeta>, ShmError> {
        let idx = site_id as usize;
        if idx >= self.layout.sym_max_sites {
            return Err(ShmError::CorruptSymbol("site_id out of bounds"));
        }
        let index_off = self.layout.sym_index_offset + idx * 8;
        let encoded = self
            .mapping
            .atomic_load_u64(index_off, Ordering::Acquire)
            .ok_or(ShmError::CorruptSymbol("cannot read sym index"))?;
        if encoded == 0 {
            return Ok(None);
        }

        let entry_off = usize::try_from(encoded - 1)
            .map_err(|_| ShmError::CorruptSymbol("entry_off overflow"))?;
        if entry_off % 8 != 0
            || entry_off
                .checked_add(SYM_ENTRY_HEADER_SIZE)
                .is_none_or(|end| end > self.layout.sym_arena_cap)
        {
            return Err(ShmError::CorruptSymbol("entry_off out of arena bounds"));
        }

        let abs_off = self.layout.sym_arena_offset + entry_off;
        let mut hdr = [0u8; SYM_ENTRY_HEADER_SIZE];
        if !self.mapping.volatile_read_bytes(abs_off, &mut hdr) {
            return Err(ShmError::CorruptSymbol("failed volatile header read"));
        }

        let stored_id = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let level = hdr[4];
        let field_count = hdr[5];
        let target_len = usize::from(u16::from_le_bytes([hdr[6], hdr[7]]));
        let name_len = usize::from(u16::from_le_bytes([hdr[8], hdr[9]]));
        let fields_len = usize::from(u16::from_le_bytes([hdr[10], hdr[11]]));
        let expected_cksum = u32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);

        if stored_id != site_id {
            return Err(ShmError::CorruptSymbol("stored site_id mismatch"));
        }

        let payload_len = target_len
            .checked_add(name_len)
            .and_then(|n| n.checked_add(fields_len))
            .ok_or(ShmError::CorruptSymbol("payload length overflow"))?;
        if entry_off
            .checked_add(SYM_ENTRY_HEADER_SIZE)
            .and_then(|n| n.checked_add(payload_len))
            .is_none_or(|end| end > self.layout.sym_arena_cap)
        {
            return Err(ShmError::CorruptSymbol("payload exceeds arena capacity"));
        }

        let mut payload = vec![0u8; payload_len];
        if !payload.is_empty()
            && !self
                .mapping
                .volatile_read_bytes(abs_off + SYM_ENTRY_HEADER_SIZE, &mut payload)
        {
            return Err(ShmError::CorruptSymbol("failed volatile payload read"));
        }

        let actual_cksum = bytes_checksum(site_id, level, field_count, &payload);
        if actual_cksum != expected_cksum {
            return Err(ShmError::CorruptSymbol("symbol checksum mismatch"));
        }

        let target = std::str::from_utf8(&payload[..target_len])
            .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in target"))?
            .to_owned();
        let name = std::str::from_utf8(&payload[target_len..target_len + name_len])
            .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in name"))?
            .to_owned();
        let fields_raw = std::str::from_utf8(&payload[target_len + name_len..])
            .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in fields"))?;
        let fields = if field_count == 0 {
            Vec::new()
        } else {
            fields_raw.split('\0').map(str::to_owned).collect()
        };

        Ok(Some(ShmSiteMeta {
            site_id,
            level,
            target,
            name,
            fields,
        }))
    }

    /// Drain committed events from a **live** producer, stopping at the first
    /// in-flight uncommitted slot so concurrent writers are never skipped.
    pub fn drain_live(&mut self, out: &mut Vec<ShmEvent>) -> DrainReport {
        self.drain_internal(out, false)
    }

    /// Drain **all** committed events remaining in the ring after the producer
    /// process has exited or been killed by `SIGKILL`.
    ///
    /// Scans every slot through `observed_write_seq`, safely skipping any slot
    /// that was interrupted mid-write (`WRITING_BIT`) or corrupted, so 100% of
    /// committed events across all threads are recovered!
    pub fn drain_after_crash(&mut self, out: &mut Vec<ShmEvent>) -> DrainReport {
        self.drain_internal(out, true)
    }

    fn drain_internal(&mut self, out: &mut Vec<ShmEvent>, skip_uncommitted: bool) -> DrainReport {
        // Read write_seq ONCE into a private register (zero TOCTOU).
        let observed_write_seq = self.live_write_seq();
        let mut report = DrainReport {
            observed_write_seq,
            ..DrainReport::default()
        };

        if observed_write_seq < self.next_seq {
            return report;
        }

        let cap = self.layout.ring_slot_count as u64;
        let window_start = observed_write_seq.saturating_sub(cap - 1).max(1);
        if window_start > self.next_seq {
            report.overwritten_before_read = window_start - self.next_seq;
            self.next_seq = window_start;
        }

        let mut seq = self.next_seq;
        let mut payload = [0u64; 7];

        while seq <= observed_write_seq {
            let slot_idx = (seq as usize) & self.ring_mask;
            let slot_off = self.layout.ring_offset + slot_idx * SLOT_SIZE;

            let Some(s1) = self.mapping.atomic_load_u64(slot_off, Ordering::Acquire) else {
                break;
            };

            if s1 != seq {
                if (s1 & WRITING_BIT) != 0 {
                    report.mid_write_crashed_slots += 1;
                } else {
                    report.uncommitted_slots += 1;
                }
                if skip_uncommitted {
                    seq += 1;
                    continue;
                } else {
                    break;
                }
            }

            if !self
                .mapping
                .volatile_read_u64_words(slot_off + 8, &mut payload)
            {
                break;
            }
            ShmMapping::acquire_fence();
            let Some(s2) = self.mapping.atomic_load_u64(slot_off, Ordering::Acquire) else {
                break;
            };

            if s1 != s2 {
                report.torn_reads += 1;
                if skip_uncommitted {
                    seq += 1;
                    continue;
                } else {
                    break;
                }
            }

            let expected_cksum = (payload[6] >> 32) as u32;
            let actual_cksum = slot_checksum(s1, &payload);
            if expected_cksum != actual_cksum {
                report.corrupted_checksums += 1;
                seq += 1;
                continue;
            }

            let site_id = payload[5] as u32;
            if (site_id as usize) >= self.layout.sym_max_sites {
                report.corrupted_site_ids += 1;
                seq += 1;
                continue;
            }

            out.push(ShmEvent {
                ring_seq: s1,
                timestamp: payload[0],
                stamp: payload[1],
                related: payload[2],
                v0: payload[3],
                v1: payload[4],
                site_id,
                kind: (payload[5] >> 32) as u8,
                level: (payload[5] >> 40) as u8,
                tag0: (payload[5] >> 48) as u8,
                tag1: (payload[5] >> 56) as u8,
                idx0: payload[6] as u8,
                idx1: (payload[6] >> 8) as u8,
                count: (payload[6] >> 16) as u8,
            });
            report.drained_events += 1;
            seq += 1;
        }

        self.next_seq = seq;
        report
    }
}

/// Safe wrapper sending `SIGKILL` to a target process ID (for crash tests).
pub fn send_sigkill(pid: u32) -> io::Result<()> {
    shm_mmap::send_sigkill(pid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memfd_create_roundtrip_symbols_and_events() {
        let cfg = ShmConfig {
            ring_slot_count: 1024,
            max_sites: 64,
            sym_arena_bytes: 4096,
        };
        let prod = ShmProducer::create_memfd("rw-unit-test", cfg).unwrap();
        let fd = prod.raw_fd().expect("memfd keeps fd");

        let s0 = prod
            .register_site("app::http", "request", 2, &["status", "latency_us"])
            .unwrap();
        let s1 = prod
            .register_site("app::db", "query_err", 4, &["code"])
            .unwrap();
        assert_eq!(s0, 0);
        assert_eq!(s1, 1);

        for i in 0..500u64 {
            prod.emit(&ShmEmitInput {
                timestamp: 1_000 + i,
                emitter_id: 3,
                emitter_seq: i,
                related: 0,
                v0: 200,
                v1: 50 + i,
                site_id: if i == 499 { s1 } else { s0 },
                kind: 4,
                level: if i == 499 { 4 } else { 2 },
                tag0: 1,
                tag1: 1,
                idx0: 0,
                idx1: 1,
                count: 2,
            });
        }

        let mut reader = ShmReader::from_borrowed_fd(fd).unwrap();
        assert_eq!(reader.registered_site_count(), 2);
        let meta0 = reader.read_site(s0).unwrap().unwrap();
        assert_eq!(meta0.target, "app::http");
        assert_eq!(meta0.name, "request");
        assert_eq!(meta0.fields, vec!["status", "latency_us"]);

        let meta1 = reader.read_site(s1).unwrap().unwrap();
        assert_eq!(meta1.target, "app::db");
        assert_eq!(meta1.level, 4);

        let mut out = Vec::new();
        let rep = reader.drain_live(&mut out);
        assert_eq!(rep.drained_events, 500);
        assert_eq!(out.len(), 500);
        for (i, ev) in out.iter().enumerate() {
            assert_eq!(ev.ring_seq, (i as u64) + 1);
            assert_eq!(ev.emitter_id(), 3);
            assert_eq!(ev.emitter_seq(), i as u64);
        }
    }

    #[test]
    fn hardened_reader_survives_corrupted_header_symbols_and_mid_write_slots() {
        let cfg = ShmConfig {
            ring_slot_count: 128,
            max_sites: 16,
            sym_arena_bytes: 1024,
        };
        let prod = ShmProducer::create_memfd("rw-corrupt-test", cfg).unwrap();
        let fd = prod.raw_fd().unwrap();
        let site_id = prod
            .register_site("app::test", "evt", 2, &["x"])
            .unwrap();

        // Emit 5 valid events (ring_seq 1..=5).
        for i in 0..5u64 {
            prod.emit(&ShmEmitInput {
                timestamp: 10 + i,
                emitter_id: 1,
                emitter_seq: i,
                related: 0,
                v0: i * 10,
                v1: 0,
                site_id,
                kind: 4,
                level: 2,
                tag0: 1,
                tag1: 0,
                idx0: 0,
                idx1: 0,
                count: 1,
            });
        }

        // Simulate crash mid-write on slot 2 (set WRITING_BIT) and corrupted checksum on slot 4.
        let slot2_off = prod.layout.ring_offset + 2 * SLOT_SIZE;
        prod.raw_corrupt_u64(slot2_off, 2 | WRITING_BIT);
        let slot4_v0_off = prod.layout.ring_offset + 4 * SLOT_SIZE + 32;
        prod.raw_corrupt_u64(slot4_v0_off, 0xBAD0_CAFE);

        // Corrupt site_id 1 index to point way past arena bounds!
        let bad_sym_idx_off = prod.layout.sym_index_offset + 8;
        prod.raw_corrupt_u64(bad_sym_idx_off, u64::MAX - 10);

        let mut reader = ShmReader::from_borrowed_fd(fd).unwrap();
        // Valid symbol 0 succeeds; corrupted symbol 1 returns Err cleanly (zero panic!).
        assert!(reader.read_site(0).unwrap().is_some());
        assert!(matches!(reader.read_site(1), Err(ShmError::CorruptSymbol(_))));
        assert!(matches!(reader.read_site(9999), Err(ShmError::CorruptSymbol(_))));

        // Crash recovery drain skips slot 2 (WRITING_BIT) and slot 4 (bad checksum)
        // and recovers valid slots 1, 3, 5!
        let mut out = Vec::new();
        let rep = reader.drain_after_crash(&mut out);
        assert_eq!(rep.mid_write_crashed_slots, 1);
        assert_eq!(rep.corrupted_checksums, 1);
        assert_eq!(rep.drained_events, 3);
        let seqs: Vec<u64> = out.iter().map(|e| e.ring_seq).collect();
        assert_eq!(seqs, vec![1, 3, 5]);

        // Corrupt header magic -> fresh reader cleanly rejects with CorruptHeader.
        prod.raw_corrupt_u64(OFF_MAGIC, 0xDEAD_BEEF);
        assert!(matches!(
            ShmReader::from_borrowed_fd(fd),
            Err(ShmError::CorruptHeader(_))
        ));
    }
}
