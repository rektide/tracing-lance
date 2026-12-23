//! Safe per-CPU `MAP_SHARED` / `memfd` ring producer, offset-addressed
//! `ShmSymbolTable`, and hardened untrusted-SHM sidecar reader (`ShmSidecarReader`).
//!
//! 100% safe Rust (`#![deny(unsafe_code)]`) over [`crate::shm_sys`].

use crate::{
    layout::{
        HDR_FULL_RETRIES, HDR_PACKED_HEAD, HDR_PACKED_TAIL, HDR_RSEQ_ABORTS, MAX_SITE_ID,
        OFF_HOST_EXITED, OFF_HOST_HEARTBEAT, OFF_HOST_MODE, OFF_HOST_PID, OFF_HOST_READY,
        OFF_SYM_COUNT, OFF_SYM_WRITE_OFFSET, SLOT_FLAG_SPILL_TRUNCATED, SYM_ENTRY_HEADER_SIZE,
        SYM_READY_FLAG, ShmConfig, ShmError, ShmLayout, WRITING_BIT, initialize_superblock,
        pack_meta0, slot_checksum, symbol_checksum, unpack_meta0, validate_superblock,
    },
    shm_sys::{
        ReserveOutcome, SEQ_MASK_40, SPILL_BITS, SPILL_MASK_24, ShmRegion, current_cpu_id,
        is_pid_alive, rseq_probe,
    },
};
use std::{
    os::fd::RawFd,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    thread,
};

static NEXT_PRODUCER_INSTANCE_ID: AtomicU64 = AtomicU64::new(1);

/// Slot reservation strategy on the shared `ArenaHeader` array.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArenaMode {
    /// Linux `rseq(2)` critical section directly on `MAP_SHARED` `ArenaHeader`
    /// (zero `LOCK` prefixes on both scalar AND string-spilling fast paths).
    RseqCpu,
    /// Control baseline: 0.5 ns `rseq.cpu_id` lookup + `LOCK CMPXCHG` on the
    /// exact same `MAP_SHARED` `ArenaHeader`.
    AtomicCpu,
}

/// Producer saturation behavior when a per-CPU ring (or spill ring) is full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPolicy {
    /// Non-blocking observability: shed immediately when full.
    Observability,
    /// Authoritative: spin/yield until the sidecar advances `packed_tail`.
    Authoritative,
}

/// Input payload for emitting one 64-byte slot (+ optional circular spill slice) into SHM.
#[derive(Clone, Copy, Debug)]
pub struct ShmEmitInput {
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

/// Validated event decoded out of untrusted SHM into private sidecar memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedShmEvent {
    pub cpu: u16,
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
    pub flags: u8,
}

/// Validated callsite descriptor resolved from the offset-addressed `ShmSymbolTable`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShmSiteMeta {
    pub site_id: u32,
    pub level: u8,
    pub target: String,
    pub name: String,
    pub file: String,
    pub line: u32,
    pub field_names: Vec<String>,
}

/// Aggregate producer statistics collected from the `MAP_SHARED` region.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProducerStats {
    pub num_cpus: usize,
    pub total_bytes: usize,
    pub total_rseq_aborts: u64,
    pub total_full_retries: u64,
    pub registered_sites: usize,
}

/// Diagnostic report returned by [`ShmSidecarReader`] live and crash-drain passes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrainReport {
    pub committed_rows: u64,
    pub uncommitted_mid_kill: u64,
    pub mid_write_slots: u64,
    pub checksum_errors: u64,
    pub site_errors: u64,
    pub torn_reads: u64,
    pub corrupt_bounds: u64,
}

impl DrainReport {
    pub fn accumulate(&mut self, other: DrainReport) {
        self.committed_rows += other.committed_rows;
        self.uncommitted_mid_kill += other.uncommitted_mid_kill;
        self.mid_write_slots += other.mid_write_slots;
        self.checksum_errors += other.checksum_errors;
        self.site_errors += other.site_errors;
        self.torn_reads += other.torn_reads;
        self.corrupt_bounds += other.corrupt_bounds;
    }
}

/// Multi-thread host producer writing into a single `MAP_SHARED` $P$-CPU region.
pub struct ShmArenaProducer {
    instance_id: u64,
    region: ShmRegion,
    layout: ShmLayout,
    slot_mask: usize,
    spill_mask: usize,
    max_spill_per_event: usize,
    mode: ArenaMode,
}

impl ShmArenaProducer {
    /// Initialize a fresh file-backed `MAP_SHARED` region on disk with `host_pid = 0`
    /// and `host_ready = 0` so an external `host_app` and `sidecar` can attach cleanly.
    pub fn init_file(path: &Path, cfg: ShmConfig) -> Result<ShmLayout, ShmError> {
        let layout = ShmLayout::compute(cfg)?;
        let region = ShmRegion::create_file(path, layout.total_size)?;
        initialize_superblock(&region, layout)?;
        Ok(layout)
    }

    /// Create a fresh file-backed `MAP_SHARED` region of `P` per-CPU arenas.
    pub fn create_file(path: &Path, cfg: ShmConfig, mode: ArenaMode) -> Result<Self, ShmError> {
        Self::ensure_rseq_ready()?;
        let layout = ShmLayout::compute(cfg)?;
        let region = ShmRegion::create_file(path, layout.total_size)?;
        initialize_superblock(&region, layout)?;
        let prod = Self::from_parts(region, layout, mode);
        prod.attach_host_metadata();
        Ok(prod)
    }

    /// Open an already-initialized file-backed `MAP_SHARED` region as host producer.
    pub fn open_file(path: &Path, mode: ArenaMode) -> Result<Self, ShmError> {
        Self::ensure_rseq_ready()?;
        let region = ShmRegion::open_file(path, true)?;
        let layout = validate_superblock(&region)?;
        let prod = Self::from_parts(region, layout, mode);
        prod.attach_host_metadata();
        Ok(prod)
    }

    /// Create an anonymous Linux `memfd_create` `MAP_SHARED` region.
    pub fn create_memfd(name: &str, cfg: ShmConfig, mode: ArenaMode) -> Result<Self, ShmError> {
        Self::ensure_rseq_ready()?;
        let layout = ShmLayout::compute(cfg)?;
        let region = ShmRegion::create_memfd(name, layout.total_size)?;
        initialize_superblock(&region, layout)?;
        let prod = Self::from_parts(region, layout, mode);
        prod.attach_host_metadata();
        Ok(prod)
    }

    /// Map an existing raw FD (such as an inherited `memfd`) as producer.
    pub fn from_borrowed_fd(fd: RawFd, mode: ArenaMode) -> Result<Self, ShmError> {
        Self::ensure_rseq_ready()?;
        let region = ShmRegion::mmap_borrowed_fd(fd, true)?;
        let layout = validate_superblock(&region)?;
        let prod = Self::from_parts(region, layout, mode);
        prod.attach_host_metadata();
        Ok(prod)
    }

    fn ensure_rseq_ready() -> Result<(), ShmError> {
        let probe = rseq_probe();
        if !probe.active {
            return Err(ShmError::RseqUnavailable);
        }
        Ok(())
    }

    fn from_parts(region: ShmRegion, layout: ShmLayout, mode: ArenaMode) -> Self {
        let max_spill = (layout.spill_bytes_per_cpu / 2).min(usize::from(u16::MAX));
        Self {
            instance_id: NEXT_PRODUCER_INSTANCE_ID.fetch_add(1, Ordering::Relaxed),
            region,
            slot_mask: layout.slots_per_cpu - 1,
            spill_mask: layout.spill_bytes_per_cpu - 1,
            max_spill_per_event: max_spill,
            layout,
            mode,
        }
    }

    fn attach_host_metadata(&self) {
        self.region
            .store_u64(OFF_HOST_PID, u64::from(std::process::id()), Ordering::Relaxed);
        let mode_id = match self.mode {
            ArenaMode::RseqCpu => 0,
            ArenaMode::AtomicCpu => 1,
        };
        self.region
            .store_u64(OFF_HOST_MODE, mode_id, Ordering::Relaxed);
        self.region.store_u32(OFF_HOST_EXITED, 0, Ordering::Relaxed);
        self.region.fetch_add_u64(OFF_HOST_HEARTBEAT, 1, Ordering::Release);
        self.region.store_u32(OFF_HOST_READY, 1, Ordering::Release);
    }

    #[inline]
    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    #[inline]
    pub fn raw_fd(&self) -> Option<RawFd> {
        self.region.raw_fd()
    }

    #[inline]
    pub fn layout(&self) -> ShmLayout {
        self.layout
    }

    #[inline]
    pub fn mode(&self) -> ArenaMode {
        self.mode
    }

    #[inline]
    pub fn total_bytes(&self) -> usize {
        self.layout.total_size
    }

    #[inline]
    pub fn touch_heartbeat(&self) {
        let _ = self
            .region
            .fetch_add_u64(OFF_HOST_HEARTBEAT, 1, Ordering::Release);
    }

    /// Signal graceful host exit to the sidecar (never runs on `SIGKILL`).
    pub fn mark_exited(&self) {
        self.region.store_u32(OFF_HOST_EXITED, 1, Ordering::Release);
    }

    /// Register a callsite once into the offset-addressed `ShmSymbolTable` (zero
    /// raw pointers) and return its compact `site_id: u32`.
    pub fn register_site(
        &self,
        level: u8,
        target: &str,
        name: &str,
        file: &str,
        line: u32,
        field_names: &[&str],
    ) -> Result<u32, ShmError> {
        let target_b = target.as_bytes();
        let name_b = name.as_bytes();
        let file_b = file.as_bytes();

        let mut fields_joined = Vec::new();
        for (i, f) in field_names.iter().enumerate() {
            if i > 0 {
                fields_joined.push(0u8);
            }
            fields_joined.extend_from_slice(f.as_bytes());
        }

        let target_len = u16::try_from(target_b.len())
            .map_err(|_| ShmError::InvalidConfig("target > u16::MAX"))?;
        let name_len = u16::try_from(name_b.len())
            .map_err(|_| ShmError::InvalidConfig("name > u16::MAX"))?;
        let file_len = u16::try_from(file_b.len())
            .map_err(|_| ShmError::InvalidConfig("file > u16::MAX"))?;
        let fields_len = u16::try_from(fields_joined.len())
            .map_err(|_| ShmError::InvalidConfig("fields > u16::MAX"))?;
        let field_count = u8::try_from(field_names.len())
            .map_err(|_| ShmError::InvalidConfig("field_count > u8::MAX"))?;

        let raw_id = self
            .region
            .fetch_add_u64(OFF_SYM_COUNT, 1, Ordering::AcqRel)
            .ok_or(ShmError::CorruptHeader("cannot bump sym_count"))?;
        if (raw_id as usize) >= self.layout.sym_max_sites || raw_id > u64::from(MAX_SITE_ID) {
            return Err(ShmError::SymbolTableFull);
        }
        let site_id = raw_id as u32;

        let payload_len = usize::from(target_len)
            + usize::from(name_len)
            + usize::from(file_len)
            + usize::from(fields_len);
        let entry_len = (SYM_ENTRY_HEADER_SIZE + payload_len + 7) & !7;
        let entry_len_u32 =
            u32::try_from(entry_len).map_err(|_| ShmError::InvalidConfig("entry too large"))?;

        let entry_off = self
            .region
            .fetch_add_u32(OFF_SYM_WRITE_OFFSET, entry_len_u32, Ordering::AcqRel)
            .ok_or(ShmError::CorruptHeader("cannot bump sym_write_offset"))?
            as usize;
        if entry_off
            .checked_add(entry_len)
            .is_none_or(|end| end > self.layout.sym_arena_capacity)
        {
            return Err(ShmError::SymbolArenaFull);
        }

        let mut payload = Vec::with_capacity(payload_len);
        payload.extend_from_slice(target_b);
        payload.extend_from_slice(name_b);
        payload.extend_from_slice(file_b);
        payload.extend_from_slice(&fields_joined);

        let cksum = symbol_checksum(site_id, level, field_count, line, &payload);

        let mut hdr = [0u8; SYM_ENTRY_HEADER_SIZE];
        hdr[0..4].copy_from_slice(&site_id.to_le_bytes());
        hdr[4] = level;
        hdr[5] = field_count;
        hdr[6..8].copy_from_slice(&target_len.to_le_bytes());
        hdr[8..10].copy_from_slice(&name_len.to_le_bytes());
        hdr[10..12].copy_from_slice(&file_len.to_le_bytes());
        hdr[12..14].copy_from_slice(&fields_len.to_le_bytes());
        hdr[14..16].copy_from_slice(&SYM_READY_FLAG.to_le_bytes());
        hdr[16..20].copy_from_slice(&line.to_le_bytes());
        hdr[20..24].copy_from_slice(&cksum.to_le_bytes());

        let abs_off = self.layout.sym_arena_offset + entry_off;
        assert!(self.region.copy_to_shm(abs_off, &hdr));
        if !payload.is_empty() {
            assert!(
                self.region
                    .copy_to_shm(abs_off + SYM_ENTRY_HEADER_SIZE, &payload)
            );
        }

        // Publish `(entry_off + 1)` with Release AFTER all symbol bytes are written.
        let index_off = self.layout.sym_index_offset + (site_id as usize) * 8;
        self.region
            .store_u64(index_off, (entry_off as u64) + 1, Ordering::Release);

        Ok(site_id)
    }

    #[cold]
    #[inline(never)]
    fn record_abort(&self) {
        let cpu = (current_cpu_id().unwrap_or(0) as usize) % self.layout.num_cpus;
        let off = self.layout.arena_header_offset(cpu) + HDR_RSEQ_ABORTS;
        let _ = self.region.fetch_add_u64(off, 1, Ordering::Relaxed);
    }

    #[cold]
    #[inline(never)]
    fn record_full_retry(&self, cpu: usize) {
        let idx = cpu % self.layout.num_cpus;
        let off = self.layout.arena_header_offset(idx) + HDR_FULL_RETRIES;
        let _ = self.region.fetch_add_u64(off, 1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn reserve_once(&self, spill_len: usize) -> ReserveOutcome {
        match self.mode {
            ArenaMode::RseqCpu => self.region.rseq_shm_reserve_cpu(
                self.layout.arenas_headers_offset,
                self.layout.num_cpus,
                self.layout.slots_per_cpu,
                spill_len,
                self.layout.spill_bytes_per_cpu,
            ),
            ArenaMode::AtomicCpu => self.region.atomic_shm_reserve_cpu(
                self.layout.arenas_headers_offset,
                self.layout.num_cpus,
                self.layout.slots_per_cpu,
                spill_len,
                self.layout.spill_bytes_per_cpu,
            ),
        }
    }

    /// Write circular spill bytes into CPU `cpu`'s spill ring at `spill_pos`.
    #[inline]
    fn write_spill(&self, cpu: usize, spill_pos: u32, spill: &[u8]) {
        let base = self.layout.spill_ring_base(cpu);
        let cap = self.layout.spill_bytes_per_cpu;
        let start = (spill_pos as usize) & self.spill_mask;
        let first = (cap - start).min(spill.len());
        let ok1 = self.region.copy_to_shm(base + start, &spill[..first]);
        debug_assert!(ok1);
        if first < spill.len() {
            let ok2 = self.region.copy_to_shm(base, &spill[first..]);
            debug_assert!(ok2);
        }
    }

    /// Phase 2: Two-phase crash-safe seqlock write of payload + optional spill + checksum.
    #[inline(always)]
    fn commit_slot(
        &self,
        cpu: usize,
        seq: u64,
        spill_pos: u32,
        ev: &ShmEmitInput,
        spill: &[u8],
        flags: u8,
    ) {
        let slot_idx = (seq as usize) & self.slot_mask;
        let slot_off = self.layout.slot_offset(cpu, slot_idx);
        let commit_val = seq + 1; // Always >= 1 (never collides with initial zeroed SHM)

        // Phase 2a: Mark slot in-progress (`WRITING_BIT`) with Release.
        self.region
            .store_u64(slot_off, commit_val | WRITING_BIT, Ordering::Release);

        // Phase 2b: Copy spill bytes (if any) into CPU `cpu`'s circular spill ring.
        if !spill.is_empty() {
            self.write_spill(cpu, spill_pos, spill);
        }

        let meta0 = pack_meta0(
            ev.site_id,
            ev.kind,
            ev.level,
            ev.count,
            ev.tag0,
            ev.tag1,
            ev.idx0,
            ev.idx1,
            flags,
            spill.len() as u16,
        );
        let mut words = [
            ev.timestamp,
            ev.stamp,
            ev.related,
            ev.v0,
            ev.v1,
            meta0,
            u64::from(spill_pos),
        ];
        let cksum = slot_checksum(seq, &words, spill);
        words[6] = u64::from(spill_pos) | (u64::from(cksum) << 32);

        let ok = self.region.write_u64_words(slot_off + 8, &words);
        debug_assert!(ok);

        // Phase 2c: Publish committed sequence with Release.
        self.region
            .store_u64(slot_off, commit_val, Ordering::Release);
    }

    /// Non-blocking emit (returns `Some((cpu, seq))` or `None` when full).
    #[inline]
    pub fn try_emit(&self, ev: &ShmEmitInput, spill: &[u8]) -> Option<(usize, u64)> {
        let (effective_spill, flags) = if spill.len() <= self.max_spill_per_event {
            (spill, 0u8)
        } else {
            (&[][..], SLOT_FLAG_SPILL_TRUNCATED)
        };

        loop {
            match self.reserve_once(effective_spill.len()) {
                ReserveOutcome::Reserved {
                    cpu,
                    seq,
                    spill_pos,
                } => {
                    self.commit_slot(cpu, seq, spill_pos, ev, effective_spill, flags);
                    return Some((cpu, seq));
                }
                ReserveOutcome::Aborted => {
                    self.record_abort();
                }
                ReserveOutcome::Full { cpu } => {
                    self.record_full_retry(cpu);
                    return None;
                }
                ReserveOutcome::InvalidCpu => return None,
            }
        }
    }

    /// Blocking/authoritative emit: retries on `rseq` abort and spins/yields on
    /// transient ring-full backpressure until the sidecar advances `packed_tail`.
    #[inline]
    pub fn emit_blocking(&self, ev: &ShmEmitInput, spill: &[u8]) -> (usize, u64) {
        let (effective_spill, flags) = if spill.len() <= self.max_spill_per_event {
            (spill, 0u8)
        } else {
            (&[][..], SLOT_FLAG_SPILL_TRUNCATED)
        };

        let mut spins = 0u32;
        loop {
            match self.reserve_once(effective_spill.len()) {
                ReserveOutcome::Reserved {
                    cpu,
                    seq,
                    spill_pos,
                } => {
                    self.commit_slot(cpu, seq, spill_pos, ev, effective_spill, flags);
                    return (cpu, seq);
                }
                ReserveOutcome::Aborted => {
                    self.record_abort();
                }
                ReserveOutcome::Full { cpu } => {
                    self.record_full_retry(cpu);
                    spins = spins.saturating_add(1);
                    if spins < 32 {
                        core::hint::spin_loop();
                    } else {
                        thread::yield_now();
                    }
                }
                ReserveOutcome::InvalidCpu => {
                    thread::yield_now();
                }
            }
        }
    }

    /// Emit according to `DeliveryPolicy` (`true` if admitted, `false` if shed).
    #[inline]
    pub fn emit_with_policy(
        &self,
        policy: DeliveryPolicy,
        ev: &ShmEmitInput,
        spill: &[u8],
    ) -> bool {
        match policy {
            DeliveryPolicy::Observability => self.try_emit(ev, spill).is_some(),
            DeliveryPolicy::Authoritative => {
                let _ = self.emit_blocking(ev, spill);
                true
            }
        }
    }

    pub fn stats(&self) -> ProducerStats {
        let mut aborts = 0u64;
        let mut full_retries = 0u64;
        for cpu in 0..self.layout.num_cpus {
            let base = self.layout.arena_header_offset(cpu);
            aborts += self
                .region
                .load_u64(base + HDR_RSEQ_ABORTS, Ordering::Relaxed)
                .unwrap_or(0);
            full_retries += self
                .region
                .load_u64(base + HDR_FULL_RETRIES, Ordering::Relaxed)
                .unwrap_or(0);
        }
        let sites = self
            .region
            .load_u64(OFF_SYM_COUNT, Ordering::Acquire)
            .unwrap_or(0) as usize;
        ProducerStats {
            num_cpus: self.layout.num_cpus,
            total_bytes: self.layout.total_size,
            total_rseq_aborts: aborts,
            total_full_retries: full_retries,
            registered_sites: sites.min(self.layout.sym_max_sites),
        }
    }

    /// Test-only helper to inject arbitrary corruption or simulate a mid-write `SIGKILL`.
    pub fn debug_corrupt_u64(&self, offset: usize, val: u64) {
        let _ = self.region.store_u64(offset, val, Ordering::SeqCst);
    }

    /// Test-only helper to read raw `u64` at `offset`.
    pub fn debug_read_u64(&self, offset: usize) -> Option<u64> {
        self.region.load_u64(offset, Ordering::SeqCst)
    }

    /// Test-only helper to simulate a thread killed after Phase-1 reservation and
    /// Phase-2a `WRITING_BIT` write (never completing Phase-2c).
    pub fn debug_inject_mid_write_slot(&self, spill_len: usize) -> Option<(usize, u64)> {
        loop {
            match self.reserve_once(spill_len) {
                ReserveOutcome::Reserved { cpu, seq, .. } => {
                    let slot_idx = (seq as usize) & self.slot_mask;
                    let slot_off = self.layout.slot_offset(cpu, slot_idx);
                    self.region
                        .store_u64(slot_off, (seq + 1) | WRITING_BIT, Ordering::Release);
                    return Some((cpu, seq));
                }
                ReserveOutcome::Aborted => {
                    self.record_abort();
                }
                _ => return None,
            }
        }
    }
}

/// Hardened untrusted-SHM sidecar reader draining all `P` per-CPU arenas into
/// private memory, resolving `ShmSymbolTable` callsites, and surviving host `SIGKILL`.
pub struct ShmSidecarReader {
    region: ShmRegion,
    layout: ShmLayout,
    slot_mask: usize,
    spill_mask: usize,
    cpu_range: core::ops::Range<usize>,
    /// Per-CPU consumer cursors: `(tail_seq: 40-bit, tail_spill: 24-bit)`.
    cursors: Vec<(u64, u32)>,
    /// Local validated callsite cache indexed directly by `site_id`.
    site_cache: Vec<Option<ShmSiteMeta>>,
    /// Reusable private spill decode buffer (zero per-event heap alloc).
    spill_scratch: Vec<u8>,
}

impl ShmSidecarReader {
    /// Open a file-backed `MAP_SHARED` region as the sidecar consumer owning all `P` arenas.
    /// Maps writable so the sidecar can advance `ArenaHeader.packed_tail` (Line 1).
    pub fn open_file(path: &Path) -> Result<Self, ShmError> {
        let region = ShmRegion::open_file(path, true)?;
        let layout = validate_superblock(&region)?;
        let range = 0..layout.num_cpus;
        Ok(Self::from_parts(region, layout, range))
    }

    /// Open a file-backed `MAP_SHARED` region owning a disjoint CPU range `cpu_range`
    /// (for parallel multi-worker sidecars where each worker owns a disjoint slice of `0..P`).
    pub fn open_file_range(
        path: &Path,
        cpu_range: core::ops::Range<usize>,
    ) -> Result<Self, ShmError> {
        let region = ShmRegion::open_file(path, true)?;
        let layout = validate_superblock(&region)?;
        let start = cpu_range.start.min(layout.num_cpus);
        let end = cpu_range.end.min(layout.num_cpus).max(start);
        Ok(Self::from_parts(region, layout, start..end))
    }

    /// Attach to an existing `memfd` / raw FD as the sidecar consumer.
    pub fn from_borrowed_fd(fd: RawFd) -> Result<Self, ShmError> {
        let region = ShmRegion::mmap_borrowed_fd(fd, true)?;
        let layout = validate_superblock(&region)?;
        let range = 0..layout.num_cpus;
        Ok(Self::from_parts(region, layout, range))
    }

    fn from_parts(
        region: ShmRegion,
        layout: ShmLayout,
        cpu_range: core::ops::Range<usize>,
    ) -> Self {
        let mut cursors = Vec::with_capacity(layout.num_cpus);
        for cpu in 0..layout.num_cpus {
            let tail_off = layout.arena_header_offset(cpu) + HDR_PACKED_TAIL;
            let packed = region.load_u64(tail_off, Ordering::Acquire).unwrap_or(0);
            cursors.push((packed >> SPILL_BITS, (packed & SPILL_MASK_24) as u32));
        }
        Self {
            region,
            slot_mask: layout.slots_per_cpu - 1,
            spill_mask: layout.spill_bytes_per_cpu - 1,
            cpu_range,
            cursors,
            site_cache: Vec::new(),
            spill_scratch: Vec::with_capacity(1024),
            layout,
        }
    }

    #[inline]
    pub fn layout(&self) -> ShmLayout {
        self.layout
    }

    #[inline]
    pub fn host_pid(&self) -> u32 {
        self.region
            .load_u64(OFF_HOST_PID, Ordering::Acquire)
            .unwrap_or(0) as u32
    }

    #[inline]
    pub fn host_ready(&self) -> bool {
        self.region
            .load_u32(OFF_HOST_READY, Ordering::Acquire)
            .unwrap_or(0)
            != 0
    }

    #[inline]
    pub fn host_exited(&self) -> bool {
        self.region
            .load_u32(OFF_HOST_EXITED, Ordering::Acquire)
            .unwrap_or(0)
            != 0
    }

    #[inline]
    pub fn host_heartbeat(&self) -> u64 {
        self.region
            .load_u64(OFF_HOST_HEARTBEAT, Ordering::Acquire)
            .unwrap_or(0)
    }

    /// Returns `true` if the host is known dead (either clean exit or OS PID gone).
    pub fn is_host_dead(&self) -> bool {
        if self.host_exited() {
            return true;
        }
        let pid = self.host_pid();
        pid != 0 && !is_pid_alive(pid)
    }

    pub fn total_rseq_aborts(&self) -> u64 {
        let mut sum = 0u64;
        for cpu in 0..self.layout.num_cpus {
            let off = self.layout.arena_header_offset(cpu) + HDR_RSEQ_ABORTS;
            sum += self.region.load_u64(off, Ordering::Relaxed).unwrap_or(0);
        }
        sum
    }

    /// Sum of reserved slot sequences (`packed_head >> 24`) across all `P` per-CPU arenas.
    pub fn total_head_seq(&self) -> u64 {
        let mut sum = 0u64;
        for cpu in 0..self.layout.num_cpus {
            let off = self.layout.arena_header_offset(cpu) + HDR_PACKED_HEAD;
            let packed = self.region.load_u64(off, Ordering::Acquire).unwrap_or(0);
            sum += packed >> SPILL_BITS;
        }
        sum
    }

    /// Sum of sidecar-drained slot sequences (`packed_tail >> 24`) across all `P` per-CPU arenas.
    pub fn total_tail_seq(&self) -> u64 {
        let mut sum = 0u64;
        for cpu in 0..self.layout.num_cpus {
            let off = self.layout.arena_header_offset(cpu) + HDR_PACKED_TAIL;
            let packed = self.region.load_u64(off, Ordering::Acquire).unwrap_or(0);
            sum += packed >> SPILL_BITS;
        }
        sum
    }

    pub fn resolved_site_count(&self) -> usize {
        self.site_cache.iter().filter(|s| s.is_some()).count()
    }

    pub fn cached_site(&self, site_id: u32) -> Option<&ShmSiteMeta> {
        self.site_cache.get(site_id as usize)?.as_ref()
    }

    /// Zero-TOCTOU validated lookup of `site_id` in `ShmSymbolTable` with local caching.
    pub fn resolve_site(&mut self, site_id: u32) -> Result<Option<&ShmSiteMeta>, ShmError> {
        let idx = site_id as usize;
        if idx >= self.layout.sym_max_sites {
            return Err(ShmError::CorruptSymbol("site_id out of bounds"));
        }
        if idx < self.site_cache.len() && self.site_cache[idx].is_some() {
            return Ok(self.site_cache[idx].as_ref());
        }

        let Some(meta) = self.read_site_uncached(site_id)? else {
            return Ok(None);
        };
        if self.site_cache.len() <= idx {
            self.site_cache.resize(idx + 1, None);
        }
        self.site_cache[idx] = Some(meta);
        Ok(self.site_cache[idx].as_ref())
    }

    fn read_site_uncached(&self, site_id: u32) -> Result<Option<ShmSiteMeta>, ShmError> {
        let idx = site_id as usize;
        if idx >= self.layout.sym_max_sites {
            return Err(ShmError::CorruptSymbol("site_id out of bounds"));
        }
        let index_off = self.layout.sym_index_offset + idx * 8;
        let encoded = self
            .region
            .load_u64(index_off, Ordering::Acquire)
            .ok_or(ShmError::CorruptSymbol("cannot read sym index"))?;
        if encoded == 0 {
            return Ok(None);
        }

        let entry_off = usize::try_from(encoded - 1)
            .map_err(|_| ShmError::CorruptSymbol("entry_off overflow"))?;
        if !entry_off.is_multiple_of(8)
            || entry_off
                .checked_add(SYM_ENTRY_HEADER_SIZE)
                .is_none_or(|end| end > self.layout.sym_arena_capacity)
        {
            return Err(ShmError::CorruptSymbol("entry_off out of arena bounds"));
        }

        let abs_off = self.layout.sym_arena_offset + entry_off;
        let mut hdr = [0u8; SYM_ENTRY_HEADER_SIZE];
        if !self.region.copy_from_shm(abs_off, &mut hdr) {
            return Err(ShmError::CorruptSymbol("failed volatile symbol header read"));
        }

        let stored_id = u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let level = hdr[4];
        let field_count = hdr[5];
        let target_len = usize::from(u16::from_le_bytes([hdr[6], hdr[7]]));
        let name_len = usize::from(u16::from_le_bytes([hdr[8], hdr[9]]));
        let file_len = usize::from(u16::from_le_bytes([hdr[10], hdr[11]]));
        let fields_len = usize::from(u16::from_le_bytes([hdr[12], hdr[13]]));
        let ready = u16::from_le_bytes([hdr[14], hdr[15]]);
        let line = u32::from_le_bytes([hdr[16], hdr[17], hdr[18], hdr[19]]);
        let expected_cksum = u32::from_le_bytes([hdr[20], hdr[21], hdr[22], hdr[23]]);

        if ready != SYM_READY_FLAG {
            return Err(ShmError::CorruptSymbol("symbol ready flag invalid"));
        }
        if stored_id != site_id {
            return Err(ShmError::CorruptSymbol("stored site_id mismatch"));
        }

        let payload_len = target_len
            .checked_add(name_len)
            .and_then(|n| n.checked_add(file_len))
            .and_then(|n| n.checked_add(fields_len))
            .ok_or(ShmError::CorruptSymbol("payload length overflow"))?;
        if entry_off
            .checked_add(SYM_ENTRY_HEADER_SIZE)
            .and_then(|n| n.checked_add(payload_len))
            .is_none_or(|end| end > self.layout.sym_arena_capacity)
        {
            return Err(ShmError::CorruptSymbol("symbol payload exceeds arena"));
        }

        let mut payload = vec![0u8; payload_len];
        if !payload.is_empty()
            && !self
                .region
                .copy_from_shm(abs_off + SYM_ENTRY_HEADER_SIZE, &mut payload)
        {
            return Err(ShmError::CorruptSymbol("failed volatile payload read"));
        }

        let actual_cksum = symbol_checksum(site_id, level, field_count, line, &payload);
        if actual_cksum != expected_cksum {
            return Err(ShmError::CorruptSymbol("symbol checksum mismatch"));
        }

        let p0 = target_len;
        let p1 = p0 + name_len;
        let p2 = p1 + file_len;
        let target = std::str::from_utf8(&payload[..p0])
            .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in target"))?
            .to_owned();
        let name = std::str::from_utf8(&payload[p0..p1])
            .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in name"))?
            .to_owned();
        let file = std::str::from_utf8(&payload[p1..p2])
            .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in file"))?
            .to_owned();

        let field_names = if field_count == 0 {
            Vec::new()
        } else {
            let joined = std::str::from_utf8(&payload[p2..])
                .map_err(|_| ShmError::CorruptSymbol("invalid utf8 in fields"))?;
            let list: Vec<String> = joined.split('\0').map(str::to_owned).collect();
            if list.len() != usize::from(field_count) {
                return Err(ShmError::CorruptSymbol("field_count mismatch"));
            }
            list
        };

        Ok(Some(ShmSiteMeta {
            site_id,
            level,
            target,
            name,
            file,
            line,
            field_names,
        }))
    }

    /// Read circular spill bytes from CPU `cpu`'s spill ring into `self.spill_scratch`
    /// via single volatile reads (zero TOCTOU).
    fn read_spill_into_scratch(&mut self, cpu: usize, spill_off: u32, spill_len: usize) -> bool {
        if spill_len > self.layout.spill_bytes_per_cpu {
            return false;
        }
        self.spill_scratch.resize(spill_len, 0);
        if spill_len == 0 {
            return true;
        }
        let base = self.layout.spill_ring_base(cpu);
        let cap = self.layout.spill_bytes_per_cpu;
        let start = (spill_off as usize) & self.spill_mask;
        let first = (cap - start).min(spill_len);
        if !self
            .region
            .copy_from_shm(base + start, &mut self.spill_scratch[..first])
        {
            return false;
        }
        if first < spill_len
            && !self
                .region
                .copy_from_shm(base, &mut self.spill_scratch[first..])
        {
            return false;
        }
        true
    }

    /// Live-drain up to `max_per_cpu` committed events from each of the `P` per-CPU
    /// arenas while the host is alive.
    ///
    /// If CPU `c`'s next slot is mid-write (`commit != expected`), pauses ONLY CPU `c`
    /// and continues draining the remaining `P - 1` arenas immediately!
    pub fn drain_live<F>(&mut self, max_per_cpu: usize, mut on_event: F) -> DrainReport
    where
        F: FnMut(&DecodedShmEvent, &[u8], &ShmSiteMeta),
    {
        let mut report = DrainReport::default();
        let range = self.cpu_range.clone();
        for cpu in range {
            self.drain_cpu(cpu, max_per_cpu, false, &mut report, &mut on_event);
        }
        report
    }

    /// Final crash-drain pass after the host has exited or been killed by `SIGKILL`.
    ///
    /// Scans every arena up to its observed `packed_head`, skipping any uncommitted
    /// mid-kill slot (recording `uncommitted_mid_kill`) and recovering 100% of
    /// committed slots before and after it across all owned arenas!
    pub fn drain_after_host_exit<F>(&mut self, mut on_event: F) -> DrainReport
    where
        F: FnMut(&DecodedShmEvent, &[u8], &ShmSiteMeta),
    {
        let mut report = DrainReport::default();
        let range = self.cpu_range.clone();
        for cpu in range {
            self.drain_cpu(cpu, usize::MAX, true, &mut report, &mut on_event);
        }
        report
    }

    fn drain_cpu<F>(
        &mut self,
        cpu: usize,
        max_slots: usize,
        host_dead: bool,
        report: &mut DrainReport,
        on_event: &mut F,
    ) where
        F: FnMut(&DecodedShmEvent, &[u8], &ShmSiteMeta),
    {
        let hdr_off = self.layout.arena_header_offset(cpu);
        let head_packed = self
            .region
            .load_u64(hdr_off + HDR_PACKED_HEAD, Ordering::Acquire)
            .unwrap_or(0);
        let head_seq = head_packed >> SPILL_BITS;

        let (mut tail_seq, mut tail_spill) = self.cursors[cpu];
        let available = head_seq.wrapping_sub(tail_seq) & SEQ_MASK_40;
        if available == 0 {
            return;
        }
        // Bound scan to at most `slots_per_cpu` slots to remain immune to a corrupted head.
        let limit = (available as usize)
            .min(self.layout.slots_per_cpu)
            .min(max_slots);

        let mut advanced = 0usize;
        while advanced < limit {
            let slot_idx = (tail_seq as usize) & self.slot_mask;
            let slot_off = self.layout.slot_offset(cpu, slot_idx);
            let expected_commit = tail_seq + 1;

            let Some(c1) = self.region.load_u64(slot_off, Ordering::Acquire) else {
                report.corrupt_bounds += 1;
                break;
            };

            if c1 != expected_commit {
                if !host_dead {
                    // Host is alive: pause ONLY this CPU arena until the in-flight writer commits.
                    break;
                }
                // Host is dead (`SIGKILL` / exited): skip uncommitted slot and keep scanning!
                if (c1 & WRITING_BIT) != 0 {
                    report.mid_write_slots += 1;
                    report.uncommitted_mid_kill += 1;
                } else {
                    report.uncommitted_mid_kill += 1;
                }
                tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                advanced += 1;
                continue;
            }

            // Read all 7 payload words ONCE into stack registers (zero TOCTOU).
            let mut words = [0u64; 7];
            if !self.region.read_u64_words(slot_off + 8, &mut words) {
                report.corrupt_bounds += 1;
                tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                advanced += 1;
                continue;
            }

            let (site_id, kind, level, count, tag0, tag1, idx0, idx1, flags, spill_len_u16) =
                unpack_meta0(words[5]);
            let spill_off = (words[6] & 0xFFFF_FFFF) as u32;
            let expected_cksum = (words[6] >> 32) as u32;
            let spill_len = usize::from(spill_len_u16);

            if spill_len > self.layout.spill_bytes_per_cpu || u64::from(spill_off) > SPILL_MASK_24 {
                report.corrupt_bounds += 1;
                tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                advanced += 1;
                continue;
            }

            if !self.read_spill_into_scratch(cpu, spill_off, spill_len) {
                report.corrupt_bounds += 1;
                tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                advanced += 1;
                continue;
            }

            // Seqlock verification after reading payload + spill.
            ShmRegion::acquire_fence();
            let c2 = self.region.load_u64(slot_off, Ordering::Acquire).unwrap_or(0);
            if c2 != expected_commit {
                report.torn_reads += 1;
                if host_dead {
                    tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                    advanced += 1;
                    continue;
                } else {
                    break;
                }
            }

            let actual_cksum = slot_checksum(tail_seq, &words, &self.spill_scratch);
            if actual_cksum != expected_cksum {
                report.checksum_errors += 1;
                tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                advanced += 1;
                continue;
            }

            // Validate and resolve callsite metadata from `ShmSymbolTable`.
            let site_ok = match self.resolve_site(site_id) {
                Ok(Some(_)) => true,
                Ok(None) | Err(_) => false,
            };
            if !site_ok {
                report.site_errors += 1;
                tail_seq = (tail_seq + 1) & SEQ_MASK_40;
                advanced += 1;
                continue;
            }

            let ev = DecodedShmEvent {
                cpu: cpu as u16,
                ring_seq: tail_seq,
                timestamp: words[0],
                stamp: words[1],
                related: words[2],
                v0: words[3],
                v1: words[4],
                site_id,
                kind,
                level,
                tag0,
                tag1,
                idx0,
                idx1,
                count,
                flags,
            };

            let meta = self.site_cache[site_id as usize]
                .as_ref()
                .expect("site verified present");
            on_event(&ev, &self.spill_scratch, meta);
            report.committed_rows += 1;

            tail_seq = (tail_seq + 1) & SEQ_MASK_40;
            if spill_len > 0 {
                tail_spill = (spill_off.wrapping_add(spill_len as u32)) & (SPILL_MASK_24 as u32);
            }
            advanced += 1;
        }

        if advanced > 0 {
            self.cursors[cpu] = (tail_seq, tail_spill);
            let new_packed_tail = (tail_seq << SPILL_BITS) | u64::from(tail_spill);
            self.region
                .store_u64(hdr_off + HDR_PACKED_TAIL, new_packed_tail, Ordering::Release);
        }
    }
}
