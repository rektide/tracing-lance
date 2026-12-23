//! Isolated `unsafe` boundary for `MAP_SHARED` / `memfd_create` mappings,
//! bounds-checked atomic/volatile primitives, x86_64 Linux `rseq(2)` per-CPU
//! SHM reservation assembly, and process lifecycle / `SIGKILL` helpers.
//!
//! This module is the ONLY place in `rseq-shm-sidecar` permitted to execute
//! `unsafe` code. Every other module, binary, test, and benchmark compiles
//! strictly under `#![deny(unsafe_code)]`.
//!
//! # Soundness Model
//! Shared memory may be concurrently mutated (or corrupted during a crash) by
//! another OS process. Therefore `ShmRegion` **never** constructs `&[u8]` or
//! `&mut [u8]` references into mapped memory; all cross-process reads and
//! writes use bounds-checked atomic operations or `ptr::read_volatile` /
//! `ptr::write_volatile` on raw pointers into private caller buffers.

use core::{
    mem::{offset_of, size_of},
    sync::atomic::{AtomicU32, AtomicU64, Ordering, fence},
};
use std::{
    ffi::CString,
    fs::{File, OpenOptions},
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    path::Path,
    ptr::{self, NonNull},
};

/// x86_64 glibc `RSEQ_SIG`: `0f b9 3d 53 30 05 53` (`ud1 0x53053053(%rip), %edi`).
pub const RSEQ_SIG: u32 = 0x5305_3053;

/// Minimum `struct rseq` size required for `cpu_id`, `rseq_cs`, `node_id`, `mm_cid`.
pub const MIN_RSEQ_SIZE: u32 = 32;

/// Fixed 256-byte stride (`1 << 8`) of each per-CPU `ArenaHeader` in SHM.
/// - Bytes `0..128` (Line 0): Producer-only (`packed_head`, `cached_packed_tail`, cold counters).
/// - Bytes `128..256` (Line 1): Consumer-only (`packed_tail`).
pub const ARENA_HEADER_STRIDE: usize = 256;

/// Packed head/tail bit geometry:
/// - Bits `24..64` (40 bits): monotonic slot sequence (`0..2^40`).
/// - Bits `0..24` (24 bits): monotonic circular spill byte position (`0..2^24`).
pub const SPILL_BITS: u32 = 24;
pub const SPILL_MASK_24: u64 = (1u64 << SPILL_BITS) - 1;
pub const SEQ_MASK_40: u64 = (1u64 << 40) - 1;

/// Exact userspace layout of Linux `struct rseq` (`/usr/include/linux/rseq.h`).
#[repr(C, align(32))]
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
    assert!(size_of::<RseqAbi>() == 32);
    assert!(offset_of!(RseqAbi, cpu_id_start) == 0);
    assert!(offset_of!(RseqAbi, cpu_id) == 4);
    assert!(offset_of!(RseqAbi, rseq_cs) == 8);
    assert!(offset_of!(RseqAbi, flags) == 16);
    assert!(offset_of!(RseqAbi, node_id) == 20);
    assert!(offset_of!(RseqAbi, mm_cid) == 24);
    assert!(offset_of!(RseqAbi, slice_ctrl) == 28);
};

/// Result of probing glibc's automatic per-thread `rseq(2)` registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RseqProbe {
    pub active: bool,
    pub rseq_offset: isize,
    pub rseq_size: u32,
    pub rseq_flags: u32,
    pub cpu_id: i32,
    pub node_id: u32,
    pub mm_cid: u32,
    pub possible_cpus: usize,
}

/// Outcome of a single Phase-1 `(cpu, seq, spill_pos)` reservation in SHM.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReserveOutcome {
    Reserved {
        cpu: usize,
        seq: u64,
        spill_pos: u32,
    },
    Full {
        cpu: usize,
    },
    Aborted,
    InvalidCpu,
}

/// Return value of `rseq_shm_reserve_cpu_asm` in `(RAX, RDX)`:
/// - `status_and_cpu` (`RAX`): `(status: i32) << 32 | (cpu: u32)`
/// - `old_packed` (`RDX`): `(seq: 40 bits << 24) | (spill_pos: 24 bits)`
#[repr(C)]
#[derive(Clone, Copy)]
struct RawReserve {
    status_and_cpu: u64,
    old_packed: u64,
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
unsafe extern "C" {
    static __rseq_offset: isize;
    static __rseq_size: u32;
    static __rseq_flags: u32;

    fn rseq_shm_reserve_cpu_asm(
        rseq_ptr: *mut u8,
        arenas_base: *mut u8,
        num_arenas: u32,
        slot_cap: u64,
        spill_len: u64,
        spill_cap: u64,
    ) -> RawReserve;
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
core::arch::global_asm!(
    // =========================================================================
    // 1. PIE-safe rseq_cs descriptor in .data.rel.ro (32-byte aligned)
    // =========================================================================
    r#"
    .pushsection .data.rel.ro,"aw",@progbits
    .balign 32
.Lrseq_shm_cs_cpu:
    .long 0
    .long 0
    .quad .Lrseq_shm_cpu_start
    .quad .Lrseq_shm_cpu_post_commit - .Lrseq_shm_cpu_start
    .quad .Lrseq_shm_cpu_abort
    .popsection
    "#,
    // =========================================================================
    // 2. rseq_shm_reserve_cpu_asm(
    //        rdi = rseq_ptr,
    //        rsi = arenas_base (MAP_SHARED ArenaHeader array),
    //        edx = num_arenas,
    //        rcx = slot_cap,
    //        r8  = spill_len (0..=65535),
    //        r9  = spill_cap (power of 2, <= 8 MiB),
    //    ) -> RawReserve { status_and_cpu: rax, old_packed: rdx }
    //
    //    Atomically reserves (seq, spill_pos) in a SINGLE committing plain store
    //    to headers[cpu_id].packed_head ([r10 + 0]) with ZERO LOCK prefixes!
    //
    //    status: 0 = Reserved, 1 = Full, -1 = Aborted, -2 = InvalidCpu
    // =========================================================================
    r#"
    .pushsection .text,"ax",@progbits
    .balign 16
    .globl rseq_shm_reserve_cpu_asm
    .hidden rseq_shm_reserve_cpu_asm
    .type rseq_shm_reserve_cpu_asm, @function
rseq_shm_reserve_cpu_asm:
    .cfi_startproc
    lea     rax, [rip + .Lrseq_shm_cs_cpu]
    mov     qword ptr [rdi + 8], rax        # rseq->rseq_cs = &.Lrseq_shm_cs_cpu
.Lrseq_shm_cpu_start:
    mov     eax, dword ptr [rdi + 4]        # eax = rseq->cpu_id
    cmp     eax, edx                        # unsigned: cpu_id < num_arenas?
    jae     .Lrseq_shm_cpu_invalid
    mov     edx, eax                        # save cpu_id in edx
    mov     r10d, eax                       # zero-extend cpu_id into r10
    shl     r10, 8                          # r10 = cpu_id * 256 (ARENA_HEADER_STRIDE)
    add     r10, rsi                        # r10 = &headers[cpu_id]

    mov     r11, qword ptr [r10]            # r11 = old_packed_head = (seq<<24) | spill_pos

    # --- Fast-path check against cached_packed_tail ([r10 + 8]) ---
    mov     rsi, qword ptr [r10 + 8]        # rsi = cached_packed_tail
    mov     rax, r11
    shr     rax, 24                         # rax = head_seq (40-bit)
    shr     rsi, 24                         # rsi = cached_tail_seq (40-bit)
    sub     rax, rsi
    shl     rax, 24
    shr     rax, 24                         # rax = (head_seq - cached_tail_seq) mod 2^40
    cmp     rax, rcx                        # used_slots < slot_cap?
    jae     .Lrseq_shm_refresh_tail

    test    r8, r8                          # spill_len == 0?
    jz      .Lrseq_shm_prep_no_spill

    # Check cached spill headroom: ((old_spill - cached_spill_tail) mod 2^24) + spill_len <= spill_cap
    mov     rsi, qword ptr [r10 + 8]
    mov     rax, r11
    sub     rax, rsi
    and     eax, 0x00FFFFFF                 # zero-extends low 24 bits into rax
    add     rax, r8
    cmp     rax, r9
    jbe     .Lrseq_shm_prep_with_spill

.Lrseq_shm_refresh_tail:
    # Slow path: refresh cached_packed_tail from consumer's packed_tail ([r10 + 128])
    mov     rsi, qword ptr [r10 + 128]
    mov     qword ptr [r10 + 8], rsi        # idempotent cache refresh

    mov     rax, r11
    shr     rax, 24
    shr     rsi, 24
    sub     rax, rsi
    shl     rax, 24
    shr     rax, 24
    cmp     rax, rcx
    jae     .Lrseq_shm_cpu_full

    test    r8, r8
    jz      .Lrseq_shm_prep_no_spill

    mov     rsi, qword ptr [r10 + 8]
    mov     rax, r11
    sub     rax, rsi
    and     eax, 0x00FFFFFF
    add     rax, r8
    cmp     rax, r9
    ja      .Lrseq_shm_cpu_full

.Lrseq_shm_prep_with_spill:
    mov     rax, r11
    add     rax, r8
    and     eax, 0x00FFFFFF                 # new_spill = (old_spill + spill_len) & 0x00FFFFFF
    mov     rsi, r11
    shr     rsi, 24
    inc     rsi
    shl     rsi, 24                         # new_seq = ((old_seq + 1) & 40-bit) << 24
    or      rax, rsi
    jmp     .Lrseq_shm_do_commit

.Lrseq_shm_prep_no_spill:
    lea     rax, [r11 + 0x01000000]         # (old_seq + 1) << 24 | old_spill (wraps cleanly at 2^40)

.Lrseq_shm_do_commit:
    mov     qword ptr [r10], rax            # *** SINGLE COMMITTING PLAIN STORE ***
.Lrseq_shm_cpu_post_commit:
    mov     qword ptr [rdi + 8], 0          # clear rseq->rseq_cs
    mov     eax, edx                        # rax = (0 << 32) | cpu_id
    mov     rdx, r11                        # rdx = old_packed_head
    ret

.Lrseq_shm_cpu_full:
    mov     qword ptr [rdi + 8], 0
    mov     eax, edx                        # low 32 bits = cpu_id
    bts     rax, 32                         # high 32 bits = 1 (Full)
    xor     edx, edx
    ret

.Lrseq_shm_cpu_invalid:
    mov     qword ptr [rdi + 8], 0
    mov     rax, -0x200000000               # high 32 bits = -2 (InvalidCpu)
    xor     edx, edx
    ret

    # Mandatory 4-byte RSEQ_SIG (0x53053053) immediately preceding abort_ip:
    # 0f b9 3d 53 30 05 53 -> ud1 0x53053053(%rip), %edi
    .byte   0x0f, 0xb9, 0x3d
    .long   0x53053053
.Lrseq_shm_cpu_abort:
    mov     rax, -0x100000000               # high 32 bits = -1 (Aborted)
    xor     edx, edx
    ret
    .cfi_endproc
    .size rseq_shm_reserve_cpu_asm, . - rseq_shm_reserve_cpu_asm
    .popsection
    "#
);

/// Read the current thread's linear thread pointer (`%fs:0`) on x86_64 Linux.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn thread_pointer() -> *mut u8 {
    let tp: *mut u8;
    // SAFETY: On x86_64 Linux glibc, `%fs:0` holds the thread's constant TCB pointer.
    unsafe {
        core::arch::asm!(
            "mov {}, fs:[0]",
            out(reg) tp,
            options(nostack, pure, readonly, preserves_flags),
        );
    }
    tp
}

/// Compute the current thread's glibc-registered `struct rseq` pointer.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn current_rseq_ptr() -> *mut RseqAbi {
    // SAFETY: `__rseq_offset` is a read-only glibc symbol initialized at process start.
    let offset = unsafe { __rseq_offset };
    thread_pointer()
        .wrapping_byte_offset(offset)
        .cast::<RseqAbi>()
}

/// Determine the number of possible logical CPUs (`max_cpu_id + 1`).
pub fn num_possible_cpus() -> usize {
    if let Ok(text) = std::fs::read_to_string("/sys/devices/system/cpu/possible")
        && let Some(max_id) = parse_cpu_list_max(&text)
    {
        return max_id + 1;
    }
    // SAFETY: `sysconf(_SC_NPROCESSORS_CONF)` is thread-safe and read-only.
    let conf = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_CONF) };
    if conf > 0 {
        return conf as usize;
    }
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}

fn parse_cpu_list_max(text: &str) -> Option<usize> {
    let mut max_cpu: Option<usize> = None;
    for part in text.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let val = if let Some((_, hi)) = part.split_once('-') {
            hi.trim().parse::<usize>().ok()?
        } else {
            part.parse::<usize>().ok()?
        };
        max_cpu = Some(max_cpu.map_or(val, |cur| cur.max(val)));
    }
    max_cpu
}

/// Probe glibc's automatic `rseq(2)` registration on the calling thread.
pub fn rseq_probe() -> RseqProbe {
    let possible_cpus = num_possible_cpus();
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `__rseq_*` symbols are static constants exported by glibc >= 2.35.
        let (rseq_offset, rseq_size, rseq_flags) =
            unsafe { (__rseq_offset, __rseq_size, __rseq_flags) };
        if rseq_size < MIN_RSEQ_SIZE {
            return RseqProbe {
                active: false,
                rseq_offset,
                rseq_size,
                rseq_flags,
                cpu_id: -1,
                node_id: 0,
                mm_cid: u32::MAX,
                possible_cpus,
            };
        }
        let ptr = current_rseq_ptr();
        // SAFETY: `rseq_size >= 32` covers `RseqAbi` owned by this thread's TCB.
        let (cpu_id, node_id, mm_cid) = unsafe {
            let cpu = ptr::read_volatile(ptr::addr_of!((*ptr).cpu_id)) as i32;
            let node = ptr::read_volatile(ptr::addr_of!((*ptr).node_id));
            let cid = ptr::read_volatile(ptr::addr_of!((*ptr).mm_cid));
            (cpu, node, cid)
        };
        let active = cpu_id >= 0 && (cpu_id as usize) < possible_cpus;
        RseqProbe {
            active,
            rseq_offset,
            rseq_size,
            rseq_flags,
            cpu_id,
            node_id,
            mm_cid,
            possible_cpus,
        }
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        RseqProbe {
            active: false,
            rseq_offset: 0,
            rseq_size: 0,
            rseq_flags: 0,
            cpu_id: -1,
            node_id: 0,
            mm_cid: u32::MAX,
            possible_cpus,
        }
    }
}

/// Fast volatile read of `rseq.cpu_id` (~0.3-0.5 ns on x86_64 Linux).
#[inline(always)]
pub fn current_cpu_id() -> Option<u32> {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: Reading `__rseq_size` and the current thread's `cpu_id` via
        // volatile read is race-free for the owning thread.
        unsafe {
            if __rseq_size < MIN_RSEQ_SIZE {
                return None;
            }
            let ptr = current_rseq_ptr();
            let cpu = ptr::read_volatile(ptr::addr_of!((*ptr).cpu_id)) as i32;
            (cpu >= 0).then_some(cpu as u32)
        }
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        None
    }
}

/// Owned `MAP_SHARED` virtual memory mapping backed by a file or anonymous `memfd`.
pub struct ShmRegion {
    ptr: NonNull<u8>,
    len: usize,
    _fd: Option<OwnedFd>,
}

// SAFETY: Every access to `self.ptr` is bounds-checked and uses atomic/volatile
// raw pointers or kernel-protected `rseq` assembly with zero Rust aliasing refs.
unsafe impl Send for ShmRegion {}
unsafe impl Sync for ShmRegion {}

impl ShmRegion {
    /// Create (or truncate) a file at `path` of size `len` and map it `MAP_SHARED`.
    pub fn create_file(path: &Path, len: usize) -> io::Result<Self> {
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shm length must be > 0",
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        file.set_len(len as u64)?;
        Self::mmap_file(file, len, true)
    }

    /// Open an existing file at `path` and map its entire length `MAP_SHARED`.
    pub fn open_file(path: &Path, writable: bool) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .open(path)?;
        let len = usize::try_from(file.metadata()?.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "shm file size overflows usize")
        })?;
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shm file is empty",
            ));
        }
        Self::mmap_file(file, len, writable)
    }

    /// Create an anonymous Linux `memfd_create` shared-memory region of size `len`.
    pub fn create_memfd(name: &str, len: usize) -> io::Result<Self> {
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "memfd length must be > 0",
            ));
        }
        let c_name = CString::new(name).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "memfd name contains NUL")
        })?;
        // SAFETY: `c_name` is a valid NUL-terminated C string; flags=0 is inheritable.
        let raw_fd = unsafe { libc::memfd_create(c_name.as_ptr(), 0) };
        if raw_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw_fd` is a freshly created valid FD owned exclusively by `owned`.
        let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let rc = unsafe { libc::ftruncate(owned.as_raw_fd(), len as libc::off_t) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Self::mmap_owned_fd(owned, len, true)
    }

    /// Map an existing raw FD (e.g., an inherited `memfd` in another process or reader).
    pub fn mmap_borrowed_fd(fd: RawFd, writable: bool) -> io::Result<Self> {
        let mut st: libc::stat = unsafe { core::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd, &mut st) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let len = usize::try_from(st.st_size)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid fd length"))?;
        if len == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "empty fd"));
        }
        let ptr = Self::raw_mmap(fd, len, writable)?;
        Ok(Self {
            ptr,
            len,
            _fd: None,
        })
    }

    fn mmap_file(file: File, len: usize, writable: bool) -> io::Result<Self> {
        Self::mmap_owned_fd(file.into(), len, writable)
    }

    fn mmap_owned_fd(owned: OwnedFd, len: usize, writable: bool) -> io::Result<Self> {
        let ptr = Self::raw_mmap(owned.as_raw_fd(), len, writable)?;
        Ok(Self {
            ptr,
            len,
            _fd: Some(owned),
        })
    }

    fn raw_mmap(fd: RawFd, len: usize, writable: bool) -> io::Result<NonNull<u8>> {
        let prot = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: `fd` is valid, `len > 0`, `MAP_SHARED` maps the backing object.
        let addr = unsafe { libc::mmap(ptr::null_mut(), len, prot, libc::MAP_SHARED, fd, 0) };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        NonNull::new(addr.cast::<u8>()).ok_or_else(|| io::Error::other("mmap returned null"))
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn raw_fd(&self) -> Option<RawFd> {
        self._fd.as_ref().map(AsRawFd::as_raw_fd)
    }

    #[inline]
    pub fn acquire_fence() {
        fence(Ordering::Acquire);
    }

    #[inline]
    pub fn load_u32(&self, offset: usize, order: Ordering) -> Option<u32> {
        if !offset.is_multiple_of(4) || offset.checked_add(4)? > self.len {
            return None;
        }
        // SAFETY: 4-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU32>()) };
        Some(atom.load(order))
    }

    #[inline]
    pub fn store_u32(&self, offset: usize, val: u32, order: Ordering) -> bool {
        if !offset.is_multiple_of(4) || offset.checked_add(4).is_none_or(|e| e > self.len) {
            return false;
        }
        // SAFETY: 4-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU32>()) };
        atom.store(val, order);
        true
    }

    #[inline]
    pub fn fetch_add_u32(&self, offset: usize, delta: u32, order: Ordering) -> Option<u32> {
        if !offset.is_multiple_of(4) || offset.checked_add(4)? > self.len {
            return None;
        }
        // SAFETY: 4-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU32>()) };
        Some(atom.fetch_add(delta, order))
    }

    #[inline]
    pub fn load_u64(&self, offset: usize, order: Ordering) -> Option<u64> {
        if !offset.is_multiple_of(8) || offset.checked_add(8)? > self.len {
            return None;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        Some(atom.load(order))
    }

    #[inline]
    pub fn store_u64(&self, offset: usize, val: u64, order: Ordering) -> bool {
        if !offset.is_multiple_of(8) || offset.checked_add(8).is_none_or(|e| e > self.len) {
            return false;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        atom.store(val, order);
        true
    }

    #[inline]
    pub fn cas_u64(
        &self,
        offset: usize,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> Option<Result<u64, u64>> {
        if !offset.is_multiple_of(8) || offset.checked_add(8)? > self.len {
            return None;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        Some(atom.compare_exchange_weak(current, new, success, failure))
    }

    #[inline]
    pub fn fetch_add_u64(&self, offset: usize, delta: u64, order: Ordering) -> Option<u64> {
        if !offset.is_multiple_of(8) || offset.checked_add(8)? > self.len {
            return None;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        Some(atom.fetch_add(delta, order))
    }

    /// Copy `src` bytes into SHM at `offset` via volatile raw writes (zero aliasing).
    #[inline]
    pub fn copy_to_shm(&self, offset: usize, src: &[u8]) -> bool {
        let Some(end) = offset.checked_add(src.len()) else {
            return false;
        };
        if end > self.len {
            return false;
        }
        // SAFETY: `[offset, offset + src.len())` is strictly inside the mapping.
        let dst = unsafe { self.ptr.as_ptr().add(offset) };
        let mut i = 0usize;
        while i < src.len() && !(dst as usize + i).is_multiple_of(8) {
            unsafe { ptr::write_volatile(dst.add(i), src[i]) };
            i += 1;
        }
        while i + 8 <= src.len() {
            let word = u64::from_ne_bytes(src[i..i + 8].try_into().unwrap());
            unsafe { ptr::write_volatile(dst.add(i).cast::<u64>(), word) };
            i += 8;
        }
        while i < src.len() {
            unsafe { ptr::write_volatile(dst.add(i), src[i]) };
            i += 1;
        }
        true
    }

    /// Copy `dst.len()` bytes from SHM at `offset` into private `dst` via volatile
    /// single-read raw operations (zero aliasing, zero TOCTOU).
    #[inline]
    pub fn copy_from_shm(&self, offset: usize, dst: &mut [u8]) -> bool {
        let Some(end) = offset.checked_add(dst.len()) else {
            return false;
        };
        if end > self.len {
            return false;
        }
        // SAFETY: `[offset, offset + dst.len())` is strictly inside the mapping.
        let src = unsafe { self.ptr.as_ptr().add(offset) };
        let mut i = 0usize;
        while i < dst.len() && !(src as usize + i).is_multiple_of(8) {
            dst[i] = unsafe { ptr::read_volatile(src.add(i)) };
            i += 1;
        }
        while i + 8 <= dst.len() {
            let word = unsafe { ptr::read_volatile(src.add(i).cast::<u64>()) };
            dst[i..i + 8].copy_from_slice(&word.to_ne_bytes());
            i += 8;
        }
        while i < dst.len() {
            dst[i] = unsafe { ptr::read_volatile(src.add(i)) };
            i += 1;
        }
        true
    }

    /// Fast 8-byte aligned volatile write of `src.len()` `u64` words into SHM.
    #[inline]
    pub fn write_u64_words(&self, offset: usize, src: &[u64]) -> bool {
        let Some(bytes) = src.len().checked_mul(8) else {
            return false;
        };
        let Some(end) = offset.checked_add(bytes) else {
            return false;
        };
        if !offset.is_multiple_of(8) || end > self.len {
            return false;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let base = unsafe { self.ptr.as_ptr().add(offset).cast::<u64>() };
        for (i, &w) in src.iter().enumerate() {
            unsafe { ptr::write_volatile(base.add(i), w) };
        }
        true
    }

    /// Fast 8-byte aligned volatile read of `dst.len()` `u64` words from SHM.
    #[inline]
    pub fn read_u64_words(&self, offset: usize, dst: &mut [u64]) -> bool {
        let Some(bytes) = dst.len().checked_mul(8) else {
            return false;
        };
        let Some(end) = offset.checked_add(bytes) else {
            return false;
        };
        if !offset.is_multiple_of(8) || end > self.len {
            return false;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let base = unsafe { self.ptr.as_ptr().add(offset).cast::<u64>() };
        for (i, slot) in dst.iter_mut().enumerate() {
            *slot = unsafe { ptr::read_volatile(base.add(i)) };
        }
        true
    }

    /// Phase 1 (`RseqCpu`): Execute the Linux `rseq(2)` critical section directly
    /// on the `MAP_SHARED` per-CPU `ArenaHeader` array (`0` `LOCK` prefixes).
    #[inline(always)]
    pub(crate) fn rseq_shm_reserve_cpu(
        &self,
        arenas_offset: usize,
        num_arenas: usize,
        slot_cap: usize,
        spill_len: usize,
        spill_cap: usize,
    ) -> ReserveOutcome {
        // Bounds-verify the entire `ArenaHeader` array before passing raw pointer to asm.
        let Some(headers_bytes) = num_arenas.checked_mul(ARENA_HEADER_STRIDE) else {
            return ReserveOutcome::InvalidCpu;
        };
        let Some(headers_end) = arenas_offset.checked_add(headers_bytes) else {
            return ReserveOutcome::InvalidCpu;
        };
        if !arenas_offset.is_multiple_of(ARENA_HEADER_STRIDE)
            || headers_end > self.len
            || num_arenas > u32::MAX as usize
        {
            return ReserveOutcome::InvalidCpu;
        }

        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            let rseq_ptr = current_rseq_ptr().cast::<u8>();
            // SAFETY:
            // - `rseq_ptr` points to this thread's glibc-registered `struct rseq`.
            // - `[arenas_offset, arenas_offset + num_arenas * 256)` is verified in-bounds
            //   and 256-byte aligned inside this `MAP_SHARED` mapping.
            // - `rseq_shm_reserve_cpu_asm` bounds-checks `cpu_id < num_arenas` before
            //   indexing `arenas_base + (cpu_id << 8)` and commits with a single store.
            let arenas_base = unsafe { self.ptr.as_ptr().add(arenas_offset) };
            let raw = unsafe {
                rseq_shm_reserve_cpu_asm(
                    rseq_ptr,
                    arenas_base,
                    num_arenas as u32,
                    slot_cap as u64,
                    spill_len as u64,
                    spill_cap as u64,
                )
            };
            let status = (raw.status_and_cpu >> 32) as i32;
            let cpu = raw.status_and_cpu as u32 as usize;
            match status {
                0 => ReserveOutcome::Reserved {
                    cpu,
                    seq: raw.old_packed >> SPILL_BITS,
                    spill_pos: (raw.old_packed & SPILL_MASK_24) as u32,
                },
                1 => ReserveOutcome::Full { cpu },
                -1 => ReserveOutcome::Aborted,
                _ => ReserveOutcome::InvalidCpu,
            }
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            let _ = (slot_cap, spill_len, spill_cap);
            ReserveOutcome::InvalidCpu
        }
    }

    /// Phase 1 (`AtomicCpu` control mode): reads `rseq.cpu_id` (~0.5 ns) and
    /// reserves `(seq, spill_pos)` via `LOCK CMPXCHG` on the exact same SHM
    /// `ArenaHeader` layout.
    #[inline(always)]
    pub(crate) fn atomic_shm_reserve_cpu(
        &self,
        arenas_offset: usize,
        num_arenas: usize,
        slot_cap: usize,
        spill_len: usize,
        spill_cap: usize,
    ) -> ReserveOutcome {
        let Some(cpu_u32) = current_cpu_id() else {
            return ReserveOutcome::InvalidCpu;
        };
        let cpu = cpu_u32 as usize;
        if cpu >= num_arenas {
            return ReserveOutcome::InvalidCpu;
        }
        let hdr_off = arenas_offset + cpu * ARENA_HEADER_STRIDE;
        let cap_slots = slot_cap as u64;
        let cap_spill = spill_cap as u64;
        let need_spill = spill_len as u64;

        loop {
            let Some(old_packed) = self.load_u64(hdr_off, Ordering::Relaxed) else {
                return ReserveOutcome::InvalidCpu;
            };
            let Some(cached_tail) = self.load_u64(hdr_off + 8, Ordering::Relaxed) else {
                return ReserveOutcome::InvalidCpu;
            };

            let old_seq = old_packed >> SPILL_BITS;
            let old_spill = old_packed & SPILL_MASK_24;
            let c_seq = cached_tail >> SPILL_BITS;
            let c_spill = cached_tail & SPILL_MASK_24;

            let used_slots = old_seq.wrapping_sub(c_seq) & SEQ_MASK_40;
            let used_spill = old_spill.wrapping_sub(c_spill) & SPILL_MASK_24;

            if used_slots >= cap_slots || (need_spill > 0 && used_spill + need_spill > cap_spill) {
                let Some(fresh_tail) = self.load_u64(hdr_off + 128, Ordering::Acquire) else {
                    return ReserveOutcome::InvalidCpu;
                };
                self.store_u64(hdr_off + 8, fresh_tail, Ordering::Relaxed);
                let f_seq = fresh_tail >> SPILL_BITS;
                let f_spill = fresh_tail & SPILL_MASK_24;
                let fresh_used_slots = old_seq.wrapping_sub(f_seq) & SEQ_MASK_40;
                let fresh_used_spill = old_spill.wrapping_sub(f_spill) & SPILL_MASK_24;
                if fresh_used_slots >= cap_slots
                    || (need_spill > 0 && fresh_used_spill + need_spill > cap_spill)
                {
                    return ReserveOutcome::Full { cpu };
                }
            }

            let new_seq = (old_seq.wrapping_add(1)) & SEQ_MASK_40;
            let new_spill = (old_spill.wrapping_add(need_spill)) & SPILL_MASK_24;
            let new_packed = (new_seq << SPILL_BITS) | new_spill;

            match self.cas_u64(
                hdr_off,
                old_packed,
                new_packed,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Some(Ok(_)) => {
                    return ReserveOutcome::Reserved {
                        cpu,
                        seq: old_seq,
                        spill_pos: old_spill as u32,
                    };
                }
                Some(Err(_)) => continue,
                None => return ReserveOutcome::InvalidCpu,
            }
        }
    }
}

impl Drop for ShmRegion {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.len` came from a successful `libc::mmap`.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len);
        }
    }
}

/// Deliver a real OS `SIGKILL` to `pid`.
pub fn kill_sigkill(pid: u32) -> io::Result<()> {
    // SAFETY: `kill(pid, SIGKILL)` is a standard POSIX syscall.
    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Check whether `pid` is still alive (returns `false` on `ESRCH` OR if Linux
/// `/proc/<pid>/stat` reports zombie `'Z'` / dead `'X'` state).
pub fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    // SAFETY: `kill(pid, 0)` probes process existence without delivering a signal.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return false;
        }
    }
    // Distinguish a live process from an un-reaped zombie on Linux.
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        && let Some(rparen) = stat.rfind(')')
        && let Some(state_byte) = stat.as_bytes().get(rparen + 2)
        && (*state_byte == b'Z' || *state_byte == b'X')
    {
        return false;
    }
    true
}
