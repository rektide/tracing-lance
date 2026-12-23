//! Isolated x86_64 Linux `rseq(2)` assembly, glibc ABI probing, and lock-free
//! per-CPU ring storage (`#[allow(unsafe_code)]` boundary).
//!
//! This module is the ONLY place in `rseq-per-cpu-arena` that executes `unsafe`
//! code. Everything above it (`arena.rs`, `lib.rs`, tests, and benchmarks)
//! compiles under `#![deny(unsafe_code)]`.

use core::{
    cell::UnsafeCell,
    mem::{MaybeUninit, offset_of, size_of},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::sync::Arc;

/// x86_64 glibc `RSEQ_SIG` from `/usr/include/x86_64-linux-gnu/bits/rseq.h`:
/// `0f b9 3d 53 30 05 53` (`ud1 0x53053053(%rip), %edi`).
pub const RSEQ_SIG: u32 = 0x5305_3053;

/// Minimum `struct rseq` feature area size required for `cpu_id`, `rseq_cs`,
/// `node_id`, and `mm_cid`.
pub const MIN_RSEQ_SIZE: u32 = 32;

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
    /// Whether glibc registered `rseq` with `size >= 32` and a valid `cpu_id`.
    pub active: bool,
    /// Offset from x86_64 thread pointer (`%fs:0`) to `struct rseq`.
    pub rseq_offset: isize,
    /// Registered `struct rseq` size reported by glibc (`__rseq_size`).
    pub rseq_size: u32,
    /// Registration flags reported by glibc (`__rseq_flags`).
    pub rseq_flags: u32,
    /// Current logical CPU ID (`rseq.cpu_id`, or negative sentinel if inactive).
    pub cpu_id: i32,
    /// Current NUMA node ID (`rseq.node_id`).
    pub node_id: u32,
    /// Current per-mm concurrency ID (`rseq.mm_cid`, Linux >= 6.3).
    pub mm_cid: u32,
    /// Whether `mm_cid` appears active and in-bounds (`mm_cid < possible_cpus`).
    pub mm_cid_supported: bool,
    /// Number of possible logical CPUs on this host (`0..possible_cpus`).
    pub possible_cpus: usize,
}

/// Strategy used to reserve a sequence number inside each per-CPU arena.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArenaMode {
    /// Linux `rseq` critical section indexed by `rseq.cpu_id` (0 `LOCK` prefixes).
    RseqCpu,
    /// Linux `rseq` critical section indexed by `rseq.mm_cid` (0 `LOCK` prefixes,
    /// compact concurrency IDs on Linux >= 6.3).
    RseqMmCid,
    /// Control baseline: uses `rseq.cpu_id` for 0.3 ns CPU lookup, then reserves
    /// `head` via `AtomicU64::compare_exchange_weak` (`LOCK CMPXCHG`). Isolates
    /// per-CPU sharding from eliminating the `LOCK` prefix.
    AtomicCpu,
}

/// Outcome of a single Phase-1 slot reservation attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReserveOutcome {
    Reserved { cpu: usize, seq: u64 },
    Full { cpu: usize },
    Aborted,
    InvalidCpu,
}

/// Cache-line-isolated per-CPU ring cursor header (strictly 256 bytes = `1 << 8`).
///
/// - Bytes `0..128` (Line 0): Producer-only cache line (`head`, `cached_tail`).
///   Under `RseqCpu`/`RseqMmCid`, only the owning CPU reads/writes this line
///   with plain non-atomic instructions, keeping it in L1D-Modified state.
/// - Bytes `128..256` (Line 1): Consumer-written cache line (`tail`).
///   Only read by producers when `head - cached_tail >= capacity`.
#[repr(C, align(128))]
struct ArenaHeader {
    head: AtomicU64,
    cached_tail: AtomicU64,
    _pad0: [u8; 112],
    tail: AtomicU64,
    _pad1: [u8; 120],
}

const ARENA_HEADER_STRIDE: usize = 256;

const _: () = {
    assert!(size_of::<ArenaHeader>() == ARENA_HEADER_STRIDE);
    assert!(offset_of!(ArenaHeader, head) == 0);
    assert!(offset_of!(ArenaHeader, cached_tail) == 8);
    assert!(offset_of!(ArenaHeader, tail) == 128);
};

impl ArenaHeader {
    fn new() -> Self {
        Self {
            head: AtomicU64::new(0),
            cached_tail: AtomicU64::new(0),
            _pad0: [0; 112],
            tail: AtomicU64::new(0),
            _pad1: [0; 120],
        }
    }
}

#[repr(align(128))]
struct PaddedCounter(AtomicU64);

struct ArenaStorage<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    commit_seq: Box<[AtomicU64]>,
}

/// Return value of the x86_64 `global_asm!` reserve functions, returned in
/// `(RAX, RDX)` per System V AMD64 ABI:
/// - `status_and_cpu` (`RAX`): `(status: i32) << 32 | (cpu: u32)`
/// - `seq` (`RDX`): reserved monotonic sequence number (when `status == 0`)
#[repr(C)]
#[derive(Clone, Copy)]
struct RawReserve {
    status_and_cpu: u64,
    seq: u64,
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
unsafe extern "C" {
    static __rseq_offset: isize;
    static __rseq_size: u32;
    static __rseq_flags: u32;

    fn rseq_reserve_cpu_asm(
        rseq_ptr: *mut u8,
        arenas_base: *mut u8,
        num_arenas: u32,
        capacity: u64,
    ) -> RawReserve;

    fn rseq_reserve_mm_cid_asm(
        rseq_ptr: *mut u8,
        arenas_base: *mut u8,
        num_arenas: u32,
        capacity: u64,
    ) -> RawReserve;
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
core::arch::global_asm!(
    // =========================================================================
    // 1. rseq_cs descriptors in .data.rel.ro (PIE-safe RelRo, 32-byte aligned)
    // =========================================================================
    r#"
    .pushsection .data.rel.ro,"aw",@progbits
    .balign 32
.Lrseq_cs_cpu:
    .long 0
    .long 0
    .quad .Lrseq_cpu_start
    .quad .Lrseq_cpu_post_commit - .Lrseq_cpu_start
    .quad .Lrseq_cpu_abort

    .balign 32
.Lrseq_cs_mm_cid:
    .long 0
    .long 0
    .quad .Lrseq_mm_cid_start
    .quad .Lrseq_mm_cid_post_commit - .Lrseq_mm_cid_start
    .quad .Lrseq_mm_cid_abort
    .popsection
    "#,
    // =========================================================================
    // 2. rseq_reserve_cpu_asm(rdi=rseq_ptr, rsi=arenas_base, edx=num_arenas, rcx=capacity)
    //    Returns RawReserve { status_and_cpu: rax, seq: rdx }
    //    status: 0 = Reserved, 1 = Full, -1 = Aborted, -2 = InvalidCpu
    // =========================================================================
    r#"
    .pushsection .text,"ax",@progbits
    .balign 16
    .globl rseq_reserve_cpu_asm
    .hidden rseq_reserve_cpu_asm
    .type rseq_reserve_cpu_asm, @function
rseq_reserve_cpu_asm:
    .cfi_startproc
    lea     rax, [rip + .Lrseq_cs_cpu]
    mov     qword ptr [rdi + 8], rax        # rseq->rseq_cs = &.Lrseq_cs_cpu
.Lrseq_cpu_start:
    mov     eax, dword ptr [rdi + 4]        # eax = rseq->cpu_id
    cmp     eax, edx                        # unsigned: cpu_id < num_arenas?
    jae     .Lrseq_cpu_invalid
    mov     edx, eax                        # save cpu_id in edx
    mov     r10d, eax                       # zero-extend cpu_id into r10
    shl     r10, 8                          # r10 = cpu_id * 256 (ARENA_HEADER_STRIDE)
    add     r10, rsi                        # r10 = &headers[cpu_id]

    mov     r11, qword ptr [r10]            # r11 = header.head
    mov     rax, r11
    sub     rax, qword ptr [r10 + 8]        # rax = head - header.cached_tail
    cmp     rax, rcx                        # (head - cached_tail) < capacity?
    jb      .Lrseq_cpu_commit

    # Slow path: refresh cached_tail from consumer's tail (offset 128)
    mov     rax, qword ptr [r10 + 128]      # rax = header.tail
    mov     qword ptr [r10 + 8], rax        # header.cached_tail = tail (monotonic)
    sub     rax, r11                        # rax = tail - head
    neg     rax                             # rax = head - tail (wrap-safe)
    cmp     rax, rcx                        # (head - tail) < capacity?
    jae     .Lrseq_cpu_full

.Lrseq_cpu_commit:
    lea     rax, [r11 + 1]                  # next_head = head + 1
    mov     qword ptr [r10], rax            # *** SINGLE COMMITTING PLAIN STORE ***
.Lrseq_cpu_post_commit:
    mov     qword ptr [rdi + 8], 0          # clear rseq->rseq_cs
    mov     eax, edx                        # rax = (0 << 32) | cpu_id
    mov     rdx, r11                        # rdx = reserved seq
    ret

.Lrseq_cpu_full:
    mov     qword ptr [rdi + 8], 0
    mov     eax, edx                        # low 32 bits = cpu_id
    bts     rax, 32                         # high 32 bits = 1 (Full)
    xor     edx, edx
    ret

.Lrseq_cpu_invalid:
    mov     qword ptr [rdi + 8], 0
    mov     rax, -0x200000000               # high 32 bits = -2 (InvalidCpu)
    xor     edx, edx
    ret

    # Mandatory 4-byte RSEQ_SIG (0x53053053) immediately preceding abort_ip:
    # 0f b9 3d 53 30 05 53 -> ud1 0x53053053(%rip), %edi
    .byte   0x0f, 0xb9, 0x3d
    .long   0x53053053
.Lrseq_cpu_abort:
    mov     rax, -0x100000000               # high 32 bits = -1 (Aborted)
    xor     edx, edx
    ret
    .cfi_endproc
    .size rseq_reserve_cpu_asm, . - rseq_reserve_cpu_asm
    "#,
    // =========================================================================
    // 3. rseq_reserve_mm_cid_asm(rdi=rseq_ptr, rsi=arenas_base, edx=num_arenas, rcx=capacity)
    //    Identical critical section indexing rseq->mm_cid (offset 24).
    // =========================================================================
    r#"
    .balign 16
    .globl rseq_reserve_mm_cid_asm
    .hidden rseq_reserve_mm_cid_asm
    .type rseq_reserve_mm_cid_asm, @function
rseq_reserve_mm_cid_asm:
    .cfi_startproc
    lea     rax, [rip + .Lrseq_cs_mm_cid]
    mov     qword ptr [rdi + 8], rax        # rseq->rseq_cs = &.Lrseq_cs_mm_cid
.Lrseq_mm_cid_start:
    mov     eax, dword ptr [rdi + 24]       # eax = rseq->mm_cid
    cmp     eax, edx                        # unsigned: mm_cid < num_arenas?
    jae     .Lrseq_mm_cid_invalid
    mov     edx, eax                        # save mm_cid in edx
    mov     r10d, eax                       # zero-extend mm_cid into r10
    shl     r10, 8                          # r10 = mm_cid * 256
    add     r10, rsi                        # r10 = &headers[mm_cid]

    mov     r11, qword ptr [r10]            # r11 = header.head
    mov     rax, r11
    sub     rax, qword ptr [r10 + 8]        # rax = head - header.cached_tail
    cmp     rax, rcx                        # (head - cached_tail) < capacity?
    jb      .Lrseq_mm_cid_commit

    # Slow path: refresh cached_tail from consumer's tail (offset 128)
    mov     rax, qword ptr [r10 + 128]      # rax = header.tail
    mov     qword ptr [r10 + 8], rax        # header.cached_tail = tail (monotonic)
    sub     rax, r11                        # rax = tail - head
    neg     rax                             # rax = head - tail (wrap-safe)
    cmp     rax, rcx                        # (head - tail) < capacity?
    jae     .Lrseq_mm_cid_full

.Lrseq_mm_cid_commit:
    lea     rax, [r11 + 1]                  # next_head = head + 1
    mov     qword ptr [r10], rax            # *** SINGLE COMMITTING PLAIN STORE ***
.Lrseq_mm_cid_post_commit:
    mov     qword ptr [rdi + 8], 0          # clear rseq->rseq_cs
    mov     eax, edx                        # rax = (0 << 32) | mm_cid
    mov     rdx, r11                        # rdx = reserved seq
    ret

.Lrseq_mm_cid_full:
    mov     qword ptr [rdi + 8], 0
    mov     eax, edx
    bts     rax, 32                         # high 32 bits = 1 (Full)
    xor     edx, edx
    ret

.Lrseq_mm_cid_invalid:
    mov     qword ptr [rdi + 8], 0
    mov     rax, -0x200000000               # high 32 bits = -2 (InvalidCpu)
    xor     edx, edx
    ret

    .byte   0x0f, 0xb9, 0x3d
    .long   0x53053053
.Lrseq_mm_cid_abort:
    mov     rax, -0x100000000               # high 32 bits = -1 (Aborted)
    xor     edx, edx
    ret
    .cfi_endproc
    .size rseq_reserve_mm_cid_asm, . - rseq_reserve_mm_cid_asm
    .popsection
    "#
);

/// Read the current thread's linear thread pointer (`%fs:0`) on x86_64 Linux.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn thread_pointer() -> *mut u8 {
    let tp: *mut u8;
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

/// Compute the current thread's glibc-registered `struct rseq` pointer.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[inline(always)]
fn current_rseq_ptr() -> *mut RseqAbi {
    // SAFETY: `__rseq_offset` is a read-only glibc symbol set during thread
    // initialization; adding it to `%fs:0` yields the thread's aligned `struct rseq`.
    let offset = unsafe { __rseq_offset };
    thread_pointer().wrapping_byte_offset(offset).cast::<RseqAbi>()
}

/// Determine the number of possible logical CPUs (`max_cpu_id + 1`).
pub fn num_possible_cpus() -> usize {
    if let Ok(text) = std::fs::read_to_string("/sys/devices/system/cpu/possible")
        && let Some(max_id) = parse_cpu_list_max(&text)
    {
        return max_id + 1;
    }
    // SAFETY: `sysconf(_SC_NPROCESSORS_CONF)` is thread-safe and side-effect-free.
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

/// Probe glibc's `rseq` registration on the current thread.
pub fn probe_rseq() -> RseqProbe {
    let possible_cpus = num_possible_cpus();
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `__rseq_offset`, `__rseq_size`, and `__rseq_flags` are static
        // constants exported by glibc >= 2.35.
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
                mm_cid_supported: false,
                possible_cpus,
            };
        }

        let ptr = current_rseq_ptr();
        // SAFETY: `rseq_size >= 32` guarantees `RseqAbi` (32 bytes) is mapped
        // and owned by the current thread's TCB; volatile reads observe live
        // kernel updates without compiler caching.
        let (cpu_id, node_id, mm_cid) = unsafe {
            let cpu = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
            let node = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).node_id));
            let cid = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).mm_cid));
            (cpu, node, cid)
        };
        let active = cpu_id >= 0 && (cpu_id as usize) < possible_cpus;
        let mm_cid_supported = active && (mm_cid as usize) < possible_cpus;

        RseqProbe {
            active,
            rseq_offset,
            rseq_size,
            rseq_flags,
            cpu_id,
            node_id,
            mm_cid,
            mm_cid_supported,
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
            mm_cid_supported: false,
            possible_cpus,
        }
    }
}

/// Fast volatile read of `rseq.cpu_id` (~0.3 ns on x86_64 Linux).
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
            let cpu = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
            (cpu >= 0).then_some(cpu as u32)
        }
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        None
    }
}

/// Fast volatile read of `rseq.mm_cid` (~0.3 ns on Linux >= 6.3).
#[inline(always)]
pub fn current_mm_cid() -> Option<u32> {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        // SAFETY: `rseq_size >= 32` covers `mm_cid` at offset 24.
        unsafe {
            if __rseq_size < MIN_RSEQ_SIZE {
                return None;
            }
            let ptr = current_rseq_ptr();
            let cpu = core::ptr::read_volatile(core::ptr::addr_of!((*ptr).cpu_id)) as i32;
            if cpu < 0 {
                return None;
            }
            Some(core::ptr::read_volatile(core::ptr::addr_of!((*ptr).mm_cid)))
        }
    }
    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        None
    }
}

/// Pin the calling OS thread to a single logical CPU (`sched_setaffinity`).
/// Exposed as a safe helper so torture tests stay 100% `#![deny(unsafe_code)]`.
pub fn set_current_thread_affinity(cpu: usize) -> bool {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `cpu_set_t` is POD, zero-initialized via `CPU_ZERO`, and
        // `sched_setaffinity(0, ...)` targets only the calling thread.
        unsafe {
            let mut set: libc::cpu_set_t = core::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            if cpu >= libc::CPU_SETSIZE as usize {
                return false;
            }
            libc::CPU_SET(cpu, &mut set);
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) == 0
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cpu;
        false
    }
}

/// Restore the calling OS thread's CPU affinity to all logical CPUs `0..num_cpus`.
pub fn reset_current_thread_affinity(num_cpus: usize) -> bool {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `cpu_set_t` is POD, initialized with valid CPU indices.
        unsafe {
            let mut set: libc::cpu_set_t = core::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            let limit = num_cpus.min(libc::CPU_SETSIZE as usize);
            for cpu in 0..limit {
                libc::CPU_SET(cpu, &mut set);
            }
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) == 0
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = num_cpus;
        false
    }
}

// =============================================================================
// Shared Per-CPU Ring Storage (Safe internal facade over UnsafeCell + rseq asm)
// =============================================================================

struct RawRingInner<T> {
    headers: Box<[ArenaHeader]>,
    storages: Box<[ArenaStorage<T>]>,
    aborts: Box<[PaddedCounter]>,
    full_retries: Box<[PaddedCounter]>,
    num_arenas: usize,
    capacity: usize,
    mask: usize,
    closed: AtomicBool,
}

// SAFETY: `RawRingInner<T>` synchronizes disjoint slot ownership between
// producers (via `rseq` / atomic `head` + `commit_seq` Release) and the sole
// `RawConsumer<T>` (via `commit_seq` Acquire + `tail` Release). `T: Copy + Send`
// guarantees values can safely cross threads with zero drop logic.
unsafe impl<T: Copy + Send + 'static> Send for RawRingInner<T> {}
unsafe impl<T: Copy + Send + 'static> Sync for RawRingInner<T> {}

/// Shared producer-side handle to the `P` per-CPU ring arenas.
pub(crate) struct RawProducer<T: Copy + Send + 'static> {
    inner: Arc<RawRingInner<T>>,
}

/// Exclusive single-consumer handle to a disjoint range of per-CPU ring arenas.
/// Exclusivity (`&mut self` on drain + disjoint `arena_range`) guarantees at
/// most one consumer ever reads committed slices and advances `header.tail` for
/// any arena.
pub(crate) struct RawConsumer<T: Copy + Send + 'static> {
    inner: Arc<RawRingInner<T>>,
    arena_range: core::ops::Range<usize>,
}

impl<T: Copy + Send + 'static> Drop for RawConsumer<T> {
    fn drop(&mut self) {
        self.inner.closed.store(true, Ordering::Release);
    }
}

pub(crate) fn new_raw_ring<T: Copy + Send + 'static>(
    num_arenas: usize,
    capacity: usize,
) -> (Arc<RawProducer<T>>, RawConsumer<T>) {
    assert!(num_arenas >= 1, "num_arenas must be >= 1");
    assert!(
        capacity >= 2 && capacity.is_power_of_two(),
        "ring capacity must be a power of two >= 2, got {capacity}"
    );
    assert!(
        u32::try_from(num_arenas).is_ok(),
        "num_arenas must fit in u32"
    );

    let headers: Box<[ArenaHeader]> = (0..num_arenas).map(|_| ArenaHeader::new()).collect();
    let storages: Box<[ArenaStorage<T>]> = (0..num_arenas)
        .map(|_| {
            let slots: Box<[UnsafeCell<MaybeUninit<T>>]> = (0..capacity)
                .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
                .collect();
            let commit_seq: Box<[AtomicU64]> = (0..capacity).map(|_| AtomicU64::new(0)).collect();
            ArenaStorage { slots, commit_seq }
        })
        .collect();
    let aborts: Box<[PaddedCounter]> = (0..num_arenas)
        .map(|_| PaddedCounter(AtomicU64::new(0)))
        .collect();
    let full_retries: Box<[PaddedCounter]> = (0..num_arenas)
        .map(|_| PaddedCounter(AtomicU64::new(0)))
        .collect();

    let inner = Arc::new(RawRingInner {
        headers,
        storages,
        aborts,
        full_retries,
        num_arenas,
        capacity,
        mask: capacity - 1,
        closed: AtomicBool::new(false),
    });

    (
        Arc::new(RawProducer {
            inner: inner.clone(),
        }),
        RawConsumer {
            inner,
            arena_range: 0..num_arenas,
        },
    )
}

#[inline(always)]
fn decode_raw_reserve(raw: RawReserve) -> ReserveOutcome {
    let status = (raw.status_and_cpu >> 32) as i32;
    let cpu = raw.status_and_cpu as u32 as usize;
    match status {
        0 => ReserveOutcome::Reserved { cpu, seq: raw.seq },
        1 => ReserveOutcome::Full { cpu },
        -1 => ReserveOutcome::Aborted,
        _ => ReserveOutcome::InvalidCpu,
    }
}

impl<T: Copy + Send + 'static> RawProducer<T> {
    #[inline(always)]
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn num_arenas(&self) -> usize {
        self.inner.num_arenas
    }

    #[inline(always)]
    pub(crate) fn capacity(&self) -> usize {
        self.inner.capacity
    }

    /// Approximate heap memory footprint in bytes across all `P` arenas.
    pub(crate) fn memory_bytes(&self) -> usize {
        let per_arena = size_of::<ArenaHeader>()
            + size_of::<ArenaStorage<T>>()
            + self.inner.capacity * (size_of::<T>() + size_of::<AtomicU64>())
            + 2 * size_of::<PaddedCounter>();
        self.inner.num_arenas * per_arena
    }

    /// Record a kernel `rseq` abort into a CPU-sharded counter (slow path only).
    #[cold]
    #[inline(never)]
    pub(crate) fn record_abort(&self) {
        let idx = current_cpu_id().unwrap_or(0) as usize % self.inner.num_arenas;
        self.inner.aborts[idx].0.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a full-ring retry (slow path only).
    #[cold]
    #[inline(never)]
    pub(crate) fn record_full_retry(&self, cpu: usize) {
        let idx = cpu % self.inner.num_arenas;
        self.inner.full_retries[idx].0.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn total_aborts(&self) -> u64 {
        self.inner
            .aborts
            .iter()
            .map(|c| c.0.load(Ordering::Relaxed))
            .sum()
    }

    pub(crate) fn total_full_retries(&self) -> u64 {
        self.inner
            .full_retries
            .iter()
            .map(|c| c.0.load(Ordering::Relaxed))
            .sum()
    }

    /// Phase 1: Reserve a single `(cpu, seq)` slot using the configured mode.
    #[inline(always)]
    pub(crate) fn reserve(&self, mode: ArenaMode) -> ReserveOutcome {
        match mode {
            ArenaMode::RseqCpu => self.reserve_rseq_cpu(),
            ArenaMode::RseqMmCid => self.reserve_rseq_mm_cid(),
            ArenaMode::AtomicCpu => self.reserve_atomic_cpu(),
        }
    }

    #[inline(always)]
    fn reserve_rseq_cpu(&self) -> ReserveOutcome {
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            let rseq_ptr = current_rseq_ptr().cast::<u8>();
            let arenas_base = self.inner.headers.as_ptr().cast_mut().cast::<u8>();
            // SAFETY:
            // - `rseq_ptr` points to the current thread's glibc-registered `struct rseq`.
            // - `arenas_base` points to `num_arenas` contiguous 256-byte `ArenaHeader`s.
            // - `rseq_reserve_cpu_asm` bounds-checks `cpu_id < num_arenas` before
            //   indexing `arenas_base + (cpu_id << 8)` and only mutates `head`
            //   and `cached_tail` (`UnsafeCell<u64>` via `AtomicU64`) inside the
            //   kernel-protected `rseq` critical section.
            let raw = unsafe {
                rseq_reserve_cpu_asm(
                    rseq_ptr,
                    arenas_base,
                    self.inner.num_arenas as u32,
                    self.inner.capacity as u64,
                )
            };
            decode_raw_reserve(raw)
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            ReserveOutcome::InvalidCpu
        }
    }

    #[inline(always)]
    fn reserve_rseq_mm_cid(&self) -> ReserveOutcome {
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            let rseq_ptr = current_rseq_ptr().cast::<u8>();
            let arenas_base = self.inner.headers.as_ptr().cast_mut().cast::<u8>();
            // SAFETY: Same invariants as `reserve_rseq_cpu`, indexing `rseq.mm_cid`
            // (offset 24) which the Linux kernel guarantees is unique per running
            // thread in the same `mm` and strictly `< nr_cpu_ids`.
            let raw = unsafe {
                rseq_reserve_mm_cid_asm(
                    rseq_ptr,
                    arenas_base,
                    self.inner.num_arenas as u32,
                    self.inner.capacity as u64,
                )
            };
            decode_raw_reserve(raw)
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            ReserveOutcome::InvalidCpu
        }
    }

    /// Control baseline: 0.3 ns `rseq.cpu_id` lookup + `LOCK CMPXCHG` CAS loop.
    #[inline(always)]
    fn reserve_atomic_cpu(&self) -> ReserveOutcome {
        let Some(cpu_u32) = current_cpu_id() else {
            return ReserveOutcome::InvalidCpu;
        };
        let cpu = cpu_u32 as usize;
        if cpu >= self.inner.num_arenas {
            return ReserveOutcome::InvalidCpu;
        }
        let header = &self.inner.headers[cpu];
        let cap = self.inner.capacity as u64;
        loop {
            let h = header.head.load(Ordering::Relaxed);
            let ct = header.cached_tail.load(Ordering::Relaxed);
            if h.wrapping_sub(ct) >= cap {
                let fresh_tail = header.tail.load(Ordering::Acquire);
                header.cached_tail.store(fresh_tail, Ordering::Relaxed);
                if h.wrapping_sub(fresh_tail) >= cap {
                    return ReserveOutcome::Full { cpu };
                }
            }
            if header
                .head
                .compare_exchange_weak(
                    h,
                    h.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                return ReserveOutcome::Reserved { cpu, seq: h };
            }
            core::hint::spin_loop();
        }
    }

    /// Phase 2: Write payload into the exclusively reserved slot `(cpu, seq)`
    /// and publish with `commit_seq[idx].store(seq + 1, Ordering::Release)`.
    ///
    /// Note: Because Phase 1 gave this caller exclusive ownership of `(cpu, seq)`
    /// until the consumer drains `seq` and advances `tail` past `seq`, no other
    /// thread (producer or consumer) can access `slots[seq & mask]` until after
    /// the Release store below.
    #[inline(always)]
    pub(crate) fn write_and_commit(&self, cpu: usize, seq: u64, value: T) {
        let storage = &self.inner.storages[cpu];
        let idx = (seq as usize) & self.inner.mask;
        // SAFETY: Caller holds exclusive Phase-1 reservation for `(cpu, seq)`,
        // guaranteed `< tail + capacity`. The consumer will not read `slots[idx]`
        // until it observes `commit_seq[idx] == seq.wrapping_add(1)` with Acquire.
        unsafe {
            (*storage.slots[idx].get()).write(value);
        }
        storage.commit_seq[idx].store(seq.wrapping_add(1), Ordering::Release);
    }
}

impl<T: Copy + Send + 'static> RawConsumer<T> {
    #[inline(always)]
    pub(crate) fn num_arenas(&self) -> usize {
        self.arena_range.len()
    }

    #[inline(always)]
    pub(crate) fn arena_range(&self) -> core::ops::Range<usize> {
        self.arena_range.clone()
    }

    /// Partition this consumer's arena range into strictly disjoint sub-ranges
    /// so multiple consumer threads can drain independent CPU arenas in parallel
    /// with zero cross-consumer synchronization.
    pub(crate) fn split(self, parts: usize) -> Vec<Self> {
        assert!(parts >= 1, "parts must be >= 1");
        let range = self.arena_range.clone();
        let total = range.len();
        let actual = parts.min(total).max(1);
        let inner = self.inner.clone();
        // Prevent `self`'s Drop from closing the ring while transferring
        // ownership to the newly created split consumers.
        core::mem::forget(self);

        let mut out = Vec::with_capacity(actual);
        let base = total / actual;
        let rem = total % actual;
        let mut cursor = range.start;
        for i in 0..actual {
            let len = base + usize::from(i < rem);
            let next = cursor + len;
            out.push(Self {
                inner: inner.clone(),
                arena_range: cursor..next,
            });
            cursor = next;
        }
        out
    }

    pub(crate) fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
    }

    /// Drain up to `max_items` contiguous committed slots from `cpu`'s arena
    /// in zero-copy slices (`&[T]`), stopping immediately if an in-flight
    /// producer was preempted between Phase 1 (reserve) and Phase 2 (commit).
    #[inline]
    pub(crate) fn drain_arena<F: FnMut(&[T])>(
        &mut self,
        cpu: usize,
        max_items: usize,
        mut on_batch: F,
    ) -> usize {
        debug_assert!(
            self.arena_range.contains(&cpu),
            "consumer does not own arena {cpu} (owned: {:?})",
            self.arena_range
        );
        if max_items == 0 {
            return 0;
        }
        let header = &self.inner.headers[cpu];
        let storage = &self.inner.storages[cpu];
        let cap = self.inner.capacity;
        let mask = self.inner.mask;

        let mut tail = header.tail.load(Ordering::Relaxed);
        let mut drained = 0usize;

        // At most two contiguous slices (before and after ring wraparound).
        while drained < max_items {
            let start_idx = (tail as usize) & mask;
            let contig_limit = (cap - start_idx).min(max_items - drained);

            let mut ready = 0usize;
            while ready < contig_limit {
                let seq = tail.wrapping_add(ready as u64);
                let expected = seq.wrapping_add(1);
                if storage.commit_seq[start_idx + ready].load(Ordering::Acquire) != expected {
                    break;
                }
                ready += 1;
            }

            if ready == 0 {
                break;
            }

            // SAFETY:
            // - For every `i` in `start_idx .. start_idx + ready`, we observed
            //   `commit_seq[i] == expected` with `Ordering::Acquire`, establishing
            //   happens-before with the producer's `write(value)` and `Release` store.
            // - No producer can reserve `seq + cap` (which aliases `i`) until we
            //   advance `header.tail` past `seq` below.
            // - `UnsafeCell<MaybeUninit<T>>` has identical layout to `T`.
            let slice: &[T] = unsafe {
                let ptr = storage.slots.as_ptr().add(start_idx).cast::<T>();
                core::slice::from_raw_parts(ptr, ready)
            };
            on_batch(slice);

            tail = tail.wrapping_add(ready as u64);
            drained += ready;

            // If we hit an uncommitted slot before the wrap boundary, stop here
            // rather than looping to check again.
            if ready < contig_limit {
                break;
            }
        }

        if drained > 0 {
            header.tail.store(tail, Ordering::Release);
        }
        drained
    }

    /// Count currently reserved-but-undrained slots (`head - tail`) across
    /// this consumer's owned arenas.
    pub(crate) fn pending_reserved(&self) -> u64 {
        let mut sum = 0u64;
        for cpu in self.arena_range.clone() {
            let header = &self.inner.headers[cpu];
            let h = header.head.load(Ordering::Acquire);
            let t = header.tail.load(Ordering::Relaxed);
            sum = sum.wrapping_add(h.wrapping_sub(t));
        }
        sum
    }
}
