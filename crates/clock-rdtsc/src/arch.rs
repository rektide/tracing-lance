//! Isolated hardware-counter intrinsics (`#[allow(unsafe_code)]` boundary).
//!
//! This module is the ONLY place in the entire workspace that executes `unsafe`
//! code. Every `unsafe` block performs strictly side-effect-free architectural
//! CPU register reads (`cpuid`, `rdtsc`, `lfence`, `cntvct_el0`, `cntfrq_el0`,
//! `isb`) with zero pointer dereferences or memory mutation.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum ArchKind {
    X86,
    Arm,
    Unsupported,
}

#[cfg(target_arch = "x86_64")]
mod imp {
    use super::ArchKind;
    use core::arch::x86_64::{__cpuid, _mm_lfence};

    pub(crate) const KIND: ArchKind = ArchKind::X86;

    /// Check CPUID `0x0`, `0x1` (bit 4: TSC), `0x8000_0000` (max extended leaf),
    /// and `0x8000_0007` (bit 8: Invariant TSC).
    pub(crate) fn has_invariant_counter() -> bool {
        let basic_max = __cpuid(0x0000_0000).eax;
        if basic_max < 1 {
            return false;
        }
        let leaf1 = __cpuid(0x0000_0001);
        if (leaf1.edx & (1 << 4)) == 0 {
            return false;
        }
        let ext_max = __cpuid(0x8000_0000).eax;
        if ext_max < 0x8000_0007 {
            return false;
        }
        let ext7 = __cpuid(0x8000_0007);
        (ext7.edx & (1 << 8)) != 0
    }

    /// Query CPUID leaf `0x15` (TSC / Core Crystal Clock ratio) if populated.
    pub(crate) fn hardware_freq_hz() -> Option<u64> {
        let basic_max = __cpuid(0x0000_0000).eax;
        if basic_max < 0x15 {
            return None;
        }
        let leaf15 = __cpuid(0x0000_0015);
        let denom = u128::from(leaf15.eax);
        let numer = u128::from(leaf15.ebx);
        let crystal_hz = u128::from(leaf15.ecx);
        if denom == 0 || numer == 0 || crystal_hz == 0 {
            return None;
        }
        let freq = (crystal_hz * numer + denom / 2) / denom;
        u64::try_from(freq).ok().filter(|&f| f > 0)
    }

    /// Unserialized hardware TSC read (`rdtsc`).
    #[inline(always)]
    pub(crate) fn read_raw_fast() -> u64 {
        #[cfg(feature = "rr-patchable")]
        {
            let lo: u32;
            let hi: u32;
            // SAFETY: Hardware TSC availability is verified via CPUID before selecting
            // an x86 backend. The 5-byte NOP (`nopl 0(%rax, %rax, 1)`) is side-effect-free
            // and allows Mozilla `rr` to binary-patch `rdtsc`. `pure` is intentionally
            // omitted so LLVM cannot hoist or CSE reads across iterations.
            unsafe {
                core::arch::asm!(
                    ".byte 0x0f, 0x1f, 0x44, 0x00, 0x00",
                    "rdtsc",
                    out("eax") lo,
                    out("edx") hi,
                    options(nomem, nostack, preserves_flags),
                );
            }
            (u64::from(hi) << 32) | u64::from(lo)
        }
        #[cfg(not(feature = "rr-patchable"))]
        {
            // SAFETY: Hardware TSC availability is verified via CPUID before selecting
            // an x86 backend; `_rdtsc` only reads the architectural timestamp counter.
            unsafe { core::arch::x86_64::_rdtsc() }
        }
    }

    /// Serialized hardware TSC read (`lfence; rdtsc`) preventing prior-instruction reordering.
    #[inline(always)]
    pub(crate) fn read_raw_serialized() -> u64 {
        // SAFETY: SSE2 (`lfence`) is architecturally guaranteed on all x86-64 CPUs
        // and only serializes local instruction retirement prior to reading TSC.
        unsafe {
            _mm_lfence();
        }
        read_raw_fast()
    }
}

#[cfg(all(target_arch = "aarch64", not(target_os = "ios")))]
mod imp {
    use super::ArchKind;

    pub(crate) const KIND: ArchKind = ArchKind::Arm;

    pub(crate) fn has_invariant_counter() -> bool {
        true
    }

    /// Read exact Generic Timer frequency from `CNTFRQ_EL0`.
    pub(crate) fn hardware_freq_hz() -> Option<u64> {
        let freq: u64;
        // SAFETY: `CNTFRQ_EL0` is an architectural read-only system register readable
        // from EL0 on non-iOS AArch64 targets.
        unsafe {
            core::arch::asm!(
                "mrs {}, cntfrq_el0",
                out(reg) freq,
                options(nomem, nostack, preserves_flags),
            );
        }
        (freq > 0).then_some(freq)
    }

    /// Unserialized virtual counter read (`mrs cntvct_el0`).
    #[inline(always)]
    pub(crate) fn read_raw_fast() -> u64 {
        let count: u64;
        // SAFETY: `CNTVCT_EL0` is an architectural virtual counter readable from EL0
        // on non-iOS AArch64 targets. `pure` is omitted to prevent hoisting/CSE.
        unsafe {
            core::arch::asm!(
                "mrs {}, cntvct_el0",
                out(reg) count,
                options(nomem, nostack, preserves_flags),
            );
        }
        count
    }

    /// Serialized virtual counter read (`isb; mrs cntvct_el0`).
    #[inline(always)]
    pub(crate) fn read_raw_serialized() -> u64 {
        let count: u64;
        // SAFETY: `isb` + `mrs cntvct_el0` are architectural EL0 instructions on
        // non-iOS AArch64 targets; `isb` prevents prior instructions from reordering.
        unsafe {
            core::arch::asm!(
                "isb",
                "mrs {}, cntvct_el0",
                out(reg) count,
                options(nomem, nostack, preserves_flags),
            );
        }
        count
    }
}

#[cfg(not(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", not(target_os = "ios"))
)))]
mod imp {
    use super::ArchKind;

    pub(crate) const KIND: ArchKind = ArchKind::Unsupported;

    pub(crate) fn has_invariant_counter() -> bool {
        false
    }

    pub(crate) fn hardware_freq_hz() -> Option<u64> {
        None
    }

    #[inline(always)]
    pub(crate) fn read_raw_fast() -> u64 {
        0
    }

    #[inline(always)]
    pub(crate) fn read_raw_serialized() -> u64 {
        0
    }
}

pub(crate) use imp::{
    KIND, hardware_freq_hz, has_invariant_counter, read_raw_fast, read_raw_serialized,
};
