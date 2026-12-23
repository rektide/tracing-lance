---
type: DesignProposal
title: Calibrated RDTSC and hardware-counter clock crate (`trace-clock-rdtsc`)
description: Source-grounded architecture for an isolated, auditable hardware-counter clock crate plugging into `trace_event::Clock`, covering `unsafe_code = "forbid"` boundaries, x86-64/AArch64/fallback hardware matrices, dual-bracketed calibration, deferred SIMD ticks-to-nanoseconds conversion in Arrow, wall-clock drift anchoring, and cross-core monotonicity.
resource: /design/clocks/rdtsc0.md
status: draft
generated: { by: 'model:anthropic/claude-opus-4-6', at: 2026-12-14 }
sources:
  - { resource: /Cargo.toml, title: Workspace layout and `[workspace.lints.rust] unsafe_code = "forbid"` policy }
  - { resource: /crates/event/src/clock.rs, title: Pluggable `Clock` trait (`NoClock`, `InstantClock`, `WallClock`) }
  - { resource: /crates/event/src/lib.rs, title: 64-byte `Copy` `EventSlot<S>`, `stamp` `(thread_idx << 48 | ordinal)`, and `direct_event_2` }
  - { resource: /crates/capture/src/lib.rs, title: `TracingLayer<C: Clock>` hot-path timestamping at callback entry }
  - { resource: /crates/arrow/src/lib.rs, title: `ArrowProcessor` batch builder and `UInt64Builder` timestamp column }
  - { resource: /experiments/tls-capture-driver/README.md, title: Measured 16-thread direct emitter benchmarks (`NoClock` vs `InstantClock` vs `WallClock`) }
  - { resource: /experiments/PERF.md, title: Per-event cost anatomy and Tracy comparison }
  - { resource: /design/tracing/otel-conventions0.gpt62s.md, title: Timestamp semantics and sequence-vs-clock ordering contract }
  - { resource: 'file:///home/rektide/a/wolfpld/tracy/public/client/TracyProfiler.hpp', title: Tracy `GetTime()`, `TRACY_HAS_RDTSC`, `TRACY_HAS_CNTVCT`, `TRACY_PATCHABLE_NOPSLEDS` }
  - { resource: 'file:///home/rektide/a/wolfpld/tracy/public/client/TracyProfiler.cpp', title: Tracy `CheckHardwareSupportsInvariantTSC`, `SetupHwTimer`, `CalibrateTimer`, `CalibrateDelay` }
  - { resource: 'file:///home/rektide/a/wolfpld/tracy/public/common/TracyProtocol.hpp', title: Tracy `WelcomeMessage::timerMul` deferred conversion handshake }
  - { resource: 'crate://quanta@0.13.0', title: Cached offline `quanta` source (`detection.rs`, `clocks/counter.rs`, `lib.rs` calibration & fixed-point scaling) }
---

# Calibrated RDTSC & Hardware-Counter Clock (`trace-clock-rdtsc`)

**Take raw hardware ticks on the emitting thread (~4–8 ns), defer fixed-point ticks→nanoseconds conversion to consumer batches (~0.5 ns/row vectorized), and isolate the ~80 lines of platform `unsafe` inside a single audited leaf crate (`crates/clock-rdtsc`).**

This design closes the largest remaining hot-path overhead in our direct emitter without weakening `#![forbid(unsafe_code)]` across `trace-lease`, `trace-event`, `trace-capture`, `trace-driver`, `trace-metrics`, or `trace-arrow`.

---

## 1. Motivation & Measured Gap

In our 16-thread direct non-`tracing` emitter benchmark on Zen 3 (Ryzen 7 5800X, 16 logical CPUs, 16T × 200K = 3.2M lossless rows; [`experiments/tls-capture-driver/README.md`](../../experiments/tls-capture-driver/README.md#L35-L41)):

| Clock Variant | Throughput (M rows/s) | Emit CPU (ns/row) | Delta vs `NoClock` |
|---|---:|---:|---:|
| Direct emitter + `NoClock` | **280.77** | **31.0** | baseline |
| Direct emitter + `InstantClock` | **162.04** | **64.3** | **+33.3 ns** (−42.3% throughput) |
| Direct emitter + `WallClock` | **166.66** | **64.7** | **+33.7 ns** (−40.6% throughput) |
| *Target: `RdtscClock` (raw ticks)* | *~225–250 (est.)* | *~36–39 (est.)* | *+5–8 ns* |
| *Target: `CalibratedRdtscClock` (inline ns)* | *~215–240 (est.)* | *~37–41 (est.)* | *+6–10 ns* |

### Why `InstantClock` Costs ~33 ns Even With Linux vDSO

In [`crates/event/src/clock.rs`](../../crates/event/src/clock.rs#L40-L45), `InstantClock::now()` executes:

```rust
self.epoch.elapsed().as_nanos() as u64
```

Even on Linux where `clock_gettime(CLOCK_MONOTONIC)` runs in userspace via the kernel vDSO (`__vdso_clock_gettime`), every single event pays for:
1. **vDSO function call + seqlock read loop**: load `vvar` `seq` (acquire fence), read hardware TSC, check `seq` retry (ensuring no concurrent kernel timekeeper update),
2. **Kernel fixed-point scaling**: `((delta * mult) >> shift) + base_nsec`, carry-splitting into `(tv_sec, tv_nsec)`,
3. **`std::time::Instant` checked subtraction**: `Instant::checked_duration_since` comparing `(sec, nsec)` tuples with borrow handling and panic-branch checks,
4. **`Duration::as_nanos()`**: `u128` multiply `secs * 1_000_000_000 + nanos` truncated to `u64`.

On Zen 3, that entire sequence costs **~33 ns** per event — **more than the entire rest of our cache-isolated `rtrb` block-leased emission pipeline (31.0 ns)**!

Even on the `tracing_subscriber::Layer` path ([`crates/capture/src/lib.rs`](../../crates/capture/src/lib.rs#L219)), where `tracing` dispatch + `Registry` dominates (~128–220 ns per [`experiments/PERF.md`](../../experiments/PERF.md#L27-L33)), shaving ~25–28 ns off every `on_new_span`, `on_enter`, `on_exit`, `on_event`, and `on_close` callback cuts emitter CPU by **~12–20%**.

By contrast, reading the CPU's invariant hardware counter directly (`rdtsc` on x86-64, `mrs cntvct_el0` on AArch64) takes **~18–25 cycles latency (~4–8 ns)** on modern cores and overlaps cleanly with `EventSlot` field writes in the out-of-order backend — matching Tracy's `Profiler::GetTime()` design.

---

## 2. Handling `[workspace.lints.rust] unsafe_code = "forbid"`

Our workspace root [`Cargo.toml`](../../Cargo.toml#L33-L34) sets:

```toml
[workspace.lints.rust]
unsafe_code = "forbid"
```

Every existing crate (`trace-lease`, `trace-event`, `trace-driver`, `trace-capture`, `trace-metrics`, `trace-arrow`) inherits this via `[lints] workspace = true`. Rust's hardware counter intrinsics (`core::arch::x86_64::_rdtsc`, `__cpuid`, `core::arch::asm!` for `cntvct_el0`) and POSIX FFI (`libc::clock_gettime`) are all `unsafe`. There are three architectural options:

### Option Comparison

| Dimension | **(a) Isolated leaf crate (`crates/clock-rdtsc`)** | **(b) Wrap cached crate (`quanta 0.13.0`)** | **(c) Linux vDSO / `CLOCK_MONOTONIC_RAW` only** |
|---|---|---|---|
| **Workspace `forbid(unsafe_code)`** | All 6 existing crates stay `forbid`. Only `trace-clock-rdtsc` uses `unsafe_code = "deny"` + a single `#[allow(unsafe_code)] mod arch` (~80 LOC). | All workspace crates keep `forbid` (Cargo lints do not apply to external crates; `unsafe` moves to `quanta` + `raw-cpuid` + `libc`). | Pure safe via `std::time::Instant` (`CLOCK_MONOTONIC`), or `unsafe` FFI for `CLOCK_MONOTONIC_RAW` / `CLOCK_BOOTTIME`. |
| **Hot-path latency** | **~4–8 ns** (`rdtsc` / `cntvct_el0`, zero branches on monomorphized path) | **~5–9 ns** (`quanta::Clock::raw()` branches on `ClockType` enum) | **~25–35 ns** (does not solve the measured gap) |
| **Deferred batch / Arrow SIMD conversion** | **First-class**: public `ClockCalibration { mul, shift, tsc_base, wall_ns_base, ... }` serializable to Arrow Schema metadata | **Blocked**: `quanta`'s `Calibration` struct is `pub(crate)` (`quanta-0.13.0/src/lib.rs:209`); cannot extract `(mul, shift)` or serialize for Arrow/Parquet/Lance! | N/A (already nanoseconds) |
| **Startup calibration time** | **0 µs** on AArch64 (`CNTFRQ_EL0`) & Intel leaf `0x15`; **5–20 ms** dual-bracketed sleep fallback | **10–200 ms CPU busy-spin** (`500+` rounds of 1 µs spin in `quanta-0.13.0/src/lib.rs:237-285`) even on AArch64! | 0 µs |
| **Fixed-point precision** | **32-bit+ shift** → `< 0.5 ppb` (~30 µs/day) | `scale_shift = src_d.next_power_of_two().trailing_zeros()` (~22 bits after 1 ms → **~0.24 ppm** / ~21 ms/day) | Kernel-maintained |
| **Wall-clock & suspend anchor** | Built-in `(tsc_base, mono_ns_base, wall_ns_base)` + `CLOCK_BOOTTIME` check | Monotonic only (`CLOCK_MONOTONIC`); explicitly does not track suspend (`quanta` docs) | `CLOCK_BOOTTIME` / `SystemTime` |
| **External dependencies** | **Zero** on x86-64/AArch64 core (`core::arch` only); optional `libc` (already cached offline at `0.2.191`) for Linux `CLOCK_MONOTONIC_RAW`/`BOOTTIME` | `quanta 0.13.0` + `raw-cpuid 11.6.0` + `portable-atomic` + `libc` (all cached offline in `~/.cargo/registry/cache/`) | None (`std`) or `libc` |
| **Special features (`rr`, VM trap guard)** | Can support Tracy's `rr` nop-sled + startup VM-trap latency probe | Not supported (requires `has_rdtscp` even though `Counter::now` uses `_rdtsc`, `quanta-0.13.0/src/detection.rs:8-12`) | Always safe under VMs/`rr` |

### Recommendation: Option (a) — Isolated Leaf Crate `crates/clock-rdtsc`

Build `crates/clock-rdtsc` (`trace-clock-rdtsc`) as a **pure leaf crate** depending only on `trace-event` (and optionally `libc` on Unix targets for `CLOCK_MONOTONIC_RAW` / `CLOCK_BOOTTIME`):

1. **Zero relaxation of workspace safety policy**: All existing crates keep `[lints] workspace = true` (`unsafe_code = "forbid"`). `crates/clock-rdtsc/Cargo.toml` explicitly declares:
   ```toml
   [lints.rust]
   unsafe_code = "deny"
   ```
   Inside `crates/clock-rdtsc/src/lib.rs`, **only** `mod arch;` carries `#[allow(unsafe_code)]`. Every calibration routine, fixed-point converter, builder, fallback wrapper, and test is 100% safe Rust.
2. **Tiny auditable TCB**: `mod arch` is ~80 lines of trivial, side-effect-free register reads (`__cpuid_count`, `_rdtsc`, `mrs cntvct_el0`, `mrs cntfrq_el0`) with explicit `// SAFETY:` comments and zero pointer dereferences or memory mutation.
3. **Transparent `ClockCalibration` for Arrow/Lance**: Unlike wrapping `quanta 0.13.0` (whose `Calibration` is `pub(crate)`), owning the calibration struct lets us serialize `(tsc_base, wall_ns_base, mul, shift, freq_hz)` into Arrow `Schema::metadata` and convert 4,096-row timestamp slices in tight auto-vectorized loops.
4. **Option (c) stays built-in as our reference & fallback**: `CLOCK_MONOTONIC_RAW` (when available) anchors calibration free of NTP slewing, and `InstantClock` serves as our automatic zero-panic fallback on unsupported or trapped hardware.

*(Note: Because `quanta 0.13.0` is already cached offline, an optional `quanta-adapter` example or bridge implementing `trace_event::Clock` for `quanta::Clock` is ~15 lines of safe code if external callers already run a `quanta` clock in their application.)*

---

## 3. Hardware & Platform Matrix

### Platform Summary

| Target / Environment | Hardware Read | Frequency Source | Typical Latency | Fallback Condition |
|---|---|---|---|---|
| **x86-64 (Invariant TSC)** | `rdtsc` (default) or `lfence; rdtsc` (strict) | CPUID `0x15` → dual-bracketed calibration | **4–8 ns** (raw) / **7–12 ns** (strict) | Missing TSC or Invariant TSC bit, or VM trap latency > threshold |
| **AArch64 (Linux / macOS / Win)** | `mrs x, cntvct_el0` (no `isb` default) | `mrs x, cntfrq_el0` (exact, 0 µs startup) | **2–6 ns** | `cntfrq_el0 == 0` → calibrate; iOS → `InstantClock` |
| **x86-64 under `rr` debugger** | `.byte 0x0f,0x1f,0x44,0x00,0x00; rdtsc` (opt-in feature `rr-patchable`) | Dual-bracketed calibration | **~6–10 ns** (patched by `rr`, no trap) | Standard x86-64 fallback rules |
| **x86-64 (Non-invariant / VM trapped)** | `InstantClock` (`CLOCK_MONOTONIC`) or `CLOCK_MONOTONIC_RAW` | Identity (`1 tick = 1 ns`) | **~25–35 ns** (or ~500+ ns avoided!) | Automatic at construction |
| **iOS / WASM / x86-32 / RISC-V / Other** | `InstantClock` (`std::time::Instant`) | Identity (`1 tick = 1 ns`) | Platform `Instant` | Compile-time fallback |

---

### 3.1 x86-64 Details

#### CPUID Invariant TSC Verification
Mirroring Tracy's `CheckHardwareSupportsInvariantTSC()` (`TracyProfiler.cpp:384-403`) — with one additional safety check Tracy omits — startup probing executes:

1. **Standard leaf `0x0000_0000`**: verify `max_basic_leaf >= 1`.
2. **Standard leaf `0x0000_0001`**: verify `EDX & (1 << 4) != 0` (architectural `TSC` bit).
3. **Extended leaf `0x8000_0000`**: verify `EAX >= 0x8000_0007` (guards against pre-2006/emulated CPUs that clamp extended CPUID instead of returning zeros — an edge case Tracy leaves to zero-initialization in `CpuId()`).
4. **Extended leaf `0x8000_0007`**: verify `EDX & (1 << 8) != 0` (**Invariant TSC**: counter increments at a constant rate across all ACPI P-, C-, and T-states, Turbo Boost, and core sleep transitions — present on Intel Nehalem+/Skylake+ and AMD Phenom+/Zen+).

Unlike Tracy's default `SetupHwTimer()` (`TracyProfiler.cpp:413-427`), which calls `InitFailure()` → `exit(1)` unless rebuilt with `TRACY_TIMER_FALLBACK`, **`trace-clock-rdtsc` never terminates the host process**: any missing CPUID bit silently falls back to `InstantClock` and records `ClockBackend::MonotonicFallback` in `ClockCalibration`.

#### Instruction Choice: `rdtsc` vs `lfence; rdtsc` vs `rdtscp`

| Instruction | Serialization Semantics | Approximate Cost (Zen 3 / Skylake+) | Trade-off for `tracing-lance` |
|---|---|---|---|
| **`rdtsc`** (`_rdtsc()`) | **None** — CPU may execute out-of-order within ROB window (~200–500 µops ≈ 10–50 ns). | **~18–25 cyc (~4–8 ns)** | **Recommended default.** Same choice as Tracy (`TracyProfiler.hpp:328`) and `quanta` (`counter.rs:7`). Reordering jitter (~20 ns) is negligible vs `EventSlot` emission (~36 ns) and `tracing` callbacks (~150 ns). |
| **`lfence; rdtsc`** | Waits for all **prior** instructions to complete locally before reading TSC (Intel SDM Vol. 2B / AMD APM). Does not block subsequent ops. Requires SSE2 (guaranteed on all `x86_64`). | **~25–35 cyc (~7–11 ns)** | **Optional `Strict` mode.** Best choice if users time tight sub-100 ns micro-spans where instruction reordering across `Enter`/`Exit` matters. |
| **`rdtscp`** (`__rdtscp`) | Waits for all **prior** instructions to retire AND writes `IA32_TSC_AUX` (OS-assigned CPU/NUMA ID) into `ECX`. Requires CPUID `0x8000_0001` EDX bit 27. | **~28–40 cyc (~8–13 ns)** | **Not needed by default.** We already encode `origin_thread` in `EventSlot::stamp` (`crates/event/src/lib.rs:69`) with zero syscalls; paying extra latency + `ECX` register pressure for `aux` buys nothing on the hot path. |

*Note on `core::arch::x86_64::_rdtsc`*: LLVM models `llvm.x86.rdtsc` as having side effects (not `readnone`/`pure`), so it will not hoist or CSE `_rdtsc()` across loops, though surrounding pure arithmetic can still be reordered around it by the compiler unless fenced with `core::sync::atomic::compiler_fence(Ordering::AcqRel)` (used during calibration, omitted on the hot path).

#### VM / Hypervisor Traps & Kernel Clocksource Sanity Check
Modern hypervisors (KVM, Hyper-V, VMware ESXi, AWS Nitro/Xen) pass `RDTSC` through directly in hardware using VMCS/VMCB TSC offsetting and scaling, maintaining native ~6–10 ns latency. However, two failure modes exist in virtualized or degraded environments:
1. **Trapped `RDTSC` (VMEXIT)**: Nested hypervisors, misconfigured VM policies, or emulated TSC setups intercept `RDTSC` into the host, blowing latency up to **500–2,000 ns** (15–60× slower than `InstantClock`!).
2. **Kernel-demoted clocksource**: On Linux, if the kernel detects unstable TSC across sockets/power states, `/sys/devices/system/clocksource/clocksource0/current_clocksource` drops from `tsc` to `hpet` or `acpi_pm` (or `kvm-clock` in KVM guests, which is fine as long as `rdtsc` is fast and monotonic).

**Startup Guard (inspired by Tracy's `CalibrateDelay` at `TracyProfiler.cpp:4237-4250`):**
During `RdtscClock::new()`, before committing to `X86Rdtsc`:
1. Run a 256-iteration back-to-back probe measuring both `min_delta_ticks` (clock resolution, like Tracy's `m_resolution`) and wall-clock time for 256 calls via `Instant::now()`.
2. If average per-call latency exceeds a configurable ceiling (default **100 ns** — well above native ~5–15 ns, well below VMEXIT ~500+ ns), automatically fall back to `InstantClock` and record `FallbackReason::HighLatencyProbe`.
3. On Linux (non-containerized or when sysfs is readable), optionally inspect `/sys/devices/system/clocksource/clocksource0/current_clocksource`: if it is `hpet` or `acpi_pm` (not `tsc`, `kvm-clock`, or `hyperv_clocksource_tsc_page`), fall back to `InstantClock` unless the caller explicitly sets `.ignore_kernel_clocksource(true)`.

#### Mozilla `rr` Patchable NOP-Sled Support (from Tracy)
Tracy's `TracyProfiler.hpp:314-329` documents an important real-world hazard when recording under Mozilla `rr`: `rr` intercepts `rdtsc` to provide deterministic replay, and tries to binary-patch `rdtsc` instructions in-place to avoid expensive `SIGSEGV` kernel traps. Patching only succeeds cleanly when preceded by a guaranteed 5-byte NOP sled (`nopl 0(%rax, %rax, 1)`):

```asm
.byte 0x0f, 0x1f, 0x44, 0x00, 0x00
rdtsc
```

Standard `_rdtsc()` does not emit this prefix. We can support an opt-in Cargo feature `rr-patchable` in `trace-clock-rdtsc` that switches `arch::rdtsc()` to an inline `asm!` emitting those exact 5 bytes before `rdtsc` (zero overhead on modern decoders — 1 µop fused/NOP-eliminated in rename).

---

### 3.2 ARM64 (`aarch64`) Details

On ARMv8-A and newer (`aarch64`), the Generic Timer provides a system-wide, always-on, constant-frequency 64-bit counter broadcast to all cores:

- **Read counter**: `mrs {out}, cntvct_el0` (virtual counter — works natively in both bare-metal and KVM/Apple Virtualization guests without trapping).
- **Read frequency**: `mrs {out}, cntfrq_el0` returns the exact counter frequency in Hz (e.g., 24 MHz on Apple Silicon → 41.67 ns/tick; 54 MHz on RPi 4/5; 100 MHz on AWS Graviton2/3; **1 GHz** mandated on ARMv8.6-A / ARMv9 / Graviton4 → 1 ns/tick).
- **Zero-sleep startup**: Whenever `cntfrq_el0 != 0` (true on virtually all conformant firmware/Linux/macOS/Windows ARM64 systems), `trace-clock-rdtsc` computes `(mul, shift)` analytically in **< 1 µs** with **zero calibration sleep** — a huge advantage over both Tracy (`CalibrateTimer` sleeps 200 ms unconditionally on Apple ARM64) and `quanta` (busy-spins 10–200 ms on AArch64). If buggy firmware reports `cntfrq_el0 == 0`, we fall through to the dual-bracketed calibration loop.
- **`isb` barrier trade-off**: Identical to Tracy (`TracyProfiler.hpp:287`, `//"isb \n" // ommitting "Instruction Synchronization Barrier"`) and `quanta` (`counter.rs:17`), the default `ArmCntvct` backend omits `isb`:
  ```rust
  let count: u64;
  // SAFETY: CNTVCT_EL0 is architecturally readable from EL0 on non-iOS AArch64.
  // Intentionally omits `pure` so LLVM cannot hoist/CSE across iterations.
  unsafe {
      core::arch::asm!("mrs {}, cntvct_el0", out(reg) count, options(nomem, nostack, preserves_flags));
  }
  ```
  Adding `isb` flushes the pipeline (~15–30 ns) and is offered only under the opt-in `Strict` ordering mode (`isb; mrs {}, cntvct_el0`).
- **iOS carve-out**: Following both Tracy (`TracyProfiler.hpp:43,280`) and `quanta` (`detection.rs:15`), `#[cfg(all(target_arch = "aarch64", not(target_os = "ios")))]` gates `cntvct_el0`; iOS falls back to `InstantClock` (backed by `mach_absolute_time()`).

---

### 3.3 Fallback Platforms & WASM

On `wasm32-*`, `x86` (32-bit), `riscv64` (future candidate via `rdtime` once frequency discovery is standardized), `ios`, or any x86-64 host failing CPUID/latency checks:
- `RdtscClock::new()` seamlessly constructs `ClockBackend::MonotonicFallback` backed by `InstantClock` (or `CLOCK_MONOTONIC_RAW` on Linux).
- `ClockCalibration` is populated with `mul = 1 << 32, shift = 32` (exact 1:1 identity scaling, `freq_hz = 1_000_000_000`) and `tsc_base = 0`, so downstream batch converters work identically with **zero platform conditionals**.

---

## 4. Calibration, Deferred Fixed-Point Math & Drift Anchoring

### 4.1 Startup Calibration Hierarchy

`trace-clock-rdtsc` resolves the counter frequency via a fast-path cascade:

1. **Tier 1 — Architectural Register (`aarch64` `CNTFRQ_EL0`)**: 1 cycle, exact Hz, 0 ms startup.
2. **Tier 2 — CPUID Crystal Ratio (`x86_64` Leaf `0x15`)**:
   - Check `max_basic_leaf >= 0x15`. Read `(eax = denom, ebx = numer, ecx = crystal_hz)`.
   - If `eax != 0 && ebx != 0 && ecx != 0`, then `freq_hz = (u128::from(ecx) * u128::from(ebx)) / u128::from(eax)` — exact, 0 ms startup!
   - *(Note: Many Intel desktop SKUs report `ecx == 0` and AMD Zen does not implement leaf `0x15`; CPUID leaf `0x16` base MHz is only nominal and may differ slightly from true invariant TSC frequency, so we treat leaf `0x16` as a sanity check only, not an exact calibration source.)*
   - *(Phase-2 Linux zero-sleep option: `perf_event_open` on a dummy software/hardware event exposes `struct perf_event_mmap_page` containing the kernel's exact `time_mult`, `time_shift`, and `time_zero` in < 100 µs with zero sleep when `kernel.perf_event_paranoid <= 2`.)*
3. **Tier 3 — Dual-Bracketed Paired Sampling (Universal Fallback)**:
   - Compare prior art:
     - **Tracy (`TracyProfiler.cpp:4219-4232`)** takes a single unbracketed `(t0, r0)` pair, sleeps 200 ms, takes `(t1, r1)`, and computes `m_timerMul = double(dt) / double(dr)`. Any OS preemption between `t0` and `r0` directly corrupts the ratio, and 200 ms is painful for CLI tools and unit tests.
     - **`quanta` (`src/lib.rs:237-285`)** busy-spins 100% CPU for 500+ rounds (10–200 ms) computing variance against `CLOCK_MONOTONIC` (which is NTP-slewed!).
   - **Our improved dual-bracketed protocol**:
     - Use **`CLOCK_MONOTONIC_RAW`** on Linux (hardware oscillator unadjusted by NTP frequency slewing!) and `Instant::now()` on other OSes.
     - To take one clean paired observation `(tsc_mid, ref_ns)`:
       ```rust
       fn sample_pair(ref_clock: &RefClock) -> (u64, u64, u64) {
           // Repeat up to 8 times; keep the sample with minimum bracket width
           // to reject context-switch or SMI interruptions between reads.
           let mut best = (0u64, 0u64, u64::MAX);
           for _ in 0..8 {
               compiler_fence(Ordering::AcqRel);
               let r_a = arch::read_counter();
               let t = ref_clock.now_ns();
               let r_b = arch::read_counter();
               compiler_fence(Ordering::AcqRel);
               let width = r_b.wrapping_sub(r_a);
               if width < best.2 {
                   best = (r_a.wrapping_add(width / 2), t, width);
               }
           }
           best
       }
       ```
     - Sample `(r0, t0, w0)` → `thread::sleep(calibration_window)` (default **10 ms**, configurable via `RdtscBuilder::calibration_window`; CLI/tests can pass 2 ms, long-running servers can pass 50 ms) → sample `(r1, t1, w1)`.
     - Error bound: on Zen 3, minimum bracket width `w` is typically ~30–45 ns (`±20 ns` midpoint uncertainty). Over a 10 ms window, `40 ns / 10_000_000 ns = 4 ppm` (~0.35 s/day), and `ClockCalibration::calibrated_error_ppm` records the measured upper bound directly from `(w0 + w1)`!
     - Because `sleep` yields the CPU instead of busy-spinning, startup calibration burns ~0% CPU.

### 4.2 Fixed-Point Conversion Math (Zero Floating-Point)

Given `freq_hz` (or measured `(dt_ns, dr_ticks)`), we precompute an unsigned fixed-point multiplier `(mul: u64, shift: u32)` such that:

$$\text{ns}(\Delta) = \left\lfloor \frac{\Delta \cdot \text{mul}}{2^{\text{shift}}} \right\rfloor = \text{((}\Delta \text{ as u128 * mul as u128) >> shift) as u64}$$

#### Choosing `shift` and Proving Zero Overflow

Unlike `quanta` (which sets `shift = src_d.next_power_of_two().trailing_zeros()`, yielding only ~22 bits of precision after 1 ms), we fix **`shift = 32`** (or dynamically choose the maximum `shift <= 32` such that `mul` fits in `u64`, which is always `shift = 32` for every counter frequency `>= 0.25 Hz`!):

$$\text{mul} = \left\lfloor \frac{\text{dt\_ns} \cdot 2^{32} + \text{dr\_ticks} / 2}{\text{dr\_ticks}} \right\rfloor \quad \text{(computed in } \texttt{u128}\text{, zero floats!)}$$

Let's verify both **overflow safety** and **precision** across all real hardware:

| Hardware Counter | `freq_hz` | `ns / tick` | `mul` (`shift = 32`) | Max `u128` product (`Δ = u64::MAX`) | Quantization Error |
|---|---:|---:|---:|---|---:|
| Apple Silicon (`CNTVCT`) | 24 MHz | 41.667 ns | `178_956_970_667` (~37.4 bits) | `< 2^102 << 2^128` (zero overflow) | **2.8 ppt** (0.24 µs/day) |
| AWS Graviton2/3 (`CNTVCT`) | 100 MHz | 10.000 ns | `42_949_672_960` (~35.3 bits) | `< 2^100 << 2^128` (zero overflow) | **exact** (0 error!) |
| ARMv8.6+ / Fallback | 1.0 GHz | 1.000 ns | `4_294_967_296` (`2^32`) | `< 2^96 << 2^128` (zero overflow) | **exact** (0 error!) |
| Intel/AMD x86-64 | 3.8 GHz | 0.263 ns | `1_130_254_552` (~30.1 bits) | `< 2^95 << 2^128` (zero overflow) | **0.44 ppb** (38 µs/day) |
| High-clock x86-64 | 6.0 GHz | 0.167 ns | `715_827_883` (~29.4 bits) | `< 2^94 << 2^128` (zero overflow) | **0.70 ppb** (60 µs/day) |

**Key safety properties:**
- Because `delta: u64` and `mul: u64` are both `< 2^64`, `u128::from(delta) * u128::from(mul)` **mathematically cannot overflow `u128` for any inputs**.
- At 5 GHz, a 64-bit TSC wraps once every **~117 years**; at 24 MHz, once every **~24,370 years**.
- For any `delta` up to ~584 years (`u64::MAX` ns), the shifted output fits cleanly in `u64`.
- On x86-64, `((u128::from(delta) * u128::from(mul)) >> 32) as u64` compiles to **two instructions**: `mul r64` (producing 128-bit `RDX:RAX`) + `shrd rax, rdx, 32`! On AArch64: `mul` + `umulh` + `extr`.

---

### 4.3 Deferred Conversion vs. Inline Conversion

Our architecture supports **both** modes, with **deferred conversion** as the primary fast path:

#### Mode A — Deferred Conversion (`RdtscClock`, Recommended Default)
1. **Hot path (`Clock::now()`)**: returns raw `u64` counter ticks (`rdtsc` / `cntvct_el0`) directly into `EventSlot::timestamp` ([`crates/event/src/lib.rs`](../../crates/event/src/lib.rs#L76)).
   - Zero `u128` multiplication, zero register clobbering (`RDX:RAX`), zero `tsc_base` load from `self` on the emitting core.
   - Matches our overarching **deferred-work philosophy** (just as `trace-capture` defers field routing and string interning behind `&'static Metadata` until `ArrowProcessor::on_batch`) and mirrors Tracy's protocol (`WelcomeMessage.timerMul` in `TracyProtocol.hpp:96`).
2. **Consumer / Arrow batch conversion**:
   - In [`crates/arrow/src/lib.rs`](../../crates/arrow/src/lib.rs#L219,L524), `ArrowProcessor` appends raw `ev.timestamp` ticks into a contiguous `Vec<u64>` (or directly into `UInt64Builder`) during `on_batch`, then on `flush()` converts the entire 4,096-element slice in one cache-warm pass:
     ```rust
     // Tight slice loop: no branches, auto-vectorizable with AVX2 (vpmuludq) / NEON
     pub fn convert_in_place_mono_ns(&self, ticks: &mut [u64]) {
         let base = self.tsc_base;
         let mul = u128::from(self.mul);
         let shift = self.shift;
         let ns_base = self.mono_ns_base;
         for t in ticks.iter_mut() {
             let delta = t.saturating_sub(base);
             *t = (((u128::from(delta) * mul) >> shift) as u64).wrapping_add(ns_base);
         }
     }
     ```
   - Converting 4,096 timestamps in L1 cache costs **~1.5–2.5 µs total (~0.4–0.6 ns/row)** on the consumer thread — 60× cheaper than `InstantClock` on the emitter!
   - **Bonus — Zero-Conversion Archival**: Flight-recorder rings or ultra-high-rate Lance MemWAL writers can optionally store raw `u64` ticks directly in Parquet/Lance and attach `ClockCalibration` to `Schema::metadata` (e.g., `trace.clock.unit = "raw_ticks"`, `trace.clock.mul`, `trace.clock.shift`, `trace.clock.tsc_base`, `trace.clock.wall_ns_base`), paying **0 ns** for conversion until query time!

#### Mode B — Inline Fixed-Point Conversion (`CalibratedRdtscClock`, Drop-in Compatible)
- Wraps `RdtscClock` and performs `cal.to_mono_ns(raw)` inside `Clock::now()`.
- Costs only ~2–3 extra cycles (~1–2 ns) over raw `rdtsc` while remaining **~25+ ns faster than `InstantClock`**.
- Works transparently with every existing processor (`ArrowProcessor`, `MetricsProcessor`, tests, third-party `Processor` impls) without changing a single line of consumer code.

---

### 4.4 Wall-Clock Anchoring, Drift, NTP Slew & Suspend/Resume

Following [`design/tracing/otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L26), we distinguish two time views derived from the same raw tick:

1. **Monotonic elapsed nanoseconds (`u64`)**: `to_mono_ns(raw)` anchored to `(tsc_base, mono_ns_base)`. Used for span durations, latency histograms, and intra-process timelines. Never jumps backward on NTP wall-clock steps.
2. **Anchored Unix wall-clock nanoseconds (`i64`)**: `to_wall_ns(raw) = wall_ns_base + elapsed_ns as i64`, mapping cleanly to Arrow `DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC"))` and OTLP `ObservedTimestamp`.
   - Captured at startup using the same dual-bracketed probe around `SystemTime::now().duration_since(UNIX_EPOCH)` so `(tsc_base, wall_ns_base)` is accurate to `< 1 µs`.

#### Handling Long-Term Oscillator Drift & NTP Slew
CPU quartz crystals have ±10–50 ppm tolerance (~0.86–4.3 s/day drift relative to NTP-disciplined `CLOCK_REALTIME`). Because `CLOCK_MONOTONIC_RAW` is unslewed while `CLOCK_REALTIME` is slewed by `chronyd`/`ntpd`, a single startup `(tsc_base, wall_ns_base)` pair will slowly drift over multi-hour daemon runs.

**Zero-hot-path solution — Driver-Side Periodic Sync Points:**
- Producer threads **never** recalibrate or touch shared mutable calibration state.
- The consumer driver (`trace-driver`) holds a `ClockSyncTracker` that periodically (e.g., every 30 s, outside any batch) samples a fresh `(tsc_sync, mono_ns, boottime_ns, wall_ns)` pair on the consumer thread.
- When updating the wall-clock anchor for subsequent Arrow batches (or computing piecewise-linear `wall_ns` interpolation between sync points `k` and `k+1`), drift stays bounded within **< 1 ms** indefinitely — with **zero** atomic loads or locks on emitter threads!

#### Suspend / Resume (`CLOCK_BOOTTIME` vs `CLOCK_MONOTONIC`)
On Linux:
- `CLOCK_MONOTONIC` and `CLOCK_MONOTONIC_RAW` **stop advancing** while the machine is suspended (ACPI S3 / S0ix).
- `CLOCK_BOOTTIME` **includes** suspend time.
- Hardware TSC behavior across suspend is platform-dependent: ACPI S3 typically restores TSC via `IA32_TSC_ADJUST` (tracking `CLOCK_MONOTONIC`), whereas S0ix or VM pause/live-migration can cause TSC to advance across sleep or jump discontinuously.

On each periodic driver sync tick, comparing `cal.delta_ns(prev_tsc, cur_tsc)` against `cur_boottime - prev_boottime` and `cur_mono - prev_mono` immediately detects any suspend/resume or VM migration jump (`|error| > 5 ms`): the consumer emits a new `ClockEpoch` metadata update for subsequent batches rather than silently corrupting wall timestamps.

---

## 5. Cross-Core Monotonicity & Span Duration Edge Cases

Even on `Invariant TSC` CPUs, two hardware realities can produce `end_tsc < start_tsc` by a small margin (typically 1–50 ns, rarely up to a few hundred ns on multi-socket NUMA systems with imperfect BIOS `IA32_TSC_ADJUST` sync):
1. **Small inter-core TSC skew** when a span or async Tokio task migrates from core A (`Open` / `Enter`) to core B (`Exit` / `Close`).
2. **Non-serializing `rdtsc` / `cntvct_el0` out-of-order execution** within the CPU's reorder buffer (~10–50 ns window).

### Design Rules

1. **Never enforce global monotonicity via a shared `AtomicU64::fetch_max` on the hot path.**
   A global atomic max would bounce one cache line across all 16 cores on every emit, destroying our cache-isolated `rtrb` throughput (costing 50–150 ns of RFO contention — worse than `InstantClock`!).
2. **Always use saturating subtraction for durations and relative offsets:**
   - Span duration: `cal.delta_ns(start_raw, end_raw)` computes `end_raw.saturating_sub(start_raw)` before scaling (matching `quanta`'s `if end <= start { return 0; }` guard in `quanta-0.13.0/src/lib.rs:425`).
   - Pre-epoch ticks (e.g., an event emitted concurrently just before `tsc_base` is finalized, like Tracy's `s_earlyTokenTime` in `TracyProfiler.cpp:1462-1495`): `raw.saturating_sub(cal.tsc_base)` clamps cleanly to `0` (or `to_wall_ns` uses signed `i128` delta `(i128::from(raw) - i128::from(tsc_base))` so pre-anchor ticks stay exact!).
3. **Pair timestamps with `EventSlot::stamp` and `origin_thread`:**
   - Every `EventSlot` already carries `stamp = (originating_thread_idx: u16 << 48) | ordinal: u48` and `related` ([`crates/event/src/lib.rs`](../../crates/event/src/lib.rs#L69-L79,L184-L197)).
   - **Same-thread events** (`stamp_thread_idx(a.stamp) == stamp_thread_idx(b.stamp)`): the 48-bit per-thread `ordinal` defines an exact, skew-free causal order regardless of timestamp ties or 10 ns `rdtsc` reordering.
   - **Cross-thread span transitions** (`stamp_thread_idx(ev.stamp) != stamp_thread_idx(ev.related)`): Arrow / OTLP span-assembly processors immediately recognize cross-thread handoff from the upper 16 bits of `stamp` and `related` (already materialized as the `origin_thread: UInt16` column in [`crates/arrow/src/lib.rs`](../../crates/arrow/src/lib.rs#L527-L531)). If `end_raw < start_raw`, duration clamps to `0` via `saturating_sub` and increments a diagnostic `skew_clamped_spans` counter so BIOS/VM TSC skew is visible to operators instead of silently hidden.
   - **Preserve admission/ordinal order**: consistent with [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L26), equal or slightly regressed hardware timestamps never reorder causal `EventSlot` sequences.

---

## 6. Architecture & Concrete Rust API Sketch

### End-to-End Dataflow

```mermaid
flowchart LR
    subgraph Startup["Startup (Once, Off Hot Path)"]
        P["Platform Probe\n(CPUID 0x8000_0007 / CNTVCT /\nLatency Guard)"]
        C["Calibrate\n(CNTFRQ / CPUID 0x15 /\nDual-Bracketed Sleep)"]
        M["ClockCalibration\n(mul, shift=32, tsc_base,\nmono_ns_base, wall_ns_base)"]
        P --> C --> M
    end

    subgraph HotPath["Emitter Threads (16+ Cores, Zero Locks)"]
        R["RdtscClock::now()\n(1x rdtsc / cntvct_el0,\n~4-8 ns)"]
        S["EventSlot (64 B)\n.timestamp = raw u64\n.stamp = tid<<48 | ord"]
        Q["Leased rtrb Block Pool"]
        R --> S --> Q
    end

    subgraph Consumer["Consumer Driver Thread (Batch Path)"]
        B["ArrowProcessor::on_batch()\n(&[EventSlot], &[u8])"]
        V["flush(): SIMD Batch Scale\n((raw - base) * mul) >> 32\n(~0.5 ns/row)"]
        A["Arrow RecordBatch\n+ Schema::metadata\n(clock.* calibration keys)"]
        D["Periodic Sync Tick\n(drift / suspend check)"]
        Q --> B --> V --> A
        M -.-> V
        M -.-> A
        D -.-> A
    end
```

### 6.1 Non-Breaking Extension to `trace-event` (`crates/event/src/clock.rs`)

Keep the existing `trace_event::Clock` trait 100% source-compatible (no breaking changes to `NoClock`, `InstantClock`, `WallClock`, `TracingLayer`, or `direct_event_2`), and add lightweight, dependency-free metadata types directly in `trace-event`:

```rust
// crates/event/src/clock.rs (additive, #![forbid(unsafe_code)])

/// Unit carried in `EventSlot::timestamp`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockUnit {
    /// Disabled clock (`NoClock`, always 0).
    Disabled,
    /// Monotonic nanoseconds since an arbitrary epoch (`InstantClock`, `CalibratedRdtscClock`).
    MonotonicNanos,
    /// Wall-clock microseconds since Unix epoch (`WallClock`).
    WallMicros,
    /// Raw hardware counter ticks requiring `ClockCalibration` to convert to nanoseconds.
    RawTicks,
}

/// Immutable, `Copy`, fixed-point calibration parameters converting raw ticks -> ns.
///
/// Conversion formula (zero float, overflow-free in `u128` for all `u64` inputs):
///   `elapsed_ns = ((u128::from(raw.saturating_sub(tsc_base)) * u128::from(mul)) >> shift) as u64`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockCalibration {
    pub unit: ClockUnit,
    pub tsc_base: u64,
    pub mono_ns_base: u64,
    /// Unix epoch nanoseconds corresponding to `tsc_base` (i64 covers years 1677..2262).
    pub wall_ns_base: i64,
    /// Fixed-point multiplier: `round((1e9 * 2^shift) / freq_hz)`.
    pub mul: u64,
    /// Fixed-point right shift (normally `32`).
    pub shift: u32,
    /// Calibrated nominal counter frequency in Hz (0 if `Disabled`).
    pub freq_hz: u64,
    /// Minimum observed back-to-back tick delta (resolution, like Tracy's `m_resolution`).
    pub resolution_ticks: u64,
    /// Upper-bound calibration uncertainty in parts per million (0 for architectural `CNTFRQ`/`0x15`).
    pub error_ppm: u32,
}

impl ClockCalibration {
    /// Identity 1:1 nanosecond calibration (for `InstantClock` or `MonotonicFallback`).
    pub const fn identity_nanos(wall_ns_base: i64) -> Self {
        Self {
            unit: ClockUnit::MonotonicNanos,
            tsc_base: 0,
            mono_ns_base: 0,
            wall_ns_base,
            mul: 1_u64 << 32,
            shift: 32,
            freq_hz: 1_000_000_000,
            resolution_ticks: 1,
            error_ppm: 0,
        }
    }

    #[inline]
    pub const fn to_mono_ns(&self, raw: u64) -> u64 {
        let delta = raw.saturating_sub(self.tsc_base);
        let elapsed = ((delta as u128 * self.mul as u128) >> self.shift) as u64;
        self.mono_ns_base.wrapping_add(elapsed)
    }

    /// Signed wall-clock conversion supporting ticks slightly earlier than `tsc_base`.
    #[inline]
    pub const fn to_wall_ns(&self, raw: u64) -> i64 {
        let delta = (raw as i128) - (self.tsc_base as i128);
        let scaled = if delta >= 0 {
            (((delta as u128) * (self.mul as u128)) >> self.shift) as i128
        } else {
            -(((((-delta) as u128) * (self.mul as u128)) >> self.shift) as i128)
        };
        self.wall_ns_base.saturating_add(scaled as i64)
    }

    /// Cross-core safe span duration in nanoseconds (clamps small negative skew to 0).
    #[inline]
    pub const fn delta_ns(&self, start_raw: u64, end_raw: u64) -> u64 {
        let delta = end_raw.saturating_sub(start_raw);
        ((delta as u128 * self.mul as u128) >> self.shift) as u64
    }

    /// Auto-vectorizable in-place batch conversion for Arrow/consumer slices.
    #[inline]
    pub fn convert_in_place_mono_ns(&self, ticks: &mut [u64]) {
        if matches!(self.unit, ClockUnit::MonotonicNanos | ClockUnit::Disabled)
            && self.tsc_base == 0
            && self.mono_ns_base == 0
            && self.mul == (1_u64 << self.shift)
        {
            return; // Zero-cost fast path for fallback / identity clocks!
        }
        let base = self.tsc_base;
        let mul = u128::from(self.mul);
        let shift = self.shift;
        let ns_base = self.mono_ns_base;
        for t in ticks.iter_mut() {
            let delta = t.saturating_sub(base);
            *t = (((u128::from(delta) * mul) >> shift) as u64).wrapping_add(ns_base);
        }
    }

    /// Convert a slice of raw ticks into Unix epoch nanosecond `i64` timestamps.
    #[inline]
    pub fn convert_slice_wall_ns(&self, raw: &[u64], out: &mut [i64]) {
        assert_eq!(raw.len(), out.len());
        for (src, dst) in raw.iter().zip(out.iter_mut()) {
            *dst = self.to_wall_ns(*src);
        }
    }

    /// Deterministic string metadata pairs for Arrow `Schema::metadata` / Parquet / Lance.
    pub fn to_metadata_pairs(&self) -> [(&'static str, String); 8] {
        [
            ("trace.clock.unit", format!("{:?}", self.unit)),
            ("trace.clock.tsc_base", self.tsc_base.to_string()),
            ("trace.clock.mono_ns_base", self.mono_ns_base.to_string()),
            ("trace.clock.wall_ns_base", self.wall_ns_base.to_string()),
            ("trace.clock.mul", self.mul.to_string()),
            ("trace.clock.shift", self.shift.to_string()),
            ("trace.clock.freq_hz", self.freq_hz.to_string()),
            ("trace.clock.error_ppm", self.error_ppm.to_string()),
        ]
    }
}
```

### 6.2 Leaf Crate `crates/clock-rdtsc` (`trace-clock-rdtsc`)

```toml
# crates/clock-rdtsc/Cargo.toml
[package]
name = "trace-clock-rdtsc"
version.workspace = true
edition.workspace = true
publish.workspace = true

[features]
default = []
# Emit Tracy/rr-compatible 5-byte NOP sled before `rdtsc` on x86-64.
rr-patchable = []

[dependencies]
trace-event.workspace = true

[target.'cfg(unix)'.dependencies]
libc = "0.2"

[lints.rust]
unsafe_code = "deny"
```

#### Public Surface Sketch (`crates/clock-rdtsc/src/lib.rs`)

```rust
#![deny(unsafe_code)]

#[allow(unsafe_code)]
mod arch;        // ~80 LOC: CPUID, _rdtsc / lfence+rdtsc / rr-sled, cntvct_el0 / cntfrq_el0, clock_gettime
mod calibrate;   // 100% safe: dual-bracketed sampling, fixed-point (mul, shift) solver, latency guard

use std::time::Duration;
use trace_event::{Clock, ClockCalibration, InstantClock};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockBackend {
    /// Unserialized `rdtsc` on x86-64 with verified Invariant TSC.
    X86Rdtsc,
    /// `lfence; rdtsc` on x86-64 (prevents prior-op reordering).
    X86RdtscSerialized,
    /// Unserialized `CNTVCT_EL0` on AArch64.
    ArmCntvct,
    /// `isb; mrs CNTVCT_EL0` on AArch64.
    ArmCntvctSerialized,
    /// Portable `InstantClock` fallback (with reason recorded in `ClockInfo`).
    MonotonicFallback(FallbackReason),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FallbackReason {
    UnsupportedArch,
    NoInvariantTsc,
    HighLatencyProbe { measured_ns: u64 },
    KernelClocksourceUnstable,
    ForcedByConfig,
}

#[derive(Clone, Copy, Debug)]
pub struct RdtscBuilder {
    calibration_window: Duration,
    serialized: bool,
    max_probe_latency_ns: u64,
    check_kernel_clocksource: bool,
    force_fallback: bool,
}

impl Default for RdtscBuilder {
    fn default() -> Self {
        Self {
            calibration_window: Duration::from_millis(10),
            serialized: false,
            max_probe_latency_ns: 100,
            check_kernel_clocksource: true,
            force_fallback: false,
        }
    }
}

/// Raw hardware-counter clock implementing `trace_event::Clock`.
///
/// Hot-path `now()` returns raw hardware ticks (~4–8 ns); pass `.calibration()`
/// to downstream processors (`ArrowProcessor`, OTLP exporter, etc.) for deferred
/// batch conversion.
#[derive(Clone, Copy, Debug)]
pub struct RdtscClock {
    backend: ClockBackend,
    fallback: InstantClock,
    calibration: ClockCalibration,
}

impl RdtscClock {
    pub fn new() -> Self {
        RdtscBuilder::default().build()
    }

    pub fn builder() -> RdtscBuilder {
        RdtscBuilder::default()
    }

    pub const fn backend(&self) -> ClockBackend {
        self.backend
    }

    pub const fn calibration(&self) -> ClockCalibration {
        self.calibration
    }

    /// Wrap into a drop-in nanosecond clock (inline fixed-point scaling, ~6–10 ns).
    pub const fn into_calibrated(self) -> CalibratedRdtscClock {
        CalibratedRdtscClock(self)
    }
}

impl Clock for RdtscClock {
    #[inline]
    fn now(&self) -> u64 {
        match self.backend {
            ClockBackend::X86Rdtsc => arch::read_raw_fast(),
            ClockBackend::X86RdtscSerialized => arch::read_raw_serialized(),
            ClockBackend::ArmCntvct => arch::read_raw_fast(),
            ClockBackend::ArmCntvctSerialized => arch::read_raw_serialized(),
            ClockBackend::MonotonicFallback(_) => self.fallback.now(),
        }
    }
}

/// Zero-branch monomorphized x86-64/AArch64 raw clock when caller already verified
/// hardware support via `FastHwClock::try_new() -> Option<FastHwClock>`.
/// Eliminates even the predictable `match self.backend` branch on ultra-hot loops.
#[derive(Clone, Copy, Debug)]
pub struct FastHwClock {
    calibration: ClockCalibration,
}

impl FastHwClock {
    pub fn try_new() -> Option<Self> {
        let clock = RdtscClock::new();
        match clock.backend() {
            ClockBackend::X86Rdtsc | ClockBackend::ArmCntvct => Some(Self {
                calibration: clock.calibration(),
            }),
            _ => None,
        }
    }

    pub const fn calibration(&self) -> ClockCalibration {
        self.calibration
    }
}

impl Clock for FastHwClock {
    #[inline]
    fn now(&self) -> u64 {
        arch::read_raw_fast()
    }
}

/// Drop-in replacement for `InstantClock` returning monotonic nanoseconds inline.
#[derive(Clone, Copy, Debug)]
pub struct CalibratedRdtscClock(RdtscClock);

impl Clock for CalibratedRdtscClock {
    #[inline]
    fn now(&self) -> u64 {
        let raw = self.0.now();
        self.0.calibration.to_mono_ns(raw)
    }
}
```

### 6.3 Integrating Deferred Conversion Into `ArrowProcessor`

In [`crates/arrow/src/lib.rs`](../../crates/arrow/src/lib.rs#L219,L493), `ArrowProcessor` remains `#![forbid(unsafe_code)]` and gains an optional calibration configuration:

```rust
pub enum TimestampMode {
    /// Pass `EventSlot::timestamp` through verbatim as `UInt64` (existing behavior).
    Verbatim,
    /// Convert raw ticks in batch on `flush()` to monotonic `UInt64` nanoseconds.
    MonotonicNanos(ClockCalibration),
    /// Convert raw ticks in batch on `flush()` to Arrow `Timestamp(Nanosecond, Some("UTC"))`.
    WallClockUtc(ClockCalibration),
    /// Store raw `u64` ticks verbatim and embed `ClockCalibration` in `Schema::metadata`.
    RawTicksWithMetadata(ClockCalibration),
}
```

In `MonotonicNanos` / `WallClockUtc` modes, `ArrowProcessor` accumulates `ev.timestamp` into a pre-sized `Vec<u64>` (`raw_timestamps: Vec<u64>`, capacity `batch_size`), runs `cal.convert_in_place_mono_ns(&mut self.raw_timestamps)` (or `convert_slice_wall_ns`) once per 4,096-row `flush()`, and hands the buffer directly to `UInt64Array::from` / `TimestampNanosecondArray::from` with zero extra allocations per event.

---

## 7. Testing & Verification Plan

### 7.1 Unit Tests (Deterministic, Platform-Independent)
- **Fixed-point solver accuracy**: Test `compute_mul_shift(dt_ns, dr_ticks)` against synthetic frequencies (`24 MHz`, `54 MHz`, `100 MHz`, `1 GHz`, `2.4 GHz`, `3.799_998 GHz`, `5.8 GHz`). Verify converted values over deltas of `1 µs`, `1 s`, `1 hour`, and `365 days` match `f128`/exact rational math within **< 1 ppb** (1 ns over 1 second, < 100 µs over 24 hours).
- **Overflow & wrap boundaries**:
  - `to_mono_ns(u64::MAX)` and `delta_ns(0, u64::MAX)` never panic or overflow `u128`.
  - Pre-epoch ticks (`raw < tsc_base`): `to_mono_ns` saturates to `mono_ns_base`; `to_wall_ns` accurately produces `wall_ns_base - elapsed` (negative offset).
  - Cross-core negative delta (`end_raw < start_raw`): `delta_ns` returns `0` cleanly (never wraps to `u64::MAX`).
- **Arrow metadata roundtrip**: Serialize `ClockCalibration::to_metadata_pairs()` into an Arrow `Schema`, parse back via `ClockCalibration::from_metadata()`, and assert bit-exact equality.
- **Forced fallback**: `RdtscBuilder::default().force_fallback(true).build()` must select `ClockBackend::MonotonicFallback(FallbackReason::ForcedByConfig)` and produce monotonic nanosecond timestamps matching `std::time::Instant`.
- **High-latency trap fallback**: Inject a synthetic slow counter in the probe helper (e.g. > 500 ns/call) and assert fallback selects `FallbackReason::HighLatencyProbe`.

### 7.2 Hardware & Multi-Core Verification Tests
- **CPUID & live accuracy test**: Construct `RdtscClock::new()`, sleep `50 ms` against `std::time::Instant::now()`, convert `delta_ns(r0, r1)`, and assert agreement within **±1%** (loose tolerance for CI scheduler jitter; tighter **±0.05%** in dedicated `--release` perf checks).
- **16-thread cross-core skew & monotonicity audit**: Spawn 16 threads performing rapid cross-thread span handoffs (`Open` on thread `i`, `Close` on thread `(i + 1) % 16` via atomic slot), recording:
  - Total handoffs,
  - Count and max magnitude of `end_raw < start_raw` inversions,
  - Zero panics and zero bogus huge durations (`> 1 s`).
- **Arrow batch conversion equivalence**: Emit 10,000 events with `RdtscClock` into `ArrowProcessor` (`MonotonicNanos` and `WallClockUtc`) and verify every row's converted timestamp matches scalar `cal.to_mono_ns(raw)` / `cal.to_wall_ns(raw)` bit-for-bit.

### 7.3 Microbenchmarks & Lint Gates
Extend the 16-thread direct emitter benchmark ([`experiments/tls-capture-driver/examples/bench.rs`](../../experiments/tls-capture-driver/examples/bench.rs#L54-L98)) to compare all six clocks head-to-head on the same machine:

1. `NoClock` (31.0 ns baseline)
2. `FastHwClock` (raw, monomorphized, zero branch)
3. `RdtscClock` (raw, enum backend)
4. `CalibratedRdtscClock` (inline fixed-point ns)
5. `InstantClock` (64.3 ns baseline)
6. `WallClock` (64.7 ns baseline)

Plus a standalone consumer benchmark measuring `ClockCalibration::convert_in_place_mono_ns` over 4,096-element batches (confirming `< 1 ns/row` amortized consumer cost).

**Mandatory workspace safety gate:**
```sh
cargo clippy --workspace --all-targets --offline -- -D warnings
```
Must pass with zero warnings while every existing crate (`trace-lease`, `trace-event`, `trace-driver`, `trace-capture`, `trace-metrics`, `trace-arrow`) retains `[lints] workspace = true` (`unsafe_code = "forbid"`), and `git grep "unsafe"` outside `crates/clock-rdtsc/src/arch.rs` returns zero matches.
