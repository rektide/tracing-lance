---
type: CrateGuide
title: trace-clock-rdtsc
description: Choose where to convert hardware counter readings into nanoseconds.
resource: /crates/clock-rdtsc/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Describe backend selection and clock handoff }
  - { resource: /crates/clock-rdtsc/src/lib.rs, title: Clock variants and probe policy }
  - { resource: /crates/clock-rdtsc/src/calibrate.rs, title: Sampling and wall anchor }
---

# trace-clock-rdtsc

Read a counter on the emitting thread and convert timestamps later. Like
[InstantClock](../event/src/clock.rs#L331-L367), these clocks implement
`trace_event::Clock`. Choose `InstantClock` first if nanoseconds at capture
time are cheap enough for your workload.

## Time an operation

```rust
use trace_clock_rdtsc::{Clock, RdtscClock};

fn main() {
    let clock = RdtscClock::new();
    let cal = clock.calibration();
    let start = clock.now();
    std::thread::yield_now();
    let end = clock.now();
    println!("{:?}: {} ns", clock.backend(), cal.duration_ns(start, end));
    println!("started near Unix ns {}", cal.ticks_to_unix_ns(start));
}
```

Construct once and copy the clock to workers. **Use the calibration from
that same instance.** An unscaled reading is not necessarily nanoseconds,
and two independently calibrated clocks need not have the same origin.

## Where to pay for conversion

| Path | What to pass |
|---|---|
| [Row capture](../capture/README.md) | `clock.into_calibrated()` for monotonic nanoseconds in every slot. With raw `clock`, Row Arrow copies ticks verbatim; keep `cal` with the recording. |
| [Column conversion](../column/src/convert.rs#L170-L206) | Pass `clock` to the subscriber and `cal` to the converter. It converts the timestamp slice in place before freezing the tile. |
| Custom processor | Use [`convert_slice_to_mono_ns` or `convert_in_place_mono_ns`](../event/src/clock.rs#L222-L285) in batches. [`to_metadata_pairs`](../event/src/clock.rs#L294-L306) supplies a description you can persist with raw ticks. |

Do not apply a raw calibration twice. `duration_ns` clamps a backwards
delta to zero; timestamps alone cannot establish a causal order across cores.

## What the probe does

The [builder](src/lib.rs#L125-L199) checks counter support, the kernel
clocksource when available and measured read latency. A rejected probe
selects `MonotonicFallback(reason)` and `InstantClock`. Inspect `backend()`
instead of inferring the result from the architecture. The [counter reads](src/arch.rs#L25-L155)
use x86-64 `rdtsc` or AArch64 `cntvct_el0`. `StrictRdtscClock` orders the
read with a preceding fence; `FastHwClock::try_new()` lets callers require
the hardware path explicitly.

[Calibration](src/calibrate.rs#L104-L176) uses an available architectural
frequency or samples against `Instant` over a 10 ms default window. Taking
the narrowest bracket reduces the effect of preemption. The Unix timestamp
is an estimate anchored at calibration, not a new wall-clock read.

From the repository root, compare reads, direct emission and deferred
conversion separately in [bench_clock](examples/bench_clock.rs#L152-L196):

```sh
cargo run --release -p trace-clock-rdtsc --example bench_clock
```

[All crates](../../README.md#workspace-crates) · [Forced fallback test](src/lib.rs#L660-L684)
