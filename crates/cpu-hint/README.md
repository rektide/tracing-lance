---
type: CrateGuide
title: trace-cpu-hint
description: Choose a likely local slot and inspect which CPU hint backend is available.
resource: /crates/cpu-hint/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Explain affinity, possible CPUs and the limits of a hint }
  - { resource: /crates/cpu-hint/src/lib.rs, title: Selection and fallbacks }
  - { resource: /crates/cpu-hint/src/arch.rs, title: rseq and affinity operations }
---

# trace-cpu-hint

Pick a likely local slot without assigning one buffer to every thread.
Treat the result as a routing hint: a task can migrate immediately after
the read, and two threads can select the same slot.

```rust
use trace_cpu_hint::{current_cpu_and_node, current_cpu_id, probe};

fn main() {
    let host = probe();
    let slots = host.possible_cpus.min(8);
    println!("backend: {:?}, slots: {slots}", host.backend);
    println!("candidate slot: {}", current_cpu_id() % slots);
    println!("cpu and node hint: {:?}", current_cpu_and_node());
}
```

The two samples can disagree. Never use a CPU ID as proof of exclusive
access. [Column](../column/src/pool.rs#L2459-L2508) takes a slot lock
after sampling; [zonal routing](../topology/src/zonal.rs#L295-L349)
amortizes the sample across a grant.

## What does this machine provide?

[`probe()`](src/lib.rs#L59-L78) reports the backend for the calling thread.

| Backend | Meaning |
|---|---|
| `LinuxRseq` | On supported Linux/glibc targets the [architecture module](src/arch.rs#L11-L102) reads the registered per-thread `rseq` area. This is a load, not a restartable critical section. |
| `LinuxSchedGetCpu` | Linux reports the current logical CPU through `sched_getcpu`. |
| `PortableThreadHash` | A [stable per-thread hash](src/lib.rs#L123-L145) spreads writers across slots. It conveys no physical placement. |

CPU and node require different amounts of `rseq` data. When a node isn't
available, [`current_cpu_and_node`](src/lib.rs#L102-L112) returns zero
for it. Zero can also be a real node.

## Sizing versus placement

[`possible_cpus`](src/lib.rs#L147-L182) sizes an ID space, using Linux's
possible CPU list when available. If only CPUs 6 and 7 are allowed,
two workers may be enough but an array indexed directly by CPU ID needs
at least eight entries. For worker placement, inspect
[`allowed_cpus`](../topology/src/placement.rs#L76-L109) instead.

[`pin_current_thread`](src/arch.rs#L146-L184) changes the calling thread's
affinity on Linux and returns a result. Check it. The [migration test](src/lib.rs#L276-L316)
illustrates sampling around a pin. For cache-domain discovery and worker
placement see [trace-topology](../topology/README.md).

[All crates](../../README.md#workspace-crates) · [CPU-local tiles](../column/README.md)
