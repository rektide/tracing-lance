---
type: TranscriptGuide
title: "Ringweave discovery: from architectural experiments to three open decisions"
description: "Jump map for the two Antigravity experiment waves, with earlier user direction, surviving alternatives, and limits of the results."
resource: /design/architecture/discovery0.gpt62s.md
status: draft
generated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-12-22 }
sources:
  - { id: guide, resource: 'opencode://ses_d606535a8ffeMB7fnzR728oj3V', title: Verified transcript ranges and reconciled visible discussion with experiment records }
  - { id: discovery, resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: Both experiment waves and the unanswered synthesis questions }
  - { id: architecture, resource: 'agy://8147df07-5f70-4ca5-bbc9-d58b349c9908', title: User commissioned open alternatives and a flexible topology RFC }
  - { id: early, resource: 'agy://760da0b7-1424-4329-91f3-1350383fe48e', title: Early transport evolution and user direction on sinks, capture, ordering and delivery }
  - { id: zonal-design, resource: 'agy://d2c1405b-72b5-42d3-977a-e113943ff65e', title: Companion zonal topology RFC author session }
  - { id: zonal-probe, resource: 'agy://6bf80e77-f8f4-4a65-bb81-bfaf7e9729dd', title: Wave 2 zonal and compio experiment worker }
  - { id: soa-probe, resource: 'agy://58364cf3-64fb-4ea5-89a5-dfce94ec77d1', title: Wave 2 per-CPU SoA experiment worker }
  - { id: shm-probe, resource: 'agy://32deffb0-43e1-454f-a732-c76e28d5273e', title: Wave 2 SHM sidecar experiment worker }
---

# Ringweave discovery: from architectural experiments to three open decisions

The user authorized experiments, explicitly required an attachable `tracing` front end, and asked for a comparison beyond speed **before** a concise RFC. The session ends with the assistant's three options and three unanswered questions. Earlier direction already favors a reusable, low-contention collector for many emitters and processors, with Lance as one sink, both delivery modes, and flexible affinity. The live decisions are how those priorities constrain the default substrate, where the process boundary belongs, and when cooperative runtime support should land.

## Jump map

Ranges below are verified **1-based, inclusive txcript message numbers**. For example:

```js
await tools.txcript.read_session({
  from: "agy",
  id: "93066a9d-27db-40c8-ba01-7b5702285c03#89-91",
})
```

Read `[user]` and `[assistant]` sections for discussion; message #91 contains a visible answer after a non-visible part. The three user turns in [discovery](agy://93066a9d-27db-40c8-ba01-7b5702285c03) are **#1, #71, #90**. The quickest decision read is **#70–71, #89–91**, followed by **early #223–226** and **architecture #1**.

| Discovery range | Landmark |
| --- | --- |
| `#1-3` | User asks for `rseq` and other experiments, how to test per-CPU arenas, and whether old `mimalloc`/jemalloc/`bumpalo` suggestions help; assume Rust 1.101 allocator support. #3 is the seven-axis [options draft](options0.gemini-4-carbon.md). |
| `#30-39` | Four parallel builds dispatched (#30–35); the public brief at #36 specifies the experimental controls and sequential benchmark plan. #37–39 are the first three test updates. |
| `#40-56` | Raw runs: `rseq` #40–42; front ends/allocators #43–48; geometry/allocators #49–54; predecessor-free/recorder/SHM #55–56. `#57-69` records the experiment READMEs and benchmark-table updates. |
| `#70-71` | Wave 1 report (33 tests reported), with per-CPU test recipe, allocator verdict and three proposed follow-ups. User responds that the architecture **“has to be able to support”** an affixed `tracing` front end; run **all three, sequentially**. |
| `#72-82` | Zonal RFC excerpt at #73; `zonal-compio-lanes` announced at #78; result and next launch at #82. |
| `#83-86` | Per-CPU SoA result and SHM launch at #86. `#87-89` has completion and Wave 2 comparison (17 tests reported). #89 names both `Subscriber` and composable `Layer`, then proposes a default and plug-ins. |
| `#90-91` | User asks which three options are promising and why, and what matters besides speed. #91 gives the comparison and closes with three questions for the user; there is no reply in this session. |

## Earlier intent and related sessions

| Source and range | What it establishes |
| --- | --- |
| [Architecture](agy://8147df07-5f70-4ca5-bbc9-d58b349c9908) `#1`, `#43-49`, `#60` | #1 calls Ringweave promising but provisional; asks to reopen design, with high rate and low contention central. Explicitly wants one topology supporting single, floating, per-core and per-NUMA-zone consumers, with scale up/down and selectable affinity. #60 summarizes the candidate README, alternatives and [zonal RFC](zonal-topology0.gemini-4-carbon.md); these were commissioned drafts. |
| [Early discovery](agy://760da0b7-1424-4329-91f3-1350383fe48e) `#1`, `#51-62`, `#148-155`, `#179-182` | Tracy comparison; many emitters/processors, low-contention cache-respecting collection first, Arrow/Lance later. User first suggests Fibonacci dual vectors then clarifies the goal is **low-copy growth**, not Fibonacci specifically; reclaim under pressure and age; try leasing `rtrb` blocks. Wants good experiment READMEs and known Arrow keys; strongly favors deferring work from capture, especially compiling callsite plans from static metadata downstream. |
| Early `#222-226`, `#265-266`, `#307-313`, `#330-331`, `#348-351` | #224 approves another probe and replacing the old implementation with a multi-crate repo; Lance is one crate, clocks pluggable, allocator exploration secondary. **#226 is the key contract turn:** `tracing` is the main purpose, other emitters welcome; out-of-order cross-thread reads acceptable; support both delivery modes, with personal preference for authoritative event sourcing and growable core buffers as a scaling control. Dedicated OS threads were an initial preference, with composable driver strategies desired. #265–266 is probe results and approval to graduate that baseline, #312 reports the six-crate workspace, and later turns commission sink/clock work and revisit project identity. |

The Antigravity project listing also contains worker sessions. The [zonal RFC worker](agy://d2c1405b-72b5-42d3-977a-e113943ff65e) ends at `#30`; the Wave 2 launch receipts at discovery `#77`, `#81`, `#85` identify the [zonal](agy://6bf80e77-f8f4-4a65-bb81-bfaf7e9729dd), [SoA](agy://58364cf3-64fb-4ea5-89a5-dfce94ec77d1), and [SHM](agy://32deffb0-43e1-454f-a732-c76e28d5273e) workers, whose final messages are `#111`, `#89`, `#84` respectively. They are useful for implementation evidence; their terminal messages add no user ruling. The [later quiet-lane probe](quiet-lane0.gpt63a.md) adds material counterevidence outside Antigravity.

## What survived the experiments

These are reported prototype results, cross-checked selectively against the readouts; benchmarks were run on one 16-logical-CPU Ryzen 5800X/Linux x86_64/glibc host with Rust **1.102.0-nightly**. Allocator APIs compiled without feature gates there; that is not a separate Rust 1.101 verification.

| Evidence | Design implication and limit |
| --- | --- |
| [Per-CPU arena](../../experiments/rseq-per-cpu-arena/README.md), discovery #70 §2 | The abort test forces preemption/migration, requires observed real kernel aborts for `cpu_id` and `mm_cid`, and checks exact event conservation; the parked test drains while 240 threads stay parked. **`atomic-cpu` is the important control:** CPU sampling plus CAS was competitive with assembly (ahead on some 8–64T runs); assembly won in the 256T parked case. Supports trying CPU-indexed ownership separately from per-architecture `rseq` commits. The “95% of the win” attribution is an inference across different paths. |
| [Front ends](../../experiments/zero-registry-frontends/README.md) and [geometry](../../experiments/memory-geometry-allocators/README.md), #70 §§1,3 | Distinguish a direct `Subscriber` for `tracing` without `Registry`, a composable `Layer` for `fmt`/third-party layers, and optional native stack/future spans and cheap tap masks. Allocator swaps did not rescue `Registry`; `mimalloc` helped allocation-heavy Arrow builders (+24–29% in the isolated trials). **Byte-slab remains useful**: 16-byte fieldless poll frames, and one-pass strings around 11 ns/event vs 22–24 ns staged. `Vec::new_in` with a slab or bump improved staging marginally; `bumpalo::collections::Vec` was slower in that probe. |
| [Predecessor-free and recorder](../../experiments/predecessor-free-and-flight-recorder/README.md), #70 §1 | Recreated the [Cut hang and shutdown race](../sinks/lance-review0.gpt63a.md) in the experiment and exercised a predecessor-free drain and striped close. Bounded `OrderedStream` offers per-cursor order/gaps at the edge, without requiring globally ordered drain. The recorder scans metrics continuously and materializes rare pre/post-trigger windows: 166× less **Arrow allocation** at 0.1% *block* triggers vs continuous Arrow, not a WAL cost measurement. |
| [Zonal/`compio`](../../experiments/zonal-compio-lanes/README.md), #82 and #89 | **Lane-0 consolidation** gave 13 vs 52 idle flushes, while elasticity matched fixed-four burst throughput. Grant-boundary sampling and `!Send` local bypass with cross-core mailbox are separable ideas. The 144/144 migration result is routing to **synthetic zones on one real L3**, not measured cross-socket locality. Tail latency improved in the saturated cooperative test; actual file I/O used `Poll` fallback (`io_uring_setup` returned `ENOSYS`). |
| [Per-CPU SoA pipeline](../../experiments/per-cpu-soa-pipeline/README.md), #86 and #89 | Known-key columns plus dynamic `extra` worked with ordinary `tracing`: 38–40 Mrow/s with `Layer` and 46–49 with `Subscriber` in the 16T HTTP trials. Native spans emit 3 rows/request versus 5 for `tracing`; the 258 Mrow/s Arrow ceiling is isolated, not end-to-end Lance. Sparse cache-thrash results compare whole stacks, not geometry alone. Active tiles are CPU-bounded in the prototype; retained `ArrayRef`s pin entire tiles. The later quiet-lane probes demonstrate stranded partials, lost request context with zero ingest drops, and history starving the writable pool. |
| [SHM sidecar](../../experiments/rseq-shm-sidecar/README.md), #89 | Offset-based metadata and coupled slot/spill reservation in a single region moved Arrow out of process. Real `SIGKILL` trials recovered the tested committed rows (103,139 in one 16T run, skipping one mid-write slot). A hole can still hold up a live arena; the reader skips uncommitted slots when the host is dead. Host-failure recovery to Arrow does not prove arbitrary corruption tolerance, supervisor/host failure recovery, or storage durability. |

Two ideas in the original options draft reach beyond the trials: pinning **by causal identity** rather than only by arrival window, and optional causal clocks for cross-thread handoffs. Dormant tap masks were exercised; patchable NOP sleds were an alternative. Keep those separate from what landed in the prototypes.

## Decisions the RFC must make

Discovery **#89** calls the axes “empirically settled” and leans toward per-CPU SoA as default. **#91** opens the comparison again around lifecycle/receipt semantics, bounded memory and backpressure, low-rate write cost, schema and front-end ergonomics, crash/dependency isolation, unsafe surface and portability, application tail latency, and avoiding a matrix of incompatible implementations. It suggests shared foundations (predecessor-free drain and close, edge ordering, both `tracing` adapters, triggered recording) and asks:

1. **Deployment:** embedded library, sidecar-first, or embedded with a viable later sidecar? The **SHM sidecar** can be a second backend rather than a competing in-process geometry. Its operational burden and crash envelope need an explicit decision.
2. **Consumer identity:** **columnar-native per-CPU SoA** as the in-process core, or **schema-agnostic safe byte-slab spine with elastic/zonal execution**? The earlier user direction already makes Arrow/Lance optional. The open question is whether SoA belongs at ingress, as an optional route, or downstream; the combined byte-slab/elastic spine is a proposal assembled from separate probes.
3. **Runtime priority:** how soon should `!Send` thread-per-core `compio` be supported relative to Tokio/OS-thread services? Topology flexibility was already an explicit goal; rollout and the required native I/O evidence remain open.

The baseline promotion in the earlier session and the newer experiment approvals did not select a new default or authorize promoting the prototypes. Carry forward both delivery contracts, but distinguish an admission to RAM, a reader drain, surviving producer death, and a durable WAL receipt. Flight recording gives a selective observability policy; a complete authoritative history needs its own retention and receipt semantics.
