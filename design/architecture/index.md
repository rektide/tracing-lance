---
type: Navigation
title: Multicore collection — architecture reading map
description: Explore future uses, run the Lance example, find current repair cases and trace the earlier experiments.
resource: /design/architecture/index.md
status: draft
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-22 }
updated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26, note: 'Connect the runnable examples, crate guides and Journallogue integration trial' }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: 'Connect the crate guides and runnable Row and Column examples to the working assemblies' }
  - { resource: /README.md, title: 'Getting started, crate guides and implementation walkthroughs' }
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Two waves, toolkit hardening, and the 3-step walk forward into synthesis, RingweaveSubscriber graduation, and durable WAL replay' }
  - { resource: 'agy://dc58d440-1b97-4aa8-8d2c-432d4fd24e73', title: 'Link post-graduation G8 benchmark report and closed defect register in architecture reading map' }
  - { resource: /design/architecture/bench-graduated0.gemini-4-neon.md, title: 'Post-graduation matched-byte mixed-schema benchmark results (G8) at 94936083' }
  - { resource: 'agy://ceca1498-5254-4280-a45c-24d2097fd1d9', title: 'Added toolkit-synthesis0.gemini-4-neon.md to the architecture reading map' }
  - { resource: /design/architecture/toolkit-synthesis0.gemini-4-neon.md, title: 'Flagship-plus-peer toolkit synthesis, seven-layer swappable decision stack, trade-off matrix, and graduation criteria' }
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Connect the shared exercise and graduation reviews to the repair register, new boundary probes and forward design' }
  - { resource: 'opencode://ses_d568a10d6ffeJvE8K8sbHWVKZ2', title: 'Connect next acts, the Lance tour, neighboring emitters and the two-run Journallogue table trial' }
  - { resource: /doc/consumer/journallogue.md, title: 'Intended Journallogue integration, first query and restart requirements' }
  - { resource: /design/architecture/next-acts0.gpt63a.md, title: 'Event-sourced objects, decision replay and shared stream processing' }
  - { resource: /design/sinks/lance-tour0.gpt63a.md, title: 'Current retained-WAL integration and separate stock table example' }
  - { resource: /design/architecture/after-graduation0.gpt63a.md, title: 'Readiness and limits of the maintained crates at b784ed44' }
  - { resource: /design/architecture/recording-horizons0.gpt63a.md, title: 'Request history, replayable analysis and authoritative stream proposals' }
  - { resource: /crates/lance/Cargo.toml, title: Separate maintained Lance workspace }
  - { resource: /design/architecture/defects.md, title: 'Open defects, reproduction commands and closure conditions' }
  - { resource: /design/architecture/graduation0-syn0.gpt63a.md, title: Recommended extraction order and next failure controls }
  - { resource: /design/architecture/toolkit-review0.gpt63a.md, title: Composition tests and steering following the Row and Column changes }
  - { resource: /experiments/shared-recording-exercise/README.md, title: Before and after controls for both embedded collectors }
  - { resource: /design/architecture/discovery0.gpt62s.md, title: Sol's map of the primary and earlier discussions }
  - { resource: /Cargo.toml, title: Working workspace boundary }
  - { resource: /design/architecture/options0.gemini-4-carbon.md, title: Seven original questions }
  - { resource: /experiments/README.md, title: Earlier transport and storage experiments }
---

# Multicore collection — architecture reading map

## Where to resume

1. **[What else could we build?](next-acts0.gpt63a.md)** — objects that explain their state, replaying decisions under a different rule, [Kubeless and Journallogue recordings](next-acts0.gpt63a.md#what-other-programs-can-already-tell-us), and [running many computations close to the writers](next-acts0.gpt63a.md#move-the-question-to-the-data).
2. **[Where Lance starts](../sinks/lance-tour0.gpt63a.md)** — [run the example](../sinks/lance-tour0.gpt63a.md#try-it) to see how a recording can be ahead of its queryable table, what a receipt covers and who saves the cursor.
   - **[Running Journallogue](../../doc/consumer/journallogue.md)** — a query across two capture runs, why direct append lost run identity, and how to keep native journal restart independent of table progress.
3. **[Record once, ask a better question tomorrow](recording-horizons0.gpt63a.md)** — a request across two starts, an analysis added after capture, and [an authoritative stream](recording-horizons0.gpt63a.md#the-authoritative-companion) that can answer a timed-out caller.
4. **[After graduation at `b784ed44`](after-graduation0.gpt63a.md)** — the original writer and cross-run join failures. See [subsequent fixes](defects.md#closed) for local retained WAL at `c7887e6a`.
5. **[Post-graduation matched-byte benchmarks (`G8`)](bench-graduated0.gemini-4-neon.md)** — mixed-schema Row vs. Column measurements at `~16 MiB` matched buffer caps across Layer vs. Subscriber, streaming vs. live `MemTable` (including sink `close()`), buffered vs. `fdatasync`, paced vs. unpaced `Observability`, and independent decode verification at `94936083`.
6. **[Repair register (closed)](defects.md)** — [all 32 defects closed](defects.md#closed), [B1/B2 and G1–G8 checks closed](defects.md#additional-checks), and [commands for both workspaces](defects.md#verify-permanent-suites).

## Earlier decisions and evidence

- **[Graduation order at `f1c1a301`](graduation0-syn0.gpt63a.md)** — what to extract first and [the next assignment](graduation0-syn0.gpt63a.md#next-assignment).
- [Independent Astra High assessment](graduation0.gpt63a.md) — four candidates, injected log holes, failed checkpoint recovery and overlapping zonal flushes.
- [Column graduation probes](column-gates0.gpt63a.md) — pinned credits, moved spans, typed fields, nested incidents, compatibility and fresh benchmarks.
- [Toolkit architecture synthesis](toolkit-synthesis0.gemini-4-neon.md) — earlier [seven-layer stack](toolkit-synthesis0.gemini-4-neon.md#2-the-seven-layer-swappable-decision-stack) and [graduation criteria](toolkit-synthesis0.gemini-4-neon.md#4-shared-acceptance-contract-and-graduation-criteria). The proposed subscriber and durable WAL experiment now exist.
- **[Composition review at `49fbd84b`](toolkit-review0.gpt63a.md)** — pre-hardening findings that drove Steps 1–5 (`8/8` Ex5), what failed in new schedules, and [the integration exercise that followed](toolkit-review0.gpt63a.md#what-i-would-do-next).
- [Shared recording scorecard](../../experiments/shared-recording-exercise/README.md) — the first comparison is built. See the [review of completeness claims](toolkit-review0.gpt63a.md#4-tighten-what-complete-means) before generalizing the individual passes.
- [Three options](crossroads0.gpt63a.md#how-the-three-options-fit) and [what to integrate now](crossroads0.gpt63a.md#what-to-integrate-now) — which parts could support several offerings while the experiments remain independent.
- [Decision brief](crossroads0.gpt63a.md) — [complete flight recording through `tracing`](crossroads0.gpt63a.md#complete-flight-recording-through-tracing) and [uncapped growth versus backpressure](crossroads0.gpt63a.md#capacity-and-backpressure-are-separate-policies).
- [Conversation guide](discovery0.gpt62s.md) — jump back into the Antigravity sessions by question or message range.
- [The recorder kept the error. Where was its parent?](quiet-lane0.gpt63a.md) — original visibility and capacity failures behind Ex4. The [earlier handoff](crossroads0.gpt63a.md#resume-the-experiment-session) gives the Antigravity session ID and original assignment.

## What should a caller be able to rely on?

- [Observation versus authoritative event](../tracing/tls-performance-handoff0.gpt63a.md#new-requirement-event-sourcing) — two interfaces and the earlier replay test. [Current admission](../../crates/lease/src/lib.rs#L740-L771) returns the unaccepted value from `offer`.
- [What order must survive?](../tracing/tls-batch-comparison0.gpt63a.md#first-decision-what-order-must-survive) — examples where all rows arrive and the final state is still wrong.
- [What should survive a crash?](../sinks/lance-review0.gpt63a.md#what-were-buying) — admission, confirmed log, query visibility and consumer restart.

## Which parts ran together?

The [crate guides](../../README.md#workspace-crates) cover the eleven members
of the [root workspace](../../Cargo.toml) and the separate [Lance workspace](../../crates/lance/Cargo.toml).
Run [two requests through two processors](../../README.md#two-requests-two-answers)
or [hold one Column array across batch release](../../crates/column/README.md#who-owns-the-bytes).
The tests below exercise the larger combinations:

- [Row → metrics and Arrow](../../crates/arrow/tests/end_to_end.rs#L24-L93) from the same `tracing` capture, or [CPU-local Column → Arrow](../../crates/column/tests/column_suite.rs).
- [Row or Column → incident selection](../../crates/flight-recorder/tests/flight_recorder_suite.rs), including quiet input and bounded history.
- [Row or Column → local retained Lance WAL](../../crates/lance/tests/row_and_column_qualification.rs), including real process death and a new writer epoch.
- [Elastic Row workers](../../crates/topology/tests/topology_suite.rs) and the distinct [cooperative Arrow IPC path](../../crates/topology/tests/compio_suite.rs).

The **standalone experiments** below are earlier evidence (all `9/9` manifests
aligned to workspace pins at `9ff857d9`; the
[shared scorecard](../../experiments/shared-recording-exercise/Cargo.toml)
now exercises the graduated Column, flight-recorder, and topology crates at
`2ca1845a`).

| Assembly | Exercised together | Limit of the comparison |
|---|---|---|
| [Per-CPU columnar pipeline](../../experiments/per-cpu-soa-pipeline/src/lib.rs) | `tracing` Layer, custom Subscriber or native calls → configurable tiles with typed extras → Arrow or a triggered recorder | Sealed tiles with retained buffers. The original benchmark README predates configurable columns. |
| [Durable WAL replay](../../experiments/durable-wal-replay/README.md) | Row subscriber → Arrow IPC or Lance 15 MemWAL → fresh reader after `SIGKILL`; both layouts in throughput tests | The process-kill fixture runs Row. A clean replay is distinct from detection of missing entries. |
| [Zonal lanes and compio](../../experiments/zonal-compio-lanes/README.md) | `tracing` on [existing leases](../../experiments/zonal-compio-lanes/src/topology.rs#L1-L12) with elastic lanes; separately, local cooperative drain and remote mailbox | One physical L3, synthetic zones, `Poll` fallback. No integrated compact byte-slab transport or Lance writer. |
| [Shared-memory sidecar](../../experiments/rseq-shm-sidecar/README.md) | `tracing` → per-CPU slots, spill bytes and site IDs → separate Arrow process, including host `SIGKILL` | Tests account for slot reservations under host death. No durable replay or simultaneous sidecar failure test. |

## Where did each idea come from?

- [Toolkit synthesis](toolkit-synthesis0.gemini-4-neon.md) — consolidates Waves 1–2 and the post-hardening `8/8` Exercise 5 scorecard into the flagship Row reference, three peer offerings, and the seven-layer swappable decision stack.
- [Original seven axes](options0.gemini-4-carbon.md) and [topology proposal](zonal-topology0.gemini-4-carbon.md) — hypotheses before the trials.
- [CPU arenas](../../experiments/rseq-per-cpu-arena/README.md) — separate choosing a CPU from using a restartable sequence to reserve a slot.
- [Front ends](../../experiments/zero-registry-frontends/README.md) — global dispatch, Registry, direct Subscriber, native spans, dormant taps and allocators.
- [Memory geometry](../../experiments/memory-geometry-allocators/README.md) — compact frames, column tiles, allocator and scratch-copy controls on synthetic inputs.
- [Ordering, flight recording and process death](../../experiments/predecessor-free-and-flight-recorder/README.md) — three separate probes in one crate. Read alongside the [original flush and shutdown witnesses](../sinks/lance-review0.gpt63a.md#four-findings-that-change-the-plan).
- [Earlier experiment index](../../experiments/README.md) — the leasing sequence and historical Lance work. [Performance notes](../../experiments/PERF.md) explain the Tracy comparison and cache-line lessons. The [earlier roadmap](../../ROADMAP.md) is useful for request-level acceptance criteria; its `native/2` tree is historical in this checkout.
