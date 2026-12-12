---
type: Roadmap
title: Tracing capture and replay epics
description: A ticket outline for the qualified native/2 build and proposed work on trace fidelity, archive operations, span queries and long histories.
resource: /ROADMAP.md
status: proposed
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: Link the independent pooled capture designs to the ordering and overload gates for adoption }
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Map completed capabilities to evidence and prioritize follow-on tickets with acceptance criteria }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Producer and end-to-end qualification decisions }
  - { resource: /design/tracing/kubeless-rearchitecture0.gpt62a.md, title: Archive wait-advice witness and adoption criteria }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Sparse replay, syscall races, framing and measured scaling limits }
  - { resource: /SCHEMA.md, title: Supported observation and field contract }
---

# Tracing-lance: epics and ticket outline

**Recommended next slice:** prove what an ordinary `#[instrument]` application records, give users a query that follows a request through its spans, and test whether the archive owner can spend less time polling at the same publication latency. These three tickets can run independently on the [shipped schema](SCHEMA.md). The labels below are planning handles; no tracker issues have been opened.

## Completed epics

| Epic | Completed tickets | Evidence / what to keep green |
|---|---|---|
| **Capture — native observations** | **capture-hooks:** events, spans, updates, transitions, links and optional markers. **capture-fields:** whole-event mapping, exact-width list layouts, tagged JSONB and omission diagnostics. **capture-fan-in:** concurrent processes, independent run IDs and consecutive post-admission sequences. | [Capture guide](capture/README.md) and [producer handoff](design/tracing/native-build-flight0.gpt62a.md#qualified-producer-handoff). Check repeated fields, same-named spans in different runs, missing opens, dispatch aliasing and late writers. |
| **Storage — publication, archive and recovery** | **storage-publish:** one serial native append per batch; terminal uncertainty. **storage-receipts:** one owner verifies typed base rows and contiguous coverage. **storage-reclaim:** live-slot protection, run exclusion and cleanup of recognized WAL stages. | [Real process cuts](experiments/native-producer-checks/wal-cut-README.md): kill before the final link → zero rows; kill after it → seven exact rows once. Only authorized retirement removes the final link. |
| **Consumption — replay, follow and acceptance** | **reader-cut:** finite per-run cut and verified archive/WAL reads. **reader-resume:** caller-owned sparse bookmarks and lossless JSONL. **reader-fairness:** live runs advance during cold replay; missed polling ticks coalesce. | [Offline restart and pipe tests](design/reader/native-tail-check0.gpt62s.md) and [overrun correction](design/reader/native-tail-overrun0.gpt62s.md). Resume `{A:41,B:7}` at A:42 cold, B:8 inside a hot batch and C:1 entirely cold; see B's last live event without another write. |

## Proposed epics and acceptance criteria

### Capture ingress — serve many emitters from a fixed pool

The [three-design comparison](design/tracing/tls-batch-comparison0.gpt63a.md) separates draining a committed prefix from reusing the underlying storage. The [experimental crate](experiments/tls-batch/README.md) drains a parked emitter's published rows. It also demonstrates that changing rings can reorder one thread's updates.

- **Decide first · `ingress-order` — Define the publication and flush contract.** Compare the existing FIFO, a fixed home ring, and a bounded spill path. Exercise two successive updates on one emitter, a cross-thread close, a rejected open and a flush racing both sides of a ring change. Check actual publication order and the contents of the acknowledged prefix.
- **Measure · `ingress-pressure` — Put the real writer behind the pool.** Use equivalent typed observations and memory budgets, paced traffic, a stalled append and recovery. Report the slowest emitter's losses, p99 callback time, CPU per durable row and last-row visibility. Ring drain throughput alone is insufficient for adoption.

### Trace fidelity — make idiomatic Rust instrumentation predictable

- **Next · `fidelity-idioms` — Qualify real application callsites.** Use `#[instrument(skip(secret), ret, err)]`, `Span::record` after `field::Empty`, `%`/`?`, an actual `dyn Error` with a cause, and an instrumented future polled more than once. Decode both WAL and archive. Assert the observed rows/fields and stable span identity, that `secret` is absent, and that transitions follow actual polls rather than pretending to identify a task. This is a compatibility fixture; add a row kind only if it reveals a genuinely missing occurrence.
- **Proposed · `fidelity-errors` — Decide whether to preserve structured error causes.** After `fidelity-idioms`, prototype opt-in bounded `Error::source()` traversal with mapper-controlled redaction. Test truncation and repeated/cyclic sources, unchanged strict-mode behavior, and a surviving sibling field. Make any codec or frame compatibility cost explicit before adoption.
- **Explore · `fidelity-structured` — Evaluate nested values on a real callsite.** Use an application that actually emits `valuable` under the upstream unstable feature. Compare bounded typed traversal with today's mapper/rendering path. Require redaction before publication, round-trip through WAL, archive and CLI, and a defined outcome for depth/size overflow. If a mapper into existing scalar slots answers the application's query, keep that simpler representation.
- **Explore · `fidelity-propagation` — Carry an explicit causal reference between producers.** Use two processes and a transported qualified span key. Prove the consumer can identify B following A even with A's open missing; keep B's local structural parent intact. Do not interpret a foreign `tracing::Id` or a PID as a remote key. Decide separately whether anyone needs W3C/OTel interoperability.

### Span queries — turn observations into answers without inventing history

- **Next · `query-request` — Ship a runnable “what happened to this request?” recipe.** Begin with one `(capture_id, span_id)` and a plain archived Lance scan. Show child spans, enclosed events, ordered updates, predecessors and final release separately. Acceptance: two same-named runs never cross-join, duplicate updates remain visible, and a missing open/close is labelled unknown. Compare results to the fixture's raw rows. Start here before designing a new query CLI.
- **Proposed · `query-execution` — Show observed execution intervals.** Build on `query-request`; pair enter/exit within `(capture_id, span_id, thread_id)` for nested, repeated and concurrent entries. Report unmatched boundaries or regressing times as indeterminate. Never sum overlapping thread intervals and label the result wall-clock request latency.

### Archive operations — keep a maintenance process useful when traffic is sparse

The [driver analysis and input catalog](design/tracing/driver-scheduling0.gpt62a.md#which-inputs-can-a-driver-use) identifies what the producer, archive owner and reader each know at a turn, when they learned it, and what it costs to refresh. Start `ops-driver-inputs` with information the archive owner already obtained; a storage read needed to make a scheduling decision should count against its work budget.

- **Proposed · `ops-driver-inputs` — Make the next-turn decision explainable.** Start with the archive owner: given two registered runs and a one-visit budget, record which lane was visited, whether a turn is still owed, what delayed the next visit, and when a fresh check is due. A quiet first run and a completely quiet sweep must be distinguishable without scanning the second run just to answer the question. Compare two policies on the same scripted arrivals and storage delays. Record both CPU and time to verified coverage; require identical recovered rows and safe retirement under either policy. This gives `ops-pacing` a concrete input contract to try before applying the idea to producer batching or reader fairness.
- **Next · `ops-pacing` — Let the owner advise `Again` or `RecheckAt`.** With a one-visit budget, put a waiting row behind a quiet run: archive it on step two without sleeping between turns. Two truly quiet runs should yield a positive wait after their sweep, even if discovery takes longer than the timer interval. Compare CPU and time to verified coverage with tuned fixed polling; keep the existing API if the tradeoff is no better. [Experiment and stop rule](design/tracing/kubeless-rearchitecture0.gpt62a.md#deciding-experiment-paced-archive-ownership).
- **Proposed · `ops-status` — Explain where a row is.** Add a read-only status command showing source/codec, per-run verified archive prefix, observed hot extent, and isolated registration/read failures. Distinguish “no receipt yet” from “no published rows.” Report a sampled frontier as a sample; producer queue-drop counters are process-local and a bookmark belongs to its consumer. Test a live run, an entirely archived run, and a damaged run with a healthy sibling.
- **Conditional · `ops-host` — Embed paced maintenance in a real host.** After `ops-pacing`, compare a direct blocking loop with a small Kubeless adapter only if a host has timer/detach code to remove. Require identical receipt and retirement traces, including exclusion through shutdown. Skip if the adapter only forwards `step()`.

### Long histories — reduce time to the first useful row

- **Measure first · `history-baseline` — Price restart on representative runs.** Strict open took **12.23 s at 1,024 one-row entries** in the [development-profile fixture](experiments/native-tail-checks/perf/README.md). Measure release-mode open, first offered row, steady replay, manifest bytes and body reads separately, including an already-caught-up bookmark. Compare realistic batches and many short-lived runs before choosing an optimization.
- **Gated design · `history-receipts` — Compare grouped commits with verified checkpoints.** Use `history-baseline` to select one prototype. Preserve typed rows, proof of contiguous coverage and the *exact finite cut inside a group*, including after a mid-batch resume and physical unlink. Corrupt a range and require refusal. Document the format/version transition; a lower startup time does not justify skipping verification or pruning receipts needed for replay.

**Sequencing:** start `fidelity-idioms`, `query-request` and `ops-pacing`; run `history-baseline` before spending a format change on scale. Reuse the existing process-kill, sparse-restart and final-live-row tests as gates for any storage change. The qualified target remains cooperating private local Linux storage under process failure. Power-loss durability, cloud stores and exactly-once external effects would each require a different proof.
