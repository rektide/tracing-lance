---
type: Handoff
title: Walcap and Kubeless evidence for a tracing-lance reader assessment
description: Source pointers, a baseline, and open questions for a human-run comparison of reader drive and downstream acceptance.
resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md
status: assessment-input
generated: { by: 'model:openai/gpt-6.2-sol#medium', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddb70e4b8ffeC3FZyJA9IYZLQW', title: Scout source witnesses and prepare the human assessment handoff }
  - { resource: 'file:///home/rektide/src/kubeless/doc/consumer/walcap.md', title: Walcap consumer account navigation }
  - { resource: 'file:///home/rektide/src/kubeless/doc/consumer/walcap4.glm53m.md', title: Historical receiving cut and proposed custody sharing }
  - { resource: /reader/README.md, title: Reader and CLI contracts }
  - { resource: /design/reader/probe-trial0.gpt62a.md, title: Timer comparison receipt }
  - { resource: /design/reader/handoff0.gpt62s.md, title: Proposed downstream witness and span timeline }
---

# Walcap and Kubeless evidence for a tracing-lance reader assessment

**Waking a reader, validating its next cut, and accepting sink effects are different boundaries.** Walcap separates borrowed driving from a native owner's publication and installation. Tracing-lance already separates the wait policy from read authority; its reader and CLI stop short of committing downstream effects. The open comparison is what, if anything, the Walcap precedent adds to a consumer built around today's loop.

## Source-inspected baseline

Tracing-lance at `c599e5307057fc39e843af93d8914009a4e4797b`: [reader guide](../../reader/README.md#library) and [read authority](../../reader/README.md#what-authorizes-a-read). The blocking reader is read-only: it emits sealed rows in global ordinal order for a bound generation, with a verified retirement floor authorizing cold data. If retirement overtakes the hot read, it replans the same ordinal. `Once` freezes the opening cut; `Follow` at tip is not EOF. A page advances the scan, not acceptance. A consumer can reopen after its last accepted `tl1` token even if the segment has moved from WAL to Lance.

In [`reader/cli/src/main.rs`](../../reader/cli/src/main.rs) (`run`, `write_frame`, lines 118–161), each owned page is written and flushed in order before the next poll. A blocked sink therefore stalls the loop, including its wait logic; a successful flush is an offer, not a durable acknowledgment. [`reader/cli/src/wait.rs`](../../reader/cli/src/wait.rs) (`contended`, `idle`, lines 69–121) keeps a 250 ms default poll, or probes every 50 ms at idle with an independent full check due after 2 s (250 ms with predecessor checks). A probe can miss a Lance-only change; a coincident or late timer wake owes the full poll. These are idle deadlines, not bounds on storage I/O or sink stalls. The [paired trial](probe-trial0.gpt62a.md#two-followers-same-final-rename) at `76d37acc` matched 40 sparse frames and saw about 245 vs. 49 ms p95 from seal publication to parsed frame. [Idle cost](probe-trial0.gpt62a.md#cost-at-a-stopped-retired-three-row-root) differed with strict checks. Neither measurement includes sink commit.

## Walcap precedent: two source witnesses

The [consumer index](file:///home/rektide/src/kubeless/doc/consumer/walcap.md) and [round 4, Part II.1](file:///home/rektide/src/kubeless/doc/consumer/walcap4.glm53m.md) describe earlier cuts; the latter's staged publication discussion was a proposal there. The witnesses below are from Walcap `f9490c8132a7d8023960242c8f8e5e4fd8c81a0d` and Kubeless jj `a01c77ef794899800c388fbd8f83583d7d5ca616`. These are separate inspection cuts, not a verified receiving pair: Walcap's `following/capture/Cargo.toml` pins `=0.34.0`; the inspected Kubeless workspace declares `0.42.0`. No cross-build or runtime rerun.

- **Drive:** Walcap [`following/capture/src/owner/driver.rs`](file:///home/rektide/src/walcap/following/capture/src/owner/driver.rs), `run_to`, `installation_end`, `poll_next` (103–199), wraps synchronous native turns in a borrowed stream with a caller-supplied deadline alarm. Detach unregisters the driver without giving up native work. Kubeless [`work/execute/src/drive.rs`](file:///home/rektide/src/kubeless/work/execute/src/drive.rs), `run`, `Run::to`, `on_detach` (23–157), supplies cooperative driving and advisory reports; it neither preempts blocking I/O nor decides what constitutes success. Walcap's native target covers an original published Q only within the same session/tenure and qualified SQLite WAL position (salts and byte boundary). Pending and publication aren't installation. That target isn't a restart token or a Lance retirement proof.
- **Acceptance:** Walcap [`following/capture/src/owner/publication/protocol.rs`](file:///home/rektide/src/walcap/following/capture/src/owner/publication/protocol.rs), `stage_install`, `retain_acceptance`, `commit_publication` (159–257), stages a conditional installation, retains the actual publication result, and commits the staged installation offer on the known-published path. In Kubeless [`work/custody/src/owner.rs`](file:///home/rektide/src/kubeless/work/custody/src/owner.rs), `stage_account`, `return_acceptance`, `commit_staged` (801–936), a reservation isn't a returned result, and a missing result cannot release successor work. Native policy still interprets the result; owner retention is not itself a process-crash durability guarantee or a transaction over timeline effects and a resume token.

## Prospective consumer: questions, not findings

The [prior handoff](handoff0.gpt62s.md#what-to-build-and-what-to-measure) sketches a sink acceptance witness and a span timeline; neither is evidenced there as implemented. Consider interleaved open/event/close rows for overlapping spans keyed by `(capture_id, span_id)`, including one with no close yet. If the sink dies before committing an effect and its token, the producer retires the segment, and the sink resumes, what must be true of the reconstructed view? What changes if the commit happened but the response was lost? Span completeness and the accepted ordinal prefix need not coincide.

- Which needs are about waking or driving, and which require someone to own pending effects, interpret an uncertain outcome, or prove durable acceptance? Does the answer change for a direct blocking consumer versus JSONL?
- What would establish equivalence to the simple loop, and what observable difference would matter? Compare ordered rows, final-seal progress without another write, refusal on a due full check even with unchanged hints, and exact accepted effects/token after a crash across retirement. Where does a stalled sink stop admission, what remains owed, and how much is retained?
- Which costs belong to seal-to-frame versus frame-to-commit? What evidence would distinguish a scheduling difference from queueing, validation, or sink work at the same full-check cadence and pressure?

## Copyable starter prompt

```text
Read /home/rektide/src/tracing-lance/design/reader/kubeless-assessment-handoff0.gpt62s.md and inspect its cited code at the recorded cuts (or identify revision drift). Assess the Walcap/Kubeless parallels against the current tracing-lance blocking reader and simple CLI loop, with a prospective overlapping-span timeline that applies effects and tracks a resume token. Separate wake/drive, validated read authority, and durable sink acceptance. Explain what is equivalent, different, SQLite/WAL-specific, or unsupported by evidence; include backpressure, the independent full check, and crash/restart across retirement. Name observations that would distinguish the cases. Stay read-only; do not assume Kubeless adoption or choose an architecture.
```
