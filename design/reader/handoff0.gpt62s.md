---
type: Handoff
title: Live reader handoff and opportunities
description: Qualified tracing-lance reader and policy defaults, the proposed filesystem waiter, and experiments for the next round.
resource: /design/reader/handoff0.gpt62s.md
status: current-handoff
generated: { by: 'model:openai/gpt-6.2-sol', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Distinguish the completed sink experiment from the MemWAL reader roadmap }
  - { resource: 'opencode://ses_de8eae350ffelJDroAHGGr9FHe', title: Join implementation, independent reviews and follow-up design; record the user's policy choices and future options }
  - { resource: 'opencode://ses_dde3055fdffeuorF9N1JostoRX', title: Implement and verify both reader options and their defaults }
  - { resource: 'opencode://ses_ddc30b371ffesZEEOfrEh1ShHN', title: Recover the GLM 5.4 review and reconcile it with the watcher design and reader contract }
  - { resource: /reader/README.md, title: Library and CLI contract, fixtures and reproducible checks }
  - { resource: /capture/README.md, title: Capture durability, current archive layout, byte trigger and retirement contract }
  - { resource: /design/reader/live-tail0.gpt62a.md, title: Original ordinal and crate-boundary design }
  - { resource: /design/reader/review0.gpt62s.md, title: Independent storage, concurrency and scalability review }
  - { resource: /design/reader/review0.glm53m.md, title: Independent CLI, dependency and compatibility review }
  - { resource: /design/reader/file-watch0.gpt62a.md, title: Proposed Linux wake path, fallback and promotion tests }
  - { resource: 'file:///home/rektide/src/journallogue/README.md', title: Separate native journal producer and proposed tracing dump }
---

# Live reader handoff and opportunities

**Use the reader now with the existing polling backend.** The library and CLI replay and follow by ordinal from a private local capture root, without starting a writer or claiming its lock. The downstream acceptance witness proposed below was run as a [test fixture](../../experiments/timeline-acceptance/README.md). For product work, follow the [native MemWAL tail roadmap](native-memwal-tail0.gpt62a.md): read work straight from Lance's WAL and evaluate the integrated scanner across archival. The file watcher is designed, not implemented; grouped table appends are a separate follow-up.

## What shipped

| Checkpoint | What to carry forward |
| --- | --- |
| `329327ba`, `1dabc613` | Five-crate split and replay/follow. `storage/history` shares persisted row and receipt rules; `storage/memwal` owns IPC entries; `capture` owns mutation; `reader` owns ordinal selection; `reader/cli` owns waits and JSONL. Normal reader and command dependency graphs do not pull in capture or `tracing-subscriber`. No on-disk migration. |
| `f6a08922` | [Sol](review0.gpt62s.md) and [G](review0.glm53m.md) independently assessed the same implementation. Neither found a skip or duplicate in the cooperating-writer path. Sol found two observation issues and a cold replay cost; G reproduced CLI behavior and baseline-root compatibility. |
| `7d31922f`, `c28976eb`, `5ca2a308` | Follow re-observes immediately after it has already seen a newer sealed head; `--no-reobserve-newer-head` opts out. `--check-archive-predecessors` is **off** by default. It validates each distinct latest/floor endpoint's predecessor on the pinned lineage, not the full history. Normal floor, cold-read and overlap checks always apply. `Reader::open_with_options` exposes both choices. Once never extends its opening cut. |
| `5ca7dd3a` | [File watching design](file-watch0.gpt62a.md), documentation only. No watcher, new flags, kernel feature dependency, or gate policy from this proposal has landed. |

Use an already initialized root and the independently configured source generation. Both examples emit JSONL only:

```sh
cargo +stable run --locked -p tracing-lance-cli -- tail --root "$ROOT" --generation "$GEN" \
  --since 2026-11-28T08:24:13.250000Z
cargo +stable run --locked -p tracing-lance-cli -- tail --root "$ROOT" --generation "$GEN" \
  --after "tl1:$GEN:12" --once
```

`--since` finds the first matching **capture timestamp**, then follows all later ordinals even if the clock goes backward. `--after` is the exact exclusive position; keep the text token from a complete frame **after accepting its effects**. `--once` freezes the opening sealed tip; an idle follow is not EOF. For embedding, use the blocking `tracing_lance_reader::Reader` outside Tokio, not a subprocess unless the JSONL interface suits the consumer. A returned page and a flushed output line are not downstream acknowledgments. The [reader guide](../../reader/README.md) owns the full interface and reproduction commands.

The final options run passed **22 active locked workspace Nextest tests**, fmt, all-target Clippy and reader rustdoc. The real Lance fixture rejects malformed endpoint predecessor metadata in opt-in mode; a deterministic seal between head observation and gate acquisition exercises both Follow policies and the frozen Once cut. Earlier runs used a real pre-split root, exercised process death and cleanup, and traced one read-only invocation. This is local process-kill evidence, not power-loss, adversarial filesystem, or consistent same-generation rollback detection. The retirement race was forced before gate acquisition; no test paused inside the actual MemWAL copy. The 64-row page cap bounds decoded pages, not metadata work: repeated Lance offset takes and fragment counts may make long cold replay quadratic in fragment visits. There is no measured large-history result yet.

## Watch proposal: a small optional CLI adapter

**For implementation, start with the [sealed-tip follow plan](file-watch0-syn0.gpt62a.md).** It combines the [GLM 5.4 review](file-watch-review0.gpt61t.md) with the original proposal below. Build the register probe first, compare it with full polling, then evaluate whether waking that same probe by inotify earns its cost. The consumer experiment supplies the latency budget; it need not block the first reader change.

- Try the locked `rustix` Linux inotify API on the **bound root directory**, not the replaceable `head` inode. Watch before the last reader check. Relevant renames and invalidations owe another poll of the **same** reader; the validated sealed head and ordinal remain the only delivery authority. Watch loss, unsupported setup, or overflow falls back to polling without reopening the source. A watchdog covers lost hints and ancestor moves. Keep finite replay watcher-free.
- Test the last head rename with the tail already parked and **no subsequent write or watchdog rescue**. Also test the arm/park race, a full stdout pipe, a retire overtaking a planned copy, reader-gate contention, watch overflow, and replacement by another generation at the same path. A watch notice must not masquerade as source success or leak paths or payloads.
- Compare the same consumer with today's 250 ms polling and opt-in watching. Measure idle refreshes/metadata I/O and p95 seal-to-complete-frame latency separately. Astra's draft promotion targets are **4× fewer idle refreshes and 2× lower sparse-input p95** with exact replay and no material regression; they are not results. Treat the draft's Follow contention deadline as a separate behavior choice, not a prerequisite to enabling inotify.

## What to build and what to measure

| Opportunity | Small experiment and decision it unlocks |
| --- | --- |
| **1. Downstream acceptance witness (first)** | Pipe `tail` into a small local consumer that stores a view row and its `after` token in one SQLite transaction. Kill it between receiving and committing a frame; let the corresponding segment retire; restart and verify the exact effects by `(generation, ordinal)`. Pause the sink and measure seal-to-frame and frame-to-commit latency separately. Use synthetic traffic first. If the pipe suffices, keep the waiter private to the CLI; extract a waiting API only for a second real embedding consumer. |
| **2. Optional watcher and A/B (if wait is material)** | Implement the draft against the same fixture and parser. A better wake cannot speed up capture queueing, WAL sealing, archive reads, or a stalled sink; the separate latency measurements say which knob matters. Preserve polling as a control and fallback. |
| **3. Group materialization, then reconsider compaction** | Measure segment count, data files, manifest versions, sync time, and cold scans at increasing archive sizes. Publish a bounded set of consecutive seals in one Lance transaction, with one receipt naming the exact segment and ordinal ranges. The current `segment k → table version k+1` assumption is embedded in reads and deletion proofs; replace it deliberately, verify partial/whole retirement of a grouped commit and lost-reply recovery, and decide what to do about existing roots based on actual retained data. Require fewer fragments/versions and equal verified rows, not merely fewer timer wakes. |
| **Cold-replay improvement** | Benchmark first/last-range scans and far-from-genesis exact seeks. Compare carrying a validated fragment locator or paging a pinned range instead of restarting `take` walks from zero. Keep full address/receipt checks. If grouped commits already fix the observed cost, don't grow a separate locator index. |
| **Span timeline or incident export** | A small derived timeline can join the captured open/close/event rows by `(capture_id, span_id)` and show missing closes explicitly. An incident bundle can freeze a read cut, redact chosen fields and export a portable ordinal range including still-hot rows. Neither requires altering the capture table or placing redaction in a watch loop. |
| **Journallogue as a producer** | Keep a finite, thin journal-to-`tracing` dump in [Journallogue](file:///home/rektide/src/journallogue/README.md). Use fixed targets and explicit bounded fields on a synthetic feed; compare input count, admitted/dropped rows, seals and consumed rows. Ordinary `tracing` is best-effort before WAL admission, not an acknowledged journald replay transport. Do not couple a systemd checkpoint to `tail` ordinals or promise exact source delivery through the layer. |

Deferred unless evidence changes the need: a reusable or shared watch daemon, remote streaming, emitter registration, mutation/index maintenance on the authoritative table, and a remapping language. WAL flush, table cadence/byte threshold, and cleanup/retention remain independent. Do not skip a missing ordinal, advance a token on a wake, or delete an unverified WAL segment to improve a benchmark.
