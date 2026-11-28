---
type: ImplementationPlan
title: Follow the sealed tip without reopening Lance on every wake
description: A register probe, an independent validation deadline, and a measured path from timer polling to an optional Linux directory watch.
resource: /design/reader/file-watch0-syn0.gpt62a.md
status: proposed
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddc30b371ffesZEEOfrEh1ShHN', title: Reconcile the design, commission both stages and measure the implemented polling policies }
  - { resource: /design/reader/file-watch0.gpt62a.md, title: Last-wake ordering and Linux backend qualification }
  - { resource: /design/reader/file-watch-review0.gpt61t.md, title: Recovered GLM 5.4 measurements and recommendations }
  - { resource: /design/reader/handoff0.gpt62s.md, title: Consumer acceptance and archive growth experiments }
  - { resource: /capture/src/lifecycle.rs, title: Prepare, append, finish, recovery and floor publication }
  - { resource: /reader/src/lib.rs, title: Validated windows versus later gate observations }
  - { resource: /reader/src/archive.rs, title: Directory binding versus full archive receipt observation }
  - { resource: /storage/history/src/root.rs, title: Bound root and checked register reads }
  - { resource: /capture/src/qualification.rs, title: Parked post-WAL fixture and archive-only predecessor counterexample }
  - { resource: /reader/cli/src/main.rs, title: Current polling, contention and frame dispatch }
---

# Follow the sealed tip without reopening Lance on every wake

**Implementation update:** stages 1 and 2 landed at `c1f206b5` and `76d37acc`. The [timer-probe trial](probe-trial0.gpt62a.md) compares the two running CLI modes on the same sparse seals and reports the different idle cost with strict validation. Stage 3 remains a decision for a real consumer budget.

**Build the reader's cheap idle check first, use it with a timer, then try the same check behind inotify.** The reader decides what is readable; the timer or directory watch only decides when to ask. This lets us test the publication rule before introducing event ordering, and gives the watcher a fair baseline. At `e38b0009` only ordinary polling ships. This plan selects a path through the [watch proposal](file-watch0.gpt62a.md) and [GLM review](file-watch-review0.gpt61t.md); the [reader guide](../../reader/README.md) remains the contract for shipped behavior.

## Which publication matters?

For a follower caught up through ordinal 64, suppose the next segment contains ordinals 65–67:

| What the writer publishes | What a follower can read |
|---|---|
| `head = { Preparing, tip: (1,64) }`, then `{ Ready, tip: (1,64) }` | Nothing beyond 64. Even a raw WAL append while `Ready` does not extend the readable range. |
| Segment 2's `seal`, then `head = { Idle, tip: (2,67) }` | The **head rename with the advanced tip** makes 65–67 candidates. The existing reader validates and delivers them. The seal file alone does not. |
| Next append publishes `head = { Preparing, tip: (2,67) }` before the follower runs | The follower must **still** discover 65–67. Waiting to see `Idle` could strand those rows if the writer stops here. |

`head.phase` is the writer's recovery state; `head.tip = (seq,end)` is the published read boundary. Compare the **point**, never the phase, inode, number of renames, or `CLOSE_WRITE`. A rename can be observed before directory fsync returns: it is neither a producer durability receipt nor a consumer acknowledgment. The same rule works when [recovery calls `finish`](../../capture/src/lifecycle.rs) to seal a previously appended entry. Keep the existing disk format: a new `published` file would require another writer action and a crash-ordering rule for information the tip already carries.

## First change: give the waiter a cheap question

Add one advisory method to the [reader](../../reader/src/lib.rs), e.g. `Reader::needs_poll(&mut self) -> Result<bool, ReadError>`. **`false` means “no change to the two sampled registers”; it is not a new `Step::AtTip`.** `true` means call ordinary `poll()` now. A direct call to `poll()` always keeps its present semantics, including predecessor checks. This seam is public because the CLI is a different crate; no filesystem paths, handles or watcher types cross it.

- Allow the shortcut only **after this Follow reader last returned a fully validated `AtTip`**. Open, Once, `Rows`, `Progress`, `Contended`, a missing window, or an outstanding request for a full poll always require ordinary polling. Clear eligibility on entry to `poll`; restore it only on a successful `AtTip`. Respect runtime and sticky source errors as `poll` does.
- Keep the root/gate and archive-directory binding checks. Read `floor` then `head` using the [existing checked decoders](../../storage/history/src/root.rs); check point ordering and observed regressions. On parse, binding or observed history errors, fail the reader rather than translating the error into “unchanged.” No Lance open, lock acquisition, WAL copy or row decoding on the unchanged branch.
- Compare `floor.point` with **`window.view.floor`** and `head.tip` with **`window.head`**. Also require that the reader's `seen_floor` / `seen_head` do not already lie beyond this window. A gate observation can be newer than the window it validated; comparing only against `seen_head` could hide a seal the reader *knows* it has not delivered. On change, latch demand until the next `poll`; do not install the sampled points, update the ordinal, or return rows from the probe.
- A changed floor means “replan,” even with an unchanged head. Clearing `floor.deleting` at the same point changes no readable ordinal. A full poll takes a **fresh** floor → latest archive → head sample and follows the existing gate/overlap rules. Never splice cheap samples into a validated window. A seal racing an unchanged probe is found on the next timer tick or by the already-armed mark.

**Why keep full checks?** A table append can change neither register. The [existing strict-reader fixture](../../capture/src/qualification.rs) installs a contradictory predecessor receipt at an unchanged tip: the strict follower's next ordinary poll returns `InvalidArchive`. The [archive inode check](../../reader/src/archive.rs) alone cannot see this. The waiter must call ordinary `poll()` on an independent monotonic deadline even after thousands of unchanged probes. Only a successful full idle observation starts a fresh idle deadline; probe results, interrupts and irrelevant events cannot postpone it. No wall-time bound while output or storage I/O is blocked.

## Wait policy and order of work

1. **Land the probe and its counterexamples** in `reader/src/lib.rs`, `reader/src/tests.rs` and the existing capture qualification fixture. No CLI policy change in this commit. Acceptance: unchanged probes at a stopped tip make zero `Archive::observe` calls (a test counter suffices); a changed hint followed by ordinary polling emits exactly the reference suffix. Prove the three-publication example above, a floor-only advance, a newer head seen under the gate with both `reobserve_newer_head` settings, and a strict full poll after an archive-only change. Check root/gate replacement and failed-handle reuse. Keep `--once`'s frozen cut.
2. **Ship a timer-only trial.** In `reader/cli`, separate the run loop from a private waiter/monotonic clock. Keep `--wait=poll` as today's default: full polls every 250 ms at idle. Add opt-in `--wait=probe`: trial a cheap check every 50 ms and full validation at least every 2 s while serviceable and idle. With `--check-archive-predecessors`, retain the 250 ms full-check interval in both trial backends. Reject explicit follow wait modes with `--once`. Drain rows and `Progress` immediately; offer complete frames under existing pipe backpressure. This commit is useful on its own.
3. **Add `--wait=auto` only if faster wakes or fewer idle checks would matter to a consumer.** Use one Linux nonrecursive root-directory mark in `reader/cli/src/wait.rs` and a Linux-targeted direct `rustix` dependency (`fs`, `event`). Open/bind the reader, arm once, then unconditionally poll before permitting the first park. A relevant event owes the action below even if it appears stale. There is no debounce or requirement for a later write.

| Follower state / input | Action |
|---|---|
| Draining / `Rows` or `Progress` | Deliver the owned page in order; poll again. Queued hints can wait. A blocked/broken pipe does not advance a sink checkpoint. |
| Idle / timer probe tick, or `MOVED_TO head` or `floor` | Probe once per batch. If unchanged, resume the wait **with the original full-check deadline**. Otherwise ordinary poll and drain. A seal after the probe has its own queued wake or timer. |
| Idle / full deadline, or loss/removal of a binding name | Bypass the probe; poll the same reader. A source error is terminal. A timeout rescues a missed final seal even on a silent source. |
| Overflow, watch invalidation, or installation/read failure | Consume the whole current buffer; recognize overflow before filtering name or descriptor. Drop the mark, owe one unconditional poll, then use `probe` timer mode on the same reader. Emit at most one `notice:` on stderr. Although GLM observed that a drained watch remained usable, sticky fallback makes the first implementation easier to qualify. |
| Contended | Do not park on the directory: unlocking the gate need not produce an event. In the trial Follow modes use a monotonic retry timer (1 ms doubling to 250 ms, reset on successful work/full idle), no terminal busy deadline. Keep the existing finite retry budget for Once. |

Use [the original mask and one-complete-buffer rule](file-watch0.gpt62a.md#what-wakes-the-reader). Namespace changes to `identity`, `read-gate` or `events.lance`, or loss of `head`/`floor`, require full validation. Ignore `.stage`, nested files and segment-directory noise. Check deadlines between buffers; under sustained immediate readiness cap service turns and fall back to the timer rather than spin. No watch reinstallation by pathname. For retire-overtake, a later small reader change can return `Progress` instead of `Contended` **when a newer proved floor invalidates the candidate**; do not classify actual lock contention as progress. This refinement does not block the probe.

## Qualification and the decision to stop

**Before merging the watch opt-in:** in-process, drive the private loop with a fake clock/waiter and a real root. Place the final seal before arm, during drain, between unchanged probe and descriptor wait, and after parking. Require the same ordered suffix with the watchdog held back; separately suppress the hint and recover by deadline. Delay validation using preparatory events, noise and `EINTR` and verify the deadline still wins. Exercise overflow, watch loss, root/ancestor/gate replacement, a floor wake with the gate still held, and unlock with no subsequent write. Run a real Linux watcher and subprocess JSONL parser too: pause a full pipe across retirement, resume, break the pipe and restart after the last **accepted** frame. Compare `(generation, ordinal, row)` with poll-only; counts alone would miss a duplicate paired with a skip. No shipped timing hooks.

**Before changing a default:** use the same producer, consumer, history and build for **A** (full polling), **B** (timer probe), **C** (watch + probe). B vs C at equal full-check deadlines isolates the wake mechanism; also run A vs B with a matched full-check interval to isolate the cost of the probe from the benefit of validating less often. Record actual idle CPU, metadata opens, full observations and probes separately, and sparse p50/p95/p99 **final head rename → parsed frame**. Include bursty retirement, multiple tails, and increasing cold fragment/version counts. Record missed-hint recovery latency explicitly: for ordinary `auto` the trial budget is 2 s plus scheduling/I/O. GLM's ~3.3 ms traced idle poll on three rows motivates this test; it does not predict the result.

If B meets the consumer's latency and idle budget, **stop at B**. If C materially improves on B (use a further 2× sparse p95 improvement as a trial target, or substantially lower idle resource use at equal latency), consider promotion only with exact replay, bounded fallback, acceptable missed-hint delay, and no material throughput/retirement regression. If large-history observation or cold replay dominates instead, prioritize the handoff's archive-growth experiment. Grouped commits require a new receipt/retirement proof; neither they nor a durable sink are prerequisites for the probe. The [downstream acceptance witness](handoff0.gpt62s.md#what-to-build-and-what-to-measure) can reuse this parser to measure frame → committed effect separately and supply the actual consumer budget.
