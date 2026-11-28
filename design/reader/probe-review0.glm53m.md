---
type: Review
title: Independent review of the sealed-tip probe and timer trial
description: Verdict and actionable findings for c1f206b5 (advisory probe) and 76d37acc (timer wait mode) reviewed against the d9ad2aba plan.
resource: /design/reader/probe-review0.glm53m.md
status: draft
generated: { by: 'model:zai-coding-plan/glm-5.3#max', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddb861cd4ffeGzgoJhc41Bh7eb', title: Independent review of the probe and timer-trial stages }
  - { resource: /design/reader/file-watch0-syn0.gpt62a.md, title: Reviewed plan for the probe seam, independent deadline and wait-policy order of work }
  - { resource: /reader/src/lib.rs, title: needs_poll eligibility, latching and probe_idle against the validated window }
  - { resource: /reader/src/tests.rs, title: Probe latch, binding replacement, runtime and newer-head tests }
  - { resource: /reader/cli/src/wait.rs, title: Waiter construction, contention backoff and idle deadline scheduling }
  - { resource: /reader/cli/src/main.rs, title: Wait-mode CLI surface and the run loop }
  - { resource: /reader/cli/src/wait/tests.rs, title: Fake-clock deadline priority and real-source policy tests }
  - { resource: /reader/cli/tests/tail.rs, title: Probe subprocess follow, resume and closed-pipe tests }
  - { resource: /capture/src/qualification.rs, title: Parked-process probe fixtures and the strict poll counterexample }
  - { resource: /capture/src/lifecycle.rs, title: Atomic register publication and recovery cut points }
  - { resource: /storage/history/src/root.rs, title: Binding recheck, floor and head decoders, try_hot }
  - { resource: /reader/README.md, title: Shipped contract for wait modes and the probe seam }
---

# Independent review of the sealed-tip probe and timer trial

**Verdict: approve both stages.** `c1f206b5` and `76d37acc` implement plan steps 1 and 2 of
[the synthesis](file-watch0-syn0.gpt62a.md) faithfully: the probe compares the published
points, never the phase or seal file; eligibility, latching and error stickiness match the
plan's rules; the timer trial keeps `--wait=poll` byte-for-byte equivalent in observable
behavior, makes `--wait=probe` opt-in with an independent full-check deadline that repeated
unchanged probes cannot defer, and preserves the finite `--once` retry budget exactly. I
found no correctness defect. Findings below are two Low (documentation and operational
exposure) and three informational; none block landing. This review covered the two commits
only; the later measurement wave and the sibling review document were deliberately not read.

## Scope and method

Reviewed `jj diff` of `c1f206b592c1` ("Add an advisory sealed-tip probe for idle readers") and
`76d37accd7a3` ("Add opt-in timer probe following to the reader CLI") against parent
`d9ad2aba1e6a` (the plan), plus the full current sources of
[`reader/src/lib.rs`](../../reader/src/lib.rs),
[`reader/cli/src/wait.rs`](../../reader/cli/src/wait.rs),
[`reader/cli/src/main.rs`](../../reader/cli/src/main.rs),
[`storage/history/src/root.rs`](../../storage/history/src/root.rs) and the touched tests.
Focused checks run on this machine: workspace Nextest (31 active tests, 2 skipped — exactly
the README's claim), `cargo clippy -p tracing-lance-reader -p tracing-lance-cli
--all-targets` (clean), `cargo fmt --check` (clean). Analytical verification traced the probe
predicate through every `refresh`/`poll_inner`/`observe_gate` state transition and the
`Waiter::idle`/`contended` schedules under early, on-time, late and zero-cost wakes.

## Findings

### F1 — Low: `--no-reobserve-newer-head` deferral shrinks to one probe tick under `--wait=probe`

**Location:** [`reader/src/lib.rs`](../../reader/src/lib.rs) line 380 (the
`seen_head != window.head` arm), [`reader/cli/src/wait.rs`](../../reader/cli/src/wait.rs)
lines 109–114, [`reader/README.md`](../../reader/README.md) line 47.

**Evidence:** With reobservation disabled, `poll_inner` may return `AtTip` while
`observe_gate` advanced `seen_head` beyond the validated `window.head` (the `retry` hint at
`lib.rs:414` is gated on the option). The plan mandates that the probe require
`seen_floor`/`seen_head` to match the window regardless of the option, so the first probe
tick returns `true` and forces a full poll. The README bullet says the flag makes `tail`
"wait until the next idle check" without noting that in probe mode that check is ≤ 50 ms
away and always demands a full poll, versus the 250 ms sleep in poll mode. This is per
design, not a bug, but a reader of the flag's contract cannot tell that its effect is
mode-dependent and small.

**Action:** One clarifying sentence in the `--no-reobserve-newer-head` bullet of the README:
in `--wait=probe` the deferral is bounded by the probe interval (the probe re-demands the
poll the option deferred).

### F2 — Low: sticky probe failures at 20 Hz raise exposure to transient filesystem errors

**Location:** [`reader/src/lib.rs`](../../reader/src/lib.rs) lines 346–365 (`needs_poll`
latches any probe error into `failed`), [`reader/cli/src/wait.rs`](../../reader/cli/src/wait.rs)
lines 11–12 (50 ms cadence → 20 probes/s vs 4 full polls/s).

**Evidence:** Any transient `SourceIo` condition (EMFILE/ENOMEM/EACCES blip) during a probe
permanently fails the CLI with exit 1. The latch posture is identical to `poll`'s existing
semantics (`lib.rs:394–396`), so this is a five-fold increase in sampling frequency of an
existing failure mode, not a new one. Torn register reads cannot cause it: capture
publishes registers by write-temp-plus-`rename` (`capture/src/lifecycle.rs:11–21`), and the
probe's O_NOFOLLOW reads of the renamed files are atomic in effect.

**Action:** Acceptable for a trial. If field use shows spurious exits, a deliberate change
could classify *retryable* probe I/O errors as "demand a full poll" rather than terminal —
that needs its own review, since it weakens fail-hard-on-corruption.

### F3 — Info: each probe re-runs a full root/gate binding recheck

**Location:** [`reader/src/lib.rs`](../../reader/src/lib.rs) lines 371–374;
[`storage/history/src/root.rs`](../../storage/history/src/root.rs) lines 187–196 (`recheck`
performs a whole `Root::open`: `symlink_metadata` + `canonicalize` + identity open/parse +
gate open/stat).

**Evidence:** The probe avoids Lance open, the gate lock, WAL copy and row decode — the
128-probe/zero-`Archive::observe` test proves the expensive parts stay out — but each tick
still costs roughly six file opens, a realpath resolution and three JSON parses. Relative to
a full poll that is cheap; in absolute idle terms it is unmeasured, and the README says
exactly that ("These are correctness checks, not idle-cost or wake-latency measurements").

**Action:** None for the trial. Fold the `canonicalize` cost into the pending A/B idle-cost
comparison before any default change; if it matters, a lightweight descriptor-only recheck
(no identity re-parse) is a possible later refinement.

### F4 — Info: the fake clock assigns zero cost to probe I/O; deadline tests are ordering-only

**Location:** [`reader/cli/src/wait/tests.rs`](../../reader/cli/src/wait/tests.rs) lines 35–39.

**Evidence:** `Clock::sleep` advances time only by the wake function, so the file I/O inside
`needs_poll` consumes no clock time. The assertions therefore prove the right *ordering*
properties — early wakes cannot defer the full deadline, a coincident/late wake bypasses the
probe, unhinted damage surfaces at 250 ms/2 s/250 ms per mode — but nothing about real wake
latency or idle CPU. The README states this limitation, and the plan defers those
measurements to the A/B gate before any default change, so the strength matches the stage.

**Action:** None now; keep the ordering tests as the regression net when the timer is later
driven by inotify events as well.

### F5 — Info: `--check-archive-predecessors` is overloaded into wait-policy timing

**Location:** [`reader/cli/src/main.rs`](../../reader/cli/src/main.rs) line 139 and
[`reader/cli/src/wait.rs`](../../reader/cli/src/wait.rs) lines 53–56.

**Evidence:** The archive-checking flag is passed into `Waiter::new` and tightens the probe
mode's full-check interval from 2 s to 250 ms. The plan mandates this ("retain the 250 ms
full-check interval in both trial backends") and the README documents the 250 ms behavior,
so this is conformance, not drift. Worth recording because the flag now has a timing side
effect that a future refactor of `Waiter` must not silently drop.

**Action:** None; a comment at the `Waiter::new` call site naming the plan requirement
would help future readers.

## Conformance to the plan

| Plan acceptance item (stage 1) | Evidence |
|---|---|
| Unchanged probes at a stopped tip make zero `Archive::observe` calls, even gate-held | `reader/src/tests.rs` 128-probe counter, plus the strict-mode 128 probes in `capture/src/qualification.rs:484–486` |
| Changed hint then ordinary polling emits exactly the reference suffix | `reader_probe_follows_sealed_point_not_wal_seal_file_or_phase` — suffixes at ordinals 65–67 match the finite reference from both `Preparing` and `Ready` first samples |
| Three-publication table: `Preparing`/`Ready` tip, raw WAL append, seal file | Same fixture parks real exec cuts at `preparing`/`ready`/`wal`/`seal`; only the advanced `head.tip` makes rows readable; `--once`'s frozen cut stays `Done(64)` |
| Floor-only advance requests a poll; clearing `deleting` alone does not | `reader_exact_suffix_time_latch_and_retirement_race` (`qualification.rs:594,609`) |
| Newer head seen under the gate, both `reobserve_newer_head` settings | `reader/src/tests.rs:83` (on) and `:107` "seen head cannot substitute for validated head" (off) |
| Strict full poll after an archive-only change; probe never certifies the archive | `reader_option_checks_observed_archive_predecessors_not_all_history` — 128 unchanged probes, then `InvalidArchive`, then sticky probe error |
| Root/gate/archive replacement and failed-handle reuse | `idle_probe_checks_bindings_and_errors_stop_the_handle` — five replaced names, sticky after restore |
| No CLI policy change in stage 1 | `c1f206b5` touches no `reader/cli` file |

| Plan acceptance item (stage 2) | Evidence |
|---|---|
| `--wait=poll` default unchanged (250 ms full polls at idle) | `Waiter::idle` in Poll mode sleeps exactly `full_at − now` and never calls the probe; old `wait()` semantics reproduced, including the `[250; 7]` sleeps before `source_busy` for `--once` |
| `--wait=probe`: 50 ms probes, full validation ≥ every 2 s while serviceable and idle | `unchanged_probes_and_early_wakes_cannot_defer_the_full_poll` — 39 probes to the 2 s deadline, early 13 ms wakes cannot defer it, late wake bypasses the probe |
| 250 ms full-check interval with `--check-archive-predecessors` in both backends | `run_checks_unhinted_damage_at_the_policy_deadline` — unhinted seal removal surfaces at 250 ms (poll), 2000 ms (probe), 250 ms (strict probe) |
| Reject explicit wait modes with `--once`; no argv echo in usage errors | `wait_modes_are_follow_only_and_usage_does_not_echo_arguments` — exit 2 for both modes with `--once`, `--wait=auto` and unknown values rejected without echoing the argument |
| Contention: 1 ms doubling to 250 ms, no terminal budget in follow, reset on work/full idle | `Waiter::contended` backoff; `run_probes_final_seal_then_retries_gate_without_another_write` asserts the exact ladder `[1,2,4,8,16,32,64,128,250,250]` across a held gate and a final seal with no subsequent write, ending in frame-identical output |
| Drain rows/Progress immediately; pipe backpressure and broken pipe unchanged | Run loop has no waits on `Rows`/`Progress`; probe-mode subprocess test covers follow, resume after accepted token, SIGKILL, and closed-pipe `output_io` |

## Verdict details

**Probe soundness.** I could not construct a missed-change case: a seal advances `head.tip`
(caught by the `head != window.head` arm), retirement advances the floor point (caught by
the floor arm), `deleting`-only and phase-only rewrites are deliberately invisible, binding
replacements fail hard rather than report "unchanged", and a Lance-only change is caught by
the independent deadline. The `seen_floor`/`seen_head` arms make the probe conservative
where a gate observation is newer than the validated window. The latch is one-way: once
`true`, only a `poll` call clears demand, and a later unchanged sample cannot (`probe_latches_work_without_installing_its_samples`).

**Deadline scheduling.** `full_at` is computed once per idle period and never extended by
probes, interrupts or irrelevant wakes; a coincident or late wake returns before probing.
The 2 s window restarts only at a fresh successful `AtTip`, which is the correct meaning of
"while idle". During contention every retry is itself a full poll attempt, so validation
cannot starve behind the backoff ladder. The `--once` budget changed from 8-counted/7-slept
to exactly the same observable schedule.

**Docs.** The README's wait-mode bullets, the probe paragraph, the 31-active-test claim and
the "not idle-cost measurements" caveat all match the code and this machine's results.

## What remains open (per plan, correctly not blocking)

- Real idle CPU, metadata opens and rename→frame latency for A (poll) vs B (probe) — the
  decision gate for stopping at B or trying C (watch).
- F1's documentation clarification, optionally folded into the next README touch.
