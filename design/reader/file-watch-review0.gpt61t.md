---
type: Review
title: File-watch proposal review and reader cost observations
description: Preserve GLM 5.4's review of the proposed reader watcher, its local experiments, and its prioritized recommendations.
resource: /design/reader/file-watch-review0.gpt61t.md
status: draft
generated: { by: 'model:openai/gpt-6.1-terra#high', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddc9dbdd1ffenYttdlpbVcmv67', title: GLM 5.4 review, experiment results and final conclusions }
  - { resource: 'opencode://ses_ddc30b371ffesZEEOfrEh1ShHN', title: Recover and preserve the review and its scratch observations }
  - { resource: /design/reader/file-watch0.gpt62a.md, title: Reviewed watcher proposal }
  - { resource: /design/reader/handoff0.gpt62s.md, title: Reader handoff and follow-up choices }
  - { resource: /reader/src/lib.rs, title: Reader poll and refresh implementation at the reviewed revision }
  - { resource: /reader/src/archive.rs, title: Archive observation at the reviewed revision }
  - { resource: /capture/src/lifecycle.rs, title: Register publication and retirement at the reviewed revision }
---

# File-watch proposal review and reader cost observations

GLM 5.4 reviewed [the file-watch proposal](file-watch0.gpt62a.md) and the
surrounding implementation at `d07be462`. This document captures its final
response and the experiment notes it left in the ignored
`.test-agent/file-watch-review-glm54/` directory; those scratch artifacts were
not committed. This is a review and set of recommendations, **not an accepted
design, an implementation, or a new independent verification**.

## Verdict

The reviewer found the proposed arm → final reader poll → park ordering sound
and found no lost-wake interleaving in its source analysis. It agreed with
binding via `Reader::open`, using direct `rustix` rather than `notify`, avoiding
a watch for `--once`, and degrading onto the same reader. Its principal
recommendation was to **make idle reader polls cheap before building or
benchmarking the watcher**. A watch can otherwise provoke repeated expensive
Lance observations while being compared with an unnecessarily costly polling
baseline.

## Evidence and limits

The review used existing prebuilt `target/debug` binaries, not a fresh build,
on Linux `7.1.0-debplus.1`, Btrfs on NVMe. The fixture had three synthetic
rows, one segment and a two-second retention setting. The recorded tip was
`d07be462`; this does not establish the binaries' exact source independently.
These are small local observations, not production benchmarks or evidence of
power-loss behavior.

- In one timed run, each seal published `head` three times, for Preparing,
  Ready and the advanced tip, roughly 30–35 ms apart. Each publication had a
  `MOVED_FROM head.stage`, `MOVED_TO head`, and a `CLOSE_WRITE head` roughly
  3 ms later; the writer closes after the rename. The table pass caused no
  root-level event. Retirement published `floor`, then deleted the segment
  about 3.5 ms later while directory synchronization remained within the
  exclusive gate, and later cleared the floor intent.
- On the stopped three-row root, a 250 ms idle poll under `strace` cost about
  3.3 ms wall time and 200 syscalls. The review counted roughly three reads
  each of `identity` and `read-gate`, two of `head`, one of `floor`, seven
  cgroup-related opens, and a listing of `events.lance/_versions` followed by
  a manifest open. An untraced 3.2-second follow including startup used 41.8 ms
  task-clock. Neither number characterizes a large history.
- A separate synthetic inotify flood with `max_queued_events=65536` yielded
  65,536 queued events and a final `IN_Q_OVERFLOW` (`wd=-1`); later flood
  events were dropped. After draining, the same watch delivered new events
  and reported another overflow on a second flood. This supports polling after
  the overflow has been drained and shows that **permanent fallback is a
  policy choice**, not a requirement observed on this kernel. It is not a
  proof of every overflow interleaving.

## Recommendations, in review order

1. **Investigate a cheap unchanged-register path.** At the reviewed tip,
   an idle `poll` refreshes and reopens Lance. The reviewer proposed comparing
   `head.tip` and `floor.point` with the previously validated window after
   binding checks, skipping the full archive observation when unchanged, while
   retaining a way to force periodic full validation for watchdog behavior.
   This was source reasoning, **not a prototype or proof**: demonstrate that it
   preserves validation, retirement, binding, error and newer-head semantics
   before adopting it. Measure a shorter polling interval rather than assuming
   that 50 ms is affordable. Since three `head` publications are separated
   in time, the reviewer reasoned that a watch-driven reader at tip could do
   three full refreshes per seal, two with no new rows; measure this on the
   actual implementation.
2. **Revisit contention retry.** A `floor` wake can arrive while the exclusive
   gate is held. The proposed fixed 250 ms retry can delay catch-up and leave
   head hints queued; the reviewer suggested a short doubling backoff from
   1 ms up to 250 ms, and distinguishing retire-overtake (immediate
   re-observation) from genuinely busy gate contention. The expectation that
   larger manifests exacerbate the race is a hypothesis, not a measured result.
3. **Provide a deterministic test seam.** The proposed park interleavings need
   barriers around `AtTip` and wait; `cfg(test)` hooks do not appear in a
   separately built CLI subprocess, and the original design excludes shipped
   filesystem failpoints. The reviewer suggested parameterizing the private
   run loop over a waiter and clock, with in-process fake-waiter tests on a real
   root, alongside real-process end-to-end qualification.
4. **Separate opt-in safety from default-promotion payoff.** Keep lost-wake,
   overflow, watch-loss, contention and binding tests as prerequisites to an
   opt-in implementation; evaluate latency and resource improvements separately
   before changing the default. The reviewer suggested cutting the draft's
   noise circuit breaker from v0 and treating the proposed 30-second follow
   busy deadline as a separate decision, leaning toward continued waiting for
   a producer frozen mid-retirement. These are scope choices, not findings
   that the draft's conservative fallback is incorrect.
5. **Record the writer invariant.** Watch latency depends on `head` and
   `floor` publication by rename into the root; correctness continues to
   depend on the reader and watchdog, not notifications. Document the
   close-after-rename behavior near the capture deletion contract rather than
   broadening the watch mask to catch in-place writes.

Smaller suggestions: reconsider keeping a watch after a drained overflow;
distinguish a fallback notice from fatal error formatting; and express the
ordering rules as a state × input table to help implementers retain every
clause. The reviewer also suggested making expected implementation locations
explicit: a private `reader/cli/src/wait.rs`, Linux-targeted `rustix`
dependency, and `reader/cli/tests/watch.rs`. These are suggested files, not
existing or mandated ones.

## Broader direction and navigation

The reviewer considered the watcher less valuable than the other handoff
opportunities outside interactive latency, and recommended measuring large
history before prioritizing it. At 100 events/s with full 64-row segments,
8.64 million events/day imply about **135,000 segment appends and manifest
versions/day** under the reviewed one-append-per-segment design; this is
arithmetic, not a workload measurement. Measure actual fragment and version
growth, archive open cost, and cold replay before deciding how urgently to
group materialization. Grouping changes the receipt and retirement protocol;
it is not a consequence of adding a watch. The review also noted the absence
of CI configuration at that revision.

For orientation: [capture](../../capture/README.md) owns the producer and
retirement, `storage/history` owns the shared persisted protocol,
[reader](../../reader/README.md) owns selection and replay, and `reader/cli`
owns follow waiting and JSONL. The [handoff](handoff0.gpt62s.md) connects the
existing reader to its follow-ups; [live-tail](live-tail0.gpt62a.md) and the
earlier [Sol](review0.gpt62s.md) and [GLM 5.3](review0.glm53m.md) reviews
cover the original reader. GLM 5.4 suggested an index for `design/reader/` and
a maintained `storage/history` protocol README; neither existed in its review.
