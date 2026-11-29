---
type: Navigation
title: Reader and timeline experiments
description: Four runnable reader experiments and what their results settle for the first local span timeline consumer.
resource: /experiments/README.md
status: maintained
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Commission the experiments, connect the reproductions and recommend the first consumer build' }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: The reader assessment that motivated the experiments }
---

# Reader and timeline experiments

**Recommendation: build the local span timeline consumer now.** The reader tells it which sealed row comes next. One SQLite transaction applies that row to the timeline and saves its resume token. After a crash, the database can answer “where do I restart?” even if the original WAL segment has been retired. That is enough to build the first useful consumer.

## What the four experiments settled

| Question | Recorded observation |
|---|---|
| [Which row survived a lost commit reply?](timeline-acceptance/README.md) | Two sinks last acknowledged ordinal 2. One recovered at 2, the other at 3; both reconstructed the same timeline after WAL unlink. |
| [How far ahead is a stalled reader?](timeline-pressure/README.md) | The sink was at 70, the reader had scanned through 128, and a pipe held part of frame 73. Retirement still finished. |
| [Does a faster wake show up at commit?](timeline-latency/README.md) | Sparse p95 fell from about 259 to 64 ms; under sustained overload both modes took about 10.5 s. |
| [What if the destination and checkpoint are in separate stores?](timeline-lost-reply/README.md) | After a lost reply, an exact receipt let the consumer accept 3 and send 4. Across seven restarts with unknown or mismatched receipts, it read 4 seven times and sent it zero times. [Original call and effect records](timeline-lost-reply/result.jsonl). |

## First build and its acceptance test

The [implementation RFC](../design/timeline/implementation0.gpt62a.md) specifies the command, public SQL views, recovery rules and [delivery waves](../design/timeline/implementation0.gpt62a.md#delivery-waves).

Start with finite replay through the [existing reader](../reader/README.md#library) into a queryable SQLite database. Bind the input to the configured capture root and generation. For each row in order, update the span or event and save its supplied `tl1` token in the same transaction. On restart, open after the token stored in that database. Use `(capture_id, span_id)` for a span and the event’s `parent_id` to attach it; preserve “no close observed” even when every sealed row has been accepted.

The first end-to-end test has a concrete answer: open A, open B, record an event on A, close A. Kill the consumer on either side of the event commit, retire the segment, and restart. Both runs must show **one event on A, A closed, B with no observed close, and token 4**. Then add follow on the same acceptance path and check that the final seal reaches the view without a later write.

Two requirements would reopen an architecture question. If users miss a seal-to-commit target, measure at their archive size and input rate: the latency trial found that faster wakes helped an idle consumer, while a sink already behind needed more commit throughput. If an effect must live outside the checkpoint database, the [lost-reply trial](timeline-lost-reply/README.md#what-evidence-made-the-difference) shows what to ask of that destination: can it prove that this exact operation committed? That is where the [Walcap check-only recovery path](../design/reader/kubeless-assessment-handoff0.gpt62s.md#what-the-timeline-experiments-established) becomes useful. Neither requirement blocks the local build.

## Inspect or reproduce

Each experiment directory contains its harness, original observations and run instructions. From the checkout root, these commands inspect the checked-in measurements without a Rust build:

```sh
python3 experiments/timeline-pressure/check-recorded.py
python3 experiments/timeline-latency/stats.py --table
```

To run new trials, use the [shared build for the first three](common/README.md) or the [separate-store build](timeline-lost-reply/README.md#reproduce).
