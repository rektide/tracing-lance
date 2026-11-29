---
type: Navigation
title: Reader and timeline experiments
description: Experiments on which timeline effects survive, where a stalled reader stops and how long sealed rows take to commit.
resource: /experiments/README.md
status: maintained
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Commission the experiments, collect the original run evidence and connect the reproductions' }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: The reader assessment that motivated the experiments }
---

# Reader and timeline experiments

| Question | Recorded observation |
|---|---|
| [Which row survived a lost commit reply?](../design/reader/timeline-acceptance0.gpt62a.md) | Two sinks last acknowledged ordinal 2. One recovered at 2, the other at 3; both reconstructed the same timeline after WAL unlink. |
| [How far ahead is a stalled reader?](../design/reader/timeline-pressure0.gpt62a.md) | The sink was at 70, the reader had scanned through 128, and a pipe held part of frame 73. Retirement still finished. |
| [Does a faster wake show up at commit?](../design/reader/timeline-latency0.gpt62a.md) | Sparse p95 fell from about 259 to 64 ms; under sustained overload both modes took about 10.5 s. |
| [What if the destination and checkpoint are in separate stores?](timeline-lost-reply/README.md) | After a lost reply, an exact receipt let the consumer accept 3 and send 4. Across seven restarts with unknown or mismatched receipts, it read 4 seven times and sent it zero times. [Original call and effect records](timeline-lost-reply/result.jsonl). |

The [reader guide](../reader/README.md#what-authorizes-a-read) explains why the same ordinal is readable after retirement. The [Walcap comparison](../design/reader/kubeless-assessment-handoff0.gpt62s.md#what-the-timeline-experiments-established) asks when a consumer also needs independent evidence from its destination.
