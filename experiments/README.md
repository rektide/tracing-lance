---
type: Navigation
title: Reader and timeline experiments
description: Runnable evidence on reader and consumer behavior, separate from the MemWAL-native product roadmap.
resource: /experiments/README.md
status: maintained
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Commission the experiments, collect original observations and distinguish fixtures from the native reader roadmap' }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: The reader assessment that motivated the experiments }
---

# Reader and timeline experiments

The product direction is [tailing work directly from MemWAL](../design/reader/native-memwal-tail0.gpt62a.md). Start with the [native Lance live-read probe](native-memwal-read/README.md#observed-run): before any SSTable was published, the writer-local integrated scan saw both events; a separate process saw both via the raw WAL tailer and neither via the manifest-only scan. The four earlier experiments below used SQLite as a controlled destination to distinguish a delivered row from a committed effect. SQLite is experiment-only.

The [external LSM query experiment](../design/reader/lsm-freshness0.gpt62a.md) gives a new reader only the database directory and checks what it sees across flush and compaction. The [WAL restart experiment](../design/reader/wal-resume0.gpt62a.md) checks what happens to a saved position in the middle of an entry when the original WAL is removed. Together they distinguish a fresh view from a resumable stream.

For multi-process capture, the [two-producer experiment](multi-producer-wal/README.md) shows one consumer discovering a second writer on the same Lance table and resuming each shard independently. The writers' events remain ordered within their respective shards.

## What the four experiments settled

| Question | Recorded observation |
|---|---|
| [Which row survived a lost commit reply?](timeline-acceptance/README.md) | Two sinks last acknowledged ordinal 2. One recovered at 2, the other at 3; both reconstructed the same timeline after WAL unlink. |
| [How far ahead is a stalled reader?](timeline-pressure/README.md) | The sink was at 70, the reader had scanned through 128, and a pipe held part of frame 73. Retirement still finished. |
| [Does a faster wake show up at commit?](timeline-latency/README.md) | Sparse p95 fell from about 259 to 64 ms; under sustained overload both modes took about 10.5 s. |
| [What if the destination and checkpoint are in separate stores?](timeline-lost-reply/README.md) | After a lost reply, an exact receipt let the consumer accept 3 and send 4. Across seven restarts with unknown or mismatched receipts, it read 4 seven times and sent it zero times. [Original call and effect records](timeline-lost-reply/result.jsonl). |

## What to build

Use the [upstream-first research handoff](../design/reader/upstream-first-handoff0.gpt62a.md#copyable-starter-prompt) to assess native support for each consumer before selecting a build. The earlier [local sink RFC](../design/timeline/implementation0.gpt62a.md) is withdrawn.

## Inspect or reproduce

Each experiment directory contains its harness, original observations and run instructions. From the checkout root, these commands inspect the checked-in measurements without a Rust build:

```sh
python3 experiments/timeline-pressure/check-recorded.py
python3 experiments/timeline-latency/stats.py --table
```

To run new trials, use the [shared build for the first three](common/README.md) or the [separate-store build](timeline-lost-reply/README.md#reproduce).
