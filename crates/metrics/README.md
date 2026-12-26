---
type: CrateGuide
title: trace-metrics
description: Compute a numeric summary on borrowed event slots without building Arrow batches.
resource: /crates/metrics/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Demonstrate typed matching and counting }
  - { resource: /crates/metrics/src/lib.rs, title: Plan cache and aggregation }
---

# trace-metrics

Answer “how many replies, how slow, how many failures?” on the reader thread.
One `MetricsProcessor` tracks a named `u64` and, optionally, a named `bool`.
There is no Arrow conversion, label store or exporter on this path.

## Compute a snapshot

```rust
use trace_event::{DirectSite, Kind, NoClock, ScalarTag, direct_event_2};
use trace_lease::Processor;
use trace_metrics::MetricsProcessor;

static REPLY: DirectSite = DirectSite {
    target: "shop", name: "reply", level: 2, fields: &["latency_us", "ok"],
};

fn main() {
    let rows = [(140, true), (860, false)].map(|(us, ok)| {
        direct_event_2(&REPLY, &NoClock, Kind::Event, 0,
            (0, ScalarTag::U64, us), (1, ScalarTag::Bool, u64::from(ok)))
    });
    let mut metrics = MetricsProcessor::new("latency_us", Some("ok"));
    metrics.on_batch(&rows, &[]);
    let s = metrics.snapshot();
    assert_eq!((s.matched_events, s.sum, s.min, s.max), (2, 1000, 140, 860));
    assert_eq!((s.ok_true, s.ok_false), (1, 1));
}
```

For `tracing` input, pass the processor to [DriverHandle](../driver/README.md)
and read its snapshot after shutdown. To keep the underlying observations too,
use [FanOut with Arrow](../arrow/tests/end_to_end.rs#L43-L90).

## What the counters mean

**Matching follows fields, not event kind.** A span update and an event
can both contribute. Missing or signed values count as `skipped_events`;
`140_i64` doesn't match `140_u64`. A missing `ok` still permits a numeric
match but increments neither boolean counter. `skipped_events` measures
rows that reached this processor, not [capture drops](../capture/README.md).

[Snapshot](src/lib.rs#L38-L79) is cumulative. For a mean, divide `sum` by
`matched_events` when nonzero. An empty snapshot reports `min = 0`. When
merging shards exclude empty shards from the minimum.

## The cheap path

[Plan compilation](src/lib.rs#L81-L118) resolves names to indices once per
static site. A recent-site cache precedes the map lookup. A `Skip` plan can
advance over the entire spill without parsing it. The [observe loop](src/lib.rs#L121-L185)
looks at the two inline values first and decodes spill only if needed. Use
one sample per key per row: this shortcut doesn't implement a general
last-occurrence reducer for repeated fields.

[All crates](../../README.md#workspace-crates) · [Event format](../event/README.md) · [Incident latency histogram](../flight-recorder/src/policy.rs#L114-L185)
