---
type: CrateGuide
title: trace-capture
description: Collect tracing callbacks as rows using a direct subscriber or a Registry layer.
resource: /crates/capture/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Walk from a span through the reader and explain field capture }
  - { resource: /crates/capture/src/lib.rs, title: Capture core and delivery }
  - { resource: /crates/capture/src/subscriber.rs, title: Direct span lifecycle }
---

# trace-capture

Keep the `tracing` instrumentation you already have. Capture callbacks as
[compact rows](../event/README.md) and decide what fields to index, aggregate
or store **on the reader side**. No Arrow schema or storage service is
needed to get started.

## See the three observations behind one error

```rust
use trace_capture::{DeliveryPolicy, RingweaveSubscriber, TracingSite};
use trace_event::{EventSlot, InstantClock, Kind};
use trace_lease::{Config, pool};

fn main() {
    let (tx, mut rx) = pool(Config::fixed(2, 64, 4096));
    let sub = RingweaveSubscriber::new(tx, InstantClock::new(), DeliveryPolicy::Observability);
    let drops = sub.drops().clone();
    tracing::subscriber::with_default(sub, || {
        let req = tracing::info_span!("request", route = "/orders");
        tracing::error!(parent: &req, status = 503_u64);
    });

    assert!(rx.try_seal());
    let mut seen = Vec::new();
    rx.cut().drain_all(64, &mut |rows: &[EventSlot<TracingSite>], _: &[u8]| {
        seen.extend(rows.iter().map(|r| (r.kind, r.stamp, r.related)));
    });
    assert_eq!(seen.iter().map(|r| r.0).collect::<Vec<_>>(),
               [Kind::Open, Kind::Event, Kind::Close]);
    assert_eq!(seen[1].2, seen[0].1);
    assert_eq!(drops.total_dropped(), 0);
}
```

An explicit parent doesn't enter the span. Add `let _guard = req.enter();`
inside the closure and the reader also sees `Enter` and `Exit`. `with_default`
is scoped to this thread. For many workers, [share a Dispatch and install
it on each emitting thread](../arrow/tests/end_to_end.rs#L184-L229).
For a live stream start a [driver](../driver/README.md) before emitting.

## Choose the front end

- Own the subscriber? [`RingweaveSubscriber`](src/subscriber.rs#L398-L501)
  handles span lookup itself. Use `with_max_level` for a static limit or
  `with_tap_gate` to switch interest at runtime.
- Already composing layers? With `tracing_subscriber::prelude::*`, use
  `tracing_subscriber::registry().with(TracingLayer::single(tx, clock, policy, false))`.
  The last argument controls debug rendering. [Compare both front ends on
  the same nested workload](../arrow/tests/end_to_end.rs#L785-L821).
- Need another transport? Implement [`EmitSink`](src/lib.rs#L156-L194)
  and pass it to `with_sink`. [Zonal routing](../topology/src/frontend.rs#L165-L205)
  uses this boundary.

## What actually runs in the callback

The [visitor](src/lib.rs#L663-L777) stores up to two scalars inline.
Strings, bytes and more scalars go to a thread-local scratch buffer, then
the paired spill ring. A later occurrence of an already spilled name stays
in spill to preserve that key's order. Scratch can grow. Formatted messages
and `?`/`%` fields use `record_debug`: enable `with_render_debug(true)` if
you need them and budget for formatting on the emitting thread.

[`Observability`](src/lib.rs#L225-L245) sheds on contention or exhaustion.
`Authoritative` waits for capacity; the reader must be able to run independently.
Both can refuse a closed pool or an [oversized row](src/lib.rs#L964-L1006).
`total_dropped()` counts refused rows; `total_omissions()` counts failed
field encodings. Don't add them together. Neither counts disabled callsites
or debug rendering you opted out of.

## Following spans across threads

The direct subscriber resolves explicit or [current parents](src/subscriber.rs#L769-L785)
using a subscriber-scoped stack. Its `tracing::Id` is a lookup handle;
use the exported opening stamp for joins. See [a moved span updated on
another thread](src/subscriber.rs#L1350-L1414), [nested dispatch](src/subscriber.rs#L1416-L1502)
and [the packed-ID overflow path](src/subscriber.rs#L1504-L1565).
`follows_from` is a separate [synthetic Record](src/lib.rs#L360-L380).

[All crates](../../README.md#workspace-crates) · [Capture into Arrow and metrics](../arrow/examples/requests.rs) · [Column alternative](../column/README.md)
