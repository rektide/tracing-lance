---
type: CrateGuide
title: trace-arrow
description: Convert borrowed event rows to self-contained Arrow batches and share them with optional readers.
resource: /crates/arrow/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Demonstrate promotion, extra fields and batch ownership }
  - { resource: /crates/arrow/src/lib.rs, title: Schema and routing }
  - { resource: /crates/arrow/src/tap.rs, title: Shared batch tap }
  - { resource: /crates/arrow/tests/end_to_end.rs, title: Typed decoding after producer exit }
---

# trace-arrow

Turn borrowed [Row](../lease/README.md) input into owned Arrow 59.3.3
`RecordBatch`es. Promote the fields you query often; the rest travel with
each batch. The callback can keep a batch after the reader reuses its slots.
If you want to **write directly into column buffers**, see [trace-column](../column/README.md).

## Keep one column and read the rest

```rust
use trace_arrow::{ArrowProcessor, ExtraValueTag, KnownKey, decode_extra_row};
use trace_event::{DirectSite, Kind, NoClock, ScalarTag, direct_event_2};
use trace_lease::Processor;

static REPLY: DirectSite = DirectSite {
    target: "shop", name: "reply", level: 2, fields: &["status", "retries"],
};

fn main() {
    let row = direct_event_2(&REPLY, &NoClock, Kind::Event, 0,
        (0, ScalarTag::U64, 503), (1, ScalarTag::I64, 2));
    let mut out = ArrowProcessor::new(&[KnownKey::u64("status")], 128, |batch| {
        assert_eq!(batch.num_rows(), 1);
        let extra = batch.column_by_name("extra").unwrap();
        assert_eq!(decode_extra_row(extra, 0), [("retries", "2", ExtraValueTag::I64)]);
    });
    out.on_batch(&[row], &[]);
    out.flush(); // Publish the last row even though the batch isn't full.
    assert_eq!(out.total_batches(), 1);
}
```

For ordinary `tracing`, run the [two-request example](examples/requests.rs)
from the checkout: `cargo run -p trace-arrow --example requests`. It uses
one [driver](../driver/README.md) to update [metrics](../metrics/README.md)
and deliver a six-row batch on shutdown.

## How to read a batch

| [Schema](src/lib.rs#L411-L450) | Meaning |
|---|---|
| `timestamp`, `stamp`, `related` | Raw clock reading, observation key and span reference. Preserve the [clock units](../event/README.md#two-keys-and-a-clock). |
| `origin_thread`, `kind`, `callsite`, `level` | Thread prefix of `related` when nonzero, otherwise `stamp`; lifecycle kind; dictionary label `target::name`; severity. Origin can differ from the thread emitting an update. |
| Up to 64 `KnownKey`s | Nullable `u64`, `i64`, `f64`, `bool` or dictionary strings. Pick distinct names outside the envelope. |
| `extra` | A list of `{key_sym, val, tag}`. The dictionary and type tags distinguish integer `2` from text `"2"` even [after the producer is gone](tests/end_to_end.rs#L571-L693). |

The first sighting of a site [compiles field indices into routes](src/lib.rs#L533-L580).
The next visits can reuse them. For each key, read the promoted value if
present, then matching entries from `extra` in order. With `status: u64`,
`status = -3_i64, status = 1_u64` leaves the promoted cell null and both
values in `extra`. Reversing them promotes `1` and keeps `-3` in `extra`.
See the [two masks](src/lib.rs#L630-L686) and [round-trip assertions](tests/end_to_end.rs#L1150-L1196).
This preserves order **per key**, not a global order across columns.

## Publication and time

Batch size is a row threshold. [`with_max_batch_age`](src/lib.rs#L481-L510)
starts the deadline at the first row. An idle check needs a driver calling
[`on_idle`](src/lib.rs#L964-L976); setting an age doesn't spawn a timer.
`flush` and a cut's `on_flush` publish a partial batch. Use `with_capture_run_id`
to put a logical run on the schema for [cross-restart joins](../lance/README.md#span-identity).

## Optional readers

[`batch_tap(capacity)`](src/tap.rs#L219-L251) returns a sender and receiver.
`BatchTap::new(required, sender).into_callback()` calls the required
`FnMut(Arc<RecordBatch>)` first, then tries the optional queue. Capacity
covers queued and checked-out leases. Inspect `stats().snapshot()` for
refusals. [Close drains queued batches before EOF](src/tap.rs#L1373-L1404).
An array cloned out of a lease can outlive its queue credit; for capped tiles
use [headroom-aware admission](../column/README.md#who-owns-the-bytes).

[All crates](../../README.md#workspace-crates) · [Retain and replay batches](../lance/README.md)
