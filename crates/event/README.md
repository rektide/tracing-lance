---
type: CrateGuide
title: trace-event
description: Build a native event and interpret its fields, span references and clock.
resource: /crates/event/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Explain the shared row format and identity scope }
  - { resource: /crates/event/src/lib.rs, title: Event layout and direct sites }
  - { resource: /crates/event/src/clock.rs, title: Clock units and conversion }
---

# trace-event

Describe a callsite once and send field **indices and values** on each
occurrence. Use this path if you own the emitter and don't need a subscriber.
The same [metrics](../metrics/README.md) and [Arrow](../arrow/README.md)
processors also understand rows from [ordinary tracing](../capture/README.md).

## Emit without a `tracing` dependency

```rust
use trace_event::{DirectSite, InstantClock, Kind, ScalarTag, direct_event_2};

static REPLY: DirectSite = DirectSite {
    target: "shop", name: "reply", level: 2, fields: &["latency_us", "ok"],
};

fn main() {
    let clock = InstantClock::new();
    let row = direct_event_2(&REPLY, &clock, Kind::Event, 0,
        (0, ScalarTag::U64, 140), (1, ScalarTag::Bool, 1));
    assert_eq!(row.site.fields[row.idx0 as usize], "latency_us");
    assert_eq!(row.v0, 140);
    assert_eq!(row.spill_bytes, 0);
}
```

Pass `row` and `&[]` to a [lease pool](../lease/README.md) or call a
processor directly. The [native integration test](../arrow/tests/end_to_end.rs#L238-L265)
drives ten such rows through a background reader and checks their sum.

## What fits in a slot?

The [aligned `EventSlot`](src/lib.rs#L67-L100) is 64 bytes for the supplied
pointer-sized sites. It carries two tagged scalar payloads, a site, timing,
identity and a length into a paired byte stream. Encode signed values as
`i64 as u64`, floats with `to_bits()`, booleans as 0/1. `count` is the number
of inline scalars. A site pointer is meaningful in the producer process;
[SiteDescriptor](src/lib.rs#L102-L142) lets processors resolve names before export.

Strings, bytes and additional scalars can travel as
`[field: u8, tag: u8, length: u16 LE, payload…]`. Check
[`push_spill_field`](src/lib.rs#L144-L177): it returns `false` if the
**whole encoded spill** would exceed 65,535 bytes. Set the slot's spill
length and field count to match. `decode_spill_fields` stops at an
unknown tag or truncated field; it is an in-memory visitor, not a file validator.

## Two keys and a clock

| `kind` | `stamp` | `related` |
|---|---|---|
| `Open` | Key of this span's opening | Parent opening or zero |
| `Event` | This observation | Parent opening or zero |
| `Record`, `Enter`, `Exit`, `Close` | This observation | Opening of the span being acted on |

[`next_stamp`](src/lib.rs#L180-L225) combines a 16-bit thread prefix and
a 48-bit local ordinal. A fresh prefix is allocated on ordinal wrap.
Prefixes are finite and can recur; the number is neither a global sequence
nor a persistent ID. Across restarts, [join within a capture run](../lance/README.md#span-identity).

[`Clock::now()`](src/clock.rs#L309-L380) returns a `u64`. `NoClock` returns
zero, `InstantClock` counts nanoseconds from construction and `WallClock`
returns Unix **microseconds**. Share a clock origin when comparing emitters.
For hardware ticks, [keep the calibration](../clock-rdtsc/README.md) so a
reader can convert them later.

[All crates](../../README.md#workspace-crates) · [Clock conversions](src/clock.rs#L162-L222)
