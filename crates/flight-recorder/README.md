---
type: CrateGuide
title: trace-flight-recorder
description: Keep bounded recent context, export selected incidents and account for missing parents.
resource: /crates/flight-recorder/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Demonstrate incident windows and explain the two retention models }
  - { resource: /crates/flight-recorder/src/policy.rs, title: Triggers and ancestor limits }
  - { resource: /crates/flight-recorder/src/row.rs, title: Copied blocks }
  - { resource: /crates/flight-recorder/src/column.rs, title: Leased tiles }
---

# trace-flight-recorder

Keep the lead-up to a failure without exporting every healthy request.
The recorder scans all input for counts, latency and triggers. It builds
Arrow batches for selected detail. [Healthy traffic can produce zero
batches](tests/flight_recorder_suite.rs#L270-L322) while metrics advance.

## Keep one observation before a slow reply

```rust
use trace_event::{DirectSite, Kind, NoClock, ScalarTag, direct_event_2};
use trace_flight_recorder::{RetentionBudget, RowFlightRecorder, RowFlightRecorderConfig, TriggerPolicy};
use trace_lease::Processor;

static REPLY: DirectSite = DirectSite {
    target: "shop", name: "reply", level: 2, fields: &["latency_us", "ok"],
};

fn main() {
    let config = RowFlightRecorderConfig::default()
        .with_block_capacity(1)
        .with_budget(RetentionBudget::default().with_window(1, 0))
        .with_policy(TriggerPolicy::default().with_latency_us_threshold(Some(500)));
    let mut recorder = RowFlightRecorder::new(config, &[], 64, |batch| {
        println!("incident: {} rows", batch.num_rows());
    });
    for us in [80, 140, 860] {
        let row = direct_event_2(&REPLY, &NoClock, Kind::Event, 0,
            (0, ScalarTag::U64, us), (1, ScalarTag::Bool, 1));
        recorder.on_batch(&[row], &[]);
    }
    let stats = recorder.finish();
    assert_eq!((stats.total_rows_ingested, stats.rows_exported), (3, 2));
}
```

`80` aged out. `140` was still in history when `860` crossed the threshold.
One row per block makes the window easy to see; the default is 1,024.
For ordinary `tracing`, use this processor with a [Row driver](../driver/README.md)
and call `finish()` on the returned recorder.

## Pick the unit of retention

| | [RowFlightRecorder](src/row.rs#L141-L217) | [ColumnFlightRecorder](src/column.rs#L98-L139) |
|---|---|---|
| Owns | Copies of slots and spill in reusable history blocks. The lease reader can reuse the original. | Sealed tiles from the pool. A retained tile spends one pool credit. |
| Latency source | A `u64` field, configurable via `with_latency_field`. | The [promoted `latency_us` column](src/column.rs#L254-L290). An extra field alone won't trigger it. |
| Quiet traffic | Drive `on_idle` with `with_max_block_age` for selected partial blocks. | Use `with_max_tile_age` to publish old partial tiles. `with_pool_trigger_sweep` also looks for quiet context on trigger. |
| Stop | `finish()` flushes selected detail and recycles healthy history. | After `spawn()`, call `pool.flush_and_close()` and join for `IncidentStats`. |

[`TriggerPolicy`](src/policy.rs#L13-L53) fires on level **at least** the
minimum (default `ERROR`) or latency **strictly above** a configured threshold.
`trigger_now()` acts on the owned recorder. An `Arc<AtomicBool>` passed to
`with_manual_trigger` lets another thread arm it. The [Column loop](src/column.rs#L474-L522)
polls that flag even without a tile age. The flag isn't a synchronous receipt.

## How much context survived?

The [default budget](src/policy.rs#L57-L112) requests eight previous units
and two following units, with a 4 MiB Row spill limit. Units are neither
requests nor seconds. On capped Column pools the recorder reserves one
writable tile by default: a two-tile pool can keep at most one previous tile.
[Extra downstream views](tests/flight_recorder_suite.rs#L1282-L1344)
may need more headroom.

An error can arrive before its parent opens on another lane. The
[bounded tracker](src/policy.rs#L209-L253) can select a later unit that
resolves a missing opening. Inspect `unresolved_parent_links`,
`pending_ancestors_evicted`, `tracked_opens_evicted`, `spill_budget_evictions`
and `history_headroom_evictions` alongside `rows_exported`. The [nested
incident test](tests/flight_recorder_suite.rs#L558-L622) exercises both
recovery and real eviction.

## Continuous recording too?

For Row, use `FanOut` for two required processors or a
[bounded tap](../lease/README.md#one-stream-two-consumers) for optional
recording. On Column, `ColumnFlightRecorder` **consumes** tiles. Two
receivers divide the stream. For continuous history, convert once and
branch after conversion, or select incidents on replay. The [continuous
test](tests/flight_recorder_suite.rs#L1411-L1537) uses a Row recorder and
a Column batch tap; only the former performs incident selection.

[All crates](../../README.md#workspace-crates) · [Overlapping triggers](tests/flight_recorder_suite.rs#L887-L940) · [Replay](../lance/README.md)
