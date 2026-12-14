---
type: ExperimentReport
title: "The recorder kept the error. Where was its parent?"
description: "Three small probes of what the per-CPU columnar recorder can see, retain and afford when a request changes CPUs or traffic stops."
resource: /design/architecture/quiet-lane0.gpt63a.md
status: observed
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-22 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Run the two-CPU request, lone error and credit exhaustion controls and inspect the emitted Arrow links' }
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Message 91 proposes triggered recording across the candidate architectures' }
  - { resource: /experiments/per-cpu-soa-pipeline/tests/integration.rs, title: Single-slot pre-error recovery and last-buffer recycling controls }
  - { resource: /experiments/per-cpu-soa-pipeline/src/frontends.rs, title: Explicit parent capture by SoaTracingSubscriber }
  - { resource: /experiments/per-cpu-soa-pipeline/src/soa_pool.rs, title: Per-CPU routing, rotation, publication, credits and manual flush }
  - { resource: /experiments/per-cpu-soa-pipeline/src/flight_recorder.rs, title: Trigger scan, pre-window, post-tail and final recycling }
  - { resource: /design/tracing/driver-scheduling0.gpt62a.md, title: Prior first-row deadline and quiet-source fairness practice }
---

# The recorder kept the error. Where was its parent?

**The request opened on CPU 1. It failed on CPU 0. The recorder ingested all
3,074 rows, counted zero drops, and exported the error with a parent ID that
matched nothing in the export.** One extra publication before the move restored
the join. The choice of *when other CPUs can see a row* changed the answer to
“which request failed?”

The [original test](../../experiments/per-cpu-soa-pipeline/tests/integration.rs#L414-L498)
deliberately uses one CPU slot and flushes after the error. I varied those
conditions against the unmodified prototype. These are constructed schedules,
not estimates of incidence or latency.

## One request, two CPUs

I ran a single emitting thread with `SoaTracingSubscriber`, `NoClock`, two CPU
slots, 16 tiles, `Observability`, and the default recorder (eight previous
sealed tiles, the triggering tile, two subsequent tiles). The clock is disabled
to make the source order unambiguous from the program alone. Each `pin` uses
`taskset -pc CPU PID` on the probe's main thread and checks `current_cpu_id()`.

```rust
pin(1);
let request = tracing::info_span!("request", route = "/checkout");
if flush_on_move { pool.flush_all(); } // only difference between runs
pin(0);
tracing::error!(parent: &request, status = 503_u64);
for _ in 1..3 * TILE_ROWS {
    tracing::info!(parent: None, status = 200_u64);
}
pin(1);
drop(request);
```

After that closure, `flush_and_close()`, pass every `recv_tile()` to
`SoaFlightRecorder::on_tile`, then `finish()`. For every emitted Arrow batch,
collect `stamp` where `kind == Open` and `related` where `level == ERROR`.
Both runs had exactly one error with a nonzero parent and one trigger.

| Control | Tiles reaching the recorder, in rows | Ingested | Exported | Error parent found among exported opens? |
|---|---|---:|---:|---|
| Ordinary rotation | 1024, 1024, 1024, 2 | 3,074 | 3,072 | No |
| Publish the open before moving | 1, 1024, 1024, 1024, 1 | 3,074 | 3,073 | Yes |

The [pool](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1133-L1182)
lets CPU 1 keep its partial tile while CPU 0 fills and publishes three others.
The [recorder](../../experiments/per-cpu-soa-pipeline/src/flight_recorder.rs#L262-L319)
consumes its entire post-trigger allowance on CPU 0. The late tile containing
`Open` and `Close` enters the next healthy window and is recycled at finish.
In the control, `Open` was in the pre-window; `Close` still falls outside.
The error's parent reference is correct in both. The window is in **tile
arrival order**, which is a perfectly useful but narrower contract than
request history. Sorting the exported rows cannot recover the missing ones.

## Two smaller controls

* **When the error is the last event.** With the same two-slot setup, a lone
  `tracing::error!(status = 503_u64)` left `try_recv_tile()` empty. Immediately
  after `flush_all()` it returned one row. The [background loop](../../experiments/per-cpu-soa-pipeline/src/flight_recorder.rs#L329-L347)
  waits for sealed tiles. There is no age deadline in the [rotation condition](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L514-L519).
  A fast wake cannot help before publication.
* **When history owns the last writable tile.** One slot, three total tiles,
  `Observability`. Feed three groups of 1,024 healthy events, handing each full
  tile to the recorder immediately. Emit one error, flush, drain and finish;
  drop output batches immediately. With the default eight-tile pre-window the
  result was **3,072 ingested, one drop, zero triggers, zero exported**.
  Reducing only the pre-window to two yielded **3,073 ingested, zero drops,
  one trigger, 2,049 exported**. This is a deliberately undersized configuration.
  The recorder can exhaust [the shared free pool](../../experiments/per-cpu-soa-pipeline/src/soa_pool.rs#L1011-L1051)
  before any slow exporter is involved.

## Design consequence

Give quiet producers a route to visibility without another event. A useful
control is a [non-sliding first-row deadline](../tracing/driver-scheduling0.gpt62a.md#publication-distinguish-pressure-deadline-barrier-and-uncertainty).
On a trigger, try taking a bounded sample of each lane's published prefix
before expiring the incident. Report holes, busy lanes and overwritten history.
If a **complete request** is the goal, even that sample won't recover an
already evicted open; retain selected context by span identity or provide a
history lookup. Reserve space for continuing admission independently of
history and outstanding Arrow views. These are design proposals. The extra
flush above is an experimental control, not a suggestion to flush on migration.

**Reproduction basis:** Linux x86-64, CPUs 0 and 1, rustc 1.102.0-nightly
(`0d885462f`), offline debug build, working snapshot
`f9f3cfa4adc62e1e4ae7df9cabeb97911798a83a`, experiment tree
`f08cd651ec32db77f7d156f28907486e6a5f53eb`. The local probe is ignored
scratch: `cargo run --offline --manifest-path .test-agent/discovery/Cargo.toml`.
The input sequences and output checks above are sufficient to recreate it.
