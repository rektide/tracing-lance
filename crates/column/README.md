---
type: CrateGuide
title: trace-column
description: Collect tracing fields directly into CPU-local column buffers and return tile capacity safely.
resource: /crates/column/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Demonstrate the streaming and retained-array paths }
  - { resource: /crates/column/src/pool.rs, title: Writer slots and tile credits }
  - { resource: /crates/column/src/convert.rs, title: Conversion and detachment }
  - { resource: /crates/column/tests/column_suite.rs, title: Ownership and projection controls }
---

# trace-column

If the first thing your reader does is build columns, write them once on
the producer. A **tile** holds up to 1,024 observations in parallel arrays.
A reader can turn a published tile into an Arrow batch without copying its
payload. The trade: writers participate in field projection, and the pool
can't reuse a tile until the last view lets go.

## Send `tracing` events to an Arrow callback

```rust
use trace_column::{DeliveryPolicy, SoaTilePool, SoaTracingSubscriber, spawn_arrow_consumer};
use trace_event::{Clock, InstantClock};

fn main() {
    let clock = InstantClock::new();
    let pool = SoaTilePool::for_host(2, 8, DeliveryPolicy::Authoritative);
    let worker = spawn_arrow_consumer(pool.clone(), clock.calibration().unwrap(), |batch| {
        println!("{} rows, {} columns", batch.num_rows(), batch.num_columns());
    });
    let sub = SoaTracingSubscriber::new(pool.clone(), clock, false);
    tracing::subscriber::with_default(sub, || {
        tracing::info!(status = 503_u64, route = "/orders", retries = 2_i64);
    });
    pool.flush_and_close();
    assert_eq!(worker.join().unwrap().total_rows, 1);
    assert_eq!(pool.dropped_events(), 0);
}
```

`for_host(2, 8, …)` starts with two shared tiles and permits eight total,
not eight per CPU. The [default projection](src/pool.rs#L250-L253)
includes `status`, `latency_us`, `ok`, `route` and `user`. `retries` travels
in [typed `extra`](../arrow/README.md#how-to-read-a-batch). `false` skips
debug rendering. To keep existing layers use [SoaTracingLayer](tests/column_suite.rs#L286-L321);
for native code see [SoaWeaveSpan and direct emission](tests/column_suite.rs#L604-L684).

## Where is my last row?

[`emit_row`](src/pool.rs#L2459-L2508) uses a [CPU hint](../cpu-hint/README.md)
to find a slot, leasing a tile only when needed. A busy slot can
[use a spare](src/pool.rs#L2565-L2622). Rows become reader-visible on
publication, not on each callback. Row count and [variable-width buffer
pressure](src/pool.rs#L1073-L1078) can both end a tile.

- For a live, sparse feed, arrange regular [`rotate_aged_tiles`](src/pool.rs#L2217-L2234)
  calls. The [simple worker](src/convert.rs#L609-L636) waits for published
  tiles; it doesn't run that timer. For immediate access to quiet writers
  consider [Row](../lease/README.md).
- [`flush_all`](src/pool.rs#L2253-L2278) publishes partial tiles, leaving
  admission open. It doesn't wait for the callback. Stop producers, call
  [`flush_and_close`](src/pool.rs#L2279-L2348), then join the worker.
  [Abort](tests/column_suite.rs#L1454-L1514) wakes blocked writers on failure.

## Who owns the bytes?

Run `cargo run -p trace-column --example tiles` from the repository root.
[This single-tile example](examples/tiles.rs) keeps just `status` after
dropping the batch. Writable tiles go from **0 to 1** only when that
array drops. A detached copy still reads `503`.

1. [`try_convert`](src/convert.rs#L170-L208) checks pool identity before
   interpreting dictionary IDs, converts timestamps to monotonic ns with
   the supplied calibration and freezes the tile. Set `with_capture_run_id`
   on a custom converter to preserve a shared run on the schema.
2. [Buffer projection](src/zero_copy.rs#L1-L50) derives the slice from
   the same owner the Arrow buffer retains. Cloning or slicing may extend
   the tile's lifetime. See [the recycle test](tests/column_suite.rs#L457-L538).
3. Budget for active writers, ready tiles, conversion, retained history
   **and downstream views**. A capped writer that waits on the very tile
   its sink is holding cannot make progress. Use [headroom-aware taps](src/convert.rs#L561-L591)
   for optional readers. For a retaining sink [detach](src/convert.rs#L506-L523)
   and release the original references. [Lance](../lance/README.md#streaming-or-retaining)
   has helpers for this case.

## Decide what survives projection

Use [`with_columns`](src/pool.rs#L1599-L1633) with `SoaColumnSpec` for
another schema, or [envelope_only](tests/column_suite.rs#L323-L357)
to promote nothing. The [envelope](src/convert.rs#L38-L62) differs from
Row: promoted strings are UTF-8, and `origin_thread` is available to the
application. Match fields by name and type, not ordinal.

| [Policy](src/frontends.rs#L482-L548) | Default | Opt-in change |
|---|---|---|
| Unknown and mismatched fields | `LosslessTypedExtra` | `DropUnknowns` omits payload extras but [keeps follows-from edges](tests/column_suite.rs#L1762-L1810). |
| Integer promotion | `StrictInts` | `WidenNonNegativeI64` permits nonnegative signed values in unsigned columns. |
| Byte fields | `CaptureBytes` | `DropBytes` omits them. |

These choices are independent of `Observability` (shed) versus `Authoritative`
(wait for capacity) and of [capped versus uncapped growth](src/pool.rs#L159-L176).

[All crates](../../README.md#workspace-crates) · [Record only incidents](../flight-recorder/README.md) · [Repeated key tests](tests/column_suite.rs#L2315-L2362)
