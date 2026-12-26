---
type: CrateGuide
title: trace-lease
description: Move ordered rows and their variable-length bytes from many writers to one reader.
resource: /crates/lease/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Explain grants, finite cuts and shutdown }
  - { resource: /crates/lease/src/lib.rs, title: Pool and reader }
  - { resource: /crates/lease/src/tap.rs, title: Optional copies }
---

# trace-lease

Give many producers short leases on ring buffers. One reader processes
**borrowed slices**, including rows in a block the writer hasn't finished.
A thread can emit one row and park without making the reader wait for its
next row. The payload is yours; this crate knows nothing about `tracing`.

## Send a row with a variable-length body

```rust
use trace_lease::{Config, Cursor, SpillSized, pool};

#[derive(Debug)]
struct Packet { bytes: usize }
impl SpillSized for Packet {
    fn spill_bytes(&self) -> usize { self.bytes }
}

fn main() {
    let (tx, mut rx) = pool(Config::fixed(2, 64, 4096));
    let mut stream = Cursor::default();
    tx.offer(&mut stream, Packet { bytes: 4 }, b"ping").unwrap();

    let n = rx.cut().drain_all(32, &mut |rows: &[Packet], bytes: &[u8]| {
        assert_eq!(rows[0].bytes, bytes.len());
        assert_eq!(bytes, b"ping");
    });
    assert_eq!(n, 1);
    tx.close();
    assert!(rx.try_seal()); // This example has no concurrent offers.
}
```

`fixed(2, 64, 4096)` gives each of two blocks 64 slots and 4 KiB of
spill. For fixed-size data use `impl SpillSized for Packet {}`, set the
spill capacity to zero and pass `&[]`. Otherwise **the declared length must
match the supplied bytes**. In a multi-row callback, advance a byte offset
by each row's length. [Processor and FanOut](src/lib.rs#L85-L140) work on
the slices before the reader releases them.

## Pick what happens under pressure

| Call | On refusal |
|---|---|
| [`offer`](src/lib.rs#L741-L786) | Returns `(Refusal, T)` so you can retry or reroute the original value. Keep its spill alongside it. |
| [`try_emit`](src/lib.rs#L886-L893) | Returns the reason and drops the value. Count it if coverage matters. |
| [`emit_blocking`](src/lib.rs#L895-L926) | Retries contention and waits for credit. Closed pools, mismatched cursors and oversized spill still fail. The reader needs an independent way to run. |

[`growable(initial, max, depth, spill)`](src/lib.rs#L142-L196) adds blocks on
demand. `with_uncapped_blocks()` removes the configured ceiling; allocation
and the [block ID space](src/lib.rs#L46-L63) are still finite. Neither setting
enlarges a single block's spill ring. Size for the largest row as well as the burst.

## How order survives reuse

- Keep a [non-cloneable cursor](src/lib.rs#L199-L211) per ordered stream.
  You can move it to a new thread. A [new grant](src/lib.rs#L815-L884)
  links to the previous block **and its generation**. That distinction
  matters when a block number has already been recycled. Separate cursors
  have no shared FIFO order.
- [`sweep_active`](src/lib.rs#L1074-L1165) makes incremental progress.
  [`cut`](src/lib.rs#L1166-L1262) snapshots work, including predecessors
  needed to drain it. [`drain_all`](src/lib.rs#L1307-L1392) finishes that
  finite set and calls `on_flush` even as writers continue. See the
  [rollover during a cut](src/lib.rs#L1522-L1579) and
  [spill filling before slots](src/lib.rs#L2071-L2134).
- `close` stops admission; [`try_seal`](src/lib.rs#L1264-L1295) fences
  outstanding writers. Drain the remaining rows after sealing. Dropping
  an unsealed reader [signals abort](src/lib.rs#L2194-L2265).
  [trace-driver](../driver/README.md) handles this sequence for a live pool.

## One stream, two consumers

`FanOut` calls both processors synchronously. If a slow diagnostic tool
must be optional, [`non_blocking_tap(required, capacity)`](src/tap.rs#L254-L305)
runs the required processor first and copies accepted rows **and spill**
into recycled buffers. Queued and checked-out batches both spend capacity;
drop the lease to return it. Compare the [stalled receiver](src/tap.rs#L671-L745)
with [sharing an already built Arrow batch](../arrow/README.md#optional-readers).

[All crates](../../README.md#workspace-crates) · [Event payload](../event/README.md) · [Sharding](src/lib.rs#L1407-L1458)
