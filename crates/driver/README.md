---
type: CrateGuide
title: trace-driver
description: Drain lease pools on background threads and interpret flush and shutdown results.
resource: /crates/driver/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Document driver lifecycle and wait policy }
  - { resource: /crates/driver/src/lib.rs, title: Worker loop and tickets }
---

# trace-driver

Move a [lease reader](../lease/README.md) and its processor onto an OS
thread. The worker owns the mutable processor, so a running total needs
neither shared state nor an atomic increment on each producer.

## Recover the processor at shutdown

```rust
use trace_driver::{DriverHandle, ParkedWake};
use trace_lease::{Config, Cursor, Processor, SpillSized, pool};

struct Bytes(u64);
impl SpillSized for Bytes {}
struct Total(u64);
impl Processor<Bytes> for Total {
    fn on_batch(&mut self, rows: &[Bytes], _: &[u8]) {
        self.0 += rows.iter().map(|r| r.0).sum::<u64>();
    }
}

fn main() {
    let (tx, rx) = pool(Config::fixed(2, 64, 0));
    let worker = DriverHandle::spawn(rx, Total(0), ParkedWake::default(), 32);
    let mut cursor = Cursor::default();
    for bytes in [40, 2] {
        tx.emit_blocking(&mut cursor, Bytes(bytes), &[]).unwrap();
    }
    let total = worker.try_shutdown().unwrap();
    assert_eq!(total.0, 42);
    assert!(tx.is_sealed());
}
```

The last argument to [`spawn`](src/lib.rs#L294-L381) is the sweep quantum:
how many rows to take per block in a turn. A processor such as
[ArrowProcessor](../arrow/README.md) chooses its own output batch size.
Keep expensive work off the worker unless you want it to regulate capture.

## Why did my flush report zero?

[`try_flush`](src/lib.rs#L394-L447) asks the worker to take a finite cut,
drain it, and call `on_flush`. The worker may already have delivered every
row by the time it handles the request. **Zero rows drained by the cut is
compatible with a full batch being published by `on_flush`.** Check processor
totals or a storage receipt for those different questions.

`begin_flush()` returns a [ticket](src/lib.rs#L235-L280) immediately;
`try_wait()` **blocks** and returns a `Result`. Issue several tickets before
waiting to overlap independent flushes. `try_shutdown()` closes admission,
seals and drains the reader, flushes, joins, and returns the processor. A
processor panic [fails waiting callers](src/lib.rs#L756-L813). The shorter
`flush()` and `shutdown()` forms panic on driver failure.

## Idle latency and parallelism

- [`FixedPoll`, `AdaptiveBackoff`, `ParkedWake`](src/lib.rs#L19-L114) trade
  idle CPU for wake latency. Parked wake defaults to 16 spins then a park
  of up to 5 ms. `on_idle` runs after non-spinning waits. An age-based
  flush needs the worker to check the clock; tune the wait as well as the age.
- Use [`ShardedDriver`](src/lib.rs#L485-L591) for one processor per reader.
  [Flush requests overlap](src/lib.rs#L695-L742) and shutdown closes all
  pools before joining the first. Merge the returned processors' results;
  sharding doesn't give a single observation order.

[All crates](../../README.md#workspace-crates) · [Sharded tracing example](../arrow/tests/end_to_end.rs#L179-L237) · [Elastic workers](../topology/README.md)
