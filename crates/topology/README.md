---
type: CrateGuide
title: trace-topology
description: Route lease grants by cache domain, resize consumer groups or drain on a local compio runtime.
resource: /crates/topology/README.md
status: current
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-26 }
sources:
  - { resource: 'opencode://ses_d53e97226ffewzqt4G4Nu3nLCd', title: Explain placement, lane ownership and cooperative I/O }
  - { resource: /crates/topology/src/placement.rs, title: CPU map and affinity }
  - { resource: /crates/topology/src/elastic.rs, title: Worker and flush lifecycle }
  - { resource: /crates/topology/src/compio_core.rs, title: Local endpoint and IPC drain }
---

# trace-topology

Control where a reader runs and which writers feed it. Use just the CPU
map, add a set of [Row pools](../lease/README.md) per zone, or run a
cooperative drain on a `compio` thread. If you only need a background
reader, start with [trace-driver](../driver/README.md).

## Route a sample through two zones

This example uses a synthetic map so it works without particular hardware.
Each lane owns a processor. Shutdown returns them grouped by zone.

```rust
use trace_lease::{Config, Processor, SpillSized};
use trace_topology::{ElasticConfig, ElasticZonePool, HardwareTopology,
                     RoutingMode, ZonalCursor, zonal_pool};

struct Tick;
impl SpillSized for Tick {}
#[derive(Default)]
struct Count(usize);
impl Processor<Tick> for Count {
    fn on_batch(&mut self, rows: &[Tick], _: &[u8]) { self.0 += rows.len(); }
}

fn main() {
    let map = HardwareTopology::synthetic_zones(8, 2);
    assert_eq!(map.zone_for_cpu(7), 1);
    let (tx, readers) = zonal_pool(map, 2, Config::fixed(2, 64, 0), RoutingMode::PinnedZone(1));
    let mut options = ElasticConfig::elastic(2);
    options.pin_to_zone = false;
    let workers = ElasticZonePool::spawn(tx.clone(), readers, options, |_, _| Count::default());
    let mut cursor = ZonalCursor::default();
    tx.emit_blocking(&mut cursor, Tick, &[]).unwrap();
    let counts = workers.try_shutdown_all().unwrap();
    assert_eq!(counts[1].iter().map(|c| c.0).sum::<usize>(), 1);
}
```

For `tracing`, [wire `ZonalTracingSubscriber` or `ZonalTracingLayer`](tests/topology_suite.rs#L834-L923)
instead of sending `Tick`. For Column, [select a tile pool with the map
alone](tests/topology_suite.rs#L145-L206).

## Placement, grants and order

[`HardwareTopology::discover_linux`](src/placement.rs#L189-L239) intersects
L3 sharing lists with allowed CPUs, using singleton groups if a cache list
is unavailable. It sets `numa_node` to zero. Use explicit `ZoneSpec`s for
known mappings; discovery alone doesn't establish NUMA-local allocation.

[`zonal_pool`](src/zonal.rs#L99-L126) allocates **one pool per lane per
zone**. In the example the initial budget is 2 × 2 × 2 = 8 blocks.
`GrantBoundaryRseq` samples the [CPU hint](../cpu-hint/README.md) when
choosing a grant, including [early spill rollover](tests/topology_suite.rs#L485-L539).
`StaticTls` reuses a thread-based selection; `PinnedZone` selects a route,
not OS affinity. A [zone or lane switch resets the inner cursor](src/zonal.rs#L295-L349).
Don't infer a global FIFO across workers. Carry sequence or span keys if
you need to reconstruct relationships.

## Changing parallelism without losing work

[`ElasticConfig`](src/elastic.rs#L62-L113) chooses fixed workers or a
range per zone. The pool creates lane state up front and changes which
lanes are active. Worker zero [adopts late work](src/elastic.rs#L548-L603)
from dormant lanes. Watch `zone_metrics` alongside throughput.
[`try_flush_all`](src/elastic.rs#L380-L455) waits for its own lane cuts
and callbacks; see [overlapping requests](tests/topology_suite.rs#L638-L706).
[`try_shutdown_all`](src/elastic.rs#L465-L518) closes all zones before joining.

## Cooperative I/O with `compio`

Enable the `compio` feature on `trace-topology`. The
[round-trip example in the suite](tests/compio_suite.rs#L63-L172) connects
a thread-local `!Send` endpoint and a cross-thread mailbox to one drain.
Keep the [`enter_compio_local_sink` guard](src/frontend.rs#L118-L144)
alive on the emitting thread. `try_emit_local` distinguishes missing binding,
full, closed and oversize. An async caller can [yield for capacity](src/compio_core.rs#L356-L418)
instead of blocking the thread that must drain.

The Arrow processor writes **framed Arrow IPC**, separate from the
[Lance WAL](../lance/README.md). `control.flush().await` reports covered
rows after frame writes. Request stop and await the drain task; [stop and
I/O failure](tests/compio_suite.rs#L661-L744) also resolve outstanding
flushes. [Read back the frames](src/compio_core.rs#L1390-L1428).

```sh
cargo test -p trace-topology --release --features compio --test compio_suite -- --test-threads=1
```

[All crates](../../README.md#workspace-crates) · [Migration and scale tests](tests/topology_suite.rs#L244-L373)
