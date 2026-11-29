---
type: ProjectGuide
title: tracing-lance
description: Capture Rust tracing events and span lifetimes in a local MemWAL, materialize a Lance table, and retire verified old WAL segments.
resource: /README.md
status: local-process-kill-qualified
generated: { by: 'model:openai/gpt-6.2-astra#xhigh', at: 2026-11-28 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_dd674c30effekpNnE0EF2Xni6t', title: Point users to opt-in diagnostics and the benchmark's hardware counter modes }
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Connect reader users to the timeline experiment collection }
  - { resource: 'opencode://ses_dd6bdc959ffed4D7a2PfGlAOLW', title: Locate the checked local Criterion benchmarks and Cargo workflow }
  - { resource: 'opencode://ses_ddef207cfffe8OAl0jZktELvGq', title: Port MemWAL and implement the tracing layer, independent schedules and recovery tests }
  - { resource: 'opencode://ses_de8eae350ffelJDroAHGGr9FHe', title: Document the table cadence and link the implemented live reader and its handoff }
  - { resource: /capture/README.md, title: Capture contract and end-to-end qualification }
  - { resource: /storage/memwal/README.md, title: Port receipt, storage contract and reproduction }
  - { resource: /reader/README.md, title: Read-only library, tail command and exact resume contract }
  - { resource: /design/reader/handoff0.gpt62s.md, title: Reader handoff, watcher proposal and follow-up experiments }
---

# tracing-lance

[`tracing-lance`](capture/README.md) is a `tracing_subscriber::Layer` for Rust applications. It queues selected events and span opens/closes for a local WAL writer. A separate worker periodically copies sealed batches to **`events.lance`**, an ordinary queryable Lance table. Cleanup runs on its own cadence and removes old WAL only after verifying the corresponding table rows. No global subscriber is installed.

The [local timeline implementation RFC](design/timeline/implementation0.gpt62a.md) proposes a queryable SQLite consumer and a [four-wave build roadmap](design/timeline/implementation0.gpt62a.md#delivery-waves). The [reader and timeline experiments](experiments/README.md) supply the evidence on crash recovery, backpressure, latency through commit, and lost replies.

```rust
use std::time::Duration;
use tracing_lance::{Config, start};
use tracing_subscriber::prelude::*;

// First time only: tracing_lance::initialize(&new_absolute_root, generation)?;
// Keep the same canonical root and independently configured UUID for restart.
let mut cfg = Config::new("my_app");
cfg.wal_flush_interval = Duration::from_millis(100);
cfg.table_write_interval = Duration::from_secs(300);
cfg.table_write_bytes = Some(64 * 1024 * 1024);
cfg.cleanup_interval = Duration::from_secs(60);
cfg.wal_retention = Duration::from_secs(3600);
let (layer, control) = start(&root, generation, cfg)?;
tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
    tracing::info!(target: "my_app", message = "job finished", job = 7_u64);
});
let wal_ordinal = control.flush()?; // Enqueued rows through this barrier are sealed.
let progress = control.shutdown()?; // A table backlog stays recoverable on disk.
```

Use an explicit string field (`message = "..."`) for stored message text. The layer doesn't invoke user `Debug`/`Display` formatters: `?value`, `%value` and `format_args!` messages store an omission marker. A tracing call is not a durability receipt; inspect `dropped`, use `flush()` for a WAL barrier, and check `table_ordinal` for materialization.

By default, a table write pass starts after five minutes or at 64 MiB of sealed, not-yet-materialized WAL payload, whichever comes first. The timer restarts when the pass finishes. Set `table_write_bytes = None` to use only the timer. This threshold does not cap WAL storage. Each segment append adds data files and a manifest version without rewriting existing table data; changing the cadence does not combine those appends.

**Try it:** from this checkout on Linux, the [timed example](capture/examples/timed.rs) emits a span and event, reads the WAL, queries the table, then waits for retirement without emitting again:

```sh
umask 077
mkdir -p .test-agent/capture
demo=$(mktemp -d "$PWD/.test-agent/capture/demo.XXXXXX")
cargo +stable run --locked -p tracing-lance --example timed -- "$demo/root"
```

See the [capture and recovery contract](capture/README.md) for limits, defaults and process-kill evidence, and the [MemWAL port receipt](storage/memwal/README.md) for the lower-level conditional publication boundary.

To observe capture or reader operations in a separate sink, opt into [caller-side diagnostics and exact routing](capture/routing.md). The offline example shows shared and separate outputs for Journallogue-shaped records and local diagnostics, as well as a Lance records-only route.

## Replay or follow a capture

Use the read-only `tracing-lance-reader` library or the [`tracing-lance tail` command](reader/README.md#command). They follow sealed rows across the table and WAL by generation and ordinal. Use `--since` for a captured-time starting point, `--after` for exact restart, and `--once` for a fixed opening cut. Follow polls today; the [reader handoff](design/reader/handoff0.gpt62s.md) explains the proposed file-watch backend and what to build next.

## Measure local capture and replay

The [Criterion `local_io` suite](capture/benches/README.md) measures caller time, the WAL reply, and exact resume from retained or retired segments. It checks the work in optimized builds and is separate from the [latency experiment through SQLite commit](experiments/timeline-latency/README.md).

On supported Linux hosts, set `TRACING_LANCE_PERF=instructions` or `TRACING_LANCE_PERF=cycles` to [count user-space hardware events](capture/benches/README.md#count-user-space-instructions-or-cycles) instead of wall time.
