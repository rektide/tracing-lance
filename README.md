---
type: ProjectGuide
title: tracing-lance
description: Capture Rust tracing events and span lifetimes in a local MemWAL, materialize a Lance table, and retire verified old WAL segments.
resource: /README.md
status: local-process-kill-qualified
generated: { by: 'model:openai/gpt-6.2-astra#xhigh', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_ddef207cfffe8OAl0jZktELvGq', title: Port MemWAL and implement the tracing layer, independent schedules and recovery tests }
  - { resource: /capture/README.md, title: Capture contract and end-to-end qualification }
  - { resource: /storage/memwal/README.md, title: Port receipt, storage contract and reproduction }
---

# tracing-lance

[`tracing-lance`](capture/README.md) is a `tracing_subscriber::Layer` for Rust applications. It queues selected events and span opens/closes for a local WAL writer. A separate worker periodically copies sealed batches to **`events.lance`**, an ordinary queryable Lance table. Cleanup runs on its own cadence and removes old WAL only after verifying the corresponding table rows. No global subscriber is installed.

```rust
use std::time::Duration;
use tracing_lance::{Config, start};
use tracing_subscriber::prelude::*;

// First time only: tracing_lance::initialize(&new_absolute_root, generation)?;
// Keep the same canonical root and independently configured UUID for restart.
let mut cfg = Config::new("my_app");
cfg.wal_flush_interval = Duration::from_millis(100);
cfg.table_write_interval = Duration::from_secs(10);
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

**Try it:** from this checkout on Linux, the [timed example](capture/examples/timed.rs) emits a span and event, reads the WAL, queries the table, then waits for retirement without emitting again:

```sh
umask 077
mkdir -p .test-agent/capture
demo=$(mktemp -d "$PWD/.test-agent/capture/demo.XXXXXX")
cargo +stable run --locked -p tracing-lance --example timed -- "$demo/root"
```

See the [capture and recovery contract](capture/README.md) for limits, defaults and process-kill evidence, and the [MemWAL port receipt](storage/memwal/README.md) for the lower-level conditional publication boundary.
