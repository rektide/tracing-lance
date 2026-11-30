---
type: ProjectGuide
title: tracing-lance
description: Capture Rust tracing events and span lifetimes in a local MemWAL, materialize a Lance table, and retire verified old WAL segments.
resource: /README.md
status: local-process-kill-qualified
generated: { by: 'model:openai/gpt-6.2-astra#xhigh', at: 2026-11-28 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd4a15b53ffemKY40kEVLtp9rl', title: Link the quickstart to default opaque-field rendering, strict mode and per-capture overrides }
  - { resource: 'opencode://ses_dd63c926affe0GYw36xowfNPcA', title: Clarify target selection and the WAL barrier, and verify the quickstart with independent message and typed field capture }
  - { resource: 'opencode://ses_dd674c30effekpNnE0EF2Xni6t', title: Point users to opt-in diagnostics and the benchmark's hardware counter modes }
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Connect reader users to the timeline experiment collection }
  - { resource: 'opencode://ses_dd6bdc959ffed4D7a2PfGlAOLW', title: Locate the checked local Criterion benchmarks and Cargo workflow }
  - { resource: 'opencode://ses_ddef207cfffe8OAl0jZktELvGq', title: Port MemWAL and implement the tracing layer, independent schedules and recovery tests }
  - { resource: 'opencode://ses_de8eae350ffelJDroAHGGr9FHe', title: Document the table cadence and link the implemented live reader and its handoff }
  - { resource: /capture/README.md, title: Capture contract and end-to-end qualification }
  - { resource: /storage/memwal/README.md, title: Port receipt, storage contract and reproduction }
  - { resource: /reader/README.md, title: Read-only library, tail command and exact resume contract }
  - { resource: /design/reader/handoff0.gpt62s.md, title: Reader handoff, watcher proposal and follow-up experiments }
  - { resource: /design/tracing/api-peers0.gpt62a.md, title: Comparison that motivated clearer capture calls and a readback-first quickstart }
---

# tracing-lance

[`tracing-lance`](capture/README.md) is a `tracing_subscriber::Layer` for Rust applications. It queues selected events and span opens, updates, and closes for a local WAL writer. A separate worker periodically copies sealed batches to **`events.lance`**, an ordinary queryable Lance table. Cleanup runs on its own cadence and removes old WAL only after verifying the corresponding table rows. No global subscriber is installed.

## Quickstart

**Provision once.** Choose a new canonical absolute path under a private, operator-controlled directory and a fresh non-nil `uuid::Uuid`. Save the root and generation in operator configuration; pass those configured values to every writer and reader, including after restart. On a blocking thread outside Tokio:

```rust
tracing_lance::initialize(&root, generation)?;
```

**Capture on each run.** On a blocking thread outside Tokio, `start` checks the expected generation of the initialized root, takes ownership and recovers history. The application installs the returned layer on its subscriber. Here `with_default` applies only to the current thread, and `my_app` selects that target and `my_app::…`:

```rust
use tracing_lance::{Config, start};
use tracing_subscriber::prelude::*;

let (layer, control) = start(&root, generation, Config::for_target_root("my_app"))?;
tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
    let job = 7_u64;
    tracing::info!(target: "my_app", job, "finished job {job}");
});
let wal_ordinal = control.flush_wal()?;
let progress = control.shutdown()?; // A table backlog stays recoverable on disk.
```

The message renders as text by default. The separate `job` field stays numeric; `{job}` alone would not create that field. Capture also renders opaque fields such as `%err` and `?details` on events and spans, with a 1,024-byte output cap per field. [Override formatting for one capture](capture/README.md#opaque-and-typed-fields) with `Config::with_opaque_field_formatter`, or set `config.message_mode = tracing_lance::MessageMode::Strict` before `start` to avoid running application formatters in capture.

A tracing call is not a durability receipt: check `progress.dropped` and [`progress.drop_reasons`](capture/README.md#why-rows-were-dropped). The blocking `flush_wal()` seals rows enqueued before its FIFO barrier; neither it nor `shutdown()` forces a table write. Check `progress.table_ordinal` for verified table progress.

**Read the event.** Run the [complete example](capture/examples/quickstart.rs) from a disk-backed Linux checkout. It creates a fresh history, captures the event, then opens `Reader::open(&root, generation, Start::Beginning, Mode::Once)` outside Tokio. The reader works even when `events.lance` is behind:

```sh
umask 077
mkdir -p .test-agent/capture
demo=$(mktemp -d "$(pwd -P)/.test-agent/capture/quickstart.XXXXXX")
TMPDIR="$demo" cargo +stable run --locked -p tracing-lance --example quickstart -- "$demo/root"
```

```text
wal_ordinal=1 table_ordinal=0
1 event my_app [["message","finished job 7"],["job",7]]
```

To [resume later](reader/README.md#library), save `record.token()` only after your sink accepts that row and all earlier selected rows, then reopen with `Start::After(token)`. The producer's WAL ordinal is not that acceptance checkpoint.

By default, a table write pass starts after five minutes or at 64 MiB of sealed, not-yet-materialized WAL payload, whichever comes first. This is a trigger, not a cap on WAL size. The [timed example](capture/examples/timed.rs) demonstrates the separate schedules by reading the WAL, querying the table, then waiting for retirement without emitting again.

See the [capture and recovery contract](capture/README.md) for limits, defaults and process-kill evidence, and the [MemWAL port receipt](storage/memwal/README.md) for the lower-level conditional publication boundary.

To observe capture or reader operations in a separate sink, opt into [caller-side diagnostics and exact routing](capture/routing.md). The offline example shows shared and separate outputs for Journallogue-shaped records and local diagnostics, as well as a Lance records-only route.

## Replay or follow a capture

Use the read-only `tracing-lance-reader` library or the [`tracing-lance tail` command](reader/README.md#command). They follow sealed rows directly from MemWAL before archival and replay retired rows from Lance by generation and ordinal. Use `--since` for a captured-time starting point, `--after` for exact restart, and `--once` for a fixed opening cut. Follow polls today.

The [multi-producer implementation design](design/tracing/native-capture0.gpt62a.md) targets one native Lance dataset with a shard per producer. Its proposed [tail bookmark](design/tracing/native-capture0.gpt62a.md#archive-catch-up-and-live-handoff) tracks one sequence per producer across the archive and live WAL. The current single-owner reader above uses a global ordinal. **SQLite is excluded from the product.** Its presence in the [consumer experiments](experiments/README.md) is confined to test fixtures.

## Measure local capture and replay

The [Criterion `local_io` suite](capture/benches/README.md) measures caller time, the WAL reply, and exact resume from retained or retired segments. It checks the work in optimized builds and is separate from the [latency experiment through SQLite commit](experiments/timeline-latency/README.md).

On supported Linux hosts, set `TRACING_LANCE_PERF=instructions` or `TRACING_LANCE_PERF=cycles` to [count user-space hardware events](capture/benches/README.md#count-user-space-instructions-or-cycles) instead of wall time.
