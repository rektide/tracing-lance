---
type: ProjectGuide
title: Route journal records and tracing-lance diagnostics
description: Opt-in caller events, exact per-layer selectors, and terminal sink examples that do not feed the capture.
resource: /capture/routing.md
status: implemented
generated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-29 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd4a15b53ffemKY40kEVLtp9rl', title: Distinguish opaque-field formatting from routing and typed journal message admission }
  - { resource: 'opencode://ses_dd63c926affe0GYw36xowfNPcA', title: Update capture API names and add classified drop counters without changing diagnostic routing }
  - { resource: 'opencode://ses_dd674c30effekpNnE0EF2Xni6t', title: Qualify diagnostic and record routing, resolve the field-limit test, and clarify startup lock lifetime }
  - { resource: /design/tracing/routing0.gpt62a.md, title: Routing design, worker boundary and build handoff }
  - { resource: 'https://github.com/rektide/journallogue/blob/ebe33b313619da06023073c25f4f38dbaeae15bc/journal/emit/src/lib.rs', title: Journallogue v1 projection and selectors }
---

# Route journal records and tracing-lance diagnostics

Capture selects **input** to archive. Local diagnostics describe **operations on** that archive. Turn on `diagnostics` for `tracing-lance`, `tracing-lance-reader`, or both as needed; neither crate enables the other's feature. Both export `DIAGNOSTIC_TARGET`, the exact string `tracing_lance::diagnostic`. No library installs a subscriber, logger or exporter.

## Operation events

Events have an explicit root parent and carry only the primitive fields below. Dispatch is synchronous on the **calling thread**, after the operation's internal critical sections, barrier wait or joins. Scope the subscriber around the operations of interest, not just around input emission. The subscriber can delay the return; telemetry is not a second receipt. Never synchronously drive a reader or control from its subscriber. A successful `start` still holds the lifetime owner lock. Even a failed `start` does not guarantee immediate release: if the maintenance thread fails to spawn after the WAL thread started, the WAL thread can retain the lock until it exits. Do not wait for ownership or retry startup inside the subscriber.

| Call | Event name and fields |
| --- | --- |
| `initialize`, `start` | `capture.initialize`, `capture.start`: DEBUG `outcome="ok"` or WARN `outcome="failed"`, `error_code`. Successful start means validation/recovery and the worker spawns returned, not that a new seal was written. |
| `Control::flush_wal` | `capture.flush`: DEBUG `wal_ordinal` after the reply, or WARN `error_code`. The barrier covers previously enqueued input, not all tracing calls or table materialization. |
| `Progress::emit_diagnostic` | `capture.progress`: INFO `enqueued`, `dropped`, `wal_ordinal`, `table_ordinal`, `unmaterialized_bytes`, `retired_segment`, `maintenance_errors`, `wal_failed`, plus `dropped_queue_full`, `dropped_contended`, `dropped_payload`, `dropped_unavailable`, `dropped_clock`. `control.progress().emit_diagnostic()` reports an owned sample, not an atomic cut. Sampling alone is silent. |
| `Control::shutdown` | `capture.shutdown`: INFO the same counters after both joins, or WARN `error_code`. Implicit `Drop` emits nothing. |
| `Reader::open` / `open_with_options` | `reader.open`: DEBUG `mode` (`once`/`follow`), `start_kind` (`beginning`/`after`/`since`), `cut_ordinal` (validated opening cut), or WARN `error_code`. Retryable `SourceBusy` is silent. |
| `Reader::poll` / `needs_poll` | `reader.failed`: WARN `operation` (`poll`/`probe`) and `error_code` only when the handle first latches a failure. No repeated warnings, non-latching runtime-refusal events, rows, page progress, idle or gate retry events. |

Error codes are fixed labels (the [reader's safe classifications](../reader/README.md#what-authorizes-a-read), or capture's `invalid`, `busy`, `io`, `history`, `archive`, `stopped` and MemWAL's fixed codes). The events don't include arguments, errors formatted as text, paths, source IDs, tokens, input timestamps or ambient span fields. A formatter that consults the **current** span can still disclose its fields; choose an event-only sink that doesn't do this. New events do not track worker activity: inspect an explicit sample for maintenance health. The existing maintenance warnings on `tracing_lance` are not part of this stream.

The 13 snapshot fields are primitive values; the [drop counters](README.md#why-rows-were-dropped) add context to `dropped` without emitting individual rejection events.

## Choose a route per layer

Apply `.with_filter(filter_fn(predicate))` **to each layer**. The predicates below are routing conventions, not authentication or redaction.

| Predicate | Filter |
| --- | --- |
| R: Journallogue record | Upstream `is_record`: `m.is_event() && m.target() == "journallogue::record"`. `emit_record` projects `journal.record` as a root INFO event; `producer_target` is a field, not its metadata target. `journal_priority` does not set its Rust level. |
| J: Journallogue diagnostics | Upstream `is_diagnostic`: `m.target() == "journallogue::diagnostic"`. This selects spans too; add `m.is_event()` for an event-only outlet. Historical span fields on projected records are data, not live spans. |
| L: tracing-lance diagnostics | `m.is_event() && m.target() == tracing_lance::DIAGNOSTIC_TARGET`. This excludes legacy worker warnings, backend events and lookalike targets. |

- **Shared external sink:** attach one terminal layer filtered to `R || L`. **Separate external sinks:** filter one layer to R and another to L. Include J only where that sink is authorized for it. The checked example uses private files and formats event fields, not ambient spans.
- **Lance records + external diagnostics:** use `Config::for_target_root("journallogue")` and attach `capture.with_filter(filter_fn(is_record))` plus an independent sink filtered to L. `Config` takes an application root, not `journallogue::record`; bare `journallogue` also admits subtargets and spans, so the per-layer exact filter is essential.
- **One Lance for R + J:** use one capture layer with the same root and an outer `R || J` filter. Authorize the initial fields on J spans before selecting them. **L is not supported as capture input.** An outer filter cannot broaden internal admission. Don't route around the reserved backend namespaces, rewrite diagnostics as records, add another writer, or stack capture layers on one registry. To combine R and L in one destination, use an external sink.

Use terminal sinks outside the watched inputs. A journal being ingested, stderr collected into that journal, and an exporter that traces its own accepted traffic are not terminal sinks. Do not replay stored rows into tracing or let a sink wait on its input worker. Audit any other layers, host log bridges, and resolved `tracing/log` fallback or `tracing/log-always` features, which can route outside these filters. A scoped subscriber and root events do not guarantee process-wide silence, particularly for upstream worker pools.

At the inspected upstream revision, the default v1 projection declares exactly 16 fields, the existing capture cap, even when optional values are absent. An opt-in `journal_message` can be 4,096 bytes, greater than capture's 1,024-byte string cap: the selected row drops whole. This projection uses a typed string, not an [opaque field](README.md#opaque-and-typed-fields), so a capture formatter cannot replace it or change its admission limit. Keep the bounds and check `dropped`. `emit_record` returning `Ok` does not mean a sink received anything, and projection omits the native cursor; this is not a faithful archive of an arbitrary journal.

## Run the offline example

Use a disk-backed checkout on Linux. The [routing example](examples/routing.rs) creates a private canonical `TempDir` under the ignored `.test-agent/routing/` and cleans up on normal exit. It needs no sibling checkout, journal access, native systemd library or global dispatch.

```sh
umask 077
mkdir -p .test-agent/routing
export TMPDIR="$PWD/.test-agent/routing"
for mode in shared external-split split; do
  cargo +stable run --locked -p tracing-lance --example routing \
    --features diagnostics,tracing-lance-reader/diagnostics -- "$mode"
done
```

`shared` prints one combined terminal file; `external-split` prints a record file and a separate operations file. Neither archives rows. `split` prints operations separately and replays one root `journal.record` from a real source after seal and shutdown, with `sealed=1, dropped=0, replayed=1`. The inputs deliberately use a spoofed `producer_target="journallogue::diagnostic"` and an enclosing private span. The replay is displayed as example output only, not sent back through tracing. The [routing tests](tests/routing.rs) check fields, events and rows, including the R + J span path, rejection at 17 declared fields, and a separate oversized-message drop.

The synthetic example keeps the workspace independent of Journallogue. A separate offline check at upstream `ebe33b31` used the actual `emit_record` and `is_record`, with only upstream's `journal-emit` and `journal-record` crates. It sealed and replayed two supported records, including a `producer_target` equal to the local diagnostic target that still replayed under `journallogue::record`. An opt-in 1,025-byte message counted as one whole-row drop. This checks that revision's projection and routing, not host journal ingest or delivery to production sinks.
