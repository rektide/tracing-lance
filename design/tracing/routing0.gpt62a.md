---
type: DesignProposal
title: Route journal records and tracing-lance diagnostics without feedback
description: Caller-side operation events, exact per-layer selectors, and a runnable offline composition witness.
resource: /design/tracing/routing0.gpt62a.md
status: proposed
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_dd674c30effekpNnE0EF2Xni6t', title: Link the reviewed design forward to the implemented routing guide }
  - { resource: 'opencode://ses_dd678bdcdffeQGcl1E2RmOQsRw', title: Design caller-side diagnostics and exercise shared and split routes against the upstream record emitter }
  - { resource: 'file:///home/rektide/src/journallogue/journal/emit/src/lib.rs', title: Journallogue v1 projection and public metadata selectors }
  - { resource: 'file:///home/rektide/src/journallogue/ingest/cli/README.md', title: Host composition and disclosure rules }
  - { resource: /capture/src/worker.rs, title: Target exclusions, FIFO barrier, progress and worker dispatch boundaries }
  - { resource: /capture/src/capture.rs, title: Admission limits and per-registry span extension }
  - { resource: /reader/src/lib.rs, title: Terminal error latch and zero-work idle return paths }
  - { resource: /capture/benches/README.md, title: Checked baselines and timed boundaries }
---

# Two kinds of observation, one routing decision

For current behavior and runnable examples, see the [implemented routing guide](../../capture/routing.md). This proposal preserves the original design and handoff.

At `5127c90f`, tracing-lance can **consume** an application's tracing events, but tells a scoped subscriber little about operating the capture or reading the result. Add one exact target for those **operations**. Keep the archive a terminal destination for selected input; emit operation results on the calling thread to an independent sink. One subscriber can handle both jobs. It need not send both kinds of event to the same place.

| Predicate on `tracing::Metadata` | Meaning |
| --- | --- |
| **R**: upstream `is_record(m)` | Event on exactly `journallogue::record`. At Journallogue `ebe33b31`, `emit_record` emits one root INFO `journal.record` per valid projected record, with `schema_version = 1`. Original journal `TARGET` becomes `producer_target`; `PRIORITY` is an optional field, not the Rust level. |
| **J**: upstream `is_diagnostic(m)` | Exactly `journallogue::diagnostic`, including spans. Distinct from R even if `producer_target` says `journallogue::diagnostic`. Projected historical span lifecycle fields on R are data, not live Rust spans. |
| **L** (new): `m.is_event() && m.target() == "tracing_lance::diagnostic"` | Root events describing the local capture or reader. Select neither backend instrumentation nor the existing legacy worker WARN target `tracing_lance`. |

Use `.with_filter(filter_fn(...))` **on each layer**. Selector strings are routing conventions for cooperating code, not authentication. No rewrite of a record's metadata, wrapping it in a diagnostic span, or forwarding a stored row back into tracing. The upstream record is a projection without the native cursor; `emit_record` returning `Ok` does not mean it reached a sink.

## What emits, and when

Add a non-default Cargo feature `diagnostics` independently to `tracing-lance` and `tracing-lance-reader`. Compile new callsites out unless enabled; use the existing `tracing` dependency. No change to `Config`, `ReaderOptions`, the CLI (including stdout/stderr), storage format or normal reader dependency graph. In both libraries expose the same documented target string as `DIAGNOSTIC_TARGET`; an equality test in the integration fixture is enough, no new conventions crate. Use `event!(name: ..., target: DIAGNOSTIC_TARGET, parent: None, ...)` with literal names and primitive typed fields:

| Public boundary | Emit once at the indicated point |
| --- | --- |
| `initialize` / `start` | `capture.initialize` / `capture.start` after result, DEBUG `outcome="ok"` or WARN `outcome="failed", error_code`. Startup success means recovery/validation and both spawns returned, not a new seal. |
| Explicit `flush` | `capture.flush` DEBUG `wal_ordinal` **after the reply**, WARN safe code on failure. A seal barrier covers enqueued input, not every tracing call and not the table. |
| Explicit snapshot / shutdown | Feature-only `Progress::emit_diagnostic(self)` emits one `capture.progress` INFO from an already-owned copy: `enqueued, dropped, wal_ordinal, table_ordinal, unmaterialized_bytes, retired_segment, maintenance_errors, wal_failed`. No change to `progress()` itself. `capture.shutdown` INFO after join with final counters on success, WARN code on error. No second event from `Drop`. A live sample isn't an atomic cut. |
| `Reader::open[_with_options]` | One `reader.open` DEBUG after validation with `mode="once"\|"follow"`, `start_kind="beginning"\|"after"\|"since"`, `cut_ordinal`. On refusal WARN only `error_code`; ordinary retryable `SourceBusy` stays silent. Instrument the common implementation once. |
| `Reader::poll` / `needs_poll` | `reader.failed` WARN `operation="poll"\|"probe", error_code` on transition to `self.failed=Some(_)` only. No event on repeated reads of that latch or non-latching invalid-runtime misuse. No per-row, page, gate retry, `AtTip`, `Done`, unchanged probe or idle timer events. |

Map errors exhaustively to static safe codes (reader's existing classifications; capture `invalid`, `busy`, `io`, `history`, `archive`, `stopped`, fixed WAL codes). No arguments, paths, IDs, tokens, timestamps from input, `Debug`/`Display` of errors or user data, `#[instrument]`, inherited parents or entered internal spans. An embedding app can time a call with its own independently filtered span. Do not capture or render its ambient fields as operational data. New telemetry uses already known results; no extra clock reads, scans, polling threads, wakeups, queue traffic or flushes. Enabled synchronous subscribers *can* delay returns; diagnostic delivery is never a receipt.

**Worker policy:** no copy of `get_default()` or `Span::current()` into the two `thread::spawn` closures, Tokio tasks or backend work. Do not instrument `Layer` callbacks, `Sink::offer/reject`, worker commits, or read-gate sections with L. Emit on the caller after internal critical sections, backend quiet scopes, barrier waits and joins; never call tracing with a backlog/tx/extension lock or reader gate held. `start` success necessarily retains the lifetime owner lock; no subscriber may synchronously drive/control that capture. Leave today's global-only-on-an-unscoped-worker behavior of the two maintenance WARNs, standalone MemWAL's own target, and existing reader/MemWAL backend suppression intact. L isn't a live per-error worker stream: call `control.progress().emit_diagnostic()` when an operator asks for health. A thread-local subscriber around **emission alone** cannot see earlier `start` or later `shutdown`; scope observers around the operations of interest. No library installs a global dispatch, logger, or exporter.

## Which streams can actually share a sink?

- **Shared external:** one event-consuming terminal layer with `R || L` (optionally `|| J`). **Split external:** one layer with R and a second with L (optionally `L || J`). Each sink must be authorized for the union of what reaches it. The default examples use events only and no ambient span formatting. Audit the embedding binary's `tracing/log` fallback, `log-always` mirroring, log bridges and other unfiltered layers; filters are not redaction. A file outside the watched inputs is a terminal sink. A journal being ingested, or stderr collected into that journal, is not.
- **Lance records + external diagnostics:** `start(..., Config::new("journallogue"))`; `registry().with(layer.with_filter(filter_fn(is_record))).with(ops.with_filter(filter_fn(is_l)))`. Scope/flush/drain normally. The internal selector is an application **root**, so `Config::new("journallogue::record")` is invalid. The outer exact predicate is essential; bare `journallogue` also admits subtargets and spans. `Projection::default()` fits the 16-declared-field cap at the inspected upstream revision **exactly**. Optional `journal_message` may be 4,096 bytes vs the layer's 1,024-byte string cap: an oversized selected row drops whole. Preserve bounds, check `dropped`; no general journal archival fidelity claim.
- **One Lance for R + J:** the same `Config` and *one* layer with `filter_fn(|m| is_record(m) || is_diagnostic(m))` admits upstream reader operations and projected journal records into a single ordered capture. Include J spans only when their initial fields are authorized; a diagnostic-only text sink may instead choose `J && m.is_event()`. R remains a root event. **One Lance for R + L, or an L-only capture: unsupported.** `.with_filter` cannot expand the capture's internal admission. Keep the backend namespace exclusions; do not alias L under `journallogue`, broaden to a wildcard, start a rival writer, or stack capture layers on one Registry (they share the `SpanKey` extension type). A second root is not permission to record worker diagnostics. If one combined destination including L is required, use the external union route.

These compositions are finite for finite input because there is no edge from a sink to an observed source. Exclude exporters that trace their own accepted traffic, re-emit read rows, re-enter a reader/control or wait for the worker producing their input. `tracing`'s synchronous reentrancy suppression cannot break a queued feedback loop or a cross-thread wait. Neither a scoped dispatch nor a root event guarantees process-wide silence: upstream pools, a host global logger, or a formatter consulting the *current* span can bypass the example's isolation.

## Executable routing witness

This small test runs **today** with the actual upstream emitter, no journal, systemd library, host logger or global subscriber. It models one proposed L callsite; proving that the *library* issues it is the build gate below. Two `fmt` layers write projected fields to separate private files, or one instance writes both to a single file. Substitute an event-consuming `tracing-*` layer at the same `.with_filter` site.

```rust
use std::{fs::{File, read_to_string}, path::PathBuf};
use journallogue_journal_emit::{Projection, emit_record, is_record};
use journallogue_journal_record::{Field, Record};
use tracing::{Level, Metadata};
use tracing_subscriber::{filter::filter_fn, fmt, prelude::*, registry};

const L: &str = "tracing_lance::diagnostic";
fn is_l(m: &Metadata<'_>) -> bool { m.is_event() && m.target() == L }
fn traffic() {
    let row = Record { cursor: "private".into(), boot_id: [0; 16], realtime_usec: 2,
        monotonic_usec: 1, fields: vec![Field { name: b"TARGET".to_vec(), value: L.as_bytes().to_vec() }] };
    let span = tracing::info_span!(target: "journallogue::record", "not_a_record", private = "omit");
    assert!(span.is_disabled());
    emit_record(&row, Projection::default()).unwrap(); // producer_target == L; still R
    tracing::event!(name: "capture.flush", target: L, parent: None, Level::DEBUG, wal_ordinal = 1u64);
    tracing::info!(target: "journallogue::record::other", private = "omit");
    tracing::info!(target: "tracing_lance::diagnostic::other", private = "omit");
}
fn main() -> std::io::Result<()> {
    let dir = PathBuf::from(std::env::args_os().nth(1).expect("new private output directory"));
    let file = |name| File::create_new(dir.join(name));
    let split = registry().with(fmt::layer().without_time().with_writer(file("records")?).with_filter(filter_fn(is_record)))
                          .with(fmt::layer().without_time().with_writer(file("ops")?).with_filter(filter_fn(is_l)));
    tracing::subscriber::with_default(split, traffic);
    let shared = registry().with(fmt::layer().without_time().with_writer(file("both")?)
                                .with_filter(filter_fn(|m| is_record(m) || is_l(m))));
    tracing::subscriber::with_default(shared, traffic);
    let records = read_to_string(dir.join("records"))?;
    let ops = read_to_string(dir.join("ops"))?;
    assert_eq!((records.lines().count(), ops.lines().count()), (1, 1));
    assert!(records.contains("journallogue::record") && records.contains("producer_target"));
    assert!(ops.contains("tracing_lance::diagnostic") && ops.contains("wal_ordinal=1"));
    assert_eq!(read_to_string(dir.join("both"))?, records + &ops);
    Ok(())
}
```

From this checkout with sibling `../journallogue` (or set `JL` to its absolute root), build only the two small, non-native upstream crates. All generated files stay in tracing-lance scratch:

```sh
umask 077
d=.test-agent/routing-witness
mkdir -p "$d/src"
echo 'Generated offline routing witness and private outputs for design/tracing/routing0.gpt62a.md.' > "$d/README.md"
JL=${JL:-$(cd ../journallogue && pwd -P)}
awk '/^```rust$/{on=1;next} /^```$/{on=0} on' design/tracing/routing0.gpt62a.md > "$d/src/main.rs"
cat > "$d/Cargo.toml" <<EOF
[workspace]
[package]
name = "routing-witness"
version = "0.0.0"
edition = "2024"
[dependencies]
journallogue-journal-emit = { path = "$JL/journal/emit" }
journallogue-journal-record = { path = "$JL/journal/record" }
tracing = { version = "=0.1.44", default-features = false, features = ["std"] }
tracing-subscriber = { version = "=0.3.23", default-features = false, features = ["fmt"] }
EOF
TMPDIR="$PWD/$d" cargo +stable run --manifest-path "$d/Cargo.toml" --quiet -- "$(mktemp -d "$PWD/$d/result.XXXXXX")"
```

## Build handoff and gates

1. Land caller events and safe-code mapping in capture/reader. Keep old APIs/default features; wrap results without changing early-return behavior or duplicating errors. Add an opt-in workspace `capture/examples/routing.rs` with `shared` (one external sink) and `split` (one actual filtered Lance + independent ops sink) modes. Run with `cargo +stable run --locked -p tracing-lance --example routing --features diagnostics,tracing-lance-reader/diagnostics -- split` or `-- shared`. Use private `TempDir`/canonical root, `Projection::default()`-shaped synthetic **root** record, then close the layer, flush, shutdown, read `Mode::Once`. No permanent sibling path, native systemd dependency, global subscriber, arbitrary remote sink, or benchmark changes. Use the real producer in the optional cross-check above.
2. Test the example's work, not its printed story: R has the right target/name/typed fields and no span links; L comes from actual flush/shutdown/open even with an enclosing private span; exact counts and full field allowlists, no secret. Assert sealed ordinal and replay exactly one R, no L/foreign/lookalike rows, zero drops. Exercise the R+J union separately (span open/close plus one root record). Confirm a deliberately oversized R is counted as dropped; schema growth is a compatibility tripwire. Unsubscribed/default run has the same storage results. Never treat `enqueued` as durability or require shutdown to materialize the table.
3. After idle follow reaches tip, repeated probes/full polls produce no L; a first latched source failure emits once. Check `report` from an owned snapshot while the source is active; run worker failure/recovery fixture under a thread-local recorder, no L emitted by either worker, `flush`/join still terminate under a subprocess timeout. No sleeps as ordering oracles. Preserve exact CLI JSONL/exit tests and the existing no-archive-observation probe tests. Require fmt, locked all-target Clippy and workspace Nextest both default and feature-enabled; check reader/CLI normal dependency trees. Smoke the [five unchanged workloads](../../capture/benches/README.md) with default features and `TRACING_LANCE_PERF` unset. Preserve workload IDs, timers, snapshot placement and exact row oracles; report subscriber-on overhead separately if measured.
