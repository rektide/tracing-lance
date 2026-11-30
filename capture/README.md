# Native capture

Provision once with `Source::create(path, TableLayout::default())`. Save the
source ID and canonical path in operator configuration. In each application:

```rust
use tracing_lance::{ProducerConfig, Source};
use tracing_subscriber::prelude::*;

# fn run(path: &std::path::Path, expected: tracing_lance::SourceId) -> Result<(), Box<dyn std::error::Error>> {
let source = Source::open(path, expected)?;
let (layer, control) = source.start(ProducerConfig::for_target_root("app"))?;
tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
    tracing::info!(target: "app::http", status = 200_u64, "request finished");
});
let durable = control.flush_wal()?;
assert_eq!(durable.through_seq, 1);
control.shutdown()?;
# Ok(())
# }
```

Install one capture layer per `Registry`, on every emitting thread. Configure
target roots explicitly (`app` matches `app` and `app::http`, not `app_cache`).
The layer doesn't filter events for its peers. See [routing](routing.md).
Run setup, blocking barriers, shutdown and archive-owner operations outside an
entered Tokio runtime. `shutdown()` closes admission, drains the queue, optionally
publishes a stop marker, and joins the worker. Dropping `Control` starts closing
but does not join or acknowledge publication.

## What gets captured

| `kind` | Meaning |
| --- | --- |
| `event` | Event with any enclosing span in `parent_id`; explicit root stays root. |
| `span_open` | New stable span key, optional structural parent, initial fields. |
| `span_update` | Fields supplied to this nonempty `record` call, not accumulated span state. |
| `span_enter`, `span_exit` | Scope transition on the recorded emitting thread, not a measured interval. |
| `span_follows_from` | Subject B follows from related A; neither changes B's parent nor collapses another edge. |
| `span_close` | Final release, not guard exit or clone release. A crash may leave it absent. |
| `producer_start`, `producer_stop` | Optional run records, no span/thread/callsite. |

The first successful run record may be `producer_start` if markers are enabled;
PID (`process.pid`, an integer field on start) and app-supplied descriptors are
separately opt-in. `module_path`, `file`, and `line` are off by default. No argv,
environment or thread names are collected. The thread token is not an OS TID,
task ID or distributed trace identity. Captured UTC microseconds can repeat or
regress. Neither timestamps, PIDs nor span IDs order different producer runs.
An absent open does not invalidate later observations. If an endpoint was never
tracked, its reference is null. A tracked key survives a lost open. No guessed
ancestor, remote ID, missing close or missing exit is synthesized.

## Opaque and typed fields

The default ordered `List<Struct>` field payload has separate signed and
unsigned slots, and preserves all occurrences, including identical ones. Add
nullable scalar/decimal slots with `TableLayout::list_struct(...)`, or select
`TableLayout::tagged_jsonb()` for a real `lance.json` field with `[name,tag,value]`
triples. Both use decimal strings for wide integers. JSONB uses lowercase hex
for bytes and bit strings for nonfinite floats and negative zero. Unsupported
field schemas fail binding instead of being projected away. Schema inspection
and `source.layout().fields().require_slot(...)` assertions are optional.

A `with_mapper` callback sees fixed metadata, resolved context and every
supplied input in visit order. A typed `InputField::value` is `Some`; deferred
representations are `None`. The mapper owns the field output, never identity
or callsite columns. `copy`, `emit`, `emit_to`, `emit_from`, `render`, and
explicit checked integer conversions choose output order. For example, keep
`status` even if `details` appears first, and render details only on 5xx:

```rust
use tracing_lance::{FieldValue, ProducerConfig};
let config = ProducerConfig::for_target_root("app").with_mapper("http", |row, out| {
    let status = row.inputs.iter().find(|v| v.name == "status");
    if let Some(status) = status {
        out.copy(status.index);
        if matches!(status.value, Some(FieldValue::U64(500..=599))) {
            for details in row.inputs.iter().filter(|v| v.name == "details") {
                out.render(details.index);
            }
        }
    }
});
```

Strict mode never runs an opaque formatter; requests become `debug` omissions.
Render mode runs each requested occurrence at most once and emits `too_long`
or `format_error` on failure. Explicit overflow and incompatible slots are
field omissions too. Checked diagnostics add emission context without values;
they don't invoke the mapper again. Opaque caps bound bytes, not application CPU.
Keep mappers nonblocking and redact sensitive values before output; strict mode
does not redact typed strings. Reentrant callbacks are suppressed, except fixed
final closes of tracked spans, which bypass application mapping. A mapper panic
unwinds the emitter and resets the guard.

Metadata and payload are bounded: 16 declared/input/output occurrences,
128 bytes per field name, 1024 per text or rendering, 256 per byte value, and
64 KiB compact owned representation including codec output. Long inputs are
rejected before copying. The queue offer never waits for the writer or its lock.

## Why rows were dropped

`Control::drop_counts()` classifies rejected rows as queue full, contended,
oversized/invalid, unavailable or clock unavailable. A filter, deliberate field
skip, empty update, or field omission is not a rejected observation. Inspect
`field_counts()` separately. A failed publication after admission is terminal,
not a retroactive queue drop. An error reports the last acknowledged prefix
and the attempted sequence range when one reached the native appender. Don't
retry under the same run or assume the range was absent; verify storage.

## Archive and future tail

Open `ArchiveOwner::open(&source, policy)` in one maintenance process, and
repeatedly call `step()`, including when producers are idle. Inspect returned
per-run errors and stop on an untrusted base-history error. Producers can run
while the owner is absent. Each verified data-bearing WAL entry appends rows
and a contiguous per-run receipt in one Lance commit. Reclaim is optional and
conservative: a still-live run's last slot remains; an owner's restart derives
coverage from the commits, never from a stop or a maximum sequence.

`ArchiveView::open(&source).await` verifies and pins base history, with
`dataset()`, `runs()`, `coverage(run)` and `receipts(run)`. `refresh()` verifies
only new commits on the immutable prefix. For a run last accepted through `n`,
read ordered keys `n+1` onwards from verified base coverage, then use
`through_entry + 1` as the next physical WAL position. Union archived and
native run discovery; `runs()` also knows archive-only runs. A read racing
retirement must refresh and retry the same logical key. It is not bookmark
expiry. `WalTailer::next_position()` doesn't prove continuity after unlink.

Only private local Linux directories, one filesystem, and the unchanged product
history are supported. Never move a live table, truncate WAL, reserve a run
again, use external writers or cleanup/compact/prune the base. This is native
atomic visibility under process failure, not power-loss certification. Use the
[format guide](../storage/native/README.md) for receipt and exclusion details.
