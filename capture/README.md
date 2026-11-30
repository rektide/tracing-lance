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
println!("durable={durable:?} drops={:?}", control.drop_counts());
control.shutdown()?;
# Ok(())
# }
```

Install one capture layer per `Registry`, on every emitting thread. Configure
target roots explicitly (`app` matches `app` and `app::http`, not `app_cache`).
The layer doesn't filter events for its peers. See [routing](routing.md).
Even a single valid event can lose admission if the worker holds the queue lock.
The barrier reports the confirmed sequence prefix, not how many calls you made.
Don't replay arbitrary callbacks to fill a sequence: drops have no sequence.
Run setup, blocking barriers, shutdown and archive-owner operations outside an
entered Tokio runtime. `shutdown()` closes admission, drains the queue, optionally
publishes a stop marker, and joins the worker. Dropping `Control` starts closing
but does not join or acknowledge publication. Calling consuming `shutdown()`
inside a Tokio runtime returns an error but still closes admission via `Drop`.

## What gets captured

| `kind` | Meaning |
| --- | --- |
| `event` | Event with a resolved tracked parent, if any; explicit root stays root. |
| `span_open` | New stable span key, optional structural parent, initial fields. |
| `span_update` | Fields supplied to this nonempty `record` call, not accumulated span state. |
| `span_enter`, `span_exit` | Scope transition on the recorded emitting thread, not a measured interval. |
| `span_follows_from` | Subject B follows from related A; neither changes B's parent nor collapses another edge. |
| `span_close` | Final release, not guard exit or clone release. A crash may leave it absent. |
| `producer_start`, `producer_stop` | Optional run records, no span/thread/callsite. |

Markers are off by default. With markers enabled, `producer_start` is published
before the layer is returned. Optional descriptors are text fields on start;
opt-in PID is collected once as the `process.pid` field (`u64`) on start only.
`process.pid` is reserved in the descriptor API even with collection off, but
no application-observation field names are reserved and duplicates are allowed.
`native/2` removes the unused fixed `pid` column and is a pre-release format
break: provision a new table rather than opening `native/1` with this build.
`module_path`, `file`, and `line` are off by default. No argv, environment, or
thread names are collected. Thread tokens are not OS TIDs, task IDs, or
distributed trace IDs. Neither PID nor a descriptor such as `service.instance.id`
participates in any storage or span key.

Explicit parents and follows-from predecessors must come from the **same live
dispatch** as the event or subject. Tracing supplies subscriber-local raw IDs;
an ID from a different registry can alias a local span, and the layer cannot
recover its provenance. Enforce this at the application boundary while the span
handles still carry it. A subscriber `Filtered` layer can hide a contextual
parent (lookup may return a visible ancestor) and suppress an entire
follows-from callback when either endpoint is filtered out. An explicitly
hidden parent resolves to null. A predecessor excluded only by capture target
roots can leave a delivered edge with a null related pair. A disabled span with
no ID supplies no edge callback. See [routing](routing.md#relationship-ids-are-dispatch-local).
A tracked key survives a lost open; an absent open doesn't invalidate later
observations. Capture does not invent remote IDs or missing callbacks.

Captured UTC microseconds can repeat or regress; they do not order runs. The
configured clock samples start, stop, and ordinary callbacks. If it returns
`None` at shutdown, the stop is absent and shutdown reports a terminal error
with the confirmed prefix. A tracked close reentered from a clock or mapping
hook is the exception: it uses system UTC without invoking application hooks
again. If system UTC is unavailable, capture counts a clock drop.

## Opaque and typed fields

The default ordered `List<Struct>` field payload has separate signed and
unsigned slots, and preserves all occurrences, including identical ones. Add
nullable scalar/decimal slots with `TableLayout::list_struct(...)`, or select
only the desired nullable typed slots with `TableLayout::list_struct_slots(...)`.
For example, `TableLayout::list_struct_slots([arrow_schema::Field::new("i64",
arrow_schema::DataType::Int64, true)])` provisions a list with just required
`name` and nullable `i64` children. Separate producers can bind and write the
same selected layout without all stock slots. Alternatively, select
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

Strict mode never runs an opaque formatter; requests count as `debug` omissions.
Render mode runs each requested occurrence at most once and counts `too_long`
or `format_error` on failure. With no `text` slot it reports incompatibility
without formatting. Missing or incompatible slots and numeric overflow omit the
affected occurrence, not its siblings. A matching decimal slot with an
out-of-range coefficient counts as overflow; a type, precision, or scale
mismatch counts as incompatible. An omission is encoded only if the layout has
an `omitted` slot; otherwise the occurrence is absent. Checked diagnostics add
emission context and the reason without values. Opaque caps bound bytes, not CPU.
Keep mappers nonblocking and redact sensitive values before output; strict mode
does not redact typed strings. The thread-local reentrancy guard suppresses all
capture layers on the active thread, including explicit nested dispatches, to
prevent hook cycles. It does not turn off peer layers. The exception is a fixed
final close of a tracked span, which has no mapped fields and bypasses both the
application mapper and clock. A mapper panic unwinds the emitter and resets the
guard.

Metadata and payload are bounded: 16 declared/input/output occurrences,
128 bytes per field name, 1024 per text or rendering, 256 per byte value, and
64 KiB compact owned representation including codec output. Long inputs are
rejected before copying. The queue offer never waits for the writer or its lock.

## Why rows were dropped

`Control::drop_counts()` classifies rejected rows as queue full, contended,
oversized/invalid, unavailable or clock unavailable. A filter, deliberate field
skip, empty update, or field omission is not a rejected observation. Inspect
`field_counts()` separately. Mapping runs before the queue offer, so a counted
omission can also be on a row that never wins admission and leaves nothing in
durable history. A failed publication after admission is terminal, not a
retroactive queue drop. `PublicationFailure` reports the last confirmed prefix,
the attempted sequence range if it reached the native appender, and a bounded
cause such as native persistence failure or fencing, not native error text,
paths, or payloads. The cause does not settle whether the attempt landed. Don't
retry that range or resume that run; verify storage. A fresh run is independent.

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
native run discovery; `runs()` also knows archive-only runs. Native discovery
separates healthy runs from per-run issues, which aren't successful completion.
A read racing retirement must refresh and retry the same logical key. It is not
bookmark expiry. See the [format guide](../storage/native/README.md) for the
verified cold and hot read contracts.

Only private local Linux directories, one filesystem, and the unchanged product
history are supported. Never move a live table, truncate WAL, reserve a run
again, use external writers or cleanup/compact/prune the base. This is native
atomic visibility under process failure, not power-loss certification. Use the
[format guide](../storage/native/README.md) for receipt and exclusion details.
