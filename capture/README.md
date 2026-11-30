---
type: ImplementationReceipt
title: Local tracing capture, materialization and retention
description: Application-facing capture semantics, table commit and WAL deletion protocol, and process-kill evidence.
resource: /capture/README.md
status: local-process-kill-qualified
generated: { by: 'model:openai/gpt-6.2-astra#xhigh', at: 2026-11-28 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd4a15b53ffemKY40kEVLtp9rl', title: Implement the per-capture formatter for opaque event and span fields and qualify its replay and admission semantics }
  - { resource: 'opencode://ses_dd63c926affe0GYw36xowfNPcA', title: Qualify bounded rendering and strict mode, span updates, multiple target roots, and classified admission drops }
  - { resource: 'opencode://ses_dd647fef5ffexb00VO73LhgdaF', title: Connect the capture contract to a matched fmt and archive comparison }
  - { resource: 'opencode://ses_dd674c30effekpNnE0EF2Xni6t', title: Link capture controls to the operation-event schema and routing guide }
  - { resource: 'opencode://ses_ddef207cfffe8OAl0jZktELvGq', title: Continuing the storage port to implement tracing capture, materialization, independent cleanup and recovery qualification }
  - { resource: 'opencode://ses_de8eae350ffelJDroAHGGr9FHe', title: Integrate the table byte trigger, timer reset and retry behavior into the operator contract }
  - { resource: 'opencode://ses_dde5b54a0ffefdBmEOPyMVesmK', title: Separate shared history from capture and qualify the new reader alongside existing recovery cuts }
  - { resource: /storage/memwal/README.md, title: Underlying single-shard publication and writer exclusion }
  - { resource: /capture/src/qualification.rs, title: Synthetic tracing, table, lost-reply and exec process-cut oracles }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset.rs', title: Pinned Lance write, transaction readback, version checkout and take APIs }
---

# From a tracing callback to a queryable row

Create a new root with `tracing_lance::initialize(path, generation)` once. Keep that canonical path and non-nil `uuid::Uuid` in operator configuration; pass the independently configured generation on every start and read. For every run, the fallible `start` returns a layer and a `Control`. Attach one capture layer per `Registry` and supply the subscriber wherever the application emits; `with_default` is thread-scoped. Run initialization, startup, readback, and blocking controls (`flush_wal`, `shutdown` and dropping `Control`) on a blocking thread outside a Tokio runtime. See the [quickstart](../README.md#quickstart) and [timed example](examples/timed.rs).

### What gets captured

For a side-by-side example of what `fmt` displayed and Lance stored before opaque fields could be rendered, see the [historical Rust tracing API comparison](../design/tracing/api-peers0.gpt62a.md#same-application-calls-two-outputs).

`Config::for_target_root("my_app")` selects `my_app` and its `my_app::…` targets, not `my_app_aux`. To capture several application namespaces in one history, use `Config::for_target_roots(["front", "worker"])`. The list must be nonempty; `start` rejects any invalid or reserved backend root. Repeating a root doesn't repeat rows. One layer preserves links across roots and can be narrowed with [its own filter](routing.md#choose-a-route-per-layer); other layers keep their own filtering. Worker diagnostics and storage instrumentation must never feed the capture path. Selected rows and table contents are private to the operator.

| Callback | Stored meaning |
| --- | --- |
| `on_event` | `event` row, event metadata and supplied fields. `parent_id` identifies its immediate captured parent span, if any. |
| `on_new_span` | `span_open` with initial attributes. `capture_id` (fresh UUID per start) and monotonic `span_id` identify this span; no pointer or registry slot persists. |
| `on_record` | `span_update` with only the fields supplied to a recording call, using that span's `capture_id`, `span_id`, and captured `parent_id`. Repeating a value produces another row; empty updates on valid callsites produce none. |
| `on_close` | `span_close` when the subscriber closes the span, not each time a guard exits it. No fabricated close on death. Enter/exit timing, follows-from edges and distributed trace IDs aren't captured. |

Declare late fields up front, for example `info_span!("job", status = tracing::field::Empty)` followed by `span.record("status", "done")`. Updates obey the usual field bounds and formatting policy; they never rewrite the open row. A consumer can fold updates by `(capture_id, span_id)` in ordinal order. An open, update or close can be lost independently: a missing open does not invalidate a sealed update, and missing updates do not prove the span never changed.

The table has `generation`, `segment`, `ordinal`, `captured_us`, `capture_id`, `kind`, `level`, `target`, `name`, nullable `span_id`/`parent_id` and `fields_json`. Ordinals are one-based queue delivery order, not wall-clock order. Fields are an ordered JSON list of `[name,value]` pairs. Strings, integers, booleans and finite floats have native JSON values; bytes, 128-bit integers and non-finite floats use tagged values.

<a id="messages-and-typed-fields"></a>

### Opaque and typed fields

By default (`MessageMode::Render`), capture renders opaque fields as text on events, span opens, and span updates. `tracing` supplies the representation: `%value` and native `Error` values use `Display`, `?value` uses `Debug`, and format arguments render as message text. For example, `error!(attempt = 3_u64, error = %err, details = ?value, "upload failed")` stores an independent numeric `attempt`, two rendered fields, and the message. Capture doesn't extract keys from rendered text. Typed values, including `message = text.as_str()`, bypass formatting and retain their usual representation.

Install a per-capture override on `Config` before passing it to `start`. The named default formatter lets the override keep standard behavior for other fields:

```rust
use tracing_lance::{Config, default_opaque_field_formatter};

let config = Config::for_target_root("my_app").with_opaque_field_formatter(|field, value, out| {
    if field.name() == "details" {
        out.write_str("[withheld]")
    } else {
        default_opaque_field_formatter(field, value, out)
    }
});
```

This replaces an opaque `details` value without calling its formatter. The hook sees a `tracing::field::Field` and a borrowed opaque `Debug` representation, not the original typed object, the rest of the row, or a reliable `%`/`?` discriminator. This is not structured redaction: a typed `details` string bypasses it, and the same data can still appear in a message, other field, or another layer's output. Set `config.message_mode = tracing_lance::MessageMode::Strict` to bypass both the hook and application formatters in capture, even if the hook was installed last. Strict stores `{"omitted":"debug"}` for all opaque fields.

Formatting runs on the emitting thread without holding the submission or registry extension lock. On that thread capture skips nested events, opens and updates during formatting. A skipped open cannot produce a later update or close; a close for an already tracked span can still be captured. This guard does not suppress other layers or other threads. Formatter panics aren't caught. The output cap does not bound formatter CPU time, allocations or side effects.

The writer accepts up to and including 1,024 UTF-8 bytes per opaque field. If a write exceeds the cap, even when the formatter ignores the write error, capture discards all text for that field and stores `{"omitted":"too_long"}`. A `fmt::Error` without overflow similarly stores `{"omitted":"format_error"}`. Other fields are still captured if the row fits. Earlier versions either omitted opaque values without formatting or rendered only event `message`, dropping the entire row on message formatting failure. The history format has not changed; these choices affect new rows only.

Admission caps are 16 declared fields, 128 bytes per field name, 1,024 UTF-8 bytes per typed string, 256 per byte value, 512 for the callsite name, 256 for the target, and 64 KiB per encoded row. Capture checks typed fields and whether the smallest possible row would fit before formatting. Capacity isn't reserved: formatting can finish and still lose the submission race or produce an over-limit row after JSON escaping. Such a rejection is a drop; an omitted field in an accepted row isn't. `enqueued` means a row entered the in-memory queue. Callbacks don't wait for queue capacity, write files, or receive a success reply. Process death can lose queued/unflushed rows.

### Cadences and progress

| `Config` field | Default | What it controls |
| --- | ---: | --- |
| `queue_capacity` | 256 | Bounded slots (1–4,096). |
| `batch_rows` | 64 | Flush at this many rows (1–64); max 4 MiB per batch. |
| `wal_flush_interval` | 100 ms | Non-sliding deadline from the first dequeued row of a pending batch. A count trigger or explicit FIFO `flush_wal()` can seal it earlier. |
| `table_write_interval` | 5 min | Start a pass through the current sealed tip on a monotonic timer. The interval restarts when the pass finishes. No empty version is created. |
| `table_write_bytes` | `Some(64 * 1024 * 1024)` | Start an early table pass once sealed, not-yet-verified WAL rows reach this many serialized trace-row bytes. Excludes IPC overhead and retained, already-materialized WAL. `None` disables the size trigger; zero is invalid. |
| `cleanup_interval` | 60 s | Check the oldest retained segment for reclamation, even if nothing new was written. |
| `wal_retention` | 1 h | Minimum elapsed wall time since **seal**, independent of event timestamps. Zero permits immediate retirement **only after** verified materialization. Supply retention policy again on restart. |

WAL intake runs on its own thread. Archive and cleanup share one maintenance owner and interleave at segment boundaries using independent monotonic deadlines; slow I/O can delay either, so these intervals aren't latency guarantees. Restart reconstructs pending bytes from the verified WAL suffix, so an early pass can start without another event. Each segment append adds data files and a manifest version; it does not rewrite existing data. Changing the cadence does not reduce the file count because a pass still appends each segment separately. Table history and data accumulate. No hard total byte cap, indexing or compaction.

`Control::progress()` reports per-run admissions/drops and cumulative durable ordinals. `unmaterialized_rows()` measures verified WAL minus verified table progress, not queue length; `unmaterialized_bytes` is the byte counter used for the early trigger. A live table error increments `maintenance_errors`, leaves the unverified WAL in place and waits a full table interval before retrying. The retry checks for a committed receipt instead of assuming the prior append failed. WAL failure stops intake; `flush_wal()`/`shutdown()` report failure. Exclude the old owner and reopen to determine what actually landed; do not replay tracing calls blindly. A successful `flush_wal()` returns the sealed WAL ordinal covering *enqueued* rows before its FIFO barrier. `shutdown()` stops admission, drains and seals the remaining queue and joins workers. Neither forces table materialization; use `table_ordinal` for verified table progress. A closed layer can only drop new rows. Crashing before shutdown carries no such guarantee.

The default-off `diagnostics` feature adds root events for explicit operations, plus `Progress::emit_diagnostic()` for an owned sample. See the [operation schema and routing guide](routing.md); these events cannot be captured by this layer.

### Why rows were dropped

`progress.drop_reasons` reports per-run counts, and `progress.dropped` is their sum in that sample. A row counts once, at the first rejection observed by the layer. A sample is not an atomic cut: reasons, admissions and WAL/table progress can reflect different instants. For a final run count, quiesce emitters before `shutdown`. Counts describe rejected submissions, not loss of previously enqueued rows after a crash or WAL failure. Filtered input, ignored empty span updates, suppressed nested callbacks and field omissions in accepted rows are not drops.

| Counter | What it means and what to check |
| --- | --- |
| `queue_full` | No free channel slot at the nonblocking send. Investigate burst volume, WAL drain rate, and whether to increase `queue_capacity`. |
| `contended` | Another operation held the submission lock. Check concurrent emitters and flush barriers; this isn't evidence of a full queue. |
| `rejected_payload` | Metadata, typed fields, or the final encoded row violated a capture bound, or the payload could not be encoded. Check field count, typed sizes, and JSON-escaped row size. |
| `unavailable` | The sender was closed, the receiver disconnected, the worker reported WAL failure, or the submission lock was poisoned. Check shutdown ordering and `wal_failed` before restarting. |
| `clock_unavailable` | The local clock could not provide a representable capture timestamp. Verify system time. |

### What authorizes deletion

The [lifecycle](src/lifecycle.rs) uses one root `flock`, held until both workers cease effects, plus the original per-shard writer guard. Use one non-movable, private local Linux root under an operator-controlled canonical parent, a non-nil independently supplied generation UUID and a trustworthy UTC clock for retention. Do not fork a live owner, write the table with another tool, edit state, roll back, or move directories. A forward wall-clock jump can shorten retention in real elapsed time. Initialization of the entire root is explicit; an interrupted first initialization is refused, never silently repaired as an empty feed.

1. **Reserve, append, seal.** Each WAL batch gets a dedicated segment and physical shard. An atomically replaced, fsynced `head` distinguishes disposable genesis preparations from a `Ready` segment where data might have landed. A fresh owner verifies the ready shard and syncs its WAL directory; a complete entry seals once, an empty one can accept new input. The per-segment seal records generation, sequence, previous/end global ordinals and current seal time. Restart may seal *later*, preserving the minimum retention. The full retained seal chain and WAL prefix are checked on startup. No active shard is ever prefix-trimmed.
2. **Materialize.** `events.lance` version 1 is empty genesis. Segment `k` maps to a single append version `k+1`. The [table writer](src/archive.rs) commits typed rows **and** its seal as the Lance transaction property `tracing-lance/seal/1`. It checks operation, read-version predecessor, generation, row count and receipt. After an uncertain return it reopens the table, reads the manifest and verifies the committed range before deciding whether anything is missing. A second data checkpoint written after the fact is unnecessary.
3. **Verify, then retire.** Before deleting the oldest eligible segment, open the committed version and latest table, compare *every* typed column/value in its ordinal range against the WAL, and sync the referenced local data, transaction and manifest files and their containing directories. Under an exclusive reader gate, publish a durable retirement floor and deletion intent. A racing shared hot read defers retirement until a future pass. After the floor advances, remove only that exact sealed segment directory, fsync its parent, and clear the intent. Restart checks archive coverage before finishing an interrupted deletion. Missing/conflicting data or unknown table operations fail closed.

For consumers use [`tracing-lance-reader` or `tracing-lance tail`](../reader/README.md), which read both retired and retained rows and resume from a global ordinal. The workspace's low-level `tracing_lance_history::read_hot(path, generation, after_segment)` (used in the timed example) returns at most one complete owned batch, `None` at the observed sealed tip, or `tracing_lance_history::Error::Gap(floor)` when the requested suffix has begun retiring. The shared gate protects copying, not how long a caller takes to use the copy. The split does not change capture's disk format or materialization cadence.

### Qualification here

On Btrfs, Linux 7.1.0-debplus.1, Rust 1.99.0, Lance 14.0.3 and Nextest 0.9.122: fmt, all-target Clippy and all **8** active workspace tests passed (two ignored subprocess entry points). The [application tests](src/qualification.rs) established:

- Real span open/event/close rows and their links agreed between the WAL and actual Lance scans. An oversized row was counted as dropped; a backend target was excluded. A recent materialized segment stayed hot.
- After restart with a one-hour table interval, a short cleanup interval retired that archived segment independently. A racing shared reader delayed retirement. The table stayed at version 2; the unmaterialized successor remained physically present even with zero minimum retention.
- A simulated error after a real table commit recovered the single append via readback. A correct receipt and row count paired with deliberately wrong table data **did not** authorize deletion or restart.
- Three separately exec'd producers were parked and SIGKILL'd after real WAL publication before seal, after table commit before verification, and after retirement intent before unlink. Rival ownership failed while parked. Each replacement recovered exactly `first, second, third` at ordinals 1–3 in table version 3; the last case completed physical deletion. The [storage receipt](../storage/memwal/README.md) covers lower-level pre/post conditional PUT tests.

The timed example used a 25 ms WAL interval, 1 s table interval, 100 ms cleanup interval and 2 s retention. With no explicit flush and no second burst it reported three hot rows, one matching event in the real table query, then one retired segment and zero drops or maintenance errors. This is process-kill evidence on the tested filesystem, **not** power-cut, hostile filesystem, multi-writer, or throughput qualification.

The cadence change at `2c77be5d` passed fmt, all-target Clippy, and **11** active Nextest tests. The added tests cover size-triggering with no new input after reopen, exclusion of retained archived bytes, reset after an early pass, and retry backoff after a lost table-write reply.

The [opaque-field tests](src/qualification/opaque_fields.rs) use the unchanged Reader to replay `%`/`?`, native `Error`, an `#[instrument(err)]` event, and initial and late span fields. They also check the override and strict mode, UTF-8 and encoded-row boundaries, drop counts, and capture recovery after a formatter panic.

```sh
umask 077
mkdir -p .test-agent/capture
export TMPDIR="$PWD/.test-agent/capture"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=4 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
cargo +stable fmt --all -- --check
cargo +stable clippy --locked --workspace --all-targets -- -D warnings
cargo +stable nextest run --locked --workspace
rkt check --okf README.md capture/README.md storage/memwal/README.md
```
