---
type: ImplementationRFC
title: 'Withdrawn: a resumable local span timeline in SQLite'
description: Historical proposal that mistook the experiment sink for a product requirement; superseded by the native MemWAL tail design.
resource: /design/timeline/implementation0.gpt62a.md
status: withdrawn
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Join the four consumer experiments and specify the first implementation and its acceptance tests' }
  - { resource: /experiments/README.md, title: Checked-in harnesses and original observations }
  - { resource: /capture/README.md, title: Span identity and capture admission limits }
  - { resource: /reader/README.md, title: Reader steps and validated restart across retirement }
  - { resource: /storage/history/src/row.rs, title: Typed row fields and unsigned coordinates }
  - { resource: /experiments/common/sink.py, title: Transaction witness and its narrower synthetic span assumptions }
---

# Withdrawn: A resumable local span timeline in SQLite

**Do not implement this plan.** SQLite was a fixture for the [consumer experiments](../../experiments/README.md). It has no place in the product, including optional sinks, checkpoints and caches. The current [MemWAL tail roadmap](../reader/native-memwal-tail0.gpt62a.md) starts at the producer's WAL and uses Lance for history. Commit `ef13a4a1` records the original proposal.

<details>
<summary>Historical proposal and withdrawn delivery waves</summary>

**End state.** An operator points one command at an initialized capture and gets a local SQLite database. They can ask which spans were observed, which events belong to each, and through which source row the answer is complete. They can stop the command, let capture retire its WAL, and run it again against the same database. A query of the resumed timeline gives the same answer as uninterrupted replay. This RFC proposes the product and its build order; today those properties have been exercised in [experiment harnesses](../../experiments/README.md).

## Operator workflow

Proposed interface, shown as it should work at completion:

```sh
# Materialize the sealed cut as of open; repeating resumes from the database.
tracing-lance-timeline sync --root "$ROOT" --generation "$GEN" --db "$DB"

# Inspect the result without a running producer, reader or timeline process.
sqlite3 -readonly "$DB" 'SELECT after_token FROM checkpoint;'
sqlite3 -readonly "$DB" 'SELECT name, opened_at, closed_at FROM spans ORDER BY first_seen;'

# Keep the same database current, with the faster existing idle probe if wanted.
tracing-lance-timeline sync --root "$ROOT" --generation "$GEN" --db "$DB" --follow --wait=probe
```

`sync` defaults to finite replay from genesis on first use. Later invocations start exclusively after the stored token. There is no caller-supplied `--after` or time filter: this database represents a contiguous prefix. Finite success means the frozen opening cut was committed in full (including an empty cut). Follow drains available pages and stays at tip. Exit status distinguishes success, usage error and source/sink failure. The database is the result; ordinary sync emits no trace payloads or per-row acknowledgments. To query several views at the same cut while following, use one read-only SQLite transaction.

## What is in the database?

One database belongs to one canonical source root and one independently configured generation. Store it outside the capture root, in a private local directory; keep its journal and writer lock there too. Use a versioned SQLite schema. Initialize a new store atomically at token zero only after validating the source. On reopen, validate schema, binding and token; refuse an unrelated database, wrong root/generation, or checkpoint ahead of the sealed tip without resetting the store. To rebuild, choose a fresh destination and replay. The design inherits the [reader's source assumptions](../../reader/README.md#what-authorizes-a-read), including its limits on detecting coordinated rollback or generation reuse.

| SQL surface | Meaning |
|---|---|
| `checkpoint` | One row: schema version, bound root, generation, accepted ordinal, and exact `after_token`. Ordinal zero means no rows have been accepted. |
| `records` | One immutable fact per `(generation, ordinal)`: segment plus all [typed row fields](../../storage/history/src/row.rs), including the original `fields_json` string. Ordinal orders the timeline; capture time may go backwards. |
| `events` | View of event facts, including ordinal, fields, `capture_id` and nullable `parent_id`. Join on `(capture_id, parent_id)` to a span. A missing join still yields an event. |
| `spans` | View grouped by `(capture_id, span_id)` over identifiable open/close facts. Expose first observed endpoint ordinal (`first_seen`), first open and close ordinals (`opened_at`, `closed_at`), endpoint counts and name from the first observed endpoint. An endpoint that wasn't observed is SQL `NULL`. |

Use `TEXT COLLATE BINARY` with **20 zero-padded decimal digits** for stored `u64` coordinates (including times and span IDs); nullable coordinates retain SQL `NULL`. Encode and check the range in Rust. This preserves equality and numeric order through `u64::MAX` in ordinary SQLite, whose `INTEGER` is signed. The externally supplied `tl1` spelling stays canonical and **unpadded**. Bind the source root losslessly on Linux. Index ordinal replay and the capture/span and capture/parent joins. Start with SQL views over `records`: one committed fact makes both the history and its interpretation visible without maintaining a second copy of span state.

**Incomplete spans are ordinary data.** The [capture layer](../../capture/README.md) can drop an open or close before sealing. A close without an open appears with `opened_at=NULL`; an open without a close has `closed_at=NULL`. An event whose parent is missing keeps that ID. A parentless event stays parentless, even if another span was recently opened. Repeated endpoints remain distinct facts; counts expose the ambiguity. Preserve unidentifiable endpoints and unfamiliar row kinds in `records` without inventing a span. An absent close is not elapsed runtime, and stopping Follow never closes a span. These rules deliberately go beyond the tidy input assumed by the [four-row experiment sink](../../experiments/common/sink.py).

## Acceptance, failure and drive

The invariant is simple: **in a committed database snapshot at token `tl1:G:n`, `records` contains exactly the source rows `1..n` for `G`, and the public views describe those rows.** Source validation belongs to `Reader`; the consumer owns this invariant. A returned page advances the reader in memory. It changes nothing in SQLite until a transaction commits.

1. Hold one cooperative writer lock for this destination for the lifetime of `sync` (an adjacent, stable lock file with a nonblocking OS lock). A competing invocation exits busy without changing the database. Process death releases the lock; the presence of the file alone does not mean busy. SQLite remains available to ordinary read-only clients.
2. Open the [blocking reader](../../reader/README.md#library) outside Tokio at the durable token. For each `Record` in page order, `BEGIN IMMEDIATE`; require the same generation and `record.ordinal() == checked_successor(checkpoint.ordinal)`. Insert the fact with a plain `INSERT`. Update the singleton checkpoint from the expected previous position to `record.token().to_string()`, requiring exactly one affected row. `COMMIT` before taking the next record. At `u64::MAX` there is no successor; never wrap to zero.
3. Use SQLite `journal_mode=DELETE` and `synchronous=FULL` for this first implementation, matching the process-kill witness. If a statement fails, roll back. If the commit outcome is unknown, stop and drop the reader and its remaining page. On restart, reopen the database, let SQLite recover, and use **its** token. Do not infer success from a return stream or continue with an already-advanced reader. Disk-full, persistent lock contention and invalid source history are errors; none authorizes skipping a row. Give SQLite a bounded busy timeout so a long-held query cannot block `sync` indefinitely on a database lock.
4. Drain `Rows` and `Progress` without a timer. In finite mode `Done(cut)` succeeds only if the database is at `cut`; use the existing bounded finite contention policy. In Follow, `AtTip` is idle. Default to the existing 250 ms full poll. With `--wait=probe`, check hints every 50 ms, with a full poll independently due at 2 s idle (250 ms with `--check-archive-predecessors`). When both are due, full validation wins. Reuse the [existing waiter semantics](../../reader/cli/src/wait.rs), including timed contention retries. A blocked commit pauses admission and polling. The idle deadline is not a deadline on sink I/O.

Put the implementation in a new `timeline/` Rust workspace member with the `tracing-lance-timeline` binary, the SQLite adapter and its queries. It consumes `tracing-lance-reader` directly; the ordinary reader and JSONL tail do not acquire a SQLite dependency. Use real capture only as a test dependency. When the second Follow caller lands, share the small timer/step policy between the two commands, keeping database work out of the waiter. The largest in-flight input is one returned page plus the active row's work; there is no prefetch queue. The database grows with accepted history and has no automatic pruning.

## Delivery waves

Land these in order. Each wave leaves a runnable result or a regression test against the actual command. Use synthetic roots and private databases. Compare query results and the exact token; equal row counts alone cannot distinguish a duplicate from a skip.

| Wave | Deliverable | Exit test |
|---|---|---|
| **1. Query a frozen capture** | `timeline/`, versioned schema and views, writer exclusion, finite `sync`, and a short SQL recipe. This is the first usable build. | On one sealed segment `1 open A, 2 open B, 3 event on A, 4 close A`, a fresh DB reports one event on A, A closed at 4, B with no observed close, token 4. Run twice; ordered facts and views are identical. Cover empty genesis, orphan event/close, reused span IDs in different capture runs, and unsigned values above `i64::MAX`. Refuse a mismatched source and a second writer. |
| **2. Prove recovery on the shipped path** | Child-process tests of the real binary, with test-only barriers immediately before and after committing 3. Compare with an uninterrupted reference. | Kill at each barrier, materialize and physically unlink the source segment, then restart. Pre-commit database: token 2 and no event; first resumed row 3. Post-commit database: token 3 and one event; first resumed row 4. Both end with identical ordered facts, spans, events and token 4. Repeat with a partially consumed multirow page and verify a refused write cannot advance the cursor. Use the [acceptance](../../experiments/timeline-acceptance/README.md) and [pressure](../../experiments/timeline-pressure/README.md) runs as expected outcomes. |
| **3. Follow a live capture** | `--follow`, default poll and opt-in probe on the same per-row transaction path. Share the wait policy with `tail` and keep its existing behavior tests. | Park at tip, publish the final seal with no subsequent write, and observe its effects from a second SQLite connection. With unchanged hints, damage the archive predecessor in the strict fixture and require refusal at the full-check deadline. Stall a sink across source retirement; recover the exact prefix without holding the source gate. |
| **4. Qualify the command for use** | A maintained `timeline/README.md` with first run, live query, stop/restart, error handling, and rebuild instructions. Record the product's latency and idle cost on a stated workload. | Use a fresh checkout and the documented commands to reproduce wave 1, then resume in Follow. Compare sparse and backlogged seal-to-commit, parse/decode or row-handoff-to-commit, and idle CPU at matched full-check cadence; name archive size and retirement activity. Verify runtime dependencies, workspace tests and that the read-only source has not been modified by the consumer. Publish measured limits, not the experimental p95 as a service guarantee. |

## Where the design stops

The unit of acceptance is one sealed source row in one local database. An ordinary SQLite client can query that result while capture continues. A watcher, queued publisher, remote sink, general custody framework, and changes to capture storage are outside this build. Two observations would justify a new RFC:

- **A missed operator budget.** In the [latency trial](../../experiments/timeline-latency/README.md), the 50 ms probe reduced sparse p95 seal-to-commit from about 259 to 64 ms; under sustained sink overload both paths took about 10.5 s. Measure the intended workload before choosing faster wakeups, cold-read improvements or transaction batching. Batching changes the recovery boundary and needs its own kill tests.
- **An effect outside SQLite.** In the [lost-reply trial](../../experiments/timeline-lost-reply/README.md), token 2 was compatible with opposite outcomes for row 3. Only a matching receipt committed by the destination with the complete effect permitted progress. Such a sink would need a durable pending operation and a read-only way to resolve its outcome; it cannot inherit the local database guarantee.

The acceptance target here is local process death on a cooperating filesystem. Machine power loss, a forged source, and external edits to the destination are outside the verified conditions. The first implementation can start at wave 1 without resolving any of those as architecture questions.

</details>
