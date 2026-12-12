---
type: DesignAssessment
title: "Lance sink: what should survive a crash, and what to build first"
description: "A smaller plan for trace-lance, with forced flush and shutdown races, Arrow fidelity and memory probes, and proposed storage experiments."
resource: /design/sinks/lance-review0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-14 }
sources:
  - { resource: 'opencode://ses_d8a21ad94ffe9paeWmLAFrNl3v', title: 'Compare the proposal with the current core and prior native build, run isolated lease, Arrow and runtime probes, and propose a revised plan' }
  - { resource: /design/sinks/lance0.md, title: 'Proposal under review, working snapshot ca38528d' }
  - { resource: /Cargo.toml, title: Workspace membership and core pins }
  - { resource: /crates/lease/src/lib.rs, title: 'Offer, grant, cut and seal schedules' }
  - { resource: /crates/driver/src/lib.rs, title: 'Flush tickets, idle hooks and join behavior' }
  - { resource: /crates/arrow/src/lib.rs, title: Arrow builder and field fallback paths exercised }
  - { resource: /crates/event/src/lib.rs, title: Event identity and spill format }
  - { resource: /crates/capture/src/lib.rs, title: Callback coverage and admission accounting }
  - { resource: /SCHEMA.md, title: Prior native/2 observation contract }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Prior qualification and recovery boundaries }
  - { resource: /design/tracing/native-storage-preflight0.gpt62s.md, title: Lost replies and retirement proof at Lance 14.0.3 }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Historical consumer restart and retirement races }
  - { resource: /experiments/native-producer-checks/perf-README.md, title: Measured archive costs for one-row entries }
  - { resource: /experiments/tls-capture-driver/examples/bench.rs, title: Work performed in the Arrow throughput trial }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs', title: 'Pinned appender open, validation, publication and retry behavior' }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance-core/src/datatypes/schema.rs', title: Pinned top-level name validation }
  - { resource: 'https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Runtime.html#shutdown', title: Runtime shutdown semantics checked against local Tokio source }
---

# Lance sink: what should survive a crash, and what to build first

**I’d build this for live debugging and replay. I’d start with one writer, one schema and a reader in another process.** The most valuable demo is: watch a request while the app runs, kill the app, come back tomorrow and pick up at the next observation even though the files changed. That’s a good reason to take on the complexity of [the proposal](lance0.md). If all we need is SQL over completed runs, benchmark ordinary batched Lance appends first.

My main objection is to calling it **authoritative** yet. I reproduced a flush that cannot finish and an offer that succeeds after the reader has gone away. Both happen before Lance gets involved. I’d fix those first, and move archive cost measurement **ahead** of the multi-shard performance work.

## What we’re buying

Imagine a request opens on thread A, records `status=503` on B and closes on B. We want three observations, including the update, rather than one final snapshot.

```text
application → memory queues → Arrow batches → per-writer Lance log (WAL)
                                                     │          │
                                independent archiver │          └── live reader
                                                     ↓
                                            Lance base table ────── SQL / replay
```

Arrow arranges values into columns; it hasn't saved them. The write-ahead log (WAL) publishes complete batches as files another process can read. A separate archiver copies verified rows into the queryable table. In this WAL-only design **a successful flush can coexist with an empty ordinary table scan**. Somebody must run the archiver. If it stops, the log can fill the disk even when the application queues are empty.

| Question | Evidence I’d expose |
|---|---|
| Did the collector take it? | Successful admission into RAM. A crash can still lose it. `tracing` callbacks don't return admission to the application; direct emitters can inspect it. |
| What did the writer confirm? | `flush_wal()` returns a prefix per shard, e.g. `{A:42, B:8}`. In scope: cooperating processes, private local Linux storage, process failure. The local write path doesn't establish power-loss durability. |
| What can a normal query see? | Verified archive coverage at a particular table version. It can lag a flush, or include a write whose reply the producer never got. |
| Where should my consumer restart? | Its own saved **accepted** prefix. If it fetched through B:12 but accepted B:7, offer B:8 next, whether hot or archived. Saving effects and the bookmark together is the consumer’s job. |

The draft’s two [delivery policies](../../crates/capture/src/lib.rs#L74-L81) decide **who pays when the queue fills**. `Observability` sheds events and counts refusals. `Authoritative` makes application threads wait for room. I’d describe the latter as **blocking admission**: even a perfect implementation can lose an admitted row if the process dies before publication. For a business action that must survive, use an explicit fallible submission API and wait for a covering receipt.

Use `(source_id, shard_id, producer_seq)` to identify a row and `(capture_id, open_stamp)` to join a span across shards. `capture_id` groups one pipeline start; a restart gets fresh identities. Sequence starts at 1 **per shard**. A:42 and B:8 have no relative order by sequence. B’s close can appear before A’s open. A viewer should show an unresolved reference and fill it in if the open arrives. If the requirement is “which concurrent update won?”, specify an application ordering rule before adopting this layout.

## What I would keep

- **An isolated crate.** Exclude `crates/lance` from the root workspace, with its own lockfile and locked CI build. `default-members` alone doesn't protect `--workspace`. Keep the sink safe Rust. The [root](../../Cargo.toml) now has the six collection crates **plus** [a hardware clock with its own unsafe boundary](../../crates/clock-rdtsc/src/lib.rs).
- **One owner per fresh WAL shard.** Reserve and lock a never-reused UUID before registration. One serial direct append at a time. The [lost-reply analysis](../tracing/native-storage-preflight0.gpt62s.md) is compelling: a final file can exist even though the call failed. Re-entering the buffered writer can publish those rows a second time.
- **One archive proof for both replay and deletion.** Commit rows and their coverage receipt together, verify the committed contents, and let a reader resume by logical sequence. [Two histories with identical physical bookmarks](../reader/wal-resume0.gpt62a.md#the-independent-restart-and-its-counterexample) needed different answers once the log disappeared. This is why the logical key earns its space.

We have a useful head start. The [qualified `native/2` build](../tracing/native-build-flight0.gpt62a.md) at `534f0b11` exercised this storage pattern, [real process kills](../../experiments/native-producer-checks/wal-cut-README.md) and [offline restart](../reader/native-tail-check0.gpt62s.md). Its `storage/native`, `capture` and `reader` trees are absent from the working snapshot I reviewed. Use `git show 534f0b11:storage/native/src/source.rs` for `claim_writer`, `capture/src/worker.rs` for `publish`, and `storage/native/src/{wal,archive}.rs` for validation and reconciliation. Port the checks and fixtures. The old [schema](../../SCHEMA.md) equated capture and shard, included follows-from edges, and used different fields. The new format needs its own receipt key, digest version and bookmark version; reusing `tracing-lance/native-range/1` for a different payload would be misleading.

## Four findings that change the plan

### 1. A finite sample can still hang

I forced this schedule in a scratch copy of [`Reader::cut` and `Cut::drain_all`](../../crates/lease/src/lib.rs#L857-L975), with two empty blocks of depth one:

1. The reader samples block 0: zero rows owed. Pause between samples.
2. One cursor successfully emits 11 into block 0, then 12 into block 1. The second block records the first as its predecessor. The writer finishes.
3. The reader samples block 1: one row owed. Resume draining, with no further producers.

**Observed:** `owed=[0,1]`, `readable=[1,1]`, zero rows delivered, one still owed after three passes. The probe stopped there. The loop skips 0 because it owes nothing and cannot drain 1 because 0 isn't empty or complete. Yielding cannot change either fact. No stalled disk, writer or Tokio task is needed.

**Change §7.1:** A successful flush covers every admission completed before the request, plus possibly concurrent rows, always a prefix per cursor. It includes rows already extracted into builders or writes. No single instant across shards and no wall-time bound on storage. Require the sample to include the **committed predecessors** of any selected successor. The [earlier ordering analysis](../tracing/tls-batch-comparison0.gpt63a.md#first-decision-what-order-must-survive) anticipated exactly this obligation.

For a simple reference implementation, exclude new offers while snapshotting a shard, after letting active offer attempts settle. Release before draining or doing I/O. A paused emitter can delay that design. Compare a second design that checks the predecessor’s block **and generation** and adds only the missing committed rows; a cursor that moved on can't add more to its old grant. Test partial spill, growth, reuse and reversed block order. Don't keep resampling all traffic until quiet.

### 2. Shutdown can acknowledge a row with no reader

I paused a fresh [`offer_grant`](../../crates/lease/src/lib.rs#L559-L597) just after its `closed` check and before `claim_or_grow`. With one free block, `try_seal()` returned true, the final sweep drained zero, all blocks were free, and I dropped the reader. **The resumed offer returned `Ok(Granted(0))` with `closed=true`.** Scanning current writer locks misses an offer that hasn't claimed a block yet.

**Change §7.2:** Give the pool a close operation accessible to the supervisor. Coordinate close and entry to **every** offer attempt, including continuation and growth. A reference gate can use shared access for one attempt and exclusive access for snapshot/close; check closed inside, release before waiting for credit, and measure its contention. The invariant: an in-flight attempt either commits where the final drain will see it or returns refusal. Close all affected pools and wake waiters **before** joining any shard. The current [sequential shutdown](../../crates/driver/src/lib.rs#L321-L328) can strand later shards behind a stuck first one.

### 3. An honest WAL can preserve the wrong value

I sent `x = -3_i64` through the actual [`ArrowProcessor`](../../crates/arrow/src/lib.rs) with `x` promoted as `u64`. Both rows fell back to `extra`:

| Input | Observed output |
|---|---|
| `x` in an inline scalar slot | `"18446744073709551613"` |
| Same `x` spilled after two other scalars | `"-3"` |
| Direct slot with matching `x=7, x=9` | Promoted `7`, null `extra`; `9` disappeared |

The [inline mismatch](../../crates/arrow/src/lib.rs#L466-L475) formats raw bits; [spill](../../crates/arrow/src/lib.rs#L648-L699) interprets the tag. JSONB can't repair either lost meaning or missing occurrences. The [capture visitor](../../crates/capture/src/lib.rs#L365-L449) can also omit an oversized field without refusing the row. Gap-free sequences and zero queue drops don't establish trace fidelity.

**Change §5:** Preserve the incoming type before stringification. I'd use plain `Utf8` for dictionary-backed columns and one ordered, typed, tagged JSONB `extra` for the first storage trial. First correctly typed occurrence goes in the promoted column; mismatches and repeats retain their actual names, tags and values in `extra`. Count field omissions separately. If original interleaving of promoted, inline and spilled fields matters, carry ordinals at capture or keep a full ordered field list and treat promoted columns as projections. The current split doesn't encode that order. A text-only preview should say so and have a distinct codec contract.

Resolve `key_sym` **on the producing shard**. Give the synchronous batch callback a borrowed symbol lookup for that batch, or provide a pull API. Pass only self-contained arrays across threads. The current `FnMut(RecordBatch)` lacks the lookup; a `Vec` moved into that closure would need an explicit way for the outer processor to drain it. Make symbol exhaustion fallible rather than panicking the driver.

### 4. A timeout cannot authorize cleanup

On this Linux host a separate `File::open` couldn't acquire `try_lock()` until the last cloned owner descriptor closed. Good. But with Tokio 1.54.1 I parked a started `spawn_blocking` job, called `shutdown_timeout(10 ms)`, dropped the guard and acquired the lock from the second open. **The original job then ran more code.** This is [documented behavior](https://docs.rs/tokio/1.54.1/tokio/runtime/struct.Runtime.html#shutdown).

**Remove `shutdown_timeout` from the lock-release path.** A synchronous owner outside Tokio keeps reservations through driver joins, settled appends and full runtime drop, including partial startup failure and unwind. A caller can stop waiting; the owner and locks must outlive that caller. If work never settles, report pending and defer reclamation. The probe tested runtime ownership, not a real Lance syscall.

## A smaller implementation I’d trust enough to measure

**Start with one plain driver thread calling `Handle::block_on(appender.append(...))` on a private multi-thread runtime.** The emitter already has a queue. The driver stalls during I/O; that is a deliberate baseline with one in-flight batch and simple failure accounting. Try an extra bounded channel only when overlapping encoding and disk measurably helps. A blocking Lance processor also stalls its `FanOut` siblings, including metrics. Keep storage diagnostics out of the capture layer on driver, runtime and blocking threads; a full pool must never make the writer wait for itself.

1. **Bind before claiming.** Use the stored Arrow schema, including metadata. Map logical names to unique physical names: the draft’s `http.status` is [illegal as a top-level Lance field](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance-core/src/datatypes/schema.rs#L351-L371). Bind it explicitly to e.g. `http_status`; reject collisions, duplicate promotions, incompatible types and more than 64 configured keys up front. Null-pad missing nullable columns. Document that a narrow writer can leave the column null while the value lives in `extra`; a column-only query will miss it. Prefer table-driven promotion where supported.
2. **Claim exactly once.** Under the permanent lock, reject an existing native path. Use public [`WalAppender::open(..., 0)`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1156-L1205) and check epoch 1. `open` already claims; an explicit `claim_epoch` followed by `open` would claim twice. The constructor for an already claimed epoch is crate-private.
3. **Validate every publication yourself.** The [strict schema experiment](../../experiments/field-features/README.md#direct-writes-to-an-established-table) used `ShardWriter::put`. Direct [`validate_appender_batches`](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1554-L1589) checks nonempty batches and fields against the first batch, **not the table**. Check exact bound schema and row invariants before calling. Assign a checked candidate sequence range once. Verify returned shard, expected next position, row count and batch count before advancing the confirmed prefix.
4. **Fail closed.** Distinguish proven pre-call failure from uncertainty after invocation, including unexpected success extents. [Lance can retry internally](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1276-L1362); the product never calls again after failure. Freeze, close affected admission, report the prior prefix, attempted range and admitted-but-unattempted count where known. Don't keep accepting and discarding. Preserve healthy siblings' receipts on partial failure. Default to run-wide closure until shard isolation is tested.
5. **Use existing driver hooks.** [`begin_flush`, parallel `flush_all` and `on_idle`](../../crates/driver/src/lib.rs#L196-L327) already exist. Check a non-sliding partial-batch deadline on input **and** after idle waits; restart it correctly when a full batch leaves a remainder. Age triggers publication, not guaranteed visibility. No timer that blocks the runtime on its own `flush()`. Always fence even an empty builder. `on_flush` also runs at shutdown; finish workers explicitly after the final drain.
6. **Make receipts belong to a request.** Serialize public flushes through a control owner initially. For each request collect one immutable outcome per shard, including prior completed batches even if `drained_in_cut == 0`. A mutable `last_flush_receipt` is telemetry. The [current ticket](../../crates/driver/src/lib.rs#L119-L162) waits for a count; [failed sends are ignored](../../crates/driver/src/lib.rs#L256-L278). Use a fallible reply channel or completion guard so a dead driver fails pending requests. With an async queue, put the barrier in the same FIFO and never coalesce across it.

Two more format decisions before freezing a public API: [`next_stamp`](../../crates/event/src/lib.rs#L180-L201) masks both thread and ordinal; recycling a thread prefix with a reset ordinal can alias a historical span. Fail before reuse or allocate checked unique ranges. Derive the emitting thread from `stamp`; today `origin_thread` comes from `related` when present, which can mean **the parent’s** thread. Bind [clock units](../../crates/event/src/clock.rs#L5-L40) to the actual emitter and normalize raw ticks or preserve run-specific calibration. Don't sort across runs by arbitrary monotonic epochs.

## Size the archive before tuning the bridge

The [83.32 M rows/s result](../../experiments/tls-capture-driver/README.md#4-multi-shard-parallel-arrow-consumers-16-direct-emitters--k-os-arrow-threads-32m-rows-4096-rowsbatch) is a useful upper reference. The [benchmark](../../experiments/tls-capture-driver/examples/bench.rs#L281-L329) sends two integers and hands the finished batch to `black_box`. At that rate two 36-byte UUID strings plus two 4-byte offsets alone imply **6.67 GB/s** of uncompressed Arrow data. Full 4,096-row entries would mean **about 20,342 WAL files/s** and, under §7.3, as many base commits to keep up. These are arithmetic implications, not disk measurements.

The opposite workload worries me more. **Five evenly spaced events/s**, each published after 100 ms of quiet, can mean **432,000 one-row files and base commits per day**. Increasing the row ceiling to 16K changes nothing. The [prior experiment](../../experiments/native-producer-checks/perf-README.md#measured-comparison) already measured 69 MB of manifests and 17.3 s for fresh strict open at 1,024 one-row commits (development build, warm OS cache). Don't extrapolate the latency. Do test **small prompt WAL writes and larger independent archive commits**. As the [reader review](../reader/native-tail-review0.glm53.md#findings) points out, the old reader relies on one receipt per slot. A grouped receipt must retain each slot's exact sequence boundary so a finite reader can stop inside the group.

The proposed 16 MiB per-shard bound also doesn't follow from three channel slots. In Arrow 58.4.2 I built one `Utf8` column of 4,096 repeated 2 KiB values. `get_array_memory_size()` reported **8,405,176 bytes for both the batch and its one-row slice**. Slices can retain their parent. Lance also builds a [separate IPC buffer](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1616-L1633). Limit payload while building, define a single-oversize-row outcome, and budget retained bytes across builders, queued and in-flight allocations. Measure serialized `wal_bytes` separately. A hard object-size limit needs a proven encoding bound or preflight before publication.

## Proposed replacement for §10

| Order | Experiment to ship | Decision it earns |
|---|---|---|
| 1. Lease and control | Turn the two forced schedules above into regression tests. Include grow/reuse, a blocked credit waiter, a dead driver, concurrent flush callers and shutdown. Compare exact successful offer IDs to ordered received IDs. | No stranded tickets, no acknowledged missing rows, every cut terminates with storage making progress. Measure the cost of the reference gate before optimizing it. |
| 2. One real request | One writer, one typed fallback codec. Trace a request with a late update, wrong-type `-3`, repeated keys, bytes, an omitted field and a lone last row. Read WAL from another process while base is empty, archive, then repeat the query from a fresh base scan. | Same logical rows and values at each tier. Deliberately submit the wrong schema to the adapter; require refusal before any WAL object. This is the first useful demo. |
| 3. Failure and resume | Inject final-link success followed by error, lose a base-commit reply, and kill before/after link. Accept part of a batch, retire it offline, then resume with a second hot shard and a third entirely archived one. | No second appender call or duplicate base append. Resolve ambiguous archive commits against the verified successor before resubmission. Re-offer exactly the unaccepted suffix; retain evidence on any hole or corruption. |
| 4. Archive economics | Replay sparse, bursty and steady arrivals. Compare one commit per entry to bounded groups. Measure actual fill, files, verified lag, disk growth, fresh time to first row, and finite cuts inside a group. | Choose grouping if the owner falls behind or history dominates restart. Reject any speedup that skips validation. A permanently growing backlog fails the sustained-rate test. |
| 5. Pay for parallelism only if it helps | At equal total memory, compare one direct writer, four direct shards, then a queue of depth 1 or 3 per shard. Include a deliberately stalled disk, a quiet neighbor and global tracing enabled. | Choose the simplest configuration meeting application p99, loss, last-row visibility and archive catch-up needs. Report confirmed and archived rows/s separately. Try native dictionaries only if UTF-8 expansion is a measured bottleneck. |

For experiment 3, reuse the [archive fault controls](../tracing/producer-review0.gpt62s.md#what-is-qualified-and-why). After a lost base reply, require a matching immediate successor with identical logical rows, or a settled failed call and a verified unchanged head before retry. Otherwise stop. For retirement require verified synced base coverage, retention and exact revalidation. A live predecessor also needs a validated consecutive successor. The final slot and recognized crash stages require the original reservation lock and a fresh, hole-free inventory. Never turn a stage into a row. On a racing miss, refresh coverage and retry the **same logical row**. Keep history cleanup disabled while verification needs it.

**What I ran:** isolated Linux probes with rustc 1.102.0-nightly (`0d885462f`), Arrow 58.4.2 and Tokio 1.54.1 against working snapshot `ca38528dbde15720091e6a23af3836c2be4ae5f4`. Lease instrumentation added rendezvous at the two points described above and a stop after three no-progress passes; Arrow used the unmodified path dependencies. Local scratch: `python3 .test-agent/lance-review/run.py` (ignored). These were deterministic witnesses, not estimates of race frequency. The Lance findings here come from pinned source and the linked historical trials; the new sink hasn't been built or benchmarked.
