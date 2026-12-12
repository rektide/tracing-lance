---
type: DesignNote
title: Cut a block at the first unfinished row
description: An independent typed-object ingress design with a reader-placed stop marker, bounded revocation and a separate storage lifetime.
resource: /design/tracing/tls-batch-stop-slot0.gpt63a.md
status: draft
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: Derive a safe-Rust slot exchange, separate transfer from reuse and examine the ownership of actual tracing inputs }
  - { resource: /design/tracing/tls-batch-libraries0.gpt62s.md, title: Why a ready queue cannot repossess a private partial block }
  - { resource: /capture/src/capture.rs, title: Callback scope, saved span labels and reentrant close }
  - { resource: /capture/src/mapping.rs, title: Typed visits, deferred representations and mapping before admission }
  - { resource: /capture/src/worker.rs, title: Existing boxed FIFO admission, barrier and serial append }
  - { resource: /storage/native/src/wire.rs, title: Actual observation bounds, validation and Arrow conversion }
  - { resource: /experiments/tls-stop-slot/src/main.rs, title: Four-slot exchange schedules and actual parked-writer experiments with a protected block swap }
  - { resource: 'https://docs.rs/crate/tracing-core/0.1.36/source/src/event.rs', title: Event borrows its ValueSet and holds static metadata }
  - { resource: 'https://docs.rs/crate/tracing-core/0.1.36/source/src/field.rs', title: ValueSet can refer to application-owned trait objects }
  - { resource: 'https://docs.rs/crate/tracing-core/0.1.36/source/src/span.rs', title: Attributes and Record also borrow their values }
  - { resource: 'https://docs.rs/crate/crossbeam-utils/0.8.23/source/src/atomic/atomic_cell.rs', title: Safe ownership exchange, AcqRel swap and target-dependent fallback }
  - { resource: 'https://docs.rs/crate/arc-swap/1.9.4/source/src/lib.rs', title: Temporary protected loads and replacing an Arc directory entry }
---

# Cut a block at the first unfinished row

**Let a row win or lose admission in one exchange with the reader.** A worker that encounters a stalled writer can take every preceding row, close that block to further admissions, and proceed to another lane. It cannot necessarily *reuse* the block yet. Paying for some temporarily stranded storage may be worth it to avoid making completion of the next row a prerequisite for processing the last one.

This is an alternative to the short lane lock in [Sol's library study](tls-batch-libraries0.gpt62s.md), based on product code at `c116b106`. It targets independent short-lived spans on many threads. It is a design for comparison, not the shipped capture path. The cost to beat is a small local critical section, not just today's run-wide queue. A one-row experiment should answer who owns an unfinished observation before we decide what kind of ring to buy.

## First decide what to pool

The `tracing-core` 0.1.36 types answer the question “can we keep the event?”:

```text
Event<'a>       → &'static Metadata, parent specification, &'a ValueSet<'a>
Attributes<'a>  → &'static Metadata, parent specification, &'a ValueSet<'a>
Record<'a>      → &'a ValueSet<'a>
ValueSet<'a>    → borrowed slice containing optional &'a dyn Value
```

`tracing::info!(status = 200_u64, user = login.as_str(), details = ?response)` can run just before the application changes `login` and drops `response`. Copying the event header would keep pointers to old inputs. `repr(C)` specifies layout, not ownership. Even a pointer-free scalar needs the visitor to recover its type from `dyn Value`. We **can** keep the callsite's static metadata reference and ordinary typed data. There's no need to write a serialized message on the emitter just to bridge the thread boundary.

| While the callback can see the application | What the intake slot owns afterward |
|---|---|
| Resolve current parent, subject and related span where supplied; sample clock/thread. | Compact numbers and qualified keys, plus an enum for the callback kind. No registry borrow. |
| Inspect metadata and input fields and invoke the existing whole-observation policy. | Static callsite pointer, captured source-location policy, static field names when applicable, owned names for dynamic outputs. |
| Visit `u64`, `i64`, `bool`, `f64`, wide integers. | Values in typed variants. `f64` retains all bits. |
| Select, copy or redact borrowed strings/bytes. Resolve requested opaque renderings before returning. | Owned strings/bytes or bounded inline values, or explicit omitted occurrences where available. Preserve occurrence order and duplicates. |

First use real owned `Observation` values inside reusable row carriers. Moving an owned `Vec` or `String` transfers its allocation, not a deep clone of its contents. A move can still copy the inline structure. Next try smaller row headers, e.g. static metadata plus four inline typed field entries with bounded spill; materialize repeated names and columns in the Arrow builder. Measure this separately from the transport. With the current [visitor](../../capture/src/mapping.rs), some typed inputs are already copied and cloned during output selection. [Validation](../../storage/native/src/wire.rs) also builds canonical bytes and sizes tagged JSONB before the worker encodes the batch. A new queue alone does not eliminate any of that. Replacing those passes needs equivalent pre-admission bounds and diagnostics, not a new failure at publication.

## One block, one writer, one cut

Use a bounded number of logical lanes. Each attached block has one authorized writer and one read head. A slot starts holding a preallocated *empty carrier*. At the next unconsumed slot, `None` means a writer temporarily has that carrier. `Stop` is a physical token in a preallocated spare carrier **per block**, held by the read head until cut. The following is a safe-Rust **representation sketch**, using ordinary owned values; neither raw arrays of bytes nor a second unsafe allocation protocol are required.

```rust
enum Packet<T> { Empty, Data(T), Stop }
type Carrier<T> = Box<Packet<T>>;
type Slot<T> = crossbeam_utils::atomic::AtomicCell<Option<Carrier<T>>>;
// Block: immutable lease identity, fixed Box<[Slot<T>]>, writer hints.
// Read head: borrow this block's spare Stop carrier for the traversal.
```

`AtomicCell::swap` moves the whole **pointer**, not the pointed-to row. Require `Slot::<Row>::is_lock_free()` on the target before evaluating this as a lock-free cell design. The 0.8.23 implementation uses an acquire-release exchange when supported; a fallback lock is a different workload. This says nothing about the progress guarantees of registering a lane, constructing the row or protecting a block reference.

**Writer.** Finish all fallible application work *before* touching the handoff slot, including any nested tracked close. Obtain a short-lived protected reference to the current block. Validate run, lane lease, block incarnation and writer token. Only this writer ever advances its cursor, strictly consecutive, never revisiting a published position. No second writer may try the next slot.

1. `take()` the next cell. If it holds `Stop`, the block was cut before this attempt: keep the row, restore the marker and leave. Otherwise expect `Empty`. No bypass of a busy or inconsistent slot.
2. Put the prepared row in that empty carrier. `swap(Some(data))` into **the same cell**.
3. Getting `None` back means **admitted at this exchange**, even if preempted before updating a cursor or notifying anyone. Getting `Stop` means **not admitted**: take the just-deposited carrier back out, restore `Stop`, and keep the row for a bounded attempt on a successor or a counted rejection. A reader that installed a stop at a hole has permanently ended its traversal there. It will never read that speculative data. No re-submission of a successful exchange.

**Read head.** Visit slots from zero forward. `swap(Some(stop))` on the current cell. If the previous carrier contains `Data`, the read head now owns the row; take back the marker from this *consumed* cell and use it on the next one. A single sequential writer cannot revisit that cell. If it was `Empty` or `None`, **finish the cut here**. Leave `Stop` in place, do not even inspect later cells, and never revisit that position to collect “late” data. At the end of a full block all positions have already been consumed. One worker handles all cuts for a block.

| Race on slot 4 after rows 0–3 | Reader gets | Writer gets | Fate of row 4 |
|---|---|---|---|
| Reader swaps before writer takes | `Empty` | `Stop` on take | Kept by writer; retry elsewhere or reject |
| Writer takes, then pauses | `None` | `Stop` when it eventually swaps | Still unadmitted, even if it appears in the old cell briefly |
| Writer swaps before reader | `Data` | `None` on swap | Already admitted, read once even if the writer never announces it |

The four earlier rows drain in every case. The key invariant is that **the reader consumes a prefix of winning exchanges, not a snapshot of a writer's private length**. A writer that observes `Stop` cannot advance into the suffix. Only a successful exchange licenses that next position. This is why two writers on one block, even with atomic index reservations, break the protocol: a finished slot 5 could otherwise be hidden behind an unfinished 4.

## What I exercised

The [isolated witness](../../experiments/tls-stop-slot/src/main.rs) uses four slots, one extra stop carrier, `crossbeam-utils` 0.8.23 and `arc-swap` 1.9.4. Payloads are prebuilt `(usize, String)` data, not borrowed `tracing` events. Run from the checkout:

```sh
cargo +stable run --locked --release --manifest-path experiments/tls-stop-slot/Cargo.toml
```

I enumerated all 12,870 ways to interleave eight writer and eight reader turns, padding with no-ops after a side finishes. A turn exposes the gap between taking a carrier and exchanging it back; post-stop cleanup by the loser is one turn because the other side has ended that traversal. All scripts agreed on the exact accepted prefix (0 through 4 rows: 9,867 / 1,218 / 650 / 581 / 554 scripts respectively), contents and conservation of five carriers. These counts reflect padding, not probabilities. This is not an exhaustive Rust memory-model check.

Separately I held an actual writer thread behind a barrier with a protected `ArcSwapOption` load of the old block. The reader swapped in a different block and completed its old-block traversal **before releasing the writer**. Pausing before taking the third carrier yielded two rows; pausing with the third carrier out also yielded two; pausing after the third successful exchange yielded three. `Arc::get_mut` refused reuse during each pause and succeeded after release and join. The target passed the lock-free cell check. This verifies the small race, not lane discovery, performance, timed wakeups, Arrow storage or a complete flush. In particular it does not prove a swap is wait-free if a thread is interrupted *inside* the pointer-protection library.

## The processor is several owners of decisions

These can be fields of a single, synchronously driven Rust owner. A separate task or concurrent queue per box in the diagram would obscure which decisions are cheap.

```text
TLS remembers lane and incarnation only
                   │ one protected load per offer
                   ▼
    lane directory ──── current / prepared successor
          ▲                     │
    pool lender  ◄── recycler   │ read head takes winning rows
          ▲             ▲       ▼
      unused blocks     └── typed batch builder ──► serial WAL publisher
                             ▲
                      deadline / flush driver
```

1. **Directory and lender.** The run owns a fixed number of lane records and blocks. For a first experiment admit one thread token per lane; if no lane is free, count registration pressure rather than silently turning a block into MPSC. Use the existing [thread token](../../capture/src/capture.rs), not a registry shard bit. Registration is a bounded slow path. Keep no strong block or run pointer in TLS between offers. Cache `(capture_id, lane index, lease generation, block number, offset)` as a hint only. If the cache can be evicted, keep a writer-owned next index on the block too; refresh it before leaving a successful offer. Never infer position by searching for an empty cell on a stale block. Reentrancy during application code must finish before resolving this cache.
2. **Attached storage.** One worker publishes immutable directory descriptors with short-lived protected access to the primary block and, for hot lanes, a pre-attached successor. Only the worker modifies the directory. A full primary permits the sole emitter to continue in its numbered successor immediately. Use a lane-local identity for each block incarnation; on promotion keep the successor's identity and cursor. The worker removes access to the old block, then cuts it before consuming any successor. A writer with an old view may still win an exchange before that cut. If the read head wins, the old writer can reload once to find a suitable successor; no unbounded retry. Out of spares is a counted drop, not permission to allocate. Publish a successor only after the prior reservation for that lane is visible to the read head. Never replace a *populated* successor without cutting it too.
3. **Read head.** Cycle over a bounded directory; spend at most a bounded number of blocks per visit. A release-published dirty hint can shorten the wait, but a stalled writer after successful exchange may never set it. Periodically inspect by **actually cutting** attached blocks, including apparently empty ones; a hint-only sweep is insufficient. An idle lane gets no replacement until needed. Revoke its lease in the directory before reassignment and give a different writer different blocks. On wake, old TLS must validate the new descriptor, not mutate a recycled slot. Use a scan interval and finite rounds; account for the cost of cutting empty blocks and the registration delay this creates. Compare a hot lane with a spare to a workload with many short-lived threads. A spare for every thread is not the design.
4. **Builder and recycler.** For `B` physical blocks of `N` slots there are `B × (N+1)` carriers including stop tokens. Keep detached and pinned blocks inside that budget. A cohort of `N` individually boxed packets is not a contiguous Arrow array. Build Arrow columns across winning prefixes; return emptied carriers with their origin once there are no remaining borrows. A worker can instead move rows into a separately budgeted pending batch. Refill a retired block only after all carriers are accounted for and `Arc::get_mut` establishes exclusivity; a stalled old reader or writer can **pin** one block, not forbid draining its prefix. Do not wait in the rotation loop. With two-block descriptors a protected snapshot might pin both, so charge both. A small fixed quarantine list suffices because stock is finite; loss of all usable stock means shed, not allocate. An unwind with a lost carrier must quarantine the affected block or fail the run. The normal hot section contains no formatting, callbacks, fallible allocation or user destructors.
5. **Publisher and driver.** Block boundaries don't dictate the size or latency of the WAL batch. Keep the [current checked sequence assignment and one awaited append](../../capture/src/worker.rs#L496-L533). No retry of an uncertain append. Today's deadline begins on the first row pulled into the batch. Price **time before first pull** separately: periodic traversal, directory handoff and a previous stalled append can dominate it. If wake-on-first-row matters, sample a monotonic tick at admission and compare against first visibility at the follower; `captured_us` is not that clock. See the [driver input catalog](driver-scheduling0.gpt62a.md#which-inputs-can-a-driver-use).

## A flush must be stronger than a revolution

For the first comparison, use an explicit admission pause on `flush_wal()`. Serialize barriers, close the registration gate and pin the list of attached blocks (including spares) under the slow-path directory lock. Reject new offers during the pause with a distinct count. A callback that has not acquired a valid descriptor has no pre-cut entitlement. Remove the old descriptors and **cut every block**, in lane order, including the unreachable tail of any old descriptor still protected by a writer. Include all previously detached rows and pending/in-flight work. A racing exchange on a not-yet-cut slot may win and be included. A late writer loses to the stop; abandon the attempt or re-enter under the next open generation. Never reattach an old, partially cut block.

Only after all old slots are settled for *admission* can the worker open the next generation. It need not wait to physically recycle all the old blocks. Confirm the old prefix through the WAL appender before acknowledging; hold successor work behind it. Shutdown leaves admission closed. Stop on shared failure. This cut includes every successful admission before the call, can include racing admissions, and deliberately costs new-offer rejections during the pause. It is **not** a transparent substitute for the existing FIFO barrier: price that degradation or reject the design. The worker needs a control path independent of row capacity. A blocked native append still delays the barrier.

**Ordering is the harder integration gate.** A worker can drain B's close before A's earlier open. Consecutive `producer_seq` values would faithfully record that reversed order. The [reader](../../reader/README.md) can replay it, but an analysis that folds updates in order could give the wrong result. Do not claim equivalence to the current FIFO. Test a deliberate cross-thread transfer with two updates and final release, not just a missing open. If global admission order is required, measure a single ordered ingestion path as the control. Adding a global ticket before a slot exchange recreates the unfinished-ticket problem: a paused thread may hold up all later work. An alternate experiment is to route span-associated work to a common ordered lane; that sacrifices the exclusive-writer assumption and requires a different protocol. No silent change to the product's ordering contract follows from the cell witness.

## What could make this cheaper, or kill it?

Two atomic exchanges per row on the writer and normally two on the reader, a protected directory load per offer, pointer chasing, possible false sharing and per-block retirement bookkeeping are real costs. We avoid a run-wide per-row lock, not synchronization. Time a short lane `try_lock` and a committed SPSC prefix alongside this proposal at equal usable capacity, and include failed admissions in the result.

One simpler variant when the emitter **already has a box**: start every slot at `Some(empty_carrier)`. Writer swaps in `Some(data)` once; getting a carrier means accepted, getting `None` means the worker has cut and the writer alone retrieves the losing row. Worker uses `take()` and stops on `Empty`. Now a null slot itself is the stop marker. This trades the second writer exchange for sourcing an extra populated carrier on entry and disposing of the returned empty one. Compare with today's `Box::new(row)` before introducing another global free list. A TLS cache of one box per **ever seen** thread would violate the spirit of the pool budget. This variant was not part of the witness.

**Stop if** avoiding contention comes mainly from dropping more rows, if a parked writer masks earlier committed work, if churn pins unbounded memory, or if ordering and barriers force a second per-row global serialization anyway. Require callback p99, committed rows/s, useful bytes per allocated byte, preemption-induced pinned stock, revocation losses, and last-row visibility under a stalled emitter. Count raw registry/visitor cost separately from transporting prepared rows. If the simpler local lock wins except when a writer is suspended in the tiny critical section, that particular liveness difference is the decision to put to the operator.
