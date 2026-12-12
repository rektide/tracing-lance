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
