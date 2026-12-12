---
type: DesignExperiment
title: Lend the write head, publish the row, leave the block in place
description: A bounded Rust tracing ingress with independent prefix reads, gated preemptions, allocation counts and shared-queue controls under load and a stopped reader.
resource: /design/tracing/tls-batch-build0.gpt63a.md
status: experimental
generated: { by: 'model:openai/gpt-6.3-astra#xhigh', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95db4483ffeFRBO3eL3R0k7R6', title: Design and build the independent Rust experiment, force the two sides of publication, measure costs and assess the tradeoffs }
  - { resource: /design/tracing/tls-batch-libraries0.gpt62s.md, title: Earlier ring audit, parked-emitter requirement and split-commit witness }
  - { resource: /design/tracing/driver-scheduling0.gpt62a.md, title: Driver, ownership and finite sweep distinctions }
  - { resource: /capture/src/worker.rs, title: Product admission, FIFO barriers and serial publication }
  - { resource: /capture/src/capture.rs, title: Existing capture hooks, tracking and reentrant close }
  - { resource: /capture/src/mapping.rs, title: Product typed input and deferred rendering semantics }
  - { resource: /SCHEMA.md, title: Native occurrence, parent and span semantics }
  - { resource: /experiments/tls-batch/src/pool.rs, title: Pool, routing, cut and close implementation }
  - { resource: /experiments/tls-batch/src/capture.rs, title: Public tracing hook integration }
  - { resource: /experiments/tls-batch/compare.csv, title: Four rotated concurrent reader trials per setting at 61214b2d }
  - { resource: /experiments/tls-batch/held.csv, title: Matched runs with no recycle during offers at df4823b1 }
  - { resource: 'https://github.com/mgeier/rtrb/tree/5596032eda8043c5180ba05d9863e375f0890fbc/src', title: rtrb 0.4.1 — inspected packaged ring, chunk and endpoint lifetime code }
  - { resource: 'https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs', title: try-lock 0.2.5 — inspected packaged acquire swap and release store }
  - { resource: 'https://github.com/tokio-rs/tracing/tree/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src', title: tracing-core 0.1.36 — event, span and visitor lifetimes }
  - { resource: 'https://github.com/tokio-rs/tracing/tree/54ede4d5d85a536aed5485c5213011d9ec961935/tracing-subscriber/src/registry', title: tracing-subscriber 0.3.23 — Registry span lookup, extension locks and boxed values }
---

# Lend the write head, publish the row, leave the block in place

**The reader can take the quiet tail and even the prefix behind a suspended writer.** At eight emitting threads the [working crate](/experiments/tls-batch/README.md) drained all 7,680,000 attempted observations across four runs. The single write-head control drained 31.87%. But the new reader can publish a span's **close before its open**, and repeatedly looking for spares costs more when the reader is stopped. I'd take this forward as an ingress option if that order change is acceptable, with a specific overload improvement to try below.

The decision was to **rotate the read cursor, not the physical buffer**. The [library review](tls-batch-libraries0.gpt62s.md) found that `rtrb` cannot reclaim a producer endpoint from a dormant TLS holder. So never lend an endpoint across callbacks. Give the worker the other half permanently. Each fixed block is a small record ring; its free suffix, including recycled slots after wrap, is available to *any* emitter that gets the next single-write loan. No private batch to rescue, registry of live threads, ready-descriptor queue, or separate spare-block transfer.

## What actually crosses the callback boundary?

**Yes to typed objects.** [`Capture`](/experiments/tls-batch/src/capture.rs) is a real `tracing_subscriber::Layer` on a Registry. Its handoff function receives an owned `Observation`, including typed fields, subject, parent, callback identity and a reference to immutable static metadata. The pool takes that object by value. The [parked example](/experiments/tls-batch/examples/parked.rs) delivered open, enter, event (`Rendered("color = green")`, `U64(183)`), exit, record (`U64(200)`) and close, before the reader released the emitting thread. The only control message goes **to** the emitter. A separate [test](/experiments/tls-batch/tests/tracing.rs) destroys the inputs and subscriber before another thread reads the data.

- An [`Event<'a>`](https://github.com/tokio-rs/tracing/blob/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src/event.rs#L23-L27), [`Attributes<'a>` and `Record<'a>`](https://github.com/tokio-rs/tracing/blob/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src/span.rs#L23-L33) borrow a `ValueSet`; [its slices](https://github.com/tokio-rs/tracing/blob/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src/field.rs#L167-L178) can carry callback-local `&dyn Value`. Boxing the envelope or putting it in an `Arc` doesn't extend these lifetimes or make arbitrary values thread-safe. `Metadata` and public `Field::name()` *are* static. The example keeps those references, not a cloned level, target, name or source path.
- Visit once. Preserve bool, signed and unsigned 64/128-bit integers and `f64` as values. Copy strings and bytes into inline `ArrayString`/`ArrayVec`; keep four ordered occurrences, up to 32 bytes apiece. Excess occurrences increment `extra_fields` without formatting. Oversized values are omissions, not silently clipped UTF-8. `Opaque::Omit` doesn't invoke `Debug`/`Display`; `Render` executes them now into a bounded writer, distinguishing overflow from formatter error. A formatter can still allocate, block, panic or log. The `Visit` error fallback is a display representation, not an owned error or its cause chain.
- A `(ThreadId, checked nonzero TLS ordinal)` stamp identifies a callback start. The open stamp doubles as process-local span identity and is installed in the span's public extensions **before** offering the open. A lost open doesn't untrack the subject. A cross-thread `Span::record` and final release keep the key. No raw Registry generation bits; see the [rollover evidence](span-id-rollover0.gpt62s.md). This saves a central per-open counter here but isn't the native numeric key. The stamp can have gaps and is not an admission clock: a formatter dropping a span produced a later-stamped close *before* its own event. Other recursive captures are suppressed. The route isn't borrowed across a visitor, formatter, extension access or arbitrary handoff.

This is a smaller contract than [native/2](/SCHEMA.md). No follows-from, ID remapping, source/target policy, markers, clock, schema validation, mapping or wire codec. One layer per unfiltered Registry, same-dispatch references. Exhausted stamp or unavailable capture TLS can skip a callback. The product's [mapper](/capture/src/mapping.rs) can request selected opaque renderings, repeat items and diagnose conversions; those decisions still need to happen while borrowed inputs exist, or the contract must change. A ring of today's heap-owning `Observation` would preallocate the **outer slots only**.

## Shared state and the two publications

[`pool.rs`](/experiments/tls-batch/src/pool.rs) instantiates `B` permanent pairs of capacity `C`. Each `TryLock<Producer<T>>` sits on its own padded line group. One non-cloneable `Reader` owns `B` consumers, the rotation cursor and cut scratch. Clone `Ingress` for real clients; no per-offer `Arc` clone. The subscriber can just borrow its handle.

| Stage | Authority and synchronization | What a pause costs |
|---|---|---|
| Build | Fully construct the row outside any loan. | Stack staging and whatever application/Registry state is live. No ingress capacity. |
| Choose | TLS holds `(hint, odd_stride)`, initialized by one relaxed seed increment per participating thread. Mask by `B−1` (power of two); try at most `P ≤ B` distinct endpoints. | Nothing owned. The hint is safe across pool replacement: no pointer, offset, identity, capacity promise or stale right. No generation needed. |
| Borrow | One [Acquire swap](https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs#L165-L174) per probe, no spin. Reject closed inside the loan. Check space; the sole borrowed producer cannot lose that space to another writer. | One writer endpoint inaccessible, potentially **all its spare slots**. Others skip it. |
| Publish to reader | [`push`](https://github.com/mgeier/rtrb/blob/5596032eda8043c5180ba05d9863e375f0890fbc/src/lib.rs#L346-L357) writes `T` then **Release-stores the tail**. This is admission. The reader acquires the tail independently. | Before tail: next value invisible, prefix readable. After tail: **that row too** is readable even before producer cache update, unlock or callback return. |
| Return loan | [Release-store false](https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs#L240-L244), then remember the successful index. | Once unlocked any emitter can use this endpoint. A stale hint has no authority. |
| Recycle | Worker snapshots `slots()`, takes a bounded `read_chunk`, moves rows to a preallocated `Vec`, then [iterator drop releases the new head](https://github.com/mgeier/rtrb/blob/5596032eda8043c5180ba05d9863e375f0890fbc/src/chunks.rs#L1110-L1118). Producer refreshes head on apparent fullness. | No slot reuse until the read releases it. An **unfinished writer** can't be displaced even if the worker has freed older slots. The downstream batch owns its moved rows independently. |

Thus the usual offer does two read-only close checks, one **local** atomic read-modify-write, a tail release and a loan release. The producer caches position, not TLS. An occasional acquire refreshes the reader head. Even a **failed** swap writes the lock line. No global per-row counter, allocation by this transport, I/O, condition variable, wakeup, destructor handshake or indefinite search. This is a bound on probes, not on scheduling latency, atomic hardware retries, the full tracing stack or arbitrary generic `T::drop`. The crate forbids local unsafe Rust; its pinned dependencies implement the underlying unsafe storage operations.

When full or busy, step by the odd stride. Success sticks to that block. Failure remembers the *next* candidate: repeated windows can reach every block without a full-directory scan on one callback. `Busy` means at least one loan was unavailable and no probe worked. `FullWindow` means every sampled loan was full; `FullPass` means every block was observed full in one pass. Neither is a simultaneous global fullness test. A fast producer can keep a hot block indefinitely; admission fairness is **not** guaranteed, and coinciding routes can contend. No emitter pops another's data or forces another to surrender a loan.

## Reader turns, cuts and shutdown

**One visit** inspects one block, extracts at most `min(visible, quantum, output room)` rows and advances even on zero. Output must have positive room. A committed tail with `d` predecessors at its block needs at most `B × ceil((d+1)/quantum)` ordinary visits with full quantum room each turn; with just one free output slot, at most `B × (d+1)`. New arrivals can't cut ahead in that ring. This counts visits, not seconds. A stopped driver or blocked append makes no visits. A finite cut can defer a later row until normal visits resume.

The **owner** only accepts legal operations. The **driver** must keep scheduling visits. The example sleeps 1 ms after a full quiet rotation; the benchmark yields after such a rotation. No producer notification needed. For a real driver, keep a finite sweep debt and recheck on a bounded idle timer even if every wake hint disappears. Respect the earliest pending-batch deadline, control request and next idle scan; don't restart the deadline on each row. A hot lane can't buy extra turns ahead of an owed quiet lane. See [driver scheduling](driver-scheduling0.gpt62a.md) for why an empty turn isn't an empty sweep and why a timer can't interrupt an append.

**Flush building block.** `Reader::cut` acquires each committed tail once and records the count ahead of its sole read head. `Cut` exclusively borrows the reader; later recycling cannot change the targeted counts. A cut visit decrements only that block's debt and the total. Only `None` means done. `B × ceil(C/quantum)` visits suffice with full room, even with continuous new traffic. Dropping the cut abandons the target; unextracted rows remain. A request synchronized to the worker covers all successful offers completed before the request, plus whatever racing publications each sample includes. A writer suspended **before** publication owes nothing to this cut.

This **vector cut is not one linearizable FIFO barrier**. Sample A; admit A:open; admit B:close; sample B. The close alone can be in the cut. Even with no racing cut the circular reader can service B first. The [forced cross-thread test](/experiments/tls-batch/src/pool/tests.rs#L149) actually read close first with the correct open stamp. A single emitter also produced `1,2,4,3` after spilling to a spare. A monotonic timestamp or worker-issued consecutive sequence doesn't restore ingress order. If the existing [FIFO admission and barrier](/capture/src/worker.rs#L295-L315) are contractual, this is **not** a drop-in replacement.

**Shutdown is stronger than sampling.** `try_seal` sets a permanent closed flag, then tries every as-yet-unfenced producer loan. A success follows the previous borrower's release. The seal's unlock publishes the closed flag to any later borrower, which checks again *inside* the loan. A failed probe leaves that endpoint explicitly unfenced; still visit all committed rows and retry, or report incomplete shutdown. Only after all loans are fenced is a final cut sufficient. This can stay incomplete indefinitely even with zero visible rows if a writer is suspended inside a loan, **including after tail release**. Idle threads between callbacks cannot block it. There is no force-reuse timer. Dropping the reader instead stops new work on observation of `closed` but can strand an in-flight success; abandoned rows and storage survive until the last real handle drops. TLS itself retains no run.

**A downstream adapter would still owe** the already-extracted batch and any current append. Keep one WAL owner. Assign `producer_seq` only in chosen publication order, encode within separately budgeted row/byte limits, await and verify exactly one append before confirming its range. A flush reply covers confirmed prior work *and* all cut debt, not just an empty reader. Serialize controls; a close also owes any terminal marker and join. On ambiguous failure close ingress, surface the last confirmed prefix and uncertain attempt, never claim absence or silently resend. These obligations follow [the current writer](/capture/src/worker.rs#L496-L530) and [build criteria](native-build-flight0.gpt62a.md); this crate stops at handoff.

## Pressure and actual storage

On this x86-64 build, `Observation` is 336 bytes. For the measured geometry `B=64, C=64, P=4, quantum=32`:

| Requested heap storage | Bytes |
|---|---:|
| 4,096 inline slots | 1,376,256 |
| 64 × (384 ring header + 128 padded loan + 40 reader head/debt) | 35,328 |
| Shared object and two modeled Arc counts | 72 |
| **Pool total** | **1,411,656** |
| Separate 32-row worker output | 10,752 |

The [allocator witness](/experiments/tls-batch/examples/allocations.rs) used `stats_alloc` over `System`, outside the timed comparison. It observed **131 requests totaling exactly 1,411,656 bytes**, then one 10,752-byte request for output. Filling all slots with clones of a real event, rejecting the next offer, cutting and draining: zero allocations, reallocations or frees. A thousand warmed events including bounded message formatting plus drain: also zero. A thousand warmed open/event/close triples plus drain: **1,000 allocations and 1,000 frees, 32,000 bytes each way**. Consistent with one boxed `Tracked` per span in [Registry extensions](https://github.com/tokio-rs/tracing/blob/54ede4d5d85a536aed5485c5213011d9ec961935/tracing-subscriber/src/registry/extensions.rs#L132-L145); counts alone aren't allocator stack traces. Extensions are also [read/write locked](https://github.com/tokio-rs/tracing/blob/54ede4d5d85a536aed5485c5213011d9ec961935/tracing-subscriber/src/registry/sharded.rs#L427-L433). **Nonwaiting ingress does not make the whole subscriber nonwaiting.**

These numbers are requested bytes, not RSS or allocator high-water. Add alignment/size classes, dirty retained pages, initial callsite and Registry allocations, active spans and their extensions, thread stacks and callback staging (including reentrancy), user hooks, and any codec or I/O buffers. The queue's thread cost is two words of routing, not a block; capture also uses a thread ID, ordinal and reentrancy bit. Benchmark-only counters/sample vectors are extra. A different `T` with heap-owning fields needs its own byte accounting. Multiple simultaneously live pools each pay the budget.

## What the tests forced

At `69e0f268`, 12 release tests passed under nextest. [Gates](/experiments/tls-batch/src/pool/tests.rs) use rendezvous rather than sleeps. The strongest pauses a **real borrowed `rtrb` writer** using the public split `write_chunk(1)` form in place of the ordinary `push`, after safe initialization and before commit. Row 1 had already committed. A contender reached a spare for row 3. A cut returned `[1,3]`; no 2. Seal stayed pending. Resume through `commit_all` only, keeping the loan: 2 drained, seal still pending. Resume through unlock: seal completed, final debt zero. This tests the relevant storage states, not instruction-level interruption of `push` or a weak-memory model check.

Separate checks kept an emitter alive between offers, drained its partial block, reused **all** slots, sealed and rejected its stale hint on resume. Other gates cover spill, bounded misses, wrap under cut and a saturated neighbor. [Concurrent accounting](/experiments/tls-batch/tests/contention.rs) compares sorted unique attempted IDs **that actually succeeded** with everything drained across repeated cuts, 16 writers × 5,000 offers, 56 slots. A churn check used 32 groups of eight fresh threads; abandonment checked final payload release on the still-live offering thread. [Tracing checks](/experiments/tls-batch/tests/tracing.rs) include an opaque formatter that would panic if called in omit mode, overlong UTF-8 and bytes, format error, fifth-field omission, reentrant close and cross-thread identity.

## Comparative runs

[Reproduction and raw columns](/experiments/tls-batch/README.md#run) · [concurrent CSV](/experiments/tls-batch/compare.csv) · [held CSV](/experiments/tls-batch/held.csv) · [summary script](/experiments/tls-batch/summarize.py). AMD Ryzen 7 5800X, 8 cores / 16 logical CPUs, Linux 7.3.0-debplus.2, rustc 1.102.0-nightly `0d885462f`, release, unpinned shared host. Four rotating trial orders. Each emitter warmed 128 cycles, then made 80,000 independent `info_span!` / explicit-parent `info!` / last-drop cycles with two scalar fields on open and event. One shared Registry and one reader. No pacing, retries, encoding or storage. Each trial checks arrivals against successes after the final empty sweep. The workload fixes attempts per thread, **not** wall-clock arrival rate.

- `fifo`: preallocated 4,096-inline-row `Mutex<VecDeque<_>>`, one emitter `try_lock`, reader locks once per up-to-32-row drain. `fifo-bytes` uses 4,201 slots (1,411,592 modeled bytes) to spend the pool's metadata advantage on FIFO capacity. Neither boxes rows or wakes a sleeper. These are controlled baselines, not product timings. An actively polling reader can itself cause FIFO drops; it also holds the lock during the inline move.
- `one-ring`: same loan and independent consumer as the pool, **one** 4,096-slot ring. Separates gains from removing reader exclusion from gains due to distributed writer heads. `pool`: 64 × 64 above. All use one separately preallocated output batch and the same layer and per-thread tallying.
- Rows and complete triples are percentages over all trials. A triple means all three offers succeeded, not that they arrived together or in order. Other columns are medians across trials. M/s counts **drained** rows through final drain. Emitter CPU ns/attempt includes Registry, mapping, measurement and drops. Process CPU ns/drained includes the reader and unsuccessful attempts. `p99` is successful **offer only**, sampled every 257 attempts, in ns including clock overhead. Per-trial sample counts and separate reject latency are in the CSV.

| Emitters | Mode | Rows % | Triples % | Drained M/s | Emitter CPU/attempt | Process CPU/drained | Hit p99 |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | fifo | 64.87 | 16.58 | 4.39 | 146 | 455 | 190 |
| 1 | fifo-bytes | 65.75 | 16.97 | 4.37 | 149 | 457 | 200 |
| 1 | one-ring | 100 | 100 | 6.18 | 162 | 322 | 115 |
| 1 | pool | 100 | 100 | 6.71 | 149 | 298 | 125 |
| 2 | fifo | 33.67 | 1.55 | 3.84 | 171 | 777 | 385 |
| 2 | fifo-bytes | 33.26 | 1.34 | 3.88 | 166 | 758 | 385 |
| 2 | one-ring | 62.74 | 19.72 | 6.12 | 201 | 486 | 175 |
| 2 | pool | 100 | 100 | 11.53 | 169 | 256 | 120 |
| 4 | fifo | 20.14 | 0.61 | 4.03 | 197 | 1,222 | 445 |
| 4 | fifo-bytes | 22.02 | 0.86 | 4.04 | 229 | 1,221 | 440 |
| 4 | one-ring | 44.87 | 8.61 | 7.10 | 242 | 692 | 210 |
| 4 | pool | 100 | 100 | 18.37 | 214 | 269 | 125 |
| 8 | fifo | 12.46 | 0.39 | 3.06 | 288 | 2,974 | 595 |
| 8 | fifo-bytes | 11.22 | 0.23 | 3.00 | 221 | 2,846 | 830 |
| 8 | one-ring | 31.87 | 3.36 | 6.73 | 359 | 1,261 | 265 |
| 8 | pool | 100 | 100 | 22.06 | 345 | 391 | 140 |
| 16 | fifo | 5.32 | 0.20 | 1.51 | 370 | 7,674 | 586 |
| 16 | fifo-bytes | 6.42 | 0.30 | 1.87 | 436 | 6,700 | 530 |
| 16 | one-ring | 20.05 | 2.04 | 5.05 | 460 | 2,445 | 310 |
| 16 | pool | 87.74 | 87.63 | 21.82 | 452 | 536 | 170 |

At 16 the pool lost 1.30% of attempts to failed searches involving a busy endpoint and 10.96% to a four-full window. Its worst individual emitter in any trial kept 78.0%; delivered rates ranged 19.865–25.238 M/s. The equal-byte FIFO lost 72.31% to contention and 21.27% to capacity. A fast rejection can **lower** average emitter CPU: at eight threads the equal-byte FIFO spent 221 ns/attempt vs 345 for the pool, but handed through only 11.22% of rows. A consumer doing actual WAL work could easily shift this experiment into the opposite regime.

**So stop the reader.** In the matched `--hold-reader` run, the worker could not recycle even one slot until all measured offers finished. Every one of 80 trials drained exactly its configured capacity after release. At 16 threads, the pool admitted 4,096 of 3,840,000 attempts per trial. Median emitter CPU per attempt / sampled reject p99 in ns: FIFO **323 / 245**, equal-byte FIFO **421 / 190**, one-ring **435 / 180**, pool **440 / 235**. At one emitter the pool cost **114 / 80** vs one-ring **94 / 40**. Four losing probes are real work. For a slow downstream the next question is **how cheaply and fairly can we shed** rather than how quickly an empty worker can scan. These trials don't measure sparse wake latency, idle CPU, durability, or application tail impact.

## What I would change or try next

1. **Pressure without a global hot counter.** After a fully unsuccessful window, try just one changing candidate per subsequent offer until success, periodically restoring the full search. Or sample a worker-owned recycle generation only on misses. A stale generation must never suppress the first quiet row indefinitely. Compare under short pauses and restart, counting false drops with room elsewhere, CPU per reject, worst emitter and time to use the first recycled slot. Keep output bounded; a second staging ring merely moves the full point.
2. **Decide order before optimizing further.** If reconstructing spans by key is enough, expose disorder explicitly. If open-before-dependent is essential, investigate a successful open returning `(block, local publication ordinal)` stored with the tracked key. A worker can defer the dependent until that block's read frontier passes the ticket; dropped opens must create no immortal debt. Budget deferrals, define the in-progress-open case and close a vector cut over dependencies or reject the weaker cut. This is not implemented. A different option routes all observations of a subject to one non-spilling home; that preserves only that home's FIFO and sacrifices spare use, especially on one hot shared span. A global ticket before push creates a hole when a writer stops; a central merge waiting for it gives back the preemption win.
3. **Other ownership choices.** Swapping `Option<Vec<T>>` under a short lane lock is simpler but hides every prior row during a suspended push. A clearable “writing” slot must distinguish *reader may consume this prefix* from *another writer may reuse storage*. `ArcSwap` can publish immutable blocks, but publishing per row needs immutable versions or separate slot synchronization, and retained readers extend reclamation. `parkring` can transport already sealed blocks; it cannot rescue the partial before the producer hands it over. A permanent SPSC pair per thread removes the loan swap but scales capacity with thread count; a capped set of permanently leased writers strands spare room when those threads park. Here only an **in-flight** loan can strand space.
4. **A more radical fast path.** Offer a separate operation for callers who already own a complete short-span summary, or can create an owned, typed message rather than an arbitrary `Debug` object. That can amortize a loan and avoid Registry extension work. Buffering all ordinary traces until close instead would lose the live tail of long, parked and never-closed spans. Another experiment could use a dedicated `Subscriber` with application-owned correlation keys to avoid the measured extension allocation, at the cost of replacing Registry composition, parent context and reference tracking. First measure sparse polling and actual batch service at product-like 256-slot as well as 4,096-slot budgets.

**Evidence trail:** `0ea12e6b` pool and gated protocol, `6016071d` tracing boundary, `61214b2d` allocator and comparison code, `b1aa762b` concurrent CSV, `69e0f268` contention/lifetime tests, `df4823b1` held-reader comparison and summarizer, `2d541143` notification-free example. All work is in the standalone experiment and this discussion.
