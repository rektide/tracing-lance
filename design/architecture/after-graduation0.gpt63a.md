---
type: DesignAssessment
title: "After graduation: what I would build on, and where the guarantees stop"
description: "Review of 5a6a84f7..b784ed44: new public-API controls for receipts, scope, fidelity and failure; the four crates' standing; priorities before wider use."
resource: /design/architecture/after-graduation0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Review the four graduated crates, run release suites and new boundary probes, and recommend a next product exercise' }
  - { resource: 'opencode://ses_d606535a8ffeMB7fnzR728oj3V', title: 'Sol follow-up: source review of retained replay and advice on interrupted puts; no independent runtime result' }
  - { resource: /design/architecture/defects.md, title: Original 19 cases and reported G1–G8 closure status at b784ed44 }
  - { resource: /design/architecture/graduation0-syn0.gpt63a.md, title: The prior decision and next assignment }
  - { resource: /crates/lance/src/writer.rs, title: 'Admission, taint and cumulative receipt accounting' }
  - { resource: /crates/lance/src/receipt.rs, title: Shard identity creation and directory publication }
  - { resource: /crates/lance/src/reader.rs, title: Checkpoint validation and replay scope }
  - { resource: /crates/lance/tests/row_and_column_qualification.rs, title: 'Process-kill, resume, typed Column and detachment controls' }
  - { resource: /crates/lance/tests/replay_integrity.rs, title: 'Retained WAL success, corruption and fault-injection cases' }
  - { resource: 'https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/write/writer.rs', title: 'Lance 15 WAL-only queue and watcher sequence, checked in cached Cargo source' }
  - { resource: /crates/capture/src/subscriber.rs, title: Moved span metadata and TLS parent resolution }
  - { resource: /crates/event/src/lib.rs, title: Stamp counter and thread prefix used for the accelerated boundary test }
  - { resource: /crates/arrow/src/lib.rs, title: Promotion and inline versus spill traversal }
  - { resource: /crates/column/src/frontends.rs, title: Packed subscriber ID and exported stamp }
  - { resource: /crates/arrow/src/tap.rs, title: Optional batch admission and EOF }
  - { resource: /crates/flight-recorder/src/column.rs, title: 'Retention, manual control and worker lifecycle' }
  - { resource: /crates/flight-recorder/tests/flight_recorder_suite.rs, title: 'Continuous Row recording with a recorder versus Column with a batch tap' }
  - { resource: /crates/topology/src/compio_core.rs, title: 'Local admission, stop and flush lifecycle' }
  - { resource: /experiments/shared-recording-exercise/Cargo.toml, title: Comparator implementations still selected by the old scorecard }
---

# After graduation: what I would build on, and where the guarantees stop

**Keep all four crates where they are.** They each have a distinct user and a
real implementation. The most important thing to graduate next is a **way to
use them together**. I'd make the first one answer “what happened to this
request, and how much of the answer survived?” across two application starts.

I recorded two requests, recovered all six observations, and still got **two
possible parents for each error**. In another run all four submitted rows
landed, yet the last successful receipt said two. And on concurrent first
open, two callers got receipts for **different shards at the same path**.
Counting outputs misses each of these failures.

**Repair order:** secure writer ownership and interrupted writes first
(W8, W6), then check what a receipt covers (W7, G2). In parallel, give
recordings a scope (F6–F8) and make a stopped reader observable to its
writers (I2–I3, Z6). Before claiming full capture, settle the field cases
even if every transport test is green. [Repair register](defects.md#reproduce-and-close)
has acceptance conditions. [Recording horizons](recording-horizons0.gpt63a.md)
describes what I'd build with the result.

## What earned its place

| Offering | I would use it for | Where I'd draw the line today |
|---|---|---|
| **Row** | Default live intake, arbitrary processors, incremental access to quiet writers. Use the Registry layer as a compatibility control alongside the direct subscriber. | A successful queue operation doesn't attest to every field. Mixed occurrences can change order. |
| **Column** | Fast analytical batches with an explicit projection. The [owner-projected Arrow conversion](../../crates/column/src/zero_copy.rs#L8-L39), [origin check](../../crates/column/src/convert.rs#L153-L168) and [detachment](../../crates/column/src/convert.rs#L493-L506) are good library boundaries. | Use an age or publication policy for sparse traffic. Budget retained buffers, including downstream views. |
| **Lance** | Local retained history with explicit acceptance, real process-death replay, and independent reads. The [Row and Column tests](../../crates/lance/tests/row_and_column_qualification.rs#L423-L541) run a useful protocol. Keep the independent Cargo workspace. | Scope claims to local `ProcessCrashAtomic` and retained entries. Don't acknowledge a business operation from a count alone. |
| **Flight recorder** | Select expensive context on demand. Shared trigger and ancestor policy with different Row and Column storage is exactly the kind of reuse worth keeping. | A selected incident can be incomplete. The Column worker needs stronger defaults and failure handling before it can own the only reader. |
| **Topology** | Placement experiments, elastic Row workers, and real `compio` Arrow IPC. The [per-request barriers](../../crates/topology/src/elastic.rs#L377-L450) and worker failure replies are meaningful improvements. | Local endpoint success, shutdown and flush don't yet compose. L3 discovery [sets `numa_node: 0`](../../crates/topology/src/placement.rs#L189-L237); don't infer measured NUMA locality. |

### The missing assembly

Look closely at the [healthy continuous recording test](../../crates/flight-recorder/tests/flight_recorder_suite.rs#L1407-L1537).
Row sends 5,000 native events to a required Arrow processor and taps an
actual `RowFlightRecorder`. Column sends ordinary `tracing` through a
required converter and a batch-counting tap. **No `ColumnFlightRecorder`
participates in that half.** Both controls are useful. Neither shows the
complete `tracing` → history **plus** incident → independent replay story.

There's a good reason. The [Column recorder consumes the tile](../../crates/flight-recorder/src/column.rs#L359-L427)
and can skip conversion entirely. The continuous writer needs that same
tile converted now. Starting two readers on the pool would divide the
stream. For continuous use, convert once and select over that stream;
retain the tile-native recorder for the incident-only case. [These modes
deserve different recipes](recording-horizons0.gpt63a.md#an-incident-can-be-a-selection-over-a-recording).

## Writer ownership and receipts

### W8 — two successful first opens, one discoverable shard

I released two OS threads from a barrier. Each called
`LanceWalWriter::open` on the same **absent** directory, source `"two-init"`,
same schema and default options, wrote a two-row batch and closed. Both
returned success. These are the leading digits of the shard UUIDs on the
run where I also checked explicit lookup:

| Reader after both closes | Shard | Rows |
|---|---|---:|
| `open_uri` with first receipt | `0709ecfd…` | 2 |
| `open_uri` with second receipt | `d7fc1c41…` | 2 |
| `open(dir)` from metadata | `0709ecfd…` | 2 |

Both sets of bytes survived. The directory forgot how to find the other
successful writer. [Initialization checks existence, creates a UUID and
renames over the metadata file](../../crates/lance/src/receipt.rs#L307-L361).
Atomic replacement protects against a partial file; it doesn't elect an
owner. Epoch fencing inside a shard can't arbitrate two different UUIDs.

**First fix:** enforce one live writer per local directory, acquiring
ownership *before* creating the identity or scanning the prefix. Publish
initial identity without replacement. Test that the loser is rejected or
reopens the winner's identity through a serialized handover. On existing
directories [the scan also precedes fencing](../../crates/lance/src/writer.rs#L147-L179).
Exercise a last old-writer commit between scan and takeover; that second
schedule is a review question, not part of the first-open reproduction.

### W6 — a cancelled wait can invalidate the next receipt

Two two-row writes to a new, local WAL-only shard. Normal execution returned
cumulative counts 2 and 4, and replay after the first checkpoint yielded
exactly `[3, 4]`. On a second shard I changed the buffering and stopped
waiting for the first put:

| Step | Observed |
|---|---|
| 64 MiB buffer trigger, 150 ms periodic flush, 20 ms caller timeout | `Elapsed`, `is_tainted() == false` |
| Independently read after another 280 ms | Entry 1 already contained two rows |
| Submit the other two rows on the same writer | Success, epoch 1, entry 2, `rows_in_entry=2`, **`cumulative_rows=2`** |
| Independent replay, then close | Two entries of two rows each, **four rows**, close `Ok` |

This is **neither spontaneous loss nor a duplicate**. It is a false account of
the prefix. [Lance enqueues before awaiting its watcher](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/write/writer.rs#L1830-L1893).
Dropping [our future](../../crates/lance/src/writer.rs#L260-L292) bypasses
both the error branch and the success accounting. The useful
[after-publication fault test](../../crates/lance/tests/replay_integrity.rs#L415-L482)
explicitly sets taint after a completed call; it doesn't exercise cancellation.

**Smallest repair (W6):** mark the writer uncertain *before* awaiting a put.
Clear that state only once the result and its accounting are settled. Withhold
further successful receipts until reconciled. Prefer a single writer task
that finishes admitted work even when its caller drops the reply. Reopening
recovers counts, not whether a particular business event should be retried.
For that, persist a caller-known event or request key and let the caller ask
about the earlier attempt.

### W7 and G2 — valid position, invented total

I changed only `cumulative_rows` from 2 to 200 on the valid first
checkpoint. The reader returned the correct two remaining rows and a new
checkpoint at **202**. It [validates offsets](../../crates/lance/src/reader.rs#L270-L309)
but [carries the count forward](../../crates/lance/src/reader.rs#L413-L425).
Derive or verify it against trusted prefix evidence. Give replay an optional
expected receipt to cover: a contiguous range ending at the highest visible
entry cannot by itself prove that the promised last entry is still there.
Check the actual put boundary. [Our code subtracts one](../../crates/lance/src/writer.rs#L279-L290)
from what [Lance calls a best-effort hint](https://github.com/lance-format/lance/blob/0134628aa9d3964dabfef3479178c0eb8e0a934c/rust/lance/src/dataset/mem_wal/wal.rs#L965-L970).
The observed W6 mismatch is in the count; entry 2 was correct in that run.

## Fix alongside it: the recording needs a scope

**F6 — restart.** I launched the same executable twice on one retained shard.
Each fresh process ran `RingweaveSubscriber`, opened `request` with a different
`run` field, emitted a 503 explicitly parented to it, then closed the span.
Receipts were `(epoch 1, entry 1, total 3)` and `(epoch 2, entry 3, total 6)`.
Both opens had stamp `281543696187393`. Both errors referred to it. Each
[replay entry](../../crates/lance/src/reader.rs#L152-L181) has a usable epoch
for this particular experiment. Flattening `report.batches` and joining on
stamp loses that distinction. **The bytes are intact. The join is ambiguous.**

Use `(capture_run, open_stamp)` for a span. Carry `capture_run` with the batch
or a bound run description, not necessarily as a repeated string column. One
capture can span multiple shards or writer epochs. A writer epoch is only a
substitute if that one-to-one relationship is enforced.

**F7 — nested dispatch.** Even within one process, enter a span under
subscriber A and install an independent subscriber B for one implicit-parent
`info!` on the same thread. B exported the stamp of A's open as its parent,
on both direct subscribers. The [Row](../../crates/capture/src/subscriber.rs#L617-L632)
and [Column](../../crates/column/src/frontends.rs#L1343-L1366) current-span stacks
are thread-local but not scoped by subscriber. Key the entered context by
subscriber, including `current_span`, not just the metadata cache.

**F8 — long runs, accelerated boundary.** The moved-span fix makes the metadata
available on another worker, but the [Row](../../crates/capture/src/subscriber.rs#L553-L581)
and [Column](../../crates/column/src/frontends.rs#L1264-L1305) subscribers
retain only 36 ordinal bits in opens. The [raw counter](../../crates/event/src/lib.rs#L180-L196)
advances for other events too. In a scratch build I added only a setter for
that TLS ordinal. On one thread, set it to `0` and then `1 << 36`, each time
running the same `info_span!(parent: None, "request", n=ordinal)` callsite,
an explicitly parented error and a close. Both Row opens exported
`281543696187393`; both Column opens exported `281474976710657`. The second
error in each pair pointed at the recycled key.

That's about 19 hours at one million stamp allocations/s on one thread;
the test jumped the counter, not the clock. The 16-bit thread prefix is a
separate, untested rollover under thread churn. Keep lookup handles distinct
from persistent occurrence identities. Rotate the namespace before reuse and
test a span that stays live across the transition.

## Fidelity: ask whether two histories can still be distinguished

**F9.** With real Row callbacks and `status:u64` promoted, `status=-3_i64,
status=1_u64` and the reverse both became promoted `1` plus extra `I64(-3)`.
Likewise `"start", 2` and `2, "start"`. A reader cannot recover the intended
last value in both histories. [Row promotes a later matching scalar](../../crates/arrow/src/lib.rs#L616-L665)
and [visits inline values before spill](../../crates/arrow/src/lib.rs#L730-L760).
Column's per-key masks are a good precedent. For Row, preserve occurrence
order **before splitting storage**, or retain an ordered list and derive
the promoted projection from it.

**G5.** `info!(status=42_u64, payload=big.as_str())` with 65,536 bytes of
text, a 128 KiB spill ring, debug rendering enabled and `Authoritative`
produced one row, status 42, **no payload and zero drops**. The
[visitor](../../crates/capture/src/lib.rs#L669-L709) can lose a field before
admission. A full recording needs a refusal or a counted, attributable omission.
Larger transport buffers don't change the field codec.

## Lifecycle: the same pool has different guarantees under different drivers

| ID | Reproduction and observation | What should change |
|---|---|---|
| I2 | One slot, two capped tiles, `Authoritative`, default Column recorder. Feed two healthy tiles with explicit publication and process both. A third error waited with two held, no free tile and one waiter. `trigger_now()` released it. With `with_pool_write_headroom(1)` it completed unaided. | Make the [safe budget](../../crates/flight-recorder/src/column.rs#L141-L154) automatic for a capped pool or reject an impossible configuration. A recorder must be able to accept its trigger. |
| I3 | Panic in the spawned Column recorder's output callback, then join it. `is_closed=false`, `is_aborted=false`, and a new direct offer returned `Ok(())` without a reader. | Share the [ordinary Column consumer's unwind guard](../../crates/column/src/convert.rs#L575-L620) with the [recorder](../../crates/flight-recorder/src/column.rs#L479-L494). Wake waiters and surface terminal failure. |
| I4 | Arm the manual flag after one healthy unit is already in history. With no more input and no timer, nothing arrived in 150 ms; the row appeared at close. With 10 ms max age it arrived before close. | Give the control its own wakeup. [Idle trigger service](../../crates/flight-recorder/src/column.rs#L430-L475) shouldn't depend on a tile age option. Direct `trigger_now()` is a different, synchronous operation. |
| Z5 | Bound `compio` sink, local and mailbox capacities one each, no drainer yet. Three `try_emit_local` calls returned `Ok(())`; the third incremented drops. | [Return binding and admission separately](../../crates/topology/src/frontend.rs#L172-L193). A binding is not a receipt. Decide explicitly how synchronous callbacks behave on a saturated cooperative thread. |
| Z6 | Real `IoUring` here. Stop and await `run_compio_drain_loop`; read back both admitted rows from Arrow IPC. The mailbox was sealed, yet `emit_local` accepted a late row, `pending_len=1`. A new flush stayed pending through 1,000 polls. | Fence local and remote admission together. Resolve pending and future flushes on normal stop and I/O failure. [Only the drain updates `flush_done`](../../crates/topology/src/compio_core.rs#L743-L831); [the control has no terminal result](../../crates/topology/src/compio_core.rs#L585-L615). |

**C5 — close after reservation.** The old C4 predicate case is fixed.
In an isolated copy I split `try_tap` at its existing private steps:
check open, reserve, pause, close from a clone, let `try_recv()` report
`Disconnected`, resume `send_reserved`. It returned true, counted one in
flight, and a second receive returned the row **after EOF**. The
[current test](../../crates/arrow/src/tap.rs#L1212-L1234) queues the row
*before* the first receive. Coordinate close with pending sends; count
unpublished reservations separately from delivered leases. This is a forced
interleaving, not an estimate of how often it occurs.

## Verification and limits

Reviewed 15 commits, `5a6a84f7..b784ed443e7baa656ee05e6081dd76377f61ca5e`.
Linux x86-64. Release nextest, locked, offline, all features, one test at
a time: **102/102 root, 11/11 isolated Lance, 13/13 shared exercise**.
Root and Lance Clippy passed with `-D warnings`; Cargo reports two unused
workspace dependency declarations. I didn't repeat throughput benchmarks.

- The [scorecard manifest](../../experiments/shared-recording-exercise/Cargo.toml)
  still points to experimental Column and zonal crates. Run it against the
  maintained crates. Freeze old implementations by revision once they stop
  answering a distinct comparison question.
- The [front page](../../README.md#workspace-crates) still lists seven crates
  and diagrams Row alone. Show both intake paths, link to the [maintained
  assemblies](index.md#which-parts-ran-together), and include the separate
  Lance test command. Blocking admission is only the first step for event
  sourcing.
- Old Column went 31/32: the 50 ms headroom trial exceeded its elapsed-time
  threshold at 46.3 ms, then passed alone. Use a barrier for correctness
  and measure latency separately. The standalone WAL and zonal experiment
  locks lack `boxcar` edges. In scratch copies with only locks regenerated
  offline, 15/15 and 12/12 passed. The new root and standalone Lance locks work.
- The diagnostics used release APIs except the C5 interleaving and F8 counter
  seed. The 150 ms recorder observations are watchdogs, not product latency
  targets. Local lab: `.test-agent/post-graduation/` (`check.py`, `src/main.rs`,
  `tap.py`, `wrap.py`, `receipt.rs`), ignored and not required to read this
  report. The independent Sol follow-up was source advice; the runtime results
  here are my own.
