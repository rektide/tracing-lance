---
type: DesignAssessment
title: What the pooled capture experiments settle
description: Compare a working prefix reader, a stop-slot exchange and a proposed columnar block lease; choose the next ordering, overload and fidelity tests.
resource: /design/tracing/tls-batch-comparison0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: Compare all three designs and decide what must be established before considering production use }
  - { resource: 'opencode://ses_d95db4483ffeFRBO3eL3R0k7R6', title: Astra xhigh pooled reader crate, tracing adapter and comparative experiments }
  - { resource: 'opencode://ses_d95db447affezoZQ3oWmaY8TlZ', title: G competing design using block-local admission and column storage }
  - { resource: /design/tracing/tls-batch-build0.gpt63a.md, title: Working pool, pressure results and limitations }
  - { resource: /design/tracing/tls-batch-alternative0.glm53.md, title: Proposed leaseword and retirement rules }
  - { resource: /design/tracing/tls-batch-stop-slot0.gpt63a.md, title: Independent stop marker design and four-slot witness }
  - { resource: /experiments/tls-batch/src/pool.rs, title: Endpoint loan, publication, per-ring cut and close }
  - { resource: /capture/src/worker.rs, title: Product FIFO ordering, durable control and one-batch append }
  - { resource: /storage/native/src/wal.rs, title: Limits of the existing native read path }
---

# What the pooled capture experiments settle

**Take the fixed ring pool forward as the next experimental baseline.** The reader needs access to the completed prefix, not ownership of the whole allocation. A thread that goes to sleep between calls owes no work and holds no queue capacity privately. The harder unresolved question is what order an application can observe after the reader visits those prefixes in a different order from admission.

## Three ways to leave a writer behind

| Design | What can be taken while the writer is suspended? | Price and standing |
|---|---|---|
| [Astra xhigh: fixed rings](tls-batch-build0.gpt63a.md), `b45de22c` | The consumer owns its read endpoint permanently. It can drain through the last published tail without acquiring the write endpoint. | [Working Rust crate](../../experiments/tls-batch/README.md). TLS remembers a preference and stride. One short writer loan per successful offer, with bounded fallback probes. A stalled loan can deny the spare slots of its ring and delay final shutdown. |
| [Parent: stop slot](tls-batch-stop-slot0.gpt63a.md), `b8d31b53` | Exchange a stop marker through the typed cells; the first unfinished cell terminates the old block even if its writer never resumes. A losing writer must recover the unadmitted row or count its loss. | [One-block witness](../../experiments/tls-stop-slot/src/main.rs), not a full transport. Distinguishes **closing admission** from **reclaiming storage**. Extra exchanges and pointer traffic. Investigate if an unfinished loan preventing the ring pool from sealing is a practical problem. |
| [G: columnar block lease](tls-batch-alternative0.glm53.md), `c8f2d8ee` | Proposed: one atomic state transition decides whether the newest row belongs to the old block. The processor can harvest the earlier rows; the writer can redo a losing row from owned data without calling user code again. | Design only. Valuable distinction between committed row count and variable-length byte extent. Reuse, bounds and Arrow ownership need new proofs before relying on it. |

The [library study](tls-batch-libraries0.gpt62s.md) explains why lending an `rtrb` producer endpoint **across** callbacks would strand it. Astra instead lends it for one push. No process-wide registry of TLS addresses is needed. The pool supplies storage; the read head decides which block to visit; a driver decides when to call it; a batch builder owns extracted rows; the publisher alone establishes WAL order and success. These are separable responsibilities even if one OS worker implements the last four.

**Typed objects are practical.** The real `tracing` adapter snapshots borrowed fields and keeps static metadata, then moves a Rust value through the ring. Its [allocation probe](tls-batch-build0.gpt63a.md#pressure-and-actual-storage) saw zero allocations for 1,000 warmed short events including drain, but about one 32-byte allocation per warmed open/event/close cycle. The 336-byte experimental row permits four inline fields with small payloads. It does not implement the full [native/2 model](../../SCHEMA.md), including the production mapper and follows-from. It would be a mistake to size every ring slot for the largest legal production row. Compare a small typed header plus bounded owned spill for large values, with spill credits returned when the last user releases them. Avoid running formatters twice on a retry.

## What I would challenge before implementing G's variant

- **A long allocation lifetime doesn't authorize mutation.** [`Bytes::from_static`](https://docs.rs/bytes/1.12.2/bytes/struct.Bytes.html#method.from_static) takes `&'static [u8]`. A leaked array of atomics is not that slice. [`Buffer::from_bytes`](https://docs.rs/arrow-buffer/58.4.2/arrow_buffer/buffer/struct.Buffer.html#method.from_bytes) doesn't make it one. A writable pool still needs exclusive ownership for reuse. Start with a measured copy into owned Arrow buffers; only call a later implementation zero-copy after showing the safe conversion and how the last outstanding Arrow clone prevents recycling. A leak per run grows without bound across repeated starts.
- **A pause has no maximum duration.** Rechecking a cached lease every 64 local rows cannot rule out a generation wrapping while its thread executes zero instructions. A stale writer must not write even the pre-reservation offsets before proving its right to that incarnation. Keep the committed prefix in the authority word during reservation and the proposed end private until commit, or give an equivalent race-free protocol. Force generation exhaustion with tiny counters and refuse reuse rather than assuming the old handle is gone.
- **Bound unresolved blocks by credits.** A writer waiting to resolve an old block can lose a second reservation on the replacement. Reassigning a lane also doesn't retire the original suspended thread. Neither the number of lanes nor “one callback per thread” proves a bound on those outstanding claims. One alternative is to recover the prepared row into caller-owned staging and release the old claim before a single retry. Specify the no-spare case and the discoverable queue of full predecessors after a writer advances to its spare.
- **Separate transport geometry from WAL geometry.** A proposed 16K-row cut exceeds the [4,096-row entry ceiling](../../storage/native/src/wal.rs); [the writer](../../capture/src/worker.rs#L496-L533) also checks one batch per append. Several transport blocks can feed multiple normal bounded appends. An aggregate cut across lanes is not the existing FIFO barrier merely because every lane was sampled.

## First decision: what order must survive?

The [forced tests](../../experiments/tls-batch/src/pool/tests.rs) delivered `1,2,4,3` **from one emitter** after spill, and a close before its open across threads. These are different from missing rows. If one successful offer returns before another begins, today's FIFO orders them; a timestamp, callback-start stamp or consecutive worker sequence cannot recover that fact after reordering. For instance, reducing `status=503` then `status=200` in reverse gives the wrong final value.

I would first require **same-emitter order** and **open before dependent callbacks when the open was admitted**. These are proposed minimums for an experiment, not proof of equivalence to FIFO. Compare three variants:

1. **Single home, no spill.** A stable emitter route makes its order trivial. Measure localized drops under skew, particularly when other blocks are empty. It does not solve cross-thread relationships.
2. **Spill with a predecessor.** At each successful offer issue an internal `(ring, absolute accepted ordinal)` from that exclusively borrowed writer, published with the row. Carry the last successful ticket when changing rings and separately attach an admitted open's ticket to its tracked span before exposing the handle. A rejected open creates no dependency. Never hold the endpoint through a visitor. Test cross-thread handoff and reentrant close. A consumer may need to visit a predecessor first; bound any holding area, avoid blocking the sole drainer on debt it must itself drain, and include predecessors of sampled rows in any promised cut. A ticket to a **committed** row avoids waiting for a writer that merely reserved a number. This is a research option; it does not order unrelated emitters or two cross-thread updates by itself.
3. **FIFO as the contract control.** Race a flush with A opening after A's tail sample and B closing before B's sample. A vector alone can cover the close but omit the open. Decide whether to require a single barrier position, close a cut over explicit dependencies, or keep the FIFO. A WAL acknowledgement must include previously extracted rows and pending appends too. Keep shutdown and ambiguous-publication tests separate from draining a sample.

## Then put the consumer under real pressure

The [reported eight-emitter trial](tls-batch-build0.gpt63a.md#comparative-runs) drained 100% with 64 rings, 31.87% with one ring, and 12.46% with a shared `try_lock` FIFO. This is a fixed-attempt burst with inline records and an actively polling reader. The FIFO control moves up to 32 rows under its lock; it isn't the shipped worker. With the reader stopped, all variants filled their configured capacity; repeated failed pool probes cost CPU. Neither result predicts sustainable WAL throughput.

**Next comparison:** run the same typed callback path and a real single WAL writer with 256 and 4,096 total slots, equal payload budgets and a paced arrival rate. Include a lone quiet row, a busy neighbor, an intentionally stalled append, subsequent recovery, and an emitter paused across close. Report p99 application callback time, per-emitter loss reasons, complete **ordered** lifetimes, CPU per durable row, idle CPU and time through final WAL visibility. Preserve the [fault gates](native-build-flight0.gpt62a.md#publication-correction-at-the-lance-pin). If contention merely moves into a growing downstream backlog, extra rings buy burst tolerance, not durable capacity.
