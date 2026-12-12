---
type: Experiment
title: Lend free block IDs and leave the read heads in place
description: Fixed 64-bit directory, ordered block grants, and parked-emitter reclamation with a 16-emitter comparison against four-head probing.
resource: /experiments/tls-grants/README.md
status: experimental
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95fc2336ffe3r3JviH4YMLLQv', title: Replace trial routing with block-ID grants, force reclaim and spill races, and measure refusal versus returning and retrying an owned observation }
  - { resource: /design/tracing/tls-batch-instrumentation0.gpt63a.md, title: Four full probes despite 3,840 free slots and the 4,080-row held-reader case }
  - { resource: /experiments/tls-grants/src/lib.rs, title: Directory, stream cursor, predecessor and recall protocol }
  - { resource: /experiments/tls-grants/src/tests.rs, title: Preemption, order, stale grant, fragmentation, capacity and concurrent retry checks }
  - { resource: /experiments/tls-grants/examples/compare.rs, title: Shared real callback workload and controls }
  - { resource: /experiments/tls-grants/final.csv, title: Release trials at cd22d9d2 }
---

# Lend free block IDs and leave the read heads in place

**Keep the payloads in fixed rings. Give the writer the ID of one free ring for up to one block of writes.** A central reader can drain the published prefix even while that writer is suspended. On the [old four-probe counterexample](../../design/tracing/tls-batch-instrumentation0.gpt63a.md#what-happened-inside-the-successful-and-failed-searches), the next offer now takes ID 4. It doesn't try busy or full neighbors. The important new limitation is fragmentation: a free **slot** isn't always a free **block**.

## Ownership and costs

- **Directory:** one cache-aligned `AtomicU64` with one set bit per free ID, 1–64 blocks. An emitter clears the lowest set bit by compare-and-exchange; competing grants retry the returned mask, not a list of guessed rings. At most 64 attempts. Only block turnover normally writes this shared word. Under sustained exhaustion, requests for a new grant still read it on each failed offer. A single-reader/many-borrower ID queue is a possible replacement for larger pools; a bitmap makes the experiment's free set exact at one load.
- **Cursor:** `(pool identity, last generation + ID, remaining quota)` in TLS in the example. It owns no endpoint or allocation. One non-cloneable cursor represents one ordered stream; move it to continue that stream on another thread. One fresh run counter increment per **pool**, not per callback. There is no registry of participating threads.
- **Emit:** prepare a typed value, then take a short `try_lock` on that block's writer endpoint to validate the lease and push through `rtrb`. This is still one local atomic lock acquisition per typical row. `rtrb`'s tail release admits the value. The reader never takes that lock to read. At quota exhaustion the next offer requests a new ID. No waiting for a scan or handing over a private completed batch. A refusal returns `(reason, original_value)` including when an old grant races recall. The caller owns what happens next.
- **Order:** a new grant names the cursor's preceding `(ID, generation)` before the first push. The read head skips the successor until the previous generation has drained. Completely extracted blocks can release successor reads even while an old loan delays physical reuse (`cd22d9d2`). This is order within a cursor, not between unrelated cursors. Per-thread TLS alone does **not** order a span whose open and close arrive on different threads. For event sourcing one could pass a cursor with the single owner of a stream; multiple concurrent authors of that stream still need a sequencing rule.
- **Recall:** a full block returns to the directory after draining. On a scheduled recall visit the reader can also reclaim a partial block by confirming emptiness again *under* the writer loan, invalidating the grant and returning its ID. A parked writer between calls cannot block this. A paused writer inside a push can delay reuse of that block; earlier rows and other blocks remain readable. Generations never wrap; the last generation retires the ID permanently. A stale TLS cursor cannot write to a later incarnation. Readers must continue visiting even after an empty turn. This experiment has no production shutdown fence; join the writers and drain before dropping the reader.

**What can still go wrong:** four writers each use one slot from four 64-slot grants. Until the reader drains and recalls one, a fifth writer gets `NoGrant` with 252 slots unused. This is predictable block ownership, not general work conservation. The next useful comparison is smaller grant sizes and an earlier recall pass under pressure, measuring directory traffic, free-but-leased slots, and worst writer wait. A larger allocator alone doesn't resolve stranded tails.

## Results and reproduction

```sh
cd experiments/tls-grants
cargo +stable nextest run --release --locked --offline
cargo +stable clippy --all-targets --locked --offline -- -D warnings
cargo +stable run --release --locked --offline --example compare
```

[Original run](compare.csv) at `3db19a2f`; [final run](final.csv) at `cd22d9d2` after separating logical completion from reuse. Linux x86-64, Ryzen 7 5800X (16 logical CPUs), Rust stable 1.99.0, unpinned, four rotating trials per mode. Same [experimental tracing adapter](../tls-batch/src/capture.rs), one shared scoped Registry, 16 new threads, independent open/event/close triples, 64 × 64 inline slots and one reader visiting up to 32 rows per turn. Equal slot count, not identical metadata bytes. The grant reader requests partial recall every 256 sweeps and after emitters finish. All modes count rows through final drain, no Arrow or WAL. “Busy” in `walk` includes failed windows with any busy loan; in grants it denotes failed exclusive access or exhausted CAS retries. “Unavailable” means a full window versus no whole grant. Neither is a cache-miss measurement.

**Stopped reader:** 85 triples per thread, 4,080 rows, no recycling until every offer returns. In the final run `walk` lost 43 / 25 / 41 / 29 rows. `grant` delivered **4,080/4,080 in every trial**, using exactly 64 grants. The key is the geometry: 16 × ceil(255 / 64) = 64 blocks. No extra slots or retry. Retry is deliberately excluded here; an indefinitely blocked reader cannot supply credits.

**Concurrent reader:** 80,000 triples per thread. Exact sums across four final trials; throughput and CPU are medians. CPU is emitter thread time divided by original inputs, including retries, not elapsed delay.

| Mode | Drained / 15,360,000 | Busy / unavailable attempts | Million rows/s | Emitter CPU ns/input |
|---|---:|---:|---:|---:|
| Previous four-head walk | 12,628,933 | 289,065 / 2,442,002 | 22.31 | 445 |
| ID grant, discard refusal | 13,239,033 | 190 / 2,120,777 | 23.15 | 462 |
| ID grant, yield and retry same owned row | 15,360,000 | 236 / 465,104 | 25.09 | 462 |

The last mode **slows the emitter** until progress. It never re-runs the `tracing` callsite or formatting for a rejected push. It can wait indefinitely and is an overload control, not a suggested callback default. Fixed input counts do not fix arrival rates. Nonretry grant trials lost between 95,224 and 1,175,120 rows each; the CPU and throughput numbers are descriptive, not a general speedup. The harness verifies counts. Separately [seven release tests](src/tests.rs) include exact per-cursor contents for 24,000 rows with 12 writers sharing five blocks, real paused writes, a live sleeping emitter, and same-cursor cross-thread order under a reversed scan.

The result supports a **fallible owned-event submission API**, with retry or a credit wait outside `tracing`. It establishes neither a durable receipt nor a global FIFO cut. See the [event-sourcing review gates](../../design/tracing/tls-performance-handoff0.gpt63a.md#new-requirement-event-sourcing) before considering integration.
