---
type: DesignExperiment
title: Where the 16-emitter handoff loses rows
description: Paired measurements of writer probes, local capacity, reader service, scoped dispatch and geometry, with a bounded burst that survives a stopped reader.
resource: /design/tracing/tls-batch-instrumentation0.gpt63a.md
status: experimental
generated: { by: 'model:openai/gpt-6.3-astra#xhigh', at: 2026-12-12 }
sources:
  - { resource: 'opencode://ses_d95db4483ffeFRBO3eL3R0k7R6', title: Instrument the existing crate, run the geometry, CPU placement and finite burst trials, and audit exact losses }
  - { resource: /design/tracing/tls-batch-build0.gpt63a.md, title: Original ownership protocol, order counterexamples and baseline comparison }
  - { resource: /experiments/tls-batch/src/pool.rs, title: '11935e97: the measured search and single-load visibility path' }
  - { resource: /experiments/tls-batch/src/pool/tests.rs, title: '0fb2e379: writer and reader preemption, mixed probes and gated room witness' }
  - { resource: /experiments/tls-batch/src/capture.rs, title: Real bounded observation and stamp formation }
  - { resource: /experiments/tls-batch/examples/probe.rs, title: '78eb616c harness plus 18100e3c optional Linux placement control' }
  - { resource: /experiments/tls-batch/instrument.py, title: '08b768a7: case inputs, trial order, audit and summary' }
  - { resource: /experiments/tls-batch/measurements/heads0/runs.csv, title: 'ae560800: geometry and dispatch trials' }
  - { resource: /experiments/tls-batch/measurements/heads0/writers.csv, title: 'ae560800: per-emitter outcomes and probe distributions' }
  - { resource: /experiments/tls-batch/measurements/reader7/runs.csv, title: '0b57d28f: reader placement control' }
  - { resource: /experiments/tls-batch/measurements/burst85/runs.csv, title: '08b768a7: bounded stopped-reader burst' }
  - { resource: 'https://github.com/tokio-rs/tracing/blob/2d55f6faf9be83e7e4634129fb96813241aac2b8/tracing/src/span.rs', title: 'tracing 0.1.44: packaged span creation, dispatch clone and drop' }
  - { resource: 'https://github.com/tokio-rs/tracing/blob/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src/dispatcher.rs', title: 'tracing-core 0.1.36: packaged scoped and static dispatch representations' }
  - { resource: 'https://github.com/tokio-rs/tracing/blob/54ede4d5d85a536aed5485c5213011d9ec961935/tracing-subscriber/src/registry/sharded.rs', title: 'tracing-subscriber 0.3.23: per-span references and extension locks' }
  - { resource: 'https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs', title: 'try-lock 0.2.5: atomic exchange and release store' }
  - { resource: 'https://github.com/mgeier/rtrb/tree/5596032eda8043c5180ba05d9863e375f0890fbc/src', title: 'rtrb 0.4.1: cached cursors, release/acquire publication and slot retirement' }
---

# Where the 16-emitter handoff loses rows

**More slots covered a known burst. They did not give reliable 100% delivery under continuous load.** With the reader stopped, 16 emitters offering 255 rows each lost 25–37 rows per unprofiled trial on 64 × 64 and **zero in all eight trials** on 64 × 256. In the long workload no tested 16-emitter setting went four for four without loss in the unprofiled runs. Separating reader CPU time from emitter contention changes the outcome considerably.

The most revealing run delivered **3,839,999 of 3,840,000**. Its one failed offer encountered both busy and full heads. **37 of 64 rings had no successful writes in the entire timed interval**: at least 9,472 slots of the 16,384 went unused. A bigger global budget alone doesn't ensure that a particular offer can reach it.

**For the next reviewer:** [run and audit commands](/experiments/tls-batch/README.md#follow-up-where-do-the-losses-happen) · [main run ledger](/experiments/tls-batch/measurements/heads0/runs.csv) · [writer ledger](/experiments/tls-batch/measurements/heads0/writers.csv). Start at `heads0` run **50**, writer **13**. Then compare runs **0, 43, 58, 101** (same inputs, very different reader service). The [original build](tls-batch-build0.gpt63a.md) explains publication, cuts and why drain order can invert span order.

## The two integers and the exchange

[`ROUTE`](/experiments/tls-batch/src/pool.rs#L64) is two machine words on each participating thread:

1. **Hint**: which block to try first, *not* a slot offset. Initially a process-wide relaxed `fetch_add(1)` hands out a seed **once per participating thread**, not once per span or event. On success remember that block. After a failed window remember the candidate just beyond it.
2. **Stride**: the odd step `2 × seed + 1`, with wrapping arithmetic. For seed 3 and 64 heads, try **3, 10, 17, 24**. If 10 works, next time start at 10. If all four fail, next time start at 31; the *failed row* is already lost. Masking by 63 wraps around. Odd steps visit every power-of-two head set before repeating. Two threads can still collide.

The [exchange](/experiments/tls-batch/src/pool.rs#L172) is on **one Boolean beside the selected producer endpoint**. [`swap(true, Acquire)`](https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs#L165-L174) returns the previous bit. False: this caller can mutate that endpoint for one offer. True: someone else has it, so try the next candidate immediately. Even the failed exchange writes the line. The borrower [stores false with Release](https://github.com/seanmonstar/try-lock/blob/fd160ecd9105e8afcc43dbea450a0ef6e5128cce/src/lib.rs#L240-L244) on exit. No buffer pointer or TLS state changes hands.

The producer endpoint caches the actual next position. It checks space, refreshes the consumer head when apparently full, moves the completed 336-byte value into the ring and [release-stores the tail](https://github.com/mgeier/rtrb/blob/5596032eda8043c5180ba05d9863e375f0890fbc/src/lib.rs#L346-L357). That store admits a row. The consumer independently acquires that tail and later releases the read head. The full test followed by push doesn't need another loan. A busy writer can prevent *reuse* without preventing *reading*. The two close checks are loads; the pool never increments a common per-row sequence or occupancy count. Shutdown, outside these measurements, also tries each loan to fence earlier writers.

**Where cache lines can move:**

- Adjacent loan entries have 128-byte alignment. Different heads have different bits; writers converging on one head or switching heads still share its bit and cached cursors. The reader scans padded ring tails and returns space through the heads. These are true producer/consumer communication, as are the payload lines; padding can't remove them. `Arc<Shared>` is already owned by the layer and isn't cloned by `offer`.
- The original real-span workload has another shared write. [`Span::make_with`](https://github.com/tokio-rs/tracing/blob/2d55f6faf9be83e7e4634129fb96813241aac2b8/tracing/src/span.rs#L564-L575) constructs an [`Inner` that clones its Dispatch](https://github.com/tokio-rs/tracing/blob/2d55f6faf9be83e7e4634129fb96813241aac2b8/tracing/src/span.rs#L1509-L1514). With a [`Dispatch::new` scoped subscriber](https://github.com/tokio-rs/tracing/blob/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src/dispatcher.rs#L473-L481) this adds and later removes a reference to the **same subscriber Arc per span**. The scoped-default count itself is changed at scope entry/exit, read on lookup. Registry operations include [per-span reference changes](https://github.com/tokio-rs/tracing/blob/54ede4d5d85a536aed5485c5213011d9ec961935/tracing-subscriber/src/registry/sharded.rs#L341-L364), extension locks and a boxed tracking key. The capture ordinal is thread-local. The offer bound doesn't cover the entire tracing stack.
- `static` compares two public representations of the **same Registry** in fresh processes. Both install a global clone and use `with_default` per worker. `arc` scopes the original dispatch. `static` scopes a clone read back from the [global default, which holds a static reference](https://github.com/tokio-rs/tracing/blob/10a9e838a35e6ded79d66af246be2ee05417136d/tracing-core/src/dispatcher.rs#L299-L331). Same scoped lookup, no per-span subscriber Arc traffic in the latter. The global default lives for the process; this is an isolation control, not a deployment recommendation.

## What changed in the measurement

The [new probe](/experiments/tls-batch/examples/probe.rs) runs one case per process on Linux 7.3.0-debplus.2, Ryzen 7 5800X (8 cores, 16 logical CPUs), release rustc 1.102.0-nightly `0d885462f`. Same real workload as [the earlier comparison](/experiments/tls-batch/examples/compare.rs): one shared Registry, `info_span!` with worker and item, explicit-parent `info!` with two scalar values, drop the span. One reader moves up to 32 rows per turn into a preallocated batch, black-boxes it and clears it, yielding after a completely empty sweep. No WAL, rendering of arbitrary application values, or retry of rejected rows.

Setup touches every slot and drains the pool. Only that thread takes seed 0. Each emitter warms 128 cycles through the tracing hooks without queue admission; its first timed offer initializes its route. Seeds 1–16 have distinct initial homes for all the 16-emitter multi-head cases. Assignment to worker IDs is scheduler-dependent. This controls starting geometry, not arbitrary pre-existing TLS hints. The previous comparison warmed *through* the queue, reused a process and did not run under `perf`. Preserve the [older CSV](/experiments/tls-batch/compare.csv) as its own evidence; the earlier eight-emitter zero-loss result didn't repeat reliably here.

`off` uses ordinary offers and visits. Both halves tally exact local outcomes and intact triples, sample one offer every 257 attempts with `Instant`, time each emitter with thread CPU clocks, and record reader CPU, process CPU and wall time through a full empty sweep **after** all writers finish. `finished.fetch_add` runs once per writer. `on` adds:

- [`offer_profiled`](/experiments/tls-batch/src/pool.rs#L148) returns stack-local busy/full counts and successful block. Compile-time selection excludes those counts on the ordinary path. After loan release, a preallocated **per-emitter** ledger records successful retry depth, switches relative to the previous success (even across misses), mixed outcomes and successes by ring. No new shared hot tally, observer inside the loan, or log writes in the measured loop.
- [`visit_profiled`](/experiments/tls-batch/src/pool.rs#L222) reuses the existing `slots()` load. Two reader-local histograms count rows visible before extraction and rows taken. A separate 2,048-sweep empty scan times hot quiescent metadata before launch. No extra global occupancy pass. A busy reader and a descheduled reader sample pressure very differently.
- [The collector](/experiments/tls-batch/instrument.py) rotates case order, alternates adjacent on/off order over four repetitions, and joins ledgers only after each run. It checks accepted plus rejected against attempts, accepted against drained, retry depth against failed probes, per-ring totals and both reader histograms. A zero latency sample count means **unobserved**. In run 50 even the one real rejection had zero latency samples.

These are matched inputs, not identical scheduler traces. Adding local counters can change the race and code layout; compare both halves. One offered row is one callback. A complete triple means three admissions, not contiguous or in-order delivery. Counts are conservation checks; the separate [unique-ID test](/experiments/tls-batch/tests/contention.rs) checks actual payload identities.

## How much does a bigger pool buy?

**Unpinned, active reader.** Each cell of the rejection column is one unprofiled trial, out of **3,840,000** attempts (16 × 80,000 × 3) or 1,920,000 at eight threads. Drained is the exact four-trial sum for each instrumentation setting. Rates and costs are medians of individual **off** trials: millions of drained rows per wall second, emitter CPU ns/attempt, process CPU ns/drained, and sampled hit/reject offer p99 ns. These count useful output, not how fast the producers can drop.

| Case: heads × depth / probes | Off rejected, four runs | Off drained | On drained | M/s | CPU emit / process | p99 hit / reject |
|---|---|---:|---:|---:|---:|---:|
| `eight` 64 × 64 / 4 | 3 / 19,031 / 40,007 / 7 | 7,620,952 | 7,589,135 | 22.62 | 334 / 381 | 145 / 170 |
| `one` 1 × 4096 / 1 | 3,133,688 / 3,141,153 / 3,021,380 / 3,050,531 | 3,013,248 | 3,347,245 | 5.02 | 458 / 2,480 | 305 / 160 |
| `base` 64 × 64 / 4 | 264,215 / 2,106,870 / 385,004 / 260,485 | 12,343,426 | 12,999,444 | 23.94 | 442 / 520 | 150 / 270 |
| `split` 128 × 32 / 4 | 371,120 / 99,911 / 1,353,850 / 83,742 | 13,451,377 | 13,141,027 | 24.71 | 442 / 517 | 165 / 230 |
| `deep` 64 × 256 / 4 | 132,062 / 1,474,056 / 871,991 / 933,902 | 11,947,989 | 14,548,425 | 19.54 | 451 / 595 | 155 / 280 |
| `wide` 256 × 64 / 4 | 1,464,841 / 1,398,021 / 393,176 / 210,143 | 11,893,819 | 13,376,613 | 19.94 | 441 / 637 | 155 / 190 |
| `deep1k` 64 × 1024 / 4 | 108,268 / 624,492 / 661,517 / 1,416,140 | 12,549,583 | 13,896,310 | 21.10 | 435 / 551 | 205 / 275 |
| `search` 64 × 64 / 16 | 37,596 / 512,090 / 41,007 / 1,035,139 | 13,734,168 | 13,015,466 | 23.27 | 464 / 540 | 150 / 1,130 |
| `both` 64 × 256 / 16 | 945,777 / 576,598 / 367,513 / 11,017 | 13,459,095 | 14,891,413 | 21.26 | 459 / 558 | 175 / 1,180 |
| `static` 64 × 64 / 4 | 1,618,454 / 1,352,928 / 1,384,193 / 823,343 | 10,181,082 | 10,157,623 | 29.67 | 216 / 366 | 280 / 295 |

The unpinned 16-emitter **on** runs had exactly two zero-loss cases: `deep1k` run 71 and `both` run 75. No **off** case did. The profile isn't a neutral observer: `base` off/on median emitter CPU was 442/436 ns per attempt and delivered rates 23.94/24.98 M/s. `deep` was 451/434 ns and **19.54/25.86 M/s**; `search` was 464/496 ns and 23.27/20.19 M/s. No single overhead correction makes these interchangeable.

**Heads vs depth.** `base` and `split` each hold 4,096 rows, `deep` and `wide` each hold 16,384. Modeled requested bytes respectively 1,411,656 / 1,446,984 and 5,540,424 / 5,646,408; `deep1k` holds 65,536 for 22,055,496 bytes. Add the 10,752-byte worker batch, allocator and application costs, and profiling scratch. Depth buys time before leaving a home. Width buys alternative writers at the price of more heads to inspect: median off idle CPU per sweep **137 / 297 / 131 / 577 ns** for base / split / deep / wide. These are hot scans, not wake or end-to-end latency.

## What happened inside the successful and failed searches?

Pooled **on** totals for the same continuous runs. Full and busy count **individual probes** including retries that went on to succeed. First is a successful first probe. Dominance sums each ring's largest writer contribution within each trial and divides by all accepted rows; it describes concentration, not simultaneous collisions. The last column is the fraction of reader turns that took nothing.

| Case | First hits | Full probes | Busy probes | Mixed failed offers | Switches | Dominance | Empty turns |
|---|---:|---:|---:|---:|---:|---:|---:|
| one | 3,347,245 | 173,562 | 11,839,193 | 0 | 0 | 9.88% | 32.53% |
| base | 12,982,829 | 9,071,054 | 396,126 | 367,689 | 18,188 | 48.51% | 87.84% |
| split | 13,089,196 | 8,826,307 | 114,774 | 105,651 | 53,973 | 41.73% | 93.20% |
| deep | 14,536,226 | 3,151,914 | 112,625 | 103,066 | 13,156 | 79.97% | 86.60% |
| wide | 13,291,711 | 7,998,834 | 46,950 | 39,825 | 88,956 | 52.51% | 95.81% |
| deep1k | 13,692,904 | 5,897,446 | 308,444 | 236,825 | 234,425 | 61.30% | 85.07% |
| search | 12,949,308 | 33,120,243 | 4,598,773 | 2,047,752 | 66,466 | 32.50% | 88.00% |
| static | 8,880,751 | 20,673,259 | 2,577,190 | 2,035,385 | 1,475,137 | 14.62% | 85.38% |

- **The aggregate `Busy` label hides fullness.** `base` had 1,992,866 all-full rejects and 367,690 rejects involving a busy head. Just **one** of the latter was purely busy. There were also 1,758 mixed searches that succeeded. Successful retry depths 0/1/2/3 were 12,982,829 / 10,622 / 3,645 / 2,348. First choice worked for 99.872% of successes but only 84.524% of attempts. Each search exchanges one Boolean per probe: 22,466,624 exchanges for 15,360,000 attempts, versus 50,734,482 with `search`. The longer search's reject p99 cost matters precisely when shedding.
- **The reader doesn't observe the times it misses.** In 179,248 base sweeps only 83 were entirely quiet. Of 11,471,872 turns, 10,076,482 were empty, 25,392 took the full 32-row quantum and 10,993 saw all 64 slots committed. Nonempty turns averaged 9.32 rows (`wide`: 22.63). Those counts neither contradict the millions of full probes nor prove spare room at a given rejection. A descheduled worker takes no samples.
- **Exact unused space is sometimes knowable without extra loads.** Run 50 used only 27 rings after empty setup. The complete accepted-ring ledgers, not a read-depth sample, establish the other 37 were never populated. Writer 13 got 239,999 successes: 83,795 on ring 1 and 156,204 on ring 19. Its one mixed miss left 79,999 complete triples. The ledger doesn't say which callback lost, or which four heads it tried then. A [separate deterministic gate](/experiments/tls-batch/src/pool/tests.rs#L171) filled heads 0–3 only, fixed both producer and reader progress and forced hint 0, stride 1. The offer failed after four full probes with **3,840 of 4,096 slots free**. The next offer reached head 4. This proves reachability loss, not its general frequency.

## Reader availability and upstream costs

Seventeen runnable participants share 16 logical CPUs before other host work. For `base` off, reader CPU / elapsed was **88.9%, 47.9%, 88.9%, 90.7%** respectively. At 47.9%, the least successful emitter got 91,013 of 240,000 offers through. This ratio includes waits/yields and scheduling effects; it isn't a measured preemption trace.

In the [placement control](/experiments/tls-batch/measurements/reader7/runs.csv) the reader alone among these participants was allowed on logical CPU 7. Emitters used the other 15, including SMT sibling 15. Other tasks could still run on 7. It changes emitter scheduling too. Four **off** loss counts out of 3,840,000 each:

| Case | Rejections by trial | Off drained total | Zero-loss trials off / on |
|---|---|---:|---:|
| base | 474,151 / 0 / 47,863 / 284 | 14,837,702 | 1 / 0 |
| deep | 641,929 / 68,493 / 8,898 / 44,871 | 14,595,809 | 0 / 0 |
| wide | 3,820 / 358,646 / 10,842 / 33 | 14,986,659 | 0 / 0 |
| deep1k | 0 / 375,311 / 714,912 / 92,694 | 14,177,083 | 1 / 2 |
| both | 1,294,398 / 279,387 / 49,838 / 35,756 | 13,700,621 | 0 / 3 |
| static | 1,340,343 / 1,469,171 / 1,516,335 / 1,160,477 | 9,873,674 | 0 / 0 |

`both` on lost 0 / 0 / 0 / **14,724**; the corresponding off runs all lost rows. Even a successful trial with the reader getting almost a full CPU isn't transferable to a writer blocking on a put. Off `base` reader CPU per drained row was about 37 ns unpinned and 38 ns placed. At that cost 3.84 million rows need roughly **142 ms of reader CPU**. The unpinned trials lasted 145–150 ms. Their small margin explains why service gaps deserve attention alongside search cost; this is an observed ratio, not a capacity guarantee.

**Removing a shared update can make loss worse.** Off `static` vs `base` cut median emitter CPU per attempt from 442 to 216 ns and raised drained rate from 23.94 to 29.67 M/s, but admitted **fewer** of the fixed attempts. The producers finished faster. `static` also cost 217 ns/attempt with the placement control. This includes dispatch representation, timing, contention, different success mixes and earlier saturation; don't attribute a 226 ns difference solely to one Arc operation. At fixed attempts the open-loop test doesn't hold arrival rate constant.

`perf stat` 7.3.4 could count unprivileged user-space events. Medians per attempt over whole **off processes**, including setup, 2,048 empty scans, warmup, measurement and output:

| Case | Cycles | Instructions | Generic cache references | Generic cache misses |
|---|---:|---:|---:|---:|
| base | 1,760 | 1,341 | 36.27 | 9.76 |
| static | 882 | 1,246 | 35.16 | 7.94 |
| one | 1,790 | 1,055 | 15.31 | 5.70 |
| search | 1,864 | 1,374 | 42.19 | 11.65 |

`perf c2c` could not open `ibs_op//u` as this user. No line-level attribution. The generic hardware events are machine-specific, include different volumes of successful payload movement and cannot identify coherence transfers, false sharing or which object missed. `one` has the fewest generic misses here and by far the most busy probes. Neither is a proxy for the other.

## Stops, finite bursts and the 100% question

- One nominal 2 ms delay before the first scan (`pause`) yielded actual release-to-scan intervals, including the start barrier, of **2.13–5.73 ms** off at the base geometry and **2.09–16.54 ms** at `deep1k`. Off loss counts: `paused` 194,245 / 509,320 / 754,374 / 67,731; `buffered` 1,067,016 / 1,585,220 / 1,503,247 / 1,742,991. Whole-run totals cannot isolate losses during that single pause. With `held`, the reader couldn't recycle until **all** offers returned. Each long run filled and later drained 4,096; **3,835,904 failed**. Some writers had zero successes.
- [The smaller stopped-reader experiment](/experiments/tls-batch/measurements/burst85/runs.csv) fixes the work at 85 triples per thread, **4,080** attempts total. With 4,096 slots the four off runs rejected **28 / 37 / 26 / 25** and the on runs **34 / 29 / 41 / 30**. With 64 × 256, all runs delivered **4,080/4,080**. [All profiled writers](/experiments/tls-batch/measurements/burst85/writers.csv) stayed on their initial head with no losing probes. For this initial condition the reason is structural: 16 distinct empty homes, only 255 writes to each, no other borrowers or close. Count evidence only; the burst is too small for tail timing.
- The [gates](/experiments/tls-batch/src/pool/tests.rs) still drain an older prefix during a suspended write, then the new row before unlock. A [new read gate](/experiments/tls-batch/src/pool/tests.rs#L228) suspends a reader after moving a value but before iterator drop. The old slot remains unavailable, a writer reaches a spare, further offers fail, and release safely restores capacity. All 15 release tests, Clippy with warnings denied and format check passed.

**A finite allowance is defensible only with stated inputs.** In this run a home sized for the complete burst was sufficient. Long-lived thread churn, initial collisions, migration to spares, larger bursts and a stopped reader invalidate that premise. No finite best-effort pool can admit arbitrary demand through an unbounded service gap without another way to handle overload. For an event source, a `Reject` is a real missing input if the caller discards it. Successful handoff is neither durability nor ordering: ring-local FIFO permits even one thread's spill to overtake earlier rows, and the [real cross-thread test](/experiments/tls-batch/src/pool/tests.rs#L149) observes close before open. The benchmark does not assign WAL sequence, verify replay or give an event-sourcing receipt.

## Reproduce or extend

The [crate guide](/experiments/tls-batch/README.md#follow-up-where-do-the-losses-happen) has build, run and audit commands. Preserve the joins **within** each directory: `run` identifies a process, `id` a writer within that process. `cycles` is triples per thread; `cycles:u` is a hardware event. `full_miss` means every probe in the window was full, `busy_miss` any unsuccessful window involving a busy loan, `mixed_miss` their busy subset also seeing full. Blank off-only profile fields were not collected. To inspect the single missing row case from the crate directory:

```sh
python3 -B - <<'PY'
from pathlib import Path
from instrument import audit, load
root = Path('measurements/heads0')
run = next(r for r in audit(root)['deep', 'on'] if r['run'] == 50)
print({k: run[k] for k in ('attempts', 'drained', 'mixed_miss', 'active_heads')})
print(next(w for w in load(root/'writers.csv') if w['run'] == 50 and w['id'] == 13))
PY
```

**Revision bindings:** `11935e973b6812e5a97530fd119e983eacb75de3` instrumentation; `78eb616c1c07030eb141daa4ad467da5a6dc6450` main harness → `ae560800126ac4ef438bc208653f1cee7783d85b` `heads0`; `18100e3c2b8ceed7beb0e454e3062f4882bd0f94` placement-capable binary → `0b57d28fa2883eaef217ed8b75b2872b1e79070d` `reader7` and `08b768a700032a4c45e9b995c63dde269a3c525d` `burst85` with its opt-in case label; `0fb2e3794a5d3303e4e29705899721a2eb93c599` read gate. The first two sets used `--perf`; the short burst didn't. The newer harness can replay the original cases without placement.

**Next measurements:** hold external arrival rate fixed across Arc/static; sample bounded inter-sweep gaps and correlate with time-binned local misses, avoiding a shared per-offer timestamp or counter; then replay a measured downstream service pattern. Compare a bounded fallback search against the current four probes on exact lost inputs and reject tail latency. Before selecting any geometry, specify the largest burst, longest recycling gap, sharing of initial homes, and what the caller does on the **first** rejection.
