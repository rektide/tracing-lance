---
type: ArchitectureSynthesis
title: "Toolkit architecture synthesis & swappable decision stack"
description: "Flagship-plus-peer toolkit model, seven-layer composable decision stack, verified trade-offs from Waves 1–2 and the 8/8 shared recording exercise, and graduation criteria."
resource: /design/architecture/toolkit-synthesis0.gemini-4-neon.md
status: draft
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-23 }
sources:
  - { resource: 'agy://93066a9d-27db-40c8-ba01-7b5702285c03', title: 'Parent session driving Wave 1–2 synthesis, toolkit hardening, and the 3-step walk forward' }
  - { resource: 'agy://ceca1498-5254-4280-a45c-24d2097fd1d9', title: 'Drafted the toolkit architecture synthesis and updated the architecture reading map' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Toolkit direction, complete flight recording contract, and capacity/backpressure separation' }
  - { resource: /design/architecture/toolkit-review0.gpt63a.md, title: 'Composition review findings and Exercise 5 post-producer-death specification' }
  - { resource: /design/architecture/index.md, title: 'Architecture reading map and wave inventory' }
  - { resource: /experiments/shared-recording-exercise/README.md, title: 'Post-hardening Row vs. Column 8/8 Ex1–Ex5 scorecard' }
  - { resource: /experiments/per-cpu-soa-pipeline/README.md, title: 'Columnar SoA micro-tile throughput, 256T RAM, L1D-cold, and FlightRecorder measurements' }
  - { resource: /experiments/zonal-compio-lanes/README.md, title: 'Grant-boundary rseq locality, elastic 1..=4 lane consolidation, and !Send compio jitter measurements' }
  - { resource: /experiments/rseq-shm-sidecar/README.md, title: 'Single-region P-CPU MAP_SHARED sidecar, real SIGKILL recovery, and untrusted-SHM throughput bounds' }
  - { resource: /experiments/zero-registry-frontends/README.md, title: 'RingweaveSubscriber, WeaveSpan, TapSite, and allocator impact benchmarks' }
  - { resource: /Cargo.toml, title: 'Eight current workspace crates and workspace forbid(unsafe_code) boundary' }
  - { resource: /crates/clock-rdtsc/src/lib.rs, title: 'Audited hardware counter leaf crate and fallback contract' }
  - { resource: /crates/cpu-hint/src/lib.rs, title: 'Audited zero-syscall CPU/NUMA hint leaf crate and fallback contract' }
  - { resource: /crates/arrow/src/tap.rs, title: 'Zero-copy BatchTap headroom-guarded optional consumer seam' }
---

# Toolkit architecture synthesis & swappable decision stack

Following the [decision brief](crossroads0.gpt63a.md), the
[composition review](toolkit-review0.gpt63a.md), and the post-hardening
[shared recording scorecard](../../experiments/shared-recording-exercise/README.md),
`tracing-lance` is converging on a **composable toolkit** rather than a single
monolithic collector. One flagship reference assembly covers general live capture
safely and simply; three specialized peer offerings earn their keep on distinct
**non-speed axes**—parked-thread RAM scaling, multi-domain locality and proactor
jitter, and host-death survival—without creating $N \times M$ forks.

## 1. Flagship and peer toolkit model

### Flagship offering: Row reference (`crates/*`)

The eight-crate [root workspace](../../Cargo.toml)
(`crates/{capture,event,lease,driver,metrics,arrow,clock-rdtsc,cpu-hint}`) is
the default reference collector:

- **Minimal `unsafe` surface:** `#![forbid(unsafe_code)]` is enforced across all
  six core crates. Platform intrinsics live solely inside two small audited
  `#![deny(unsafe_code)]` leaf crates—[`clock-rdtsc`](../../crates/clock-rdtsc/src/lib.rs)
  (~90 lines of `rdtsc`/`cntvct_el0` with `InstantClock` fallback) and
  [`cpu-hint`](../../crates/cpu-hint/src/lib.rs) (`rseq` TCB load `~0.5 ns` with
  `sched_getcpu` and `PortableThreadHash` fallbacks).
- **Live-prefix visibility and schema-agnostic transport:** Consumers borrow
  committed `rtrb` prefixes directly without waiting for full-block rotation
  (`9 µs` lone-`ERROR` transport visibility in Ex4b; `10.3 ms` into
  `ArrowProcessor` with opt-in `max_batch_age = 10ms`) and grow uncapped via
  segmented block directories (`Config::with_uncapped_blocks`, up to `2^24 - 1`
  blocks; `20,000/20,000` rows across 2 segments with verified wave-2 reuse).
- **Self-contained `RecordBatch`es:** `ArrowProcessor` embeds
  `Dictionary(UInt16, Utf8)` plus `ExtraValueTag` directly in `extra`
  (`decode_extra_row`). Independent readers decode every field occurrence with
  zero borrowed producer `SymbolDict`, cross-producer symbol-0 collisions
  (`cost` vs `count`) stay isolated, and bare `UInt16` fails with
  `Err(DecodeError::MissingExtraDictionary)`.
- **Explicit optional-consumer decoupling:** Seam #1
  ([`NonBlockingTap`](../../crates/lease/src/tap.rs), recycled slice copy) and
  Seam #2 ([`BatchTap`](../../crates/arrow/src/tap.rs), zero-copy
  `Arc<RecordBatch>`) isolate slow optional subscribers (`0.03–0.04 ms` emitter
  delay, `8/8` blocks free under a 50 ms barrier-held stall).
- **Verified completeness:** Passes the full **8/8 Exercise 5** independent
  post-producer-death contract (including `Layer::on_follows_from`, cross-worker
  span updates, signed `-3_i64` in `u64` schemas, `\u{0001}` control chars, and
  all negative verifier proofs).

### Three graduatable peer offerings

Each peer justifies separate ownership or deployment semantics rather than
duplicating Row:

1. **Column specialist ([`per-cpu-soa-pipeline`](../../experiments/per-cpu-soa-pipeline/README.md) → future `crates/column`):**
   Built for analytical and Arrow-first workloads where 1-core continuous Arrow
   throughput (**3.3×–4.7×** over AoS with `Registry`, **4.1×–5.7×** with
   zero-`Registry`, **10×–17×** with native 16B `SoaWeaveSpan`; **258.2 Mrow/s**
   pre-sealed 1-core consumer ceiling; **299.5 Mrow/s** zero-batch
   `SoaFlightRecorder`) and fixed $O(\text{CPUs})$ RAM (**6.9× less memory**
   under 256 threads: `8.69 MiB` / 16 active / 48 max tiles vs `60.00 MiB` / 320
   blocks on AoS) justify columnar ingress. Promotes caller-configured columns
   while routing type mismatches and unknown fields into lossless JSON `extra`.
   Passes **8/8 Exercise 5**, single-owner headroom (`Ex4d`), and all three
   trigger publication orders (`Ex4a`).
2. **Elastic zonal and `compio` runtime layer ([`zonal-compio-lanes`](../../experiments/zonal-compio-lanes/README.md) → future `trace-topology` / `trace-compio`):**
   Built for multi-socket/CCD locality, quiet-to-burst WAL workloads, and
   thread-per-core services. Uses [`trace-cpu-hint`](../../crates/cpu-hint/src/lib.rs)
   grant-boundary sampling (`0.57 ns/call` = `0.00055 ns/event` amortized) for
   **100.0% local-zone hit rate** (`144/144` migrations detected),
   `ElasticZonePool` (`1..=V`) for **4.0× lower idle WAL flush amplification**
   (`13` vs `52` idle flushes; `17.1` vs `4.3` rows/batch) while matching fixed
   4-worker bursts (`61.02 Mrow/s`), and `!Send` `compio` cooperative loops
   (`+0` extra OS threads, cutting saturated 16-CPU `100 µs` RPC p99 jitter by
   **1.76×**: `729.3 µs` vs `1,281.1 µs`).
3. **Crash-surviving SHM sidecar ([`rseq-shm-sidecar`](../../experiments/rseq-shm-sidecar/README.md) → future `trace-shm`):**
   Built for host-death survival (`SIGSEGV`/`SIGKILL`) and zero Arrow, Lance, or
   Tokio dependency bleed into host binaries. Maps one fixed $P$-CPU `MAP_SHARED`
   region (`8.07–12.07 MiB` across 1–256 threads) with offset-addressed
   `ShmSymbolTable` and hardened zero-TOCTOU volatile reads, recovering **100%
   of committed rows** across real mid-burst `SIGKILL` (`103,139` rows on 16T;
   `112,142` rows including `240/240` parked-thread events on 256T; `0`
   checksum, site, torn, or bounds errors).

## 2. The seven-layer swappable decision stack

Decomposing the collector into seven orthogonal layers keeps combinations such
as **`trace-topology` + Column** or **`RingweaveSubscriber` + Row/Column/SHM**
clean and composable without $N \times M$ forks.

```mermaid
flowchart TD
    frontend["1. Capture Front-End (TracingLayer | RingweaveSubscriber | WeaveSpan and TapSite)"]
    locality["2. Locality and Placement (Single | Static Shard | trace-cpu-hint Zone | Per-CPU Slot)"]
    geometry["3. Buffer Geometry and Ownership (Row rtrb | Column TileGuard SoA | Byte-Slab | SHM)"]
    policy["4. Capacity and Completeness (Capped Shed or Backpressure | Uncapped | Seal or Abort and Age)"]
    decoupling["5. Required vs Optional Seam (FanOut | NonBlockingTap Copy | BatchTap + Headroom)"]
    execution["6. Consumer Execution and Retention (DriverHandle | ElasticZonePool | Compio | Sidecar)"]
    sink["7. Durable Sink and Replay (In-RAM | Arrow IPC WAL | Lance MemWAL + Receipt)"]

    frontend --> locality --> geometry --> policy --> decoupling --> execution --> sink
```

| Layer | Responsibility | Swappable options | Shared contract / seam |
|---|---|---|---|
| **1. Capture Front-End** | Turn `tracing` or native calls into stamps, spans, and typed fields | `TracingLayer + Registry`; zero-`Registry` `RingweaveSubscriber` (`+51–56%` 16T); native 16B `WeaveSpan` + `TapSite` (`0.28 ns` dormant) | Emits `stamp`, `related`, `follows_from`, callsite metadata, and ordered field occurrences |
| **2. Locality & Placement** | Pick a cache-local write lane without thread-count stranding | Single pool; static shard; [`trace-cpu-hint`](../../crates/cpu-hint/src/lib.rs) grant-boundary zonal routing; per-CPU slot | Sub-ns `(cpu_id, node_id)` hint with `sched_getcpu` / TLS fallback |
| **3. Buffer Geometry & Ownership** | Hold committed records in memory and govern reclamation | Row borrowable live `rtrb` prefixes; Column rotate-and-freeze `Arc<TileGuard>` SoA tiles; exploratory compact byte-slab; pointer-free `MAP_SHARED` SHM | Origin-bound ownership; zero borrowed producer dictionaries past consumer boundary |
| **4. Capacity & Completeness** | Separate backlog absorption from retention and finality | `Capped` default (`Observability` shed vs `Authoritative` backpressure); `Uncapped` segmented/tile growth to OOM; explicit `sealed` vs `aborted`; `max_batch_age` / `max_tile_age` | Explicit refusal/drop accounting; unwind-safe credit return; quiet-lane age flush |
| **5. Required vs. Optional Decoupling** | Prevent slow optional views from stalling required sinks | Synchronous `FanOut`; Seam #1 [`NonBlockingTap`](../../crates/lease/src/tap.rs) (recycled slice copy); Seam #2 [`BatchTap`](../../crates/arrow/src/tap.rs) (zero-copy `Arc<RecordBatch>` + live `write_headroom` guard) | Required sink runs first; single-owner headroom checked before cloning `Arc` |
| **6. Consumer Execution & Retention** | Schedule drains and bound retained history | `DedicatedThread` `DriverHandle`; `ElasticZonePool` (`1..=V`); `!Send` `CompioCoreExecutor` (`PollBudget`); continuous sink vs two-tier `FlightRecorder`; out-of-process sidecar | Pull-friendly bounded drain (`drain_into`, `on_idle`) decoupled from OS thread count |
| **7. Durable Sink & Replay** | Persist records and define restart boundaries | In-RAM metrics/tests; Arrow IPC WAL; Lance MemWAL + archiver + independent restart receipt | Explicit receipt separating in-RAM, host-crash-safe SHM, and synced storage |

### Composing `trace-topology` with Column (and `RingweaveSubscriber` everywhere)

```mermaid
flowchart LR
    sub["RingweaveSubscriber (zero-Registry)"]
    hint["trace-cpu-hint (Zone lookup)"]
    pool["Per-Zone SoaTilePool (NUMA/CCD local)"]
    elastic["ElasticZonePool (1..=V writers)"]
    compio["CompioCoreExecutor (!Send drain_into + io_uring WAL)"]

    sub --> hint --> pool --> elastic --> compio
```

- **`trace-topology` + Column:** Each NUMA or CCD zone owns one `SoaTilePool`,
  keeping active CPU slots and tile recycling inside one L3 domain via
  `trace-cpu-hint`. `ElasticZonePool` scales `1..=V` Arrow/WAL writers draining
  ready tiles from that zone's queue (consolidating to `1` writer during quiet
  periods and expanding under burst). In thread-per-core apps,
  `CompioCoreExecutor` drives `!Send`
  [`BatchTapReceiver::drain_into`](../../crates/arrow/src/tap.rs) and `io_uring`
  async WAL writes directly on the application core's loop with `+0` extra OS
  threads.
- **`RingweaveSubscriber` across Row, Column, and SHM:** Zero-`Registry`
  `tracing::Subscriber` mechanics (64-bit stamp in `tracing::Id`, 64-entry
  inline TLS span stack, cold clone table, `on_follows_from`) are
  transport-agnostic. Graduating it once into `crates/capture` lets every
  backend share one audited front-end instead of maintaining four forks.

## 3. When to use which: decision matrix and honest trade-offs

All measurements below come from idle-CPU release runs on Linux x86-64 (16
logical CPUs, single physical L3) in Waves 1–2 and the
[shared recording scorecard](../../experiments/shared-recording-exercise/README.md).

| Primary constraint / workload | Offering | Verified evidence | Primary cost / limit |
|---|---|---|---|
| **General embedded capture, low-latency live tailing, arbitrary schemas, safest core** | **Flagship Row** (`crates/*`) | `9 µs` lone-`ERROR` transport visibility; `8/8` Ex5 PASS; `0.03–0.04 ms` tap delay (`8/8` blocks free); `20,000/20,000` uncapped segmented growth (`2` segs, wave-2 reuse) | Lower 1-core continuous Arrow rate (`8.1–11.9 Mrow/s` 16T vs Column `38.2–49.0`); thread-bound pools use `60.0 MiB` under 256 parked threads (`320` blocks) |
| **Analytical Arrow / Lance ingest, triggered flight recording, hundreds of parked threads** | **Column** (`per-cpu-soa-pipeline`) | `46.1–49.0 Mrow/s` 16T `tracing` → 1 Arrow core (`258.2 Mrow/s` pre-sealed ceiling); `8.69 MiB` (`6.9×` less RAM) at 256T; beats AoS even L1D-cold (`103–113 ns` vs `125–153 ns`); `8/8` Ex5 PASS; all 3 trigger orders `0` broken links | **22.9× pinning amplification** under capped pools; unpaced tight-loop `Observability` drops under `Capped(4)` headroom; no live-prefix read without rotation or `max_tile_age` (`10.1 ms`) |
| **Multi-socket/CCD servers, quiet-to-burst WALs, `!Send` thread-per-core RPCs** | **Zonal + `compio`** (`zonal-compio-lanes`) | `100.0%` local-zone hit (`144/144` migrations); `4.0×` fewer idle WAL flushes (`13` vs `52`); `61.02 Mrow/s` elastic burst; `1.76×` lower saturated p99 RPC jitter (`729.3 µs` vs `1,281.1 µs`, `+0` OS threads) | Validated on 1 physical L3 with synthetic zones; sandbox seccomp forced `DriverType::Poll` fallback (`ENOSYS` on `io_uring_setup`) |
| **Crash diagnostics surviving host `SIGSEGV`/`SIGKILL`, zero Arrow/Tokio in host binary** | **SHM Sidecar** (`rseq-shm-sidecar`) | `100%` committed recovery across real `SIGKILL` (`103,139` rows on 16T; `112,142` rows + `240/240` parked threads on 256T) in one fixed `8.07–12.07 MiB` `MAP_SHARED` file; `18.0–20.3 Mrow/s` live 4W Arrow | Untrusted-SHM 32-bit checksum + seqlock caps 1C raw rate at `36.6–48.6 M/s` (`112–157 M/s` 4C); fixed `MAP_SHARED` ceiling lacks uncapped growth; survives host death to sidecar RAM only |

### Honest limits to carry forward

- **Column pinning amplification (`22.9×`):** Holding a single cloned `8,288 B`
  Arrow `ArrayRef` pins the entire `189,824 B` `Arc<TileGuard>` backing tile.
  Capped pools must guard admission via single-owner `available_write_tiles()`
  headroom (verified across all three Ex4d combined recorder+tap cases: `2`
  triggers, `0` drops) or explicitly copy small optional columns.
- **Paced vs. unpaced Column `Observability`:** In Ex2 under `Capped(4)` with
  `headroom_batch_tap(2)`, `Observability` achieved `5,120` rows / `0` drops
  when producers voluntarily yielded (`20 ms` pacing) but dropped `2,048` of
  `5,120` rows in an unpaced tight loop (`3,072` rows, `0.02 ms` delay). Always
  report pacing mode explicitly; use `Authoritative` or `Uncapped` when loss is
  unacceptable.
- **Untrusted-SHM verification ceiling:** Per-slot + spill 32-bit checksums,
  two-phase `WRITING_BIT` seqlocks, and zero-TOCTOU volatile copies are the
  price of surviving a hostile or crashing host process; they bound 1-consumer
  raw SHM throughput to `36.6–48.6 M/s` (scaling to `112–157 M/s` at 4
  consumers).
- **Sandbox `Poll` fallback and single-L3 host:** `zonal-compio-lanes` ran
  `compio::fs::File` on `DriverType::Poll` (`0.21–2.64 Mrow/s` including
  `sync_data()`) because seccomp blocked `io_uring_setup` (`ENOSYS`), and used
  synthetic multi-zone maps on one physical L3. Bare-metal `io_uring` and
  multi-socket NUMA gains must be re-measured outside the sandbox.
- **In-memory vs. durable storage:** None of the Wave 1–2 in-memory runs or
  Exercises 1–5 measure sustained disk or Lance MemWAL durability. Treat
  in-memory speedups above `~20 Mrow/s` as host CPU-headroom savings until real
  storage persistence is measured end-to-end.

## 4. Shared acceptance contract and graduation criteria

Any peer offering graduating from `experiments/*` into `crates/*` must pass the
shared falsifiable contract established in
[`experiments/shared-recording-exercise`](../../experiments/shared-recording-exercise/README.md):

1. **Producer-dropped independent decoding (Exercise 5):** Drop all producers,
   pools, subscribers, drivers, and processors before decoding. Emitted
   artifacts must carry self-contained dictionaries/schemas, enforce origin
   binding, and preserve ordered repeated field occurrences, signed/unsigned
   fidelity (`status = -3_i64` in `u64` schemas), and control characters
   (`\u{0001}`).
2. **Hardened symbolic completeness and negative proofs:** Order-independent
   matching of parent, subject, and `follows_from` edges across CPU migrations,
   paired with negative-mutation tests proving substituted or cleared parents,
   omitted or unexpected fields, and missing dictionaries fail loudly.
3. **Race-free close, unwind safety, and explicit finality:** Distinguish
   `sealed` (all in-flight offers settled, zero post-EOF rows) from `aborted`
   (unconfirmed work surfaced), return checked-out slots/tiles on formatter
   unwind, and prevent single-credit cross-CPU deadlocks.
4. **Explicit capacity, headroom, and quiet-lane controls:** Support both
   `Capped` (shed vs backpressure) and `Uncapped` growth (with verified wave-2
   memory reuse), enforce single-owner pool write headroom across history and
   optional taps, and provide opt-in idle age flushing (`max_batch_age` /
   `max_tile_age`).
5. **Honest durability receipts:** Report the exact survival boundary—in-RAM,
   host-crash-surviving SHM, or durably flushed/synced storage replay—never
   conflating transport drain counts with storage confirmation.

### Immediate next two execution steps

1. **Graduate `RingweaveSubscriber` into `crates/capture`:** Promote the
   `#![forbid(unsafe_code)]` zero-`Registry` `tracing::Subscriber` (with
   `on_follows_from`, `LevelFilter`, and dynamic tap gating) from
   [`experiments/zero-registry-frontends`](../../experiments/zero-registry-frontends/README.md)
   into the flagship workspace so Row and peer backends share one audited
   `+51–56%` front-end.
2. **Build the durable WAL/Lance sink and real `SIGKILL`-and-replay milestone (`experiments/durable-wal-replay`):**
   Wire a real Arrow IPC / Lance MemWAL sink behind the hardened collectors,
   kill the producer mid-stream, and verify independent post-restart replay to
   expose where storage `fdatasync` and framing dominate in-memory transport.
