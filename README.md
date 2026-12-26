# tracing-lance — Composable Multi-Core Collection Toolkit

A modular **12-crate Rust toolkit** (11 root workspace crates + 1 isolated Lance storage crate) for **low-contention, cache-respecting multi-core event and `tracing` collection**, built around Arrow `59.3.3` and Lance `15.0.0`.

Instead of forcing one monolithic collector, `tracing-lance` pairs a **Row flagship** (schema-agnostic live transport) with a **Column analytical specialist** (per-CPU SoA micro-tiles), sharing audited hardware leaves, decoupled optional taps, bounded incident flight recording, zonal/elastic/`compio` execution, and an isolated retained-WAL storage adapter.

## Use Cases

- **What happened just before this request failed?** Attach a subscriber or layer to an existing Rust `tracing` application. Keep a [bounded flight recording](crates/flight-recorder/src/lib.rs) around errors or slow requests, or continuously record the selected stream when you need to investigate healthy requests too.
- **How busy is this service right now?** [Compute metrics and build Arrow batches from the same observations](crates/arrow/tests/end_to_end.rs). A counter can read borrowed rows directly. An optional dashboard can fall behind without holding up the required recording.
- **Can I investigate after the process dies?** Write Row or Column batches to the [retained Lance write-ahead log (WAL)](crates/lance/src/lib.rs). Another process can verify a receipt, replay the observations, and save its own position after accepting them. [Both paths have process-kill tests](crates/lance/tests/row_and_column_qualification.rs).
- **Why does this object have its current value?** [Replay stock changes into a history of balances](crates/lance/examples/wal_to_table.rs). For authoritative event sourcing, the application also needs to decide which commands committed and recognize retries. Recording the inputs to both accepted and rejected decisions lets you [compare how a different rule would have behaved](design/architecture/next-acts0.gpt63a.md#a-laboratory-for-changing-software).

Two directions we're exploring are [checks that run both live and on saved incidents](design/architecture/next-acts0.gpt63a.md#a-monitor-you-can-send-to-someone) and [sharing work across many subscriptions](design/architecture/next-acts0.gpt63a.md#move-the-question-to-the-data). For example, a developer could detect a retry after an uncertain write, then turn the same check into a flight-recorder trigger.

### From a Recording to a Queryable Lance Dataset

Today `trace-lance` publishes replayable WAL entries. A separate consumer can turn them into a versioned Lance `Dataset` that ordinary Lance clients can open and filter. Try the [worked example](design/sinks/lance-tour0.gpt63a.md#try-it) from the repository root with a fresh output directory:

```sh
mkdir -p .test-agent
cargo run --release --locked --manifest-path crates/lance/Cargo.toml \
  --example wal_to_table -- .test-agent/stock-demo
```

The example records `+10, −4, −4` under `recording/`, builds `stock.lance/`, and queries `balance < 3`. The one matching row is revision 3, balance 2. The log can keep accepting events while the table catches up.

### Running Journallogue

We intend `tracing-lance` to run the collection and processing pipeline for [Journallogue](https://github.com/rektide/journallogue). Journallogue would select and read the systemd journal. The toolkit would record the input, drive processors, and maintain queryable tables. A [first experiment](doc/consumer/journallogue.md#the-first-query) found three cache errors across two capture runs using Journallogue's real emitter and synthetic records.

The [next step](doc/consumer/journallogue.md#from-example-to-reusable-writer) is a reusable table writer that commits each group of rows with the input range it covers and can recover after an interrupted append. [Exact journal restart](doc/consumer/journallogue.md#what-it-takes-to-run-journallogue) also needs a native intake path that saves the journal cursor with the accepted batch. That lets intake resume even when the query table is behind.

## Architecture

```mermaid
flowchart TB
    subgraph hardware["Hardware Leaves"]
        rdtsc["trace-clock-rdtsc (RDTSC / CNTVCT_EL0 + InstantClock fallback)"]
        cpuhint["trace-cpu-hint (rseq TCB + sched_getcpu / TLS fallback)"]
    end

    subgraph row_path["Row Flagship (Schema-Agnostic Live Intake)"]
        row_in["trace-capture (RingweaveSubscriber / TracingLayer) + DirectSite (trace-event)"]
        lease["trace-lease (Growable rtrb Pool / ShardedPool)"]
        driver["trace-driver (DriverHandle / ShardedDriver)"]
        arrow["trace-arrow (Lazy CallsitePlan -> RecordBatch)"]
        metrics["trace-metrics (Plan::Skip zero-alloc)"]
        row_in --> lease --> driver
        driver --> arrow
        driver --> metrics
    end

    subgraph col_path["Column Specialist (Analytical SoA Intake)"]
        col_in["trace-column (SoaTracingSubscriber / SoaTracingLayer / SoaWeaveSpan)"]
        tile_pool["SoaTilePool (Per-CPU SoA Micro-Tiles)"]
        col_conv["SoaTileArrowConverter (Zero-Copy Arc TileGuard -> RecordBatch)"]
        col_in --> tile_pool --> col_conv
    end

    subgraph orthogonal["Orthogonal Taps, Recording & Execution"]
        tap1["Seam #1: NonBlockingTap (trace-lease slice copy)"]
        tap2["Seam #2: BatchTap (trace-arrow zero-copy Arc + headroom)"]
        recorder["trace-flight-recorder (RowFlightRecorder & ColumnFlightRecorder)"]
        topology["trace-topology (HardwareTopology, ZonalPool, ElasticZonePool, --features compio)"]
    end

    subgraph storage["Isolated Durable WAL Storage (excluded from root --workspace)"]
        lance["crates/lance :: trace-lance (Lance 15.0.0 ShardWriter + WalTailer, Arrow 59.3.3)"]
    end

    rdtsc -.-> row_in
    rdtsc -.-> col_in
    cpuhint -.-> tile_pool
    cpuhint -.-> topology

    topology -.-> lease
    topology -.-> tile_pool

    driver --> tap1
    driver --> recorder
    tile_pool --> recorder
    arrow --> tap2
    col_conv --> tap2

    arrow --> lance
    col_conv --> lance
```

See the [maintained working assemblies](design/architecture/index.md#which-parts-ran-together) and the [seven-layer swappable decision stack](design/architecture/toolkit-synthesis0.gemini-4-neon.md#2-the-seven-layer-swappable-decision-stack) for full composition contracts.

## Workspace Crates

**9 of 12 crates enforce `#![forbid(unsafe_code)]`.** The remaining 3 crates enforce `#![deny(unsafe_code)]` with tiny, audited `#[allow(unsafe_code)]` boundaries limited to hardware probes (`trace-clock-rdtsc`, `trace-cpu-hint`) and 26 code LOC of owner-projected Arrow buffer wrapping (`trace-column::zero_copy`).

### Root Workspace (11 Crates)

Included in root [`Cargo.toml`](Cargo.toml) (`cargo clippy --workspace` / `cargo test --workspace`):

| Crate | Path | Role | `unsafe` Posture |
|---|---|---|---|
| **`trace-lease`** | [`crates/lease`](crates/lease/src/lib.rs) | Growable `boxcar::Vec` leasing service over paired `(rtrb<T>, rtrb<u8>)` blocks, `Cursor`, `Cut`, `Processor`, `FanOut`, `ShardedPool`, and Seam #1 `NonBlockingTap`. | `#![forbid(unsafe_code)]` |
| **`trace-event`** | [`crates/event`](crates/event/src/lib.rs) | Exact 64 B `Copy` `EventSlot<S>`, `SiteDescriptor`, pluggable `Clock` (`NoClock`, `InstantClock`, `WallClock`) + `ClockCalibration`, paired spill codec, and zero-`Registry` `DirectSite`. | `#![forbid(unsafe_code)]` |
| **`trace-driver`** | [`crates/driver`](crates/driver/src/lib.rs) | Dedicated OS-thread `DriverHandle` & `ShardedDriver`, pluggable `WaitStrategy` (`FixedPoll`, `AdaptiveBackoff`, `ParkedWake`), finite `flush()` barriers, and graceful `shutdown()`. | `#![forbid(unsafe_code)]` |
| **`trace-capture`** | [`crates/capture`](crates/capture/src/lib.rs) | Zero-schema, zero-alloc `tracing` front-ends sharing one emission core: `RingweaveSubscriber` (zero-`Registry`) and `TracingLayer` (`Registry` composition), with `Observability` and `Authoritative` policies. | `#![forbid(unsafe_code)]` |
| **`trace-metrics`** | [`crates/metrics`](crates/metrics/src/lib.rs) | Zero-alloc `Plan::Skip` metrics processor running directly over `&[EventSlot<S>]` without Arrow conversion. | `#![forbid(unsafe_code)]` |
| **`trace-arrow`** | [`crates/arrow`](crates/arrow/src/lib.rs) | Lazy-`CallsitePlan` Arrow `59.3.3` `RecordBatch` processor (self-contained dictionary-encoded `extra` + `decode_extra_row`) and Seam #2 zero-copy `BatchTap` with headroom guard. | `#![forbid(unsafe_code)]` |
| **`trace-column`** | [`crates/column`](crates/column/src/lib.rs) | Per-CPU direct SoA micro-tile engine (`SoaTilePool`), zero-copy `SoaTileArrowConverter` (`Arc<TileGuard>`), `detach_record_batch`, `SoaTracingSubscriber` / `SoaTracingLayer` / `SoaWeaveSpan`, and zero-cost `ExtraPolicy`/`IntPolicy`/`BytesPolicy`. | `#![deny(unsafe_code)]` (`mod zero_copy`, 26 LOC) |
| **`trace-flight-recorder`** | [`crates/flight-recorder`](crates/flight-recorder/src/lib.rs) | Bounded two-tier incident flight recorder (`TriggerPolicy`, `RetentionBudget`, `Tier1Metrics`, `BoundedAncestorTracker`) with `RowFlightRecorder` and `ColumnFlightRecorder`. | `#![forbid(unsafe_code)]` |
| **`trace-topology`** | [`crates/topology`](crates/topology/src/lib.rs) | `HardwareTopology` CPU-to-zone maps, grant-boundary `ZonalPool`, `ElasticZonePool` (`1..=V` workers), `ZonalTracingSubscriber`/`Layer`, and opt-in `!Send` proactor adapter (`--features compio`). | `#![forbid(unsafe_code)]` |
| **`trace-clock-rdtsc`** | [`crates/clock-rdtsc`](crates/clock-rdtsc/src/lib.rs) | Calibrated x86-64 `RDTSC` / AArch64 `CNTVCT_EL0` hardware clocks with VM-trap guard and automatic `InstantClock` fallback. | `#![deny(unsafe_code)]` (`mod arch`) |
| **`trace-cpu-hint`** | [`crates/cpu-hint`](crates/cpu-hint/src/lib.rs) | Sub-nanosecond `(cpu_id, node_id)` hint via glibc `rseq` TCB load with `sched_getcpu` and portable TLS fallbacks. | `#![deny(unsafe_code)]` (`mod arch`) |

### Isolated Storage Crate (1 Crate)

Explicitly excluded from the root workspace (`exclude = ["experiments", "crates/lance"]`) so core collector builds and tests stay fast without pulling Lance or Tokio:

| Crate | Path | Role | `unsafe` Posture |
|---|---|---|---|
| **`trace-lance`** | [`crates/lance`](crates/lance/src/lib.rs) | Standalone retained-WAL adapter on `lance = "=15.0.0"` + Arrow `59.3.3` (`LanceWalWriter`, `LanceWalReader`, `LanceWalReceipt`, `LanceCheckpoint`, unified `try_decode_batches`) serving both Row and Column streams. | `#![forbid(unsafe_code)]` |

## Pick Your Assembly

### Row vs. Column

- **Choose Row (`trace-capture` → `trace-lease` → `trace-driver` → `trace-arrow` / `trace-metrics`)** as the default live intake path when you want:
  - **Schema-agnostic transport & non-Arrow processors:** run `trace-metrics` or Seam #1 `NonBlockingTap` directly over borrowed `&[EventSlot]` prefixes without paying for Arrow conversion or waiting for full-tile rotation.
  - **Smaller on-disk WAL bytes:** Row dictionary-encodes repeated strings (`62.5 B/row` vs. Column's `76.5 B/row`, **~18% smaller** in [G8](design/architecture/bench-graduated0.gemini-4-neon.md#part-b-streaming-vs-retaining-and-buffered-vs-synced-sinks)).
  - **Retaining sinks (`Lance MemTable`):** Row's builder emits owned `RecordBatch`es directly (`1.66` vs. `1.41 M rows/s` on `G8` with `enable_memtable = true`).
- **Choose Column (`trace-column`)** for Arrow-first analytical ingest, high thread counts ($O(\text{CPUs})$ active tiles instead of per-thread blocks), and incident flight recording when you want:
  - **4–5× faster in-memory mixed-schema Arrow conversion:** `20.6–23.3 M rows/s` vs. Row's `4.8–5.3 M rows/s` at matched `~16 MiB` buffer caps (`16T`, `5` promoted columns + `3` typed `extra` fields in [G8](design/architecture/bench-graduated0.gemini-4-neon.md#part-a-layer-vs-direct-subscriber-mixed-schema-in-memory-ceiling)).
  - **1.6× faster streaming Lance `15.0.0` WAL-only ingest:** `4.25` vs. `2.63 M rows/s` end-to-end including `close()`.
  - **18× fewer drops on paced `Observability` traffic:** `1.78%` vs. `32.82%` drop rate under matched `~16 MiB` caps feeding streaming Lance WAL.
  - **Zero-cost compile-time field policies:** select `ExtraPolicy` (`LosslessTypedExtra` / `DropUnknowns`), `IntPolicy` (`StrictInts` / `WidenNonNegativeI64`), and `BytesPolicy` (`CaptureBytes` / `DropBytes`) statically on `SoaTracingSubscriber` and `SoaTracingLayer`.

Matched `~16 MiB` mixed-schema highlights from [`G8`](design/architecture/bench-graduated0.gemini-4-neon.md) (`16T`, `524,320` rows/run, including sink `close()` and independent post-close decode):

| Workload (`~16 MiB` cap) | Row Flagship | Column Specialist | Takeaway |
|---|---:|---:|---|
| In-memory Arrow ceiling (`Null` sink) | `4.78–5.26 M rows/s` | `20.64–23.32 M rows/s` | Column **4.0–4.9× faster** |
| Streaming Lance `15.0.0` (`WAL-only`) | `2.63 M rows/s` (`62.5 B/row`) | `4.25 M rows/s` (`76.5 B/row`) | Column **1.62× faster**; Row **~18% smaller** |
| Retaining Lance `15.0.0` (`MemTable`) | `1.66 M rows/s` (`88.8 B/row`) | `1.41 M rows/s` (`101.6 B/row`) | Row faster; Column requires `put_detached_batches` |
| Paced `Observability` (`50 µs / 10 reqs`) | `32.82%` dropped | `1.78%` dropped | Column **18× fewer drops** (`100%` admitted replayed) |

### Orthogonal Layers

- **Incident selection:** attach `RowFlightRecorder` or `ColumnFlightRecorder` (`trace-flight-recorder`) to keep Tier-1 metrics live while exporting bounded pre/post-trigger detail only on incidents.
- **Placement & elastic/proactor execution:** add `trace-topology` for NUMA/CCD-local `ZonalPool` routing and `ElasticZonePool` consolidation, or enable `--features compio` for `!Send` thread-per-core cooperative WAL draining.
- **Decoupled optional taps:** use Seam #1 `NonBlockingTap` (`trace-lease`) or Seam #2 `BatchTap` (`trace-arrow`) so slow optional views never stall required sinks.

### Honest Durability & Capacity Boundaries

Keep three independent axes distinct when designing an assembly:

1. **Capacity policy (`Capped` vs. `Uncapped`) is separate from completeness and durability:**
   - Default pools are `Capped` and choose between non-blocking shedding (`Observability`) and blocking backpressure (`Authoritative`).
   - Opt-in `Uncapped` growth (`Config::with_uncapped_blocks` on Row; uncapped `SoaTilePool` on Column) absorbs bursts up to OOM without shedding, while explicit finality (`sealed` vs. `aborted`) reports whether all in-flight offers settled before close.
2. **Blocking admission (`Authoritative`) is not crash durability:**
   - `Authoritative` backpressure prevents silent in-memory drops across the producer-to-consumer transport, which is only the first step for event sourcing.
   - `trace-lance` over local `file://` storage provides **`ProcessCrashAtomic` (`SIGKILL`)** recovery and fail-closed `LanceWalReader::replay_covering` verification against returned `LanceWalReceipt`s (contiguous 1-based WAL entries, monotonic `cumulative_rows`, caller-persisted `LanceCheckpoint::save_atomic`).
   - Local `file://` Lance WAL does **not** perform per-entry power-loss `fdatasync`, and archive/base-table compaction handoff is a future layer (see [Where Lance starts](design/sinks/lance-tour0.gpt63a.md)).
3. **Retaining sinks require detached Column batches:**
   - Zero-copy Column `RecordBatch`es borrow `Arc<TileGuard>` backing memory from `SoaTilePool`. When feeding a retaining sink such as `LanceWalWriter` with `enable_memtable = true` from a capped `SoaTilePool`, call `put_detached_batch` / `put_detached_batches` (or `trace_column::detach_record_batch`) so retained buffers release pool tiles immediately and cannot deadlock emitters.

## Build & Verification

### Root Workspace (11 Crates)

```sh
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --offline --release --all-features -- --test-threads=1
```

### Isolated Lance Storage Crate (`crates/lance`)

```sh
cargo clippy --manifest-path crates/lance/Cargo.toml --all-targets --offline -- -D warnings
cargo test --manifest-path crates/lance/Cargo.toml --offline --release -- --test-threads=1
cargo run --manifest-path crates/lance/Cargo.toml --offline --release --example bench_graduated
```

### Shared Cross-Assembly Scorecard

```sh
cargo test --manifest-path experiments/shared-recording-exercise/Cargo.toml --offline --release
```

## Architecture & Experiment Map

- **[Architecture reading map](design/architecture/index.md)** — Entry point for [working assemblies](design/architecture/index.md#which-parts-ran-together), design decisions, and future directions.
- **[Toolkit architecture synthesis](design/architecture/toolkit-synthesis0.gemini-4-neon.md)** — Flagship-plus-peer model, seven-layer swappable decision stack, trade-off matrix, and graduation criteria.
- **[Post-graduation matched-byte benchmarks (`G8`)](design/architecture/bench-graduated0.gemini-4-neon.md)** — Fresh Row vs. Column mixed-schema measurements at matched `~16 MiB` caps across Layer vs. Subscriber, streaming vs. `MemTable` (including `close()`), buffered vs. `fdatasync`, paced vs. unpaced `Observability`, and independent decode.
- **[Graduation defect register](design/architecture/defects.md)** — Closed repair register (`32/32` defects, `B1`/`B2`, `G1`–`G8`) and permanent verification suite commands.
- **[Where Lance starts](design/sinks/lance-tour0.gpt63a.md)** — Runnable retained-WAL tour covering receipt boundaries, caller checkpoints, and separate query tables.
- **[Experiments index](experiments/README.md)** — Standalone baselines and silicon studies, including [`experiments/PERF.md`](experiments/PERF.md) and [`experiments/DRIVER.md`](experiments/DRIVER.md).
