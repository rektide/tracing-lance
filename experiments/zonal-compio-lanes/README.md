# Wave 2 Experiment 1: Zonal Affinity, Elastic Virtual Lanes, `!Send` `compio` Proactors & Affixed `tracing` Front-Ends

Validates the unified topology architecture proposed in [`design/architecture/zonal-topology0.gemini-4-carbon.md`](../../design/architecture/zonal-topology0.gemini-4-carbon.md) — **including unmodified `tracing::info_span!` / `tracing::info!` macros affixed cleanly on top of BOTH elastic zonal pools AND `!Send` thread-per-core `compio` proactors**.

## Architecture & Module Map

The crate enforces `#![deny(unsafe_code)]` at the crate root ([`src/lib.rs`](src/lib.rs)); the **only** `unsafe` boundary is [`src/sys.rs`](src/sys.rs) (`#[allow(unsafe_code)]`), isolating glibc `rseq` TLS reads and `libc::sched_setaffinity` / `sched_getaffinity`.

| Module | Safety | Responsibility |
|---|---|---|
| [`src/sys.rs`](src/sys.rs) | `#[allow(unsafe_code)]` | Direct `%fs:0 + __rseq_offset` volatile read of `(cpu_id, node_id)` (~0.57 ns, 0 syscalls) with `libc::sched_getcpu` fallback + safe `pin_current_thread` / `get_current_thread_affinity`. |
| [`src/topology.rs`](src/topology.rs) | `#![deny(unsafe_code)]` | `HardwareTopology` (`cpu_to_zone` O(1) map, Linux L3 discovery & synthetic multi-zone builders), `ZonalPool<T>` (`Z` zones × `V` virtual `Pool<T>` lanes with `active_emitter_lanes: AtomicU16` starting at `1`), and `ZonalCursor` grant-boundary `rseq` sampling. |
| [`src/elastic.rs`](src/elastic.rs) | `#![deny(unsafe_code)]` | `ElasticZonePool<T, P>` driving `1..=V` paired `LaneBundle(Reader<T>, P)`s per zone: funnels 100% of low-rate traffic into `Lane 0`, scales up `1 -> V` on burst pressure/saturation, and drains + flushes + parks cleanly back to `1` on quiet return with 0 stranded rows. |
| [`src/compio_core.rs`](src/compio_core.rs) | `#![deny(unsafe_code)]` | `!Send` `compio` proactor adapter: 0-atomic `Rc<RefCell<...>>` `LocalBypass<T>` + cross-core `Arc<Pool<T>>` mailbox + race-safe `LocalWaker` + cooperative budgeted drain (`PollBudget`, **0 extra OS driver threads**) + reusable `Vec<u8>` (`IoBuf`) async `compio::fs::File::write_all_at` WAL writes (`CompioArrowWalProcessor` & `CompioRawWalProcessor`). |
| [`src/tracing_frontend.rs`](src/tracing_frontend.rs) | `#![deny(unsafe_code)]` | Affixed `tracing` front-ends: zero-`Registry` `ZonalTracingSubscriber<C>` (encoding `next_stamp()` directly into `tracing::Id`, auto-routing to `!Send` `compio` `LocalBypass` when `enter_compio_local_sink` is active and otherwise to `ZonalPool` with grant-boundary `rseq`) + thin `ZonalTracingLayer<C>` for `tracing_subscriber::Registry` composition. |

## Environment & Hardware Probe

Measured sequentially on an idle host:
- **CPU / OS:** AMD Ryzen 7 5800X (16 logical CPUs, 1 unified L3 domain `Z0(n=16)`), Linux 7.3.0 `x86_64`, GLIBC 2.43, `rustc 1.102.0-nightly`
- **glibc `rseq` probe:** `active=true`, `size=33`, `offset=-2112`
- **`rseq` `current_cpu_id()` cost:** **`0.57 ns/call`** (**`0.00055 ns/event`** amortized over a 1,024-slot block grant)
- **`compio` active driver:** `DriverType::Poll` — `io_uring_setup` returned `Function not implemented (os error 38)` (`ENOSYS`) inside the sandbox seccomp profile; `create_compio_runtime_with_diag()` automatically fell back to `compio`'s `polling` driver.

## Verification & Reproduction Commands

```sh
cd experiments/zonal-compio-lanes
cargo clippy --all-targets --offline -- -D warnings
cargo test --release --offline
cargo run --release --example bench --offline
```

All 6 integration tests in [`tests/integration.rs`](tests/integration.rs) pass in release mode (`0.92–1.23 s`) with 0 clippy warnings:
1. `rseq_probe_and_affinity_migration_routes_to_new_zone` — real `sched_setaffinity` migration Zone 0 → Zone 1 detected at grant boundary with 100% row conservation.
2. `elastic_scale_up_and_scale_down_with_low_rate_consolidation` — 100% Lane-0 consolidation at low rate, automatic scale-up under multi-thread burst, scale-down back to 1 on quiet return, 0 dropped/stranded rows across 4 `ArrowProcessor`s.
3. `compio_per_core_local_bypass_and_remote_mailbox_with_real_file` — `!Send` cooperative `compio` drain loop consuming both same-core 0-atomic `LocalBypass` and 2 remote OS threads' cross-core `Pool` mailbox, writing verified `RWAL` frames to a real `compio::fs::File` (8,000/8,000 rows verified, `IoBuf` recycling verified).
4. `affixed_tracing_subscriber_on_zonal_pool_preserves_rows_and_parents` — unmodified `tracing::info_span!` + nested span + `tracing::info!` across Zone 0 → Zone 1 migration with 100% row, string-spill, and parent-linkage conservation.
5. `affixed_tracing_subscriber_on_compio_local_bypass_preserves_rows_and_parents` — unmodified `tracing::info_span!` + `tracing::info!` inside a `!Send` `compio` async task routed 100% through 0-atomic `LocalBypass` → `CompioArrowWalProcessor` → verified `compio::fs::File` WAL.
6. `affixed_tracing_layer_with_registry_works_cleanly` — `tracing_subscriber::registry().with(ZonalTracingLayer::zonal(...))` composition verified with 100% row and parent-span linkage conservation.

---

## Clean Release Benchmark Results

### Bench 1A: Low-Rate Flush Amplification (400 ms, 4 threads @ ~600 ev/s, 25 ms idle deadline)

| Configuration | Active Lanes | `on_idle` Flushes | Arrow Batches Flushed | Avg Rows / Batch | Total Rows |
|---|---:|---:|---:|---:|---:|
| **Elastic `1..=4` (consolidated)** | **1** | **13** | **14** | **17.1** | 240 |
| Permanent 4-Shard (`4..=4`) | 4 | 52 | 56 | 4.3 | 240 |

**Takeaway:** Keeping `active_emitter_lanes = 1` at low rate eliminates **4.0×** idle small-file WAL flush amplification (`13` vs `52` idle flushes) and yields **4.0× denser** Arrow batches (`17.1` vs `4.3` rows/batch).

### Bench 1B: Burst Arrow Throughput & Elastic Scale-Up (`12` threads, `2.4M` rows, `batch_size = 4096`)

| Configuration | Throughput | Wall Time | Peak Lanes | Scale-Ups | Scale-Downs | Final Lanes (Quiet) |
|---|---:|---:|---:|---:|---:|---:|
| Fixed 1 Consumer | 20.28 M rows/s | 118.4 ms | 1 | 0 | 0 | 1 |
| **Elastic `1..=4` Consumers** | **61.02 M rows/s** | **39.3 ms** | **4** | **3** | **3** | **1** |
| Fixed 4 Consumers | 59.71 M rows/s | 40.2 ms | 4 | 0 | 0 | 4 |

**Takeaway:** Elastic `1..=4` matches permanent 4-consumer peak burst throughput (**3.01×** faster than Fixed 1) while automatically consolidating back to **1 active lane** on quiet return with 0 lost rows.

### Bench 2: Grant-Boundary `rseq` Routing & Migration (`16T`, `4 Zones × 4 CPUs`, `16M` rows)

| Mode | Throughput | Per-Thread Latency | Local-Zone Hit Rate | Grants | Migrations Detected |
|---|---:|---:|---:|---:|---:|
| Static TLS (Stationary) | 131.40 M rows/s | 121.8 ns/ev/T | 37.5% | 15,972 | 0 |
| **Grant-Boundary `rseq` (Stationary)** | **155.44 M rows/s** | **102.9 ns/ev/T** | **100.0%** | 15,924 | 0 |
| Static TLS (Migrating / 100k) | 153.75 M rows/s | 104.1 ns/ev/T | 24.4% | 15,891 | 0 |
| **Grant-Boundary `rseq` (Migrating / 100k)** | **157.14 M rows/s** | **101.8 ns/ev/T** | **100.0%** | 15,939 | **144 / 144** |

**Takeaway:** Grant-boundary `rseq` sampling costs **`0.00055 ns/event`** amortized, achieves **100.0% local-zone hit rate** across stationary and live `sched_setaffinity`-migrating workloads (detecting **144/144** migrations), and matches or beats static TLS by avoiding skewed shard collisions.

### Bench 3A: `compio` `!Send` `LocalBypass` + Real `compio::fs::File` Async WAL (`DriverType::Poll`, incl. `sync_data()`)

| Pipeline (`compio` `DriverType::Poll`) | End-to-End Throughput (incl. `fdatasync`) | Verified WAL Frames | `IoBuf` Reuses | Notes |
|---|---:|---:|---:|---|
| Direct `LocalBypass` + Raw WAL (1M rows, 16 MB) | 0.21 M rows/s (3.2 MB/s) | 504 | 240 (5 allocs) | Dominated by `Poll` threadpool write offload + final `file.sync_data()` on 16 MB |
| Direct `LocalBypass` + Arrow WAL (1M rows) | 2.64 M rows/s | 245 | 2 | Compact Arrow WAL metadata frames + `sync_data()` |
| Affixed `tracing!` + Arrow WAL (750k rows) | 1.02 M rows/s | 184 | — | 750,000/750,000 rows via 0-atomic `LocalBypass` + verified `RWAL` |

*(Note: Because sandbox seccomp blocks `io_uring_setup` with `ENOSYS`, `compio::fs::File` ran on the `Poll` fallback driver which dispatches positional file writes and `fdatasync` through `compio`'s blocking threadpool; pure in-memory `!Send` `LocalBypass` throughput without `fdatasync` is isolated in Bench 4 below at **24.58 M rows/s** on 1 core.)*

### Bench 3B: `100 µs` Proactor RPC Tail-Latency Jitter Under Full 16-CPU Saturation (`64` events/RPC, `1.536M` Arrow rows)

| Telemetry Architecture | p50 (µs) | p95 (µs) | p99 (µs) | p99.9 (µs) | Max (µs) | Rows Encoded |
|---|---:|---:|---:|---:|---:|---:|
| **`compio` Cooperative (`16T`, `+0` OS threads)** | **100.6** | **100.8** | **729.3** | **3,561.5** | **9,073.9** | 1,536,000 |
| OS `ShardedDriver` (`16T + 4` OS threads) | 101.7 | 123.5 | 1,281.1 | 4,230.0 | 9,302.5 | 1,536,000 |

**Takeaway:** Running Arrow encoding cooperatively inside the 16 `compio` cores (`+0` extra OS threads) keeps **p95 at `100.8 µs`** (`+0.8 µs` jitter vs `+23.5 µs` on `ShardedDriver`) and cuts **p99 latency by `1.76×`** (`729.3 µs` vs `1,281.1 µs`).

### Bench 4: Affixed `tracing::info_span!` + `tracing::info!` Front-End Matrix (`5` rows/iter, `0` drops)

Workload: unmodified `tracing::info_span!("http_req", req_id = ..., route = "orders")` + `enter` + `tracing::info!(rows = 42u64, status = "ok", "done")` + `exit` + `close` (`5` rows/iteration, scalars + strings).

| Threads | Front-End + Transport | Aggregate Throughput | Per-Thread Cost | Speedup vs Registry | Drops |
|---|---|---:|---:|---:|---:|
| **1T** | `ZonalTracingLayer + Registry` (`ZonalPool`) | 7.92 M rows/s | 126.2 ns/row | 1.00× | 0 |
| **1T** | `ZonalTracingSubscriber` (`ZonalPool`, Zero-Registry) | 12.84 M rows/s | 77.9 ns/row | 1.62× | 0 |
| **1T** | **`ZonalTracingSubscriber` (`compio` `LocalBypass`)** | **24.58 M rows/s** | **40.7 ns/row** | **3.10×** | **0** |
| **8T** | `ZonalTracingLayer + Registry` (`ZonalPool`) | 30.65 M rows/s | 261.0 ns/row/T | 1.00× | 0 |
| **8T** | `ZonalTracingSubscriber` (`ZonalPool`, Zero-Registry) | 37.17 M rows/s | 215.2 ns/row/T | 1.21× | 0 |
| **8T** | **`ZonalTracingSubscriber` (`compio` `LocalBypass`)** | **43.67 M rows/s** | **183.2 ns/row/T** | **1.42×** | **0** |

*(In an earlier isolated 8T run, 8 independent `compio` cores peaked up to `106.82 M rows/s` = `74.9 ns/row/T`; the table above reports the single-run synchronized dataset alongside Bench 1–3.)*
