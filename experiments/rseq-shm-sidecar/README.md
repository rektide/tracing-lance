# Wave 2 Experiment 3: `rseq` Per-CPU `MAP_SHARED` Arenas + Crash-Surviving Arrow Sidecar + Affixed `tracing` Front-Ends

This experiment fuses **Axis 2 (Linux `rseq(2)` Per-CPU Arenas)** + **Axis 5 (`MAP_SHARED` Crash-Surviving Out-of-Process Arrow Sidecar)** + **Affixed `tracing` Front-Ends** (`ShmTracingSubscriber` zero-`Registry` + `ShmTracingLayer` for `tracing_subscriber::Registry` composition).

It proves that a host process running **unmodified `tracing::info_span!` and `tracing::info!` macros** (with scalars, strings, and nested spans) can emit straight into **strictly $P$ per-CPU arenas inside ONE single `MAP_SHARED` region** (never $O(\text{threads})$ `memfd`s!), while an independent out-of-process Arrow `sidecar` process live-tails all $P$ arenas into typed Arrow `RecordBatch`es and survives real `SIGKILL` mid-burst with 100% recovery of committed events.

## Architecture & Wire Design

1. **Isolated `unsafe` Boundary (`src/shm_sys.rs`)**
   - Crate root, binaries, tests, and benchmarks compile under `#![deny(unsafe_code)]`; all `unsafe` is strictly isolated in `#[allow(unsafe_code)] mod shm_sys`.
   - `ShmRegion` supports both file-backed `MAP_SHARED` and anonymous Linux `memfd_create` mappings, **never** casting SHM to `&[u8]`/`&mut [u8]`. Every cross-process read/write goes through bounds- and alignment-checked atomic or volatile raw-pointer primitives.
   - Real x86_64 Linux `rseq(2)` `global_asm!` (`rseq_shm_reserve_cpu_asm`) operates directly on the `MAP_SHARED` `ArenaHeader` array (`arenas_base + cpu_id * 256`), using a PIE-safe `.data.rel.ro` `rseq_cs` descriptor and glibc's `RSEQ_SIG = 0x53053053` (`ud1`) immediately preceding `abort_ip`.
   - **Single-Store Coupled Slot + Spill Reservation:** `ArenaHeader.packed_head` packs `(head_seq: 40 bits << 24) | (spill_pos: 24 bits)` into a single 64-bit word (and `packed_tail` on cache line `+128` mirrors it). Both scalar events AND string-spilling events reserve `(cpu, seq, spill_pos)` in **one single committing plain `mov [r10], rax` store (`0` `LOCK` prefixes)** inside `rseq` — guaranteeing strict FIFO ordering between slot sequence and circular byte-spill offsets so the sidecar's `spill_tail` advance is mathematically overwrite-free.
   - `AtomicCpu` control mode uses glibc `rseq.cpu_id` (~0.5 ns) + `AtomicU64::compare_exchange_weak` on the exact same `MAP_SHARED` `ArenaHeader`.

2. **Single-Region $P$-CPU `MAP_SHARED` Layout (`src/layout.rs`, `src/ring.rs`)**
   - **`ShmSuperblock` (4096B aligned):** immutable geometry published before `magic = "RSQSHM02"` (`Release`), plus isolated atomic metadata (`sym_count`, `sym_write_offset`, `host_pid`, `host_heartbeat`, `host_exited`, `host_ready`).
   - **`ShmSymbolTable` (offset-addressed, zero raw pointers):** append-only bump-allocated table guarded by `sym_write_offset: AtomicU32`, ready flag (`0xA55A`), and 32-bit checksum. Records `(site_id, level, target, name, file, line, field_names)` once per callsite.
   - **`P` Per-CPU Arenas:**
     - `P` 256B split-cache-line `ArenaHeader`s (producer `packed_head`/`cached_packed_tail` on Line 0; sidecar consumer `packed_tail` on Line 1).
     - `P` rings of 64-byte (`1` cache line) `ShmEventSlot`s (`commit_seq` with `WRITING_BIT = 1 << 63`, `timestamp`, `stamp`, `related`, `v0`, `v1`, bit-packed `site_id`/`kind`/`level`/`count`/`tags`/`idxs`/`spill_len`, plus `spill_off` and 32-bit checksum covering both slot words AND spill bytes).
     - `P` per-CPU circular byte-spill rings (default 256 KiB/CPU).
   - **Hardened Untrusted-SHM Sidecar Reader (`ShmSidecarReader`):**
     - Reads every superblock word, slot payload, and spill slice once into private stack/scratch memory (zero TOCTOU), verifies seqlock sequence + bounds + 32-bit checksum + symbol table entry before emitting.
     - While host is alive, an uncommitted slot pauses only that CPU arena while draining the remaining $P - 1$ arenas. When host exits or dies (`SIGKILL`, detected via `kill(pid, 0) == ESRCH` + `/proc/<pid>/stat` zombie check), `drain_after_host_exit` scans all $P$ arenas to `packed_head`, skipping uncommitted mid-kill slots and recovering 100% of committed slots into `SidecarArrowSink`.

3. **Affixed `tracing` Front-Ends (`src/tracing_frontend.rs`) & Arrow Sink (`src/arrow_sink.rs`)**
   - **`ShmTracingSubscriber<C>`:** zero-`Registry` `tracing::Subscriber` encoding `next_stamp()` directly into `tracing::Id::from_u64(stamp)` with a 64-entry TLS span stack and cold-path clone refcounting.
   - **`ShmTracingLayer<C>`:** `tracing_subscriber::Layer` composing onto `tracing_subscriber::registry()`.
   - **`SiteCache`:** 16-entry TLS MRU cache + process-local `RwLock<PtrMap<u32>>` mapping `&'static tracing::Metadata` → SHM `site_id` once (**zero** SHM symbol-table touches thereafter).
   - **`SidecarArrowSink`:** zero-per-row-alloc Arrow `RecordBatch` builder producing typed columns `(timestamp, stamp, related, kind, level, target, name, status, ok, route, extra)` with O(1) pre-compiled per-`site_id` plans.

## Hardware & Environment

- **CPU:** AMD Ryzen 7 5800X (16 logical CPUs, $P = 16$)
- **OS / Toolchain:** Linux 7.3.0 x86_64, GLIBC 2.43 (`__rseq_size = 33`, `__rseq_offset = -320`), `rustc 1.102.0-nightly`
- **Build Mode:** `--release --offline` on idle CPU

## Verification & Real `SIGKILL` Recovery Results

All 5 tests pass (`cargo clippy --all-targets --offline -- -D warnings` clean with 0 warnings; `cargo test --release --offline -- --nocapture`):

| Test | Scope | Result |
|---|---|---|
| `tests::memfd_rseq_per_cpu_roundtrip_and_symbols` | Anonymous `memfd_create` + both `RseqCpu` & `AtomicCpu` + `ShmSymbolTable` + `SidecarArrowSink` | **PASS** (210/210 rows, 2 sites, 0 errors) |
| `tests::tracing_subscriber_and_layer_shm_arrow_fidelity` | Unmodified `tracing::info_span!` + nested span + `tracing::info!` (scalars + strings + extra) through both `ShmTracingSubscriber` and `ShmTracingLayer + Registry` | **PASS** (exact 9 rows, parent links, `status`, `ok`, `route`, `extra` verified in Arrow) |
| `tests::hardened_reader_survives_corrupted_shm_and_mid_write_slots` | Injected `WRITING_BIT` mid-write slot, bit-flipped checksum, invalid `site_id`, oversized `spill_len` | **PASS** (0 panics; exact valid `[1, 2, 6]` recovered; 1 mid-write, 1 checksum, 1 site, 1 bounds error counted) |
| `sigkill_16_thread_tracing_host_recovers_all_committed_into_arrow` | Real 16T `host_app` (`RseqCpu`, `ShmTracingSubscriber`) + live `sidecar` in **1 single 8.07 MiB `MAP_SHARED` file (16 arenas)**, hit with real **`SIGKILL` mid-burst** | **PASS**: `host_crashed=true`, **103,139 committed rows -> 51 Arrow batches (103,139 Arrow rows)**, caught **`uncommitted_mid_kill=1` (`mid_write_slots=1`)**, `103139 + 1 == final_head` exact, `0` checksum/site/torn/bounds errors, `6` `rseq` aborts, `41,262` verified `/api/v1/*` route rows |
| `sigkill_256_thread_parked_host_fixed_p_arenas` | Real **256T `host_app` (240 parked + 16 active `tracing` threads)** inside the **exact same 8.07 MiB / 16-arena single `MAP_SHARED` file**, hit with real **`SIGKILL` mid-burst** | **PASS**: `host_crashed=true`, **112,142 committed rows -> 55 Arrow batches**, **240/240 parked-thread events recovered into Arrow**, `uncommitted_mid_kill=0`, `0` checksum/site/torn/bounds errors, `2` `rseq` aborts |

## Idle-CPU Release Benchmark Results

### Bench 1: Raw `MAP_SHARED` Per-CPU Arena vs In-Process `trace-lease::Pool`
*(Single `MAP_SHARED` file: $P=16$, `slots_per_cpu = 8192`, `spill_bytes_per_cpu = 256 KiB` -> strictly fixed **12.03 MiB** across all thread counts. Includes full per-slot 32-bit checksum + two-phase `WRITING_BIT` seqlock + zero-TOCTOU volatile reads; `trace-lease::Pool` is in-process non-crash-safe reference.)*

#### 1T Uncontended (`1T x 2,000,000 = 2,000,000` events)
| Backend | Throughput (M ev/s) | Agg ns/ev | Per-Emitter ns/ev | rseq Aborts | Abort % | Memory (MiB) | Notes |
|---|---:|---:|---:|---:|---:|---:|---|
| `MAP_SHARED RseqCpu (P=16, 1C)` | **48.59** | **20.58** | **20.58** | 3 | 0.00015% | 12.03 | 16 SHM arenas (1C), 9431 full |
| `MAP_SHARED AtomicCpu (P=16, 1C)` | 40.23 | 24.86 | 24.86 | 0 | 0.00000% | 12.03 | 16 SHM arenas (1C), 212 full |
| `in-proc trace-lease::Pool` | 17.33 | 57.70 | 57.70 | 0 | 0.00000% | 2.01 | 32 blk, 48 recalls |

#### 16T Saturated (`16T x 500,000 = 8,000,000` events)
| Backend | Throughput (M ev/s) | Agg ns/ev | Per-Emitter ns/ev | rseq Aborts | Abort % | Memory (MiB) | Notes |
|---|---:|---:|---:|---:|---:|---:|---|
| `MAP_SHARED RseqCpu (P=16, 1C)` | 36.62 | 27.31 | 436.89 | 21 | 0.00026% | 12.03 | 16 SHM arenas (1C), consumer-bound |
| `MAP_SHARED AtomicCpu (P=16, 1C)` | 35.18 | 28.43 | 454.81 | 0 | 0.00000% | 12.03 | 16 SHM arenas (1C), consumer-bound |
| `MAP_SHARED RseqCpu (P=16, 4C)` | **112.13** | **8.92** | **142.69** | 10 | 0.00013% | 12.03 | 16 SHM arenas (4C), 1.73M full |
| `MAP_SHARED AtomicCpu (P=16, 4C)` | **119.26** | **8.39** | **134.17** | 0 | 0.00000% | 12.03 | 16 SHM arenas (4C), 1.27M full |
| `in-proc trace-lease::Pool` | 282.89 | 3.53 | 56.56 | 0 | 0.00000% | 6.79 | 108 blk, 75 recalls |

#### 64T Oversubscribed 4x (`64T x 125,000 = 8,000,000` events)
| Backend | Throughput (M ev/s) | Agg ns/ev | Per-Emitter ns/ev | rseq Aborts | Abort % | Memory (MiB) | Notes |
|---|---:|---:|---:|---:|---:|---:|---|
| `MAP_SHARED RseqCpu (P=16, 1C)` | 38.19 | 26.19 | 1676.04 | 17 | 0.00021% | 12.03 | 16 SHM arenas (1C) |
| `MAP_SHARED AtomicCpu (P=16, 1C)` | 30.81 | 32.46 | 2077.40 | 0 | 0.00000% | 12.03 | 16 SHM arenas (1C) |
| `MAP_SHARED RseqCpu (P=16, 4C)` | **113.07** | **8.84** | **566.03** | 5 | 0.00006% | 12.03 | 16 SHM arenas (4C) |
| `MAP_SHARED AtomicCpu (P=16, 4C)` | **157.08** | **6.37** | **407.43** | 0 | 0.00000% | 12.03 | 16 SHM arenas (4C) |
| `in-proc trace-lease::Pool` | 259.28 | 3.86 | 246.84 | 0 | 0.00000% | 8.05 | 128 blk, 129 recalls |

#### 256T Parked-Thread Stranding (`240 parked + 16 active x 250,000 = 4,000,240` events)
| Backend | Throughput (M ev/s) | Agg ns/ev | Per-Emitter ns/ev | rseq Aborts | Abort % | Memory (MiB) | Notes |
|---|---:|---:|---:|---:|---:|---:|---|
| `MAP_SHARED RseqCpu (P=16, 1C)` | 44.58 | 22.43 | 358.87 | 6 | 0.00015% | **12.03** | 16 SHM arenas (1C), **0 recalls** |
| `MAP_SHARED AtomicCpu (P=16, 1C)` | 37.50 | 26.66 | 426.61 | 0 | 0.00000% | **12.03** | 16 SHM arenas (1C), **0 recalls** |
| `MAP_SHARED RseqCpu (P=16, 4C)` | **129.02** | **7.75** | **124.01** | 2 | 0.00005% | **12.03** | 16 SHM arenas (4C), **0 recalls** |
| `MAP_SHARED AtomicCpu (P=16, 4C)` | 117.58 | 8.50 | 136.08 | 0 | 0.00000% | **12.03** | 16 SHM arenas (4C), **0 recalls** |
| `in-proc trace-lease::Pool` | 204.11 | 4.90 | 78.39 | 0 | 0.00000% | 15.97 | 254 blk, 279 recalls |

### Bench 2: Affixed `tracing` Front-End -> Single `MAP_SHARED` P-CPU Arena -> Real Out-of-Process Arrow `sidecar`
*(Two real OS processes: `host_app` running unmodified `tracing::info_span!` + `tracing::info!` with scalars + route strings + extra `seq` into ONE 12.07 MiB `MAP_SHARED` file, drained live by `sidecar` into typed Arrow `RecordBatch`es of 4096 rows; 0 checksum/site/torn errors across all runs.)*

#### 1T Live Out-of-Process Arrow Sidecar (`100,000` span+event pairs = `500,000` Arrow rows)
| Front-End & Mode | T | Arrow Rows | E2E Arrow Throughput (M rows/s) | E2E ns/row | Host ns/iter (span+ev) | Arrow Batches | rseq Aborts | SHM (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `ShmTracingLayer + Registry (RseqCpu, 1W)` | 1 | 500,000 | 7.79 | 128.4 | 541.5 | 123 | 0 | 12.07 |
| `ShmTracingSubscriber zero-Reg (RseqCpu, 1W)` | 1 | 500,000 | **9.82** | **101.9** | **403.0** | 123 | 0 | 12.07 |
| `ShmTracingSubscriber zero-Reg (AtomicCpu, 1W)` | 1 | 500,000 | 8.63 | 115.9 | 470.8 | 123 | 0 | 12.07 |
| `Direct ShmEvent + strings (RseqCpu, 1W)`\* | 1 | 500,000 | 6.42 | 155.7 | **133.3** | 123 | 0 | 12.07 |

*\*In `Direct ShmEvent + strings`, 100% of all 500,000 rows carry both a dictionary `route` string AND a formatted `extra` (`seq=...`) column (host cost = 26.7 ns/event for 5 events), whereas `tracing::info_span! + info!` emits 5 rows per iteration where 3 are 0-field lifecycle rows (`Enter`/`Exit`/`Close`) and 2 carry strings/scalars.*

#### 16T Live Out-of-Process Arrow Sidecar (`16T x 25,000` span+event pairs = `2,000,000` Arrow rows)
| Front-End & Mode | T | Arrow Rows | E2E Arrow Throughput (M rows/s) | E2E ns/row | Host ns/iter (span+ev) | Arrow Batches | rseq Aborts | SHM (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `ShmTracingLayer + Registry (RseqCpu, 1W)` | 16 | 2,000,000 | 5.04 | 198.5 | 15428.0 | 489 | 57 | 12.07 |
| `ShmTracingSubscriber zero-Reg (RseqCpu, 1W)` | 16 | 2,000,000 | 6.07 | 164.8 | 12744.8 | 489 | 49 | 12.07 |
| `ShmTracingSubscriber zero-Reg (RseqCpu, 4W)` | 16 | 2,000,000 | **17.96** | **55.7** | 4015.7 | 491 | 22 | 12.07 |
| `ShmTracingLayer + Registry (RseqCpu, 4W)` | 16 | 2,000,000 | **20.26** | **49.4** | 3520.1 | 491 | 13 | 12.07 |
| `ShmTracingSubscriber zero-Reg (AtomicCpu, 4W)` | 16 | 2,000,000 | **19.16** | **52.2** | 3741.8 | 489 | 0 | 12.07 |
| `Direct ShmEvent + strings (RseqCpu, 4W)`\* | 16 | 2,000,000 | **13.51** | **74.0** | 1094.2 | 490 | 13 | 12.07 |

## Key Findings

1. **Affixed `tracing` Front-Ends Work Seamlessly Over Crash-Surviving $P$-CPU `MAP_SHARED`:** Both zero-`Registry` `ShmTracingSubscriber` and `Registry`-composable `ShmTracingLayer` run unmodified `tracing::info_span!` / `tracing::info!` at **9.82 M Arrow rows/s (1T, 1W)** and **18–20.3 M Arrow rows/s (16T, 4W)** across two real OS processes with full typed Arrow `RecordBatch` output.
2. **Zero-`Registry` vs `Registry + Layer`:** At 1T (producer-visible), `ShmTracingSubscriber (RseqCpu)` cuts host span+event cost from `541.5 ns` (`Registry + Layer`) down to **`403.0 ns` (1.34x faster)** and boosts E2E Arrow throughput from `7.79` to **`9.82 M rows/s` (1.26x faster)**. At 16T with 4 Arrow workers, both front-ends saturate the 4-worker Arrow builder equally at **18–20.3 M Arrow rows/s**.
3. **Strictly $O(\text{CPUs})$ SHM Memory — Zero Thread-Stranding:** 1 thread, 16 threads, 64 threads, and 256 threads (240 parked + 16 active) all share the **exact same single 12.03 MiB / 16-arena `MAP_SHARED` file** (8.07 MiB at `4096` slots/CPU) with **0 recalls** and **0.00005%–0.00026% `rseq` abort rates**, whereas `trace-lease::Pool` balloons to `15.97 MiB` (254 blocks, 279 recalls) even without spill rings.
4. **100% Provable `SIGKILL` Recovery:** Real mid-burst `SIGKILL` on 16T and 256T `tracing` hosts produced exact `committed_rows + uncommitted_mid_kill == final_head_seq` with 0 checksum/site/torn errors and 240/240 parked-thread events recovered into Arrow.

## Reproduction Commands

```bash
# Lint (0 warnings, strict #![deny(unsafe_code)] outside shm_sys)
cargo clippy --manifest-path experiments/rseq-shm-sidecar/Cargo.toml --all-targets --offline -- -D warnings

# Full release unit + real multi-process SIGKILL tests
cargo test --manifest-path experiments/rseq-shm-sidecar/Cargo.toml --release --offline -- --nocapture

# Build release binaries + run full idle-CPU benchmark suite
cargo build --manifest-path experiments/rseq-shm-sidecar/Cargo.toml --release --offline --bins --example bench
cargo run --manifest-path experiments/rseq-shm-sidecar/Cargo.toml --release --offline --example bench
```
