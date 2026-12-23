# Wave 1 Experiment 4: Predecessor-Free Drain, Circular Flight-Recorder, and `MAP_SHARED` Crash Survival

Validates **Axes 7, 6, and 5** of [`design/architecture/options0.gemini-4-carbon.md`](../../design/architecture/options0.gemini-4-carbon.md) and resolves **Findings #1 and #2** of [`design/sinks/lance-review0.gpt63a.md`](../../design/sinks/lance-review0.gpt63a.md) in a standalone offline crate.

## Safety Boundary

- `#![deny(unsafe_code)]` is enforced at [`src/lib.rs`](src/lib.rs), [`src/bin/shm_emitter.rs`](src/bin/shm_emitter.rs), [`tests/shm_sigkill.rs`](tests/shm_sigkill.rs), and [`examples/bench.rs`](examples/bench.rs).
- **Part A (`src/predecessor_free.rs`)** and **Part B (`src/flight_recorder.rs`)** are **100% safe Rust**.
- **Part C (`src/shm.rs`)** is 100% safe Rust built strictly on top of [`src/shm_mmap.rs`](src/shm_mmap.rs) (`#[allow(unsafe_code)]`), which isolates `libc::mmap`, `libc::munmap`, `libc::memfd_create`, `libc::kill(..., SIGKILL)`, and bounds-checked volatile/atomic primitives. Shared memory is **never** cast to `&[u8]`/`&mut [u8]` references, preventing Rust aliasing UB and TOCTOU double-reads across process boundaries.

---

## What Was Built

### Part A — Predecessor-Free Pool/Reader + `OrderedStream<T, P>` (Axis 7, `src/predecessor_free.rs`)

1. **No `MetaLine::previous` blocking:** `PfPool<T>` / `PfReader<T>` remove predecessor chaining entirely. `PfCursor` stamps consecutive `(cursor_id: u16, cursor_seq: u48)` into each admitted item (and implements `Sequenced` for `trace_event::EventSlot<S>` and `StampedItem<T>`). `PfReader` drains any ready block immediately in any order, rotating block allocation and sweeps circularly so steady-state traffic stays naturally FIFO.
2. **Race-free striped `close()` / `try_seal()` gate (Finding #2 fix):** `PfPool` uses 32 cache-line-aligned (`#[repr(align(128))]`) admission stripes (`CLOSED_BIT | active_offers`). Every `offer()` acquires a stripe guard before checking `CLOSED_BIT` and releases it before any credit-condvar wait. `try_seal()` sets `CLOSED_BIT` across all 32 stripes and returns `true` only once every stripe has zero active offers and all grown heads are adopted—making acknowledged-after-seal offers impossible.
3. **Unconditionally deadlock-free `PfCut` (Finding #1 fix):** `PfCut::drain_all` drains all snapshotted `owed` rows in a single linear pass with zero predecessor waiting and zero yielding.
4. **Opt-in edge reordering (`OrderedStream<T, P>`):**
   - **Fast path (99.9%):** Contiguous in-order single-cursor slices pass straight to `inner.on_batch` with zero copies and zero heap allocations.
   - **Reorder path:** Out-of-order block spills park as contiguous `ParkedRun`s in a per-cursor `BTreeMap` alongside their lock-step `spill_bytes`, flushing in exact FIFO order as soon as the trailing block drains—or emitting explicit `SequenceGap` notifications when a bounded lossy window overflows.

### Part B — Circular Flight-Recorder + Triggered Pinning (Axis 6, `src/flight_recorder.rs`)

- Fixed pre-allocated circular ring of `N` blocks (`N × block_capacity`, zero steady-state heap allocations) implementing `trace_lease::Processor<EventSlot<S>>`.
- **Tier 1 (steady state):** Scans every slice in place with a zero-allocation `Tier1Metrics` + 32-bucket log2 latency histogram pass and overwrites the oldest unpinned block—building **0 Arrow `RecordBatch`es**.
- **Tier 2 (anomaly trigger):** On `level >= ERROR`, `latency_us > threshold`, or explicit `trigger_now()`, pins the trailing `W` completed pre-trigger blocks plus the trigger block and `post_trigger_blocks` tail, deduplicating overlapping windows and materializing ONLY those blocks in chronological order through `trace_arrow::ArrowProcessor`.

### Part C — `MAP_SHARED` / `memfd_create` Crash-Survival Recorder (Axis 5, `src/shm.rs` + `src/shm_mmap.rs`)

- Supports both file-backed `MAP_SHARED` regions and anonymous Linux `memfd_create` regions.
- **Zero raw pointers in SHM:** Events carry compact `u32` `site_id`s indexing an append-only, offset-addressed UTF-8 `SymbolSegment` with per-entry checksums.
- **Two-phase seqlock slot commit:** Writers store `seq | WRITING_BIT` (`Release`), write 7 aligned payload `u64` words (including a 32-bit FNV/mix checksum), and commit `seq` (`Release`).
- **Hardened untrusted-SHM reader:** Reads header geometry and indices once into private registers (zero TOCTOU), validates all offsets with checked arithmetic, and recovers 100% of committed events after real OS `SIGKILL` even when threads are killed mid-slot-write.

---

## Verification & Test Results

Run lints and tests:

```bash
cargo clippy --manifest-path experiments/predecessor-free-and-flight-recorder/Cargo.toml --all-targets --offline -- -D warnings
cargo test --manifest-path experiments/predecessor-free-and-flight-recorder/Cargo.toml --release --offline -- --nocapture
```

Key verified proofs (12/12 tests passing in `--release`):

- **`finding1_adversarial_cut_schedule_never_hangs_and_reorders_fifo`**: Reproduces exact `lance-review0` Finding #1 state (`depth=1`, `owed=[0, 1]`, `readable=[1, 1]`); `PfCut::drain_all` completes immediately with zero hang, and `OrderedStream` emits `[11, 12]` in exact FIFO order.
- **`finding2_paused_offer_grant_cannot_succeed_after_seal`**: Pauses an offer strictly inside the gate before `claim_or_grow`; proves `try_seal()` returns `false` while paused, `true` after completion, final drain recovers the row, and all post-seal offers return `Err(Refusal::Closed)`.
- **`stress_100k_randomized_mt_cut_and_close`**: 100,000 multi-threaded randomized rounds (4 workers + reader, 50,074 concurrent `PfCut`s, 688,479 acknowledged == 688,479 drained offers, **0 hangs**, **0 acknowledged-after-seal offers**).
- **`ordered_stream_exact_fifo_under_reverse_block_drain_and_spill`**: Drains 4 interleaved multi-block cursor streams strictly in reverse block-ID order with variable-length spill bytes; proves 100% exact FIFO and spill fidelity.
- **`healthy_traffic_builds_zero_arrow_batches_with_constant_memory`**: 100,000 healthy `TRACE`/`DEBUG` events -> 0 Arrow batches, 0 materialized rows, strictly constant ring capacity.
- **`single_error_after_50k_trace_events_recovers_full_causal_pre_error_window`**: Injecting 1 `ERROR` after 50,000 `TRACE`/`DEBUG` events recovers 100% of the trailing `W = 8` full pre-error blocks (`8,192+` pre-error rows + error + post-trigger tail) into Arrow `RecordBatch`es in exact chronological order.
- **`sigkill_mid_burst_single_emitter_recovers_100_percent_contiguous_prefix`** (`tests/shm_sigkill.rs`): Real child process (`shm-emitter`) killed mid-burst via `libc::kill(pid, SIGKILL)` -> `status.signal() == Some(SIGKILL)`, observed `write_seq=20212`, `uncommitted=1` (killed mid-slot!), recovered all **20,211** committed events (`0..20,211`) with zero gaps and zero checksum errors.
- **`sigkill_mid_burst_4_threads_recovers_exact_per_emitter_prefixes`** (`tests/shm_sigkill.rs`): 4-thread child killed mid-burst via `SIGKILL` -> observed `write_seq=21620`, `uncommitted=4` (all 4 threads caught mid-emit!), recovered all **21,616** committed events forming exact gap-free contiguous per-emitter prefixes `0..N_t` with zero corruption.

---

## Benchmarks (Clean Sequential Idle-CPU Run)

Host: AMD Ryzen 7 5800X (16T), Linux 7.3.0 x86_64, `rustc 1.102.0-nightly`.

### Bench 1 (Axis 7): `PfPool` vs `OrderedStream` vs `trace-lease::Pool` + 16T `PfCut`
- **1T (8M rows):** `trace-lease::Pool` `17.38 M rows/s` (57.52 ns) · `PfPool + raw Metrics` `20.40 M rows/s` (49.01 ns) · `PfPool + OrderedStream<Metrics>` **`24.61 M rows/s`** (40.64 ns, 99.45% fast-path, `parked=43,712`).
- **16T (16M rows):** `trace-lease::Pool` `157.24 M rows/s` (6.36 ns) · `PfPool + raw Metrics` `142.48 M rows/s` (7.02 ns) · `PfPool + OrderedStream<Metrics>` `139.96 M rows/s` (7.15 ns, **1.8% reorder overhead**, `parked=52,352` = 99.67% fast-path).
- **16T Continuous Load `PfCut` (200 cuts, 12.37M rows drained):** `p50 = 606.5 µs`, `p99 = 680.6 µs`, `max = 696.1 µs` (**0 hangs!**).

### Bench 2 (Axis 6): Continuous `ArrowProcessor` vs Circular `FlightRecorder`

| Mode | Throughput (M rows/s) | Batches Built | Materialized Rows | Fixed Ring RAM | Arrow Alloc |
|---|---:|---:|---:|---:|---:|
| Continuous `ArrowProcessor` (100% mat) | 24.41 | 4,000 | 16,384,000 (100%) | — | 666.23 MiB |
| **`FlightRecorder` 0.0% trigger (steady)** | **156.99 (6.4×)** | **0** | **0 (0.00%)** | 4.00 MiB | **0.00 MiB** |
| **`FlightRecorder` 0.1% block triggers** | **148.13 (6.1×)** | 24 | 98,304 (0.60%) | 4.00 MiB | **4.00 MiB (166× less)** |
| **`FlightRecorder` 1.0% block triggers** | **112.29 (4.6×)** | 240 | 983,040 (6.00%) | 4.00 MiB | **39.97 MiB (16.7× less)** |

### Bench 3 (Axis 5): `MAP_SHARED` SHM Producer Emit vs In-Process `trace-lease`
- **1T:** `MAP_SHARED` `emit_spsc` (0 RMW) **`77.33 M ev/s` (12.93 ns)** · `emit_mpsc` `60.47 M ev/s` (16.54 ns) · In-process `trace-lease::Pool` `18.65 M ev/s` (53.63 ns).
- **16T:** `MAP_SHARED` (1 shared MPSC) `30.69 M ev/s` · **`MAP_SHARED` (16 per-thread SPSC `memfd`s) `538.14 M ev/s` (1.86 ns agg)** · In-process `trace-lease::Pool` `179.67 M ev/s` (5.57 ns agg).

Build and run the full benchmark suite on an idle machine:

```bash
cargo build --manifest-path experiments/predecessor-free-and-flight-recorder/Cargo.toml --release --offline --examples
cargo run --manifest-path experiments/predecessor-free-and-flight-recorder/Cargo.toml --release --offline --example bench
```

For a brief smoke run:

```bash
cargo run --manifest-path experiments/predecessor-free-and-flight-recorder/Cargo.toml --release --offline --example bench -- --quick
```

Benchmarks included in [`examples/bench.rs`](examples/bench.rs):
1. **Bench 1 (Axis 7):** `PfPool` raw commutative `MetricsProcessor` vs `OrderedStream<MetricsProcessor>` vs baseline `trace-lease::Pool` (1T & 16T), plus `PfCut` latency (p50/p99/max) under continuous 16T load.
2. **Bench 2 (Axis 6):** Continuous `ArrowProcessor` (100% materialization) vs `FlightRecorder` (0.0% steady state, 0.1% block triggers, 1.0% block triggers) comparing M rows/s, Arrow batches built, rows materialized, ring memory, and Arrow allocation bytes.
3. **Bench 3 (Axis 5):** `MAP_SHARED` SHM producer emit throughput (1T SPSC/MPSC, 16T shared MPSC, 16T per-thread SPSC `memfd`s) vs in-process `trace-lease::Pool`.
