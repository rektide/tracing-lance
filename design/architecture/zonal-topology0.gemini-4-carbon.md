---
type: DesignProposal
title: "Zonal Affinity, Elastic Consumers, and Thread-per-Core (`compio`) Topologies"
description: "Unified hardware-aware topology architecture (`trace-topology`, `trace-topology-sys`, `trace-compio`) spanning single global consumers, elastic floating worker pools, CCX/NUMA-pinned zones with grant-boundary CPU sampling, and `!Send` thread-per-core `compio` (`io_uring`) proactors — while closing `Cut` predecessor and shutdown admission-gate races."
resource: /design/architecture/zonal-topology0.gemini-4-carbon.md
status: draft
generated: { by: 'model:google/gemini-4-carbon', at: 2026-12-14 }
sources:
  - { resource: /Cargo.toml, title: "Workspace crate graph and `[workspace.lints.rust] unsafe_code = \"forbid\"` baseline" }
  - { resource: /crates/lease/src/lib.rs, title: "`Pool<T>`, `Reader<T>`, `Cursor`, `Cut`, `try_seal`, `ShardedPool<T>`, and `THREAD_SHARD_SEED` routing" }
  - { resource: /crates/driver/src/lib.rs, title: "`WaitStrategy`, `ParkedWake`, `FlushTicket`, `DriverHandle<P>`, and `ShardedDriver<P>`" }
  - { resource: /crates/capture/src/lib.rs, title: "`TracingLayer<C>`, `TargetPool`, `TLS_CURSOR`, and `Refusal::WrongRun` cursor recovery" }
  - { resource: /crates/event/src/lib.rs, title: "64-byte `Copy` `EventSlot<S>`, `stamp` (`thread_idx << 48 | ordinal`), and `SiteDescriptor`" }
  - { resource: /crates/arrow/src/lib.rs, title: "Stateful `ArrowProcessor` (`CallsitePlan`, `SymbolDict`, `KnownBuilder`) motivating lane-paired state" }
  - { resource: /crates/clock-rdtsc/src/lib.rs, title: "Audited leaf crate `#![deny(unsafe_code)]` + `#[allow(unsafe_code)] mod arch` precedent" }
  - { resource: /experiments/PERF.md, title: "16-thread Zen 3 per-event cost anatomy, 128 B cache-line isolation, and single-reader ceiling" }
  - { resource: /experiments/DRIVER.md, title: "Paired `rtrb<u8>` spill, `ParkedWake` 3.8 µs futex wake, finite `cut()`, and 4-shard 83.32 M rows/s Arrow scaling" }
  - { resource: /design/sinks/lance-review0.gpt63a.md, title: "Deterministic witnesses for `Cut` predecessor hang (§1), `try_seal` post-close admission (§2), and small-WAL-file amplification" }
  - { resource: /design/clocks/rdtsc0.md, title: "RFC conventions, platform fallback guarantees, and isolated TCB design" }
  - { resource: /design/architecture/options0.gemini-4-carbon.md, title: "Companion exploration of seven architectural axes for high-rate low-contention event fabrics" }
  - { resource: /README.gemini-4-carbon.md, title: "Candidate Ringweave README framing open architectural horizons" }
---

# Zonal Affinity, Elastic Consumers, and Thread-per-Core (`compio`) Topologies

**Route emitter block grants by hardware locality (~0.001–0.014 ns/event amortized via grant-boundary CPU sampling), decouple virtual `Pool<T>` lanes from active consumer worker count (`1..=V` elastic scaling per zone without fragmenting `ArrowProcessor` state), and drive `!Send` processors natively inside `compio` (`io_uring`) thread-per-core loops with zero extra OS threads.**

As `tracing-lance` evolves into the **Ringweave** multicore event fabric, its core leased-ring primitive ([`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs)) already achieves **8–15 ns** L1-local transport synchronization (`31.0 ns` full direct emit with `NoClock`, **280.77 M rows/s** on 16 Zen 3 threads; [`experiments/PERF.md`](../../experiments/PERF.md#L27-L34)) and **83.32 M Arrow rows/s** across 4 sharded consumers ([`experiments/DRIVER.md`](../../experiments/DRIVER.md#L93-L97)). However, scaling beyond a single uniform L3 cache domain—or embedding inside modern share-nothing thread-per-core runtimes—exposes three architectural rigidities above `Pool<T>`:

1. **Topology-blind permanent TLS routing (`THREAD_SHARD_SEED % K`)** sends cache lines across AMD Zen CCDs and multi-socket NUMA links, turning 10 ns L1 operations into 60–180 ns inter-die coherence stalls and failing to heal when work-stealing or OS schedulers migrate threads.
2. **Rigid `1 Pool == 1 Reader == 1 OS Thread` cardinality** forces an all-or-nothing choice between permanent peak-provisioned threads (multiplying idle memory and small-file WAL commits) and single-consumer burst bottlenecks.
3. **`Send + 'static` OS-thread driver assumptions** conflict with thread-per-core proactors (`compio`, `monoio`, `glommio`), where `Condvar` parking freezes the reactor, background threads cause preemption tail-latency spikes, and completion-owned `IoBuf` handles and NVMe files are `!Send`.

This RFC specifies a single composable topology layer (`trace-topology`, `trace-topology-sys`, and `trace-compio`) plus two surgical lifecycle fixes in `trace-lease` / `trace-driver` that resolve every item above without altering `EventSlot<S>`, `Processor<T>`, or emitter call sites, while preserving `[workspace.lints.rust] unsafe_code = "forbid"` across all core crates.

---

## 1. Problem Diagnosis & Hardware Coherence Physics

### 1.1 What `ShardedPool` Actually Does Today

In [`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L44-L48) and [`ShardedPool::current_thread_shard`](../../crates/lease/src/lib.rs#L1020-L1025), multi-shard routing is implemented as:

```rust
static SHARD_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_SHARD_SEED: usize = SHARD_SEED.fetch_add(1, Ordering::Relaxed);
}

pub fn current_thread_shard(&self) -> &Arc<Pool<T>> {
    let seed = THREAD_SHARD_SEED.with(|s| *s);
    &self.shards[seed % self.shards.len()]
}
```

And in [`crates/driver/src/lib.rs`](../../crates/driver/src/lib.rs#L287-L308), `ShardedDriver::spawn` launches `K` unpinned OS threads via `std::thread::spawn`, while `ShardedPool::new` ([`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L994-L1009)) pre-allocates all `K` pools synchronously on whichever thread called `ShardedPool::new` (almost always `main` on NUMA Node 0).

### 1.2 Inter-CCX and Inter-Socket Coherence Penalties vs. Our 10–15 ns L1 Budget

Our 10–15 ns transport budget in [`PERF.md`](../../experiments/PERF.md#L33) holds **only** when the emitter's `WriterLine` stays in L1 `Modified` (`M`) state and the ring buffer's 64-byte `EventSlot` lines transition cleanly through a shared local L3 cache to a co-located consumer core. On modern multi-chiplet and multi-socket servers, cache-coherence latency is strongly non-uniform:

| Hardware Hop | Example Topology | Dirty Cache-Line Transfer / RFO | Ratio vs. 10 ns L1 Lease | Fabric Bandwidth Impact |
|---|---|---:|---:|---|
| **Same Core (L1d)** | `compio` inline consumer on Core `c` | **~1.0–1.5 ns** (3–5 cyc) | **0.1×** | Zero off-core traffic |
| **Same CCX / Shared L3 Slice** | 8-core AMD Zen 3/4/5 CCD (32 MiB L3) | **~12–18 ns** | **1.2–1.5×** | Contained inside local L3 ring/mesh |
| **Cross-CCD (Same Socket)** | Dual-CCD Ryzen 9 / 8–12 CCD EPYC via IOD, Intel Xeon SNC/Mesh quadrants | **~45–75 ns** | **4.5–7.5×** | Traverses Infinity Fabric / on-package mesh |
| **1-Hop Cross-Socket NUMA** | 2-Socket EPYC (xGMI) / 2-Socket Xeon (UPI) | **~110–180 ns** | **11–18×** | Consumes inter-socket coherent link BW |
| **2-Hop Cross-Socket NUMA** | 4-Socket Xeon / glueless 4P topologies | **~210–290 ns** | **21–29×** | Multi-hop directory snoop amplification |

Under `THREAD_SHARD_SEED % K` on a 2-socket system, **50% of emitting threads** (and **75%** on a 4-socket or 4-CCD system) are permanently paired with a `Reader<T>` running in a remote coherence domain. Worse, **four distinct cache-line classes** cross the inter-die fabric:

1. **Every 64 B `EventSlot` and `rtrb<u8>` spill line (Continuous Data Plane):** Pushing an event transitions the ring slot's 64-byte line to `Modified` in Socket 0's L1/L2 (`end.tx.push(row)` at [`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L544)). When Socket 1's `Reader` calls `head.rx.read_chunk(take)` ([`line 716`](../../crates/lease/src/lib.rs#L716)), Socket 1 issues cross-socket coherent reads that downgrade/pull every line across UPI/xGMI. When Socket 0 wraps that 1,024-slot block (`64 KiB`), every `push` triggers a cross-socket Read-For-Ownership (`RFO`) invalidating Socket 1's `Shared` copy. At 83 M rows/s, payload headers alone generate **5.33 GB/s** of raw inter-socket ring traffic before spill bytes.
2. **`rtrb` Atomic Head/Tail Indices (Batch Boundary Stalls):** `rtrb` caches shadow indices, but every `read_chunk` / `commit_all` and every producer wrap-check exchanges `write_idx` (`Acquire`/`Release`) and `read_idx` across sockets (~110–180 ns per cache-line miss).
3. **Hot-Path `reader_parked` & Cold-Path Directory/Recall Lines (Control Plane):** Every single `Pool::offer` executes `self.reader_parked.load(Ordering::Acquire)` ([`line 425`](../../crates/lease/src/lib.rs#L425), [`548`](../../crates/lease/src/lib.rs#L548)). Whenever a remote reader parks and unparks (`reader_parked.store(true, SeqCst)` at [`line 699`](../../crates/lease/src/lib.rs#L699)), it invalidates `reader_parked` across every remote emitter core simultaneously. At every grant/retire boundary (`1,024` events), `FreeDirectory::words[w]` (`compare_exchange_weak` vs `fetch_or`), `MetaLine::previous`, and partial-recall `WriterLine::loan.try_lock()` ([`line 823`](../../crates/lease/src/lib.rs#L823)) bounce across sockets.
4. **Linux First-Touch Node-0 DRAM Pinning Trap:** Because `ShardedPool::new` allocates all `initial_blocks` (`RingBuffer::new(depth)`) synchronously on the startup thread, Linux's default `MPOL_DEFAULT` local-allocation policy faults **100% of every shard's backing pages onto Node 0 DRAM**. Even if Shard 1's emitter *and* Shard 1's `Reader` both happen to run on Socket 1, any L3 eviction writes back to and fetches from Socket 0's memory controller.

### 1.3 Thread Migration Pathologies Under Work-Stealing & OS Schedulers

Even if `THREAD_SHARD_SEED` were initialized using the thread's startup CPU, two common runtime behaviors immediately break static TLS shard assignment:

- **OS Scheduler Load Balancing (Linux EEVDF / CFS):** Unpinned worker threads (standard Tokio multi-thread workers, `rayon` pools, gRPC/HTTP server pools) are routinely migrated across CCDs or NUMA nodes during wakeups (`select_task_rq_fair`). Once migrated from Node 0 to Node 1, the thread retains its Node-0 `THREAD_SHARD_SEED` forever—turning local emissions into permanent cross-socket traffic.
- **Movable `Cursor` Across Stolen Async Tasks:** `trace_lease::Cursor` is explicitly designed to be movable across threads with a logical stream owner ([`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L150-L157)). When Tokio steals a task holding a `Cursor` from Core 2 (Node 0) to Core 34 (Node 1), the cursor's `run` and `last` fields remain bound to the Node-0 `Pool<T>`.

### 1.4 Why Rigid `1:1:1` Cardinality (`Pool == Reader == OS Thread`) Fails Elastic Workloads

Coupling `1 Pool == 1 Reader == 1 permanent OS thread` creates an irreconcilable trade-off between **burst throughput** and **idle efficiency / storage write amplification**:

- **Over-provisioning (`K = 16` permanent shards/threads):**
  - Multiplies baseline memory across 16 `ArrowProcessor` instances (each pre-allocating `batch_size` column builders, `SymbolDict` hash tables, and `CallsitePlan` caches in [`crates/arrow/src/lib.rs`](../../crates/arrow/src/lib.rs#L206-L300)).
  - **Amplifies small WAL files at low traffic:** As quantified in [`design/sinks/lance-review0.gpt63a.md`](../sinks/lance-review0.gpt63a.md#L128), 5 events/s flushed on a 100 ms idle deadline already creates 432,000 one-row WAL files per day on *one* writer. Spreading 20 events/s across `K = 16` permanent shards divides per-shard arrival rate by 16×, preventing batches from filling and multiplying partial `on_idle` WAL publications and manifest churn by up to **16×**!
- **Under-provisioning (`K = 1` global consumer):**
  - Keeps idle memory minimal and batches dense at low load, but hits a hard single-core Arrow encoding wall at **~26.1 M rows/s** ([`DRIVER.md`](../../experiments/DRIVER.md#L95)), causing heavy event drops (`Observability`) or `credit_cv` application stalls (`Authoritative`) during 16–64 core bursts.

### 1.5 Why Dedicated Driver Threads Break Thread-per-Core (`compio`) Systems

Share-nothing thread-per-core architectures (`compio` on `io_uring`/IOCP, `monoio`, `glommio`, Seastar-style engines) enforce three invariants that `DriverHandle::spawn` ([`crates/driver/src/lib.rs`](../../crates/driver/src/lib.rs#L173-L194)) directly violates:

1. **Zero Core Oversubscription:** Every logical CPU pins exactly one proactor event loop. Spawning `K` extra OS driver threads forces the kernel scheduler to time-slice and preempt `io_uring` reactor threads, injecting 200–1,000 µs context-switch and `futex` wakeup jitter into p99.9 RPC tail latency.
2. **No Blocking `Condvar` Syscalls:** Calling `Reader::park_until_data` blocks the OS thread in `futex_wait`, stalling all in-flight NVMe and socket CQEs on that core.
3. **`!Send` Resources & Completion-Owned `IoBuf` Sinks:** In `compio`, open files (`compio::fs::File`), sockets, and registered `io_uring` buffer slabs are core-local (`!Send`). `io_uring` write operations take ownership of buffers via `IoBuf` (`async fn write_all_at<B: IoBuf>(&self, buf: B, pos: u64) -> BufResult<(), B>`). Requiring `P: Processor<T> + Send + 'static` prevents a processor from directly holding core-local `compio` handles or recycling `!Send` page-aligned `O_DIRECT` buffers.

---

## 2. One Unified Topology Model Across the Spectrum

We unify every deployment model—from a single background thread on a laptop to a 256-core 4-socket NUMA database or a pinned `compio` NVMe engine—through four orthogonal abstractions in `trace-topology` (paired with `trace-compio` for `io_uring` proactors):

1. **`HardwareTopology` & `ZoneId(u16)`:** An immutable description of `Z` disjoint execution zones (`1 <= Z <= MAX_ZONES`), an `O(1)` lookup table `cpu_to_zone: [ZoneId; MAX_CPUS]`, and each zone's allowed `CpuSet` and optional `numa_node: Option<u16>`.
2. **`Zone<T>` & `VirtualLane<T>` (`LaneId { zone: ZoneId, lane: u16 }`):** Each `Zone` owns `V` (`1 <= V <= 16`) lightweight **Virtual Lanes**. Each Virtual Lane wraps an independent `Arc<Pool<T>>` whose backing `rtrb` pages are first-touched on that zone's `CpuSet`, plus an atomic **`active_lane_mask: AtomicU16`** (with contiguous count `active_emitter_lanes: AtomicU16`) controlling how many lanes currently accept new block grants.
3. **`ZoneRouter` (Emitter Admission):** Resolves `(TLS, &mut ZonalCursor)` to a local `(ZoneId, LaneId)` using **Pinned TLS** (0.3 ns) for pinned threads or **Grant-Boundary CPU Sampling** (~0.001–0.014 ns/event amortized) for floating threads, continuing the leased block in L1 for `depth - 1` events without re-checking topology.
4. **`ConsumerExecutor` (Drain Scheduling):** Pluggable execution engine driving each zone's `LaneBundle<T, P>` (`Reader<T>` + paired `Processor<T>`):
   - **`DedicatedThread`** (`Z = 1, V = 1`): 1 permanent OS thread.
   - **`ElasticZonePool`** (`Z >= 1, V >= 1`): `min_workers..=max_workers` OS threads per zone (floating when `Z = 1`, affinity-pinned to `ZoneSpec::cpus` when `Z > 1`), dynamically activating and draining `1..=V` `LaneBundle`s on load watermarks.
   - **`CompioCoreExecutor`** (`Z = C` core zones, `V = 1` per core + optional `LocalBypass<T>`): 0 extra OS threads; cooperatively drained on each core's `compio` proactor loop with `!Send` `Processor<T>` and `eventfd`/`LocalWaker` wakeup.

### 2.1 Unified Topology Architecture

```mermaid
flowchart LR
    subgraph Emitters["Application Emitters (Unchanged API: TracingLayer / Direct)"]
        EP["Pinned Worker Thread\n(TLS_PINNED_ZONE: ~0.3 ns)"]
        EF["Floating / Tokio Thread\n(Grant-Boundary CPU Sample:\nonly when cursor.left == 0)"]
    end

    subgraph Router["ZonalPool<T> Admission Router"]
        ZR["cpu_to_zone[cpu] -> ZoneId\ntls_seed % active_lanes -> LaneId"]
    end

    subgraph Zone0["Zone 0 (e.g. NUMA Node 0 / CCD 0 / Core c)"]
        LB["Optional LocalBypass<T>\n(compio same-core 0-atomic fast ring)"]
        L0["Lane 0: Pool<T>\n(Always Active, NUMA-0 DRAM)"]
        L1["Lane 1: Pool<T>\n(Elastic: Active / Draining / Dormant)"]
        LV["Lane V-1: Pool<T>\n(Elastic: Active / Draining / Dormant)"]
    end

    subgraph Exec["Pluggable ConsumerExecutor (per Zone)"]
        W0["Primary Consumer W0\n(OS Thread or compio Core Loop)\nOwns LaneBundle(R0, P0)\n+ adopts Draining lanes"]
        W1["Elastic Worker W1..Wn\n(Pinned to Zone 0 CpuSet)\nWoken on Pressure, Parked on Quiet"]
    end

    EP --> ZR
    EF --> ZR
    EP -. "same-core compio fast path" .-> LB
    ZR --> L0
    ZR -. "when active_lanes > 1" .-> L1
    ZR -. "when active_lanes == V" .-> LV
    LB --> W0
    L0 --> W0
    L1 --> W1
    LV --> W1
    L1 -. "scale-down drain handoff" .-> W0
```

### 2.2 Spectrum Matrix: Every Deployment Point from One Architecture

| Deployment Mode | Builder Preset | Zones (`Z`) | Virtual Lanes / Zone (`V`) | Active Consumers / Zone | Consumer Pinning & Memory | Emitter Routing Cost |
|---|---|---:|---:|---|---|---|
| **1. Single Global Consumer** | `TopologyBuilder::single_global()` | `1` | `1` | Fixed `1` OS thread | Unpinned; standard allocator | **0 ns** extra (direct `Zone 0, Lane 0`) |
| **2. Elastic Floating Consumers** | `TopologyBuilder::elastic_global(1..=M)` | `1` | `M` | Elastic `1..=M` OS threads | Unpinned (`Cpus_allowed` mask); grows from 1 dense stream up to `M` under burst | **~0.4 ns** (`tls_seed % active_lanes` on grant) |
| **3. Elastic Per-NUMA / Per-L3 Zone** | `TopologyBuilder::zonal_numa(1..=N)` or `zonal_l3(1..=N)` | `Z` (`sysfs` NUMA or L3 CCDs) | `N` | Elastic `1..=N` OS threads **per zone** | `sched_setaffinity` to zone `CpuSet`; **NUMA-local first-touch** block pages | **~0.3 ns** (pinned) or **~0.001–0.014 ns/ev** amortized (grant CPU sample) |
| **4. Thread-per-Core (`compio`)** | `CompioTopology::per_core()` | `C` (+ optional `1` stray ingress zone) | `1` (+ `LocalBypass`) | `1` inline `compio` task per core (**`0` extra OS threads**) | Strict 1-thread-per-core; `!Send` `Processor` + `IoBuf` NVMe/net sinks; `eventfd` idle poll | **~2–3 ns total** (`LocalBypass`, 0 atomics) or **~10 ns** (cross-core `Pool`) |

> [!IMPORTANT]
> **Zero Fragmentation at Idle:** In modes 2 and 3, when a zone is running at its minimum scale (`1` active consumer), `active_emitter_lanes` is `1`. **100% of new block grants in that zone funnel into `Lane 0`**, producing dense 4,096-row Arrow batches and a single active WAL stream while `Lanes 1..V` sit `Dormant` at `initial_blocks` (e.g. `2` blocks = `160 KiB`) consuming zero sweep CPU and emitting zero 1-row idle flushes.

---

## 3. Topology Discovery & Ultra-Cheap Emitter Zone Resolution

### 3.1 Zero-C-Dependency Linux `sysfs` Discovery + Affinity Intersection

To preserve pure-Rust builds (`musl`, cross-compilation, offline Cargo vendoring) without `libhwloc` or `libnuma` C dependencies, `trace-topology` discovers hardware hierarchy directly from stable Linux kernel ASCII interfaces in 100% safe Rust (`#![forbid(unsafe_code)]`):

1. **Process Affinity Intersection First (`/proc/self/status` / `sched_getaffinity`):**
   - Parse `Cpus_allowed_list:` from `/proc/self/status` (using Linux's standard range syntax `"0-7,16-23"`), cross-checked when `trace-topology-sys` is enabled via `sched_getaffinity(0, ...)`.
   - Every subsequent NUMA or L3 CPU mask is **intersected with `allowed_cpus`**. Zones whose intersection is empty are pruned automatically. This guarantees correct behavior inside Kubernetes `cpuset` cgroup v2 containers, `taskset`, `numactl --physcpubind`, and Slurm allocations.
2. **NUMA Node Discovery (`/sys/devices/system/node/`):**
   - Read `/sys/devices/system/node/online` -> for each node `n`, parse `/sys/devices/system/node/node{n}/cpulist`, intersect with `allowed_cpus`, and record `numa_node = Some(n)`.
3. **L3 / LLC Cache-Domain (CCX/CCD) Discovery (`/sys/devices/system/cpu/`):**
   - On multi-chiplet processors (e.g., AMD Zen 3/4/5 Ryzen 9 and EPYC where a single NUMA node can contain 2–12 distinct 32 MiB L3 CCDs, or Intel Xeon Sub-NUMA Clustering), NUMA granularity alone leaves 45–75 ns cross-CCD fabric hops inside a socket.
   - For each CPU `c` in `allowed_cpus`, inspect `/sys/devices/system/cpu/cpu{c}/cache/index*` where `level == "3"` and `type == "Unified"`, parsing `shared_cpu_list` and mapping `c` to its containing `numa_node`. Deduplicating unique `(numa_node, shared_cpu_list & allowed_cpus)` sets yields exact L3 cache islands across x86-64 (AMD/Intel) and AArch64 (Neoverse CMN clusters) with **zero vendor CPUID model tables**.
4. **Physical Core / SMT Sibling Discovery (for `thread_per_core`):**
   - Parse `/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list` so `TopologyBuilder` can optionally allocate one worker per physical core (`SmtPolicy::OnePerPhysicalCore`) or one per logical hardware thread (`SmtPolicy::AllLogicalCpus`).
5. **Zero-`libnuma` Local DRAM Placement via Pinned First-Touch:**
   - Instead of calling `Pool::new` for all zones on `main` (which faults all ring pages onto Node 0), `ZonalPool` constructs each zone's `Pool<T>` instances (or executes a 4 KiB-stride zero-touch pass over `RingBuffer::new(depth)`) **inside a short bootstrap closure on that zone's affinity-pinned primary worker thread** (or temporarily sets thread affinity to `zone.cpus` during startup construction and restores the caller's original affinity mask afterward).
   - Under Linux's default `MPOL_DEFAULT` page-fault policy, physical pages are allocated directly from the local NUMA node's buddy allocator with **zero `libnuma` linkage**. When `try_grow_one` fires dynamically from an emitter thread, that emitter just sampled its CPU as belonging to `zone`, so first-touch during dynamic `boxcar::Vec` growth *also* faults onto the local NUMA node!
6. **Portable Fallback & Deterministic Test Overrides:**
   - On macOS, Windows, WASM, or stripped containers lacking `/sys`, discovery never panics: it returns `HardwareTopology::single_fallback(std::thread::available_parallelism())` (`Z = 1`).
   - `TopologyBuilder::with_synthetic_zones(&[CpuSet])` lets CI tests exercise 4-zone NUMA migration, cross-zone flush barriers, and elastic scaling deterministically on any 2–8 core runner.

### 3.2 Fast Emitter Zone Resolution: Grant-Boundary CPU Sampling

If an emitter queried the OS for its current CPU on *every* event, even a fast Linux vDSO `sched_getcpu()` call (~12–18 ns) or `rdtscp` instruction (~10–13 ns + ROB serialization) would double our 10–15 ns `Pool::offer` hot path.

The key architectural observation comes directly from [`Pool::offer`](../../crates/lease/src/lib.rs#L534-L556):

- **99.9% of emits (`cursor.left > 0`, i.e., `1,023` out of `1,024` events at `depth = 1024`) continue writing into an already-leased `Block<T>`!** Switching zones mid-block on every event would abandon partial blocks on transient scheduler bounces and fragment downstream batches.
- **CPU / NUMA zone resolution only needs to run when `cursor.left == 0` (entering `#[cold] offer_grant`)**—or when a block recall resets `cursor.left = 0` ([`line 552`](../../crates/lease/src/lib.rs#L552))!

We pair **Pinned TLS Fast Bypass** with **Three-Tier Grant-Boundary Sampling**:

| Thread / Platform Tier | Mechanism | Raw Cost per Sample | Frequency (`depth = 1024`) | **Amortized Cost / Event** | Notes |
|---|---|---:|---|---:|---|
| **Tier 0: Pinned Worker** (`compio`, pinned pool) | `TLS_PINNED_ZONE: Cell<u16>` (`!= UNPINNED`) | **~0.3 ns** | Checked on grant (or cached in cursor) | **~0.0003 ns** | Explicit `topology.pin_current_thread(zone)`; zero CPU queries |
| **Tier 1: Linux `rseq` Userspace TLS** (Kernel 4.18+, glibc 2.35+) | Volatile `u32` load of `rseq.cpu_id_start` at `tp + __rseq_offset` | **~0.8 ns** | Once per grant (`1 / 1,024` events) | **~0.0008 ns** | Pure userspace memory read; works identically on `x86_64` & `aarch64`; zero ROB serialization |
| **Tier 2: Linux vDSO `sched_getcpu()`** (Universal Linux / musl) | `libc::sched_getcpu()` (`__vdso_getcpu` reading `TSC_AUX` / `TPIDRRO_EL0`) | **~12–16 ns** | Once per grant (`1 / 1,024` events) | **~0.012–0.015 ns** | Zero kernel entry; automatic fallback when `__rseq_size == 0` |
| *(Alt: `x86_64 RDTSCP`)* | `__rdtscp(&mut aux)` (`aux & 0xFFF` on Linux) | *~10–13 ns* | *Once per grant* | *~0.011 ns* | *Not needed over `rseq` + vDSO `sched_getcpu`: `rdtscp` is x86-only, serializes prior µops, and assumes Linux's `TSC_AUX` encoding anyway* |
| **Tier 3: Non-Linux Portable Fallback** | Sticky `TLS_ROUTE_SEED % Z` | **~0.3 ns** | Cached in TLS | **~0.0003 ns** | Zero `unsafe`, 100% portable |

At **0.0008 to 0.015 ns per event**, grant-boundary CPU sampling adds **< 0.05% overhead** to our 31.0 ns direct emitter while automatically re-homing any migrated Tokio or OS thread onto its new local NUMA/L3 zone within at most one block grant (`<= 1,024` events—or immediately if its prior partial block was recalled while idle)!

*(Optional Long-Block Migration Cap: For unusually deep blocks like `depth = 8192`, `ZonalConfig::recheck_interval` defaults to `1024`: when `(cursor.left & 1023) == 0`, the emitter performs one `0.8 ns` `rseq` CPU check and, only if `cpu_to_zone[cpu] != cursor.zone_id`, sets `cursor.left = 0` to seal the remote block early for age-recall and claim a local grant immediately.)*

### 3.3 Safe vs. Isolated-`unsafe` Boundary (`trace-topology` vs. `trace-topology-sys`)

Mirroring the audited architecture of [`crates/clock-rdtsc`](../../crates/clock-rdtsc/src/lib.rs#L18-L22) ([`design/clocks/rdtsc0.md` §2](../clocks/rdtsc0.md#L66-L103)):

- **`crates/topology` (`trace-topology`)** inherits `[lints] workspace = true` (**`#![forbid(unsafe_code)]`**). All `sysfs` topology parsing, `CpuSet` bitmask math, `ZonalPool<T>`, `ZonalCursor`, virtual-lane state machines, and hysteresis controllers live here in 100% safe Rust behind a safe `PlatformHooks` trait.
- **`crates/topology-sys` (`trace-topology-sys`)** sets `#![deny(unsafe_code)]` with a single **`#[allow(unsafe_code)] mod sys`** (~120 LOC) encapsulating exactly three audited Unix/Linux OS interfaces:
  1. `current_cpu() -> Option<u16>`: Linux `rseq` (`__rseq_size >= 20` check + read of `cpu_id_start` validated `< MAX_CPUS`), falling back to `libc::sched_getcpu()`.
  2. `set_thread_affinity(cpus: &CpuSet) -> io::Result<()>` / `get_thread_affinity() -> io::Result<CpuSet>`: thin bounds-checked wrappers over `libc::sched_setaffinity` / `libc::sched_getaffinity`.
  3. `EventFdNotify` (`libc::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)` + 8-byte `write(&1u64)` / `read(&mut val)`): non-blocking kernel wakeup descriptor for `trace-compio` (`io_uring`) idle wakeups.

---

## 4. Elastic Consumer Scaling (Up & Down) — Virtual Lanes vs. Block Work-Stealing

Within a hardware zone, traffic is rarely constant: a telemetry or event-sourcing service may idle at 10 K rows/s for hours and suddenly spike to 120 M rows/s across 16 cores. We compare three intra-zone multi-consumer architectures against our actual `Pool<T>` ([`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs)) and `ArrowProcessor` ([`crates/arrow/src/lib.rs`](../../crates/arrow/src/lib.rs)) implementations.

### 4.1 Rigorous Comparison of Elastic Scaling Architectures

| Dimension | **(a) Block-Granular Work-Stealing** (`1 Pool<T>`, `TryLock<Head<T>>` per block) | **(b) Over-Partitioned Virtual Lanes** (`V` `Pool<T>` lanes/zone, paired `LaneBundle<T, P>`, dynamic `active_lane_mask`) | **(c) Hybrid** (`V` lanes + intra-lane block stealing) |
|---|---|---|---|
| **Consumer Cache-Line Contention** | **High:** All `M` workers scan the same `FreeDirectory` words and bounce `TryLock<Head<T>>` + atomic `Head::completed` cache lines across cores on every sweep. | **Zero:** Each `LaneBundle(Reader<T>, P)` is owned exclusively by **one** worker at a time. `Head<T>` remains 100% non-atomic (`completed: u64`, `extracted: usize`). | **Medium–High:** Pays all synchronization complexity of (a) inside every lane. |
| **Per-Cursor FIFO Ordering** | **Broken across `Processor`s:** Even if Worker 2 waits for Worker 1 to retire `prior_id`, Worker 2 can finish `on_batch` + `flush()` on `id` *before* Worker 1 flushes `prior_id`! A single cursor's events scatter across `M` WAL files. | **Preserved per segment:** While mapped to Lane `l`, 100% of a cursor's grants drain in strict FIFO order into the **single** `Processor` `P_l` paired with Lane `l`. | **Broken** whenever stealing activates. |
| **Stateful `Processor<T>` & Lance WAL Compatibility** | **Severe fragmentation:** All `M` stealers duplicate every `CallsitePlan` and `SymbolDict`; `mru0`/`mru1` pointer-cache hit rates drop; violates 1-writer-per-WAL-UUID linearity unless serialized downstream. | **First-class:** `Processor` `P_l` (its `CallsitePlan`, `SymbolDict`, Arrow builders, and Lance `WalAppender` UUID + `producer_seq`) stays **1:1 with Virtual Lane `l`** across worker scale-up/down. | **Fragmented** on steal paths. |
| **Finite `Cut` Flush Barrier** | Requires pausing all `M` stealers globally to snapshot `owed` consistently across predecessor chains. | Each lane runs its own single-owner `Reader::cut()` independently and concurrently via `FlushTicket`! | Complex multi-stealer barrier per lane. |
| **Idle / Low-Load Density** | 1 worker sweeps 1 pool (`1` `Processor`). | `active_emitter_lanes = 1`: 1 worker sweeps `Lane 0` (`1` `Processor`); `Lanes 1..V` are `Dormant` (zero sweeps, zero partial 1-row idle flushes). | Same as (b), with unused stealing machinery. |
| **`#![forbid(unsafe_code)]` Impact on `trace-lease`** | Requires rewriting `Reader<T>` and `Head<T>` into concurrent multi-consumer state machines. | **Zero changes to `Reader<T>` single-consumer invariants!** Implemented entirely as a safe coordinator above `(Pool<T>, Reader<T>)`. | Requires rewriting `Reader<T>`. |

### 4.2 Recommendation: Option (b) — Paired Virtual Lanes (`LaneBundle<T, P>`)

Each `Zone` (`0..Z`) is configured with `V` Virtual Lanes (`V >= max_workers_per_zone`; default `V = max_workers_per_zone`, e.g., `V = 4`, or `V = 2 * max_workers_per_zone`, e.g., `V = 8` when fine-grained load rebalancing across uneven persistent streams is desired).

Crucially, a Virtual Lane is **permanently paired** with its stateful `Processor<T>`:

```rust
struct LaneBundle<T: SpillSized, P: Processor<T>> {
    lane_id: LaneId,
    reader: Reader<T>,
    processor: P,
    state: LaneState,
    quiet_sweeps: u32,
}
```

#### Virtual-Lane & Elastic Worker State Machine

```mermaid
stateDiagram-v2
    [*] --> Dormant: "Lanes 1..V-1 at startup\n(Lane 0 starts Active on W0)"

    Dormant --> Active: "Scale-Up Trigger\n(Set bit in active_lane_mask;\nwake or spawn Worker Wm)"

    Active --> Quiescing: "Scale-Down Hysteresis Elapsed\n(Clear bit in active_lane_mask;\nnew emitter grants route to 0..k-1)"

    Quiescing --> Draining: "Worker Wm runs sweep_active(force_recall=true)\n+ processor.on_flush()\n(Hands non-empty bundle to W0 if Wm parks early)"

    Draining --> Dormant: "got == 0 && free_blocks == allocated_blocks\n+ final processor.on_flush()\n(Zero rows or dict entries stranded!)"

    Quiescing --> Active: "Burst Re-Spike During Drain\n(Re-enable bit in active_lane_mask)"
```

### 4.3 Scale-Up Triggers (Sub-Millisecond Burst Response)

Primary worker `W0` (and any currently active worker `W_m`) evaluates lightweight local counters at the end of each `sweep_active` pass—**zero dedicated monitoring thread, zero hot-path emitter overhead**:

1. **Immediate Authoritative Waiter Boost (`0` sweep delay):** If `pool.credit_waiters() > 0` on any active lane (an `Authoritative` emitter hit `NoGrant` at `max_blocks`), immediately activate an additional `Dormant` lane (if `active_workers < max_workers`) and wake a standby worker.
2. **Block-Utilization / Pressure Watermark:** If an active lane observes `pool.pressure` or `(allocated_blocks - free_blocks) >= scale_up_leased_blocks` (default: `50%` of `max_blocks`) for `scale_up_streak` consecutive sweeps (default: `4` sweeps ≈ `40–100 µs`).
3. **Consumer Quantum Saturation Streak:** If `sweep_active(quantum, ...)` returns `got == quantum` for `scale_up_saturation_sweeps` consecutive passes (default: `16` sweeps), indicating downstream encoding (`ArrowProcessor` + compression/WAL) on current active workers is CPU-bound while emitters outpace single-core drain capacity.

When triggered, `ZoneCoordinator::try_scale_up()`:
1. Pops a `Dormant` (or `Quiescing`) `LaneBundle` `l`, transitions it to `Active`, and atomically sets bit `l` in `zone.active_lane_mask` (`Ordering::Release`).
2. Wakes a pre-warmed parked worker thread `W_m` on `zone.worker_cv` (or lazily spawns `W_m` via `std::thread::Builder`, pinning it to `zone.cpus` before its first sweep).
3. On their very next block grant (`cursor.left == 0`), emitting threads in `zone` select among set bits in `active_lane_mask` (`nth_set_bit(mask, tls_seed % mask.count_ones())`), spreading traffic evenly across `0..=l` within microseconds.

### 4.4 Scale-Down Hysteresis & Zero-Stranded-Row Guarantee

Naively parking an excess consumer thread risks two fatal bugs: (1) stranding partially-filled `rtrb` blocks leased by threads that still hold `cursor.left > 0` on Lane `l`, and (2) stranding `1..4,095` buffered rows inside `Processor_l` (`ArrowProcessor::pending_rows > 0`) where no query or WAL reader can see them!

Our three-step scale-down protocol eliminates both hazards:

1. **Cooldown Hysteresis (Anti-Thrash Guard):**
   - A secondary worker `W_m` (`m > 0`) becomes eligible for scale-down only after **both** (a) its lane's utilization stays below `scale_down_leased_blocks` (default: `<= 2` active blocks) continuously for `scale_down_cooldown` (default: `500 ms`), **and** (b) `W0`'s own utilization is `< 40%` (ensuring folding `l`'s remaining trickle back into `Lane 0` will not immediately re-trigger scale-up). Scale-downs proceed one lane at a time (`step = 1` per cooldown window).
2. **Quiesce Admission & Forced Recall (`Active -> Quiescing -> Draining`):**
   - `W_m` atomically clears bit `l` from `zone.active_lane_mask` (`Release`). No emitter will ever claim a *new* block grant from `Pool_l` while it is cleared.
   - `W_m` executes `reader.sweep_active(quantum, /*force_recall=*/ true, &mut processor)`. Passing `force_recall = true` ([`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L817-L847)) immediately recalls every quiet partial block in `Pool_l` (even if an idle application thread still holds a `Cursor` pointing to `Pool_l` with `left > 0`; if that thread later wakes up, `Pool_l::offer` sees the generation mismatch, sets `cursor.left = 0`, notices bit `l` is cleared in `active_lane_mask`, and seamlessly claims its fresh grant from `Lane 0`!).
3. **Mandatory `Processor::on_flush()` & Orphan-Lease Handoff (`Draining -> Dormant`):**
   - Case A (`free_blocks == allocated_blocks` reached within `drain_grace_iters`, the 99% case): `Pool_l` has **zero** leased blocks remaining. `W_m` calls **`processor.on_flush()`** (publishing any partial `RecordBatch` / WAL write), transitions `LaneBundle(l)` to `Dormant` in the zone vault, and parks on `zone.worker_cv` (`KeepWarm { idle_ttl: Duration::from_secs(30) }`, exiting the OS thread only if still unused after `idle_ttl`).
   - Case B (a long-running `StickyStream` cursor or mid-burst emitter is still actively holding 1 block in `Pool_l`): `W_m` does **not** hang or drop data—it flushes `processor.on_flush()`, places `LaneBundle(l)` in `zone.draining_bundles` (waking `W0`), and parks! Primary worker `W0` adopts `draining_bundles` and sweeps them with `force_recall = true` alongside `Lane 0` at sweep boundaries. The moment that last block retires (`free_blocks == allocated_blocks`), `W0` calls `l.processor.on_flush()` one final time and moves `LaneBundle(l)` into `Dormant`.
   - **Optional Post-Burst RSS Reclamation (`EpochRotate`):** Because `boxcar::Vec` retains grown block capacity up to `max_blocks`, total zone memory is already bounded (`V * per_lane_max_blocks == zone_max_blocks`). If an operator configures `DormantPolicy::ShrinkToInitialAfter(Duration)`, a `Dormant` lane with `free_blocks == allocated_blocks` can atomically swap in a fresh `(Pool<T>, Reader<T>)` at `initial_blocks` (with a new `RUN` ID). Any ancient `Cursor` later touching the old pool handle receives `Refusal::WrongRun` and resets cleanly to `Lane 0` (matching [`crates/capture/src/lib.rs`](../../crates/capture/src/lib.rs#L264)).

---

## 5. First-Class `compio` / Thread-per-Core Proactor Architecture (`trace-compio`)

### 5.1 Leveraging `trace-lease`'s Zero-`Send` Core

Inspection of [`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L54-L72) reveals an important property already built into the workspace: **`SpillSized`, `Processor<T>`, `Pool<T>`, `Reader<T>`, and `Cut<'_, T>` impose ZERO `T: Send` or `P: Send` bounds!** Only `DriverHandle::spawn` in [`crates/driver/src/lib.rs`](../../crates/driver/src/lib.rs#L173-L184) required `Send + 'static` because it spawned a separate OS thread.

This allows `trace-driver` to expose a safe, synchronous, zero-`Send` **`CooperativeDriver<T, P>`** state machine (`poll_quantum(&mut self) -> PollOutcome`) that `trace-compio` wraps inside each core's local `compio::runtime::Runtime` proactor loop!

### 5.2 `compio` Thread-per-Core Dataflow

```mermaid
flowchart TD
    subgraph CoreC["Pinned Core c (Single OS Thread running compio::runtime::Runtime)"]
        Task1["compio Async Tasks (!Send)\ntracing::info! / direct_emit"]
        LB["LocalBypass<T> (!Sync RefCell Ring)\n0 Atomics, 0 LOCK prefixes (~2-3 ns)"]
        MP["Core c Cross-Core Mailbox Pool<T>\n(2..32 leased rtrb blocks)"]
        LW["Same-Core LocalWaker\n(Userspace task queue wake: ~15 ns)"]
        EFD["AsyncEventFd (eventfd)\nio_uring IORING_OP_READ poll\n(0% CPU when idle)"]

        subgraph DrainFiber["Core-Local Drain Fiber (compio::runtime::spawn, !Send)"]
            CD["CooperativeDriver::poll_quantum()\n1. Drain LocalBypass slices\n2. Drain Mailbox Reader::sweep_active\n3. Yield to io_uring after PollBudget"]
            AP["!Send Processor<T>\n(e.g. ArrowProcessor + CompioWalSink)"]
            BP["Core-Local AlignedIoBuf Pool\n(2..4 reusable 4 KiB-aligned IoBufMut slabs)"]
        end

        URING["compio io_uring Proactor\ncompio::fs::File::write_all_at(buf, off).await\nReturns BufResult<(), AlignedIoBuf>"]
    end

    Stray["Unpinned / Helper Thread\n(spawn_blocking, signal/DNS thread)"]

    Task1 -- "99.9% fast path" --> LB
    Task1 -. "if re-entrant during on_batch\n(try_borrow_mut Err)" .-> MP
    Stray -- "cross-core ingress" --> MP
    Task1 -. "if parked" .-> LW
    Stray -. "if reader_parked == true\n(8B write to eventfd)" .-> EFD

    LB --> CD
    MP --> CD
    LW --> DrainFiber
    EFD --> DrainFiber
    CD --> AP
    AP -- "fills IoBuf" --> BP
    BP -- "transfers IoBuf ownership (SQE)" --> URING
    URING -- "recycles IoBuf on CQE" --> BP
```

### 5.3 Zero-Atomic Same-Core Fast Path (`LocalBypass<T>`) + Cross-Core `Pool<T>` Mailbox

On a `compio` worker thread, same-core tasks and the same-core drain fiber execute **cooperatively on one OS thread**—an emission call (`TracingLayer::on_event` or `direct_emit`) is synchronous and never crosses an `.await` suspension point. Therefore, same-core emitters do not even need `WriterLine`'s atomic `lock cmpxchg` (`TryLock`):

1. **`LocalBypass<T>` (`!Sync`, `#![forbid(unsafe_code)]`):**
   - Stored in thread-local storage on each registered `compio` core (`CompioCoreContext`).
   - Holds a pre-allocated circular pair `(Vec<T>, Vec<u8>)` (with non-atomic `head`/`tail` indices inside a `RefCell<LocalSlab<T>>`, capacity e.g. `4,096` slots + `64 KiB` spill).
   - **Cost:** Pushing an `EventSlot` + spill slice performs two plain L1 stores and increments a plain `usize` (**~2–3 ns**, zero `LOCK`-prefixed instructions, zero memory fences!).
   - **Re-entrancy & Overflow Safety (100% safe Rust):** What if `Processor::on_batch` itself logs a diagnostic event while `LocalSlab<T>` is borrowed as `&[T]` by the drain sweep? `local_slab.try_borrow_mut()` returns `Err(BorrowMutError)` (or `Full`), and the emitter seamlessly falls back to pushing into Core `c`'s standard **`Pool<T>` mailbox**! Zero panics, zero `unsafe`, zero dropped events.
2. **Cross-Core `Pool<T>` Mailbox & Optional Stray-Thread Ingress:**
   - Each `compio` core also owns one small `Pool<T>` (`initial_blocks = 2, max_blocks = 32`) so another core (e.g., sending a targeted event or closing a span configured for origin-core affinity) or a re-entrant local call can safely enqueue without locks.
   - Unpinned helper threads (`std::thread::spawn` / `spawn_blocking` threads that are not themselves `compio` cores) either hash across the `C` core mailboxes (`cpu_to_zone[current_cpu()]`) so an active `compio` core on the same physical CPU drains them locally, or route to an optional dedicated background `IngressZone` if the operator prefers zero external traffic touching `compio` rings.

### 5.4 Cooperative Tick Budgeting (`PollBudget`)

To prevent heavy trace bursts from starving `compio` network/disk CQEs on the shared core, the core-local drain task enforces a dual budget per proactor turn:

```rust
#[derive(Clone, Copy, Debug)]
pub struct PollBudget {
    /// Max events drained from LocalBypass + Mailbox before yielding to compio reactor.
    pub max_events_per_tick: usize, // default: 1,024 (~12–25 µs of Arrow encoding)
    /// Max consecutive hot ticks before forcing an io_uring poll cycle.
    pub max_coop_yields: u32,       // default: 4
    /// Periodic idle timer when buffered rows exist in Processor (drives Processor::on_idle).
    pub idle_flush_interval: Duration, // default: 50 ms
}
```

When `poll_quantum` hits `max_events_per_tick` with more rows still queued, it yields back to the `compio` executor (`compio::runtime::time` / `YieldNow` future), allowing `io_uring_enter` to process all ready socket and NVMe completions before resuming the next `1,024`-row slice. This bounds worst-case tracing-induced reactor jitter to **~15–30 µs**.

### 5.5 Zero-Thread Idle Wakeup: Dual `LocalWaker` + `eventfd` (`io_uring`)

To achieve **0% idle CPU** on quiet `compio` cores without `Condvar` blocking, we extend `trace_lease::Pool<T>` with a cold-path `WakeHook` trait while keeping **`reader_parked: AtomicBool`** inline on `Pool<T>`:

1. **Hot Path Unchanged (~0.5 ns):** While the `compio` drain fiber is awake, `reader_parked == false`. Neither local tasks nor cross-core threads touch `LocalWaker` or `eventfd`.
2. **Race-Free `io_uring` Park Protocol:** When both `LocalBypass` and `Reader<T>` sweep empty:
   - The drain fiber registers its current `core::task::Context::waker()` into the thread-local `LocalWakerSlot`.
   - Sets `pool.set_reader_parked(true)` (`Ordering::SeqCst`).
   - Rechecks `local_bypass.has_pending() || reader.has_pending_data() || control.has_pending()`. If data arrived in the race window, stores `reader_parked = false` and continues draining immediately.
   - Otherwise awaits `select(eventfd.read_u64(), idle_timer_if_dirty)`. In `compio`, `AsyncFd<EventFd>` submits a single non-blocking `IORING_OP_READ` SQE on the 8-byte `eventfd` into the core's `io_uring` instance—putting the core completely to sleep inside `io_uring_enter` alongside all network/file SQEs!
3. **Dual Wakeup Dispatch:**
   - **Same-Core Emitter (`LocalBypass`):** Sees `local_parked == true`, flips it `false`, and calls `LocalWakerSlot::wake()` in userspace (**~15 ns, 0 syscalls**).
   - **Cross-Core Emitter (`Pool<T>`):** `Pool::wake_reader_slow` CASes `reader_parked: true -> false` and invokes `EventFdWakeHook::wake()`, performing one 8-byte `write(efd, &1u64)` that posts a CQE directly to Core `c`'s `io_uring` ring (**~3–6 µs cross-core wakeup**).

### 5.6 `!Send` Processors & Completion-Owned `IoBuf` Sink Pipeline

Because `CompioCoreWorker` spawns its drain task via `compio::runtime::spawn` (which requires `Future + 'static`, **no `Send`!**), the core's `Processor<T>` can hold `!Send` handles directly:

- **`AlignedIoBuf` Recycling Pool:** Each core pre-allocates `k` (`2..=4`) reusable 4 KiB-aligned buffers implementing `compio::buf::IoBuf` and `IoBufMut` (compatible with `O_DIRECT` NVMe writes and `io_uring` registered fixed buffers).
- **Zero-Copy Handoff:** When `ArrowProcessor` finishes a `RecordBatch` in `on_batch` / `on_flush`, the local sink callback serializes the Arrow IPC / Lance WAL frame straight into a free `AlignedIoBuf` from `Rc<RefCell<Vec<AlignedIoBuf>>>` and pushes it to a local `!Send` async writer fiber on the *same* core.
- **Completion-Driven Backpressure:** The writer fiber executes `let BufResult(res, mut buf) = wal_file.write_all_at(buf, offset).await;`, clears `buf`, and returns it to the local `Rc<RefCell<...>>` pool. If all `k` buffers are in-flight on slow storage, the drain fiber pauses `poll_quantum` and awaits buffer return—naturally propagating bounded backpressure into Core `c`'s `LocalBypass` and `Pool<T>` without blocking the `compio` reactor from serving other RPCs!

---

## 6. Ordering, `Cut` Flush Barriers, and Shutdown Across Zones & Migrations

### 6.1 Ordering Semantics Across Zone & Lane Migrations

When a thread or stream stays within one `(ZoneId, LaneId)`, `Pool<T>`'s `MetaLine::previous` chain guarantees strict FIFO extraction. What happens when:
- A floating thread migrates from Socket 0 (`Zone A`) to Socket 1 (`Zone B`) and re-homes at its next block grant (`cursor.left == 0`), or
- Elastic scaling widens `active_lane_mask` from `1 -> 2` and a thread's next block grant shifts from `Lane 0` to `Lane 1`?

#### Why Cross-Zone Reader Blocking Is an Explicit Anti-Pattern
One might consider making `Zone B`'s `Reader` wait until `Zone A`'s `Reader` finishes draining the thread's final `Zone A` block before draining its new `Zone B` block. **We deliberately reject cross-zone reader blocking:**
1. It forces `Zone B`'s consumer to spin-poll `Zone A`'s cache lines across inter-socket UPI/xGMI interconnects, re-introducing the exact NUMA coherence penalty Zonal Affinity exists to eliminate.
2. Any I/O stall or slow sink flush in `Zone A` would head-of-line block `Zone B`'s consumer, destroying NUMA fault isolation.
3. Because each lane writes to its own independent `ArrowProcessor` and WAL shard (`(source_id, shard_id, producer_seq)` per [`lance-review0.gpt63a.md`](../sinks/lance-review0.gpt63a.md#L57)), `Zone A` and `Zone B` already produce parallel shard streams with no global total sequence across shards.

#### Two Explicit `CursorAffinity` Contracts
Instead, `trace-topology` provides two clean, explicit contracts selectable per emitter / cursor:

1. **`CursorAffinity::ZonalSegmented` (Default for `TracingLayer` & Multi-Core Telemetry):**
   - **Guarantee:** Strict FIFO order within every contiguous `(ZoneId, LaneId)` grant segment (`1,024+` events per segment), plus **exact global per-thread causal reconstructibility** across segments via `EventSlot::stamp`!
   - **Mechanism:** When `ZonalPool::offer` switches a `ZonalCursor` from `Pool_old` (`run_1`) to `Pool_new` (`run_2`) at `cursor.left == 0`, it resets the inner `trace_lease::Cursor` to `Cursor::default()` (preventing `Refusal::WrongRun` at [`crates/lease/src/lib.rs`](../../crates/lease/src/lib.rs#L526-L528) and starting a new `ROOT` segment in `Pool_new`) and increments `zonal_cursor.migrations += 1`.
   - **Global Causal Order via `EventSlot::stamp`:** Every `EventSlot` carries `stamp = (emitting_thread_idx: u16 << 48) | thread_ordinal: u48` ([`crates/event/src/lib.rs`](../../crates/event/src/lib.rs#L188-L196)). Because `ORDINAL` lives in the emitting thread's TLS, `thread_ordinal` increments gap-free (`1023, 1024` in Zone A -> `1025, 1026` in Zone B) across every zone and lane migration!
   - *(Note aligning with [`lance-review0.gpt63a.md`](../sinks/lance-review0.gpt63a.md#L122): Downstream readers reconstructing per-thread emission order should derive the emitting thread from `stamp >> 48` directly—not `related >> 48`, which identifies the parent span's opening thread.)*
2. **`CursorAffinity::StickyStream` (Opt-in for Single-Entity Authoritative Event Streams):**
   - **Guarantee:** Every event emitted through a `StickyStreamCursor` lands in the **exact same `(ZoneId, LaneId)`** (and therefore the exact same monotonic `(shard_id, producer_seq)` WAL shard) for the lifetime of the cursor.
   - **Mechanism:** On its first grant, `StickyStreamCursor` samples `current_cpu()` to bind locally to `(zone, lane)`, then holds that `LaneId` across transient Tokio task steals (even if `LaneId` enters `Quiescing`, `W0` drains it seamlessly per §4.4 until the cursor drops or explicitly checkpoints via `cursor.rehome_on_next_grant()`).

---

### 6.2 Closing `lance-review0.gpt63a.md` Bug §1: Predecessor-Closed `Cut`

[`design/sinks/lance-review0.gpt63a.md` §1](../sinks/lance-review0.gpt63a.md#L69-L81) reproduced a deterministic livelock in [`Reader::cut` and `Cut::drain_all`](../../crates/lease/src/lib.rs#L858-L975):
1. `Reader::cut()` scans `id = 0`: block 0 is free -> `owed[0] = 0`.
2. Before `cut()` reaches `id = 1`, a producer claims block 0, pushes row `11` (exhausting block 0 or spilling), then claims block 1 (`previous = (gen_0 << 16) | 0`) and pushes row `12`.
3. `cut()` scans `id = 1`: `owed[1] = 1`.
4. `Cut::drain_all` skips `id = 0` because `owed[0] == 0` ([`line 912`](../../crates/lease/src/lib.rs#L912)), then refuses to drain `id = 1` because predecessor `0` has `through < gen_0` and `!heads[0].rx.is_empty()` ([`line 936`](../../crates/lease/src/lib.rs#L936))—**spinning forever!**

#### Invariant Proof & Zero-Pause Lock-Free Fix: Generation-Checked Transitive Predecessor Promotion

Why don't we need to pause all active emitters globally to take a deadlock-free `Cut`? Consider the state whenever block `id` (with `owed[id] > 0`) observes `prev = (req_gen << 16) | prior_id` with `through < req_gen`:

1. **Exclusive Retirement Ownership:** Only this single `Reader<T>` can retire `prior_id`, advance `heads[prior_id].completed = end.generation`, and release `prior_id` back to `FreeDirectory` ([`lines 829–845`](../../crates/lease/src/lib.rs#L829-L845)).
2. **Exact Generation Pinning:** Because `through < req_gen` (`heads[prior_id].completed < req_gen` and `heads[prior_id].extracted < depth`), `prior_id` **has not yet been retired for `req_gen`**—meaning `prior_id` cannot possibly have advanced to `req_gen + 1`! Every item currently inside `heads[prior_id].rx` belongs strictly to generation `req_gen`.
3. **Permanent Producer Departure:** Because the cursor that owned `(prior_id, req_gen)` already entered `offer_grant` for `id` and published `blocks[id].meta.previous = (req_gen << 16) | prior_id` (`Ordering::Release` at [`line 584`](../../crates/lease/src/lib.rs#L584)), that cursor has **permanently departed `(prior_id, req_gen)`**—zero future pushes can ever enter `(prior_id, req_gen)`, and every push to `(prior_id, req_gen)` already happened-before `blocks[id].meta.previous` was stored!

Therefore, **100% of the unread slots currently sitting in `heads[prior_id].rx` are committed causal predecessors of `id`'s snapshotted rows**!

**The Fix in `Cut::drain_all` (and `Reader::cut`):**
- Whenever `id` (`owed[id] > 0`) checks `prior_id` and finds `through < req_gen`:
  1. **Promote Missing Predecessor Rows:** Compute `avail = self.reader.heads[prior_id].rx.slots()`. If `self.reader.heads[prior_id].owed < avail`, promote `delta = avail - self.reader.heads[prior_id].owed`, set `self.reader.heads[prior_id].owed = avail`, add `delta` to `self.remaining`, and mark `progressed = true`! (If `prior_id` itself depends on an unretired `grandprior_id`, `prior_id` now has `owed > 0` and transitively promotes `grandprior_id` on its turn!)
  2. **Retire Drained Predecessors Cleanly (Full or Partial):** Once `heads[prior_id].owed == 0 && heads[prior_id].rx.is_empty()`, retire `(prior_id, req_gen)` by locking `blocks[prior_id].writer.loan.try_lock()` (which is uncontended because the owning cursor already moved to `id`), verifying `rx.is_empty()` and `completed < MAX_GENERATION`, setting `completed = end.generation`, resetting `extracted = 0`, `cached_prev = FREE`, storing `meta.previous = FREE`, releasing `prior_id` to `FreeDirectory`, and notifying credit waiters!

This closes the predecessor DAG transitively in `O(active_blocks)` with **zero writer stalls, zero extra hot-path atomics, and guaranteed finite termination** under arbitrary concurrent 64-thread traffic, partial spills, block growth, and reversed block IDs (`id < prior_id`).

---

### 6.3 Closing `lance-review0.gpt63a.md` Bug §2: Zero-RMW `writer.loan` Admission Fence & Two-Phase Parallel Shutdown

[`design/sinks/lance-review0.gpt63a.md` §2](../sinks/lance-review0.gpt63a.md#L83-L88) reproduced a second critical bug:
- An emitter in `offer_grant` passed `if self.closed.load(Acquire)` ([`line 565`](../../crates/lease/src/lib.rs#L565)) and paused before `claim_or_grow` ([`line 569`](../../crates/lease/src/lib.rs#L569)).
- Meanwhile, `Reader::try_seal()` set `closed = true`, scanned `leased = alloc & !free` (finding all blocks free), returned `true`, drained `0` rows, and dropped `Reader<T>`.
- The paused emitter resumed, claimed block 0, pushed its row, and returned **`Ok(Admission::Granted(0))` into a dead, readerless `Pool`!**
- Compounding this, `ShardedDriver::shutdown_all` ([`crates/driver/src/lib.rs`](../../crates/driver/src/lib.rs#L321-L328)) shut down shards sequentially (`0`, then `1`, ...), leaving shards `1..K` open and stranding credit waiters while shard `0` blocked on `join()`.

#### Zero-Hot-Path-RMW Fix: Fencing Inside Existing `WriterLine::loan` + `grow_lock`

Adding a shared `Pool`-wide `RwLock` or atomic `in_flight_offers.fetch_add(1)` on every `Pool::offer` would create a global RFO bottleneck across all cores sharing a lane (violating [`PERF.md` Lesson 1](../../experiments/PERF.md#L56-L59)). Instead, we exploit the **128-byte cache-isolated `block.writer.loan` (`TryLock<WriteEnd<T>>`) that every `offer` and `offer_grant` already acquires!**

1. **Emitter Side (`Pool::offer` & `Pool::offer_grant`):**
   - Keep the fast `if self.closed.load(Ordering::Relaxed)` early-exit at the top of `offer()`.
   - **Inside `Pool::offer` (`cursor.left > 0`) immediately after `let Some(mut end) = block.writer.loan.try_lock()`:** check `if self.closed.load(Ordering::Acquire) { return Err((Refusal::Closed, row)); }` (1 read of a `Shared` L1 line = **~0.3 ns, ZERO new atomic RMWs!**).
   - **Inside `Pool::offer_grant` (`cursor.left == 0`) immediately after `let Some(mut end) = block.writer.loan.try_lock()`:** check `if self.closed.load(Ordering::Acquire)`. If `true`, `drop(end); self.free.release(id); return Err((Refusal::Closed, row));` before touching `end.generation` or `end.tx`!
   - **Inside `Pool::try_grow_one` while holding `self.grow_lock`:** check `if self.closed.load(Ordering::Acquire) { return None; }` before pushing a new block.
2. **Supervisor / Reader Side (`Pool::close()` + `Reader::try_seal()`):**
   - `Pool::close(&self)` (callable directly by `TopologyHandle` *before* messaging workers!): sets `self.closed.store(true, Ordering::Release)` and calls `self.notify_credit_waiters()`.
   - `Reader::try_seal(&mut self) -> bool`:
     1. Calls `self.pool.close()`.
     2. Acquires and immediately drops `self.pool.grow_lock` (fencing any concurrent `try_grow_one` so `allocated_count` is permanently frozen), then calls `self.adopt_grown_heads()`.
     3. Iterates over **ALL allocated blocks `id in 0..self.heads.len()`** (not just `leased = alloc & !free`!) and probes `self.pool.blocks[id].writer.loan.try_lock()`. If *any* block returns `None`, `all_fenced = false`.

#### Happens-Before Correctness Proof
For every allocated block `id` and every concurrent `offer` / `offer_grant` attempt `A`:
- `TryLock` enforces total mutual exclusion with `Release` on `Drop(LockGuard)` and `Acquire` on `try_lock() -> Some`.
- **Case 1 (`A` locks `writer.loan[id]` before `try_seal` probes `id`):** Either `A` is still inside `writer.loan[id]` when `try_seal` probes `id` (`try_seal` gets `None -> false` and retries), or `A` unlocked `writer.loan[id]` before `try_seal` locked `id` (`A`'s `rtrb::Producer::push` happens-before `try_seal() == true`, so the post-seal final `sweep_active` is guaranteed to drain `A`'s row).
- **Case 2 (`try_seal` locks & unlocks `writer.loan[id]` before `A` locks `writer.loan[id]`):** Even if `A` paused right after `free.try_claim(id)` and before `writer.loan[id].try_lock()`, `try_seal` stored `closed = true` *before* unlocking `writer.loan[id]`. When `A` resumes and acquires `writer.loan[id]`, `try_seal`'s `closed = true` store happens-before `A`'s `self.closed.load(Acquire)` inside `writer.loan[id]`. `A` **mathematically must** observe `closed == true`, release `id` back to `FreeDirectory`, and return `Err((Refusal::Closed, row))` without ever writing a row!

#### Two-Phase Parallel Zonal Flush & Shutdown Sequence

```mermaid
sequenceDiagram
    participant App as "Caller (TopologyHandle)"
    participant Z as "All Zones & Virtual Lanes (Pools)"
    participant W as "Active Consumer Workers (All Zones)"
    participant D as "Dormant LaneBundles (Zone Vaults)"

    Note over App,D: "Parallel Zonal Flush: TopologyHandle::flush_all()"
    App->>W: "Phase 1: Broadcast ControlMsg::Flush(ticket_z_l) + wake all active workers"
    App->>D: "Flush any Vaulted Dormant processors (no-op if already flushed on Dormant entry)"
    par "Concurrent Across All Zones & Active Lanes"
        W->>W: "Predecessor-Closed Reader::cut() + Cut::drain_all() + Processor::on_flush()"
    end
    W-->>App: "Phase 2: Await all FlushTickets -> ZonalFlushReceipt (per-lane outcomes)"

    Note over App,D: "Two-Phase Parallel Shutdown: TopologyHandle::shutdown_all()"
    App->>Z: "Phase 1a: Call pool.close() on EVERY Zone & Lane upfront + wake credit_cv waiters"
    App->>W: "Phase 1b: Broadcast ControlMsg::Shutdown + wake_reader / eventfd across all zones"
    par "Phase 2: Parallel Fence, Drain, Flush & Join"
        W->>Z: "Loop reader.try_seal() (fences grow_lock + ALL 0..allocated writer.loan locks)"
        W->>W: "Final sweep_active(force_recall=true) until free_blocks == allocated_blocks"
        W->>W: "processor.on_flush() (Active + Adopted Draining lanes)"
    end
    W-->>App: "Join all worker threads / compio tasks & return Vec<(LaneId, P)>"
```

---

## 7. Concrete Crate Layout, Rust API Signatures, & Staged Verification

### 7.1 Workspace Crate Layout & `unsafe` Policy Matrix

| Crate | Path | Lint Policy | Dependencies | Responsibility |
|---|---|---|---|---|
| `trace-lease` | `crates/lease` | **`unsafe_code = "forbid"`** | `boxcar`, `rtrb`, `try-lock` | Core `(Pool<T>, Reader<T>)`, pluggable `WakeHook`, predecessor-closed `Cut`, `writer.loan`-fenced `close()` / `try_seal()` |
| `trace-driver` | `crates/driver` | **`unsafe_code = "forbid"`** | `trace-lease` | `WaitStrategy`, `!Send`-capable `CooperativeDriver<T, P>`, fallible `FlushTicket`, two-phase parallel `ShardedDriver::shutdown_all` |
| `trace-topology-sys` | `crates/topology-sys` | `#![deny(unsafe_code)]` + **`#[allow(unsafe_code)] mod sys` (~120 LOC)** | `libc` (Unix only) | Linux `rseq` / vDSO `sched_getcpu`, `sched_getaffinity` / `sched_setaffinity`, non-blocking `EventFd` |
| `trace-topology` | `crates/topology` | **`unsafe_code = "forbid"`** | `trace-lease`, `trace-driver`, optional `trace-topology-sys` | Linux `sysfs` NUMA/L3 discovery, `ZonalPool<T>`, `ZonalCursor`, elastic `LaneBundle<T, P>` coordinator, `TopologyHandle<P>` |
| `trace-compio` | `crates/compio` *(isolated lockfile or opt-in feature like `crates/lance`)* | **`unsafe_code = "forbid"`** | `trace-lease`, `trace-driver`, `trace-topology`, `compio` | Thread-per-core `CompioCoreWorker`, 0-atomic `!Sync` `LocalBypass<T>`, `AsyncEventFd` + `LocalWaker`, `!Send` `AlignedIoBuf` sink pipeline |
| `trace-capture` | `crates/capture` | **`unsafe_code = "forbid"`** | `trace-event`, `trace-lease`, optional `trace-topology` | Adds `TracingLayer::zonal(Arc<ZonalPool<...>>)` alongside existing `.single()` and `.sharded()` |

---

### 7.2 Concrete Rust Trait & Struct Signatures

#### A. Surgical Extensions to `trace-lease` (`#![forbid(unsafe_code)]`)

```rust
// crates/lease/src/lib.rs

/// Cold-path wakeup hook invoked when `reader_parked` transitions `true -> false`.
/// Allows `io_uring` `eventfd` or custom async wakers without changing the 0.5 ns
/// `reader_parked.load(Acquire)` emitter fast path.
pub trait WakeHook: Send + Sync + 'static {
    fn wake(&self);
}

/// Create a paired `(Arc<Pool<T>>, Reader<T>)` with a custom cold-path [`WakeHook`]
/// (used by `trace-compio` for `eventfd` notification).
pub fn pool_with_wake<T: SpillSized>(
    config: Config,
    wake_hook: Arc<dyn WakeHook>,
) -> (Arc<Pool<T>>, Reader<T>);

impl<T: SpillSized> Pool<T> {
    /// Immediately close admission from a supervisor prior to joining drivers,
    /// waking all blocked `emit_blocking` credit waiters.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.notify_credit_waiters();
    }

    /// Number of threads currently waiting for credit in `emit_blocking`
    /// (used as an immediate scale-up signal by `trace-topology`).
    #[inline]
    pub fn credit_waiters(&self) -> usize {
        self.credit_waiters.load(Ordering::Acquire)
    }

    /// Race-safe park toggle for external async proactor loops (`trace-compio`).
    #[inline]
    pub fn set_reader_parked(&self, parked: bool) {
        let ord = if parked { Ordering::SeqCst } else { Ordering::Release };
        self.reader_parked.store(parked, ord);
    }
}
```

#### B. Core Public Surface of `trace-topology` (`#![forbid(unsafe_code)]`)

```rust
// crates/topology/src/lib.rs

pub const MAX_CPUS: usize = 1024;
pub const MAX_ZONES: usize = 128;
pub const MAX_LANES_PER_ZONE: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ZoneId(pub u16);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LaneId {
    pub zone: ZoneId,
    pub lane: u16,
}

/// Fixed-size 1024-CPU bitmask (`16 * u64 = 128 B`), `Copy`, zero heap allocations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuSet([u64; MAX_CPUS / 64]);

#[derive(Clone, Debug)]
pub struct ZoneSpec {
    pub id: ZoneId,
    pub cpus: CpuSet,
    pub numa_node: Option<u16>,
    pub l3_domain: Option<u16>,
}

/// Safe abstraction over `trace-topology-sys` (`StdPlatformHooks` provides a 100%
/// safe fallback on non-Linux or `no-sys` builds).
pub trait PlatformHooks: Send + Sync + 'static {
    fn current_cpu(&self) -> Option<u16>;
    fn allowed_cpus(&self) -> Option<CpuSet>;
    fn pin_current_thread(&self, cpus: &CpuSet) -> std::io::Result<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ZoneGranularity {
    /// 1 global zone (`Z = 1`).
    Global,
    /// 1 zone per Linux NUMA node intersected with process affinity.
    NumaNode,
    /// 1 zone per shared L3 cache (CCX/CCD) intersected with process affinity.
    L3Cache,
    /// 1 zone per physical core or logical CPU (`compio` thread-per-core).
    PerCore { include_smt_siblings: bool },
}

#[derive(Clone, Copy, Debug)]
pub struct ElasticPolicy {
    pub min_workers_per_zone: u16,
    pub max_workers_per_zone: u16,
    pub virtual_lanes_per_zone: u16,
    pub scale_up_leased_blocks: usize,
    pub scale_up_saturation_sweeps: u32,
    pub scale_down_leased_blocks: usize,
    pub scale_down_cooldown: Duration,
    pub standby_thread_ttl: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum CursorAffinity {
    /// Re-home at block-grant boundaries (`cursor.left == 0`) when thread migrates.
    #[default]
    ZonalSegmented,
    /// Bind on first grant to a fixed `LaneId` for single-shard stream ordering.
    StickyStream,
}

/// Topology-aware stream cursor wrapping `trace_lease::Cursor`.
#[derive(Default)]
pub struct ZonalCursor {
    inner: trace_lease::Cursor,
    bound_lane: Option<LaneId>,
    affinity: CursorAffinity,
    recheck_countdown: u16,
    migrations: u64,
}

impl ZonalCursor {
    pub fn sticky() -> Self {
        Self {
            affinity: CursorAffinity::StickyStream,
            ..Self::default()
        }
    }

    pub fn migrations(&self) -> u64 {
        self.migrations
    }
}

/// Multi-zone, elastic-lane producer pool (`Send + Sync`, `#![forbid(unsafe_code)]`).
pub struct ZonalPool<T> {
    cpu_to_zone: Box<[ZoneId; MAX_CPUS]>,
    zones: Box<[ZonePool<T>]>,
    hooks: Arc<dyn PlatformHooks>,
    recheck_mask: usize,
}

impl<T: SpillSized> ZonalPool<T> {
    /// Pin the calling OS thread in TLS to `zone` (0.3 ns fast path; skips CPU sampling).
    pub fn pin_current_thread_tls(&self, zone: ZoneId);

    #[inline]
    pub fn offer(
        &self,
        cursor: &mut ZonalCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<(LaneId, trace_lease::Admission), (trace_lease::Refusal, T)>;

    #[inline]
    pub fn try_emit(
        &self,
        cursor: &mut ZonalCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<(LaneId, trace_lease::Admission), trace_lease::Refusal>;

    pub fn emit_blocking(
        &self,
        cursor: &mut ZonalCursor,
        row: T,
        spill_bytes: &[u8],
    ) -> Result<(LaneId, trace_lease::Admission), trace_lease::Refusal>;
}

#[derive(Debug, Clone)]
pub struct ZonalFlushReceipt {
    pub per_lane_drained: Vec<(LaneId, Result<usize, DriverFault>)>,
    pub total_drained: usize,
}

/// Supervisor handle managing elastic or dedicated zone consumer drivers.
pub struct TopologyHandle<T: SpillSized, P: Processor<T>> { /* ... */ }

impl<T: SpillSized + Send + 'static, P: Processor<T> + Send + 'static> TopologyHandle<T, P> {
    pub fn pool(&self) -> &Arc<ZonalPool<T>>;
    pub fn active_workers(&self, zone: ZoneId) -> usize;

    /// Concurrent predecessor-closed `Cut` across all active & draining lanes.
    pub fn flush_all(&self) -> ZonalFlushReceipt;

    /// Two-phase parallel close, fence (`try_seal`), drain, flush, and join.
    pub fn shutdown_all(self) -> Vec<(LaneId, P)>;
}
```

#### C. Core Public Surface of `trace-compio` (`#![forbid(unsafe_code)]`)

```rust
// crates/compio/src/lib.rs

/// Core-local emission & drain endpoint for one pinned `compio` proactor thread.
/// Supports `!Send` processors (`compio::fs::File`, sockets, `IoBuf` slabs).
pub struct CompioCoreHandle<T: SpillSized> {
    core_zone: ZoneId,
    mailbox: Arc<trace_lease::Pool<T>>,
    /* thread-local LocalBypass<T> + LocalWaker registration */
}

impl<T: SpillSized + Copy + 'static> CompioCoreHandle<T> {
    /// Emit on the local `compio` core: takes the 0-atomic `LocalBypass<T>` fast path
    /// (~2–3 ns), falling back seamlessly to `mailbox` on re-entrancy or slab full.
    #[inline]
    pub fn try_emit_local(&self, row: T, spill_bytes: &[u8]) -> Result<(), trace_lease::Refusal>;
}

/// Spawn a `!Send` cooperative drain fiber onto the current thread's active
/// `compio::runtime::Runtime`, parked on `AsyncEventFd` + `LocalWaker` when idle.
pub fn spawn_local_consumer<T, P>(
    core_id: u16,
    reader: trace_lease::Reader<T>,
    processor: P,               // NOTE: `P` is NOT required to be `Send`!
    budget: PollBudget,
) -> std::io::Result<(CompioCoreHandle<T>, CompioConsumerCtl<P>)>
where
    T: SpillSized + Copy + 'static,
    P: trace_lease::Processor<T> + 'static;

/// Local `!Send` flush / shutdown controller awaitable inside `compio`.
pub struct CompioConsumerCtl<P> { /* ... */ }

impl<P: 'static> CompioConsumerCtl<P> {
    pub async fn flush(&self) -> usize;
    pub async fn shutdown(self) -> P;
}
```

---

### 7.3 Staged Verification, Stress-Test, & Hardware Counter Gates

Every stage must pass deterministic correctness and falsifiable performance gates before advancing:

#### Gate 1 — Lifecycle Race Regression Witnesses (`trace-lease` & `trace-driver`)
- **Forced `Cut` Predecessor Chain Test:** Deterministically reproduce the [`lance-review0.gpt63a.md` §1](../sinks/lance-review0.gpt63a.md#L71-L77) schedule (`owed = [0, 1]` and 3-hop `owed = [0, 0, 1]` with reversed block IDs `2 -> 1 -> 0` and partial byte-ring spill) and assert `Cut::drain_all` delivers `[11, 12]` in exact FIFO order in `< 5 ms`.
- **Forced Post-Close `offer_grant` & Continuation Fence Test:** Pause emitter threads via rendezvous barriers right before `claim_or_grow`, right after `free.try_claim` (before `writer.loan.try_lock()`), and inside `offer` continuation while executing `TopologyHandle::shutdown_all()`. Verify **zero** `Ok(Admission)` results lose their row (`admitted_set == drained_set` bit-for-bit across 10,000 randomized stress iterations).

#### Gate 2 — Grant-Boundary Sampling Overhead & NUMA / CCX Hardware Counters (`trace-topology`)
- **Hot-Path Microbenchmark:** On 16 direct emitter threads (`NoClock` 31.0 ns baseline; `RdtscClock` ~37 ns baseline), verify `ZonalPool::try_emit` (`ZonalSegmented` + `rseq`/vDSO sampling at `depth = 1024`) adds **`<= 0.5 ns/event`** vs single `Pool::try_emit`.
- **Multi-CCD / Multi-Socket `perf stat` Trial:** On a multi-CCD Zen or dual-socket Linux machine running 16–32 emitters with synthetic `sched_setaffinity` thread migrations every `5 ms`:
  - Compare `ShardedPool` (`THREAD_SHARD_SEED % K`) vs `ZonalPool` (`ZoneGranularity::L3Cache` / `NumaNode`).
  - **Acceptance threshold:** `>= 75%` reduction in cross-die `LLC-load-misses` / remote-node cache transfers and automatic cursor re-homing within `<= 1` block grant (`1,024` events) after migration.

#### Gate 3 — Elastic Scaling `1 -> 4 -> 1` Hysteresis & Zero-Stranded-Row Trial (`trace-topology` + `trace-arrow`)
- Drive a step-burst workload (`20 K rows/s` for 200 ms -> `120 M rows/s` 16-thread burst for 500 ms -> `20 K rows/s` for 1 s) into a 1-zone `ElasticPolicy { min: 1, max: 4, virtual_lanes: 4 }` running `ArrowProcessor` with `KnownKey::dict_str` + `extra`.
- **Acceptance thresholds:**
  1. Scales `1 -> 4` active workers within `< 2 ms` of burst onset, achieving **`>= 75 M Arrow rows/s`** peak drain throughput.
  2. Scales `4 -> 1` active worker cleanly after `scale_down_cooldown`, with **`0` stranded rows** in `Lanes 1..3` (`total_emitted == sum(batches_published)` verified *immediately* upon `Lanes 1..3` entering `Dormant`, **without** calling `shutdown_all()`).
  3. While running in the steady `20 K rows/s` regime, `100%` of new batches originate from `Lane 0` (`0` fragmented 1-row idle flushes from `Lanes 1..3`).

#### Gate 4 — `compio` Thread-per-Core Tail-Latency Jitter & `!Send` `IoBuf` WAL Trial (`trace-compio`)
- Run 4 pinned `compio` (`io_uring`) cores serving a synthetic key-value RPC loop (`100 K req/s/core`) while emitting `5 M trace events/s/core` into `spawn_local_consumer` + `!Send` `ArrowProcessor` + `AlignedIoBuf` `compio::fs::File` writer, compared head-to-head against `ShardedDriver` OS threads sharing the same 4 cores.
- **Acceptance thresholds:**
  1. `0` extra OS threads spawned (`/proc/self/task` count equals `4` `compio` workers).
  2. Idle CPU `< 0.1%` when RPC traffic stops (`AsyncEventFd` parked in `io_uring`), with sparse cross-core wakeup latency `< 10 µs` p95 and same-core `LocalWaker` wakeup `< 1 µs` p95.
  3. RPC p99.9 tail-latency delta under heavy tracing `< 30 µs` (eliminating the `250–800 µs` OS preemption spikes of oversubscribed background driver threads).

#### Mandatory Workspace Safety Audit
```sh
cargo clippy --workspace --all-targets --offline -- -D warnings
```
Must pass cleanly with `unsafe_code = "forbid"` intact on `trace-lease`, `trace-event`, `trace-driver`, `trace-capture`, `trace-metrics`, `trace-arrow`, `trace-topology`, and `trace-compio`, and `git grep "unsafe"` matching exclusively inside `crates/clock-rdtsc/src/arch.rs` and `crates/topology-sys/src/sys.rs`.
