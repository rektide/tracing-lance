---
type: ArchitectureExploration
title: "Striking While the Metal Is Hot — Architectural Alternatives for High-Rate, Low-Contention Event Fabrics"
description: "An open exploration of alternative and next-generation architectures for Ringweave across seven axes: zonal/thread-per-core topologies, Linux rseq per-CPU arenas, byte-slab vs. direct-columnar memory geometry, zero-Registry compile-time front-ends, crash-surviving shared-memory flight recorders, ring-side triggered materialization, and decoupled ordering contracts."
resource: /design/architecture/options0.gemini-4-carbon.md
status: draft
generated: { by: 'model:google/gemini-4-carbon', at: 2026-12-14 }
sources:
  - { resource: /crates/lease/src/lib.rs, title: Current leased paired-rtrb Pool, MetaLine predecessor chain, Cut and ShardedPool }
  - { resource: /crates/event/src/lib.rs, title: Fixed 64-byte EventSlot<S> layout, DirectSite and paired spill codec }
  - { resource: /crates/capture/src/lib.rs, title: TracingLayer, SPILL_SCRATCH staging buffer and Registry span hooks }
  - { resource: /crates/arrow/src/lib.rs, title: AoS-to-SoA CallsitePlan ArrowProcessor and SymbolDict }
  - { resource: /crates/driver/src/lib.rs, title: Dedicated OS-thread DriverHandle, ParkedWake and ShardedDriver }
  - { resource: /crates/clock-rdtsc/src/lib.rs, title: Isolated arch unsafe module pattern for hardware counter intrinsics }
  - { resource: /experiments/PERF.md, title: Cost anatomy showing 85% tracing::Registry overhead vs. 8–15 ns transport }
  - { resource: /experiments/DRIVER.md, title: Spill-space comparisons, dual delivery contracts and 83.3M rows/s 4-shard Arrow ceiling }
  - { resource: /design/sinks/lance-review0.gpt63a.md, title: Adversarial race findings on Cut predecessor stalls, try_seal gating and field fidelity }
  - { resource: /design/tracing/tls-batch-comparison0.gpt63a.md, title: Prefix reader vs. stop-slot vs. columnar block lease trade-offs }
  - { resource: /design/architecture/zonal-topology0.gemini-4-carbon.md, title: Companion deep-dive RFC on NUMA/L3 zonal affinity, elastic consumers and compio thread-per-core integration }
---

# Striking While the Metal Is Hot: Architectural Options for High-Rate Event Fabrics

We arrived at our current **Ringweave** prototype by iterating out of `tracing-lance`: trying to feed multi-threaded Rust `tracing` observations into Lance without collapsing under queue contention led us through fixed ring pools (`tls-batch`), stop-slots (`tls-stop-slot`), block-ID grants (`tls-grants`), and finally into cache-isolated leased `rtrb` block pairs with lazy per-callsite processors (`crates/*`).

That first working substrate is genuinely neat—it already pushes **194M+ direct events/s** and **83M+ Arrow rows/s** across 4 shards in safe Rust. **It is also barely out of the forge.** Several structural choices in the current workspace were pragmatic stepping stones rather than physical laws, and recent adversarial testing ([`lance-review0.gpt63a.md`](../sinks/lance-review0.gpt63a.md)) proved that some of those choices (such as in-transport predecessor blocking) create real liveness hazards.

Before the API hardens, we should question every major assumption in the current stack and ask: **how else could we do this job, and what other architectures unlock an order-of-magnitude leap in contention, memory density, tail latency, or crash survival?**

```mermaid
flowchart TB
    root["Current Baseline (v0)<br/>64B EventSlot + paired rtrb&lt;u8&gt; · thread%K shards · OS driver threads · AoS→SoA Arrow"]

    ax1["1. Execution & Affinity<br/>Zonal NUMA/L3 · Elastic consumers · compio thread-per-core"]
    ax2["2. Concurrency Primitive<br/>Linux rseq per-CPU slabs vs. thread-leased SPSC blocks"]
    ax3["3. Memory Geometry<br/>Unified byte-slabs vs. direct SoA columnar micro-tiles"]
    ax4["4. Capture Front-End<br/>Zero-Registry stack spans · proc-macro sites · patchable NOP-sleds"]
    ax5["5. Process Boundary<br/>MAP_SHARED memfd rings · crash-surviving out-of-process sidecar"]
    ax6["6. Stream Computing<br/>Overwritable flight-recorder rings + anomaly-triggered promotion"]
    ax7["7. Ordering Contract<br/>Commutative non-blocking drain + edge reorder buffers"]

    root --> ax1
    root --> ax2
    root --> ax3
    root --> ax4
    root --> ax5
    root --> ax6
    root --> ax7
```

Below are seven architectural axes worth exploring now, grounded in what our measurements actually showed on silicon.

---

## 1. Execution & Affinity: Zonal NUMA/L3 Locality, Elastic Consumers, and Thread-per-Core (`compio`)

> **Full Companion RFC:** Because this axis reshapes how pools, readers, and async runtimes compose across the entire workspace, it has its own full architecture and implementation specification in **[`zonal-topology0.gemini-4-carbon.md`](zonal-topology0.gemini-4-carbon.md)**.

### What v0 assumes
[`ShardedPool`](../../crates/lease/src/lib.rs#L989-L1026) assigns each OS thread a shard via `SHARD_SEED.fetch_add(1) % K` on first touch and caches it forever in TLS. [`ShardedDriver`](../../crates/driver/src/lib.rs#L282-L328) spawns `K` unpinned background OS threads, permanently binding `1 Pool == 1 Reader == 1 Thread`.

### Why that breaks at scale
1. **Inter-socket and inter-CCX cache traffic:** Our 10–15 ns lease hot path assumes L1/L3 locality. On a dual-socket EPYC/Xeon server—or even across AMD Zen CCDs—when a worker on Socket 0 hashes to a `Reader` running on Socket 1, every `MetaLine` check, `FreeDirectory` bit release, `reader_parked` load, and batch slice read crosses UPI / Infinity Fabric (80–250 ns per coherence miss). Furthermore, when Tokio migrates an OS worker or task across sockets, static TLS shard IDs silently turn local writes into permanently remote writes.
2. **Rigid consumer count:** A service quiet at 03:00 and saturated at 12:00 cannot scale from 1 shared background consumer up to $N$ consumers per NUMA zone and back down without dropping state or restarting pools.
3. **Hostility to thread-per-core runtimes (`compio`, `monoio`, `glommio`):** High-rate I/O engines increasingly run one pinned proactor loop (`io_uring` / IOCP) per physical core with `!Send` buffers (`IoBuf`). Spawning extra background collector OS threads forces kernel context switches, preempts the proactor loop, invalidates L1/L2 caches, and prevents processors from writing Arrow/WAL buffers directly through the core's own `io_uring` ring.

### The alternative direction
Decouple **Zonal Virtual Lanes** (`LaneBundle(Reader<T>, P)` allocated first-touch on a core, L3 CCX/CCD, or NUMA node, with `rseq`/vDSO CPU sampling **only on block-grant boundaries** at ~0.001–0.014 ns/event amortized—plus an `active_lane_mask` that funnels 100% of low-rate traffic into `Lane 0` so idle shards never multiply 1-row WAL flushes) from **Consumer Executors**:
* **One unified topology engine (`trace-topology` + `trace-compio`)** spanning: `(a)` 1 global consumer, `(b)` $1..M$ elastic floating consumers, `(c)` $1..N_z$ affinity-pinned elastic consumers per NUMA/L3 zone, and `(d)` **consumer-per-core / `compio` cooperative mode** (0-atomic `!Send` `LocalBypass<T>` fast ring + cross-core `Pool<T>` mailbox, draining budgeted quanta inside `compio::runtime::Runtime`, waking via `LocalWaker` / `io_uring` `eventfd`, and writing reusable `AlignedIoBuf` slabs directly to `!Send` `compio::fs::File` handles).
* See **[`zonal-topology0.gemini-4-carbon.md`](zonal-topology0.gemini-4-carbon.md)** for the full specification, virtual-lane scale-up/scale-down state machine, `ZonalSegmented` migration semantics, zero-RMW `Cut` & `try_seal` race fixes, and Rust trait contracts.

---

## 2. Concurrency Ownership: Linux `rseq` Per-CPU Arenas vs. Thread-Leased Blocks

### What v0 assumes
All the machinery in `trace-lease`—`FreeDirectory` bitmask CAS, `TryLock<WriteEnd<T>>`, `pressure_watermark`, and `idle_recall_sweeps`—exists for one fundamental reason: **threads can go to sleep at any instruction while holding a block lease**, and a process may spawn thousands of threads.

### How else could we do the job?
Look at how Linux `perf`, Ftrace, LTTng, and Google's per-CPU `tcmalloc` eliminate parked-thread stranding entirely: **bind buffers to physical logical CPUs rather than OS threads, using Linux Restartable Sequences (`rseq(2)`).**

With `rseq` (standard in Linux ≥ 4.18 and exposed by `glibc` ≥ 2.35):
1. The kernel maintains the current thread's exact logical `cpu_id` in a userspace TLS page (`__rseq_abi.cpu_id`). Reading it takes **one uncontended load (~0.3 ns)**.
2. Memory is pre-allocated as **strictly $P$ per-CPU ring arenas** (where $P$ is logical CPU count, e.g. 16 or 128—never $O(\text{threads})$!), each `mbind`-pinned to that CPU's physical NUMA node.
3. Inside a ~15-instruction `rseq` critical section, the emitter loads `cpu_id`, checks room in `cpu_arena[cpu_id]`, writes the header/offset, and commits the write index using **plain non-atomic stores (0 `LOCK` prefixes, 0 atomic RMWs, 0 `TryLock`, 0 `mfence`)**!
4. If the kernel preempts, interrupts, or migrates the thread *anywhere* before that final commit instruction, the kernel automatically redirects `RIP`/`PC` to an `abort_ip` block, which simply reloads the new `cpu_id` and retries cleanly on the new core.

```mermaid
sequenceDiagram
    participant T as Application Thread (on CPU 3)
    participant K as Kernel Scheduler
    participant C3 as CPU 3 Local Arena (NUMA 0)
    participant C9 as CPU 9 Local Arena (NUMA 1)

    T->>T: Read __rseq_abi.cpu_id == 3 (0.3 ns)
    T->>C3: Stage record + advance offset (plain stores, no atomics!)
    alt Normal path (99.9999% of events)
        T->>C3: Final plain store commits tail_offset
    else Preempted & migrated to CPU 9 before commit store
        K-->>T: Redirect IP to rseq abort_ip on resume
        T->>T: Reload __rseq_abi.cpu_id == 9
        T->>C9: Stage + commit into CPU 9's NUMA-local arena
    end
```

### What we gain and what it costs
* **Wins:**
  * **Zero parked-thread stranding by construction:** A sleeping thread does not occupy a CPU, so it holds zero arena capacity. Age/pressure recall heuristics become unnecessary.
  * **Automatic 100% NUMA and L1 locality on every single event**, even when Tokio or the OS scheduler migrates threads constantly across sockets.
  * **3–5 ns raw emit ceiling** (matching our earlier `membarrier` probe, without extra pointer indirections).
* **Costs & Isolation:**
  * Requires ~80 lines of architecture-specific inline assembly (`x86_64` and `aarch64`) on Linux, isolated in a dedicated `trace-lease-rseq` crate (mirroring [`trace-clock-rdtsc`'s `mod arch`](../../crates/clock-rdtsc/src/arch.rs)) while falling back seamlessly to our `#![forbid(unsafe_code)]` `trace-lease` on macOS/Windows/BSD or older kernels.
  * Because payloads exceeding 8 bytes shouldn't be copied inside the tiny `rseq` commit window, the cleanest split is: **(1) reserve a slot/slice in `cpu_arena[cpu]` via `rseq` (advancing `reserved_head`), (2) copy payload normally, (3) mark the slot's sequence/length word `Acquire/Release` committed** (the exact two-phase commit used by Linux Ftrace and Aeron!).

---

## 3. Memory & Wire Geometry: Unified Byte-Slabs vs. Direct Columnar Micro-Tiles (SoA at Ingress)

### What v0 assumes
Every event is an exact 64-byte [`EventSlot<S>`](../../crates/event/src/lib.rs#L74-L91) plus `0..65,535` bytes in a *second* paired `rtrb<u8>` ring. In [`trace-capture`](../../crates/capture/src/lib.rs#L225-L255), strings are first formatted/copied into a thread-local `SPILL_SCRATCH: Vec<u8>` and then copied *a second time* into `rtrb<u8>`. Downstream, [`ArrowProcessor`](../../crates/arrow/src/lib.rs) transposes `&[EventSlot<S>]` (Array-of-Structs) row-by-row into Arrow column builders (Struct-of-Arrays).

Two competing geometries attack opposite bottlenecks of this layout:

### Option 3A: Unified Contiguous Byte-Slab / Bip-Buffer Arenas (Density & Zero Double-Copy)
Look closely at real Rust workloads:
* **Async poll storms (`Kind::Enter` / `Kind::Exit` / `Kind::Close`):** Carry **zero** fields! Yet v0 writes a full **64-byte cache line** (38 bytes of zeroes and unused scalar slots) for every `Future::poll` enter and exit. Compact binary framing (`tag_and_kind: u8, callsite_id_or_ptr, delta_tsc: u32, span_stamp: u64`) fits an `Enter`/`Exit` in **16 bytes**—packing **4 events per cache line** and cutting memory bandwidth and LLC eviction pressure by **4×**.
* **String/attribute events:** Replacing `(rtrb<EventSlot>, rtrb<u8>)` with a single **leased 64 KiB / 256 KiB byte-slab (or Bip-Buffer)** lets `SpillVisitor` write variable-length UTF-8 bytes **directly into the leased ring memory in one pass**, eliminating `SPILL_SCRATCH` TLS double-copying and halving ring metadata updates (one producer cursor instead of two).
* **Trade-off:** Processors iterate via a fast linear frame cursor rather than fixed-stride `&[EventSlot]` indexing, unless records stay 8-byte aligned with a single-word header.

### Option 3B: Direct Columnar Micro-Tiles ("SoA at Capture" → Zero-Copy Arrow `Buffer`s)
Now look at the *consumer* bottleneck: 16 emitters push 194–679M events/s, while a single `ArrowProcessor` core tops out around **26.1M rows/s** ([`DRIVER.md`](../../experiments/DRIVER.md#5-multi-consumer--multi-reader-scaling-in-safe-rust)). Why? Because the consumer must read 64B AoS structs and scatter fields into 8–16 separate Arrow `PrimitiveBuilder`s and null bitmaps!

What if each leased block of capacity $N = 1024$ **is already laid out as 64-byte-aligned columnar stripes** inside a reference-counted slab allocation?

```text
┌──────────────────── Columnar Micro-Tile (N = 1,024 rows) ────────────────────┐
│ timestamps:  [u64; 1024]  (8 KiB)  ──► SIMD ticks->ns in place ──► Arrow Buf │
│ stamps:      [u64; 1024]  (8 KiB)  ──────────────────────────────► Arrow Buf │
│ related:     [u64; 1024]  (8 KiB)  ──────────────────────────────► Arrow Buf │
│ kinds:       [u8;  1024]  (1 KiB)  ──────────────────────────────► Arrow Buf │
│ site_ptrs:   [usize;1024] (8 KiB)  ──► vectorized dict lookup                │
│ inline_vals: [(idx,tag,v0,v1); 1024] + contiguous byte arena                 │
└──────────────────────────────────────────────────────────────────────────────┘
```

* When a 1,024-row tile fills (or seals on flush), the envelope columns (`timestamp`, `stamp`, `related`, `kind`) require **zero copying and zero builder resizing**: `ClockCalibration::convert_in_place_mono_ns` scales `timestamps[..len]` with AVX2/NEON in 0.75 ns/row, and `arrow_buffer::Buffer::from_custom_allocation` (via an `Arc<TileAllocation>` recycler that returns the slab to the pool once Lance/Flight drops the `RecordBatch`!) wraps the physical memory **zero-copy** into an Arrow `RecordBatch`!
* **Important safety boundary** (highlighted in [`tls-batch-comparison0`](../tracing/tls-batch-comparison0.gpt63a.md#what-i-would-challenge-before-implementing-gs-variant)): A tile handed to Arrow **must become immutable and un-recyclable** until the `Arc` reference count held by every cloned Arrow `Buffer` drops to 1. Never alias writable pool atomics with an active Arrow `Buffer`.
* **Trade-off:** An emitter writing row `i` touches 4–5 distinct cache lines inside the tile instead of 1 contiguous 64B cache line! On an active thread emitting bursts, all 5 column lines stay hot in L1D (total working set = 5 × 64B = 320B!), so burst throughput remains extreme—while sparse 1-event-per-millisecond threads touch 5 cold lines instead of 1. **This is a high-value 1-day benchmark spike.**

---

## 4. Front-End Cost Elimination: Escaping the 85% `tracing::Registry` Tax

### What `PERF.md` proved
Look at the measured cost breakdown of a real `tracing` span lifecycle on 16 threads ([`experiments/PERF.md`](../../experiments/PERF.md#1-per-event-cost-anatomy-where-time-actually-goes)):
* Transport (`trace-lease`): **~8–10 ns**
* Hardware clock (`RdtscClock`): **~4–6 ns**
* `tracing` dispatch + `tracing_subscriber::Registry` (`sharded-slab`, per-span `RwLock`, `Box<Tracked>` heap alloc/free, dynamic `dyn Visit` virtual dispatch): **~130–250+ ns (80–85% of total runtime!)**

Optimizing transport synchronization from 10 ns down to 4 ns barely moves the needle for users coming through `tracing_subscriber::Registry`. We have three ways to break through that ceiling while keeping `TracingLayer` as an ecosystem bridge:

### Option 4A: Native First-Class `#[ringweave::instrument]` & Stack/Future Span Tokens
Why does `tracing` need a global `sharded-slab` and `RwLock<Extensions>`? Because `tracing-subscriber` assumes arbitrary third-party layers will attach dynamically typed heap extensions to spans and look up full ancestor chains synchronously on emitters!

In Ringweave, **emitters never reconstruct ancestor trees**—downstream processors do, using `(stamp, related)`!
* A native `weave::Span` handle needs only **16 bytes on the stack (or inside an `async` Future's state machine)**:
  ```rust
  pub struct Span {
      stamp: u64,   // (origin_thread << 48) | local_ordinal
      // optional TLS current-span stack guard on enter/poll
  }
  ```
* **Zero heap allocation (`0 Box`), zero global `sharded-slab`, zero `RwLock`, zero atomic refcounting on clone/enter/exit.**
* A proc-macro (`weave::info!(route = "/v1/pay", bytes = n, ok = true)` or `#[weave::instrument]`) statically synthesizes a `DirectSite`, assigns compile-time field indices `0, 1, 2`, and emits straight into the leased block with **zero `dyn Visit` virtual calls**.
* **Ecosystem interop:** Behind a Cargo feature (`tracing-compat`), `weave::info!` can dual-emit or forward to `tracing` only when an external non-Ringweave subscriber is attached.

### Option 4B: Custom Zero-`RwLock` `tracing::Subscriber` (Replacing `Registry`)
Even for unmodified third-party crates that emit `tracing::info_span!`, we do **not** have to sit behind `tracing_subscriber::Registry`!
* Writing a dedicated `RingweaveSubscriber` implementing `tracing::Subscriber` directly lets us encode our `(origin_thread << 48 | ordinal)` key **straight into the 64-bit `tracing::Id::from_u64(stamp)`** returned by `new_span`!
* Think about what that means: `record`, `enter`, `exit`, `event`, and `try_close` receive `&tracing::Id`, which **already contains our exact 64-bit `stamp` by value**—eliminating `Registry`, `sharded-slab`, `RwLock`, and `Box<Tracked>` (`1 alloc + 1 free per span`) in one stroke for pure Ringweave deployments!
* *(Note: Only needed when composing with other `LookupSpan`-dependent `tracing_subscriber::Layer`s like `tracing_subscriber::fmt`; when Ringweave owns telemetry—emitting console logs, metrics, OTLP, and Lance from its own consumer weave—`Registry` disappears completely!)*

### Option 4C: Dynamic Tap Gates & Patchable NOP-Sleds (Zero-Cost Dormant Probes)
Borrowing from Linux kernel `static_key` / USDT probes and Tracy's `TRACY_PATCHABLE_NOPSLEDS`:
* Each `DirectSite` (or macro callsite) can carry a 1-byte relaxed `enabled_mask: AtomicU8` (bit 0 = metrics, bit 1 = flight-recorder, bit 2 = Arrow/Lance, bit 3 = OTLP) updated out-of-band by active processors, or even hot-patched `NOP` jump targets on Linux x86-64/AArch64.
* If no attached processor cares about `Level::TRACE` spans in module `foo::bar`, the callsite short-circuits *before* reading `RDTSC` or formatting arguments—enabling dense million-site instrumentation left compiled into production binaries at ~0.3 ns dormant cost.

---

## 5. Crash Survival & Process Boundary: Shared-Memory (`memfd` / `MAP_SHARED`) Flight-Recorder Sidecars

### What v0 assumes
Every `Pool<T>` block lives in private heap memory inside the instrumented process, and `ArrowProcessor` / `LanceShardProcessor` / `OtlpProcessor` run on threads inside that same process.

### Why question it?
1. **The fatal blind spot of in-process rings:** When do engineers care *most* about the last 10 milliseconds of trace events? **When the process hits `SIGSEGV`, `SIGABRT`, an OOM kill, a C FFI memory corruption, or an unhandled deadlock killed by `SIGKILL`!** In an in-process queue, every un-flushed event in RAM dies instantaneously with the process.
2. **Dependency & resource isolation:** Linking Arrow, Parquet, protobuf/HTTP clients, or Lance `14.0.3` + `tokio` into a latency-critical trading engine, game server, database kernel, or embedded daemon bloats compile times, binary size, and page cache interference.

### Alternative Architecture: Relocatable Shared-Memory Leased Fabric
Place the leased block pool + append-only callsite symbol arena inside a **`MAP_SHARED` file / `memfd` / `/dev/shm` region** shared between a tiny, zero-dependency in-process producer crate and an **out-of-process Sidecar Daemon** (or peer supervisor process):

```mermaid
flowchart LR
    subgraph app["Instrumented Host Process (50 KB pure-Rust producer)"]
        em["Application Threads"]
        sym["Append-only Callsite Metadata Table<br/>(offset-addressed UTF-8, no raw pointers)"]
        shm["MAP_SHARED Leased Block Arena<br/>(/dev/shm or memfd FD passed via SCM_RIGHTS)"]
        em --> sym
        em --> shm
    end

    subgraph sidecar["Out-of-Process Weave Daemon (separate cgroup / housekeeping cores)"]
        dr["Untrusted-SHM Reader<br/>(bounds-checked volatile reads + heartbeat lease breaker)"]
        ar["Arrow + Lance MemWAL + OTLP + Live TUI"]
        dr --> ar
    end

    shm ==>|"Survives app SIGKILL / SIGSEGV!"| dr
    sym ==> dr
```

### Key engineering invariants to make SHM safe
* **Zero raw virtual pointers in `EventSlot`:** Instead of `site: &'static Metadata` (valid only in the host's ASLR address space), `EventSlot` stores `site_id: u32` (an index registered once per callsite into the shared-memory `SymbolSegment` via atomic bump allocation). Bonus: shrinking `site` from 8 bytes to 4 bytes (or 2 bytes) frees 4–6 bytes inside our 64B `EventSlot`!
* **Adversarial / crash-corrupted SHM hardening (`#![forbid]` boundary):** A crashing host process might corrupt shared memory or die mid-memcpy. The sidecar reader **never** trusts lengths or indices twice (eliminating TOCTOU bugs): it copies header words into private registers once, validates `spill_offset + spill_len <= slab_cap`, and uses PID/futex robust-list or monotonic heartbeat epochs to break orphaned writer leases after process death—draining every committed event up to the exact moment of the crash!

---

## 6. In-Band Stream Computing: Flight-Recorder Overwrite Rings & Triggered Materialization

### What v0 assumes
Every admitted event flows linearly into every attached `Processor<T>`, or gets dropped on the floor when `max_blocks` fills (`DeliveryPolicy::Observability`).

### How else could we do the job?
At 50M–200M events/s per node, persisting *every* `TRACE`/`DEBUG` event to disk or object storage 24/7 is prohibitively expensive—yet dropping `TRACE` events means you never have deep root-cause traces when a rare tail-latency spike or invariant failure actually occurs!

Ringweave's architecture is uniquely positioned for **Two-Tier Triggered Flight Recording (Ring-Side Tail Sampling)**:

1. **Tier 1 — Continuous Circular Flight Recorder + Live Metrics (`~0` I/O cost):**
   * Producers emit full high-verbosity events at 100M+/s into a fixed-memory circular **Flight-Recorder Block Ring** (e.g. 256 MiB per NUMA node = ~4 million recent events, ~40–500 ms of full execution history).
   * In steady state, a lightweight scan processor folds live metrics/histograms in place (~1–2 ns/row) and immediately recycles healthy blocks in circular overwrite mode—**zero Arrow building, zero disk writes, zero network egress!**
2. **Tier 2 — Triggered Pinning & Selective Arrow/Lance Materialization:**
   * When *any* trigger fires—an `ERROR` event, `http.status >= 500`, span duration exceeding `p99.9`, a user signal (`SIGUSR1` / admin API), or an invariant check—the ring engine **pins the active window of recent blocks** (or extracts rows matching the offending `related` root trace/span graph) and hands *only those blocks* to `ArrowProcessor` → `Lance` / `OTLP`!

```text
100M events/s ──► [256 MiB Circular Flight-Recorder Pool] ──► Live Metrics (100% of traffic, 0 allocs)
                              │
                    (99.9% healthy: blocks recycle in L3/RAM)
                              │
                    [Trigger: error / p99.9 spike / panic]
                              ▼
                  Pin last N blocks / causal span tree ──► Arrow RecordBatch ──► Lance / OTLP
```

This turns Ringweave from a passive pipe into an **active in-memory blackbox & stream filter**, delivering 100% trace granularity on every failure at <1% of continuous storage cost.

---

## 7. Ordering & Flush Semantics: Decoupling Transport from Predecessor Blocking

### What v0 assumes—and why it hurts
Today, when a `Cursor` rolls from Block $A$ to Block $B$, `trace-lease` writes `B.meta.previous = (gen_A, id_A)`. The `Reader` **refuses to drain any row from Block $B$ until Block $A$ is completely retired**.

Look at the cascade of complexity this single mechanism causes:
1. **The `Cut` flush hang ([Finding #1 in `lance-review0.gpt63a.md`](../sinks/lance-review0.gpt63a.md#1-a-finite-sample-can-still-hang)):** Sampling block $B$ without closing over $A$ deadlocks `Cut::drain_all()`.
2. **Head-of-line blocking:** One unretired predecessor block stalls downstream visibility of successor blocks.
3. **Blocks work-stealing and cross-zone migration:** Two concurrent consumer threads (or two NUMA zones after a thread migrates) cannot independently drain $A$ and $B$ without cross-consumer synchronization!
4. **Still doesn't order cross-thread spans:** If a task opens a span on Worker 1 and closes it on Worker 2 (on another shard), `Close` can still arrive before `Open`.

### The realization: Most high-rate processors are commutative!
Ask who *actually* requires strict delivery order at the `Processor::on_batch` boundary:
* **`MetricsProcessor` (`count`, `sum`, `min`, `max`, histograms):** 100% commutative! Order is completely irrelevant.
* **`ArrowProcessor` → Lance / DataFusion / Parquet:** Appends rows that *already carry* `stamp = (stream_id << 48) | monotonic_ordinal_48` and `timestamp`! Analytical queries and replay readers order by `(stream_id, ordinal)` or `timestamp` anyway.
* **Stateful Span Reconstructors / Ordered Event-Sourcing Sinks:** Care about per-stream causal order (`ordinal` $k$ before $k+1$, and `Open` before `Record`/`Close`).

### Alternative Architecture: Stamp-First Non-Blocking Drain + Opt-In Edge Reordering
1. **Make the base transport lock-free and predecessor-free:** Every `Cursor` simply stamps a strictly consecutive 48-bit `cursor_seq` (alongside its 16-bit `cursor_id`). Any consumer can drain **any** ready block immediately in **any** order—eliminating `MetaLine::previous`, eliminating head-of-line stalls, making finite `Cut` snapshots trivially deadlock-free, and allowing threads to migrate freely across NUMA zones!
2. **Move strict ordering to a composable processor wrapper (`OrderedStream<P>`):**
   * Processors that need strict per-cursor FIFO wrap themselves in `OrderedStream::new(inner_proc, max_reorder_window)`:
   * In the 99.9% case where `row.seq == expected_seq[cursor_id]`, rows pass straight through with zero buffering.
   * Across the rare block-spill or NUMA-migration boundary where `seq` arrives ahead of `expected_seq`, `OrderedStream` parks those few rows in a tiny bounded reorder slot until the trailing block drains (or emits an explicit gap marker on lossy observability drops!).
3. **Optional Lamport Causal Clocks for Cross-Thread Spans:** Carrying a tiny `logical_tick = max(parent_tick, local_tick) + 1` on span handoff gives downstream viewers exact happens-before ordering (`Open < cross-thread Record < cross-thread Close`) even when hardware `RDTSC` clocks skew slightly across sockets.

---

## Comparative Summary Matrix

| Architectural Option | Primary Win | Emitter Cost Impact | Consumer / Scalability Impact | `#![forbid(unsafe_code)]` Impact | Maturity / Risk |
|---|---|---|---|---|---|
| **1. Zonal / NUMA / `compio` Topologies** ([full RFC](zonal-topology0.gemini-4-carbon.md)) | Eliminates inter-socket traffic; elastic $1..N$ scaling; native `!Send` proactor loops | Neutral to faster (L1/NUMA local) | **Huge win:** linear multi-socket & share-nothing scaling | Core 100% safe; optional ~50-LOC `sys` pin/cpu module | **Ready to build** |
| **2. Linux `rseq` Per-CPU Arenas** | Zero parked-thread stranding; $O(\text{CPUs})$ RAM; 0 atomic RMWs | **Drops 10 ns → ~3–5 ns** | Simplifies recall; 100% NUMA-local on thread migration | Isolated `trace-lease-rseq` ASM crate + safe fallback | Medium (Linux-specific fast path) |
| **3A. Unified Variable-Length Byte-Slabs** | **4× denser** `Enter`/`Exit` async traces; kills `SPILL_SCRATCH` double-copy | **Faster strings** (1 copy vs 2; 1 ring vs 2) | Better LLC/bandwidth utilization | **100% safe Rust** (`&mut [u8]` slice framing) | **Low risk, high payoff** |
| **3B. Direct Columnar Micro-Tiles (SoA)** | **Zero-copy Arrow `Buffer`s**; skips AoS→SoA transpose | Touch 4–5 L1 lines vs 1 line (fast in bursts, costlier if sparse) | **2–4× higher single-core Arrow throughput** | Uses `arrow_buffer` custom allocation (`unsafe` isolated to 1 wrapper) | Worth a 1-day benchmark spike |
| **4A/B. Native `weave::Span` & Custom `Subscriber`** | **Eliminates 80–85% `tracing::Registry` overhead** (0 `RwLock`, 0 `Box`) | **Drops 160 ns → ~12–25 ns** for spans! | Unchanged (same `SiteDescriptor` downstream) | **100% safe Rust** | **Immediate high leverage** |
| **5. `MAP_SHARED` SHM + Sidecar Daemon** | **Survives `SIGSEGV` / `SIGKILL`**; zero Lance/Arrow bloat in host binary | Slightly faster (`u32` `site_id` vs 8B ptr) | Offloads all encoding/I/O from host process | Needs isolated `mmap` crate + strict bounds-checked reader | Medium; transformative for prod ops |
| **6. Circular Flight-Recorder + Triggered Pinning** | 100% debug trace fidelity on errors/tail-spikes at **<1% storage cost** | Unchanged | **10–100× lower steady-state Arrow/disk CPU** | **100% safe Rust** | **Low risk, huge product differentiator** |
| **7. Predecessor-Free Drain + Edge Reordering** | Fixes `Cut` deadlock; enables free work-stealing & NUMA migration | Faster grant rollover (no `MetaLine` store) | Zero head-of-line blocking for commutative sinks | **100% safe Rust** | **Recommended before v0.2** |

---

## Five Focused Spikes to Run Next (`experiments/*`)

This repository's superpower has been settling architectural arguments with small, falsifiable `experiments/*` crates rather than speculation. Before locking down Ringweave's next workspace iteration, five 1-to-2-day spikes can test the highest-leverage bets above:

1. **`experiments/zero-registry-subscriber` (Axis 4A/4B):** Build a direct `tracing::Subscriber` encoding `(thread_idx << 48 | ordinal)` inside `tracing::Id` alongside a prototype `weave::Span` stack token. Measure 16-thread `open + event + close` against `TracingLayer + Registry` (target: **130–220 ns → <25 ns** in 100% safe Rust).
2. **`experiments/predecessor-free-cut` (Axis 7):** Remove `MetaLine::previous` blocking from `Pool`/`Reader`, validate that Astra's adversarial `Cut` stall and concurrent `close()` races pass 10M randomized schedules, and benchmark `OrderedStream<P>` overhead vs. raw commutative `MetricsProcessor` / `ArrowProcessor`.
3. **`experiments/byte-slab-vs-soa-tile` (Axis 3A vs. 3B):** Pit three memory layouts head-to-head under equal RAM budgets on (a) async `Enter`/`Exit` poll storms, (b) 2-scalar events, and (c) 3-string HTTP events feeding Arrow: current `(EventSlot, rtrb<u8>)` vs. unified 64 KiB byte-slabs (zero `SPILL_SCRATCH`) vs. 1,024-row SoA columnar micro-tiles.
4. **`experiments/zonal-compio-lanes` (Axis 1 — see [`zonal-topology0.gemini-4-carbon.md`](zonal-topology0.gemini-4-carbon.md)):** Prototype virtual zonal lanes with grant-boundary CPU sampling and a `!Send` `compio` proactor loop adapter; measure cross-CCX/NUMA LLC misses (`perf stat`) and p99.9 application loop tail jitter vs. `ShardedDriver`.
5. **`experiments/shm-crash-recorder` (Axis 5 + Axis 6):** Map a circular flight-recorder block pool over `memfd_create` / `/dev/shm` using `u32` `site_id` symbol offsets, send `SIGKILL` to a 16-thread emitter mid-burst, and verify that an out-of-process reader recovers 100% of pre-kill committed events into Arrow/Lance.
