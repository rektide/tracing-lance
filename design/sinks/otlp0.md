---
type: DesignProposal
title: trace-otlp — Zero-Capture-Overhead OpenTelemetry OTLP Sink & Processor
description: Source-grounded design for crates/otlp (trace-otlp), implementing trace_lease::Processor<EventSlot<S>> with lazy OtlpCallsitePlan protobuf prefix compilation, bounded in-processor span reconstruction, direct wire-format protobuf encoding, and decoupled OTLP/HTTP & gRPC export.
resource: /design/sinks/otlp0.md
status: draft
generated: { by: 'model:google/gemini-4-neon', at: 2026-12-14 }
sources:
  - { resource: /Cargo.toml, title: 6-crate workspace manifest, edition 2024, and forbid(unsafe_code) policy }
  - { resource: /README.md, title: Workspace architecture overview and crate responsibilities }
  - { resource: /crates/lease/src/lib.rs, title: Pool, Reader, Cut, ShardedPool, Processor<T>, and FanOut<A, B> }
  - { resource: /crates/event/src/lib.rs, title: 64-byte Copy EventSlot<S>, Kind, ScalarTag, SpillTag, SiteDescriptor, and stamp layout }
  - { resource: /crates/event/src/clock.rs, title: Pluggable Clock implementations (NoClock, InstantClock, WallClock) }
  - { resource: /crates/capture/src/lib.rs, title: TracingLayer, TracingSite, SpillVisitor, and DeliveryPolicy }
  - { resource: /crates/driver/src/lib.rs, title: DriverHandle, ShardedDriver, WaitStrategy, flush(), and shutdown() }
  - { resource: /crates/arrow/src/lib.rs, title: Lazy CallsitePlan, PtrHasher/PtrMap, and 2-slot MRU cache pattern }
  - { resource: /crates/metrics/src/lib.rs, title: Zero-alloc Plan::Skip / Plan::Observe in-place metrics aggregation }
  - { resource: /experiments/DRIVER.md, title: Paired rtrb<u8> spill, dual delivery contracts, ParkedWake, finite cut(), and multi-shard scaling }
  - { resource: /experiments/PERF.md, title: Per-event cost anatomy, Tracy comparison, cache-line physics, and processor pipeline }
  - { resource: /design/tracing/otel-conventions0.gpt62s.md, title: OpenTelemetry data model distinctions, time semantics, identity boundaries, and privacy defaults }
---

# `trace-otlp` — Zero-Capture-Overhead OpenTelemetry OTLP Processor & Sink

This document proposes **`crates/otlp`** (package **`trace-otlp`**), a new workspace crate that exports OpenTelemetry Protocol (OTLP v1) **Traces**, **Logs**, and optional **Metrics** directly from the existing 6-crate `tracing-lance` collection pipeline (`trace-lease`, `trace-event`, `trace-driver`, `trace-capture`, `trace-metrics`, `trace-arrow`).

The core thesis matches [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md) and [`experiments/PERF.md`](../../experiments/PERF.md): **keep the emitting thread 100% OTel-unaware and allocation-free, and pay all OTLP schema mapping, span reconstruction, protobuf encoding, compression, and network I/O asynchronously downstream of `trace-lease`.**

---

## 1. Crate Boundary & Zero-Capture-Overhead Philosophy

### 1.1 Position in the Workspace

`trace-otlp` sits strictly at the **processor layer**, beside `trace-arrow` and `trace-metrics`:

- **No changes on the emitter hot path.** `trace-capture::TracingLayer` continues writing exact 64-byte `Copy` `EventSlot<TracingSite>` records and lock-step `[field_idx, SpillTag, len_lo, len_hi, bytes...]` frames into paired `(rtrb<EventSlot>, rtrb<u8>)` blocks. Emitting threads never touch `opentelemetry`, never allocate `KeyValue` vectors, never construct `SpanContext`s, and never lock an exporter queue.
- **Uniform over `tracing` and direct emitters.** `OtlpProcessor<S>` implements `trace_lease::Processor<EventSlot<S>>` for any `S: trace_event::SiteDescriptor`. It therefore consumes both `TracingSite` (from `trace-capture`) and `&'static DirectSite` (from `trace-event`) identically.
- **Composable via `FanOut`.** Because `Reader::sweep_active` passes contiguous `&[EventSlot<S>]` and `&[u8]` slices to `Processor::on_batch`, `OtlpProcessor` composes inside `trace_lease::FanOut` right alongside `ArrowProcessor` and `MetricsProcessor` over the **exact same L1/L2-warm slice pass**:
  ```rust
  let proc = FanOut {
      first: ArrowProcessor::new(&known, 4096, write_to_lance),
      second: FanOut {
          first: MetricsProcessor::new("latency_us", Some("ok")),
          second: OtlpProcessor::new(otlp_cfg, exporter.clone()),
      },
  };
  ```
- **Workspace invariants.** `crates/otlp` inherits `edition = "2024"` and `[workspace.lints.rust] unsafe_code = "forbid"`. Its default feature set depends only on `trace-lease`, `trace-event`, and a lean HTTP/compression stack—**no `opentelemetry-sdk`, no `prost`, no `tonic`, and no `tokio` required** in the default build.

### 1.2 Small, Backward-Compatible Extension to `trace-event` (Optional)

Inspecting [`crates/event/src/lib.rs`](../../crates/event/src/lib.rs#L104-L109), `SiteDescriptor` currently exposes:

```rust
pub trait SiteDescriptor: Copy + Send + Sync + 'static {
    fn ptr_key(self) -> usize;
    fn target_name(self) -> (&'static str, &'static str);
    fn level_u8(self) -> u8;
    fn for_each_field(self, f: impl FnMut(usize, &'static str));
}
```

`TracingSite(pub &'static Metadata<'static>)` already holds `file() -> Option<&'static str>`, `line() -> Option<u32>`, and `module_path() -> Option<&'static str>` inside its static pointer at zero runtime cost on emitters, while `DirectSite` does not. To avoid downcasting or restricting `OtlpProcessor` to `TracingSite`, we can add one defaulted method to `SiteDescriptor` (zero breaking change):

```rust
pub trait SiteDescriptor: Copy + Send + Sync + 'static {
    // ...existing methods...
    #[inline]
    fn source_location(self) -> (Option<&'static str>, Option<u32>) {
        (None, None)
    }
}
```

`TracingSite::source_location` returns `(self.0.file(), self.0.line())`. Until or unless that method is added, `OtlpProcessor` still functions completely using `target_name()` and omits `code.filepath` / `code.lineno`.

---

## 2. End-to-End Pipeline Architecture

```mermaid
flowchart LR
    subgraph Emitters["Emitting Threads (Zero OTel Overhead)"]
        TL["TracingLayer (trace-capture)"]
        DS["DirectSite Emitters (trace-event)"]
    end

    subgraph Transport["trace-lease (boxcar::Vec + paired rtrb)"]
        POOL["Pool / ShardedPool (64B EventSlot + rtrb u8 spill)"]
    end

    subgraph Driver["trace-driver OS Thread(s) (ParkedWake ~3.8 us)"]
        READER["Reader::sweep_active / Cut::drain_all"]
        FAN["FanOut (cache-warm slice pass)"]
        ARROW["ArrowProcessor -> Lance/Parquet"]
        METRICS["MetricsProcessor (Plan::Skip)"]

        subgraph OTLP_PROC["OtlpProcessor (Pure CPU, Non-Blocking)"]
            PLAN["Lazy OtlpCallsitePlan (PtrMap + 2-slot MRU)"]
            SPANS["Bounded ActiveSpanTable (Open/Record/Enter/Exit/Close)"]
            ENC["Direct Protobuf Wire Encoder (BatchBuf pool)"]
        end
    end

    subgraph Export["OtlpExporter Worker Thread / Runtime"]
        Q["Bounded ExportQueue (DropNewest / DropOldest / Block)"]
        RET["Buffer Recycle Channel (Vec u8 reuse)"]
        COMP["Optional gzip / zstd + HTTP/gRPC Client + Retry/Backoff"]
    end

    COLLECTOR["OTLP Collector (/v1/traces, /v1/logs, /v1/metrics)"]

    TL -->|"try_emit / emit_blocking"| POOL
    DS -->|"try_emit / emit_blocking"| POOL
    POOL -->|"zero-copy &[EventSlot] + &[u8]"| READER
    READER --> FAN
    FAN --> ARROW
    FAN --> METRICS
    FAN --> PLAN
    PLAN -->|"Kind::Event fast path"| ENC
    PLAN -->|"Span lifecycle"| SPANS
    SPANS -->|"Completed / Evicted Span"| ENC
    ENC -->|"EncodedPayload + FlushAck"| Q
    Q --> COMP
    COMP -->|"Recycled Vec u8"| RET
    RET --> ENC
    COMP -->|"POST application/x-protobuf"| COLLECTOR
```

---

## 3. Lazy `OtlpCallsitePlan` Compilation

Following the proven pattern in [`ArrowProcessor`](../../crates/arrow/src/lib.rs#L323-L370) and [`MetricsProcessor`](../../crates/metrics/src/lib.rs#L81-L118), `OtlpProcessor` never inspects field names or metadata strings on the per-event hot path. Instead, it keys a fast pointer map (`PtrMap<usize>` using the Fibonacci hash `(addr as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32`) fronted by a 2-slot MRU cache (`mru0`, `mru1`) on `site.ptr_key()`.

On the **first** observation of a callsite `site: S`, a `#[cold]` compiler constructs an immutable `OtlpCallsitePlan`:

### 3.1 Level -> OTLP `SeverityNumber` Mapping

`SiteDescriptor::level_u8()` encodes `0=TRACE, 1=DEBUG, 2=INFO, 3=WARN, 4=ERROR` ([`crates/capture/src/lib.rs`](../../crates/capture/src/lib.rs#L52-L60)). `OtlpCallsitePlan` maps this once into the OTLP `LogRecord` severity pair and pre-encodes both protobuf fields (`field 2: severity_number` tag `0x10`, `field 3: severity_text` tag `0x1A`):

| `level_u8()` | `tracing::Level` | OTLP `SeverityNumber` | `severity_text` | Pre-encoded bytes (`severity_header`) |
|---:|---|---:|---|---|
| `0` | `TRACE` | `SEVERITY_NUMBER_TRACE` (`1`) | `"TRACE"` | `[0x10, 0x01, 0x1A, 0x05, b'T', b'R', b'A', b'C', b'E']` |
| `1` | `DEBUG` | `SEVERITY_NUMBER_DEBUG` (`5`) | `"DEBUG"` | `[0x10, 0x05, 0x1A, 0x05, b'D', b'E', b'B', b'U', b'G']` |
| `2` | `INFO` | `SEVERITY_NUMBER_INFO` (`9`) | `"INFO"` | `[0x10, 0x09, 0x1A, 0x04, b'I', b'N', b'F', b'O']` |
| `3` | `WARN` | `SEVERITY_NUMBER_WARN` (`13`) | `"WARN"` | `[0x10, 0x0D, 0x1A, 0x04, b'W', b'A', b'R', b'N']` |
| `4` | `ERROR` | `SEVERITY_NUMBER_ERROR` (`17`) | `"ERROR"` | `[0x10, 0x11, 0x1A, 0x05, b'E', b'R', b'R', b'O', b'R']` |
| other | unknown | `SEVERITY_NUMBER_UNSPECIFIED` (`0`) | `""` | `[]` |

Writing severity for every `LogRecord` becomes a single 8–9 byte `memcpy`.

### 3.2 Pre-Encoded Static Callsite Protobuf Fragments

Because `(target, name, file, line)` are static for the lifetime of the process, their OTLP `KeyValue` attributes are **invariant across every emission from that callsite**. Respecting [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md) (which warns that source file paths can disclose internal build layout and distinguishes legacy vs. stabilized SemConv keys), `OtlpCallsitePlan` pre-encodes static attributes once according to `CodeAttributesPolicy`:

- **SemConv version toggle (`SemConvVersion`):**
  - `Legacy` (widely expected by older backends/Jaeger/Datadog): `code.namespace` (from `target`), `code.filepath` (from `file`), `code.lineno` (from `line`).
  - `V1_29` (modern stabilized OTel SemConv per [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L33)): `code.namespace` (optional), `code.file.path`, `code.line.number`.
  - Per `otel-conventions0.gpt62s.md`, `target` is **never** falsely emitted as `code.function.name` or `service.name`.
- **Privacy default:** `include_source_location: false` by default (`code.filepath`/`code.file.path` and `code.lineno`/`code.line.number` are opt-in); `include_target_namespace: true` by default.
- **Three pre-tagged byte blobs** (because the outer protobuf field number for `repeated KeyValue attributes` differs per message):
  - `static_span_attrs: Box<[u8]>` — each `KeyValue` prefixed with field 9 tag (`0x4A`) for `Span.attributes`.
  - `static_log_attrs: Box<[u8]>` — each `KeyValue` prefixed with field 6 tag (`0x32`) for `LogRecord.attributes`.
  - `static_event_attrs: Box<[u8]>` — each `KeyValue` prefixed with field 3 tag (`0x1A`) for `Span.Event.attributes`.
  - `static_attr_count: u16` — used to account against `max_attributes_per_span` / `max_attributes_per_log`.
- **Default span/event name fragment:** `default_name: &'static str` (from `site.target_name().1`) plus pre-encoded `span_name_field: Box<[u8]>` (`[0x2A, varint(len), name...]`, `Span` field 5) and `event_name_field: Box<[u8]>` (`[0x12, varint(len), name...]`, `Span.Event` field 2).

### 3.3 Semantic Classification of `field.index()`

`site.for_each_field(|idx, name| ...)` builds a dense `fields: Box<[OtlpFieldRole]>` indexed directly by `ev.idx0`, `ev.idx1`, or spill `field_idx` (`u8`, `< 255`):

```rust
enum OtlpFieldRole {
    /// Standard OTLP attribute. `key_prefix` holds pre-encoded:
    ///   `[0x0A, varint(key.len()), key_utf8_bytes..., 0x12]`
    /// (i.e. `KeyValue.key` complete + `KeyValue.value` field tag).
    Attribute {
        key_prefix: Box<[u8]>,
        key_id: u16, // interned ID for O(1) dedup/overwrite within a span
    },

    // --- Span semantic overrides (tracing-opentelemetry conventions) ---
    OtelName,          // "otel.name" -> overrides Span.name (field 5)
    OtelKind,          // "otel.kind" -> maps "server"|"client"|"producer"|"consumer"|"internal" -> SpanKind
    OtelStatusCode,    // "otel.status_code" -> "OK"|"ERROR"|"UNSET" -> Status.code
    OtelStatusMessage, // "otel.status_message" -> Status.message

    // --- Distributed trace context injection ---
    TraceParent,       // "traceparent" -> W3C 00-<32hex>-<16hex>-<2hex>
    TraceState,        // "tracestate" -> Span.trace_state (field 3)
    TraceId,           // "trace_id" -> 16B binary or 32-char hex
    SpanId,            // "span_id" -> 8B binary or 16-char hex
    ParentSpanId,      // "parent_span_id" -> 8B binary or 16-char hex

    // --- LogRecord structural fields ---
    LogBody,           // "message" -> LogRecord.body (field 5) on Kind::Event; normal attr on Span if configured
    EventName,         // "event.name" -> LogRecord.event_name (field 12)

    // --- Explicit suppression (privacy denylist / skip list) ---
    Skip,
}
```

### 3.4 Fast-Path Plan Flags

Each `OtlpCallsitePlan` also caches compact bitflags:
- `has_context_fields: bool`: true only if the callsite declares any of `traceparent`, `tracestate`, `trace_id`, `span_id`, `parent_span_id`.
- `has_span_overrides: bool`: true only if it declares `otel.name`, `otel.kind`, `otel.status_code`, `otel.status_message`.
- `min_level_enabled: bool` / `signal_mask: u8`: allows `Plan::Skip`-style immediate rejection (~1–2 ns, just like `MetricsProcessor`) when a callsite is filtered out by level or target prefix for OTLP export.

---

## 4. Mapping the 64 B `EventSlot` Stream + Spill to OTLP Signals

### 4.1 Timestamp Normalization (`TimeBase`)

`trace-event` decouples event timestamping via [`Clock`](../../crates/event/src/clock.rs):
- `WallClock` emits **microseconds since Unix epoch**.
- `InstantClock` emits **monotonic nanoseconds since clock construction**.
- `NoClock` emits **`0`**.

OTLP wire messages strictly require `fixed64` **nanoseconds since Unix epoch**. `OtlpConfig` therefore takes an explicit `TimeBase`:

```rust
#[derive(Clone, Copy, Debug)]
pub enum TimeBase {
    /// Matches `trace_event::WallClock` (µs since Unix epoch). Uses checked_mul(1_000).
    WallMicros,
    /// Matches `trace_event::InstantClock` (monotonic ns from an epoch).
    /// Sample `(anchor_unix_ns, anchor_mono_ns)` once at startup alongside `InstantClock::new()`.
    MonotonicNanos {
        anchor_unix_ns: u64,
        anchor_mono_ns: u64,
    },
    /// Custom `Clock` already returning Unix epoch nanoseconds.
    UnixNanos,
    /// Matches `trace_event::NoClock`: leaves source timestamp 0 (or stamps collection time for observed_time).
    None,
}
```

`MonotonicNanos` is the **recommended production default** when paired with `InstantClock`:
1. `InstantClock::now()` is monotonic, so `end_time_unix_nano >= start_time_unix_nano` holds unconditionally even across NTP step adjustments.
2. Adding the startup anchor converts each monotonic timestamp into Unix nanoseconds in two integer instructions (`anchor_unix_ns.saturating_add(ts.saturating_sub(anchor_mono_ns))`).
3. For `WallMicros`, we perform checked `ts.checked_mul(1_000).unwrap_or(0)` and clamp `end_time = end_time.max(start_time)` on spans if wall clock regresses.

### 4.2 OTLP Traces (`ExportTraceServiceRequest`)

`tracing` models spans as a stream of lifecycle slots (`Open`, `Record`, `Enter`, `Exit`, `Event`, `Close`), whereas OTLP exports **completed `Span` records**. `OtlpProcessor` bridges this gap with a bounded, single-threaded `ActiveSpanTable` owned exclusively by the processor (zero locks).

#### 4.2.1 `EventSlot` Lifecycle Mapping

| `EventSlot.kind` | `stamp` | `related` | Action in `OtlpProcessor` |
|---|---|---|---|
| `Kind::Open` | `span_key` | `parent_key` (`0` if root) | Insert `ActiveSpan` (or merge into existing `PendingSpan` if cross-thread slots arrived early). Set `start_time_unix_nano`, `plan_idx`, initial `trace_id`/`span_id`/`parent_span_id`, default `name`, and encode initial inline + spill fields. |
| `Kind::Record` | event stamp | `subject_key` | Look up `subject_key` (creating a `PendingSpan` placeholder if not yet seen). Apply any `OtelName`/`OtelKind`/`OtelStatus*`/`TraceParent` overrides; append/update attribute buffer. |
| `Kind::Enter` | event stamp | `subject_key` | If `track_busy_time` is enabled: record `enter_ts` for `stamp_thread_idx(ev.stamp)` (per-thread stack/depth slot on `ActiveSpan`), increment `enter_count`. Otherwise **no-op** (0 ns!). |
| `Kind::Exit` | event stamp | `subject_key` | If `track_busy_time` is enabled: match `stamp_thread_idx(ev.stamp)`, accumulate `busy_ns += exit_ts.saturating_sub(enter_ts)` when depth returns to 0. Otherwise **no-op**. |
| `Kind::Event` | event stamp | `enclosing_span_key` (`0` if none) | Routed by `EventRouting` policy: (a) **Standalone `LogRecord`** (default — zero mutation to `ActiveSpan`, O(1) read of `trace_id`/`span_id`), (b) **Attached `Span.Event`** appended to `ActiveSpan.events_buf` (capped by `max_events_per_span`), or (c) **Both** (or error-level events attached as `exception` `Span.Event` + all events as `LogRecord`). |
| `Kind::Close` | event stamp | `subject_key` | Remove `subject_key` from `ActiveSpanTable`. Set `end_time_unix_nano`. If `track_busy_time`, emit `busy_ns` / `idle_ns` attributes. Finalize & append encoded protobuf `Span` directly into `SpanBatchBuf`, then release `ActiveSpan`'s scratch buffers back to a local free-list. |

> **Why `Kind::Enter`/`Kind::Exit` default to no-op:** Per [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L28), OTel `Span` has no native enter/exit primitive; `start_time`..`end_time` measures wall lifetime (`Open`..`Close`), and `Enter`/`Exit` can be high-frequency on Tokio async tasks. Making busy-time tracking opt-in (`track_busy_time: false` by default) keeps `Enter`/`Exit` essentially free in `OtlpProcessor`.

#### 4.2.2 `TraceId` (128-bit) and `SpanId` (64-bit) Derivation & W3C Context Injection

[`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L27) rightly warns against leaking raw process-local span keys or capture UUIDs directly as wire `TraceId`/`SpanContext` without clean semantics. `trace-otlp` enforces a crisp, spec-compliant identity model:

1. **Per-process entropy (`run_seed: [u8; 16]`):** At `OtlpProcessor` startup (shared across all shards in a `ShardedDriver`), initialize a 128-bit random `run_seed` (via `std::collections::hash_map::RandomState` / OS CSPRNG) so two processes or restarts never collide on the same collector.
2. **Deterministic `SpanId` (8 bytes, guaranteed non-zero):**
   - Given a local `span_key: u64` (`EventSlot.stamp` from `Kind::Open`, which packs `(origin_thread_idx << 48) | ordinal` and is strictly unique within a process lifetime):
   - Compute `span_id = splitmix64(span_key ^ run_seed_lo)` (forced non-zero: `if v == 0 { 1 } else { v }`).
   - **Key benefit:** Any child event or cross-shard span referencing `related = parent_key` can derive the exact 8-byte `parent_span_id` **deterministically in 3 CPU instructions without needing to look up the parent**, even if the parent was already closed, evicted, or lives on another shard!
3. **Root `TraceId` (16 bytes, guaranteed non-zero):**
   - If a span has an explicit W3C `traceparent` (`00-{32hex}-{16hex}-{2hex}`) or explicit `trace_id` field (recorded on `Open` or `Record`), parse and adopt the incoming 16-byte `trace_id`, 8-byte `parent_span_id` (if `traceparent` or `parent_span_id` present), and `trace_flags` (`sampled` bit).
   - Else if `related != 0` and `related` is found in `ActiveSpanTable`, inherit the parent's `trace_id` and `trace_flags` (and `parent_span_id = derive_span_id(related)`).
   - Else (root span, or parent missing/evicted): derive `trace_id = [mix64(span_key ^ run_seed_lo), mix64(span_key.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ run_seed_hi)]` (forced non-zero).
4. **Late `traceparent` on `Kind::Record`:** In Rust services using `tracing`, incoming HTTP middleware often creates a span (`info_span!("http_request", traceparent = Empty)`) and fills `span.record("traceparent", header)` one line later. Because `ActiveSpan` isn't encoded into `SpanBatchBuf` until `Kind::Close`, updating `ActiveSpan.trace_id` and `ActiveSpan.parent_span_id` on `Kind::Record` works seamlessly for the span itself! (Child spans opened *after* that `Record` automatically inherit the updated `trace_id`; trade-offs for children opened *before* `Record` are discussed in §7.1.)

#### 4.2.3 Cross-Thread Span Ordering & Reordering Tolerance

Within a single `Pool<EventSlot<S>>`, `trace-lease` guarantees strict per-`Cursor` (per-OS-thread) FIFO ordering, **not** global cross-thread causal ordering. When a Tokio task opens a span on Thread A (`Open`, `stamp = S`), migrates to Thread B, records a field (`Record`, `related = S`), and closes on Thread B (`Close`, `related = S`), `Reader::sweep_active` can visit Thread B's block slightly before Thread A's block:

- **Placeholder (`PendingSpan`) merge:** If `Record`, `Enter`, `Exit`, or `Close` arrives for a `subject_key` not in `ActiveSpanTable`:
  - Insert a lightweight `PendingSpan` entry storing any recorded attributes/overrides, `close_ts: Option<u64>`, and `first_seen_tick`.
  - When `Kind::Open` arrives a few microseconds later on Thread A's slice, it finds the `PendingSpan`, attaches `start_time_unix_nano`, `plan_idx`, `parent_key`, and—if `close_ts` was already recorded—**immediately finalizes and emits the complete `Span`**!
  - If `Kind::Open` was genuinely lost (e.g., dropped under `DeliveryPolicy::Observability`), the `PendingSpan` expires after `orphan_grace_window` (e.g. 2 seconds) and is either dropped or emitted as a partial span with `otel.span.orphan = true` (configurable).

#### 4.2.4 Bounded Active-Span Table & Eviction Policy

An unbounded `HashMap<u64, ActiveSpan>` is an OOM vector under leaked spans, dropped `Kind::Close` slots, or long-lived background tasks (e.g., a root server span open for 30 days). `ActiveSpanTable` enforces strict memory bounds:

- **Hard entry cap (`max_active_spans`, default `16_384`):** Backed by a flat slab (`Vec<Option<ActiveSpan>>` + intrusive doubly-linked LRU indices or generational ring) plus `HashMap<u64, u32>` index, so steady-state inserts/removals do **zero heap allocations** (recycled `attrs_buf: Vec<u8>` and `events_buf: Vec<u8>` pools capped at `max_cached_buf_bytes`).
- **Idle/TTL expiration (`max_span_lifetime`, default `5 min`; `orphan_grace_window`, default `2 s`):** Checked lazily on a small stride (e.g., 64 entries per sweep or on a 1 s timer tick inside `on_batch` / `on_flush`) so expiration never causes latency spikes.
- **Eviction action (`EvictionPolicy`):**
  - `DropAndCount` (default for observability): discard evicted entry, increment `OtlpStats::evicted_spans`.
  - `FlushIncomplete`: emit a `Span` with `end_time_unix_nano = last_seen_ts` and attribute `tracing_lance.span.incomplete = true`, then evict.
- **Attribute deduplication & caps:** Per OTel spec, a `Span` attribute collection has unique keys, and caps (`max_attributes_per_span = 128`, `max_events_per_span = 128`, `max_attr_value_len = 4096`) must report `dropped_attributes_count` / `dropped_events_count`. Because `Kind::Record` can overwrite an attribute recorded in `Kind::Open` (e.g., `http.response.status_code = Empty` -> `200`), `ActiveSpan` maintains a compact `SmallVec` / `Vec<(u16 /* key_id */, Range<u32>)>` index into its flat `attrs_buf: Vec<u8>`. On duplicate `key_id`, the new value replaces the previous range entry (last-write-wins) with zero `HashMap` per span.

### 4.3 OTLP Logs (`ExportLogsServiceRequest`) — Zero-State Fast Path

`Kind::Event` records stream directly into a pre-allocated `LogBatchBuf: Vec<u8>` without allocating per-event structs:

1. **Plan lookup:** `plan_idx = self.plan_idx_for(ev.site)` (2-slot MRU hit -> ~1–2 ns). If `plan.skip_logs`, skip `ev.spill_bytes` and continue.
2. **Trace correlation (optional, O(1)):** If `ev.related != 0`:
   - Look up `ev.related` in `ActiveSpanTable` (if Traces or lightweight `TraceContextCache` is enabled) to grab `(trace_id: [u8; 16], span_id: [u8; 8], trace_flags: u32)`.
   - If not found (e.g., `LogOnly` mode with no span table), omit `trace_id` or emit only deterministic `span_id = derive_span_id(ev.related)` depending on config (note: OTel collectors accept `LogRecord` with both `trace_id` and `span_id` empty, and require valid 16B `trace_id` whenever `span_id` is set—so if `trace_id` is unknown, omit both to stay 100% spec-valid!).
3. **Timestamps (per [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L26)):**
   - Write converted `ev.timestamp` into `LogRecord.observed_time_unix_nano` (field 11, tag `0x59`).
   - Leave `LogRecord.time_unix_nano` (field 1, tag `0x09`) unset (`0`) by default unless `populate_log_time_unix_nano: true` is configured (many OTLP log UIs like Grafana Loki / Datadog sort by `time_unix_nano` with fallback to `observed_time_unix_nano`, so exposing a clear boolean knob—defaulting to setting both or `observed_time_unix_nano` with documented semantics—is essential).
4. **Severity & static attributes:**
   - `memcpy` `plan.severity_header` (`field 2` + `field 3`).
   - `memcpy` `plan.static_log_attrs` (e.g., `code.namespace`, optional `code.file.path`/`code.line.number`).
5. **Fields -> `body`, `event_name`, and `attributes`:**
   - Iterate `ev.count` inline scalars (`idx0`/`idx1`) and `decode_spill_fields(spill_slice, ...)`:
     - `OtlpFieldRole::LogBody` (`"message"`): write `LogRecord.body` (field 5, tag `0x2A`) directly as `AnyValue`.
     - `OtlpFieldRole::EventName` (`"event.name"`): write `LogRecord.event_name` (field 12, tag `0x62`).
     - `OtlpFieldRole::Attribute { key_prefix, .. }`: write `LogRecord.attributes` (field 6, tag `0x32`) directly using `key_prefix` (see §5.1).
     - `OtlpFieldRole::TraceParent` / `TraceId` / `SpanId` (when explicitly attached to a log event): override `trace_id`/`span_id` on this `LogRecord`.
6. **Batch seal:** When `log_batch.count >= max_export_batch_size` or `log_batch.buf.len() >= max_batch_bytes` or `max_batch_delay` elapses, wrap the encoded `repeated LogRecord` bytes in the pre-encoded `ExportLogsServiceRequest` -> `ResourceLogs` -> `ScopeLogs` envelope and push onto `ExportQueue`.

In **`LogOnly` mode** (`signals.traces = false`, `signals.logs = true`), `ActiveSpanTable` is completely disabled—memory footprint is strictly O(batch size + callsite count), and `OtlpProcessor` sustains tens of millions of `LogRecord`s/sec per core.

### 4.4 OTLP Metrics (`ExportMetricsServiceRequest`, Optional)

When `signals.metrics` is enabled, `OtlpProcessor` can fold metric observations in-place using the exact same `Plan::Skip` / `Plan::Observe` technique proven in [`crates/metrics/src/lib.rs`](../../crates/metrics/src/lib.rs):

- **Explicit metric rules (`MetricRule`):** Match `(target_prefix, field_name)` into:
  - `Sum` (monotonic counter or up-down counter, `i64` / `f64`),
  - `Gauge` (last value, `i64` / `f64`),
  - `Histogram` (explicit bucket boundaries, e.g., latency in µs/ms/ns, storing `[u64; N]` bucket counts + `sum`, `min`, `max`, `count`).
- **Optional span-derived RED metrics:** Automatically fold every `Kind::Close` into `tracing.span.duration` (histogram) and `tracing.span.count` (sum by `callsite` + `status_code`), with zero extra capture work.
- **Cardinality cap:** Bounded `max_metric_series` (default `2_048`) keyed by `(rule_id, bounded_label_tuple)` with an overflow bucket (`__overflow__ = true`) to guarantee fixed RAM.
- **Periodic flush:** On `metric_export_interval` (e.g. `10 s`) or `Processor::on_flush()`, encode accumulated series into `ExportMetricsServiceRequest` (`ResourceMetrics` -> `ScopeMetrics` -> `Metric`) with configurable `AggregationTemporality` (`Delta` or `Cumulative`) and push onto `ExportQueue`.

---

## 5. Direct Protobuf Wire Encoding vs. `prost` / `opentelemetry-proto` & Transport

### 5.1 Zero-Backpatch Direct Protobuf Encoding with Pre-Encoded `key_prefix`

A standard `opentelemetry-proto` pipeline allocates, for **every single event**, a `Span` or `LogRecord` struct containing a `Vec<KeyValue>`, each with a heap-allocated `String` for `key` and another `String`/`Vec<u8>` for `AnyValue`, then traverses the whole tree twice (`encoded_len()` + `encode()`) via `prost`.

Because `OtlpCallsitePlan` already knows every field's static UTF-8 key and `EventSlot` + `rtrb<u8>` spill already carry every value's exact length, **a hand-encoded OTLP v1 protobuf writer can encode every `KeyValue` in a single forward pass with zero heap allocations and zero backpatching**:

Consider `opentelemetry.proto.common.v1.KeyValue`:
```protobuf
message KeyValue {
  string key = 1;       // tag 0x0A
  AnyValue value = 2;   // tag 0x12
}
message AnyValue {
  oneof value {
    string string_value = 1; // tag 0x0A (wire type 2: length-delimited)
    bool   bool_value   = 2; // tag 0x10 (wire type 0: varint)
    int64  int_value    = 3; // tag 0x18 (wire type 0: varint)
    double double_value = 4; // tag 0x21 (wire type 1: 64-bit LE)
    bytes  bytes_value  = 7; // tag 0x3A (wire type 2: length-delimited)
  }
}
```

In `OtlpCallsitePlan`, each attribute field pre-computes:
```rust
// key_prefix = [0x0A, varint(key.len()), key_bytes..., 0x12]
```

Now look at how each `ScalarTag` / `SpillTag` writes a complete outer `repeated KeyValue` field (`outer_tag = 0x4A` for `Span.attributes`, `0x32` for `LogRecord.attributes`, `0x1A` for `Span.Event.attributes`) straight into `buf: &mut Vec<u8>`:

- **`Bool(b)`:** `AnyValue` is always 2 bytes `[0x10, b as u8]`, so `anyval_len = 2` (1 byte).
  - `kv_len = key_prefix.len() + 3` -> emit `[outer_tag, varint(kv_len), key_prefix..., 0x02, 0x10, b as u8]`.
- **`F64(bits)`:** `AnyValue` is always 9 bytes `[0x21, bits.to_le_bytes()...]`, so `anyval_len = 9` (1 byte).
  - `kv_len = key_prefix.len() + 10` -> emit `[outer_tag, varint(kv_len), key_prefix..., 0x09, 0x21, le_bytes...]`.
- **`I64(v)`:** `vlen = varint_len_u64(v as u64)` (computed via `leading_zeros` in 2 instructions; note protobuf `int64` uses standard two's-complement 64-bit varint, **not** zigzag `sint64`). `anyval_len = 1 + vlen` (always `<= 11`, so 1-byte length prefix).
  - `kv_len = key_prefix.len() + 1 + anyval_len` -> emit `[outer_tag, varint(kv_len), key_prefix..., anyval_len as u8, 0x18, varint(v as u64)...]`.
- **`U64(v)`:** OTLP `AnyValue` has `int64`, not `uint64`!
  - If `v <= i64::MAX as u64`: encode identically to `I64(v as i64)` (exact integer fidelity).
  - If `v > i64::MAX as u64`: format decimal into a tiny stack `[u8; 20]` buffer and emit as `string_value` (`0x0A`) so large unsigned IDs/counters never silently wrap negative. (Configurable via `U64OverflowPolicy::AsString | SaturateI64 | BitcastI64`.)
- **`Utf8(bytes)` / `Bytes(bytes)`:** `len = bytes.len()` is already known from the spill frame header (`u16`).
  - `val_tag = 0x0A` (`Utf8`, after UTF-8 check or lossy fallback) or `0x3A` (`Bytes`).
  - `anyval_len = 1 + varint_len(len) + len`.
  - `kv_len = key_prefix.len() + varint_len(anyval_len) + anyval_len`.
  - Emit `[outer_tag, varint(kv_len), key_prefix..., varint(anyval_len), val_tag, varint(len), bytes...]`.

**Envelope framing without copying the payload twice:**
For `LogRecord` / `Span` messages themselves, each item's body is encoded into a reusable per-processor `item_scratch: Vec<u8>`, then appended to `batch_buf` with `[item_tag, varint(item_scratch.len()), item_scratch...]`. When sealing a batch, the `Export*ServiceRequest` -> `Resource*` -> `Scope*` outer headers (~40–120 bytes total, using pre-encoded `resource_bytes` and `scope_bytes`) are written into a tiny stack header `[u8; 256]`—or reserved in a fixed-size `HEADROOM = 64` prefix of `batch_buf` and finalized in-place—so the entire `Export*ServiceRequest` is contiguous and ready to pass straight to HTTP or `zstd`/`gzip` with **zero re-serialization**.

### 5.2 Comparison: Hand-Encoded Wire Writer vs. `opentelemetry-proto` (`prost`)

| Dimension | Hand-Encoded OTLP v1 Wire Writer | `opentelemetry-proto` + `prost` Structs |
|---|---|---|
| **Heap allocations per event** | **0** (steady-state with recycled `BatchBuf`) | **4–15+ allocs/event** (`Vec<KeyValue>`, `String` per key & string val, `Vec<u8>` for `trace_id`/`span_id`) |
| **CPU cost (estimated, 1 core)** | **~60–150 ns/log**, **~180–400 ns/span** | **~800–2,500 ns/log/span** (struct build + 2-pass `prost` size+encode + drop) |
| **Compile time & dependency graph** | **Zero proc-macros**, ~450 LOC pure safe Rust (`#![forbid(unsafe_code)]`) | Pulls `prost`, `prost-derive`, `opentelemetry-proto` (+ `tonic`/`h2`/`tokio` if gRPC feature) |
| **Wire correctness risk** | Medium if untested (field numbers, varint sign extension for negative `i64`, `fixed64` LE) | Low (generated from `.proto`) |
| **Mitigation / Verification** | **Test against `opentelemetry-proto` in `[dev-dependencies]`**: decode every emitted wire payload with `prost::Message::decode` in unit & fuzz tests! | N/A |

**Verdict:** Implement the **hand-encoded OTLP v1 wire writer** as the sole production encoder (matching the `#![forbid(unsafe_code)]`, zero-alloc ethos of `trace-arrow` and `trace-metrics`), and lock down 100% wire fidelity by adding `opentelemetry-proto` + `prost` strictly under `[dev-dependencies]` for round-trip decoding tests and property/fuzz testing.

### 5.3 Transport: OTLP/HTTP (`application/x-protobuf`) vs. OTLP/gRPC

| Dimension | OTLP/HTTP (`application/x-protobuf`) — **Default** | OTLP/gRPC (`tonic`) — **Optional Feature (`grpc`)** |
|---|---|---|
| **Endpoints** | `POST {endpoint}/v1/traces`, `/v1/logs`, `/v1/metrics` | `TraceService/Export`, `LogsService/Export`, `MetricsService/Export` |
| **Dependencies** | Minimal blocking HTTP/1.1 keep-alive client (e.g., `ureq` + `rustls`, or `hyper` if async) — **no Tokio runtime required!** | Requires `tokio` + `tonic` + `h2` + `tower` |
| **Compression** | `Content-Encoding: gzip` (`flate2`) or `zstd` (`zstd` / `ruzstd`), optional per config | gRPC `grpc-encoding: gzip` / `zstd` |
| **Retry semantics** | Standard HTTP `429`/`502`/`503`/`504` + `Retry-After` header | gRPC status codes (`UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `DEADLINE_EXCEEDED`) + `RetryInfo` trailer |
| **Collector & proxy support** | Universal (OTel Collector, Jaeger, Tempo, Honeycomb, Datadog, Grafana Cloud, AWS/GCP proxies, HTTP/1.1 load balancers) | Requires HTTP/2-capable L7 load balancers |
| **Throughput** | Single keep-alive connection sustains 100–500 MB/s compressed (~1–5 M spans/s) | Higher concurrency via HTTP/2 stream multiplexing across high-RTT links |

**Verdict:** Ship **OTLP/HTTP (`application/x-protobuf`)** as the default transport on a dedicated blocking OS exporter thread (matching `trace-driver`'s zero-Tokio-dependency design). Offer `feature = "grpc"` later as a thin `Transport` trait implementation that passes the exact same pre-encoded `Export*ServiceRequest` protobuf bytes directly as raw gRPC frames (without re-decoding into `prost` structs!).

---

## 6. Decoupling `Processor::on_batch` from Network I/O

### 6.1 Never Perform I/O Inside `Processor::on_batch`

`trace-driver` invokes `Processor::on_batch` synchronously inside the `Reader::sweep_active` loop ([`crates/driver/src/lib.rs`](../../crates/driver/src/lib.rs#L177)). If `on_batch` stalled for 200 ms on a collector TCP handshake or 503 backoff:
- Leased `rtrb` blocks would stop retiring.
- Under `DeliveryPolicy::Observability`, emitters would hit `Refusal::NoGrant` and drop events across **all** `FanOut` sibling processors (`ArrowProcessor`, `MetricsProcessor`) too!
- Under `DeliveryPolicy::Authoritative`, emitting threads would block on `credit_cv`.

`trace-otlp` therefore splits into two cleanly isolated halves:

1. **`OtlpProcessor<S>` (lives on the `trace-driver` thread):** Pure CPU, bounded-time, never blocks on network. Encodes completed spans/logs/metrics into `BatchBuf`s and submits `EncodedPayload`s to a bounded channel (`ExportQueue`).
2. **`OtlpExporter` (owns a dedicated exporter OS thread, shareable via `Arc` across shards):** Drains `ExportQueue`, compresses, sends HTTP/gRPC requests with retry/backoff, checks `partial_success`, recycles the `Vec<u8>` buffer back to `OtlpProcessor`, and fulfills flush barriers.

### 6.2 Bounded Export Queue & Overload Behavior

```rust
pub struct EncodedPayload {
    pub signal: SignalKind, // Traces | Logs | Metrics
    pub bytes: Vec<u8>,     // complete Export*ServiceRequest protobuf
    pub item_count: u32,
    pub flush_ack: Option<Arc<FlushBarrier>>,
}
```

When `ExportQueue` (default capacity: `64` batches or `32 MiB` total queued bytes) is full, behavior is controlled by `QueueFullPolicy`:

| Policy | Behavior when `ExportQueue` is full | Best paired with |
|---|---|---|
| **`DropNewest`** *(default)* | Drop the newly sealed batch, recycle its `Vec<u8>` immediately, increment `OtlpStats::dropped_batches` and `dropped_items`. `on_batch` never stalls. | `DeliveryPolicy::Observability` & `FanOut` with `ArrowProcessor` |
| **`DropOldest`** | Pop and recycle the oldest queued batch from a ring-backed `Mutex<VecDeque<EncodedPayload>>`, push the fresher batch. Prioritizes recent telemetry during collector outages. | Live dashboards / incident debugging |
| **`Block`** | Block the driver thread on a condvar until the exporter frees a slot (or shutdown triggers). Propagates backpressure into `trace-lease::Pool::emit_blocking`. | `DeliveryPolicy::Authoritative` / integration tests requiring zero drops |

### 6.3 Finite `Cut` Flush Barriers (`on_flush`) & Graceful Shutdown

Recall how [`DriverHandle::flush()`](../../crates/driver/src/lib.rs#L215-L221) works:
1. `Reader::cut()` snapshots `owed = rx.slots()` across all leased blocks.
2. `Cut::drain_all()` drains those exact rows through `Processor::on_batch`, then calls **`Processor::on_flush()`**.
3. `DriverHandle::flush()` returns to the caller only **after** `on_flush()` returns.

`OtlpProcessor::on_flush()` seals any non-empty partial `SpanBatchBuf`, `LogBatchBuf`, and (optionally) `MetricBatchBuf`, attaches a `FlushBarrier` (`Mutex<bool>` + `Condvar` + `AtomicUsize` remaining) to the last enqueued payload (or a zero-item `Control::Barrier` sentinel if all buffers were empty), and obeys `FlushMode`:

- **`FlushMode::EnqueueOnly`:** Enqueues partial batches (non-blocking under `DropNewest`/`DropOldest`) and returns immediately. Keeps `driver.flush()` sub-millisecond when `OtlpProcessor` is in a `FanOut` behind an authoritative Lance/Arrow sink whose flush shouldn't wait on remote HTTP!
- **`FlushMode::WaitDelivered { timeout: Duration }`:** Blocks inside `on_flush()` until the `OtlpExporter` confirms HTTP 2xx delivery (or terminal error/timeout) for every batch enqueued up to this cut. Ideal for `DriverHandle::shutdown()`, serverless/CLI exit, and integration tests.

On `DriverHandle::shutdown()`, `OtlpProcessor` optionally flushes any still-open spans in `ActiveSpanTable` (if `flush_open_spans_on_shutdown: true`, marking them incomplete) before running `on_flush()`.

### 6.4 Retry, Backoff, and Partial Success Handling

Inside the `OtlpExporter` worker thread, each `EncodedPayload` follows the OTLP/HTTP specification:

1. **Retryable failures:** Network/DNS/TLS errors, HTTP `429 Too Many Requests`, `502 Bad Gateway`, `503 Service Unavailable`, `504 Gateway Timeout`.
   - Exponential backoff: `initial_backoff` (e.g. `100 ms`) × 2^attempt up to `max_backoff` (`10 s`), with full jitter (`[0.5x, 1.0x]`), capped at `max_retries` (default `5`) or `max_retry_elapsed` (`30 s`).
   - If the server returns a `Retry-After` header (delta seconds), honor `retry_after.min(max_backoff)`.
2. **Non-retryable failures:** HTTP `400 Bad Request`, `401`, `403`, `404`, `413 Payload Too Large`, `415`. Drop immediately (never retry), increment `OtlpStats::permanent_export_errors`, and record the last status code for diagnostics.
3. **Partial success (HTTP 200 with `Export*ServiceResponse`):** Decode the small response protobuf (only 2 fields: `partial_success.rejected_*` varint and `error_message` string). Do **not** retry per OTLP spec; increment `OtlpStats::rejected_items` by `rejected_*`.
4. **Self-instrumentation loop guard:** Any HTTP/TLS crate (`ureq`, `rustls`, `hyper`) may itself emit `tracing` events. The `OtlpExporter` worker thread wraps its entire loop in `tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::new(), || ...)` so exporter network chatter can **never** recurse back into `TracingLayer` and amplify a collector outage!

### 6.5 Multi-Shard Export (`ShardedDriver`)

When running `K` parallel consumer threads via [`ShardedPool`](../../crates/lease/src/lib.rs#L978) + [`ShardedDriver`](../../crates/driver/src/lib.rs#L233):

- **Shared exporter, independent encoders:** Construct one `Arc<OtlpExporter>` (or `M` exporter threads behind a shared queue) and spawn `K` `OtlpProcessor` shards via `ShardedDriver::spawn(readers, |shard_idx| OtlpProcessor::for_shard(shard_idx, cfg.clone(), exporter.clone()), ...)`. Each shard compiles its own `OtlpCallsitePlan` table and encodes protobuf buffers in parallel with **zero lock contention**.
- **Logs & Metrics:** 100% shard-local. Logs stream straight to `exporter`; metrics either export per-shard (tagged or aggregated by collector) or merge via `ShardedDriver::shutdown_all()`.
- **Cross-shard Spans (`origin_thread` routing):** Because `ShardedPool::current_thread_shard()` pins each OS thread to a stable shard, synchronous spans stay 100% shard-local. However, an async span opened on Thread A (Shard 0) and closed on Thread B (Shard 1) splits across shards!
  - Recall that [`EventSlot.stamp`](../../crates/event/src/lib.rs#L69-L71) embeds `origin_thread = stamp_thread_idx(stamp)` in its top 16 bits, and `Record`/`Enter`/`Exit`/`Close` carry `related = span_key`. Thus **`stamp_thread_idx(ev.related)` immediately identifies the originating thread**!
  - **Mode A (Single-shard Traces — simplest default):** For workloads under ~5 M events/s (already 10–100× typical OTLP collector ingest limits), run a single `Pool` + `DriverHandle` for `OtlpProcessor` (or fan out only Logs/Arrow across shards). Zero cross-shard span splits exist.
  - **Mode B (Sharded Traces with `origin_thread` handoff):** Each shard registers `(origin_thread_idx -> shard_idx)` in a tiny lock-free `[AtomicU16; 65536]` table (128 KiB, written once on first `Open` seen from each thread). When Shard `j` sees a `Record`/`Close` whose `owner_shard(stamp_thread_idx(ev.related)) != j`, it forwards a compact `SpanFragment` (timestamp + already-encoded attribute bytes + overrides) to Shard `owner`'s cross-shard inbox (drained at the start of each `on_batch` / `on_flush`). Non-migrating spans pay **one L1 cache read (`owner_table[tid] == self.shard_idx`)** and zero cross-shard traffic!

---

## 7. Concrete Rust API Sketch

```rust
// crates/otlp/src/lib.rs — public API sketch (#![forbid(unsafe_code)])

use std::{sync::Arc, time::Duration};
use trace_event::{EventSlot, SiteDescriptor};
use trace_lease::Processor;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalKind {
    Traces,
    Logs,
    Metrics,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SemConvVersion {
    /// code.namespace, code.filepath, code.lineno
    Legacy,
    /// code.namespace, code.file.path, code.line.number
    V1_29,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeBase {
    WallMicros,
    MonotonicNanos { anchor_unix_ns: u64, anchor_mono_ns: u64 },
    UnixNanos,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventRouting {
    /// Emit Kind::Event as OTLP LogRecord only (fastest, zero span mutation).
    LogsOnly,
    /// Attach enclosed Kind::Event as Span.Event; emit unenclosed events as LogRecord.
    SpanEventsForEnclosed,
    /// Emit all Kind::Event as LogRecord AND attach ERROR-level enclosed events to Span.Event.
    LogsAndErrorSpanEvents,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueFullPolicy {
    DropNewest,
    DropOldest,
    Block,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushMode {
    /// Seal and enqueue partial batches without waiting on HTTP/gRPC completion.
    EnqueueOnly,
    /// Wait up to `timeout` for exporter confirmation of all batches up to the Cut.
    WaitDelivered { timeout: Duration },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Zstd,
}

#[derive(Clone, Debug)]
pub struct ResourceConfig {
    pub service_name: String,
    pub service_namespace: Option<String>,
    pub service_version: Option<String>,
    pub service_instance_id: Option<String>,
    pub include_process_pid: bool,
    pub extra_attributes: Vec<(String, ResourceValue)>,
}

#[derive(Clone, Debug)]
pub enum ResourceValue {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

#[derive(Clone, Debug)]
pub struct SpanTableConfig {
    pub max_active_spans: usize,          // default: 16_384
    pub max_span_lifetime: Duration,      // default: 300s
    pub orphan_grace_window: Duration,    // default: 2s
    pub max_attributes_per_span: u16,     // default: 128
    pub max_events_per_span: u16,         // default: 128
    pub max_attr_value_bytes: usize,      // default: 4096
    pub track_busy_time: bool,            // default: false
    pub flush_incomplete_on_evict: bool,  // default: false
    pub flush_open_on_shutdown: bool,     // default: false
}

#[derive(Clone, Debug)]
pub struct BatchConfig {
    pub max_export_batch_size: usize,     // default: 512 spans / 1024 logs
    pub max_batch_bytes: usize,           // default: 512 KiB uncompressed
    pub max_batch_delay: Duration,        // default: 200 ms
}

#[derive(Clone, Debug)]
pub struct TransportConfig {
    pub endpoint: String,                 // e.g. "http://127.0.0.1:4318"
    pub headers: Vec<(String, String)>,   // e.g. Authorization / x-honeycomb-team
    pub compression: Compression,         // default: Compression::Gzip
    pub connect_timeout: Duration,        // default: 2s
    pub request_timeout: Duration,        // default: 10s
    pub queue_capacity_batches: usize,    // default: 64
    pub queue_capacity_bytes: usize,      // default: 32 MiB
    pub queue_full_policy: QueueFullPolicy,
    pub flush_mode: FlushMode,
    pub max_retries: u32,                 // default: 5
    pub initial_backoff: Duration,        // default: 100 ms
    pub max_backoff: Duration,            // default: 10s
}

#[derive(Clone, Debug)]
pub struct OtlpConfig {
    pub resource: ResourceConfig,
    pub time_base: TimeBase,
    pub semconv: SemConvVersion,
    pub include_source_location: bool,    // default: false (privacy)
    pub include_target_namespace: bool,   // default: true
    pub enable_traces: bool,              // default: true
    pub enable_logs: bool,                // default: true
    pub enable_metrics: bool,             // default: false
    pub event_routing: EventRouting,      // default: LogsOnly
    pub populate_log_time_unix_nano: bool,// default: false (sets observed_time_unix_nano)
    pub span_table: SpanTableConfig,
    pub batch: BatchConfig,
    pub transport: TransportConfig,
    pub redacted_fields: Vec<&'static str>,
}

/// Atomic observability counters exposed to the host application.
#[derive(Default, Debug)]
pub struct OtlpStats {
    pub exported_spans: AtomicU64,
    pub exported_logs: AtomicU64,
    pub exported_metric_points: AtomicU64,
    pub exported_batches: AtomicU64,
    pub exported_bytes_wire: AtomicU64,
    pub dropped_batches_queue_full: AtomicU64,
    pub dropped_items_queue_full: AtomicU64,
    pub evicted_active_spans: AtomicU64,
    pub orphaned_span_fragments: AtomicU64,
    pub rejected_items_collector: AtomicU64,
    pub retryable_export_errors: AtomicU64,
    pub permanent_export_errors: AtomicU64,
}

/// Shared handle to the background OTLP network exporter thread.
pub struct OtlpExporter { /* bounded queue sender, buffer recycler, stats, worker thread */ }

impl OtlpExporter {
    pub fn spawn(config: TransportConfig) -> Result<Arc<Self>, ExportError>;
    pub fn stats(&self) -> Arc<OtlpStats>;
    /// Drain queued payloads and join the background HTTP/gRPC worker thread.
    pub fn shutdown(self: Arc<Self>, timeout: Duration) -> Result<(), ExportError>;
}

/// Pure-CPU `trace_lease::Processor<EventSlot<S>>` compiling lazy `OtlpCallsitePlan`s
/// and encoding OTLP protobuf batches directly onto `OtlpExporter`.
pub struct OtlpProcessor<S: SiteDescriptor> { /* plans, mru, span_table, batch_bufs, exporter */ }

impl<S: SiteDescriptor> OtlpProcessor<S> {
    pub fn new(config: OtlpConfig, exporter: Arc<OtlpExporter>) -> Self;
    pub fn stats(&self) -> &Arc<OtlpStats>;
    /// Trigger time-based flush of partial batches / periodic metrics (also called internally).
    pub fn poll_deadlines(&mut self);
}

impl<S: SiteDescriptor> Processor<EventSlot<S>> for OtlpProcessor<S> {
    fn on_batch(&mut self, items: &[EventSlot<S>], spill_bytes: &[u8]);
    fn on_flush(&mut self);
}
```

### 7.1 Wiring Example: `FanOut` with `ArrowProcessor`, `MetricsProcessor`, and `OtlpProcessor`

```rust
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingLayer, TracingSite};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{EventSlot, InstantClock};
use trace_lease::{Config, FanOut, pool};
use trace_metrics::MetricsProcessor;
use trace_otlp::{OtlpConfig, OtlpExporter, OtlpProcessor, TimeBase};

let clock = InstantClock::new();
let anchor_unix_ns = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
let anchor_mono_ns = clock.now();

let (pool, reader) = pool::<EventSlot<TracingSite>>(Config::growable(16, 128, 1024, 64 * 1024));

let otlp_cfg = OtlpConfig::builder("orders-api")
    .endpoint("http://127.0.0.1:4318")
    .time_base(TimeBase::MonotonicNanos { anchor_unix_ns, anchor_mono_ns })
    .build();
let exporter = OtlpExporter::spawn(otlp_cfg.transport.clone())?;

let processor = FanOut {
    first: ArrowProcessor::new(&[KnownKey::u64("latency_us")], 4096, |batch| {
        // write RecordBatch to Lance MemWAL / Parquet
        let _ = batch;
    }),
    second: FanOut {
        first: MetricsProcessor::new("latency_us", Some("ok")),
        second: OtlpProcessor::new(otlp_cfg, exporter.clone()),
    },
};

let driver = DriverHandle::spawn(reader, processor, ParkedWake::default(), 512);
let layer = TracingLayer::single(pool, clock, DeliveryPolicy::Observability, false);

// ... install `layer` into tracing_subscriber::Registry ...

// Finite flush barrier drains all committed rows through Arrow + Metrics + OTLP:
driver.flush();
let _finished = driver.shutdown();
exporter.shutdown(Duration::from_secs(5))?;
```

---

## 8. Open Trade-Offs & Design Questions

### 8.1 `TraceId` Propagation Across Async & Distributed Boundaries
Because `trace-capture` deliberately avoids storing an `opentelemetry::Context` or 128-bit `TraceId` inside `tracing_subscriber::Registry` span extensions:
- **Inbound propagation** works cleanly with zero capture changes: HTTP/gRPC server middleware records `traceparent` (or `trace_id` + `parent_span_id`) as a normal `tracing` span field, and `OtlpProcessor` parses it on the driver thread.
- **Outbound propagation** (injecting a W3C `traceparent` header into outgoing HTTP client calls) is a genuine trade-off: the calling thread needs the current `(trace_id, span_id)` *synchronously* before sending the outbound request, whereas `OtlpProcessor` computes `trace_id` asynchronously on the driver thread!
  - *Option A (Zero-coupling default):* Applications needing outbound distributed propagation continue using an explicit request-scoped `TraceContext` struct (or `tower-http` middleware) that generates a 128-bit `trace_id` at ingress, records it onto the root `tracing` span field (`traceparent`), and injects it into outbound requests—`trace-otlp` simply honors that `traceparent`.
  - *Option B (Optional `trace-capture` helper):* Provide a tiny opt-in `SpanId` deterministic helper (`derive_span_id(run_seed, span_key)`) exposed via a helper function so middleware can read the current span's `Tracked.key` from `Registry` without pulling in `opentelemetry-sdk`.
  - **Late `Record` caveat:** If an app opens a root span without `traceparent`, spawns a child span *before* calling `root.record("traceparent", ...)`, the child will have inherited the locally derived `trace_id` unless `ActiveSpan` tracks a parent pointer and resolves `trace_id` lazily at `Close` (which fails if the child closes before the parent's `Record`). Documenting "record `traceparent` before creating child spans" matches standard `tracing-opentelemetry` practice.

### 8.2 Busy-Time vs. Wall-Time from `Enter` / `Exit`
- OTLP `Span` has only one `(start_time_unix_nano, end_time_unix_nano)` interval, representing **wall-clock lifetime** (`Kind::Open` .. `Kind::Close`).
- When `track_busy_time: true`, `OtlpProcessor` pairs `Kind::Enter` and `Kind::Exit` per `stamp_thread_idx(ev.stamp)` to emit custom attributes (`tracing.busy_ns`, `tracing.idle_ns`, `tracing.enter_count`).
- **Caveats (per [`otel-conventions0.gpt62s.md`](../tracing/otel-conventions0.gpt62s.md#L28)):**
  - Under `DeliveryPolicy::Observability`, a dropped `Enter` or `Exit` slot can leave an unmatched depth counter on a thread; we must clamp negative/huge deltas (`busy_ns <= wall_ns`) and tag `tracing.busy_time.suspect = true` if `enter_count != exit_count`.
  - Nested re-entry of the same span on one thread requires a small per-thread `(thread_idx, depth, enter_ts)` list (usually 1 entry, capped at e.g. 4 concurrent threads per span).
  - If `TracingLayer` is later given a config flag to suppress `Enter`/`Exit` emission at capture time when nobody needs busy-time, both `rtrb` bandwidth and `OtlpProcessor` CPU drop dramatically for Tokio workloads!

### 8.3 Memory Bounds & Eviction Semantics on `ActiveSpanTable`
- At ~256–512 B average per `ActiveSpan` (header + recycled `attrs_buf` + `events_buf`), `max_active_spans = 16_384` bounds steady-state span-table RAM to **~4–8 MiB** per shard.
- Under extreme span churn with long-lived root spans (e.g., an HTTP/2 connection span held open for hours while child RPC spans churn), pure FIFO eviction would prematurely evict the live root span, breaking `trace_id` inheritance for subsequent children.
- **Mitigation:** Evict by **LRU of last activity** (`Open`/`Record`/`Event`/`Enter` touches the entry's LRU position) rather than pure creation order, OR separate a small protected table of root spans with explicit `traceparent` from leaf spans.

### 8.4 `max_batch_delay` Under Idle `ParkedWake` Drivers
- When `DriverHandle` uses `ParkedWake { max_park: Duration::from_millis(5) }`, the driver thread sleeps when no new events arrive and only wakes on new data, `flush()`, or `max_park` timeout—and `Reader::sweep_active` returns `0` without calling `Processor::on_batch`!
- Consequently, a partial batch sitting in `OtlpProcessor` (say 10 spans written right before traffic stops) would wait indefinitely until the next event or `flush()` unless `trace-driver` exposes an optional idle tick (`Processor::on_idle(&mut self)`) or `OtlpProcessor` flushes partial batches when `sweep_active` goes quiet.
- **Proposed tiny `trace-lease` addition:** Add a defaulted `#[inline] fn on_idle(&mut self) {}` method on `Processor<T>`, invoked by `DriverHandle` on the first transition from `got > 0` to `got == 0` (and periodically on `max_park` wakeups). Existing processors inherit the empty default with zero cost, and `OtlpProcessor` gets exact `max_batch_delay` flushing (e.g., 200 ms) even during complete traffic silence!

### 8.5 Compression CPU vs. Collector Bandwidth
- For a **local sidecar OTel Collector (`127.0.0.1:4318`)**, uncompressed protobuf (`Compression::None`) avoids ~5–15% exporter CPU and saturates loopback at GB/s.
- For **remote SaaS / cross-AZ collectors**, `Compression::Zstd` (level 1–3) typically achieves 5–8× compression on repetitive OTLP span/log batches at ~3–5× higher speed than `gzip`, while `Compression::Gzip` remains the most universally accepted fallback.

---

## 9. Staged Implementation & Testing Plan

### Stage 0 — Small Workspace Foundations (Optional / Additive)
- Add defaulted `SiteDescriptor::source_location(self) -> (Option<&'static str>, Option<u32>)` in `crates/event` and implement it for `TracingSite` in `crates/capture`.
- Add defaulted `Processor::on_idle(&mut self)` in `crates/lease` and invoke it on idle transitions / park wakeups in `crates/driver`.
- Add `crates/otlp` to workspace `members` and `[workspace.dependencies]` in root `Cargo.toml`.

### Stage 1 — Direct Protobuf Wire Encoder + Golden Round-Trip Tests
- Implement `crates/otlp/src/proto.rs` (`#![forbid(unsafe_code)]`): varint, `fixed64`/`fixed32`, `KeyValue` with pre-encoded `key_prefix`, `AnyValue`, `Resource`, `InstrumentationScope`, `Span`, `Span.Event`, `Status`, `LogRecord`, `Metric`, and `Export*{Traces,Logs,Metrics}ServiceRequest` envelopes plus `Export*ServiceResponse` partial-success decoder.
- **Verification:** Add `opentelemetry-proto` + `prost` strictly in `[dev-dependencies]`. Write unit & property tests decoding every generated byte slice with `ExportTraceServiceRequest::decode`, `ExportLogsServiceRequest::decode`, and `ExportMetricsServiceRequest::decode`:
  - Edge cases: negative `i64` (10-byte varint), `u64 > i64::MAX` string promotion, `f64` (`0.0`, `-0.0`, `NaN`, `Inf`), empty strings, invalid UTF-8 in `SpillTag::Utf8`, `SpillTag::Bytes`, 16-byte `trace_id`, 8-byte `span_id`, attribute/event truncation counts.

### Stage 2 — Lazy `OtlpCallsitePlan` & Streaming OTLP Logs (`LogOnly` Fast Path)
- Implement `PtrMap` + 2-slot MRU `OtlpCallsitePlan` compiler (`level_u8` -> `SeverityNumber`, static callsite blobs, `OtlpFieldRole` classification, redaction skip list).
- Implement `LogBatchBuf` streaming for `Kind::Event` (both `TracingSite` and `&'static DirectSite`).
- **Verification:** End-to-end test driving `TracingLayer` -> `Pool` -> `DriverHandle` -> `OtlpProcessor` (`LogOnly`) into an in-memory `MockTransport` and verifying decoded `LogRecord` fields, `SeverityNumber`, `observed_time_unix_nano`, `body`, and `attributes`.

### Stage 3 — Bounded `ActiveSpanTable` & OTLP Traces
- Implement `ActiveSpanTable` with slab storage, recycled attribute/event buffers, last-write-wins attribute dedup, `TraceId`/`SpanId` derivation, W3C `traceparent`/`tracestate` parsing, `otel.name`/`otel.kind`/`otel.status_code`/`otel.status_message` overrides, cross-thread `PendingSpan` merge, LRU eviction, TTL expiration, and optional `Enter`/`Exit` busy-time accounting.
- Wire `Kind::Event` -> `ActiveSpanTable` trace/span correlation and `EventRouting` modes.
- **Verification:**
  - Deterministic tests for nested spans, `span.record(...)` overwrites, W3C `traceparent` inheritance, cross-thread out-of-order (`Close`/`Record` arriving before `Open`), and `max_active_spans` eviction under 100k unclosed spans (verifying bounded RSS and exact `evicted_active_spans` counter).

### Stage 4 — Decoupled `OtlpExporter` (OTLP/HTTP + Retry + Mock Collector)
- Implement `OtlpExporter` worker thread with bounded `ExportQueue` (`DropNewest`/`DropOldest`/`Block`), `Vec<u8>` buffer recycling, `NoSubscriber` recursion guard, HTTP/1.1 keep-alive POST to `/v1/{traces,logs,metrics}`, optional `gzip`/`zstd` compression, exponential backoff with jitter + `Retry-After`, `partial_success` decoding, and `FlushBarrier` integration with `Processor::on_flush()`.
- **Verification (Mock OTLP Collector Integration Tests):**
  - Spin up a local `TcpListener` on `127.0.0.1:0` acting as a real OTLP/HTTP collector decoding protobuf payloads via `opentelemetry-proto`:
    1. Happy path: verify `Traces` + `Logs` arrive over HTTP with `Content-Type: application/x-protobuf` and `Content-Encoding: gzip` / `zstd`.
    2. Transient faults: inject `429 Too Many Requests` (`Retry-After: 1`) and `503 Service Unavailable`, verify backoff retry succeeds without losing spans.
    3. Permanent fault (`400`) & `partial_success`: verify no infinite retry and accurate `OtlpStats::permanent_export_errors` / `rejected_items_collector`.
    4. Collector blackhole + `DeliveryPolicy::Observability` + `QueueFullPolicy::DropNewest`: verify emitting threads and sibling `ArrowProcessor` in `FanOut` experience **zero stall** while `dropped_batches_queue_full` increments.
    5. `DriverHandle::flush()` (`FlushMode::WaitDelivered`) under continuous 8-thread traffic: verify finite `Cut` returns promptly with every pre-cut span/log confirmed received by the mock collector.
    6. `DriverHandle::shutdown()` + `OtlpExporter::shutdown()`: verify zero-loss drain under `DeliveryPolicy::Authoritative` + `QueueFullPolicy::Block`.

### Stage 5 — Optional OTLP Metrics, `ShardedDriver` Cross-Shard Spans & Benchmarks
- Add `ExportMetricsServiceRequest` encoder (`Sum`, `Gauge`, `Histogram`, optional span RED metrics) with `max_metric_series` cardinality cap.
- Add `origin_thread` shard-owner table and `SpanFragment` handoff for multi-shard `ShardedDriver` trace reconstruction.
- Add benchmark binary comparing single-core and 4-shard throughput (`M events/s`) for:
  1. `OtlpProcessor` (`LogOnly`, null transport),
  2. `OtlpProcessor` (`Traces + Logs`, null transport),
  3. `FanOut<ArrowProcessor, OtlpProcessor>` vs. standalone `ArrowProcessor` (quantifying marginal CPU cost of adding OTLP export to an existing Arrow/Lance pipeline).
- Optional follow-up feature flag `grpc` implementing `Transport` over raw HTTP/2 gRPC frames.
