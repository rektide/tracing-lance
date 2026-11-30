---
type: ComparativeStudy
title: How Rust tracing sinks are configured, observed and read back
description: Five peer designs compared to tracing-lance, with a matched fmt/capture example and recommendations for the public API.
resource: /design/tracing/api-peers0.gpt62a.md
status: researched
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-29 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd4a15b53ffemKY40kEVLtp9rl', title: Link the historical comparison to the current opaque-field formatter contract without changing the original evidence }
  - { resource: 'opencode://ses_dd63c926affe0GYw36xowfNPcA', title: Mark the original comparison as historical and link the implemented message contract }
  - { resource: 'opencode://ses_dd647fef5ffexb00VO73LhgdaF', title: Download upstream implementations and compare their examples with a matched local capture and replay }
  - { resource: /capture/src/worker.rs, title: Current config, startup, controls and progress }
  - { resource: /capture/src/capture.rs, title: Current target admission, field visitor and span callbacks }
  - { resource: /reader/src/lib.rs, title: Reader operations, modes and acceptance tokens }
  - { resource: 'https://github.com/tokio-rs/tracing/blob/8d4d4d6ceaba222a1fcf94d98f030d2970a26611/examples/examples/per-layer-filter.rs', title: Multiple independently filtered destinations }
  - { resource: 'https://github.com/thoren-d/tracing-chrome/blob/7e2625ab4aeeef2f0ef9bde9d6258dd181c04472/examples/fibonacci.rs', title: File capture, fields and rotation handle }
  - { resource: 'https://github.com/tokio-rs/console/blob/b59758e5a6effe3a9df3ec84a2f28d319d178234/console-subscriber/src/builder.rs', title: Console layer, server, filters and buffering }
  - { resource: 'https://github.com/tokio-rs/tracing-opentelemetry/blob/8c1a02d68034de317607ada0b1dd0d98abefd6cd/examples/basic.rs', title: Inject a tracer and attach a scoped subscriber }
  - { resource: 'https://github.com/open-telemetry/opentelemetry-rust/blob/83e99267b22ac9ee1605eb5d1342c3b820f3bf51/opentelemetry-sdk/src/trace/provider.rs', title: Processor flush and provider shutdown }
---

# How Rust tracing sinks are configured, observed and read back

This study records the API and capture output before the follow-up changes. The original fixture and observations below are unchanged. For current naming and readback, see the [quickstart](../../README.md#quickstart). Capture now [emits span updates](../../capture/README.md#what-gets-captured) and [renders opaque fields on events and spans](../../capture/README.md#opaque-and-typed-fields). This includes event messages and `%`/`?` fields. Strict mode retains the original field omission behavior; it does not disable span updates.

**Keep the layer/control pair. The first thing to improve is what a caller can predict from a call site.** `Config::new("shop")` looks like naming a service; it actually determines which input can ever reach the archive. A familiar `info!` call can display a message on stderr and store only an omission marker in Lance. And `flush()` can succeed before that event is in `events.lance`. Each behavior is defensible; none is obvious from the spelling.

## Which implementations to open

The links point to inspected revisions under `~/archive/<org>/<repo>`. `thoren-d/tracing-chrome` and `open-telemetry/opentelemetry-rust` were downloaded with `dl`; the three `tokio-rs` checkouts were already present. The comparison is based on source and examples. The paired `fmt`/Lance result below was also run locally against this workspace's `tracing` 0.1.44 and `tracing-subscriber` 0.3.23.

| Implementation and example | What the application does | What to borrow or distinguish |
| --- | --- | --- |
| [`tracing-subscriber::fmt` + `tracing-appender`](https://github.com/tokio-rs/tracing/blob/8d4d4d6ceaba222a1fcf94d98f030d2970a26611/examples/examples/per-layer-filter.rs#L29-L68) | `non_blocking(file)` returns `(writer, guard)`; `fmt::layer().json().with_writer(writer).with_filter(...)` goes into a registry alongside a differently filtered stdout layer. The example drops the guard, then reads the file. | Best precedent for **routing**. The destination, representation and filter are separate choices. The [writer](https://github.com/tokio-rs/tracing/blob/8d4d4d6ceaba222a1fcf94d98f030d2970a26611/tracing-appender/src/non_blocking.rs#L191-L256) defaults to dropping on a full queue; it also offers blocking mode and a dropped-line counter. Its `Write::flush()` is a no-op. Our bounded callbacks, whole-row drops and WAL barrier are different contracts. |
| [`tracing-chrome`](https://github.com/thoren-d/tracing-chrome/blob/7e2625ab4aeeef2f0ef9bde9d6258dd181c04472/examples/fibonacci.rs#L32-L53) | `ChromeLayerBuilder::new().include_args(true).build()` returns `(layer, guard)`; `guard.start_new(None)` splits two workloads into separate traces. Open the finished JSON in Perfetto. | Closest **local capture** call site. But its [guard](https://github.com/thoren-d/tracing-chrome/blob/7e2625ab4aeeef2f0ef9bde9d6258dd181c04472/src/lib.rs#L194-L239) sends a flush request without waiting for a reply; drop joins the worker. It uses an unbounded channel. Its [threaded mode](https://github.com/thoren-d/tracing-chrome/blob/7e2625ab4aeeef2f0ef9bde9d6258dd181c04472/src/lib.rs#L531-L596) records enter/exit; its async mode uses new/close. Our open/close rows measure lifetime, including time outside the span. |
| [`console-subscriber` (Tokio Console)](https://github.com/tokio-rs/console/blob/b59758e5a6effe3a9df3ec84a2f28d319d178234/console-subscriber/examples/grpc_web/main.rs#L27-L81) | `ConsoleLayer::builder().build()` returns `(layer, server)` for custom serving. [`.spawn()`](https://github.com/tokio-rs/console/blob/b59758e5a6effe3a9df3ec84a2f28d319d178234/console-subscriber/src/builder.rs#L490-L548) runs the server and returns a filtered layer; `.init()` also installs a subscriber. A [separate client](https://github.com/tokio-rs/console/blob/b59758e5a6effe3a9df3ec84a2f28d319d178234/console-subscriber/examples/dump.rs#L14-L31) streams updates. | Good precedent for **a layer that understands only certain inputs**, and for separating intake from consumption. Console distinguishes an overflowing event buffer (drops events) from a full client buffer (may disconnect the client). A live stream of runtime-state updates serves a different purpose from our finite read or exact resume. |
| [`tracing-opentelemetry` + the OTel Rust SDK](https://github.com/tokio-rs/tracing-opentelemetry/blob/8c1a02d68034de317607ada0b1dd0d98abefd6cd/examples/basic.rs#L8-L29) | Build the provider with an exporter, obtain a tracer, then `layer().with_tracer(tracer)`. The [OTLP example](https://github.com/tokio-rs/tracing-opentelemetry/blob/8c1a02d68034de317607ada0b1dd0d98abefd6cd/examples/opentelemetry-otlp.rs#L56-L117) configures batching and sampling on the provider and keeps it for shutdown. | Best precedent for **controls outside subscriber callbacks**. The [provider](https://github.com/open-telemetry/opentelemetry-rust/blob/83e99267b22ac9ee1605eb5d1342c3b820f3bf51/opentelemetry-sdk/src/trace/provider.rs#L230-L275) reports processor flush/shutdown errors; querying is the backend's job. The [trace layer](https://github.com/tokio-rs/tracing-opentelemetry/blob/8c1a02d68034de317607ada0b1dd0d98abefd6cd/src/layer.rs#L1345-L1356) attaches events to spans and ignores events without a span. Our selected root event is itself a replayable row. |
| [`tracing-journald`](https://github.com/tokio-rs/tracing/blob/8d4d4d6ceaba222a1fcf94d98f030d2970a26611/tracing-journald/src/lib.rs#L293-L359) | `tracing_journald::layer()?` opens the journal socket. It retains span fields, including subsequent `record` calls, and copies the current span context into each journal entry. Read it with the journal's tools. | A useful **fallible constructor** with no worker handle: journald already owns the service. Socket availability can fail at setup; an individual event send error cannot be reported through the tracing call. Our crate owns storage recovery and worker lifetime, so a bare `layer()?` would hide a real responsibility. |

## Same application calls, two outputs

I attached `fmt::layer()` and our `CaptureLayer` to one registry with `Config::new("shop")` and ran this body:

```rust
let job = 7_u64;
let span = tracing::info_span!(target: "shop", "job", status = tracing::field::Empty);
span.in_scope(|| tracing::info!(target: "shop", job, "finished job {job}"));
span.record("status", "ok");
span.in_scope(|| tracing::info!(target: "shop", job, message = "finished"));
```

The formatter printed `finished job 7` on the first event and `job{status="ok"}` on the second. After the span dropped, `control.flush()?` returned `4`; shutdown reported zero drops. A finite `Reader` replayed these four rows (ordinal, kind, stored fields):

```text
1 span_open []
2 event [["message",{"omitted":"debug"}],["job",7]]
3 event [["job",7],["message","finished"]]
4 span_close []
```

`dropped == 0` means no selected rows were rejected here. It does **not** mean that formatted text, post-open span fields, or the two separate execution intervals were preserved. The [field visitor and callbacks](../../capture/src/capture.rs) explain all three results. Keeping arbitrary application `Debug`/`Display` code off the capture path is useful. If consumers need final span status, a bounded span-field-update row would address that need directly; it would be a schema and replay decision, not a formatter setting.

## What I would change first

1. **Name the required input, leave optional tuning out of the first example.** Try `start(&root, expected_generation, Config::for_target_root("shop"))?`. Only `for_target_root` is proposed here. It means `shop` and `shop::…`. Use the existing per-layer `.with_filter(...)` to narrow further; preserve the exclusions that keep backend traffic out. Show [one exact route](../../capture/routing.md#choose-a-route-per-layer) beside a second sink. A fluent setter for each cadence would do less for comprehension.
2. **Keep first creation separate from restart, and keep `Control` visible.** `initialize` creates an exclusive new history. [`start`](../../capture/src/worker.rs) checks the independently supplied generation, takes ownership, recovers the WAL, verifies history and starts workers. Show those as separate operator and application examples; put the blocking/outside-Tokio requirement at the call site. A useful failure improvement would distinguish an invalid target, invalid tuning and calling `start` from within Tokio; today all three can return `Error::Invalid`.
3. **Name the guarantee the control actually gives.** I'd use `flush_wal()` for the existing acknowledged FIFO barrier. Keep `progress().table_ordinal` visibly separate; neither flush nor `shutdown()` forces table materialization. If callers need “query `events.lance` through this ordinal,” design that wait explicitly, including its failure behavior. A bare `u64` from producer flush is also not a consumer checkpoint.
4. **Finish the quickstart with a read.** After the WAL barrier, show [`Reader::open(..., Start::Beginning, Mode::Once)`](../../reader/README.md#library) or `tracing-lance tail --once` returning the event. Then show `Start::After(record.token())` for reopening after the last row the sink actually accepted. This explains why we have a reader distinct from the control handle and why the runtime can shut down with a recoverable table backlog. The [timed example](../../capture/examples/timed.rs) is still useful for people investigating the storage cadences.

The design question I'd settle before introducing a broader builder: **should ordinary existing `tracing` instrumentation produce a familiar log-like record, or is the primary contract bounded capture of explicitly structured fields?** Today's implementation consistently does the latter. The matched example gives us a concrete way to discuss any change and its caller-thread cost.
