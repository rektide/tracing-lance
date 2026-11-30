---
type: Review
title: Independent G review of the native producer rebuild and archive owner
description: GLM 5.3 review of the rebuilt capture producer and native archive at ea2f2ce7 against producer-build0 and the native-build-flight correction; publication, observation semantics, multi-producer, bounded intake, lifecycle, retirement authorization, operator experience and test coverage, with probes, corrections and residual limits.
resource: /design/tracing/producer-review0.glm53.md
status: draft
generated: { by: 'model:zai-coding-plan/glm-5.3#max', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd4383076ffeXL4HX4RGDjdryz', title: Independent GLM 5.3 G review pass over the native producer core at ea2f2ce7 }
  - { resource: /design/tracing/producer-build0.gpt62a.md, title: Implementation RFC under review }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Flight order, review questions and the direct WalAppender publication correction }
  - { resource: /capture/README.md, title: Native capture contract as shipped }
  - { resource: /storage/native/README.md, title: Native source, receipt and reclamation contract as shipped }
  - { resource: /capture/src/worker.rs, title: Producer worker, queue, barriers, terminal publication failure and marker clocks }
  - { resource: /capture/src/capture.rs, title: Layer callbacks, tracking, reentrancy guard and thread tokens }
  - { resource: /capture/src/mapping.rs, title: Whole-observation mapper, render visits and field omissions }
  - { resource: /storage/native/src/source.rs, title: Source binding, genesis validation, run reservation and writer claim }
  - { resource: /storage/native/src/wire.rs, title: Row model, both field codecs, canonical decode and logical digest }
  - { resource: /storage/native/src/archive.rs, title: Archive owner, receipts, verification and physical retirement }
  - { resource: /storage/native/src/archive/view.rs, title: Pinned verified catalog, commit walk and receipt validation }
  - { resource: /capture/src/worker/fault_tests.rs, title: Deterministic before/after-link WAL provider faults }
  - { resource: /capture/tests/native_process.rs, title: Multi-process fan-in, archive and catalog discovery fixtures }
  - { resource: /capture/tests/native_process/fixture.rs, title: Exact expected observation vectors for producers A, B and C }
  - { resource: /capture/tests/mapping.rs, title: Mapper, strict mode, lost-open and two-producer slot fixtures }
  - { resource: /storage/native/src/archive/tests.rs, title: Archive cuts, live successor and quiesced hole fixtures }
  - { resource: 'https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs', title: Pinned WalAppender append, atomic put, retry and fence semantics (read from the vendored 14.0.3 copy) }
---

# Independent G review: native producer rebuild and archive owner

Commissioned G review of the rebuilt producer at `ea2f2ce7` ("Qualify parent and
link identity after a rejected span open", building on `e703f4b2`). I reviewed
the product crates (`capture`, `storage/native`) against
[producer-build0](producer-build0.gpt62a.md) and the
[native-build-flight](native-build-flight0.gpt62a.md) correction, focusing on
the corrected direct `WalAppender` publication path, public API and real user
config, multi-producer concurrency, nonblocking bounded intake, lifecycle and
operator experience. I verified `jj diff --from ea2f2ce7 --to @` is empty for
all product paths (later commits in the chain touch `design/` only). I changed
no product code. I did not open the same-wave reviews
(`observation-review0.gpt62a.md`, `producer-review0.gpt62s.md`); one grep
locating `on_id_change` references printed a single summary line from the
Astra review, which I did not use as evidence — every claim below is grounded
in code I read, tests I ran, or probes I executed under
`.test-agent/review-g/`.

**Verdict: no correctness or durability defect found in the commissioned
core.** The publication path, sequence and receipt invariants, retirement
authorization and observation semantics hold under the probes and fixtures I
exercised, including the ambiguous-put gate the flight demanded. Findings are
low-severity (clock-source inconsistency, lost error cause on terminal
publication failure, wholesale discovery failure, in-tree retired code, and
specific untested branches) plus documented residuals. Corrections are
concrete and none blocks the tail stage.

## Findings

Severity: **High** would be a correctness or data-loss defect in the
commissioned scope; **Medium** a contract deviation likely to bite in normal
operation; **Low** an edge, operator-experience or quality defect; **Info** a
documented deviation or accepted residual.

### F1 (Low, correctness edge) — the stop marker and reentrant close sample a different clock than every other row

`capture/src/worker.rs:379-385` samples `ProducerConfig::clock` for the
`producer_start` marker, and `capture/src/capture.rs:121` uses
`(self.config.clock)()` for ordinary callbacks. But the `producer_stop` marker
samples the crate's system clock: `worker.rs:546`
(`now_us().ok_or_else(|| self.terminal("stop marker clock unavailable", …))`),
and a reentrant tracked close does the same at `capture.rs:121`
(`crate::now_us()`). Two consequences:

1. With an injected or frozen clock, one run mixes clock domains. Probe
   (`cargo run --quiet --manifest-path
   .test-agent/review-g/probe/Cargo.toml -- <scratch>`): with
   `cfg.clock = || Some(42)`, WAL rows are `producer_start captured_us=42`,
   `event captured_us=42`, `producer_stop captured_us=1796032921089234`.
2. A run whose data rows all published successfully can still fail `shutdown()`
   terminally ("stop marker clock unavailable") because the *system* clock is
   unavailable, even though the user supplied a working `config.clock`.

Nothing orders rows by time (readers use `producer_seq`), and the design
allows an uncertain stop on failed shutdown, so impact is bounded; the defect
is the internal inconsistency. **Correction:** sample `(config.clock)()` for
the stop marker exactly as `start_with` does for the start marker, and treat
clock failure as the design's "uncertain stop" rather than introducing a
second clock. The reentrant-close fallback should document the same choice.
**Residual limit:** a `config.clock` that itself fails mid-run already yields
`clock_unavailable` drops; the stop marker keeps its terminal semantics.

### F2 (Low, operator experience) — a terminal publication failure discards its cause

`capture/src/worker.rs:473-476` maps the native append error with
`.map_err(|_| self.terminal("native WAL append", Some((first.get(), end))))`;
`PublicationFailure` (`worker.rs:160-166`) carries only `through`, `attempted`
and `stage`. The operator of a dead producer learns exactly where the run
froze — the fault tests assert that much — but not *why*: ENOSPC vs
permissions vs Lance's `writer_poisoned` vs a fence all present identically.
The producer-build contract asks for "safe classified errors with
operation/path-of-field where useful"; the same classification discipline
applies here. **Correction:** add a bounded, payload-free cause string (or
enum) to `PublicationFailure`, captured at each `terminal()` call site
(`worker.rs:442-448`). **Reproduce:** the existing
`wal_error_after_link_is_terminal_without_duplicate_or_stop` already prints
the failure; observe that no cause survives. No data is lost either way — the
range and prefix are latched correctly.

### F3 (Low, robustness / future tail) — `discover_runs` fails wholesale on one inconsistent shard

`storage/native/src/source.rs:214-230`: the discovery loop runs
`self.open_run(run)?` for each native shard id, so a single shard without a
valid reservation (foreign writer, damaged control tree) errors the whole
call instead of isolating that run. Probe (`.test-agent/review-g/
probe-discover`): after removing one run's reservation file,
`discover_runs()` returns `Err(native trace integrity: native shard has no
permanent reservation)` — with more runs present the code path (`?` inside
the loop at `source.rs:222`) drops them all. The archive owner deliberately
isolates per-shard failures (`archive.rs:224-239` comment plus `backoff`), so
the asymmetry is internal. Failing closed is defensible for a foreign shard,
but the future tail's run union would lose *every* run because of one. **
Correction:** return healthy runs and report the inconsistent ones (a
`Result<Vec<CaptureId>, Vec<…>>` or per-run error list), matching the owner's
per-shard reporting. **Residual limit:** until then, discovery is
all-or-nothing; an operator should treat any discovery error as
"investigate the control tree", not "no runs".

### F4 (Low, housekeeping) — retired trees remain in the working copy

`Cargo.toml:3` excludes `storage/memwal`, `storage/history`, `reader`,
`reader/cli` from the workspace, satisfying "retire … from the supported
workspace". But the sources remain in-tree, and `reader/src/lib.rs:13` still
imports `tracing_lance_history::{GateRead, Point, Root, Seal, …}` — dead code
that nothing builds or checks anymore. The replacement cut says historical
evidence lives "in revision history/design and experiments"; keeping stale
trees risks drift and accidental re-inclusion. **Correction:** delete the
four retired directories in a dedicated commit (history preserves them), or
move any still-referenced fixtures under `experiments/`. The retired Criterion
IDs are already correctly gone as build targets
(`capture/benches/README.md`, `autobenches = false`), and `capture` no longer
depends on `storage/memwal`, `storage/history` or any reader dev-dependency
(`capture/Cargo.toml`).

### F5 (Low, test coverage) — specific untested branches

The integration coverage is unusually strong (see the gate audit below); these
are the gaps I could name:

- `on_id_change` (`capture/src/capture.rs:267-274`) has no fixture — grep finds
  only the design text and the implementation. Its "copy tracked identity,
  never emit a second open" claim is untested.
- The `min_retention > 0` deferral branch (`archive.rs:432-437`): every
  retirement test uses `Duration::ZERO`, and the fault test disables
  retirement entirely (`worker/fault_tests.rs:317-321`), so time-based
  `Deferred` is never asserted.
- A fresh producer start on the same source *after* a terminal publication
  failure ("A fresh run can proceed independently", producer-build0 §
  Publication) is not exercised — the fault fixtures end at the frozen run.
- `MAX_POSITIONS` consecutive empty fences (`archive.rs:360`) is unreachable
  in product paths (fences only arise from foreign takeovers, which
  `read_wal`'s epoch check rejects), so it cannot be tested without
  fabricating foreign objects; that fabrication itself would be useful.
- Concurrent same-run emitters: sequences are stamped by the single worker,
  so contiguity holds by construction, but the only two-thread fixture
  (`native_process/fixture.rs:155-166`) runs the second thread to completion
  before the hot loop starts; simultaneous emission is unprobed.
- Two same-named spans in *different* runs (the flight's observation question)
  are distinct by construction (`SpanKey` is run-qualified, ids allocated per
  layer at `capture.rs:26-33`), but no fixture emits the same span name in
  two runs.

### F6 (Info, residual) — a failed start leaves an unreclaimable empty run

`start_with` claims the shard and reservation, then publishes the start marker
*before* exposing the layer (`worker.rs:410-413`). If that publish fails, the
worker returns before `ready_tx.send`, `start()` errors (good: no layer is
installed), but the reservation file and native manifest remain forever. The
owner idles on it each sweep; discovery reports it; nothing ever retires a
run with no receipts. This matches the documented cost choice ("tiny run
reservations cost space; the first release chooses this explicitly",
producer-build0 §5) — recording it so it is a decision, not an accident.

### F7 (Info, documented deviations from the producer-build sketch)

- The `pid` column (`wire.rs:160-177` CORE) is never populated; PID rides as
  the `process.pid` field on the start marker. The flight's architecture
  decision ("Prefer optional PID in the start marker's fields") overrides the
  sketch's "in `pid`" wording; `capture/README.md` documents the field form.
  The column is dead weight in the durable schema but harmless and stable.
- Reentrancy suppression is run-*global* rather than per-capture
  (`capture.rs:74-78`): any capture observation while another is active on
  the thread is suppressed, which the comment justifies via the A→B→A nested-
  registry cycle. Broader than the design's "for this capture", and the safer
  reading; unchanged close rows are the deliberate exception
  (`capture.rs:99-102`).
- Queue memory ceiling: `queue_rows` (max 4096) × 64 KiB payload cap ≈
  256 MiB worst case at the documented bounds; the default (256 rows) is
  16 MiB. Bounded, but operators raising `queue_rows` should know the
  multiplier.
- Linux-only support is documented (`capture/README.md`) but not compile-time
  gated; only the process tests carry `#![cfg(target_os = "linux")]`.

## Verified against the flight's review questions

**Native data and recovery.** Each durable `(capture_id, producer_seq)` is
immutable and consecutive within its run: only the worker stamps
`1..=n` on the final validated batch (`worker.rs:450-483`, checked adds,
overflow terminal), admission drops never consume sequences, and the
witnesses assert exact contiguity per run
(`tests/native_process/wal.rs:47-53`,
`storage/native/src/archive/view.rs:280-289`). Rejected callbacks keep the
next admitted row contiguous (the `too-long` rejection between admitted rows
in `fixture.rs:171-177` and `ea2f2ce7`'s rejected-open test in
`tests/mapping.rs:38-86`). Repeated and regressing clock values are retained
verbatim (`fixture.rs` clock 40→7, two byte-identical events). The ambiguous
put is handled per the flight's correction: the producer issues one direct,
serial, awaited `WalAppender::append` per batch (`worker.rs:473-476`) and
never calls the appender again after any error — the fault tests assert the
provider is not re-entered by a later barrier or shutdown
(`worker/fault_tests.rs:266-276`). I verified the pinned upstream behavior in
the vendored 14.0.3 source: `append` loops on `atomic_put` (put-if-absent) on
one position, retries transient errors on the *same* slot, and returns
`writer_poisoned` when a slot it failed to PUT is taken — exactly the
ambiguity the producer freezes on. The deterministic after-link fault models
the real hard-link/unlink split without fabricated errors
(`worker/fault_tests.rs:74-126`), and the landed range is discoverable
exactly once (directory listing `[entry 1, slot]`, no successor or stop slot,
archive commits exactly the landed entries). Removal of the last WAL copy is
authorized only by: a verified receipt whose rows and digest match a real
base commit, retention from archive time, then either a *later verified
same-run data entry* while the run is live (`prove_live_successor`,
`archive.rs:647-658`) or the reservation flock plus a quiesced, hole-free
suffix for a dead run (`archive.rs:456-484`); the exact object is revalidated
against `same_object` immediately before a single `remove_file` plus
directory fsync, after data/transaction/manifest syncs
(`archive.rs:762-797`). No stop row, PID, heartbeat or timestamp is ever
proof. A terminated producer is archived with no further events from it:
`archive-a` is killed with its span open and the owner both archives and
reclaims it after restart with no in-memory cursor
(`tests/native_process/archive.rs:66-74`), preserving the missing close as
missing (`check_archive_a`).

**Observation semantics.** The 24-row prefix vector in
`fixture.rs:367-438` checks kind, subject, structural parent, event parent
and follows-from endpoint for open/update(duplicate, `field::Empty`
ignored)/enter×2/exit×2/close/clone-release ordering, two threads in one span
with distinct tokens, an untracked predecessor edge kept with null related
pair, a filtered target producing no rows, and reentrancy suppressed except
the fixed tracked close. `ea2f2ce7`'s added test proves a rejected open still
names the span, its parent and the directed predecessor
(`tests/mapping.rs:38-86`). Same-named spans across runs are distinct by
construction (run-qualified `SpanKey`, per-layer counters), though not
fixture-covered (F5). Parentage is never confused with execution or
causality: `parent_id` is the open-time structural snapshot, `thread_id` the
callback thread, `related_*` only on follows-from rows.

**Mapper and operator.** `with_mapper` sees whole-observation context with
bounded owned inputs (`mapping.rs:280-293` — overlong strings are never
copied), runs once per callback on the emitting thread (asserted
`calls == 4`), requests render only for 5xx, and repeated requests share one
rendering while preserving output order (`mapping.rs:194-241`). Strict mode
executes no formatter (asserted `formats == 0`); overflow, too-long and
format-error all become counted field omissions while the row survives;
count-overflow and panics reject the whole row and reset the guard
(`tests/mapping.rs:246-275`). Two producers with disjoint custom slots and
different output orders write the same layout
(`tests/mapping.rs:173-243`), `require_slot` reports expected vs actual, and
checked diagnostics carry no values. A field omission is counted in
`FieldCounts`, a whole-row rejection in `DropCounts.rejected_payload`, and
queue admission in the five drop classes — the vocabularies never mix. A
right-sized layout created by one process is opened and written by another
(`Source::open` + both producers in the fan-in fixture).

**Restart into live follow.** The reader-side restart questions are correctly
*out of this stage's scope* (the seam is specified and
`ArchiveView`/`coverage`/`through_entry + 1` exist); the commissioned
prerequisites hold: run C lives entirely between observer sessions, its whole
WAL is retired, and a late catalog observer discovers it from receipts alone
with no live ids supplied (`tests/native_process/archive.rs:104-148`), while
`restart_across_commit_and_unlink_cuts` recovers the view with shards and
reservations physically hidden (`storage/native/src/archive/tests.rs:78-88`).

## Publication, intake, lifecycle and multi-producer detail

- **Direct awaited append (flight correction).** No `ShardWriter`, buffer,
  ticker or final flush exists in the product path; the batch deadline
  publishes trailing small batches without another native write
  (`worker.rs:486-550`, non-sliding from first pending row). Shutdown issues
  no native flush or fence — the pinned `WalAppender` has no Drop side
  effects, and the README's claim matches the source I read. `claim_writer`
  requires a fresh exclusive-create reservation, flock held before
  registration, no preexisting native shard, and epoch 1
  (`source.rs:239-291`); the appender is dropped before the worker's runtime
  and the run guard (declaration order, `worker.rs:392-397`), so all native
  effects settle before exclusion is released.
- **Bounded, nonblocking intake.** `Sink::offer` never blocks: try-lock with
  classified `contended` drops, row-bounded capacity, 64 KiB payload cap
  including JSONB codec output, mapping before the offer with no capacity
  precheck, and compact owned copies after mapper emission
  (`mapping.rs:177-185`). The mapper and render phases run under the
  unwind-safe TLS guard spanning both visits.
- **Lifecycle.** Config, target roots, marker payload and clock are validated
  before shard claim (`worker.rs:87-119`, `374-385`); the enabled start marker
  is committed before the layer is exposed; shutdown closes admission, drains,
  appends the stop marker last and joins (the drop-without-join contract is
  real: probe 3 shows a dropped `Control` still drains and emits the stop
  marker). Barriers are FIFO and fail closed after a terminal failure.
- **Multi-producer.** Distinct shard per run with equal row run ids, B not
  exec'd until a storage-only observer accepted A, B durable while A is hot
  and while A is parked, B proceeding after A is killed, forced classified
  drop on A, and the observer receiving only path+source-id via env
  (`tests/native_process.rs:57-97`). The base table stays empty before
  archive (`assert_base_empty`), so the two visibility points are never
  conflated.
- **Archive owner.** Single mutator under the maintenance flock (rival owner
  refused, producers never blocked), round-robin bounded sweep with rotation
  cursor, per-shard backoff reported rather than skipped
  (`archive.rs:225-297`), pure-append receipts with exactly-one transaction
  property, full history walk from verified genesis
  (`view.rs:80-108`), and fail-closed on foreign mutation, duplicate range,
  content mismatch or a proven WAL hole
  (`archive/tests.rs:91-120`, `130-170`).

## Build, tests and probes (all executed at ea2f2ce7)

| Check | Result |
| --- | --- |
| `cargo fmt --all --check` | clean |
| `cargo clippy --workspace --all-targets` | no warnings |
| `cargo nextest run --workspace` | 12 passed, 1 ignored (exec-only entrypoint) |
| `cargo test --workspace` | same, green |
| examples `quickstart`, `routing`, `timed` | run and assert their outputs |
| probe: marker clocks | stop marker uses system clock (F1) |
| probe: drop `Control` without `shutdown()` | drains and publishes stop marker as documented |
| probe: span/thread token numbering | 1-based, no gaps (guards against counter misuse) |
| probe: `discover_runs` with damaged reservation | wholesale `Err` (F3) |

## Residual limits (accepted, mostly documented in-repo)

- Every `ArchiveView::refresh`/open walks new versions against the immutable
  prefix, and `retire` re-verifies a commit's rows each step until retention
  elapses — cost proportional to history and to live latest entries; the
  README states this first implementation is not optimized for unbounded
  history.
- Commits, manifests, transactions, receipts and run reservations accumulate
  forever by design; no compaction is permitted under this contract.
- Durable publication means atomic local visibility under process failure,
  not power-loss certification; single filesystem, private local Linux
  directories, table non-movability.
- The later-reader seam (bookmark serialization, acceptance API, waits, CLI)
  is intentionally absent and correctly deferred to the tail stage.

The build is green and the acceptance gates 1–3 of the landing order are
fully evidenced by real multi-process fixtures; gate 4's owner/archive/
retirement evidence is present with the offline vector replay deferred as
commissioned. I recommend fixing F1 and F2 before the tail stage builds on
the marker and failure surfaces, F3 before the tail relies on discovery, and
F4/F5 as hygiene.
