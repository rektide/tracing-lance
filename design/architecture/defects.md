---
type: DefectRegister
title: "Collector graduation: open defects and verification gaps"
description: "Actionable register for the f1c1a301 graduation reviews, with runnable failure cases, scope of each blocker and the evidence needed to close it."
resource: /design/architecture/defects.md
status: open
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Reconcile both reviews, preserve the failure cases as opt-in acceptance tests and verify the outstanding defects' }
  - { resource: 'opencode://ses_d5a0e63aeffew9pLyrJ8PnmXqc', title: 'Original replay, routing and overlapping flush counterexamples' }
  - { resource: /design/architecture/graduation0.gpt63a.md, title: Independent storage, flight recorder and topology review }
  - { resource: /design/architecture/column-gates0.gpt63a.md, title: Public API observations, type fidelity and comparison drift }
  - { resource: /design/architecture/graduation0-syn0.gpt63a.md, title: Extraction sequence and immediate repair priorities }
  - { resource: /experiments/durable-wal-replay/tests/graduation.rs, title: Accepted checkpoint, damaged retained log and interior IPC corruption controls }
  - { resource: /experiments/shared-recording-exercise/tests/graduation.rs, title: Writer progress, cancelled checkout, tap close, real tracing fidelity and nested incidents }
  - { resource: /experiments/zonal-compio-lanes/tests/graduation.rs, title: Migration, scale-down, concurrent and duplicate flush controls }
---

# Collector graduation: open defects and verification gaps

**Start with W1–W5 (replay integrity) and C1–C4 (progress and ownership).**
F1–F5 block claiming complete capture on the affected paths. I1 and Z1–Z4
belong to the incident and elastic offerings; they needn't hold up a smaller
tile library. [Graduation order](graduation0-syn0.gpt63a.md) explains the priorities.

**Baseline: 19 open findings, 22 failing acceptance tests** against
`f1c1a30124defaed03a14129953c8cedb8e4d16d`. W1, W2 and F1 each have two
tests. The [additional checks](#additional-checks) cover build failures,
source risks, contract decisions and missing evidence outside that count.
This tracks the two graduation reviews, not every historical proposal.

## Reproduce and close

The links in the ID column go to checked-in tests. Each asserts the desired
outcome and is individually `#[ignore]` while open. Normal suite success
doesn't cover these cases. Run one group from the repository root on Linux
with two allowed CPUs and the Rust/Lance build dependencies available:

```sh
cargo nextest run --release --locked --offline --manifest-path experiments/durable-wal-replay/Cargo.toml --test graduation --run-ignored only --no-fail-fast --test-threads 1
cargo nextest run --release --locked --offline --manifest-path experiments/shared-recording-exercise/Cargo.toml --test graduation --run-ignored only --no-fail-fast --test-threads 1
cargo nextest run --release --locked --offline --manifest-path experiments/zonal-compio-lanes/Cargo.toml --test graduation --run-ignored only --no-fail-fast --test-threads 1
```

For one case append e.g. `-E 'test(rejected_lance_read_can_retry)'` to the
first command. Confirm the stated failure, not just a nonzero exit. A build
error, affinity failure or timeout during setup is inconclusive. The WAL
tests use disposable logs created by the fixture.

**With each repair:** remove that case's ignore, run the named test normally
and the related positive controls, then record the fixing revision and result
under the same ID. Move closed rows out of the open tables; don't renumber.
Where two tests share an ID, require both. If a product contract changes,
record the decision and what callers can rely on instead.

## Replay and recovery

The [original failure injections](graduation0.gpt63a.md#2-lance-keep-the-process-proof-change-what-success-means)
included an unacknowledged tail. The new probes use finite, separately
acknowledged three-row writes. Missing entries and corruption are deliberately
injected. The defect is accepting damaged history or destroying evidence.

| ID | Observed on the baseline | Required result |
|---|---|---|
| [W1](../../experiments/durable-wal-replay/tests/graduation.rs#L50-L80) | Both IPC and Lance save progress before verification. Accept three rows, reject the next three: retry sees zero. | Leave the last accepted checkpoint byte-for-byte intact on rejection; retry delivers exactly the outstanding three rows. |
| [W2](../../experiments/durable-wal-replay/tests/graduation.rs#L97-L134) | Hide the first or middle Lance data entry. Fresh replay succeeds with 6/9 and writes a checkpoint. | Refuse a gap in retained history. After restoration, recover all nine without skipping ahead. A future archive handoff needs independent coverage proof. |
| [W3](../../experiments/durable-wal-replay/tests/graduation.rs#L136-L140) | Corrupt the middle entry. Lance reports a torn tail, exits successfully at 3/9 and checkpoints. | Distinguish corruption and read failure from an incomplete live tip. Preserve the accepted position; retry the restored suffix. |
| [W4](../../experiments/durable-wal-replay/tests/graduation.rs#L142-L154) | An intact checkpoint from another Lance shard at the same position succeeds with zero rows. | Bind checkpoints to source and shard. Reject foreign, impossible and out-of-range positions without overwriting the checkpoint. Test IPC binding too. |
| [W5](../../experiments/durable-wal-replay/tests/graduation.rs#L156-L180) | Flip one payload byte in the middle IPC frame. Reopening for write succeeded and shrank 13,752 bytes to 4,584, deleting the intact last frame too. | Fail closed and preserve the file. Keep the existing genuinely incomplete final-frame recovery case green. |

## Writer progress and ownership

[Column credit schedules](column-gates0.gpt63a.md#1-one-optional-column-can-still-stop-a-required-producer)
and [tap EOF analysis](column-gates0.gpt63a.md#4-test-two-more-composition-boundaries)
explain which resource is still held.

| ID | Observed on the baseline | Required result |
|---|---|---|
| [C1](../../experiments/shared-recording-exercise/tests/graduation.rs#L36-L69) | With two tiles, an optional array clone and a quiet partial, the next CPU needs external rotation to proceed despite a live reader. | Return credit while the clone is held, without manual rotation. Preserve the full-tile anti-storm control. |
| [C2](../../experiments/shared-recording-exercise/tests/graduation.rs#L81-L116) | A paused formatter blocks an unrelated uncapped `Observability` producer with three spare tiles. | Peer returns before formatter release; account for each event, including any explicit refusal. |
| [C3](../../experiments/shared-recording-exercise/tests/graduation.rs#L119-L131) | Dropping a raw read tile loses the only credit; the next event drops. | Cancellation returns or replaces the capacity. Test unwind as well as ordinary drop when introducing a lease. |
| [C4](../../experiments/shared-recording-exercise/tests/graduation.rs#L134-L152) | Closing a cloned Arrow tap sender during the pin predicate puts an accepted batch behind EOF. | Refuse or deliver that send. No stranded lease or backing allocation after drain. |

## Complete recording and incident selection

See [the moved span](column-gates0.gpt63a.md#2-exercise-5-needs-a-moved-and-entered-span)
and [real field callbacks](column-gates0.gpt63a.md#3-a-common-extra-format-is-real-exact-capture-still-depends-on-routing).
The Registry controls and synthetic decoder tests cannot alone qualify the
direct subscribers or the actual writers.

| ID | Observed on the baseline | Required result |
|---|---|---|
| [F1](../../experiments/shared-recording-exercise/tests/graduation.rs#L154-L228) | Move an uncloned span, **enter before recording**, then update via `current()` and the handle. Row subscriber keeps 0/2 values, Column 1/2; both Registry layers keep 2/2. | Recover the real span metadata on enter and deliver both updates on each subscriber. |
| [F2](../../experiments/shared-recording-exercise/tests/graduation.rs#L238-L242) | `3_i64` becomes `U64(3)` when promoted into Column `status:u64`, despite unpromoted `pos` passing. | Preserve the original tag in full recording, whether or not the field is promoted. |
| [F3](../../experiments/shared-recording-exercise/tests/graduation.rs#L244-L253) | Two `status` occurrences in one event become only the last value in Column. | Recover both in order. Include mixed promoted and fallback occurrences. |
| [F4](../../experiments/shared-recording-exercise/tests/graduation.rs#L254-L258) | Column turns bytes into formatted text. | Decode the original bytes with the bytes tag, independent of debug rendering. |
| [F5](../../experiments/shared-recording-exercise/tests/graduation.rs#L260-L265) | Column accepts application field `origin_thread`; the common decoder hides it as Row metadata. | Return the value or explicitly reject that schema when configuring it. |
| [I1](../../experiments/shared-recording-exercise/tests/graduation.rs#L267-L300) | A nested error and child are exported without the root. All 3,074 rows ingested; zero unresolved parents reported despite one broken link. | Include the ancestor or explicitly report unresolved context. This is a triggered-view defect, not a missing row from continuous capture. |

## Elastic topology

The [routing and barrier review](graduation0.gpt63a.md#4-topology-routing-is-useful-elastic-ownership-needs-repair)
distinguishes stale placement from actual delivery and completion failures.

| ID | Observed on the baseline | Required result |
|---|---|---|
| [Z1](../../experiments/zonal-compio-lanes/tests/graduation.rs#L31-L58) | Ten spill-induced grants after CPU migration all route to the old zone. | Re-evaluate placement at actual rollover, including early grants. |
| [Z2](../../experiments/zonal-compio-lanes/tests/graduation.rs#L80-L123) | After scale-down a stale cursor admits a row to a dormant lane; only explicit flush delivers it. | Fence retirement or arrange automatic service of late admissions. |
| [Z3](../../experiments/zonal-compio-lanes/tests/graduation.rs#L125-L205) | Flush B returns while its primary callback is blocked; A's acknowledgement counted for B. | Serialize or track per-request lane completion. Each caller waits for its own work. |
| [Z4](../../experiments/zonal-compio-lanes/tests/graduation.rs#L207-L227) | A single flush on a single active lane invokes the processor twice. | One `on_flush` per requested cut, distinct from shutdown. |

## Additional checks

These need explicit disposition too. They are **outside the 19 reproduced
findings above**. A decision to narrow an offering must be visible to callers.

| ID | Standing | What would settle it |
|---|---|---|
| B1 | [Build failures](column-gates0.gpt63a.md#checks-and-performance) | Align `zero-registry-frontends` tracing pins and `memory-geometry-allocators` / `predecessor-free-and-flight-recorder` Arrow 58/59 types and locks, or pin historical runs to a complete revision. `cargo check --locked --offline --all-targets` per live manifest. |
| G1 | [Receipt risk](graduation0.gpt63a.md#2-lance-keep-the-process-proof-change-what-success-means) | Replace inferred WAL positions with evidence tied to the actual request; define cumulative counts across epochs. Inject publish-then-error and another tick/close; prove no false acknowledgement or duplicate before retry. |
| G2 | Replay coverage | Compare to an independent receipt/range, require a nonempty burst, catch skipped sequence numbers, and check foreign/impossible offsets on both backends. Keep accepted, scanned, published and synced positions distinct. |
| G3 | [Column storage gap](../../experiments/durable-wal-replay/src/verify.rs#L438-L512) | Retire the stale string-`extra` decoder. Replay real mixed Column output through a fresh process on IPC and Lance, including nonempty typed extras, held buffers and repeated keys. An Arrow view can keep the pool alive. |
| G4 | [Ownership review](graduation0.gpt63a.md#1-column-extract-ownership-leave-policy-replaceable) | Bind zero-copy slices to the actual owner and initialized primitive storage. On reader failure wake blocked producers and fail pending checkpoints. |
| G5 | [Capture scope](column-gates0.gpt63a.md#3-a-common-extra-format-is-real-exact-capture-still-depends-on-routing) | Account for oversized Row spill omissions and wide values. Define projection versus lossless mode; `DropUnknowns` can erase a follows-from endpoint and still reserves space and interns keys. |
| G6 | [Incident semantics](graduation0.gpt63a.md#3-flight-recorder-share-selection-keep-two-retention-strategies) | Bound parent metadata and spill history; compare both real adapters, not the private Row substitute. Exercise manual trigger at a block boundary, quiet stop, overlap and eviction. |
| G7 | [Runtime coverage](graduation0.gpt63a.md#4-topology-routing-is-useful-elastic-ownership-needs-repair) | Verify actual `compio` payload readback, explicit missing-binding behavior and per-grant placement. Synthetic zones on one L3 and `Poll` don't qualify physical NUMA or `io_uring`. |
| G8 | [Performance comparability](graduation0.gpt63a.md#1-column-extract-ownership-leave-policy-replaceable) | Compare current mixed-schema pipelines at matched retained bytes through independent decode. Separate streaming from retaining sinks, paced from unpaced emitters and synced from buffered writes. |
