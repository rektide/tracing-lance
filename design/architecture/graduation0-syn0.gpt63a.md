---
type: DesignSynthesis
title: "Graduation order after Exercise 5 and the WAL trials"
description: "What to extract first, what to repair immediately and the evidence needed before each offering takes responsibility for a recording."
resource: /design/architecture/graduation0-syn0.gpt63a.md
status: advisory
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d60670e10ffeGUw7Rv6aNNZ2pC', title: 'Join the two graduation assessments and preserve the outstanding findings as runnable repair cases' }
  - { resource: /design/architecture/defects.md, title: Live repair register with tests and closure criteria }
  - { resource: 'opencode://ses_d5a0e63aeffew9pLyrJ8PnmXqc', title: 'Independent Astra High review with replay and elastic-lane fault controls' }
  - { resource: /design/architecture/graduation0.gpt63a.md, title: Independent assessment and four promotion boundaries }
  - { resource: /design/architecture/column-gates0.gpt63a.md, title: New release results and cross-feature counterexamples }
  - { resource: /design/architecture/toolkit-synthesis0.gemini-4-neon.md, title: Proposed shared acceptance criteria }
  - { resource: /experiments/shared-recording-exercise/README.md, title: Hardened comparison suite }
  - { resource: /experiments/durable-wal-replay/src/bin/replay_reader.rs, title: Recovery and checkpoint order in both readers }
  - { resource: /experiments/durable-wal-replay/src/lance_wal.rs, title: Missing-entry and torn-tail handling }
  - { resource: /experiments/zonal-compio-lanes/src/elastic.rs, title: Concurrent flush accounting and dormant worker control }
---

# Graduation order after Exercise 5 and the WAL trials

**Extract Column first. Fix replay checkpointing first.** The first is a
choice about what library to maintain. The second is about preventing a
reader from silently stepping past evidence it never accepted. They can
proceed independently.

At `f1c1a301`, all 92 tests across five release suites passed. The most
valuable result is that Row and Column can serve the same reader without
sharing their memory layout. Keep that freedom. The [independent Astra
review](graduation0.gpt63a.md) and [release probes](column-gates0.gpt63a.md)
agree on the following priorities.

## Recommended order

| Order | Smallest useful offering | Before depending on it |
|---|---|---|
| 1. **`crates/column`** | Configurable tiles, origin-bound checkout, recycling and Arrow conversion. Keep the existing workload as an external consumer. | A held optional array must not stop publication of a different partial tile. A cancelled read must return capacity. Preserve repeated promoted fields, signed types and bytes under the full recording profile. |
| 2. **`crates/lance`** | A separately built retained-WAL writer and reader, initially one writer and one confirmed stream. | Refuse holes and corrupt interiors; advance a source-bound checkpoint only after acceptance. Compare receipts to independent replay under a lost reply, epoch change and restart. Include actual Column extras. |
| 3. **`crates/flight-recorder`** | Incident selection with copied Row history and leased Column history. | Test the real adapters on identical nested requests. Bound the tracking of ancestors as well as payload bytes. Report missing context. Full continuous recording must work even if no trigger fires. |
| 4. **`crates/topology`** | Extract placement separately if a second consumer needs it. Keep the elastic worker controller and `compio` adapter independently testable. | Route on actual grants, fence lane retirement, and identify acknowledgements by request and lane. Test spill rollover during migration, late writes after scale-down and overlapping flushes. |

The performance case for two embedded offerings survived the schema change.
On this machine the [fresh mixed Layer comparison](column-gates0.gpt63a.md#checks-and-performance)
favored Column by about 4.3×. With a retaining Lance MemTable, Row won the
16K trial. **Ask how long the consumer will keep the bytes** before choosing
a layout. A streaming consumer can borrow; a retaining one needs an explicit
pin budget, detachment or a growing pool.

## What would change the order?

- If explaining incidents is the first user-facing goal, advance flight
  recording ahead of Lance. It can justify itself entirely in RAM.
- If restartable event sourcing is the first consumer, prioritize the Lance
  tests immediately on Row. Don't wait for Column to move.
- If two assemblies need the same CPU map, extract that map now. A useful
  placement helper doesn't require committing to the elastic scheduler.

## Next assignment

Use the [defect register and checked-in reproductions](defects.md#reproduce-and-close)
for this work. W1–W5 and C1–C4 are the first two repair groups; the register
also tracks capture, incident, topology and build findings beyond this assignment.

> Start with the [missing-entry and failed-verification controls](graduation0.gpt63a.md#2-lance-keep-the-process-proof-change-what-success-means).
> Save a known-good accepted checkpoint. Hide an interior entry, corrupt a
> separate copy, and reject an otherwise intact recording. In all three cases
> require a specific failure and no checkpoint advancement. Restore the data
> and recover exactly the outstanding suffix. Reject a foreign checkpoint.
> Keep first failure and retry evidence for both backends.
>
> In Column, make the [held-array schedule](column-gates0.gpt63a.md#1-one-optional-column-can-still-stop-a-required-producer)
> pass without releasing the optional array or forcing a manual rotation.
> Preserve the anti-storm control. Run the same moved-and-entered span and
> promoted-field cases against both Registry layers and both direct subscribers.
> Move the tile engine once those boundaries are explicit.

The tests above concern **which promises survive composition**. They don't
require a universal batch type or an all-at-once migration of the experiments.
