---
type: ImplementationFlight
title: Native producer rebuild and independent review
description: Commission, review targets and evidence for moving tracing capture onto native multi-producer Lance MemWAL.
resource: /design/tracing/native-build-flight0.gpt62a.md
status: in-progress
generated: { by: 'model:openai/gpt-6.2-astra', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: Commission the producer design, implementation, convention assessment and independent review flight }
  - { resource: 'opencode://ses_dd45fc4a4ffeNi0ZhVS0Xd5pRM', title: Astra producer model and implementation design }
  - { resource: 'opencode://ses_dd45fc49cffeaOjFbnU6yFEeov', title: Sol assessment of OpenTelemetry semantic conventions }
  - { resource: /design/tracing/native-capture0.gpt62a.md, title: Operator-selected multi-producer and archive catch-up contract }
---

# Native producer rebuild and independent review

Start at `fe9ac627`, the [multi-producer design](native-capture0.gpt62a.md) with a per-run `producer_seq` preserved in WAL and archive. The native experiments are controls for the product build. Running a harness under `experiments/` alone does not qualify the rebuilt capture layer.

## Delivery order

1. Astra high designs the complete observation model and native producer storage; Sol high independently assesses the OpenTelemetry conventions for useful names and relationships.
2. Sol xhigh builds the producer. Its first test uses real `tracing` callsites in two OS processes targeting the same dataset. The second joins while the first is still live. A reader-side test witness may inspect native WAL at this point.
3. Astra reviews the landed observation model. G and a separate Sol high review the same core revision independently. Resolve defects against concrete fixtures and record the revised build before proceeding to the replacement tail.
4. With the producer and archive format established, pin the replacement reader design to those interfaces. Demonstrate an offline subscriber resuming distinct run positions after WAL retirement and continuing into live data.

## Evidence to request at review

| Review | Question to decide from code or a run |
|---|---|
| Native data and recovery | Is each durable `(capture_id, producer_seq)` immutable and consecutive within its run, including after rejection, repeated clock values and an ambiguous put reply? What exactly authorizes removing the last WAL copy? Can a stopped/terminated producer be archived without relying on a new event from it? |
| Observation semantics | Do two same-named spans from different runs remain distinct? Can an open/update/enter/exit/close and directed follows-from edge be decoded without confusing parentage with execution or causality? What happens to filtered/unresolved endpoints? |
| Mapper and operator | Can an app configure a right-sized shared fields layout, accept an event on one build, and use another compatible writer against it? Which input values are borrowed, when is `Debug` run, and what is counted if one field is omitted or a full row rejected? |
| Restart into live follow | With accepted `{A:41,B:7}`, order by producer sequence rather than time. While offline, retire A's bookmarked WAL, leave B's hot suffix, archive C's entire lifetime. Require exact per-run suffixes including two equal payloads and an unprompted final seal. Repeating or skipping observations because the storage tier changed fails. |
