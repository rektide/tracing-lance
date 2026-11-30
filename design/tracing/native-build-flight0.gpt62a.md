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
  - { resource: 'opencode://ses_dd4545c6fffeCb7QiWzyJyIvRs', title: Sol xhigh product implementation and integrated qualification }
  - { resource: 'opencode://ses_dd4526345ffewATuq8fcgMEJng', title: Sol independent storage preflight on conditional writes and safe WAL reclamation }
  - { resource: /design/tracing/native-capture0.gpt62a.md, title: Operator-selected multi-producer and archive catch-up contract }
---

# Native producer rebuild and independent review

Start at `fe9ac627`, the [multi-producer design](native-capture0.gpt62a.md) with a per-run `producer_seq` preserved in WAL and archive. The native experiments are controls for the product build. Running a harness under `experiments/` alone does not qualify the rebuilt capture layer.

## Delivery order

1. Astra high designs the complete observation model and native producer storage; Sol high independently assesses the OpenTelemetry conventions for useful names and relationships.
2. Sol xhigh builds the producer. Its first test uses real `tracing` callsites in two OS processes targeting the same dataset. The second joins while the first is still live. A reader-side test witness may inspect native WAL at this point.
3. Astra reviews the landed observation model. G and a separate Sol high review the same core revision independently. Resolve defects against concrete fixtures and record the revised build before proceeding to the replacement tail.
4. With the producer and archive format established, pin the replacement reader design to those interfaces. Demonstrate an offline subscriber resuming distinct run positions after WAL retirement and continuing into live data.
5. **Post-build architecture review, Astra xhigh.** After the producer/reader corrections and archive-to-live qualification are recorded, mark this flight `build-qualified` and give a fresh reviewer the exact final tracing-lance revision and the current `~/src/kubeless` checkout. Commission a written assessment at `design/tracing/kubeless-rearchitecture0.gpt62a.md` and link it here. Identify what, if anything, would be worth rebuilding atop Kubeless: compare the shipped shard fan-in, archive maintenance, cancellation/worker ownership and optional downstream effect handling with concrete upstream interfaces. For promising candidates show the new owner and call path, what existing code disappears, what WAL/receipt/bookmark guarantees still belong to Lance or its callers, cost, failure behavior and a deciding experiment. Rank candidates against keeping the shipped design. This review is advisory and is triggered by completion of the whole build, not merely the first green producer run.

Use Sol for auxiliary work on this project. The operator explicitly excludes Terra, including as a fallback. Keep the named Astra and G/Sol reviews in their assigned roles.

## Evidence to request at review

| Review | Question to decide from code or a run |
|---|---|
| Native data and recovery | Is each durable `(capture_id, producer_seq)` immutable and consecutive within its run, including after rejection, repeated clock values and an ambiguous put reply? What exactly authorizes removing the last WAL copy? Can a stopped/terminated producer be archived without relying on a new event from it? |
| Observation semantics | Do two same-named spans from different runs remain distinct? Can an open/update/enter/exit/close and directed follows-from edge be decoded without confusing parentage with execution or causality? What happens to filtered/unresolved endpoints? |
| Mapper and operator | Can an app configure a right-sized shared fields layout, accept an event on one build, and use another compatible writer against it? Which input values are borrowed, when is `Debug` run, and what is counted if one field is omitted or a full row rejected? |
| Restart into live follow | With accepted `{A:41,B:7}`, order by producer sequence rather than time. While offline, retire A's bookmarked WAL, leave B's hot suffix, archive C's entire lifetime. Require exact per-run suffixes including two equal payloads and an unprompted final seal. Repeating or skipping observations because the storage tier changed fails. |

## Architecture decisions for the build

The implementer starts from the [Astra design](producer-build0.gpt62a.md) (`3f978f64`) and the [conventions review](otel-conventions0.gpt62s.md) (`24ed727c`). These are the cross-cutting decisions I want preserved when the implementation differs from the sketch:

- **One schema that an ordinary reader can use.** Run identity, sequence, observation kind and span references are table columns. Application mapping owns the `fields` payload, never `producer_seq`. Use standard Arrow children or real `lance.json`; a field omitted during mapping doesn't turn a surviving event into a drop. Prefer optional PID in the start marker's fields. The durable data should make sense to someone opening the Lance table without our Rust types. A local Rust preflight round-tripped a real `lance.json` field containing duplicate names, `i64` and `u64::MAX` through a durable native put and a `WalTailer`. The implementation also owes the archive readback through its actual configured writer.
- **Two ways to observe the same work.** The chosen first writer uses native WAL-only mode. This lets independent processes read active writes and lets one archive owner publish typed history. A storage-only query reads published base rows in this configuration; writer-local/SSTable `LsmScanner` results from experiments on a different configuration aren't its freshness guarantee. Do not add a per-viewer materialization or use hot scan offsets for resume.
- **One proof for both cleanup and catch-up.** The acceptance boundary between producer and tail teams is a pinned archive catalog derived from actual data commits. It must be authoritative enough to reclaim the WAL *and* to seed a new reader that knows no current shard IDs. Base data and covered range share a commit. A stop marker, the greatest physical entry observed, or a side file updated independently can't replace that proof. A reader racing reclamation refreshes and requests the same `(run, next_seq)`; if storage is corrupt, it must never silently skip a range.
- **Useful after a long run, not just correct at twelve rows.** A first open may validate retained history. On a quiet, long-lived follow, keep validated immutable prefix state across checks. Report any remaining cost proportional to all historical rows on every poll as a scale limitation. The native file layout and schema contract leave room to improve page reads, group archives or index receipts later without changing the caller's logical bookmark.
- **Keep the acceptance vocabulary visible.** Queue admission, durable WAL reply, archive coverage, row offered to a reader, and the caller's last accepted sequence answer different questions. The prompt "what survived?" should have a concrete witness and a read-only answer at each necessary boundary. Producer restart gets a new UUID; it cannot fix uncertainty by resubmitting an old row under a new identity and claiming exactly-once effects.

### Publication correction at the Lance pin

The [storage preflight](native-storage-preflight0.gpt62s.md) found a source-level counterexample to the buffered `ShardWriter` choice in the initial design. A local put can make the final WAL object visible and then fail; the buffer can retain that same batch for another trigger. One producer could then see an error while its rows appeared in two physical entries. The preflight inspected upstream source; it did not execute this failure.

Use one direct, serial, awaited native `WalAppender::append` per product batch. On an uncertain return, terminate publication for that run. The deterministic product gate is an error **after the final object exists**, followed by another barrier and shutdown. The landed range must be discoverable once in the archive; no second physical slot may contain those occurrences. Before-publication failure must yield no fabricated rows. Validate an unclaimed native shard before mutating it. For final cleanup, inventory exact physical slots under the settled run lock; a manifest hint alone cannot account for an already trimmed prefix. Reopening and reading after a concurrent unlink must retry the same logical occurrence against refreshed archive coverage.

## Handoff for the tail stage

The implementation under review is `ea2f2ce7`, following the native replacement in `e703f4b2`. The [public capture guide](../../capture/README.md) describes setup, whole-event callbacks and the archive owner. The independent reviews are of this same cut; the next implementation receives one joined correction list.

For the new reader, keep fetched positions private and make the caller's saved position explicit. A useful public example would accept A:41 and B:7, quit, reopen from that bookmark, read entirely archived C, and follow the next hot A row. The CLI must make it clear how to construct the same bookmark from *accepted* frames without treating a successful stdout write as an acknowledgment. Define finite replay against a documented per-run cut and membership set; don't promise an atomic global snapshot of concurrent shards. Have the tail designer state how work per poll scales with the number of idle runs and how a blocked output affects admission.
