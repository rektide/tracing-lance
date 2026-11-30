---
type: Review
title: Independent G review of the native tail reader and CLI
description: G review of the replacement native/2 reader and tail CLI at da9a91b1 against the build contract, with a probe-starved live-follow contrary witness and a hand-laid framing oracle.
resource: /design/reader/native-tail-review0.glm53.md
status: draft
generated: { by: 'model:zai-coding-plan/glm-5.3#max', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd25ad09affe1D832xDoz8Xe7c', title: Independent G review of reader acceptance, scheduling and CLI behavior }
  - { resource: /design/reader/native-tail-build0.gpt62a.md, title: Reviewed build contract for replay and follow }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Flight commission, qualified producer handoff and reader review gate }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Implementer qualification report under review }
  - { resource: /reader/src/lib.rs, title: Reader open, opening cut, sweep scheduling and failure classes }
  - { resource: /reader/src/cursor.rs, title: Offered cursor, physical seek, split entries and hot miss reconciliation }
  - { resource: /reader/src/bookmark.rs, title: Canonical books, acceptance validation and limits }
  - { resource: /reader/src/tests.rs, title: Reader unit witnesses for cut freeze, fairness and error classes }
  - { resource: /reader/cli/src/main.rs, title: CLI surface, book file, exit codes and unbuffered stdout }
  - { resource: /reader/cli/src/frame.rs, title: JSONL v1 framing of every row key and field value }
  - { resource: /reader/cli/tests/tail.rs, title: Exec restart, syscall races, pipe backpressure and framing oracle }
  - { resource: /storage/native/src/wal.rs, title: Hot reads, extent sampling, registration and dirent budgets }
  - { resource: /storage/native/src/archive/view.rs, title: Verified cold reads, coverage pinning and receipt catalog }
  - { resource: /storage/native/src/archive.rs, title: One-slot-per-receipt validation behind exact boundary lookups }
  - { resource: /experiments/native-tail-checks/perf/README.md, title: Recorded cost, turn and ownership measurements }
  - { resource: /experiments/native-tail-checks/races/tail_syscalls.c, title: LD_PRELOAD syscall witness used by the CLI race tests }
---

# Independent G review of the native tail reader and CLI

**Verdict: qualify the reader stage at `da9a91b1` for the supported model, with the scoped limits listed below. No blocking defect found.** This G review of the [build contract](native-tail-build0.gpt62a.md) was commissioned by the [reader gate](../tracing/native-build-flight0.gpt62a.md#reader-build-in-progress) of the native build flight. It read the product and tests at evidence tip `86e6a43d` and verified by diff that every commit between the reviewed build `da9a91b1` and that tip touches only documents, experiments, the reader README and an example stub — reader/CLI/native product code is byte-identical, so the implementer's recorded suite runs at `da9a91b1` transfer to the tip. The later dispatch commit (`17bf54d4`) and the parallel same-wave Sol review (`native-tail-review0.gpt62s.md`) were not read; this review is independent of both. The product's own maintained account is the [reader guide](../../reader/README.md); where that guide and this review agree, the agreement is independent.

Scope of this review: interface, cursor/accepted-vector validation, framing fidelity including partial pipe output, follow/finite error behavior including command examples, fairness and bounded resources, and actual process acceptance. The [implementer's checks](native-tail-check0.gpt62s.md) were treated as claims to verify against code, not as facts to repeat; per project practice I did not rerun the full suite, and I added one contrary witness of my own where a real run answers a question code reading cannot.

## Verified independently

| Area | Verified fact (code and tests read at the tip; witness where noted) |
| --- | --- |
| Public interface | `Reader::open/step`, `Step`, `Mode`, `Record { advance, row }`, `Bookmark::empty/accept` with `Clone`/`Display`/`FromStr` and re-exported native value types all match the contract signatures. `open` takes the book by shared reference and snapshots positions; the caller's book is never mutated. `open`/`step` refuse a Tokio context with `RuntimeContext`; `step` never sleeps; one outstanding call via `&mut self`; outer `Err` is sticky (`stopped`); `Rows` is nonempty, owned, and survives later steps, reader drop and physical retirement (held-page tests). Legacy surface is gone: the CLI test rejects `--since/--after/--wait/--root/--generation`. |
| Accepted vector | `accept` checks source, v4 run IDs, and exactly `seq == last+1` (1 for a new run) with checked arithmetic; duplicates, gaps, foreign advances and exhaustion refuse without mutation, per run independently. Canonical bytes round-trip; the rejection table in `bookmark.rs` covers version, syntax, UUID canonicality, order, leading zeros/signs, overflow and trailing bytes; 4 MiB and 65,536-position limits are enforced before allocation, in both parse and live acceptance, and the reader refuses unrepresentable member counts explicitly (`MemberLimit`) rather than starting an unsavable subscription. The CLI reads `--after-file` bounded (cap+2, one optional terminal LF, no other whitespace trimmed) and never writes it; command tests pin the file bytes unchanged. |
| Opening cut | `open` freezes P0 runs ∪ discovery ∪ positive book keys, samples each registered run once through the shared `sample_hot_extent` (registration + one streaming `read_dir` to EOF with the real bit-reversed-name parser, irrelevant names counted, stages ignored, vanished canonical names retained as evidence), then takes P1 and sets `E = max(sampled, P1.coverage.through_entry)` per member. Once cannot grow: the boundary branch resolves the receipt whose `through_entry` equals E and clamps at **its** `through_seq`; a P2 past E helps locate but not extend (unit test with a late appender and a real owner). Incomplete-without-evidence runs are excluded from Once; receipt-only runs read cold; fresh book keys resolve to `unknown_run`/`run_unavailable`/regression classes, never silent discard. |
| Cursor discipline | `S` (offered), `(e,b)` (next slot, sequence before that slot) and `E` are kept separate; `S` never advances on a miss or seek; a mid-entry bookmark passes the slot's *before* sequence to `read_hot` and skips `S-b` rows — the contract's B:7-in-slot-5 example is exercised with real producers. `ahead_of_cut` is decided only from verified data (the E receipt boundary or a validated entry end), never from an unreadable slot; missing slots reconcile through `read_hot_expected`'s same-slot retry, a pin refresh, and `uncovered_slot` otherwise; split entries retain `(e,b)` and re-read with skip; the jump over newly covered entries moves only the physical seek, never the logical cursor and never past E in Once; `u64::MAX` exhaustion is represented explicitly with checked adds. |
| Framing | The golden `v1-narrow.jsonl` is byte-identical to the contract's own example. All row keys emit including nulls; `u64`s (captured_us, producer_seq, span/parent/thread refs) are decimal strings; `line` is a JSON `u32`; `related` is null or `{capture_id, span_id}`; `fields` is an ordered array preserving duplicate names and custom slots; `text`/`omitted` are strings, `bool` a JSON boolean, `i64/u64/i128/u128` exact decimal strings, `f64` 16 lowercase hex digits of `to_bits()` (−0, ±inf, NaN payload, subnormal pinned in goldens), `bytes` lowercase pair hex, `decimal128` an object with a signed coefficient string and integer precision/scale. Stock, narrow-typed, custom-typed and tagged-JSONB layouts produce identical frame bytes; no JSONB dumps and no float coercion. |
| Partial pipe output | One `write_all`+`flush` per frame on an owned clone of the stdout fd — no line buffer, no flushing destructor that could replay a partial frame. Unit tests pin short-write-then-`EPIPE` without retry and no flush after error; the subprocess witness blocks a real 4 KiB pipe mid-frame (12,743-byte frame), retires the extent while blocked, then drains, kills, and EPipe variants: exact 67 rows, resume at 2–67 from the last accepted line, `output_io` exit 1, unterminated bytes never counted as a frame, dataset and book unchanged under read-only permissions. |
| Follow/finite errors and exit codes | `Done`/`Partial` are terminal Once results emitted only after healthy obligations are exhausted; `Partial` iff any selected/discovered run failed. Failure classes are bounded, stable, carry the run ID, are reported once per quarantined run per handle, and healthy siblings continue; an idling partial Follow stays a subscription (Follow never returns `Done`). Exit codes match the contract: 0 help/complete finite, 2 command/book syntax (USAGE-only stderr — no argv echo), 1 binding, I/O, invalid resume (`foreign_bookmark`, ahead), finite partial, and output failure including EPIPE. `Idle(d)` is bounded wait advice, never EOF; a blocked write stops stepping without locks or producer throttling. |
| Fairness and bounded resources | One storage visit per step, ≤64 rows per run per visit, tightly sized output vectors (capacity==len asserted), the verified extent fully consumed/dropped before rotation (`into_rows`, remainder dropped in `offer`), at most one live delivery extent (perf: peak 1 across 262,144 split rows), cursors/queues O(runs), budgets: 65,536 members, 1,048,576 dirents per traversal on every reader-path enumeration, 64 MiB/4,096-row WAL object caps. The scheduler keeps a fixed round length, appends new members behind current work, coalesces refreshes, never resets the 1 s deadline on data, and (the `da9a91b1` fix) counts pin-version growth, newly registered parked runs and new admissions as progress so a ready run is never slept behind an advisory refresh. The flight's per-run promise holds: B's first live row and late C are delivered while A's cold backlog is still draining, with no catch-up barrier. |
| Process acceptance and seams | Real exec producers with gates, a separately driven owner, and a genuine `LD_PRELOAD` libc witness: open-before-unlink (ENOENT → exact cold retry), fd-acquired-then-unlinked (link count 1→0, all 5,000 bytes still read), and a deliberate stale-fd negative control (EBADF → `hot_read_failed` + `partial`, exit 1, healthy sibling still delivered). Normal dependency trees of `tracing-lance-reader` and the CLI contain only native storage, tokio, uuid/thiserror and CLI-side serde/clap/hex — no capture, SQLite, Kubeless or OTel runtime (lance and capture are dev-dependencies only). |

Receipt boundary soundness, checked because the Once clamp depends on it: [`ArchiveReceipt::validate`](../../storage/native/src/archive.rs) enforces exactly one physical position per receipt, `previous.through_entry + 1 == position.entry == through.through_entry`, chained from the empty prefix, so every archived slot boundary has a receipt and `coverage_at_entry`'s exact-equality lookup cannot miss a healthy boundary in `native/2` as shipped.

## Contrary witness: probe-starved quiet follow

Question code reading could not close: with a real clock, does the contractual "at least once per monotonic second" authoritative round actually deliver a parked run's new row when **no advisory signal can see it**? A WAL-only append changes neither the membership stamp (`_mem_wal`) nor the archive stamp (`_versions`); the global probe is blind to it by construction, and the rotating per-run probe (one run per 50 ms tick) can be starved by run count.

Driver (scratch, disk-backed, outside the repo because a crate under `.test-agent/` would collide with the workspace root): provisions a private default-layout `native/2` dataset with 80 registered runs, publishes one row per command to the data run as one-row WAL entries, and never runs an archive owner — zero receipts, constant membership and archive stamps for the whole experiment. Harness: real `tracing-lance tail` (Follow, no book) with stdout on a pipe; each trial appends one row after a quiet window and timestamps arrival of the LF-terminated line; every delivered line is compared byte-for-byte against a frame laid out by hand from the contract's v1 rules for values chosen by this review (duplicate names across slots, `i64::MIN`, `u64::MAX`, `i128::MIN`, `u128::MAX`, empty and non-empty bytes, `omitted`, −0.0, NaN payload `fff8000000001234`, subnormal, embedded LF/quote, non-ASCII file, cross-run `related`, tied `captured_us`).

A first attempt with 40 runs and a fixed 1.6 s quiet period was **not** a valid starvation: the trial cadence (~2.0 s) phase-locked to the 40 × 50 ms = 2 s probe rotation, and the measured ~400 ms latencies were the rotating probe delivering, not the authoritative round. The corrected run widened the rotation to 80 runs (4 s period) and varied quiet periods (1.4–2.1 s) so the probe phase drifts:

- 6/6 appends delivered in 107–610 ms (mean 422 ms), bound 1.5 s;
- every frame, including the opening-cut row, byte-identical to the hand-laid oracle;
- stderr empty, process alive throughout, no lines during quiet windows.

Six consecutive sub-700 ms deliveries are incompatible with probe-rotation-only delivery (uniform over 0–4 s); the ≤1 s authoritative cadence is doing the work end-to-end. This is the real-clock confirmation of the per-second forced round and of the `da9a91b1` fix family on the shipped CLI. Linux 7.1.0-debplus.1, btrfs, 16 CPUs, shared host, unoptimized dev profile; the CLI was rebuilt from the checkout (no-op — already current for the reviewed cut).

## Findings

No blocking defects. In severity order:

1. **Minor — `Reader` drop inside a Tokio context panics.** `open`/`step` return `RuntimeContext` in an async context, but dropping the handle there hits `Runtime`'s own "cannot drop in a blocking context" panic. The contract and the reader README do tell the caller to open/step/**drop** outside Tokio, so this is a documented sharp edge rather than a violation. Suggested follow-up: an explicit `close()`/drop guard that parks runtime shutdown off the async thread, or a documented panic contract. Not gating.
2. **Minor — Once boundary lookup is coupled to one-receipt-per-slot.** The boundary branch turns a missing exact-E receipt into a source-wide `ReadError::Archive`. That is sound for `native/2` (validated above), but the flight already names coalesced multi-entry receipts as future format work; that evolution must revisit `coverage_at_entry` or this becomes a spurious source-wide failure. Record it with the format contract, not as a reader defect.
3. **Observation — quiet WAL-only appends rest entirely on the forced round.** The global advisory probe cannot see them (membership and archive stamps only), and the rotating per-run probe is O(runs) slow. Verified delivery ≤ ~0.7 s at 80 runs; the cost is one full unpark round per second, which the README already prices. No change needed; keep the "while stepped" caveat visible — a caller that stops stepping stops the deadline service by design.
4. **Observation — the 1,048,576-dirent cap's error path is unit-tested only with in-memory iterators** (disclosed by the implementer). The counting logic (`bounded_dirents` wrapping discovery, registration, inventory and the sample) is verified by inspection; a real million-dirent filesystem fixture was not run by either of us.
5. **Trivial — untracked residue.** An empty `reader/cli/src/wait/` directory (mode 0700) sits in the checkout, leftover from a removed module. Not tracked by jj; harmless. Tidy locally.

## Qualification limits (scoped)

- Supported model, unchanged from the producer qualification: private, unmoved, cooperative local Linux dataset at Lance 14.0.3 `native/2`; no power-loss, external-mutation, rollback or cloud claim; delivery is offered, not accepted, and the reader provides no exactly-once effects.
- Cold open strictly verifies retained history and grows with it: 12.227 s at 1,024 one-row entries with 69 MB of manifests (recorded at `2446e883`); unchanged authority does not rescan historical bodies (forty unchanged checks per tier read zero bodies). A bookmark at the end still pays the strict open.
- Split replay revalidates the whole verified extent per 64-row page (a 4,096-row entry costs 64 decodes); measured 262,144 rows / 4,096 pages with one peak live delivery extent. Budgets bound visits, buffers and enumerations, not total RSS or Lance-internal allocations.
- Waiting deadlines are scheduling bounds, not I/O or pipe-stall SLAs; a blocked output stops the reader without throttling producers.
- Books are portable text for one incarnation only, and large books are file-based.

## Trusted, not repeated, or out of scope

- The implementer's formatting/Clippy/Nextest/CLI-subprocess runs at `da9a91b1` and `2446e883` were not rerun (product identity to the tip verified by diff instead). The opt-in cost harness and its hash-pinned recordings were read and their design checked, not repeated. The `LD_PRELOAD` race tests were validated by reading the shim and the assertions around it, not re-executed.
- Out of scope by commission: the producer/archive side of the seam (qualified at `61063f67`), the superseded pre-replacement reader reviews ([review0.glm53m.md](review0.glm53m.md), [review0.gpt62s.md](review0.gpt62s.md) cover that lineage), and the Kubeless advisory the flight plans next. The [WAL resume research](wal-resume0.gpt62a.md) remains useful background for why the reader persists only logical positions.

## Reproduce the witness

```sh
sh ~/.cache/opencode/tmp/native-tail-review0/run.sh
```

The scratch (driver, harness, README, run dataset) lives in the operator-approved disk-backed temp root, outside the repository, and is identified by this review's session. It builds the CLI at the reviewed cut plus the driver against the checkout by path, then runs the probe-starvation and framing trials. The implementer's locked reproduction commands are in the [check report](native-tail-check0.gpt62s.md#reproduce) and the [perf harness](../../experiments/native-tail-checks/perf/README.md).
