---
type: Review
title: Independent review of the reader split and live tail
description: GLM 5.3 review of code 329327ba and docs 1dabc613 against live-tail0 at 1285d11f; architecture, persistence compatibility, CLI semantics, output framing, read-only and handoff safety, with reproduction, positive verification and limits.
resource: /design/reader/review0.glm53m.md
status: draft
generated: { by: 'model:zai-coding-plan/glm-5.3#max', at: 2026-11-28 }
sources:
  - { resource: 'opencode://ses_dde48c1f5ffe5Lcbs4UzH4rcQN', title: Independent GLM 5.3 review pass over the reader split checkpoints }
  - { resource: /design/reader/live-tail0.gpt62a.md, title: Reviewed design proposal at 1285d11f }
  - { resource: /reader/README.md, title: Implementation receipt under review at 1dabc613 }
  - { resource: /reader/src/lib.rs, title: Reader cursor, refresh and page acceptance }
  - { resource: /reader/src/archive.rs, title: Reader archive runtime and cold/overlap reads }
  - { resource: /reader/src/token.rs, title: Token grammar and canonical parsing }
  - { resource: /reader/cli/src/main.rs, title: CLI parsing, framing, wait policy and exits }
  - { resource: /storage/history/src/root.rs, title: Shared root binding, registers, gate and hot copy }
  - { resource: /storage/history/src/archive.rs, title: Shared schema, receipts and range reads }
  - { resource: /storage/memwal/src/lib.rs, title: Check-only scan_single addition }
  - { resource: /capture/src/lib.rs, title: Capture public surface and error mapping after the split }
  - { resource: /capture/src/qualification.rs, title: Reader race, seek and corruption oracles }
---

# Independent review: reader split and live tail

Commissioned review of the implementation at code checkpoint `329327ba` with
docs at `1dabc613`, against [live-tail0](/design/reader/live-tail0.gpt62a.md)
(`1285d11f`) over baseline `2826c536`. I reviewed the working tree, which `jj
diff` confirms equals those checkpoints for all non-`.beads`/`.gitignore`
paths. I changed no implementation, committed nothing, and did not read the
other reviewer's same-wave notes (their `.test-agent/review0-gpt62s` scratch
was not opened).

**Verdict: no correctness defect found in the commissioned areas.** The floor-
cut algorithm, gate discipline, exact-ordinal resume, time latch, output
framing and error privacy match the design closely, and the persistence format
is byte-compatible with the baseline (verified against a real baseline-produced
root, not only by source diff). Findings below are architecture, API-surface,
robustness and efficiency notes — none affects correctness of reads or
durability of writes.

## Findings

### R1 — reader names `lance`/`tokio` directly; history's public API leaks `Dataset` (low, architecture)

- **Where:** [reader/Cargo.toml](/reader/Cargo.toml) lines 9–10; [reader/src/archive.rs](/reader/src/archive.rs) line 69 (`Dataset::open` in reader code); [storage/history/src/archive.rs](/storage/history/src/archive.rs) lines 69–201 (`pub` functions taking `&lance::Dataset`).
- **Reproduction:** `cargo tree --locked -p tracing-lance-reader -e normal --depth 1` shows `lance` and `tokio` as direct dependencies of the reader.
- **Deviation:** the design's Option A arrow is `reader → history` only, with history told to "expose narrowly scoped storage operations for the two callers". The shared implementations do live in history, but because they take `&Dataset` by reference, the reader must open datasets and build its own current-thread runtime, naming `lance` and `tokio` itself. [reader/README.md](/reader/README.md) documents the resulting tree truthfully ("Lance/Arrow/Tokio and `tracing` remain"), so this is a deviation from the design's arrow table, not a hidden claim.
- **Impact:** maintenance only. The `=14.0.3` pin is now repeated in three manifests, and each caller wraps the same functions with its own runtime (capture's multi-thread `Table`, reader's current-thread `Archive`). Read behavior is unaffected.
- **Suggested correction (optional):** have history own the runtime and dataset handles behind a narrow read-only facade (e.g. an opaque `history::View`), or record the accepted deviation in the design/README as a deliberate arrow revision. Not blocking.

### R2 — moved public API and capture error-code drift (low, maintenance; disk format compatible)

- **Where:** [capture/src/lib.rs](/capture/src/lib.rs) lines 9–13 vs baseline `2826c536` `capture/src/lib.rs` lines 18–20; [storage/history/src/root.rs](/storage/history/src/root.rs) lines 293–325 (`read_hot`, `HotBatch`); [storage/history/src/row.rs](/storage/history/src/row.rs) lines 7–19 (`TraceRow`); [capture/src/lib.rs](/capture/src/lib.rs) lines 32–43 (`From<HistoryError>`).
- **What changed:** baseline `tracing_lance` re-exported `TraceRow`, `HotBatch` and `read_hot`; these now live in `tracing-lance-history` with the same signatures. `capture::Error` no longer has a `Gap(u64)` variant (history `Gap` folds into `capture::Error::History`), and malformed-root refusals at initialize shift from `Error::History` to `Error::Invalid`. The design endorses the move ("Move the low-level segment read to history"), and below-1.0 future-forward policy makes the break acceptable; external baseline consumers must migrate.
- **Persistence compatibility verified by source:** `TraceRow` serde field order is identical (history `row.rs` vs baseline `capture.rs`), so WAL JSON bytes are unchanged; the feed derivation in [storage/history/src/root.rs](/storage/history/src/root.rs) lines 220–224 is byte-identical to baseline (including the `bits == 0 → 1<<126` guard); the `Descriptor` field set/order, `Head`/`Floor`/`Seal`/`Phase` register shapes, table column order/types/nullability, receipt key and one-append-per-segment `k+1` cadence are all unchanged. New validation is a strict superset (schema-field equality in `receipt`, `Seal::check` chain bounds, predecessor receipt in `verify`) that holds for baseline-written data, so old roots remain readable and new maintenance adds checks, never writes.
- **Reproduction (synthetic, mine):** replayed a root produced by the **baseline-built** binary (implementer's `.test-agent/reader/baseline.pFldyf/root`, reading only its data): `tail --once` emitted ordinals 1–3 from the retired (cold) table rows; `--after tl1:<gen>:2` emitted exactly the suffix; tree names/sizes/mtimes identical before/after. Exit codes 0/1 as specified.
- **Impact:** in-tree callers were already migrated (`capture/examples/timed.rs`); only out-of-tree users of `tracing_lance::read_hot`/`TraceRow` notice.
- **Suggested correction:** none required; optionally note the API migration in [capture/README.md](/capture/README.md)'s consumer-facing section (it already points readers at the new home).

### R3 — internal `unwrap()` on state-machine invariants in the reader (low, robustness)

- **Where:** [reader/src/lib.rs](/reader/src/lib.rs) lines 186, 269, 302, 309, 333, 354 (`window`/`seen_table`); [reader/src/archive.rs](/reader/src/archive.rs) line 63 (`runtime`).
- **Reproduction:** none reachable by input. I traced each: `window` is `Some` after the `refresh` at open and is only cleared on paths that return `Contended` before any page work; `seen_table` is set by every successful `refresh` before `observe_gate` can run; `Archive::runtime` is `Some` until `Drop` takes it, and `Drop` cannot interleave with `run`. Hostile storage content reaches typed error paths, not these.
- **Impact:** a future refactor that clears `window` or `seen_table` on a new path would turn a silent invariant break into a library panic, which the no-panic posture for the CLI cannot mask (panics abort the process with no safe stderr line).
- **Suggested correction:** replace with `expect("reader invariant: …")` messages (or `debug_assert!` plus explicit error) so any future regression is diagnosable rather than a bare `unwrap` backtrace. Cosmetic; no behavior change.

### R4 — per-call runtime construction and repeated identity re-reads (low, efficiency; inherited)

- **Where:** [storage/memwal/src/lib.rs](/storage/memwal/src/lib.rs) lines 159–165 (`scan_single`) and 296–301 (`runtime()` builds a fresh current-thread runtime per call, then `Root::store` builds a fresh `LocalFileSystem`); [reader/src/lib.rs](/reader/src/lib.rs) lines 199 and 240 plus [storage/history/src/root.rs](/storage/history/src/root.rs) line 262 make each idle poll re-open and re-parse `identity` two to three times.
- **Reproduction:** source reading; observable cost per hot copy and per 250 ms idle poll in follow mode. Bounded work — no correctness effect; the design itself says idle rechecks cost I/O and asks to measure before caching.
- **Impact:** per-poll overhead only. The reader's own Lance runtime is already reused (`Archive` holds one); the memwal side inherits baseline `scan`'s per-call pattern rather than reusing it.
- **Suggested correction (optional):** let `tracing-lance-history` hold one runtime per `Root`/reader for memwal scans (or accept a caller-supplied one), and fold the refresh's start/end `recheck()` into one binding check per observation point if measurement ever justifies it.

### Notes (no action)

- The CLI's open-retry loop never gives up in follow mode on `SourceBusy`. This is by design (follow is not EOF, no liveness detection); the once mode is bounded at eight. Documented in [reader/README.md](/reader/README.md).
- `Step::AtTip` is unreachable in `Mode::Once` (the README example's `unreachable!` is sound): `examined ≤ once ≤ window.head.end` at all times, so `window.head.end == examined` forces `once == examined`, which returns `Done` first. Verified by invariant tracing and by the passing drain fixtures.
- `read_hot` (history) now decodes JSON outside the shared gate, where baseline decoded inside — an improvement within the documented "shared gate protects copying" contract.

## Commissioned focus areas — what was checked

- **Crate architecture and interface.** Arrows match Option A's homes: history owns row codec, schema, receipts, root binding and both check-only reads; capture keeps layer/queue/worker/recovery and its test-only failpoints at effecting call sites; reader owns cursor/selection; CLI owns argv, wait and stdout. Normal-dependency trees (run, not just claimed) exclude capture and `tracing-subscriber` from reader and CLI. Deviations: R1 (direct lance/tokio) and R2 (moved API). The blocking surface matches the design's sketch (`Reader::open(path, id, Start, Mode)`, `poll → Step`, `Record` with token); pages are owned, no callbacks, no waits in `poll`, drop never joins capture.
- **Persistence compatibility.** Verified by source diff (R2) and by replaying a baseline-produced root in place (R2 reproduction). Maintenance behavior is unchanged: worker/lifecycle diffs are import-and-constant only; retire keeps floor-before-unlink under the exclusive gate; `verify` adds a predecessor-receipt check that is read-only and holds for baseline data. All nine active capture tests re-run green, including process-cut recovery, reply loss, wrong-row refusal and byte-trigger restart.
- **CLI exact checkpoint, time/once/follow.** Token grammar (`tl1:uuid:u64`) enforced with 61-byte cap, canonical lowercase UUID, no leading zeros, overflow and multi-component rejection (unit test plus my probes). `--since` accepts exactly `YYYY-MM-DDTHH:MM:SS[.f¹⁻⁶]Z`, rejects bare dot, offsets, leap second (`b[17] > '5'`), pre-epoch and >6 digits (unit tests plus my bad-month/7-digit/year-0000 probes → exit 2). `--since`+`--after` conflict → usage. Once freezes the opening validated tip; token==tip exits 0 empty (probed); ahead-of-tip refuses with `ahead_of_tip` exit 1 (probed); wrong-generation token refuses `wrong_generation` (probed). The time selector latches at the first `captured_us >= since` and never filters afterwards; ties keep ordinal order (fixture with times `[9,11,11,8,12,12,9,12]` re-run green).
- **Output framing and partial-write exits.** One compact JSON object + LF per row, keys `generation,segment,ordinal,after,row`, `fields_json` as stored string, full-precision integers (probed output inspected). Writes go through an unbuffered clone of fd 1; `write_all`+flush per frame; a partial write or EPIPE returns `output_io` and exits 1 without retry or destructor re-flush (unit test plus real closed-pipe subprocess test). No banners/progress on stdout; success leaves stderr empty.
- **Read-only guarantees.** `Root::open` and register reads use `O_NOFOLLOW|O_NONBLOCK` read-only opens with 16 KiB bounds; the table path is stat-checked before Lance opens it, and a missing table yields `source_missing` without creating anything (test plus my probe). I could not syscall-trace (out of scope), so I used the stronger-than-suite check: name/size/**mtime** snapshots around reader-only runs over a chmod'd read-only root — identical before/after, and any attempted mutation would have failed with permission errors rather than succeeded silently.
- **Archive/hot handoff safety.** The reader samples F→L→H in order, pins the floor version (never the latest commit) for cold rows, checks the endpoint under the gate, and replans the *same* next ordinal when retirement overtakes a candidate. `try_hot` holds the shared gate only for floor/head/seal reads and the single-entry payload copy, releasing it before decode, table access, overlap comparison and output. The overlap comparison is the read-only counterpart of `verify` without sync. Retirement races (floor advanced between sample and gate; deletion intent while directory exists; consumer holding an owned page across unlink) are exercised by the qualification suite I re-ran. Design's four reviewer traps — lock tenure across Lance/output, visible-commit-as-verified, page-equals-acceptance, atomic multi-file snapshot — are each specifically handled or refused.
- **Error handling.** One safe code per class at each boundary; `poll` is sticky after failure while earlier pages stay valid; `NotFound` → `source_missing` vs other I/O → `source_io`; memwal causes map to `invalid_wal` without chains; capture's coarse `Error` preserved. Empty intact genesis is `Done(0)`/exit 0; missing roots/tables refuse without substitution. "Let it fail" posture kept (no catch-and-print).
- **Bounds and diagnostic privacy.** Pages ≤64 rows, rows ≤64 KiB, segments ≤4 MiB (under MemWAL's 5 MiB entry cap), registers and receipts ≤16 KiB, tokens ≤61 bytes, no history-wide collects; documented unbounded costs (manifests, directory enumeration, I/O) are stated, not denied. stderr prints only static usage or `tracing-lance: <code>`; clap diagnostics (which could echo argv) are discarded and replaced; `--help` output contains no values. The reader scopes a `NoSubscriber` for its synchronous Lance work and documents the residual boundary honestly. My probes confirmed no argv, token or secret echo on usage, source and output-error paths.

## Positive verification

Commands run from the checkout at the reviewed checkpoints (warm target; one
incremental test-profile rebuild of ~4½ minutes was the only significant
build):

```sh
cargo nextest run --locked -p tracing-lance            # 9 active, 9 passed (1 ignored fixture child)
cargo nextest run --locked -p tracing-lance-reader --tests   # 2 passed (token grammar, binding)
cargo nextest run --locked -p tracing-lance-cli --tests      # 3 passed (time parse, partial frame, subprocess tail)
cargo tree --locked -p tracing-lance-cli -e normal --depth 1
cargo tree --locked -p tracing-lance-reader -e normal --depth 1
cargo run --locked -p tracing-lance --example timed -- .test-agent/reader/review.lVDJAW/root
```

Synthetic probes (mine, not the suite's): full cold replay, exact suffix
resume, token==tip, ahead-of-tip, wrong-generation token, uppercase UUID,
year 0000, month 13, 7-digit fraction, extra token component, unknown flag,
no subcommand — all with the expected stdout frames, exit codes (0/1/2) and
static-only stderr — against a chmod'd read-only root produced by the current
`timed` example, plus the baseline-produced root replay in R2. Tree
name/size/mtime identity held for every reader-only run.

## Limits

- I did not run `cargo fmt`, Clippy, or the full workspace suite (including
  memwal's tests); those rest on the implementer's receipt. I re-ran the 14
  reader/CLI/capture tests most relevant to the commissioned areas.
- No syscall trace, no strace, no power-cut or multi-host evidence; my
  read-only check is chmod + metadata identity, which cannot see an attempted
  then-failed write (it would surface as `source_io`, not silence).
- The baseline-compatibility probe used the implementer's baseline-produced
  root (its data only; their logs and strace were not read). I did not rebuild
  the baseline binary myself.
- I did not re-verify the implementer's separate non-workspace consumer
  claim; the built `caller` binaries exist in `target/debug` but were not run
  by me.
- Lance 14.0.3 internals are trusted as pinned, per the design's cited source
  check; upstream behavior beyond the pinned APIs was not audited.
- Coordinated rollback at/after a consumer's token, UUID reuse across roots,
  and hostile-filesystem scenarios are design-acknowledged blind spots, not
  implementation gaps; I have nothing to add beyond the README's statements.

Nothing in the working copy was modified except this review document and my
gitignored `.test-agent/reader/review.lVDJAW` scratch; no commits were made,
and `.beads`/`.gitignore` were untouched.
