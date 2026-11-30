---
type: ImplementationReceipt
title: Replay and follow tracing rows by generation and ordinal
description: Read-only library and JSONL command for exact resume and captured-time selection across Lance and sealed WAL.
resource: /reader/README.md
status: locally-verified
generated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-28 }
updated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd63c926affe0GYw36xowfNPcA', title: Document append-only span updates and compatibility with pre-update histories }
  - { resource: 'opencode://ses_dd674c30effekpNnE0EF2Xni6t', title: Document optional reader diagnostics, once-only failures, and subscriber callback timing }
  - { resource: 'opencode://ses_ddb609eb7ffexO5HCXcqryPASk', title: 'Link the crash, pressure and latency witnesses for a local timeline sink' }
  - { resource: 'opencode://ses_dde5b54a0ffefdBmEOPyMVesmK', title: Implement the split, qualify live and resumed reads, and verify old capture roots in place }
  - { resource: 'opencode://ses_dde3055fdffeuorF9N1JostoRX', title: Implement and test reader options for archive endpoint checks and newer-head polling }
  - { resource: 'opencode://ses_ddb8e5371ffe67670Xf5mtMPNY', title: Implement and qualify the advisory sealed-tip probe and opt-in timer policy }
  - { resource: 'opencode://ses_ddc30b371ffesZEEOfrEh1ShHN', title: Clarify the wait options after independent review and link the measured timer trial }
  - { resource: /design/reader/live-tail0.gpt62a.md, title: Design and its qualification obligations }
  - { resource: /design/reader/file-watch0-syn0.gpt62a.md, title: Sealed-tip probe and independent full-check plan }
  - { resource: /design/reader/review0.gpt62s.md, title: Independent reader review and malformed-receipt counterexample }
  - { resource: /capture/README.md, title: Capture and verification before WAL retirement }
  - { resource: /capture/src/qualification.rs, title: Real archive, WAL, retirement, and exec process-cut fixtures }
  - { resource: /reader/cli/tests/tail.rs, title: JSONL subprocess and pipe acceptance fixture }
---

# Read a trace history

`tracing-lance-reader` follows a local [capture](../capture/README.md) without starting a writer, flushing a queue, claiming a MemWAL epoch, or finishing recovery. It reads **sealed** rows and emits them in global ordinal order. Run under the same effective user as the producer; independently configure the producer's **canonical absolute root** and non-nil generation UUID. Do not move, alias, externally edit, or restore the root; use private local Linux storage under controlled ancestors. A stopped producer remains readable, but it cannot seal any records still in its queue.

`kind` is an extensible string, not a closed enum. New captures can include `span_update` deltas alongside `span_open`, `span_close`, and `event`. The reader and CLI pass row kinds through without folding them. Old histories need no migration and don't gain updates retroactively. A sink that doesn't interpret a kind can preserve it verbatim and advance its checkpoint only after accepting it.

For the next read path, see the [native MemWAL tail roadmap](../design/reader/native-memwal-tail0.gpt62a.md). Its first question is which newly written rows another process can read through Lance's tailer and integrated scanner before they reach the base table.

## Command

From the checkout, for an already initialized source:

```sh
ROOT=/home/operator/private/trace
GEN=61d01258-32d7-4e8d-bbf3-05b495620170
cargo run --locked -p tracing-lance-cli -- tail --root "$ROOT" --generation "$GEN" \
  --since 2026-11-28T08:24:13.250000Z
cargo run --locked -p tracing-lance-cli -- tail --root "$ROOT" --generation "$GEN" --wait=probe
cargo run --locked -p tracing-lance-cli -- tail --root "$ROOT" --generation "$GEN" \
  --after "tl1:$GEN:12" --once
```

With neither selector, `tail` starts at the beginning. Follow drains the available history and looks for new seals, including a final seal with no subsequent writes; idle or stopped is **not** EOF. `--once` freezes the sealed tip validated at successful open; later seals and retirements do not extend that cut. Intact empty genesis is a successful empty finite result. Finite reads retry contention every 250 ms and fail `source_busy` after eight consecutive no-progress contentions. Neither follow nor once deliberately waits between pages.

- **`--wait=poll`** is the unchanged follow default: sleep 250 ms at idle or on contention, then do a full poll.
- **`--wait=probe`** opts into timer-only follow: check the floor and sealed tip every 50 ms at idle, and do a full poll when either point changes. An independent monotonic deadline also requests a full poll after 2 s at idle (250 ms with `--check-archive-predecessors`), even if every probe says unchanged. Contention uses timed retries from 1 ms up to 250 ms without a terminal retry budget, resetting on successful work. The intervals do not bound scheduling, storage I/O or blocked output. There is no filesystem watch. Both explicit wait modes are rejected with `--once`.

- **`--since`** includes the first row whose capture time is at or after the threshold, then includes **all** later ordinals, including rows with lower times. Equal payloads and equal times are not deduplicated. Specify `YYYY-MM-DDTHH:MM:SS[.ffffff]Z` at or after the Unix epoch, with no fraction or 1–6 digits. Offsets, leap seconds, invalid dates, and excess precision are refused. It is neither a standing filter nor a seal-time selector. A finite search with no match emits nothing; follow keeps seeking. Until the sink has accepted a first row, restart with the time selector again.
- **`--after`** is an exclusive exact position, not a timestamp. Format: `tl1:<lowercase canonical hyphenated non-nil UUID>:<decimal u64>` with no leading zeros (except `0`, before the first row). The root and expected generation are still required. A token for another generation or beyond the sealed tip is refused; `--since` and `--after` cannot be combined. Never reuse a UUID for a different history.
- **`--check-archive-predecessors`** (off by default) also checks the prior receipt of each observed latest and floor commit. It can refuse a contradictory archive at the tip even if no rows are requested. This adds version/receipt metadata work, not a full archive audit. Checks on the floor itself, cold rows, and WAL/table overlap apply with or without the flag.
- **`--no-reobserve-newer-head`** disables the immediate retry in follow when a refresh validates the unchanged cut but also sees a newer seal under the shared gate. With this flag, default polling waits for the next 250 ms check; `--wait=probe` requests a full poll at the next 50 ms probe tick because the reader already saw a newer seal. Either way, polling validates a fresh cut before extending it; this setting has no effect on `--once`.

Each stdout frame is one compact UTF-8 JSON object followed by LF, with `generation`, `segment`, `ordinal`, `after`, and `row`; `fields_json` remains a stored string inside `row`. There are no progress, idle, error, or shutdown frames. JSON integers keep their decimal digits; JavaScript consumers should take the restart position from `after` as text, not reconstruct it from a rounded `Number`. A successful per-frame write and flush means *offered*, not consumed or durable. Exit status: **0** finite completion, **2** usage, **1** source or output failure (including a broken pipe). The command has no on-disk checkpoint and writes no final marker on signal termination.

**Persist the token only after accepting that row and all earlier selected rows.** Reopen after the last accepted token to resume even from the middle of a segment that has moved from WAL to Lance. Discard any incomplete final frame (or truncate it before appending to a file); do not retry a partially written frame on the same stream. To guarantee exactly-once sink effects across a crash, commit sink effects and token atomically, or deduplicate on `(generation, ordinal)`.

## Library

Depend on `tracing-lance-reader` at the workspace path or reviewed revision. Run and drop it on a blocking thread outside Tokio. `Reader::open(&Path, Uuid, Start, Mode) -> Result<Reader, ReadError>` validates the root and opening cut. `Reader::poll(&mut self) -> Result<Step, ReadError>` does not call a row sink or deliberately sleep, and returns no borrowed storage handles. Consumer code decides when to retry, stop, or save a position. For example, a finite resume with sink-managed acceptance:

```rust
use std::{path::Path, thread, time::Duration};
use tracing_lance_reader::{Mode, ReadError, Reader, Record, Start, Step};
use uuid::Uuid;

fn replay(
    root: &Path,
    generation: Uuid,
    after: &str,
    mut accept: impl FnMut(&Record) -> Result<(), Box<dyn std::error::Error>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut reader = Reader::open(root, generation, Start::After(after.parse()?), Mode::Once)?;
    let mut busy = 0;
    loop {
        match reader.poll()? {
            Step::Rows(page) => {
                busy = 0;
                for record in page {
                    // Your sink decides when to persist record.token().to_string().
                    accept(&record)?;
                }
            }
            Step::Progress => busy = 0,
            Step::Done(_) => return Ok(()),
            Step::Contended => {
                busy += 1;
                if busy == 8 { return Err(ReadError::SourceBusy.into()); }
                thread::sleep(Duration::from_millis(250));
            }
            Step::AtTip(_) => unreachable!("finite reader"),
        }
    }
}
```

`Reader::open` uses `ReaderOptions::default()`. For explicit options, pass a `ReaderOptions` as the final argument to `Reader::open_with_options(path, generation, start, mode, options)`. From the defaults, `.check_archive_predecessors(true)` enables the extra archive checks, and `.reobserve_newer_head(false)` opts out of immediate re-observation in follow. The two settings are independent.

`Step::Rows(Vec<Record>)` is nonempty and owned; `record.row` is the original typed `TraceRow`. `record.segment`, `record.generation()`, `record.ordinal()` and `record.token()` expose its position. `Token::new(generation, ordinal)`, `FromStr` and `Display` use the same address as `--after`. `Start::SinceUs(u64)` takes UTC microseconds since epoch. `Step::Progress` means poll again without waiting. By default it includes the case where the shared gate saw a newer head than the drained cut; this is a reason to resample, not permission to read from that head. `Step::AtTip(u64)` in follow and `Step::Done(u64)` in once report the validated cut, **not** acceptance tokens. `Step::Contended` requests a delayed retry; an open that could not validate the cut can return `ReadError::SourceBusy`. A returned page advances the in-memory scan, not the sink. On partial acceptance, keep consuming the same page or abandon it and reopen after the last accepted token. After a source error, reopen to retry; earlier pages are unaffected.

`Reader::needs_poll(&mut self) -> Result<bool, ReadError>` is optional for Follow waiters. After a full `AtTip`, it checks the source bindings and samples the retirement floor and sealed tip without reopening Lance or taking the gate lock. `false` means those two points still match the validated cut, **not** that the source has been validated again. The head's writer phase and the floor's deletion flag are not read boundaries. `true` means call `poll` and remains set until then; the probe never advances the cursor. Call on the same blocking thread as `poll`, and keep an independent monotonic deadline to call `poll` regardless of probe results: a Lance-only change can leave both points unchanged. A direct `poll` always retains its full semantics; `Once` cannot use the shortcut.

The reader library's own default-off `diagnostics` feature emits root `reader.open` and once-per-handle `reader.failed` events on the caller's dispatch. A first latched failure from `poll` or `needs_poll` can call the subscriber synchronously before returning. `poll` releases any read gate first; `needs_poll` never acquires it. Busy retries, successful idle checks and rows stay silent. See [operation fields and sink routing](../capture/routing.md#operation-events). This adds no CLI flags or output.

## What authorizes a read

The reader chooses the **verified retirement floor**, not the latest visible commit, as the source of truth for cold rows. It samples floor, latest table receipt, and sealed tip in that order; this is not an atomic snapshot. It pins the floor version, checks the requested segment and predecessor receipts, and validates typed addresses and schema of the requested rows. Above the floor it walks sealed metadata and copies at most one whole validated WAL entry under a nonblocking shared gate. It closes the gate before decoding trace-row JSON, accessing the table, handing off the page, or writing output. If retirement overtook the candidate it replans the same next ordinal against a new proved floor. A copied segment covered by the sampled latest receipt is checked against the committed typed data before emission. A visible, incorrect append is not an alternate source for missing WAL.

With archive predecessor checks enabled, each open or refresh also validates the immediately prior commit of each distinct non-genesis archive endpoint (latest and floor) in its pinned Lance lineage. It compares those predecessor points with known history positions. This adds at most two predecessor receipt checkouts per observation; receipt validation may walk manifest metadata, but does not take rows or recursively check older receipts.

`invalid_root`, `root_binding`, and `wrong_generation` distinguish source identity refusals. `source_missing` is a missing root, initialization register, or table path observed by the local opener; `source_io` classifies observed local I/O failures. `ahead_of_tip`, `invalid_history`, `invalid_archive`, and `invalid_wal` refuse invalid coverage, observed regression, or damaged required storage. Lance does not expose every backend failure as a distinct safe code. Usage and source errors do not echo paths, arguments, tokens, payloads, or backend error chains. Keep output destinations as private as the source; no global subscriber or automatic telemetry is installed. The library scopes synchronous archive tracing on its calling thread, but **does not guarantee silence for upstream work on other threads or under a host's global tracing/logging setup**.

A page has at most 64 rows; cooperating WAL payloads are bounded at 64 KiB per trace row and 4 MiB per segment, plus IPC and temporary decode/overlap copies. This is not a process-memory, directory enumeration, manifest, or total-storage bound. The time seek scans its prefix; an exact seek in the hot suffix can walk one metadata step per poll. This is not an audit of skipped payloads, a hostile-filesystem boundary, or a retrospective comparison of retired table payloads with already deleted WAL. A fresh reader cannot detect a coordinated rollback to a consistent prefix at or ahead of its checkpoint, or distinguish histories deliberately reusing a UUID. No external watermark, external Lance mutation/compaction support, or power-loss guarantee.

## Implementation and checks

At `329327ba`: [capture](../capture/) owns mutation/scheduling; [history](../storage/history/) owns the bound root, row format, receipts and read-only access shared by capture and reader; [memwal](../storage/memwal/) owns the raw opaque IPC shard; `reader` owns position and selection; [cli](cli/) owns the wait policy and JSONL. No disk migration, table schema or producer cadence change. Locked normal Cargo trees of reader and CLI exclude `tracing-lance` capture and `tracing-subscriber`; Lance/Arrow/Tokio and `tracing` remain. A separate non-workspace consumer with only reader and UUID dependencies resumed ordinals 2–3.

On Linux 7.1.0-debplus.1, Btrfs, Rust 1.99.0 and pinned Lance 14.0.3, fmt, all-target Clippy, and **19** active Nextest tests passed. The two ignored entrypoints executed as children of their process-cut tests. Synthetic observations:

- Frozen cut 8 with cold `(0,3]`, overlap `(3,6]`, and WAL-only `(6,8]`: exact offsets 0, 2, 3, 4, 6, 8 selected the corresponding suffix. Time threshold 11 included `[2,3,4,5,6,7,8]` despite ties/backward sampling; threshold 13 sought past 8 and found the final shutdown seal at 9 with no subsequent wake. `--once` still stopped at 8.
- An independent producer advanced the floor to 6 after the reader's opening sample but before its next gate attempt, with the retired directory still present. The reader resumed the same ordinal 5 from cold data; another reader accepted just 5 and resumed `[6,7,8]`. Retirement and reopen/unlink completed while an owned hot page was retained. A shared gate excluded retirement in the original capture test. The exact schedule *inside* MemWAL copying was not instrumented.
- Real parked WAL, table and retire subprocesses were read before death, after SIGKILL, and after normal owner recovery, with no reader-driven recovery or duplicate rows. Wrong table values with the correct receipt, corrupt typed ordinals, regressions, missing required WAL, and multi-entry sealed shards were refused. Deep exact seek did not decode skipped shards. Tests did not inject every Lance transaction/error variant.
- An actual live CLI subprocess piped a span, event and close into a JSON parser; reopening the stopped root after the first accepted frame matched the remaining two. Checked escaped newline, nullable fields, `u64` precision, a real closed pipe, simulated partial frame failure, safe error paths and unchanged source names/bytes. The stopped, chmod-read-only root made **in place** by the pre-split `2826c536` producer emitted `[2,3]`; targeted `strace` showed no source mutation in that run. This is process and local filesystem evidence, not power-cut qualification or an audit of all instrumentation.

The [reader probe tests](src/tests.rs) count zero archive observations across 128 probes at a stopped tip, even while the gate is held, and distinguish a newer head seen under the gate from the cut validated with either newer-head option. The [capture fixtures](../capture/src/qualification.rs) park an exec producer during real preparation, raw WAL append and seal publication. Only the advanced `head.tip` makes the next suffix visible: followers first sampling it in `Preparing` or `Ready` match the finite reference at ordinals 65–67. A floor-only move also requests a poll; clearing deletion intent alone does not. A contradictory archive receipt at an unchanged tip remains invisible to the probe and trips the next strict full poll. These are correctness checks, not idle-cost or wake-latency measurements.

The [CLI fake-clock tests](cli/src/wait/tests.rs) exercise deadline priority after early and late timer wakes. With a real source and unchanged registers, they remove the tip's seal and observe a full-check failure at the selected deadline: 250 ms in default poll, 2 s in probe, and 250 ms in strict probe. A final seal after an unchanged probe survives gate contention and drains the same JSONL as finite replay, with no new write after unlock. The [CLI subprocess fixture](cli/tests/tail.rs) parses complete frames, resumes after the accepted token, and checks closed pipes in default and probe runs. At `76d37acc`, 31 active workspace tests passed; the two ignored process entrypoints were exercised by their parent tests.

In the [paired timer trial](../design/reader/probe-trial0.gpt62a.md), both modes delivered the same 40 sparse frames. Probe reduced local p95 seal-to-frame latency from about 245 ms to 49 ms. On a stopped, three-row capture it used less idle CPU with default checks, but more with `--check-archive-predecessors`. The [reader correctness review](../design/reader/probe-review0.gpt62s.md) and [wait-policy review](../design/reader/probe-review0.glm53m.md) approved the opt-in trial.

The [timeline sink experiments](../design/reader/kubeless-assessment-handoff0.gpt62s.md#what-the-timeline-experiments-established) follow those rows through a local SQLite commit: recovering after a lost commit reply, resuming a stalled page or pipe after unlink, and measuring seal-to-commit latency with and without a backlog.

```sh
umask 077
mkdir -p .test-agent/reader
export TMPDIR="$PWD/.test-agent/reader"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=4 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
cargo +stable fmt --all -- --check
cargo +stable clippy --locked --workspace --all-targets -- -D warnings
cargo +stable nextest run --locked --workspace
cargo +stable tree --locked -p tracing-lance-reader -e normal
cargo +stable tree --locked -p tracing-lance-cli -e normal
rkt check --okf reader/README.md capture/README.md storage/memwal/README.md
```
