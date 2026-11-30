---
type: Experiment
title: Native tail cost, turns, and owned pages
description: Locked Linux filesystem witness for finite replay, periodic follow work, and peak delivery buffers.
resource: /experiments/native-tail-checks/perf/README.md
status: experimental
generated: { by: 'model:openai/gpt-6.2-sol', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd2717fa4ffee7qvtvfqSgbqC2', title: Integrate the cost witness and recheck the final Follow scheduler }
  - { resource: 'opencode://ses_dd2704a34ffe7gzIubNGiPwWUB', title: Build and run the opt-in reader cost witness }
  - { resource: /design/reader/native-tail-build0.gpt62a.md, title: Native tail contract and finite measurement gate }
  - { resource: /experiments/native-producer-checks/perf-README.md, title: Producer baseline for strict archive open and manifest growth }
---

# Native tail cost, turns, and owned pages

On a private local Linux filesystem, from the checkout with a stable input
worktree, run the opt-in witness with stable Rust, `lld`, Bash, GNU coreutils,
and Python 3:

```sh
experiments/native-tail-checks/perf/run.sh
```

The runner uses the existing workspace lock and dev profile with debug info
disabled. It builds the Rust witness with `diagnostics` and the real CLI
without diagnostics. It leaves executables, complete logs, JSONL frames and
native fixtures under `.test-agent/native-tail-perf/run.*`. The run records the
base commit and SHA-256 hashes of the input worktree files; it refuses if those
inputs changed during the build. To smoke-test before doing the full history
and ownership replay, set `TAIL_PERF_TIERS=1,4 TAIL_PERF_SPLIT_RUNS=2`.

## Exactly what runs

- **History 1/64/256/1,024.** One run, one row per verified entry, one owner
  receipt per entry, WAL retained. At each tier, three fresh processes open the
  dataset: native source bind / strict archive open / discovery / WAL name
  sample / closing pin and 40 unchanged authoritative refreshes; reader Once
  replay from empty; reader Once from an exclusive bookmark at the last row.
  Reader open is logged both end-to-end and in its bind, strict audit and cut
  phases. The native timings isolate the name sample from the closing pin. Set
  1,024 beside the [producer baseline](../../native-producer-checks/perf-README.md#measured-comparison),
  whose 17.317 s was *strict open*, not replay. Fresh process does **not** mean
  a cold kernel cache. The fixture grows serially, and manifest bytes are
  logical bytes, not allocated blocks or table size.
- **Follow 1/64.** Both fixtures start with the same history: one receipt with
  a retained one-row WAL entry and a bookmark already at that row. Additional
  registered runs are empty. After a priming sweep, take 40 quiet ticks, paced
  by 50 ms sleeps outside the timers, and require two or more forced rounds.
  Then deliver a backlog of 256 single-row hot entries, pacing at 10 ms per
  hot page so that authoritative rounds must also run during delivery. In the
  64-run case the quiet writer appends after A's 32nd hot page and B must be
  delivered before the backlog drains. In the 1-run control only A exists:
  deliver its additional row after the backlog drains. Between consecutive
  offers for A, a full queue rotation is the call bound, including parked-run
  calls. Native counters distinguish registration checks, inventories,
  successful hot decodes, cold API reads and archive extent reads. The strict
  initial historical read is the positive control. Quiet and flood may check
  an unchanged archive head but cannot reopen its historical bodies.
- **Split 64.** Exactly one 4,096-row hot extent in each of 64 registered runs,
  no archive. Require all 262,144 rows, each page exactly 64 rows and its
  actual capacity exactly 64, and all 4,096 split verification reads. Check
  round bounds and the peak decoded delivery buffers. The driver deliberately
  keeps the first page per run (up to 64 such pages, not reader-held rows),
  drops the reader, and checks all held pages again. This measures logical
  buffer ownership, not process RSS, Arrow internals or the kernel cache.
- **Frames and unlink.** A separate two-run fixture has 128 and 2 rows. Real
  `tracing-lance tail --once` subprocesses bracket archive and owner-driven
  retirement of both canonical WAL entries. The Rust witness holds pages
  across retirement and reader drop. Python checks all 130 LF frames against
  their expected logical contents, then compares exact full frame bytes by
  `(capture_id, producer_seq)` and writes a SHA-256. This is not a descriptor
  race or a field-layout golden. The fixtures use the native writer's awaited
  appender and encoder directly for precise slot sizes, not tracing admission.

## Logs

`summary.csv` reports nearest-rank p50/p95/max in nanoseconds, calculated from
`raw.csv`. Steps include native verification and offer construction; the drain
wall time also includes the caller's key/content checks and reporting overhead.
Pacing sleeps and fixture preparation are excluded from the timed steps. Wall
times describe this host and workload, not a release latency threshold.

`raw.csv` uses tagged records:

| Tag | Fields after scenario |
| --- | --- |
| `timing` | phase, index, elapsed ns |
| `metrics` | phase, registration checks, discoveries, inventories, extent samples, hot attempts, hot entries, cold reads, archive extent reads, strict opens, archive refreshes, forced checks, visits, pages, peak entry buffers, peak output capacity |
| `storage` | strict opens, discoveries, extent samples, registration checks, inventories, archive refreshes, strict archive extent reads, archive extent reads after strict open |
| `manifests` | count, total logical bytes |
| `quiet-tick` | index, step calls, native run visits, forced checks (those last two are tick deltas) |
| `turns` | flood step calls, largest A visit gap, largest A step-call gap, A pages at B delivery, visits since B append |
| `ownership` | pages held after dropping reader, summed held capacity, peak live caller-owned pages, max visit gap (not measured for frames) |
| `run` / `delivery` | phase, per-run last/count/digest with run ID, or aggregate count/digest |

The raw `metrics` rows are cumulative within one reader (use phase subtraction
to isolate stepping). `hot_attempts` and `hot_entries` include the strict
audit's reads of retained WAL. Digests in the Rust rows are FNV-1a over the
fixture data and, in aggregate, ordered run IDs. IDs vary across runs, so the
aggregate digest changes across regenerated fixtures; fixtures are checked
against their expected counts and complete logical contents in the harness.

## Recorded run

2026-11-30, Linux 7.1.0-debplus.1 x86_64, AMD Ryzen 7 5800X, btrfs;
Rust stable 1.99.0, unoptimized dev build without debug info. Input was the
reader worktree on `3d5e266bd08f50d5f6dbe51fef4e41303f9e9873`, with product
changes not yet committed. Exact input hashes, not just the base commit,
identify the measured build. The shared host was not isolated. See the
[host and revision](recorded/revision.txt), [input hashes](recorded/inputs.sha256)
and [executable hashes](recorded/executables.sha256). The complete
[raw CSV (gzip)](recorded/raw.csv.gz) and [percentiles](recorded/summary.csv)
are preserved; full fixtures, frame bytes and logs are in the local
`.test-agent/native-tail-perf/run.UBaKgLeD/`.

Native open phases, including the strict initial audit of the archive and
retained WAL:

| Entries | Bind | Strict open | WAL cut sample | Logical manifest bytes |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3.86 ms | 10.65 ms | 0.24 ms | 5,609 |
| 64 | 5.53 ms | 563.19 ms | 0.39 ms | 389,341 |
| 256 | 5.51 ms | 1.961 s | 0.82 ms | 4,677,492 |
| 1,024 | 11.16 ms | 14.914 s | 2.67 ms | 69,009,724 |

All tiers delivered exactly their expected whole-run rows and zero after-last
rows. All forty unchanged refreshes at each tier read zero historical bodies.
At 1,024 entries, the unchanged refresh p50/p95/max was 10.37/23.33/33.75 ms;
whole replay **after open** took 5.619 s and after-last drain took 0.047 ms.
Both finite invocations paid for a fresh strict open before draining.

| Runs | Quiet tick p50/p95/max | Forced quiet rounds | Quiet archive extent reads after open |
| ---: | ---: | ---: | ---: |
| 1 | 0.073 / 1.287 / 2.176 ms | 2 | 0 |
| 64 | 0.732 / 1.037 / 30.872 ms | 2 | 0 |

The nearest-rank p95 of forty ticks can miss both forced rounds; the max and
per-tick counters show work that a quiet percentile can hide.
The 64-run flood kept A within a 64-call rotation; quiet B arrived after A's
44th page, 74 native visits (166 ms here) after B's append. The one-run control
stayed within one call and delivered the additional row on its next visit.

Split replay delivered **262,144 rows in 4,096 pages**, exactly 64 successful
extent decodes per run, in 245.72 s (step p50/p95/max: 52.59/80.05/260.14 ms).
Peak decoded delivery buffers: **1**. Every output `Vec` held 64 rows with
capacity 64. The caller peaked at 65 pages (64 saved plus the current offer);
the 64 saved pages remained intact after reader drop. In the separate frame
fixture both saved pages survived physical WAL retirement and reader drop.
All 130 hot/cold CLI frames matched byte-for-byte by key; see the
[frame digest](recorded/frames.sha256).

## Full rerun at product `2446e883`

[Revision and machine](recorded-2446/revision.txt), [input file hashes](recorded-2446/inputs.sha256),
[raw CSV (gzip)](recorded-2446/raw.csv.gz), [percentiles](recorded-2446/summary.csv),
[binary hashes](recorded-2446/executables.sha256) and [130-frame digest](recorded-2446/frames.sha256).
The reader, CLI and native product sources were committed; the opt-in harness
files were uncommitted and are identified by their hashes. The later
`da9a91b1` scheduler fix affects only Follow after an advisory refresh.

| One-row entries | Native strict open | Streaming WAL cut sample | Whole replay after open |
| ---: | ---: | ---: | ---: |
| 1 | 13.35 ms | 0.98 ms | 7.23 ms |
| 64 | 468.72 ms | 0.38 ms | 322.62 ms |
| 256 | 2.900 s | 0.85 ms | 2.327 s |
| 1,024 | 12.227 s | 7.53 ms | 5.194 s |

At 1,024 the after-last reader spent 12.217 s opening and 0.155 ms draining
zero rows; the unchanged refresh p50/p95/max was 9.76/11.14/12.75 ms. Forty
unchanged checks at each tier read zero historical bodies. Quiet tick
p50/p95/max was 0.069/0.675/2.213 ms (one run) and 0.723/0.937/32.436 ms
(64), with two forced quiet rounds in each case and no history body scan.
B arrived after A's 72nd flood page with 184 A pages still pending, 47 native
visits after B's append and within A's 64-call turn bound. Split replay took
221.65 s: 262,144 rows, 4,096 offers and hot decodes, one live delivery extent,
64-row vectors with capacity 64, caller peak 65 pages. All 130 CLI frames again
matched byte-for-byte by key before and after owner-driven physical retirement.

The Follow-only rerun at the corrected scheduler `da9a91b1` ([raw CSV](recorded-follow-da9a/raw.csv),
[percentiles](recorded-follow-da9a/summary.csv), [revision and executable hash](recorded-follow-da9a/revision.txt))
passed with both quiet cases forcing two rounds and reading no historical
bodies after open. Quiet tick p50/p95/max was 0.077/0.850/2.311 ms (one run)
and 1.986/60.908/109.303 ms (64). During the 64-run flood B arrived at A page
74 (182 A pages still pending), 96 native visits after B's append, and the
largest gap between A offers remained 64 calls. This rerun was shared with a
separate Rust build; do not interpret the timing differences as regressions or
improvements. Run just these phases by invoking the built witness as
`tail_cost follow PATH RUNS` for `RUNS=1` and `64`; collect stdout in `raw.csv`
and pass `--timings-only` to the summarizer. The full runner still requires
and verifies the CLI byte-equality gate.
