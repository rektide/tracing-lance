---
type: ExperimentReceipt
title: From sealed head to committed timeline event
description: Paired strict followers on one live stream per trial separate the benefit of a faster idle wake from the cost of a serial sink under load.
resource: /design/reader/timeline-latency0.gpt62a.md
status: local-process-observation
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb3ea8c0ffeAaEDY647WTZYO4', title: Run and verify the paired sparse and burst comparisons through SQLite commit }
  - { resource: /design/reader/timeline-acceptance0.gpt62a.md, title: Transactional sink and restart across retirement }
  - { resource: /design/reader/timeline-pressure0.gpt62a.md, title: In-flight ownership and limitations of pipe-based measurements }
  - { resource: /design/reader/probe-trial0.gpt62a.md, title: Original sparse source schedule and final-rename sampler }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: Distinguish wake from drive and durable acceptance }
  - { resource: /reader/README.md, title: Authority of full poll and meaning of the resume token }
  - { resource: /reader/cli/src/wait/tests.rs, title: Unchanged-hint deadline and final-seal tests rerun with this trial }
---

# From sealed head to committed timeline event

**The faster wake survived a real transaction on the sparse stream:** p95 seal-to-commit was 63–64 ms with probe versus 258–259 ms with poll. The full-check deadline was 250 ms for both. When seals arrived faster than either sink could accept them, most of the wait for a row occurred **before its parser timestamp**, while the same sink was still servicing earlier rows.

## Two followers per source, one decision per row

At `4b895ced8b0772427b4fd47ef13e1f205c331de7`, after the [commit/kill witness at `f65c1441`](timeline-acceptance0.gpt62a.md) and the [stalled-page and pipe witness at `4b895ced`](timeline-pressure0.gpt62a.md), we ran the existing [interactive sparse writer and publication sampler](probe-trial0.gpt62a.md#two-followers-same-final-rename) with the first wave's unmodified buffered sink. Each trial had a fresh private root. Two persistent `tracing-lance tail` processes opened it from genesis with the same generation and `--check-archive-predecessors`. `--wait=poll` sleeps 250 ms at idle; `--wait=probe` samples hints every 50 ms with an independent 250 ms deadline. A positive hint requests a full poll; the settings match the idle deadline, not the number or phase of actual validations. Neither policy waits between returned pages.

Each CLI wrote LF-terminated JSONL to an 8,192-byte pipe to its own sink. The sink read buffered stdin, parsed one complete line, slept the specified delay (if any), opened `BEGIN IMMEDIATE`, checked the previous cursor, inserted the original frame and event, updated the cursor to the supplied `after` string, then committed. Separate SQLite files; DELETE journal, `synchronous=FULL`, plain inserts. Separate threads drained the post-commit ACK streams throughout, including while the producer was busy. No ACK went to a reader. Compared with [the pressure trial](timeline-pressure0.gpt62a.md#what-stayed-in-flight), no byte-at-a-time reads, process stops or pipe inspection in the timing path.

The writer generated event field `n` and explicitly flushed one row per segment; automatic flush, table and cleanup intervals one hour, byte trigger off. Discard ordinal 1 from the timings but verify it in each database. Three **within-source** comparisons:

- **Sparse, no added delay:** seed 76, uniform 150–490 ms sleep after both preceding commits (the original sampler waited for both parses). Ordinals 2–41, 40 pairs; no prior transaction outstanding at seal.
- **Burst, 65 ms per row:** after both warm-up commits, wait 317 ms and request 60 flushes on a 20 ms target schedule. The driver waits for each publication sample and writer response, **never for consumer progress** during the burst. The first and last measured seals were actually 6.055–6.057 s apart: about 9.7 seals/s, not the requested 50/s. Sink service was about 89 ms at median. This pilot tested modest pressure, not sustained overload on both arms.
- **Burst, 250 ms per row:** repeat the burst schedule on a new source with more sink work, common to both modes. A sleep before `BEGIN` models serialized downstream service without holding an artificial SQLite lock. It is not a measured production delay or the cost of SQLite itself.

## What the endpoints measure

On the same Linux monotonic nanosecond clock, bracket seal `S` by `L` before the last read of the old `head.tip` and `U` after the first read with `tip.seq == tip.end == n` (roughly 1 ms between samples). This brackets the rename publishing the new tip, not a preparatory head write, trace timestamp or `flush()` return. Join each `(generation,n)` to `P` immediately after `json.loads` and `C` immediately after SQLite `COMMIT` returns. For **each row** compute seal-to-parse `[max(0,P−U), P−L]`, service `C−P`, and seal-to-commit `[max(0,C−U), C−L]`. Take nearest rank `ceil(qN)` separately on each bound and on service. Ranges below reflect sampling uncertainty, not confidence intervals; p99 is the observed maximum at both sample sizes. No sums of percentiles.

| Pair / delay | Wait | Endpoint | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---:|---:|---:|
| Sparse / 0 ms | poll | Seal → parse | 156.34–157.53 | 243.94–245.10 | 272.43–273.62 |
| | | Parse → commit | 13.79 | 23.34 | 91.28 |
| | | Seal → commit | 170.80–171.94 | 257.70–258.86 | 288.15–289.34 |
| | probe | Seal → parse | 18.69–19.85 | 45.46–46.60 | 48.66–49.81 |
| | | Parse → commit | 13.60 | 28.75 | 78.97 |
| | | Seal → commit | 37.02–38.19 | 62.87–64.01 | 124.42–125.57 |
| Burst / 65 ms | poll | Seal → parse | 200.38–201.51 | 236.92–238.03 | 251.96–253.09 |
| | | Parse → commit | 88.89 | 94.73 | 102.02 |
| | | Seal → commit | 290.22–291.36 | 328.50–329.63 | 339.18–340.31 |
| | probe | Seal → parse | 29.78–30.91 | 48.13–49.28 | 53.01–55.13 |
| | | Parse → commit | 89.28 | 97.55 | 101.56 |
| | | Seal → commit | 119.70–120.83 | 139.50–140.66 | 146.89–149.01 |
| Burst / 250 ms | poll | Seal → parse | 5349.78–5350.89 | 10221.06–10222.22 | 10755.58–10756.72 |
| | | Parse → commit | 265.47 | 275.56 | 287.98 |
| | | Seal → commit | 5615.47–5616.58 | 10489.43–10490.59 | 11018.92–11020.07 |
| | probe | Seal → parse | 5326.95–5328.06 | 10228.06–10229.22 | 10766.25–10767.40 |
| | | Parse → commit | 268.42 | 276.94 | 282.03 |
| | | Seal → commit | 5590.48–5591.59 | 10495.66–10496.81 | 11032.49–11033.64 |

Largest measured seal bracket: 2.08, 2.12 and 1.36 ms respectively. On sparse rows probe committed first on 36/40; the median **paired** `C_poll − C_probe` was 128.97 ms. A long individual transaction still shows up at the durable endpoint. Neither the 50 ms tick nor the full-check deadline bounds it.

## Where the burst waited

In the 250 ms run the first and last measured seals were 5.162–5.165 s apart (59 intervals, **11.4 seals/s**). From first parse through final commit each sink served **3.7 rows/s**. At the first observation of the final tip, each database still had **42 of the 60 measured rows** left to commit. Both needed about **11 seconds after the final seal** to finish. Probe committed the first burst row roughly 52 ms earlier; that head start did not change how quickly a serial sink could drain. Its p95 was within 7 ms of poll's at about 10.5 s.

To locate that wait, for each row sum the intersections of `[U,P]` with **earlier rows' `[P_j,C_j]` intervals in the same sink**. These intervals are disjoint. The sum is a conservative duration for which this row was already sealed but its sink could not parse it: the sink was still occupied by a predecessor. It requires no assumption about when the CLI offered the frame. At 250 ms delay it was positive for 59/60 rows in each mode; median overlap **5.348 s poll, 5.325 s probe**. As a fraction of that row's upper end-to-end bound `C−L`, the median lower bound was **95.2% for both**, before counting the row's own service. Median gap from a previous commit to the next parse was just **0.07 ms** on either path. By contrast, prior service overlap was zero on every sparse row. At 65 ms the median overlap was 174.40 ms poll and 15.89 ms probe: a slower wake could still deliver batches to a sink whose median service was shorter than the mean inter-seal interval. Only 3 and 2 rows respectively remained uncommitted at the final observation there.

Seal-to-parse includes wake, validation, reading, serialization, transport, buffering, JSON decoding and any wait for earlier sink work. Overlap shows a constraint on acceptance; it does **not** place the waiting bytes in a particular page, pipe or Python buffer, or prove that they were already offered. Parse-to-commit includes the optional delay, SQL, storage and scheduling. Commit return is the local SQLite acceptance boundary; no ACK transit, external side effect or machine power failure is timed. Nothing before seal publication is included.

## Correctness and replay

The producer waited on stdin after its last explicit flush. Both sinks ACKed their last successful commit while that writer and both followers were still alive, **without another write or shutdown to make the last seal visible**. Only then did the driver terminate the follow processes, let sinks close on EOF, and shut down capture. Reopened all six databases: `integrity_check` OK, ledger bytes in ordinal order identical to independent strict `--once` replay, every event `(generation,n,capture_id,NULL,fields_json)` exactly once with field `n` equal to the ordinal, no spans. Each sink checked contiguity inside every transaction. The sole cursor in each was `(1,G,last,tl1:G:last)`; finite replay after the database's actual token was empty. Files and reference digests (SHA-256, including LF and warm-up):

| Pair | Generation `G` | Accepted per sink | Reference digest |
|---|---|---:|---|
| Sparse | `4f0cc6d3-e96a-4831-a7d3-131df75e4559` | 1–41 | `cd79fced635ce80396bcab204c0baad85f2447a187b5d1d4056b509cb1dff33b` |
| Burst 65 | `993a82cb-7d0a-44de-b8e8-7fc0de707956` | 1–61 | `dd38a9301d53f0c89915a31c1c1cf9bcb81525259fd8b3d0c6e94570b25f6d2d` |
| Burst 250 | `c88d5d26-202e-4d2a-8a82-9aa85a03b180` | 1–61 | `0898ccb8ed758e90173a9dd880340a0681010435023e4e3ad03ec49fb039366c` |

Separately reran all four [CLI wait tests](../../reader/cli/src/wait/tests.rs): unchanged probes and early/late wakes cannot postpone the deadline; unhinted removal of the seal yields `invalid_wal`; strict probe refuses the missing archive predecessor at 250 ms despite unchanged registers; a final seal survives gate contention without another write. Real sources, injected clock for deadline assertions; these are refusal checks, not latency samples.

## Reproduce and decide

From `/home/rektide/src/tracing-lance`, with the prior waves' local fixtures:

```sh
umask 077
S="$PWD/.test-agent/timeline-latency"
taskset -c 0-3 python3 "$S/run.py"           # new private run-*; all three pairs
python3 "$S/stats.py" "$S/run-a0c7tzvh"      # recompute this receipt from the recorded rows
target/debug/deps/tracing_lance-40ab5befe6628cf5 'wait::tests::' --test-threads=1
```

Ignored scratch contains `run.py`, `stats.py` and `run-a0c7tzvh/{sparse,burst,deep}/` with bound roots, `rows.json` (raw monotonic ns), finite JSONL, ACKs, stderr and SQLite files. All children inherited CPUs 0–3; one local Btrfs system, Linux `7.1.0-debplus.1`, Rust 1.99.0, Lance 14.0.3, Python 3.14.6, SQLite 3.53.4. Reused dev CLI SHA-256 `41f6add23c4f72ae7c54f3f35b62b426e36bd6743877e950c0251d6b13ca01e4`, `follow-probe-ab/sparse` SHA-256 `0a3797b8b82dd0d5d02bf8b34198642b90d52572c6fdbc4c17cd6b81ea4af3bb`, and `timeline-acceptance/sink.py` SHA-256 `b31eeaf6794a9254f70d0b304756c7ebf55122baf19efe0ec61425853efe7f37`. The paired processes share storage, caches and scheduler. One stream per condition; no population tail estimate, idle CPU measurement, large archive, concurrent retirement, or crash in this timing run. The [acceptance](timeline-acceptance0.gpt62a.md) and [pressure](timeline-pressure0.gpt62a.md) trials test those respective failure and ownership boundaries separately.

**Decision:** keep the simple loop and select the existing probe when sparse wake latency matters. Set a consumer seal-to-commit budget and idle CPU budget before changing drive policy: [strict probe previously cost more at idle](probe-trial0.gpt62a.md#cost-at-a-stopped-retired-three-row-root). Repeat on representative archive size, retirement traffic and sink service. If sparse rows miss the budget while prior-service overlap is negligible, isolate wake versus validation and compare another wake mechanism only at matched full-check cadence and matched correctness. If rows accumulate faster than commits, measure sink service and allowable batching or admission limits before touching wake. A separate driver would need a concrete duty that must progress while output is blocked and evidence the loop cannot meet it; these timers neither discharge such a duty nor change who owns the transaction.
