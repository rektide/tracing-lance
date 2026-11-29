---
type: ExperimentReceipt
title: A timeline sink resumes across physical WAL retirement
description: Two process kills at ordinal 3 produce identical acknowledgments but different SQLite restart tokens; both cold resumes match uninterrupted acceptance.
resource: /design/reader/timeline-acceptance0.gpt62a.md
status: local-process-observation
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb47e21bffesoFWiJiq2rz2eI', title: Build the synthetic capture and transactional sink and run the two kill boundaries across unlink }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: Question about distinguishing an uncertain outcome from durable acceptance }
  - { resource: /design/reader/handoff0.gpt62s.md, title: Proposed SQLite witness and overlapping-span timeline }
  - { resource: /reader/README.md, title: Exclusive resume and read authority across hot and retired ranges }
  - { resource: /capture/README.md, title: Span identity and verified retirement }
  - { resource: /design/reader/probe-trial0.gpt62a.md, title: Prior seal-to-parsed-frame experiment and sampler for follow-up }
---

# A timeline sink resumes across physical WAL retirement

**Both sinks died with ACKs `1,2` and a successful CLI exit. One had accepted ordinal 3; the other had not.** After capture retired and unlinked their only segment, the replacement processes read the token from their own SQLite database. One resumed with `3,4`, the other with `4`. Both ended with exactly the uninterrupted reference's four effects, including one event attached to A and no observed close for B.

## One history, three independent sinks

The [proposed acceptance witness](handoff0.gpt62s.md#what-to-build-and-what-to-measure) needs the *same* row addresses, timestamps and payloads across runs. We seeded one fresh canonical private root, never copied or moved it, and ran three actual `tracing-lance tail --once` pipelines against its hot cut: an uninterrupted sink, a pre-commit kill, and a post-commit kill. Each had its own database. Checkout `7f274183e5a289fe5f990c9d54968fc657c69228`; no capture/reader/storage/lockfile changes relative to the assessment baseline `c599e530`. Reused local dev CLI (SHA-256 `41f6add23c4f72ae7c54f3f35b62b426e36bd6743877e950c0251d6b13ca01e4`) and capture rlibs. Linux `7.1.0-debplus.1`, Btrfs, Rust 1.99.0, Lance 14.0.3, Python 3.14.6, SQLite 3.53.4.

The writer used the public capture layer with one selected target and no global subscriber. It opened A, opened B, emitted `message="synthetic mark"` with explicit `parent: &a`, dropped A, and flushed. It held B until *after* capture shutdown. The resulting rows were `1 span_open(A)`, `2 span_open(B)`, `3 event(span_id=null,parent_id=1)`, `4 span_close(A)`. The producer reported 4 enqueued, 0 dropped through shutdown, 4 sealed, 0 materialized, 0 maintenance errors. One hour for automatic flush, table, cleanup and retention; byte trigger off. A single explicit flush put **both restart positions inside segment 1**.

Three identities matter here:

- **Source position:** generation `G=4aa76434-1174-44fa-9cdb-d8bacb47fe38` and global ordinal; the `after` string is `tl1:G:n` with the actual UUID substituted. The frame's segment stays 1 even when read from Lance. The restart command needs both the independently configured root/generation and the stored exclusive token.
- **Timeline entity:** `(capture_id,span_id)`; the first capture start supplied `C=7219d474-f936-4098-95ad-06497c291195`, with A=`(C,1)` and B=`(C,2)`. The event belongs to A by **its `parent_id`**, although B opened more recently. B's null close means no close in this accepted prefix; it makes no assertion about B outside capture.
- **Storage and process:** source MemWAL seal `(G,seq=1,previous=0,end=4)` and Lance version 2 locate/verify a range, not a sink commit. SQLite was a separate database in **DELETE** journal mode, `synchronous=FULL`, not the source WAL. Neither process ID, pipe offset, SQLite physical position, nor a Walcap driver target served as a restart token.

## Kill after the writes, on either side of COMMIT

The sink parsed one complete LF-terminated frame and checked its generation and token. In `BEGIN IMMEDIATE` it required `n == cursor.n + 1`, inserted the original frame bytes under primary key `(G,n)`, applied the timeline update, and updated the singleton cursor to the **supplied text** `after`. Open inserts a span, event inserts one event with its parent, close updates one still-open span. It used plain inserts, with no ignore, upsert or deduplication masking a replay. Only after `COMMIT` returned did the sink write and flush its ACK to a separate log. These ACKs are experiment instrumentation; the CLI does not receive or wait for them.

At ordinal 3 the sink parked itself with `SIGSTOP` (pre: after *all* writes, with the transaction open; post: after successful `COMMIT`, before ACK). The driver observed the stop with `waitpid(WUNTRACED)`, waited for the finite CLI to finish, sent `SIGKILL` to the parked sink, and collected its exit status. The 1,451-byte stream fit in the pipe. **No reopened reader or sink made progress between the kills and unlink.**

| Run | Sink PID / exit | ACKs at exit | Recovered database before resume | New CLI `--after` → accepted suffix |
|---|---|---|---|---|
| Uninterrupted, hot | 2881201 / 0 | 1,2,3,4 | A closed at 4; B no close; event 3 on A; token 4 | Reference |
| Pre-commit, `in_transaction=True` | 2881209 / signal 9 | 1,2 | Effects 1,2; A and B open; **no event**; token 2 | `tl1:G:2` → 3,4 |
| Post-commit, `in_transaction=False` | 2881216 / signal 9 | 1,2 | Effects 1,2,3; A and B open; **one event** on A; token 3 | `tl1:G:3` → 4 |

Between death and either cold resume a **new real capture owner** reopened the source, with 25 ms table and cleanup intervals and zero minimum retention. It enqueued no rows. Before: head `(1,4)`, floor `(0,0)`, `segment-0000000000000001/seal` present, only the genesis manifest. After maintenance and orderly shutdown: head still `(1,4)`, table ordinal 4, retired segment 1, no maintenance errors; floor `(1,4)` with `deleting=false`, two manifests, and **no `segment-*` directory**. No fixture-side deletion or simulated cold input. The [reader](../../reader/README.md#what-authorizes-a-read) now had to satisfy those suffixes below the verified floor.

After unlink the driver opened each SQLite file, checked `integrity_check` and compared **every** ledger row, event, span and cursor with its expected prefix. It started a fresh CLI from that database's token and piped it into a fresh sink process. Both final sets of ordered SQL results equalled the uninterrupted reference: one entry for each ordinal `[1,2,3,4]`, A `(opened=1, closed=4)`, B `(opened=2, closed=NULL)`, event 3 once with the expected parent and fields, and token 4. Each `--once --after tl1:G:4` emitted zero bytes. Full cold JSONL equalled hot JSONL byte for byte, SHA-256 `67c13b2e300e1b402e84153975ffed331479248c6b1a121a846c50fbd1335975`. Full accepted history and a visibly incomplete span coexist.

## Reuse this witness

From `/home/rektide/src/tracing-lance` in this checkout:

```sh
umask 077
S="$PWD/.test-agent/timeline-acceptance"
bash "$S/build.sh"                 # optional: relink fixture.rs against recorded target/debug/deps
python3 "$S/run.py"                 # fresh private run-*, generation and databases; assertions enabled
cat "$S/run-78l587xo/transcript.txt" # the run reported here
```

The ignored scratch directory holds `README.md`, `fixture.rs`, `fixture`, `sink.py`, `run.py`, `build.sh`; `run-78l587xo/` retains the bound retired root, `hot.jsonl`, `cold.jsonl`, three databases, ACK logs and phase stderr. The driver runs `fixture seed ABS_ROOT GEN`, then `target/debug/tracing-lance tail --root ABS_ROOT --generation GEN --once | python3 sink.py DB GEN [--at 3 --stop pre|post]` under process control, then `fixture retire ABS_ROOT GEN`. It restarts with `--once --after TOKEN` only after checking the floor and directory. The build script records the exact rlib names; local scratch and binaries aren't part of the checkpoint.

For the pressure/latency waves: the same `sink.py DB GEN --delay-ms N` delays each parsed frame before its transaction. Its ACK records `parsed` and `committed` on the host monotonic nanosecond clock; drain that output separately to avoid creating an accidental second bottleneck. For a held transaction `--stop pre --at N` parks until signaled. The [earlier paired trial](probe-trial0.gpt62a.md#two-followers-same-final-rename) supplies the interactive one-row-per-flush writer and `head.tip` rename bracket; its unparented events are supported by this sink. Use a new root and database for new traffic. Keep ordinal completeness checks as well as separate seal-to-parse and parse-to-commit measurements.

**Limit:** two sink process kills on one synthetic, stopped four-row source; cooperating producer, one writer per SQLite file. This establishes the [assessment's uncertain-outcome distinction](kubeless-assessment-handoff0.gpt62s.md#prospective-consumer-questions-not-findings) for local transactional effects. It does not cover machine power loss, side effects outside SQLite, a general unmatched-span policy, producer loss before sealing, a reader racing cleanup mid-copy, a full pipe, or follow-mode wake latency. No architecture comparison was run.
