---
type: ExperimentReceipt
title: Where a stalled timeline transaction stops the reader
description: With 70 rows committed, a direct reader held the rest of its second page and a CLI also filled its pipe. Both could finish after all four source segments were unlinked.
resource: /design/reader/timeline-pressure0.gpt62a.md
status: local-process-observation
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddb4421a3ffe6jVCVfVBNasox6', title: Run direct and saturated-pipe trials with concurrent retirement and compare their SQLite prefixes }
  - { resource: /design/reader/timeline-acceptance0.gpt62a.md, title: Four-row timeline sink and ambiguous commit control }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: Ownership questions and revision-bound drive and custody precedents }
  - { resource: /reader/README.md, title: Contract for page ownership and resumption }
  - { resource: /reader/src/lib.rs, title: Hot and cold page acceptance and examined ordinal }
  - { resource: /reader/cli/src/main.rs, title: Ordered unbuffered frame writes within a page }
  - { resource: /reader/cli/src/wait.rs, title: Wait policy after a full idle observation }
  - { resource: /design/reader/probe-trial0.gpt62a.md, title: Seal publication bracket for the next timing comparison }
---

# Where a stalled timeline transaction stops the reader

**SQLite had committed through 70 on both paths.** The embedded reader had handed row 71 to its sink and could not call it for 72. The real CLI had finished writing 72 and was blocked partway through 73. Both had already scanned through 128. Neither held the source read gate: capture retired and unlinked all four segments while every sink remained stopped. Keeping the live work or restarting from the database after losing it produced exactly the same 193 effects.

## The same transaction, on the second page

The [four-row kill experiment](timeline-acceptance0.gpt62a.md) fit entirely in a pipe. Here an uninterrupted hot CLI replay supplied a 248,675-byte reference from one private, stopped source at `f65c1441fbff6268ae8d06ed92b6f86752d36fc9`. Generation `374214bb-9739-4b15-9775-61728ab7d13d`; capture ID `fcfb2ec6-7aae-4714-9d80-c99cfc546a06`. A opened at 1, B at 2, events 3–192 explicitly named A as parent, and A closed at 193. We kept B alive past producer shutdown. Capture reported 193 enqueued, none dropped, 221,485 unmaterialized row bytes, no maintenance errors. The four hot seals ended at 64, 128, 192 and 193; floor zero. No time selector, follow wait, or append during replay.

Each treatment had its own SQLite file. Both paths called the **same sink function**: parse one complete frame, `BEGIN IMMEDIATE`, check the prior cursor, insert the frame bytes and timeline effect with plain SQL, update the supplied text token, `COMMIT`, then ACK to a regular file. Journal mode DELETE, synchronous FULL; no ACK fed back to the CLI. For the embedded path a scratch Rust adapter ran the public blocking `Reader` and iterated each owned `Vec<Record>` on the sink's calling thread, outside Tokio. It serialized one record in memory for a synchronous Python callback (`ctypes`), so we could compare every byte and use identical transaction code. No CLI, transport pipe, or queue on that path; this does not measure the cost of a typed-only sink.

All five sinks parked themselves with `SIGSTOP` **after the writes for 71, before COMMIT**. The driver waited for each stop. In a separate connection it checked `integrity_check`, exact frames 1–70, both spans open, all 68 events attached to A, and the generation and token through 70. Attempting a second `BEGIN IMMEDIATE` returned `SQLITE_BUSY` in every case. ACKs were exactly 1–70. Thus the live transaction occupied the **sink's** writer slot even though its effects were not visible to another connection.

## What stayed in flight

| At the park | Blocking reader in the sink process | CLI writing to a separate sink |
|---|---|---|
| Last scanned | Page log: `65..128`, 64 owned records returned | 128 inferred from the same hot seal and the reader's page construction |
| Last complete handoff | Callback entered for 71; last successful return 70 | Complete write and flush through 72; write of 73 still in progress |
| Last parsed / committed | 71 / 70 | 71 / 70 |
| Volatile remainder | Current record 71 plus 57 not yet submitted, 72–128; no second page poll | Current record and encoded frame 73 plus 55 records 74–128; also 8,192 unread pipe bytes and the sink's pending 71 |

**Measured pipe contents:** we set the pipe capacity to 8,192 bytes (two 4 KiB kernel pages). To remove an unknown user-space buffer from the accounting the pipe sink read unbuffered, exactly through LF 71, before parking. Frame 72 was padded to exactly 4,096 bytes; escaped fields made frame 73 **16,771 bytes**. On both CLI arms, before and after retirement, `F_GETPIPE_SZ == FIONREAD == 8192`. Linux `tee(2)` copied the queued bytes without consuming any: one entire reference frame 72 including LF, then the first 4,096 bytes of 73, no second LF. The CLI main thread's `/proc/PID/wchan` was `anon_pipe_write`; `/proc/PID/syscall` showed `write(fd=3, …, 16771)`, fd 3 bound to that pipe's inode. This was a sleeping write on a full pipe, not a slow parser inferred from lag.

**Inferred retention:** the [CLI loop](../../reader/cli/src/main.rs) writes and flushes a complete frame before starting another, and finishes a page before polling again. The [reader](../../reader/src/lib.rs) sets `examined` to the seal end before returning that hot page. Thus the partial write identifies the exact CLI page and offset without instrumenting its cursor. Page 2 corresponds to 95,664 **JSONL bytes**; the embedded path's remaining records 71–128 correspond to 88,434. These are wire equivalents, not typed heap sizes. The page iterator, current record, temporary encoding, parsed frame, SQLite transaction, kernel bytes, and authoritative source history have different lifetimes. A pipe capacity bounds unread kernel bytes; a 64-record page bounds returned records. Neither bounds process RSS, source storage, or how far a producer can outrun a consumer.

## Release, abandon, or lose the work

Before releasing any sink the driver acquired and released `LOCK_EX | LOCK_NB` on `read-gate`. A separate **real capture owner** then materialized the four seals and retired them with zero minimum retention. No new rows; head still `(4,193)`, table ordinal 193, floor `(4,193)` with `deleting=false`, zero `segment-*` directories, no maintenance errors. With all sinks still parked the driver repeated the prefix, writer-lock and pipe checks. This places retirement *inside* the output stall; the exact instant the shared gate closed is established by the read path, not by timing a lock race.

| Treatment after unlink | What happened to row 71 and the rest of the page |
|---|---|
| Embedded, keep | `SIGCONT`; the existing callback committed 71, then finished its iterator. Next returned pages were 129–192 and 193. |
| CLI, keep | `SIGCONT` on the sink; it committed 71 and drained the same stream. Both processes exited 0. No retry of the partial frame. |
| Embedded, abandon | `SIGCONT`; callback explicitly rolled back 71 and returned refusal. Adapter dropped its page **and reader**. Database still at 70, writer slot free. A fresh embedded reader after its stored token returned 71–128 first. |
| Embedded, lose process | `SIGKILL` took reader, iterator and open transaction together. Reopened database at 70; fresh embedded reader accepted 71–193. |
| CLI, lose sink | `SIGKILL` took the sink; the driver also closed its observation endpoint. CLI exited 1, `tracing-lance: output_io`. Discarded old pipe including the fragment of 73. Fresh CLI after the database's 70 delivered complete frames 71–193 to a fresh sink. |

For all five files and the uninterrupted reference we compared ordered SQL results with the same expected ledger, events (including stored fields and parent), spans and cursor. Final: every ordinal 1–193 once; A `(opened=1, closed=193)`, B `(opened=2, closed=NULL)`, 190 events, token `tl1:374214bb-9739-4b15-9775-61728ab7d13d:193`. Each terminal token gave empty finite replay. Full cold JSONL equalled hot byte-for-byte, SHA-256 `38a786d735b86d33e6b1fc1a108718cdb8f890c65a00d270563b27e56a5a7bb5`.

## Who owes progress while admission is paused?

The sink already owns one decision: **finish or roll back 71 before advancing the accepted prefix**. It need not admit 72 to do that. If only the driver detaches and the native owner survives, someone must retain or explicitly dispose of the transaction, page remainder and any transport state, and arrange a later drive if completion is promised. Suspension demonstrably preserved that work; explicit rollback and drop released it. Continuing to poll the *old* reader after dropping only the page would skip its unaccepted suffix. Process loss instead destroys that volatile state: consult the durable cursor before re-offering. The [post-commit, lost-ACK case](timeline-acceptance0.gpt62a.md#kill-after-the-writes-on-either-side-of-commit) explains why even the last ACK is insufficient in general.

Source maintenance could continue independently; no reader heartbeat, drain, or acknowledgment was required for reclamation. This finite cut had no idle-follow deadline. In follow mode the [waiter](../../reader/cli/src/wait.rs) owes a full poll at the independent deadline **when waiting at tip**, even if probes say unchanged; it cannot preempt a blocked output write. There is no evidence here of a separate validation or publication duty that must keep running *in the stopped consumer* during admission pressure. A requirement for bounded health checks or cancellation while blocked would be a different service contract.

The [Walcap/Kubeless comparison](kubeless-assessment-handoff0.gpt62s.md#walcap-precedent-two-source-witnesses) distinguishes detaching a borrowed driver from losing native work. Staged custody could name a pending result and prevent releasing a successor until it returns; cooperative `Run` could report/detach drive. Here the outstanding operation returns synchronously and SQLite already commits effect and cursor together. Neither abstraction by itself frees the blocking write, proves commit after death, or changes the restart position. No Kubeless runtime or separately progressing installation was exercised; the five arms test the ownership question, not an implementation of either abstraction.

## Reproduce and hand off to timing

From this checkout, on x86-64 Linux with same-user access to child `/proc`, 4 KiB pages and the local build artifacts:

```sh
umask 077
S="$PWD/.test-agent/timeline-pressure"
bash "$S/build.sh"                    # optional: relink the two scratch adapters
python3 "$S/run.py"                    # fresh root, generation, files; keep assertions enabled
cat "$S/run-joowhnxh/transcript.txt"   # recorded run, including PIDs and observations
```

Ignored scratch: `fixture.rs` (wave 1 seed/retire adapted to four seals), `direct.rs`, `sink.py`, `build.sh`, `run.py`; `run-joowhnxh/` retains the bound cold root, hot frames, pipe samples, six databases, ACKs and stderr. The driver used CPUs 0–3; Linux `7.1.0-debplus.1`, Btrfs, Rust 1.99.0, Lance 14.0.3, Python 3.14.6, SQLite 3.53.4. Same dev CLI as wave 1, SHA-256 `41f6add23c4f72ae7c54f3f35b62b426e36bd6743877e950c0251d6b13ca01e4`. Local build script names the rlibs and linker. These private scratch files do not ship with the receipt.

**Wave 3:** use the [paired sparse writer and `head.tip` sampler](probe-trial0.gpt62a.md#two-followers-same-final-rename) in `.test-agent/follow-probe-ab/` and the normal buffered `.test-agent/timeline-acceptance/sink.py DB GEN [--delay-ms N]` on each follower. Avoid this pressure harness's byte-at-a-time read, `SIGSTOP`, and `/proc` sampling for latency. Join `parsed` and `committed` monotonic nanoseconds to the seal bracket by generation and ordinal; report seal-to-parse and seal-to-commit bounds, and per-row commit-minus-parse, before taking quantiles. Queueing from earlier transactions can appear **before parse**. Drain ACKs independently; compare full effects, tokens and final seal without a later wake. Keep warm-up, source cadence, sink delay, transaction mode, pipe size, and full-validation cadence explicit (strict on both gives 250 ms). Distinguish a sparse no-backlog comparison from an independently paced producer under pressure; waiting for both commits before the next seal cannot test accumulating backlog.

**Limits:** one deliberately sized synthetic cut; one local process trial per treatment. No RSS or rate measurement, power-loss test, external effects, live watch timing, or asynchronous driver-detach implementation. Other frame sizes, reader buffering, pipe capacities and batching move the observed offsets. They do not turn partial bytes or an examined page into a committed prefix.
