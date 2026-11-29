---
type: ExperimentReceipt
title: Recovering a timeline append after the destination withholds its reply
description: The same pending row survives unlink in four crash arms. Only a read-only lookup establishing its exact remote commit releases the next append.
resource: /experiments/timeline-lost-reply/README.md
status: local-process-observation
generated: { by: 'model:openai/gpt-6.2-astra#high', at: 2026-11-29 }
sources:
  - { resource: 'opencode://ses_ddaa4a1a7ffeG4x8692xjnA03J', title: Build and run the separate-store crash experiment and compare destination calls with durable effects }
  - { resource: /experiments/timeline-lost-reply/result.jsonl, title: Original driver output after all database and call-trace assertions passed }
  - { resource: /design/reader/kubeless-assessment-handoff0.gpt62s.md, title: Question about a destination that cannot transact with the local cursor }
  - { resource: /design/reader/timeline-acceptance0.gpt62a.md, title: Contrast with the shared-transaction timeline sink }
  - { resource: 'file:///home/rektide/src/walcap/following/capture/src/owner/publication/protocol.rs', title: Walcap redecide_uncertain and established_check at f9490c81 }
---

# Recovering a timeline append after the destination withholds its reply

**The local token was 2 both when row 3 had been appended and when it hadn't.** After physical WAL unlink, every replacement read rows 3 and 4. One destination could establish the exact append: its consumer accepted 3 by lookup, then submitted 4 once. Two destinations returned the same `unknown` for opposite outcomes. Both consumers kept 3 pending through two restarts, with zero further append calls.

## What was committed where?

One [capture fixture](fixture.rs) sealed four rows in one segment: open A, open B, event on A, close A. Five isolated instances of the same logical destination saw the **same original frame bytes**; one ran uninterrupted. The business effect was an ordered append of the complete LF-terminated CLI frame to a timeline feed. In this experiment the destination doesn't project a separate spans table.

1. The [consumer](consumer.py) fetched the finite `tail --once` suffix into memory. Before each `apply`, it durably recorded one pending descriptor in **local.sqlite**. The descriptor binds the logical destination, operation ID, exclusive `after` token, contract `append-complete-frame/v1`, and SHA-256 of the complete frame. The ID is stable within this logical feed and generation; knowing it alone says nothing about whether the call succeeded.
2. A separate [Unix-socket destination](destination.py) appended the bytes and inserted the receipt referencing that append in **one remote.sqlite transaction**. On a matching reply, the consumer advanced its own token and removed its pending descriptor in one **local** transaction. Both files used SQLite DELETE journals and `synchronous=FULL`. Neither process attached the other database.
3. At call 3 the destination parked with the socket open **before sending any reply bytes**, after commit in three arms and before any effect in one control. On that marker the driver killed the live consumer (`SIGKILL`), then killed the server. The marker and the driver's database inspection were unavailable to the consumer's recovery path. The reference received all four replies.
4. With all clients gone, a fresh capture owner materialized all four rows and retired segment 1, enqueuing zero new rows. Head stayed `(1,4)`, floor moved from `(0,0)` to `(1,4)` with `deleting=false`, and the segment directory disappeared. Full cold CLI output equalled the original 1,407 bytes. On each restart a new destination process reopened its store and the new consumer passed its local token to a new CLI. All crash arms reopened after **2**.

## What did the replacements actually call?

| Arm | Hot `apply` calls | Cold calls, in order | Final remote effects | Final local token / pending |
|---|---|---|---|---|
| Reference | 1,2,3,4 | — | 1,2,3,4 | 4 / none |
| Exact receipt | 1,2,3 | check 3; apply 4 | 1,2,3,4 | 4 / none |
| Unknown, effect committed | 1,2,3 | check 3 on each of 2 restarts | 1,2,3 | 2 / 3 |
| Unknown, effect never performed | 1,2,3 | check 3 on each of 2 restarts | 1,2 | 2 / 3 |
| Mismatched positive receipt | 1,2,3 | check 3 on each of 3 restarts | 1,2,3 | 2 / 3 |

The `check` request carried **only the original operation ID** (`490eec8f-5bbc-50d5-9325-21aaed1d2668` for 3). The handler used a `mode=ro` database connection to read the stored descriptor; it had no frame to append. On a positive result the consumer compared the *returned* binding with its retained intent, also checked against the cold frame. Three injected replies each said `committed` at the correct token but changed exactly one field: operation ID, contract (queued versus appended), or payload digest. None released 4. The two opaque servers concealed receipt availability, returning byte-identical unknown responses whether or not the receipt existed.

The [original result](result.jsonl) records CLI suffixes, process IDs, received calls, advances and their basis, lookup responses, receipts and effect ordinals per phase. Calls are logged at handler entry, before any SQLite uniqueness check could hide a replay. The [driver](run.py) separately asserted every stored effect byte and its linked receipt, database integrity, the exact local token and pending descriptor, and unchanged remote database bytes across every unresolved replacement. The exact arm matched the reference on both stores. The seven unresolved replacements **read 4 seven times and submitted it zero times**.

## What evidence made the difference?

In the [shared-transaction experiment](../../design/reader/timeline-acceptance0.gpt62a.md), the local token answered whether 3 had committed. Here a durable intent identifies the question, and the reader supplies the same bytes after unlink. Neither answers it. A retained destination receipt is useful because this destination gives it a specific meaning: **this complete append and its evidence committed together**. A service that only acknowledged enqueue, forgot receipts, reused keys, or asserted success without the effect would not supply the same evidence. A negative cache lookup or timeout would not establish that the original could never take effect. The unapplied control supplies ground truth to the driver, not proof of non-application to the consumer. There is no retry-on-absence path or liveness promise here.

Walcap's [`redecide_uncertain` and `return_check`](file:///home/rektide/src/walcap/following/capture/src/owner/publication/protocol.rs) at `f9490c81` discard the conditional installation batch and offer a check only with a retained operation descriptor. Installation after a check requires an established result for the original operation. This run illustrates the reason for that separation with two durable stores. The binding, storage and decision to advance belong to these experiment participants; no Walcap/Kubeless implementation was run. Limits: one serial consumer per store, a cooperating single-process local destination, one stopped generation, retained receipts, controlled process loss. Concurrent ownership, network partitions or delayed delivery, machine/storage loss, and production receipt authority were not tested.

## Reproduce

From the repository root on Linux with the product's Cargo/Lance native build prerequisites (including `protoc`), Python 3.10+ with SQLite, and a private writable checkout:

```sh
E=experiments/timeline-lost-reply
RUSTUP_TOOLCHAIN=stable CARGO_BUILD_JOBS=4 bash "$E/build.sh"
python3 "$E/run.py"
```

`build.sh` copies the tracked product workspace and lockfile into ignored `.scratch/`, adds the fixture as a capture example there, and builds both it and the real CLI with Cargo `--locked`. No previous experiment, prebuilt binary, or sibling repository is an input. Each run prints the fresh `.scratch/run-*/result.jsonl` path after all assertions; alongside it are private databases, per-process JSONL, stderr and fixture progress. Do not compare UUIDs, PIDs, fixture timestamps or per-run digests across runs.

Recorded product cut `25debefba2f509d8c77efdd847a7a2ee9ea72abe`; Linux `7.1.0-debplus.1`, Rust `1.99.0`, Lance `14.0.3`, Python `3.14.6`, SQLite `3.53.4`. This run used a warm Cargo cache and `RUSTFLAGS='-C link-arg=-fuse-ld=lld'`. Only the compact driver output is retained in the package.
