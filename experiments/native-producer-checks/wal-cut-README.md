---
type: Experiment
title: Local WAL process cuts
description: Real native conditional link and interrupted staging unlink under the original run exclusion.
resource: /experiments/native-producer-checks/wal-cut-README.md
status: tested
generated: { by: 'model:openai/gpt-6.2-sol#xhigh', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd408374bffeEifn5vJk4RdVcR', title: Run real process cuts and check linked inode reclamation on corrected product }
  - { resource: 'opencode://ses_dd4070197ffeLGljfHtbSeh8Nc', title: Build the isolated producer and syscall witnesses }
  - { resource: /design/tracing/producer-review0.gpt62s.md, title: Baseline surviving-alias counterexample }
  - { resource: /storage/native/README.md, title: Product reclaim preconditions and scope }
---

# Local WAL process cuts

On Linux/glibc, run against a pinned local product revision:

```sh
TRACING_LANCE_WAL_CRASH_CHECK=1 experiments/native-producer-checks/run-wal-cut.py 61063f67
```

The runner builds a copy of the committed workspace on disk and compiles the
separate `LD_PRELOAD` witness. Only the producer fixture gets the preload.
Each case creates its own private table and arms exactly the first canonical
WAL slot of the child-created run. Owners execute without the injector. Results
include child/owner logs and the exact product revision under the printed
`.test-agent/correction/wal-cut-*` directory.

| Stop point (then real `SIGKILL`) | What executed before the injected stop | Held-lock owner | Fresh owners after death |
| --- | --- | --- | --- |
| Before final `linkat` | Native staged data, 6,984 bytes, one link. Final `linkat` not called. | No archive, no stage removal. | Stage disabled preserves it; enabled removes it. Verified base remains version 2, no occurrence or receipt. |
| Before staging `unlink` | Real `linkat` returned 0. The stage and canonical names both pointed to the original 6,984-byte inode with two links. Staging `unlink` not called. | Archives exactly sequences 1–7 once; no stage or canonical removal. | Stage disabled preserves both links. Enabled removes stage only (original canonical inode and one link remain); a later fresh owner retires canonical. Verified base remains version 3 with one receipt and all seven exact keys and float bit patterns. |

The child did not return from the producer flush in either case. Both end
with the original inode's link count zero, measured on an open witness fd,
then the witness is closed and a final fresh owner makes no change. These
are process-failure and namespace results, not a disk-allocation measurement
or a power-loss claim. They do not authorize cleanup of archive or shard
manifest/data orphans. The product's ordinary tests separately cover the
pre-rename `#N` staging pattern, non-regular paths and policy deferral.
