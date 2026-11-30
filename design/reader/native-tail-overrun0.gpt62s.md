---
type: ImplementationEvidence
title: Coalesced native tail checks under successful I/O overruns
description: Joined scheduler correction and revision-bound checks for quiet waiting, forced visits, advisory discovery and archive-to-live restart.
resource: /design/reader/native-tail-overrun0.gpt62s.md
status: verified
generated: { by: 'model:openai/gpt-6.2-sol#xhigh', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd242c334ffeXIohzrwb0Q8724', title: Join the independent reader findings, implement forced-visit backpressure, and exercise the corrected product }
  - { resource: /design/reader/native-tail-review0.gpt62s.md, title: Successful slow _mem_wal enumeration reproduced the quiet feedback loop at da9a91b1 }
  - { resource: /design/reader/native-tail-review0.glm53.md, title: Ordinary forced rounds delivered quiet WAL appends at 80 runs on the same cut }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Prior implementation evidence at 86e6a43d, including the already-visited receipt wake }
  - { resource: /design/reader/native-tail-build0.gpt62a.md, title: Reader cut and scheduling contract, amended after the joined findings }
  - { resource: /reader/src/lib.rs, title: Forced FIFO turns, quiet sweep and actual completion time }
  - { resource: /reader/src/tests.rs, title: Deterministic elapsed-duration, discovery and already-visited receipt witnesses }
  - { resource: /reader/cli/tests/tail.rs, title: Real exec restart, final unprompted live row, read/unlink and pipe effects }
  - { resource: /experiments/native-tail-checks/perf/witness.rs, title: Timed 64-run forced rounds and gap measurements }
---

# Coalesced native tail checks under successful I/O overruns

**Product `534f0b11bda3e90f171f21386d0b8b5871bb75db`.** The two independent
reviews at `7de35170` and `2bb1b7c0` are compatible: at `da9a91b1` eligible
quiet WAL rows were delivered by ordinary forced rounds, but a successful
1.1 s `_mem_wal` enumeration left each empty call ready for another full
check (five calls, five full checks, five visits, no waits). The correction
is in Follow's scheduling and wait advice, not custody of offered rows.
The finite cut, bookmark, CLI framing, storage format, producer/owner rules
and SQLite exclusion are unchanged. This is implementation evidence, not an
independent review or the flight's qualification decision.

## Scheduler invariant

Each periodic refresh/discovery starts one generation of forced visits. Its
length is the FIFO queue after that discovery; each pop consumes a turn, even
if the run no longer needs storage work. Late admissions go behind those
turns and never increase the remaining count. Timers neither reset rotation
nor count as productive work. The quiet sweep stays separate: it cannot
idle with forced visits remaining, and genuine readiness from a changed pin,
new registration, admission or run probe still keeps it runnable when needed.

The ordinary deadline is one second from the start of a periodic check. If
authority or its forced visits consume that whole interval, skip the expired
tick and rearm from the observed monotonic completion, not the last call's
start. A quiet sweep also skips an obsolete advisory tick rather than
returning a zero wait solely because that tick expired inside I/O. An
outstanding generation suppresses only another periodic generation, never
advisory membership/receipt work or the immediate refresh after a confirmed
required-slot miss. Running or parked siblings both consume finite FIFO
turns; an indefinitely productive run cannot hold authority behind a global
catch-up barrier. None of this bounds I/O, caller stalls or end-to-end latency.

## Deterministic schedules

- **Two empty runs with actual local data operations.** Inject 1,100 ms
  across the first (authority-bearing) step, or 600 ms in each of two
  direct visits, so that in the latter case expiry is inside the final step.
  Each schedule completes three empty cycles: exactly three full checks,
  three discoveries, six direct visits and three positive waits. The next
  ordinary round offers B:1 (`ext-1`, `captured_us=9`), a genuine final WAL
  append, on its second direct visit with advisory observations held fixed.
- **Overrun with ongoing backlog.** The first forced turn starts mid-sweep
  and gets quiet B:1. With the next tick already expired and A still offering,
  advisory discovery admits newly registered C behind already queued work;
  it offers C:1. With advisory observations then held fixed, the rearmed
  authority admits late D and offers D:1 in four FIFO turns, with only 320
  of A's 1,024 rows offered. No one has to wait for A to drain. The prior
  forced-only cold-A/quiet-B/receipt-only-C and already-visited receipt-wake
  tests also pass.

## Real slow directory enumeration

Adapted the Sol review scratch to use two empty native registrations and
the public diagnostic Reader. After priming the parks and advisory samples,
an `LD_PRELOAD` shim delayed only a **successful real** `_mem_wal`
`opendir` by 1.100 s. It returned the same directory handle. In the third
check the shim signaled a writer after the advisory samples and waited for
its append before releasing authority. The source-wide hints were equal
throughout; B's per-run stamp changed only after that step's probes. There
was no owner, further write or second probe before the row arrived.

| Round | Authority turn | Next turn |
| --- | --- | --- |
| First, empty | 1.103 s, `Progress`, 1 full check / 1 direct visit | 0 full checks / 1 direct visit, `Idle(49.725 ms)` |
| Second, empty | 1.103 s, `Progress`, 1 full check / 1 direct visit | 0 full checks / 1 direct visit, `Idle(49.581 ms)` |
| Third, gated append | 1.104 s, 1 full check / 1 direct visit, offered B:1 | Stopped the witness at the offer |

**117 calls, 3 full checks, 3 discoveries, 5 direct visits and 58 positive
waits** after priming and through the offer (2.890 s of requested waits, 2.894 s
actually slept). Most calls during the cooldown only rotated cached parks.
The new row was run `579ed86a-8a37-4178-acd3-c9e15a1862ca`, sequence `1`,
kind `s1`, `captured_us=1999`. The exact checks and elapsed durations show
that a successful quiet overrun no longer perpetuates authoritative I/O.
Run `bash .test-agent/native-tail-overrun/run-slow.sh` in this checkout;
scratch log and executable/input hashes: `.test-agent/native-tail-overrun/slow.Az3CBuC7/`.

## Ordinary-clock checks at 80 and 64 runs

- Reused G's 80-run CLI harness and hand-laid v1 frame oracle. All six quiet
  appends (the data run's rows 2–7) matched byte-for-byte, as did the opening
  row. Observed delivery took 100.2–893.6 ms (mean 471.5 ms), versus a 4 s run-probe
  rotation. This timing is descriptive; the frozen-probe test isolates the
  authoritative path without inferring it from delays. Raw result:
  `.test-agent/native-tail-overrun/80-run.1Dlj9p5R/result.log`.
- Rebuilt `tracing-lance-reader --features diagnostics --example tail_cost`
  and ran its `follow DATASET 64` mode. It made two full checks across 40
  quiet ticks and four during the hot flood, with zero old body rereads in
  either phase. It offered the single quiet B:1 after 57 of 256 A pages
  (199 still pending); A's largest gap was 64 calls and 64 direct visits.
  The 257 exact hot rows had digest `3736a481edc1dc3c`. Raw result:
  `.test-agent/native-tail-overrun/follow.aWoQ9Z3f/raw.csv`.

## Locked final-tip checks

Linux 7.1.0-debplus.1 x86-64/btrfs, glibc 2.43, stable Rust 1.99.0,
development/test profiles with debug info disabled, `lld`, non-root. From
the checkout:

```sh
mkdir -p .test-agent/tmp
export TMPDIR="$PWD/.test-agent/tmp" CARGO_TARGET_DIR="$PWD/target"
export CARGO_BUILD_JOBS=3 CARGO_PROFILE_DEV_DEBUG=0 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
cargo +stable fmt --all --check
cargo +stable clippy --offline --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable clippy --offline --locked --workspace --all-targets -- -D warnings
cargo +stable nextest run --offline --locked --workspace --all-features --test-threads 3
cargo +stable test --offline --locked --workspace --all-targets --all-features -- --test-threads=3
cargo +stable test --offline --locked -p tracing-lance-cli --test tail -- --nocapture
cargo +stable tree --offline --locked -p tracing-lance-reader -e normal --prefix none
cargo +stable tree --offline --locked -p tracing-lance-cli -e normal --prefix none
```

All passed. Nextest `ae1cb3e7-2902-4253-ae76-1f0c867662fc`: 55 passed,
two exec-only entrypoints skipped. All-target Cargo tests include the public
accepted-effect example. The CLI-only three-test rerun includes the real exec
offline/restart fixture: accept A:41/B:7, retire A/C while absent, resume
across cold A:42–45/C:1–3 and hot B:8–12, then see the final, unprompted
producer-timer B:14 in both followers. It also rechecks required-slot ENOENT
followed by exact cold delivery, a real read on an unlinked acquired fd, the
EBADF control, and short-write/pipe restart. The normal dependency trees
contain neither SQLite nor the capture, Kubeless or OpenTelemetry runtimes.

See the [public reader guide](../../reader/README.md#cost-and-scope) for the
deadline and cost limits, [Tokio lifetime guidance](../../reader/README.md#rust-api)
for the unchanged synchronous API, and the [finite boundary invariant](native-tail-build0.gpt62a.md)
before changing the one-receipt-per-slot assumption.
