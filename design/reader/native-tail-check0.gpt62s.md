---
type: QualificationReport
title: Native archive and live tail implementation checks
description: Revision-bound Linux evidence for finite cuts, sparse restart, fair follow, and real local read/unlink and output races.
resource: /design/reader/native-tail-check0.gpt62s.md
status: implementation-verified
generated: { by: 'model:openai/gpt-6.2-sol#xhigh', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd2717fa4ffee7qvtvfqSgbqC2', title: Implement and qualify the integrated native reader and tail }
  - { resource: 'opencode://ses_dd27082c3ffes0yld4aTUkVrHw', title: Build and test canonical bookmarks, JSONL frames and the public accepted-book example }
  - { resource: 'opencode://ses_dd2704a4cffeRPtNPP6AMgJZfz', title: Execute real producer, owner, restart and local syscall fixtures }
  - { resource: 'opencode://ses_dd2704a34ffe7gzIubNGiPwWUB', title: Design and execute opt-in replay, waiting and ownership measurements }
  - { resource: /design/reader/native-tail-build0.gpt62a.md, title: Native tail build contract at 51efe849 }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Qualified producer handoff and independent reader review gate }
---

# Native archive and live tail implementation checks

**Review candidate `da9a91b12177485d67f6d676b0afbfd96569f9b7`, product
`2446e883`, shared native seam `0fb151f9`, producer `61063f67`
(Lance 14.0.3, `native/2`).** The
implementation and these tests cover a private, unmoved, cooperative local
Linux dataset. This report is not the independent review of the product nor a
power-loss, external mutation, cloud or exactly-once qualification.

## What was exercised

| Gate | Witness and disposition |
| --- | --- |
| Opening cut | [Reader unit tests](../../reader/src/tests.rs) cover empty genesis, empty registration, stage-only name, non-regular canonical path, real owner commit and retirement **between** the opening sample and closing pin, and P2 passing E. The controlled open-time barrier is not an fd race. Concurrent late publications/new membership cannot lengthen Once; the real CLI test parks after the cut and proves the same exclusion with actual appends and retirement. The bounded directory adapter counts irrelevant dirents; its small-cap test uses a finite in-memory iterator, not a million-file filesystem fixture. |
| Independent validation and acceptance | Unknown, incomplete, registration regression, malformed bytes, uncovered slot with a real higher slot, a foreign empty book and a bookmark ahead of the cut produce distinct bounded classes. A healthy sibling drains when finite delivery is `Partial`; fragment corruption stops the source. The [native suite](../../storage/native/src/archive/tests.rs) gates the actual first miss before publishing both missing and higher entries and checks reopening the **same** slot. Pages held across reader drop and authorized retirement retain exact keys and content. |
| Fair Follow | A backlog of 24 cold receipts remains when quiet B, already past its own opening obligation, offers its first post-open row, and late receipt-only C offers its first row. The fixture disables advisory tick sampling and drives three forced deadline rounds without sleeping. The cost fixture separately measures a 256-page hot A flood while a quiet B appends and 64 registered runs rotate. The follow-up regression at `da9a91b1` confirms that an advisory pin can make an already-visited run ready without ending that sweep in `Idle`. |
| Offline restart | [CLI subprocesses](../../reader/cli/tests/tail.rs) run real marker-free A and B tracing producers concurrently. Verified A slots contain 1–38 and 39–44, B has four singles and slot 5 contains 5–12. Both the Rust API and an independent CLI frame consumer save the same canonical book **A:41/B:7**, ignoring already offered siblings. While this consumer is absent A:45 and C:1–3 publish and the owner verifies receipts and removes all A and C slots, including A's bookmarked slot. On restart B coverage is B:4 and B:5–12 is genuinely hot. Resumed A:42–45, B:8–12 and C:1–3, and subsequent live rows, equal the uninterrupted per-run streams and independently projected native records in every logical field. A's equal payloads and tied/backward times survive; an extension run adds unknown kind and missing/remote endpoints. A separate B:3 restart crosses a verified receipt whose corresponding WAL name is still retained. |
| Last unprompted live row | After a reader observes `Idle`, B submits B:14 with no flush, stop, archive, signal or further write until two CLI followers receive it. Admission and receipt of the line have barriers and bounded waits. This proves the real producer timer plus end-to-end waiting, not that the delivered row bypassed advisory detection; the frozen-hint unit test is the independent forced-check witness. |
| Local fds and retirement | [Actual libc shim](../../experiments/native-tail-checks/races/tail_syscalls.c), on another process only: (1) park before the real canonical open; owner retires; open returns `ENOENT` and the reader recovers exact rows cold. (2) park after actual fd acquisition but before bytes; `/proc` and `fstat` show that inode's link count going 1 → 0 and the provider's real body read still returns all 5,000 bytes. (3) explicit negative control: replace that acquired descriptor with a write-only fd just before body read, preserving descriptor ownership; the real read returns `EBADF`. Its now-absent pathname is **not** a miss; stderr is only `hot_read_failed <run>` then `partial`, exit 1, with a separate healthy run still delivered. The third case is deliberate fd substitution, not a claim about natural unlink failure. |
| Framing and backpressure | A 4,096-byte Linux pipe blocks a 12,743-byte frame write after a complete first line and part of the next; the owner retires the extent while the CLI is blocked. Releasing one CLI gives all 67 exact rows; killing another and reopening after the last complete accepted line gives exactly 2–67. Closing the third yields a real short write then `EPIPE`; stderr is only `output_io`, exit 1. On resume at uid 1000 the dataset and caller book are non-writable; tree, permissions and bytes are unchanged. CLI goldens round-trip stock typed, narrow typed, custom typed and tagged JSONB; ordered field duplicates, all value variants, embedded LF, nulls, negative decimal scale and exact floating-point bits are checked. |
| Consumer interoperability | Invoked the [public CLI journal example](../../reader/examples/accept-prefix.py) on a successfully provisioned quickstart dataset: one finite offer, one accepted complete line, byte-identical accepted book to the [public Rust example](../../reader/examples/accepted.rs) run twice, and zero offers on exclusive CLI reopen. The Rust example also exercises retry after its effect but before its save. Its source was compiled and run twice in a separate Cargo package with only `tracing-lance-reader` as a declared dependency, against a separately generated locked offline resolution, and produced the same checkpoint. Normal dependency trees contain native storage, not capture, historical storage, SQLite, Kubeless, or an OpenTelemetry runtime. |

## Reproduce

The code and fixtures were exercised on Linux 7.1.0-debplus.1 x86-64 and btrfs,
with glibc 2.43, Rust stable 1.99.0, development/test profiles with no debug
info, `lld`, and a non-root account. The real syscall tests require `cc`,
`/proc` and `LD_PRELOAD`; no shim is used in product builds. From the checkout:

```sh
mkdir -p .test-agent/tmp
export TMPDIR="$PWD/.test-agent/tmp" CARGO_TARGET_DIR="$PWD/target"
export CARGO_BUILD_JOBS=3 CARGO_PROFILE_DEV_DEBUG=0 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
cargo +stable fmt --all --check
cargo +stable clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo +stable nextest run --locked --workspace --all-features --test-threads 3
cargo +stable test --locked --workspace --all-targets --all-features -- --test-threads=3
cargo +stable test --locked -p tracing-lance-cli --test tail -- --nocapture
cargo +stable tree --locked -p tracing-lance-cli -e normal --prefix none
cargo +stable tree --locked -p tracing-lance-reader -e normal --prefix none
```

Formatting and all-target Clippy passed, both with and without diagnostics.
Workspace Nextest at `da9a91b1`, run `4b3646a3-55a7-4e4f-b031-63ef73f265a8`,
passed 53 tests, with two exec-only fixture entrypoints skipped as direct
tests. The CLI subprocess suite passed separately on the same tip. At
`2446e883`, locked all-target Cargo tests also passed, including the public
`accepted` example test. Both normal dependency trees passed.

The [opt-in cost harness](../../experiments/native-tail-checks/perf/README.md)
provides the locked rerun command, raw distributions, input hashes, and exact
row digests. It does not run in the default suite. At `2446e883`, strict audit
at 1,024 entries took 12.227 s and whole replay after open took 5.194 s (warm
kernel cache, unoptimized); forty unchanged checks at each history tier read
zero historical bodies. At 64 runs the quiet B was delivered with 184 hot A
pages still pending. Split replay verified 262,144 rows in 4,096
pages, with one peak live delivery extent and 64 rows per offered vector;
130 real CLI frames matched byte-for-byte across owner-driven retirement.
These are descriptive, input-hashed measurements, not release-mode budgets.
Ownership counts do not bound total RSS, Lance's internal temporary
allocations or pages retained by a caller. The Follow-only recheck on
`da9a91b1` again found B with 182 A pages pending and observed a maximum
64-call gap between A offers at 64 runs.
