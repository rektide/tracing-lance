---
type: IndependentReview
title: Native tail cut, tier handoff, and follow review
description: Independent revision-bound assessment of native/2 finite replay, sparse restart, Linux read/unlink, failure isolation, and scheduler overload.
resource: /design/reader/native-tail-review0.gpt62s.md
status: review-complete
generated: { by: 'model:openai/gpt-6.2-sol#high', at: 2026-11-30 }
sources:
  - { resource: 'opencode://ses_dd25ad092ffeOBvVGcKF50JlsI', title: Audit the exact product and exercise a combined split handoff, a fatal refresh, and a slow quiet Follow }
  - { resource: /design/reader/native-tail-build0.gpt62a.md, title: Reader implementation contract }
  - { resource: /design/tracing/native-build-flight0.gpt62a.md, title: Producer qualification and per-producer Follow gate }
  - { resource: /design/reader/native-tail-check0.gpt62s.md, title: Implementer evidence at 86e6a43d, not an independent disposition }
  - { resource: /reader/src/lib.rs, title: Opening cut, membership and drive loop at da9a91b1 }
  - { resource: /reader/src/cursor.rs, title: Verified physical walking and logical offers at da9a91b1 }
  - { resource: /storage/native/src/wal.rs, title: Shared registration, name sample and exact hot read at da9a91b1 }
  - { resource: /storage/native/src/archive/view.rs, title: Pinned archive verification and receipt reads at da9a91b1 }
---

# Native tail cut, tier handoff, and follow review

**Product `da9a91b12177485d67f6d676b0afbfd96569f9b7`; evidence
`86e6a43df57c014773ca3424c329d968045020af`.** I found no loss, duplicate or cut
extension in the supported private, unmoved, cooperative local Linux process
model (Lance 14.0.3, `native/2`). Finite delivery and sparse restart are ready
in that scope. Follow's per-run ordering, catch-up and missed-hint recovery also
hold in the inspected schedules. **Correct the quiet scheduler under a slow
authoritative pass before qualifying cheap waiting without that limitation.**
This is an availability and cost finding, not evidence to change the data
format, bookmark or archive protocol.

## P1 — A slow authoritative pass can keep a quiet follower permanently runnable

[`Reader::step_at` and `poll`](../../reader/src/lib.rs) capture `now` before
the I/O and set `full_due = now + 1s` before refresh and discovery. Every
forced pass unparks all runs and marks an in-progress sweep productive. If
refresh plus discovery itself takes a second, the next call is already due.
With two empty runs the first visit of a sweep resets `made_progress`, but the
second call's new forced pass sets it again before the last idle visit. Neither
visit, nor the sweep, gets to leave the driver in `Idle`. The CLI immediately
steps on `Progress`; a caller driving it at the documented cadence does the
same. There is no data or archive movement in this reproducer.

**Independent runtime witness:** On btrfs, I used two empty, real native
registrations and the candidate's public diagnostic Reader. After the quiet
prime, a process-local `opendir` shim delayed only the actual `_mem_wal`
enumeration by 1.100 s without changing its result. Five consecutive calls
each returned `Progress` in 1.102 s, each with one additional full check, one
discovery and one direct run visit. No deliberate sleeping was done between
these five `step` calls. This injects slow successful I/O, not corruption,
stale namespace contents or a synthetic scheduler substitute. It proves the
feedback loop, not that two normal runs on this host take a second. Full
refresh and registration traversal are allowed to be slow at larger history
or run counts; this loop repeats that cost rather than merely delivering one
slow check. It still rotates and is not per-run starvation by turn count.

**Required correction:** Coalesce expired periodic work: do not let an
overrun keep resetting due flags during the sweep it just requested. Preserve
rotation and due visits, skip rather than replay elapsed ticks, and yield an
idle interval after a genuinely empty forced sweep. One viable shape is a
coalesced forced generation plus an overrun cooldown measured from completed
authority, retaining the one-second normal cadence and the immediate refresh
for a confirmed required-slot miss. A timer-only mock that leaves time frozen
inside `poll` will not reproduce this. Add an injected-duration two-run test
that reaches `Idle` and then delivers a quiet run's new row with hints held
equal; retain tests for late admission and the already-visited receipt wakeup.
Document that the normal cadence is a request, not a deadline through an
outstanding pass. Until fixed, the measured small-history quiet cost is usable
evidence, not a general quiet-work bound.

## Finite cut and stale pins

- **Membership and end are separate decisions.** `Reader::open` constructs
  candidates from the first verified pin P0, verified discovery (including
  its run issues), and positive book keys. Incomplete registration alone
  does not select a member. It samples each usable candidate once and refreshes
  to P1 afterward. For a selected healthy run `E = max(sampled slot, P1
  coverage)`. Coverage of an ID first seen only at P1 does not add it to
  Once. The scanner counts irrelevant names toward 1,048,576 dirents, checks
  exact filename round trips and does not infer bytes or sequence from a
  name. A nonregular canonical object or a cap overrun is not an empty cut.
  The 65,536 member cap is explicit; neither it nor the directory cap is
  a bound on the strict archive audit.
- **Why this is enough locally.** For a selected healthy member, a canonical
  name present at the start of its sample either stays present through the
  local traversal or is retired. The first case relies on the filesystem
  returning continuously present names; the second requires the receipt
  publication before retirement, and hence before the post-sample head
  lookup. Manifests persist in the supported protocol. In the pinned Lance
  direct-local path, latest resolution scans `_versions`, rather than trusting
  a directory stamp or the on-disk advisory version hint. The verification
  walk pins one head and does not chase a moving writer. Concurrent additions
  may or may not enter the cut; no repeated stability sampling or global
  atomic snapshot is implied. `E` stays fixed even if hints later change or
  P2 passes it. `coverage_at_entry` checks the exact receipt end, including
  when the bookmark turns out to equal or exceed that end.
- **Witness limits.** The gated reader tests add a slot, commit and retire
  around the sampling/P1 boundary, exclude a late archive ID, and exercise P2
  passing E while later slots are published. The real CLI fd test also adds
  an extra slot to an existing member and a new member after the cut and
  still gets the exact original finite result. Neither is an arbitrary-filesystem
  live `readdir` proof: the first gate fires after a name sample, not inside
  its syscall, and the cap fixture is a small synthetic iterator. Keep the
  qualification to the exercised local provider/filesystem and supported
  append/retire protocol; qualify another filesystem's enumeration separately.
  A durable trailing WAL deletion with neither sample nor receipt nor successor
  evidence is indistinguishable from absence. A new open also cannot detect a
  rollback of an unobserved archive suffix if all evidence of it is gone.

## Handoff, offers, and fault boundaries

**Physical start is not the bookmark.** In [`Cursor::visit`](../../reader/src/cursor.rs),
`next.before` describes the sequence before an entire physical slot. It is
seeded from archive coverage, then advanced only by complete validated slots.
For B's hot slot 5–12 with a B:7 bookmark, storage validates 5–12 using `4`,
and delivery skips 5–7. A split page preserves that slot and `before` for the
next visit. A refreshed pin can jump the *seek* over a newly proved archived
prefix but never jump the logical offer; a partial tier change asks for the
same first unoffered sequence. An unreadable intervening slot is a failure,
not proof a bookmark is ahead; later publications cannot validate a cursor
already proved ahead of E. The book only accepts a consecutive per-run
advance for its own source and never sees the private offered frontier.

**Independent combined witness:** An external scratch driver used real native
slots `1–4` and `5–135`, a book at `7`, and the same Once handle throughout.
It got hot `8–71`, accepted only `8`, then published a third slot `136–139`
and let the proper owner commit and remove all three canonical files. The
reader's stale pin produced `Progress` on the old physical target, then offered
exactly cold `72–135` and `Done`, excluding the third slot. The old hot page's
keys and logical content were unchanged. The saved book reopened at `9` and
offered exactly `9–139` on the new cut. In a negative variant a fragment was
removed before the same stale-pin refresh: `ReadError::Archive` was sticky;
the previously offered hot page remained valid. The variant is deliberate
damage, not an allowed owner action. I built against the exact product with
`cargo +stable build --offline --locked -p tracing-lance-reader --features diagnostics --lib`;
the driver and delay shim are local scratch under `.test-agent/native-tail-review-sol/`.
The full workspace matrix is implementer evidence, not a claimed independent rerun.

**Retirement and error classes.** [`read_wal`, `read_next` and `read_hot_expected`](../../storage/native/src/wal.rs)
distinguish path absence/typed get `NotFound` from a provider body error or
decode/sequence failure. For a required target there is a second attempt at
the same slot; for a live first miss with a higher slot, the inventory is
followed by reopening that same slot before calling it gap evidence. The
[shared test](../../storage/native/src/archive/tests.rs) actually publishes both
the missing and higher entries between those attempts. A second confirmed
miss on a required or witnessed slot refreshes the pin; coverage replans at
the same logical position, else `uncovered_slot`. An unrequired miss with no
successor parks provisionally; a just-retired last slot with no hot successor
can be supplied by the periodic refresh. No path stat after an arbitrary
provider error is used to turn it into a miss.

The [actual syscall tests](../../reader/cli/tests/tail.rs) gate a canonical
open before acquisition (`ENOENT` then exact cold data), and after acquisition
with `dev`/`ino` matching and link count 1 to 0 (real body bytes plus exact hot
rows). The `EBADF` control deliberately substitutes a write-only fd after
acquisition; it must be `hot_read_failed` and finite `partial` while the
healthy sibling is delivered, **not** a cold retry merely because the path is
now absent. This last result is a fault injection, not a natural unlink failure.
The separate pipe witness holds a real partial frame during owner retirement;
it guards owned offers and LF acceptance, not the fd-to-WAL read boundary.
Its drain, kill/reopen and short-write/EPIPE cases check exact results, not
just row counts. The sparse exec fixture's C has no WAL data after the owner
has finished, but normally still has a valid registration; the late C and
reopen unit tests explicitly hide a shard to exercise receipt-only membership
without using that as a model for normal owner cleanup.

**Isolation is scoped.** An unregistered positive book key with no receipts
is `unknown_run`; an incomplete selected registration is unavailable; previously
observed registration that goes absent/incomplete is a regression when
rechecked, not the fresh receipt-only case. Discovery can identify malformed
registration as `registration_invalid`; failed sampling or a validated hot-read
operation uses its own bounded class, not a promise of OS errno fidelity.
An uncovered or bad unarchived run is quarantined once; healthy Once siblings
drain before `Partial`, not `Done`. Shared root/namespace problems or archive
verification errors stop the source. In particular the candidate pin verifies
every intervening commit, including ones for nonmembers of a Once cut, and
compares retained WAL for those receipts. An error there (even in retained
WAL) is fatal to that pin, not the isolated unarchived-shard case. A global
advisory probe failure is also outer, and the combined namespace probe can
surface a broken archive directory as `namespace`. The steady pin is not a
background scrub: equal heads don't re-read all old bodies, so damage in a
previously verified but now unread extent need not be detected until a cold
read or a new strict open. A structurally valid mutation of an unarchived
payload is not authenticated by its key. No hostile-mutation, move, power-loss
or exactly-once effects qualification follows.

## Follow fairness and cost

There is no global catch-up barrier. After a run clears its own opening
obligation, it can offer live pages while another is still in cold replay or
seeking a hot bookmark. FIFO rotation admits new work at the tail, does not
restart on polls, and lets each older queued run get its turn even if more IDs
arrive. A visit offers one owned nonempty page of up to 64, seeks one verified
extent, or resolves a miss; it is not a fixed-I/O budget. Growing coverage is
usable by a parked cursor, and full authority clears parks even with unchanged
hints and while A keeps offering pages. The fixed sweep count does not require
all producers to be idle simultaneously. The `da9a91b1` readiness flag matters
when an advisory pin makes an already-visited cursor runnable: it avoids
sleeping at the end of the old sweep. Failure reporting, full checks and
blocked output add to time between visits. No real-time fairness or global
arrival order is claimed.

The deep cold A test gates quiet B and late receipt-only C ahead of A's end
and disables advisory sampling across three forced rounds. The timed 64-run
follow rerun left 182 A pages at B's offer and reports a 64-call largest A
gap for that fixed membership, not a cap under arbitrary failure churn.
The actual exec restart fixture compares per-run Rust and CLI offers to
verified native records, deliberately abandons already offered siblings at
A:41 and B:7, then tests physically retired A/C, genuinely hot B:5–12,
retained overlap, and a final unprompted producer batch. That last row proves
the real producer timer plus following, not that advisory hints missed it.

**P2 — State what the quiet checks cost.** Usually a 50-ms advisory tick
does constant directory stats and rotates one run; a sweep still makes O(runs)
driver turns even for cached parks. Full discovery enumerates and sorts IDs,
revalidates registrations, and a direct tip miss may inventory all dirents of
that WAL directory, including retained lower names. The guards are shared with
the owner helpers; do not describe them as exclusively CLI controls. An
unchanged authority avoids old body scans but still resolves the head and
compares anchor/fragment metadata. A growing pin walks the intervening
transaction prefix and does an archive-extent scan and any retained WAL
comparison for each new receipt; `Arc::make_mut` can copy the existing
catalog once on extension. A hot delivery also checks registration. The design
keeps O(runs) cursor state and O(receipts + manifest) archive state, not one
decoded batch per run, but split replay can decode an extent 64 times. A
retained page belongs to the caller. These are not total RSS or byte-level
poll bounds. The [recorded measurements](../../experiments/native-tail-checks/perf/README.md)
show zero old body reads across unchanged refreshes, but 12.227 s strict open
and 5.194 s replay at 1,024 one-row receipts at `2446e883` (warm kernel cache,
development build). The Follow-only recheck at the reviewed revision is not a
new full history benchmark. Preserve these limits in operator guidance rather
than treating the cost or liveness witness as a release SLA.

I recommend preserving the storage/cursor construction and prioritizing the
quiet-overrun correction. The independent split and damage schedules are
useful regression cases to retain; a syscall-level mid-traversal stress gate
is useful if broadening the filesystem claim, not a reason to alter the cut.
