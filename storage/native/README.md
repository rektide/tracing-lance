# Native source and archive

`tracing-lance-native` is the shared producer, maintenance and tail format.
See the [reader guide](../../reader/README.md) for bookmark serialization,
delivery/acceptance, following and the CLI.

A table binds its format, incarnation, canonical path and field codec in
Lance schema metadata. **Pre-release format break:** `native/2` removes the
unused fixed PID column; the optional `process.pid` is a `u64` start-marker
field. Reprovision from `native/1`; no in-place migration or mixed-version
access is supported. Lance *dataset* version 1 is empty creation; dataset
version 2 installs the keyless manual-routing MemWAL index.
`_tracing_lance` contains the permanent
maintenance lock and one empty exclusion file per reserved UUID; this is not a
run catalog. Producers hold their file locked from before native registration
until the runtime and local I/O have settled. Native listing plus registration
discovers registered runs, not necessarily live producers. An exclusive-create
UUID is never reused. The optional narrow typed field layout is fixed on
creation, shared by all producers, and does not change tagged JSONB.

The producer uses one directly awaited `WalAppender::append` per bounded typed
batch. There is no `ShardWriter` buffer, ticker, final flush, MemTable or SSTable.
On unmodified Lance 14.0.3, a `ShardWriter` flusher can retry pending rows at a
new physical position after publishing a prior slot whose reply was lost. See
the [counterexample](../../design/tracing/native-storage-preflight0.gpt62s.md).
The direct appender may retry its current slot internally; the producer never
calls it again after any failed append. Its own batch deadline publishes a final
small batch without another write. Shutdown issues no native flush or fence.
Only the original epoch-1 registration (version 1, zero native cursor hints)
and nonempty data positions are supported. Receipts keep the same encoding
but the v2 producer/reader accept exactly one data position per receipt.

The archive owner alone appends to base. Each `tracing-lance/native-range/1`
transaction property binds one run's previous and new coverage, the exact
covered physical positions, epoch and row counts, UTC archive time and a
versioned SHA-256 digest of the logical rows. Verification walks retained
transactions and manifest extents in immediate predecessor order, scans the
declared fragments, checks all keys and columns, and compares logical rows
against retained WAL. History is append-only; no version/transaction cleanup.
A lost reply is resolved by the matching receipt, never a second side log.

## Read-only storage interfaces

- `Source::discover_runs()` returns `RunDiscovery { runs, incomplete, issues }`.
  `runs` are verified registrations; a shard with a reservation but no manifest
  can still be registering. Each issue identifies its run; a root or namespace
  failure is a separate outer `Err`. Do not turn partial or source-wide failure
  into an empty result or report successful finite completion with unresolved
  errors. Receipt-only runs remain visible at an archive pin.
- `Source::sample_hot_extent(run)` returns a registered run's maximum
  canonical physical name, or reports incomplete/absent registration. It
  streams native names without opening WAL bodies. A sampled name that races
  unlink remains evidence; the closing archive pin and verified reads resolve
  it. Discovery/inventory guard all dirents (including irrelevant names) at
  1,048,576 per directory traversal. Exceeding a guard is not an empty cut.
- `Source::run_registration(run)` distinguishes `Absent`, `Incomplete`, and
  `Registered`. `Source::read_hot(run, entry, after_seq)` validates that same
  registration and the exact native entry, including its epoch, schema and
  consecutive keys starting at `after_seq + 1`. `Entry` owns its rows;
  `Unregistered` and `IdleTip` are not proofs of a durable end. On higher-slot
  evidence the read opens the **same** slot again. If it still misses,
  `SuccessorEvidence` requires the caller to refresh archive coverage for the
  same unaccepted key before reporting an uncovered hole. An integrity or I/O
  error is not EOF. `read_hot_expected` confirms an exact slot twice on a miss
  when the caller already has independent physical evidence. No read takes
  the maintenance/run lock or mutates storage.
- `ArchiveView::{open, refresh}` verify and pin the receipt catalog and base
  snapshot together. `read_cold(run, next_seq)` returns the contiguous suffix
  of one verified receipt (up to 4,096 rows), or `None` beyond the pin. It
  never scans or sorts the whole table for a page. A caller can retain an old
  pin on refresh error but must not advance using unverified newer coverage.
  `coverage_at_entry` looks up an exact physical receipt boundary without
  traversing history, so a newer pin cannot extend a finite opening cut.
  Union receipt runs, discovery runs and any caller-resumed runs. Do not
  consume rows merely because they were fetched or a newer pin covers them.
- `Source::probe_changes(None | Some(run))` returns an opaque, comparable
  advisory directory sample; `ArchiveView::probe_change()` compares the
  archive directory against the pin's sample. These are constant-count local
  stats, not consistency checks: schedule authoritative refresh of archive,
  registration and next slot even if equal. Use authoritative refresh on an
  apparent hole. A raw `WalTailer` supplies none of these proofs.

## Physical reclamation and quiet cost

Canonical retirement depends on a verified receipt, wall-UTC retention from
the later of submitted archive time and actual commit time, syncing base
objects and their directories, and comparing and revalidating the exact WAL
object before unlink. A live predecessor needs a later verified same-run data
entry still visible in WAL. Final retirement requires the original run lock
and a quiescent, hole-free suffix without uncovered data, not a PID, stop
marker or cursor hint. Unlink is followed by directory sync. A wall clock jump
can change elapsed retention. The latest live position and uncovered objects
remain on disk; shard metadata and reservations stay permanent.

`ArchivePolicy::max_stage_visits_per_step` separately budgets run visits; each
can remove at most one exact Lance 14.0.3 local WAL stage (`<entry>.arrow.tmp.<v4
uuid in simple form>`, or its object-store `#N` upload). Zero disables the
collector. `ArchiveProgress::removed_stages` counts only synced unlinks.
Collection requires the original exclusive run lock, an unchanged validated
registration, a settled canonical suffix, and an unchanged regular stage at
the exact directory and pathname. It preserves a canonical link when present;
if the last alias is for an already covered position, the owner revalidates
and syncs its receipt's base contents first. A stage with no canonical link
and no receipt cannot be promoted to an occurrence. The collector also visits
zero-receipt registered runs and does not touch unregistered shards, unknown
names, shard-manifest stages or base manifest/data/transaction orphans. Do not
run general Lance cleanup against receipt history.

A fresh `ArchiveView` strictly walks retained history. Unchanged authoritative
`refresh()` doesn't scan historical row bodies; it still resolves the head and
checks its manifest. The owner uses advisory probes between periodic full
checks (once a second when stepped), and defers by age/eligibility before
revalidating receipts for unlink. Budgets count visits, not I/O or time;
directory enumeration, manifest prefixes and historic reservations still
scale. See the [reproducible quiet/reopen measurement](../../experiments/native-producer-checks/perf-README.md).
Sync and race reasoning are specific to a private, unmoved, cooperative local
Linux source and process failure, not power-loss certification.
