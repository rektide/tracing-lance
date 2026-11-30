# Native source and archive

`tracing-lance-native` is the shared producer, maintenance and future tail
format. It does not implement bookmark serialization, delivery acceptance,
following or the CLI.

A table binds its format, incarnation, canonical path and field codec in
Lance schema metadata. Native version 1 is empty creation; version 2 installs
the keyless manual-routing MemWAL index. `_tracing_lance` contains the permanent
maintenance lock and one empty exclusion file per reserved UUID; this is not a
run catalog. Producers hold their file locked from before native registration
until the runtime and local I/O have settled. Native listing plus registration
discovers online runs. An exclusive-create UUID is never reused.

The producer uses one directly awaited `WalAppender::append` per bounded typed
batch. There is no `ShardWriter` buffer, ticker, final flush, MemTable or SSTable.
On unmodified Lance 14.0.3, a `ShardWriter` flusher can retry pending rows at a
new physical position after publishing a prior slot whose reply was lost. See
the [counterexample](../../design/tracing/native-storage-preflight0.gpt62s.md).
The direct appender may retry its current slot internally; the producer never
calls it again after any failed append. Its own batch deadline publishes a final
small batch without another write. Shutdown issues no native flush or fence.

The archive owner alone appends to base. Each `tracing-lance/native-range/1`
transaction property binds one run's previous and new coverage, the exact
covered physical positions, epoch and row counts, UTC archive time and a
versioned SHA-256 digest of the logical rows. Verification walks retained
transactions and manifest extents in immediate predecessor order, scans the
declared fragments, checks all keys and columns, and compares logical rows
against retained WAL. History is append-only; no version/transaction cleanup.
A lost reply is resolved by the matching receipt, never a second side log.

Reclaim is bounded separately from ingestion. It depends on verified base
contents, retention starting at archive time, local file/directory sync, and
revalidation of the exact object. A live predecessor can only be removed with
a validated later same-run data entry. Final retirement requires the original
run lock and a quiescent native inventory, not a PID, marker or cursor hint.
Missing uncovered positions with physical successor evidence are integrity
failures, not gaps to silently skip. The latest live position and uncovered
objects remain on disk. Keep shard metadata and the run lock after deletion.

A fresh `ArchiveView` walks the retained history. Quiet `refresh()` doesn't
scan historical rows again. Changed versions still compare manifest prefixes,
and committed fragments, receipts and small reservations accumulate; this
first implementation is not optimized for unbounded history. Retention and
race reasoning are specific to the private, unwrapped local filesystem.
