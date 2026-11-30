# Read native tracing observations

`tracing-lance-reader` and `tracing-lance tail` replay verified archive and
published WAL from one private, unmoved, cooperative local Linux `native/2`
dataset. They do not open a writer, acquire maintenance locks, perform recovery,
create side files, or read producer queues. Use the independently provisioned
source ID from the [capture guide](../capture/README.md). Open older roots with
their original revisions; old flags, tokens and schemas are not supported.

## Command

```sh
tracing-lance tail --dataset "$DATASET" --source-id "$SOURCE" [--after-file BOOK] [--once]
```

Build it from the checkout with `cargo +stable build --locked -p tracing-lance-cli`
and use `target/debug/tracing-lance` if the command is not on your `PATH`.

Without a book, delivery starts at `1` in each run. With one, resume
**exclusively** after that run's saved prefix. `--once` freezes the selected
run IDs and an inclusive physical end per run during open, then drains those
ranges. A later archive pin can supply the same required rows but cannot expand
the cut. This is not an atomic multi-run snapshot. Empty genesis succeeds;
missing or damaged selected ranges do not count as successful completion.
The exact archived end comparison relies on `native/2` having
[one receipt per WAL slot](../storage/native/src/archive.rs). Revisit
[`coverage_at_entry` and the finite end check](src/cursor.rs) before merging
receipts across slots.

Default Follow: as soon as a run drains its own opening obligation it can offer
new live rows on its next turn. A deep or failed sibling does not impose a
catch-up barrier. Newly registered and archive-only runs can join during that
replay. Idle is not EOF, even after all producers stop. There is no global time
order. Each run is ordered by `producer_seq`, not time, and duplicate payloads
are still distinct observations.

Stdout is **only** compact JSON objects followed by LF. Sample v1:

```json
{"v":1,"advance":{"source_id":"64042832-9701-4907-80fa-3c3b89c8518b","capture_id":"b1032134-fc7e-4aff-9cc3-9c89d36126f8","producer_seq":"8"},"row":{"captured_us":"7","kind":"event","level":"INFO","target":"demo","name":null,"module_path":null,"file":null,"line":null,"span_id":null,"parent_id":null,"related":null,"thread_id":null,"fields":[{"name":"x","slot":"f64","type":"f64","value":"8000000000000000"}]}}
```

The row keeps all its keys, including nulls. `line` is a JSON `u32`; times,
sequences and other `u64` values are decimal strings. `related` is null or
`{"capture_id":"…","span_id":"…"}`. Kind and metadata are opaque strings.
`fields` preserves order, duplicate names and custom slots. `text` and
`omitted` are strings; `bool` is a JSON boolean. `i64`, `u64`, `i128`, `u128`
are exact decimal strings; `f64` is 16 lowercase hex digits of its original
bits; `bytes` is lowercase byte hex. `decimal128` is an object with a decimal
`coefficient` string and integer `precision` and `scale`. No JSONB blobs,
resolved span graph, time sorting or implicit acknowledgment frames.

An output error (including EPIPE) stops immediately; never accept an
unterminated final line, even if it parses. Stderr uses bounded codes and, for
an isolated failure, the affected run ID. Exit codes: `0` for help or complete
finite delivery; `2` for command/book syntax; `1` for binding, I/O, invalid
resume, partial finite replay or output failure. In Follow an isolated failure
is reported once; healthy runs continue. Reopen the handle to retry. A blocked
pipe stops this reader without locking or throttling producers.

## Restart from accepted frames

A canonical book is `tlb1:<source>:<run>=<seq>,<run>=<seq>...`. UUIDs are
lowercase hyphenated RFC 4122 v4. Runs are strictly increasing by UUID bytes;
positive `u64` positions have no signs or leading zeros. Omit zero positions;
an empty book ends with `:`. Max 65,536 positions and 4 MiB. `--after-file`
allows one terminal LF and **never modifies the file**. A book is not a path,
snapshot version, proof of acceptance, or portable to another incarnation.

The example below uses a journal of complete *accepted* frames as the effect.
Run it once from a fresh private consumer directory outside the dataset. The
capture and consumer can stay offline from one another between the commands.
`DATASET` is an absolute path; `SOURCE`, `A` and `B` are the actual source and
run UUIDs. For an arbitrary dataset omit the per-run limits to accept at most
three rows per run instead.

```bash
set -eu
umask 077
tracing-lance tail --dataset "$DATASET" --source-id "$SOURCE" --once > offers.jsonl
python3 "$CHECKOUT/reader/examples/accept-prefix.py" "$SOURCE" offers.jsonl "$A=41" "$B=7"
# After restart, possibly after WAL retirement. A resumes at 42, B at 8,
# and any previously unseen C starts at 1, even if entirely archived.
tracing-lance tail --dataset "$DATASET" --source-id "$SOURCE" --after-file accepted.book
```

The journal contains only rows the example accepted, not all offered siblings.
To recover an interrupted journal write, trim an unterminated tail and
reconstruct a book from the complete committed frames. Production applications
should commit effects and advances together, or deduplicate by
`(source_id,capture_id,producer_seq)` and save accepted prefixes periodically.
An unsaved advance can replay. No exactly-once effects are promised.

## Rust API

Open, step and drop `Reader` on a blocking thread with no entered Tokio
runtime. In an async program, keep the entire reader lifetime on a dedicated
ordinary thread and send owned pages to the async side. `open` and `step`
reject a Tokio context; dropping the reader from an async Tokio task can
panic when its private runtime shuts down.
`Reader::open(path, expected, &book, Mode::Once | Mode::Follow)` snapshots
the book without gaining mutable access to it. A `step()` call does not sleep:

- `Rows(page)`: owned nonempty page (up to 64 rows). It survives future steps,
  archive retirement and reader destruction. Call `book.accept(row.advance)`
  **after** the row's effect; it will refuse duplicates, gaps and foreign keys
  without mutation. A and B's accepted prefixes are independent.
- `Progress`: continue immediately. `Idle(d)`: check back within `d`.
- `RunFailed(issue)`: a quarantined run; other runs are still usable.
- `Done` / `Partial`: terminal finite **delivery**, not acceptance; `Partial`
  is never a complete dump. Outer `Err` stops the handle.

Run [`accepted.rs`](examples/accepted.rs) twice to see persistent, idempotent
example effects and a canonical checkpoint restored solely through this API:

```sh
cargo +stable run --locked -p tracing-lance-reader --example accepted -- "$DATASET" "$SOURCE" "$STATE_DIR"
```

`STATE_DIR` is an existing private consumer directory outside the dataset.
Each invocation handles up to three more rows per run, recording a durable
per-occurrence receipt in the consumer directory. No writer dependency is
needed by a normal library or CLI build.

## Cost and scope

Cold open strictly verifies retained history. It grows with receipt and manifest
history; it is not a constant-time seek, even with a bookmark at the end.
An unchanged authoritative refresh still resolves the head and checks pinned
metadata, but does not reread old row bodies. A growing pin verifies intervening
transactions and their archive extents and any corresponding retained WAL; an
extension may copy the existing in-memory receipt catalog.

While stepped, Follow normally requests a full archive and registration check
and a direct visit to each queued run once per monotonic second, regardless of
hints. Only one such pass can be outstanding: ticks missed during authority
or its visits coalesce, and an overrun starts the next interval at completion.
Advisory probes can still wake runs or prompt discovery during those visits;
a confirmed miss of a required slot refreshes immediately. A quiet sweep
yields wait advice of up to 50 ms, with a positive respite after an empty
overrun. This paces checking, not delivery: I/O, time between caller steps,
and blocked output are not bounded by these intervals.

Advisory ticks usually stat directories and rotate one run; even a sweep of
cached parks takes O(runs) driver turns. Full discovery enumerates and sorts
run IDs and revalidates registrations. A hot read checks registration, and a
direct tip miss may inventory the whole WAL directory, including retained
lower names. Run and directory-entry guards cap those enumerations, not the
archive audit or I/O within a turn. At most one decoded delivery extent is
active; splitting a 4,096-row entry into 64-row pages revalidates that extent
per page. Cursors scale with runs and verified archive metadata with receipts
and manifests. Caller-retained pages are separate; none of these bounds is a
total process RSS bound. See the [implementation contract](../design/reader/native-tail-build0.gpt62a.md)
and [replay and cost evidence](../design/reader/native-tail-check0.gpt62s.md).
