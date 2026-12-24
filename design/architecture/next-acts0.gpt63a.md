---
type: DesignExploration
title: "What else could we build with a cheap memory of execution?"
description: "Next acts beyond collection: explainable event-sourced objects, decision experiments, executable monitors, source-aware history, local stream computation and a flight recorder people can take away."
resource: /design/architecture/next-acts0.gpt63a.md
status: brainstorming
generated: { by: 'model:openai/gpt-6.3-astra', at: 2026-12-24 }
sources:
  - { resource: 'opencode://ses_d568a10d6ffeJvE8K8sbHWVKZ2', title: 'Explore the next acts, run a stock projection and try neighboring Rust producers against the retained Lance path' }
  - { resource: /design/architecture/crossroads0.gpt63a.md, title: 'Human priorities: authoritative streams, ordinary tracing, optional pressure, multiple offerings' }
  - { resource: /design/architecture/recording-horizons0.gpt63a.md, title: 'Earlier request/retry demonstration, finite cuts and authoritative companion' }
  - { resource: /design/architecture/discovery0.gpt62s.md, title: 'Which performance, layout and sidecar ideas were exercised' }
  - { resource: /design/architecture/defects.md, title: 'Standing of recording and ownership guarantees' }
  - { resource: /design/sinks/lance-tour0.gpt63a.md, title: 'New end-to-end stock projection and transaction property evidence' }
  - { resource: /crates/lance/examples/wal_to_table.rs, title: 'Runnable three-change recording and derived view' }
  - { resource: /crates/lease/src/lib.rs, title: 'Generic transport, slice processors, admission, order and cut' }
  - { resource: /crates/metrics/src/lib.rs, title: 'Per-site selection at the consumer' }
  - { resource: /crates/column/src/lib.rs, title: 'Configurable columns, direct emitters and tile lifetime' }
  - { resource: /crates/flight-recorder/src/policy.rs, title: 'Shared triggers, history units and ancestry bounds' }
  - { resource: /crates/topology/src/lib.rs, title: 'Locality, execution placement and cooperative adapter' }
  - { resource: /experiments/rseq-shm-sidecar/README.md, title: 'Host-death and parked-emitter evidence for an independent recorder' }
  - { resource: /design/tracing/otel-conventions0.gpt62s.md, title: 'Source time, structural parents, links and operation lifetime distinctions' }
  - { resource: 'file:///home/rektide/src/trace-verse/README.md', title: 'The earlier vision of trace-driven computation, materialized objects, rules and portable views' }
  - { resource: 'file:///home/rektide/src/journallogue/journal/emit/src/lib.rs', title: 'Projection and opt-ins actually exercised with synthetic records' }
  - { resource: 'file:///home/rektide/src/journallogue/storage/memwal/README.md', title: 'Contrast with source-bound exact journal resume' }
  - { resource: 'file:///home/rektide/src/kubeless/operation/examples/execution_trace.rs', title: 'Conditional replacement scenario with a conflict and fresh no-write decision' }
  - { resource: 'file:///home/rektide/src/kubeless/operation/src/conditional.rs', title: 'Attempt, outcome, retry rule and execution instrumentation' }
  - { resource: 'file:///home/rektide/src/kubeless/observation/report/README.md', title: 'Owner-native seed and tail; sequence and lag semantics' }
  - { resource: 'file:///home/rektide/src/walcap/doc/capture-semantics.md', title: 'Net changes between protected endpoints, including empty progress' }
  - { resource: 'file:///home/rektide/src/watchment/README.md', title: 'Observation, loss, repair and separate Iggy rig' }
  - { resource: 'file:///home/rektide/src/watchment/design/rules-engine/index.md', title: 'Precedent for sharing work across watches' }
  - { resource: 'file:///home/rektide/src/bolderfs/README.md', title: 'Request versus whole-read completion counterexample' }
  - { resource: 'file:///home/rektide/src/inbpfut/README.md', title: 'Dial input, configurable feel, detents and inactivity' }
  - { resource: 'file:///home/rektide/src/umbriations-unified-journal/README.md', title: 'Dwell-qualified window history and display of unknown intervals' }
  - { resource: 'file:///home/rektide/src/subscriber-arrow-ch/README.md', title: 'Tracehouse ClickHouse delivery and Arrow version boundary' }
---

# What else could we build with a cheap memory of execution?

I'd like to be able to **point at a value in a running program and ask
where it came from**. Then change the rule that produced it, replay last
night's inputs, and see the first decision that would have gone differently.

That suggests three things people might want independently:

- **An object with a history.** Open it at a revision, follow it, explain
  a value, rebuild it, or submit the next change and get an answer.
- **A laboratory for changing software.** Compare two implementations on
  the same captured workload. Turn one surprising difference into a small
  regression case or an always-on check.
- **A recorder you can drop into an existing program.** Keep everything in
  scope using ordinary `tracing`. Recover the interesting execution from
  another process, including when the program didn't get to clean up.

The first is where I'd put the most design energy. The second is the most
interesting new use I see. The third is the easiest to explain to another
Rust developer. Each could justify the library by itself.

There is a striking precedent in your [Traceverse sketch](file:///home/rektide/src/trace-verse/README.md):
materialize events into objects, run rules over streams, move computation
between systems, offer Rust types and portable views. This checkout now
has credible machinery for the *intake* side of that vision. I'd try the
object and the rule here before deciding which project should house a
larger system. There's no need for every user of a queue to buy a worldview.

[Run the Lance tour](../sinks/lance-tour0.gpt63a.md) ·
[Objects](#objects-with-a-history) · [Decision replay](#a-laboratory-for-changing-software) ·
[Source experiments](#what-other-programs-can-already-tell-us) ·
[Monitors](#a-monitor-you-can-send-to-someone) ·
[Multicore processing](#move-the-question-to-the-data) ·
[Other bets](#other-products-i-would-keep-in-play) ·
[First bets](#what-id-try-together)

## Objects with a history

Say a warehouse operator sees **2 bolts available**. The following is an
interface I'd like a library to support, illustrated as a conversation:

```text
show bin/bolt                     2 at revision 3; projector through 3
as-of bin/bolt 2                  6
why bin/bolt 3                    took 4 for order B; previously 6; reserve 0
follow order B                    attempted twice; first response lost
what committed for request b7?    one withdrawal, bin/bolt revision 3
open incident for b7              retry trace available; first worker died
```

The [stock example](../../crates/lance/examples/wal_to_table.rs) already
gets to `10 → 6 → 2` by replaying three observations into two versions
of a queryable Lance table. Everything about orders, authority and retries
above is a proposal. In particular, a program that first mutates its stock
and then emits `info!` can die between those two actions.

### Let a caller decide where truth lives

**When this library owns the decision log**, let an application supply a
typed command, a stable request key, a stream and an expected revision. Its
domain code decides against the current state. One owner per stream settles
the result in a chosen store before reporting it as committed. Rebuild
state and the request lookup from the same evidence. The [prior payment
exercise](recording-horizons0.gpt63a.md#the-authoritative-companion) has
the right adversaries: a stale retry must find its previous outcome before
the version check, a reused key with different intent must fail, and a
lost reply must be resolvable without doing the action twice.

**When another system already owns the decision**, take a feed of what
it accepted, or a transactionally coupled outbox. Its sequence and
receipts win. Attach the same history, projection and explanation tools.
For an existing database-backed application this may be the easier
adoption path. It avoids making an independent second write responsible
for telling the truth about the first.

**When the input is ordinary tracing**, make complete recording a real
offering. Say what was enabled, which callbacks and field occurrences
were captured, and where coverage ends. An application can deliberately
use those callbacks to *express* facts, with a separate end-of-cut
confirmation protocol. A macro returning `()` can't tell this individual
caller “you won revision 3.” That's a good reason to offer a direct Rust
API as well.

### Make the projection explain itself

An event store gives you the ingredients for `why`. It rarely gives you
the answer. For a small reducer, return its new value and **which input
changed which part**. Start with the stock total and the last order to
change it. A rule can add “because reserve was 0 under policy 12.” Let an
expensive explanation be reconstructed on demand from an earlier snapshot
and the same reducer version.

There are useful cost choices. Keeping every contributing event on every
aggregate can cost more than the aggregate. Try storing the last cause per
field, a checkpoint plus input ranges for sums, and explicit links for the
rare multi-object decision. Remove a referenced diagnostic recording: the
stock change must remain explainable, with “trace expired” where the extra
context used to be. Change the reducer: retain which interpretation
produced the old answer.

**A useful first product:** a Rust reducer, a little in-process object
store, and `get / as_of / follow / explain` over one key. Let a service
ask “show me state at least through my write” and receive a covered answer,
a wait, or an explicit lag. Serve the latest view from memory. Build
disposable analytical histories in Lance. Test a projection that *doesn't*
use Lance alongside it. The [log, table and consumer position](../sinks/lance-tour0.gpt63a.md#what-is-safe-to-conclude)
already move independently in the worked example.

## A laboratory for changing software

**A recording of every accepted change can still give the wrong answer to
“what if?”** Extend the example with one more customer. Assume the exact
same requests arrive in the same order. Compare today's “never below zero”
with a proposed “keep three in reserve” rule:

| Input | Current rule | Candidate rule |
|---|---|---|
| Receive 10 | 10 | 10 |
| A wants 4 | accept → 6 | accept → 6 |
| B wants 4 | accept → 2 | decline → 6 |
| C wants 3 | decline → 2 | accept → 3 |

Replay only the original successful withdrawals under the new rule and
you'll predict **6** left. Replay the requests, including C, and it's **3**.
The event-sourced balance was entirely correct. We asked it a question
that required different evidence.

I'd make **decision recordings** an optional product. Keep the commands
considered, the relevant policy/configuration version, facts the decision
read from outside, and the actual outcome. Include rejected requests,
timer firings, cancellation and explicit unknown outcomes where they
matter. Replay a pure decision function with external writes disconnected.
First reproduce the old answers. Then compare a candidate. Report:

- the first changed decision and its inputs;
- changes downstream of that first divergence, separately from new ones;
- where the alternative would have asked the world something we didn't
  record. Stop that branch or require an explicit simulation model.

For example, if B's rejection changes whether C ever arrives, **3** is an
answer under fixed demand, not a forecast. The ability to say *why a
comparison stops being valid* would be a selling point.

Two unusually good workloads:

1. **The toolkit itself.** Record arrivals, sizes, worker availability,
   wakeups and service completions. Feed the same arrivals to two policies
   for sealing a partial tile or lending an idle worker to a busy lane.
   For each, show the first divergent decision, oldest waiting row, pinned
   bytes and resulting small files. [Earlier scheduling work](../tracing/driver-scheduling0.gpt62a.md#which-inputs-can-a-driver-use)
   asks which information was actually available at each turn. Don't
   replay the old policy's flush completions as if a differently sized
   write would take exactly as long. Confirm promising results under real
   application load.
2. **[Dial input](file:///home/rektide/src/inbpfut/README.md).** Record raw
   rotation with button edges, configuration changes and time. Replay a
   trace through two user-space models of detent accumulation or idle
   stop. Plot requested pulses and the first different turn, without
   actuating the device. Final keypresses alone can't recover fractional
   motion. Physical feel still needs a person and the hardware.

An extension I'd use constantly: **shrink a bad recording into a test**.
Remove unrelated streams, then remove stretches between dependencies while
the discrepancy still reproduces. Preserve setup and the ordering edges
the test needs. For a concurrency bug, turn those edges into controllable
barriers. You can replay an input schedule without claiming to reproduce
the original CPU interleaving.

## What other programs can already tell us

I tried two local Rust libraries as unmodified emitters. Both probes used
`RingweaveSubscriber` → a finite Row cut → `ArrowProcessor` → the default
Lance WAL → close writer → open a reader from disk → `try_decode_batches`.
These are small release-mode composition probes in this session, not
integrations shipped by the neighboring projects. They used synthetic
inputs, no live system journal or Kubernetes cluster. The adapters are
reconstructible from the [stock example's capture loop](../../crates/lance/examples/wal_to_table.rs#L16-L35)
and the substitutions below.

### Kubeless: a useful answer without a new event API

**Why did we try twice but invoke the writer only once?** I ran
[`kubeless-operation` 0.42.0's conditional replacement](file:///home/rektide/src/kubeless/operation/src/conditional.rs)
with `execution-tracing` and its [example's callbacks](file:///home/rektide/src/kubeless/operation/examples/execution_trace.rs).
The first read returns false. Preparation asks to write. The local writer
callback sets the flag and reports a conflict. On a second invocation of
the operation, start from false again and have the same callback return
`Unknown` instead. Both have an attempt limit of two. No extra logging
at the callsites.

With a 256-slot depth, 32-row Arrow batches and `attempt`/`outcome` promoted,
**81 observations** drained with zero reported drops. WAL entries held
32, 32 and 17 rows. After replay I joined each outcome's `related` to the
attempt open's `stamp` and that open's `related` to the operation open.
The two roots were distinct. The native results agreed with the replay:

```text
operation A    attempt 1   read → prepare → write   conflict
               before_retry
               attempt 2   read → prepare           no_write
operation B    attempt 1   read → prepare → write   unknown
```

Now there is a very specific tool I'd like: **explain this reconciliation**.
A trace can show that A *reconsidered* the write and B did not retry an
uncertain one. It cannot say that A caused the change it read back or
that B's remote write didn't happen. In this fixture we know what the
callbacks did precisely because we supplied them. See the [operation
evidence rules](file:///home/rektide/src/kubeless/operation/README.md).

Next, keep the execution spans and attach a typed `AttemptObserver` to
provide a stable operation key and the facts that justified `NoWrite`.
Exercise a dropped future after the write starts. Ask whether the two
paths together explain more than either alone. For real operation
histories, qualify local stamps by capture run; this was one capture.
The [owner's seed and tail](file:///home/rektide/src/kubeless/observation/report/README.md)
are also a better source of **current** state than replaying an incomplete
tail. Let that owner keep its live responsibilities.

### Journallogue: the distinction between a record and a projection

I passed two synthetic native records to
[`emit_record`](file:///home/rektide/src/journallogue/journal/emit/src/lib.rs)
at Journallogue `ebe33b313619da06023073c25f4f38dbaeae15bc`. Cursors
`pos-A` and `pos-B`, messages `alpha` and `bravo`, same boot, same real
and monotonic times, target `svc/cache`, priority 3. Emit both with defaults,
then both with `include_message=true`. Promote `journal_realtime_usec`
and `producer_target`, two rows per batch.

| After replay | Default pair | Opt-in pair |
|---|---|---|
| Events recovered | 2, different stamps | 2, different stamps |
| Decoded application fields | Exactly equal | Differ by `journal_message` |
| Source clocks | Both preserved as integers | Both preserved as integers |
| Native journal cursor | Absent | Absent |

All four survived with zero reported drops. `level` was INFO (2) even
though **journal priority** was 3. A severity detector applied to the
outer envelope would ask the wrong question. The journal source's own
[exact-resume route](file:///home/rektide/src/journallogue/storage/memwal/README.md)
stores a selection-bound mark with the batch. The tracing projection
deliberately doesn't expose that mark. We can replay our recording
perfectly and still be unable to tell the source where to resume.

**Product idea: a host history with honest boundaries.** In one viewer,
line up a service restart, the application's last confirmed events, and
the machine's journal. Preserve boot clocks, source selections, restart
marks and gaps per input. Start by correlating explicit service instance
IDs or a deliberately carried request key. Show overlapping time ranges
as leads, not proof one action caused another.

### Two more sources that would change the design

- [Walcap](file:///home/rektide/src/walcap/doc/capture-semantics.md)
  can publish **net changes from P to Q**. Insert and delete the same
  row between endpoints: no change survives, yet progress advances.
  Can a downstream view acknowledge Q with zero rows and still refuse
  to answer “how many inserts happened?” A protocol whose only progress
  signal rides on a data row will get stuck here.
- [Watchment](file:///home/rektide/src/watchment/README.md) can lose
  notifications and reconcile against state. Force overflow, then repair.
  A directory view can be current again while the list of operations
  during the gap stays unknowable. An invalidation subscriber can resume
  after re-seeding. An audit subscriber needs to keep the gap.

I'd try a tiny set of messages *at the source adapter*: **data, progress
without data, gap, replacement snapshot with its boundary**. Keep each
source's own coordinates and meaning. Don't put four new variants in a
64-byte tracing slot. The useful commonality is how consumers respond
when knowledge changes.

## A monitor you can send to someone

What if a teammate could send a small executable check along with a bug
report? Run it over a saved incident. Attach it to the next test run.
When it trips, get the smallest piece of history that explains the result.

For the Kubeless example, try “within one replacement, another attempt
may start only after a conflict.” One local check matches the operation's
callsites; a keyed state machine sees attempt numbers and outcomes. An
out-of-order start stays pending until we see its predecessor or the
relevant input is closed. Produce one of:

- **Violation:** a recorded `unknown` followed by another attempt on that
  same operation. Show both occurrences.
- **Satisfied through the cut:** the relevant history is covered and
  contains no illegal retry. A still-running operation can change later.
- **Inconclusive:** a needed predecessor is missing, identity is ambiguous
  or the optional monitor missed a batch. Try retained history before
  asking the application for anything.

This turns [level and latency triggers](../../crates/flight-recorder/src/policy.rs#L12-L55)
into a much richer family of incident selectors. Temporal checks,
join failures, conservation laws and application-defined invariants are
all plausible. Start with a Rust function and two synthetic failing
histories, including a transport reorder that **mustn't** trip it.
Later, add a portable Wasm form if people exchange checks. The artifact
should say which input fields it needs and which events it used.

A demanding second application is [Bolderfs](file:///home/rektide/src/bolderfs/README.md):
a single 4 MiB read once crossed versions even though request counters
had reached zero. “Did one whole read observe two generations?” requires
an outer operation ID and evidence linking the component reads to it.
With only callback spans the check should say **inconclusive**. That
answer tells the developer *what to instrument next*.

Another direction: a causal profiler. Record enqueue → dequeue → poll →
I/O completion → wake links as first-class optional events. Explain a slow
operation by following its wait dependencies, rather than charging every
overlapping span's duration to it. Compare an injected queue stall with a
slow device on a workload having identical end-to-end latency. [Parent,
link and execution interval](../tracing/otel-conventions0.gpt62s.md#core-otel-model-and-native-implications)
are different relations; missing wake evidence should interrupt the path.

## Move the question to the data

The systems bet I'd make alongside these products is **a multicore library
for running lots of small computations near the writers**. It should be
useful with no tracing, no storage and no async runtime. This would be an
interesting library even if all the database work moved elsewhere.

Imagine a thousand subscriptions for different latency budgets, routes,
customers and retry patterns. Visiting a thousand callbacks per event is
expensive even when each callback is tiny. [Metrics already compiles by
callsite](../../crates/metrics/src/lib.rs#L103-L151). Extend that idea to
many consumers: reject irrelevant sites once, share field extraction, and
send a short list of matches to the interested computations. The
[Watchment shared matching inquiry](file:///home/rektide/src/watchment/design/rules-engine/index.md)
has a similar problem with directory prefixes. Rete-style retained partial
matches are worth trying for joins; cheap independent scans are the control.

| Computation | Put the work here first | What would force it to move? |
|---|---|---|
| Count bytes by service | Per-lane counters; merge deltas off the hot path | Cardinality or merge cost overtakes capture |
| Find ten matching events in a million | Row site plan or Column selection mask; carry only matches and their addresses | Predicates mostly pass, or selected rows pin too many tiles |
| Check a retry sequence | Route small facts **after** selection by operation key to one state owner | One hot key dominates; measure backlog before adding workers |
| Rebuild stock | Partition by item, validate revisions at the owner, publish changes to followers | A cross-item invariant needs a stronger decision boundary |
| Search a week of history | Project narrow columns from sealed batches or a derived table | Interactive latency requires an index, precomputation or acceleration |

The key freedom is that **where a row lands needn't determine where its
state lives**. Let emissions stay CPU-local. The same batch can update
one local summary, send a handful of matches across cores, and continue
unchanged to a required writer. The [elastic pool](../../crates/topology/src/elastic.rs#L377-L418)
can move execution. Moving the *authority* for a key is a different
operation: transfer state and a known boundary, exclude the former owner,
and test with a retry already in flight.

I would compare three implementations on the same replayable input:
independent Rust processors, one shared per-callsite plan, and
[Column](../../crates/column/src/lib.rs) masks over sealed tiles. Vary
one versus a thousand consumers, selectivity, skew, quiet lanes and churn.
Count application p99, bytes crossing lanes, retained bytes and time to
an answer. Include a slow consumer and a rule change mid-batch; attach a
plan revision to the covered input. If direct processors win for small
sets, keep that lovely small interface.

For a computation that has to see every callback, share the required
path or give it an independently resumable source. [Row taps](../../crates/lease/src/tap.rs)
and [Arrow taps](../../crates/arrow/src/tap.rs) are useful precisely because
they can decline optional work. Keep both **grow without a configured
backlog cap, even to OOM**, and **wait for credit** available to a full
recording. Count pinned arrays, detached copies, spill and pending writes,
not just the ingress pool. [Row has a finite block address space](../../crates/lease/src/lib.rs#L58-L74);
uncapped is a growth policy, not a promise of infinite capacity.

## Other products I would keep in play

| Offering | A first outing that would teach us something |
|---|---|
| **An incident file for a failing Rust test** | Capture the complete selected session, including dependency spans, with no edits to their callsites. Give someone a self-contained file plus `explain`. Have them diagnose a flaky retry on a different machine without the app binary. Compare with a small rolling-only recorder whose window misses setup. |
| **A crash recorder for a whole process tree** | Let a supervisor own [shared memory](../../experiments/rseq-shm-sidecar/README.md) and collect a parent and two short-lived workers. Kill a child during spill and kill the collector separately. Show the last committed slot, unresolved reservation and last storage receipt per process. Existing host-death evidence reaches Arrow with a surviving sidecar. |
| **A source for profilers and observability tools** | Give one incident to a timeline viewer and a ClickHouse user. Compare native lifecycle rows with completed-span export through [Tracehouse](file:///home/rektide/src/subscriber-arrow-ch/README.md). Which poll/retry details vanished? Its documented Arrow 58.4 and our 59.3.3 are different Rust type families; start with explicit conversion or a process boundary. |
| **An offline timeline you can zoom out of** | Materialize multi-resolution intervals and counts. Drill down from a day to a single occurrence without fetching every row for the overview. Follow [Umbriations](file:///home/rektide/src/umbriations-unified-journal/README.md) in rendering “no observation” separately from an explicit inactive state. Test the last quiet row and a gap crossing a bucket boundary. |
| **A host-local stream service** | One source, two independent subscribers: a dashboard that can replace its seed and a change processor that must resume every occurrence. Disconnect both, rotate history and reconnect. Reuse the [historical multi-run fixture](../reader/native-tail-check0.gpt62s.md#what-was-exercised). Compare a local API with a broker bridge; let a broker earn its place on remote access or independent retention. |
| **Search for a similar failure** | Build one row per incident in a separate Lance dataset, with links to evidence and a summary of the causal path. Rank a known family by error code and structural fingerprints first; then test vector similarity on renamed or reordered cases. Judge by useful neighbors, not distance alone. Retrieve raw evidence before claiming a common cause. |
| **Portable high-volume analysis** | Run a fixed predicate bank or histogram over a large replay on CPU, Wasm and eventually WebGPU. Include upload, dictionary handling, result transfer and small batches. A GPU win on resident history needn't change the live collector at all. |
| **A transport for people who don't care about tracing** | Put a native change record through [`Pool<T>` and `Processor<T>`](../../crates/lease/src/lib.rs#L83-L126), including byte spill, 250 parked producers and a single quiet final item. Compare a simple channel on latency, code size and memory. Ship the tiny dependency surface independently if it wins a consumer. |

## What I'd try together

I'd run three small investigations that **pull the design in different
directions**. The point of doing them together is to notice what really
deserves to be shared.

1. **Stock with a memory.** Add command IDs, explicit decisions and a
   second rule to the example. Lose a reply, kill the view writer between
   commit and cursor save, and reconstruct both the actual balance and the
   counterfactual. This pulls on authority, recovery and interpretation.
2. **Explain a Kubeless retry.** Keep the application on ordinary tracing.
   Add an illegal-retry monitor and an exportable incident that a second
   developer can inspect. Break a link or remove a predecessor and require
   uncertainty. This pulls on fidelity and very low installation cost.
3. **One thousand interested readers.** Feed the same recorded workload
   through the three processing strategies above, then repeat live. Keep
   a tiny no-Arrow counter as a control. This pulls on CPU locality, state
   placement and the true cost of composition.

I'd share **how to name the inputs an answer depends on, how to tell how
far a consumer has got, and how to expose missing evidence**. I'd let
different libraries own the actual data layouts, ordering laws and
decisions. [The previous proposal](recording-horizons0.gpt63a.md)
already makes a strong case for live and replayable analysis. The addition
here is to let an answer point back to what made it true, and to let a
second interpretation disagree with it in a way a person can inspect.

**What would change my lean?** If most interesting decisions are already
owned by external systems, I'd start with source adapters and explanations
before building a command journal. If the painful cases happen when an
application disappears, I'd move the sidecar up immediately. If people
keep asking unrelated questions of long histories, invest in [Lance
projections and archive handoff](../sinks/lance-tour0.gpt63a.md#three-ways-to-go-further-with-lance)
before a new rule language. None of those choices requires settling on one
collector or turning Lance into a dependency of the emitter.
