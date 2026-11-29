# Timeline latency: paired wake policies through SQLite commit

The [original experiment report](../../design/reader/timeline-latency0.gpt62a.md) pairs strict poll and probe followers on the same seals under sparse traffic and bursts with 65 ms and 250 ms sink delays. The sparse probe advantage reached the commit endpoint; under sustained backlog on both arms, waiting for earlier sink work dominated.

## Original observation (November 29, 2026)

From the checkout root, no build needed:

```sh
python3 experiments/timeline-latency/stats.py --table   # report's exact Markdown table
python3 experiments/timeline-latency/stats.py           # overlap, backlog, paired differences and more
```

The original `run-a0c7tzvh` snapshots for [sparse](recorded/sparse/rows.json), [burst/65](recorded/burst/rows.json) and [burst/250](recorded/deep/rows.json) preserve every row including warm-up, with integer monotonic nanoseconds. Each file identifies a generation; within it, `n` is the ordinal, `command` the time before requesting a flush, `L`/`U` the bounds on publication, and each mode's `parsed`/`committed` the sink endpoints recorded in its ACK. The analyzer excludes ordinal 1, computes per-row bounds and takes nearest-rank quantiles separately on each bound. These are timing brackets, not confidence intervals. Correctness comparisons, full reference hashes, and host conditions remain in the report; no original databases, reference frame bodies or duplicate ACK logs are included.

## Rerun

On Linux with 4 KiB pages and the [shared build prerequisites](../common/README.md):

```sh
python3 experiments/common/build.py
python3 experiments/timeline-latency/run.py
python3 experiments/timeline-latency/stats.py --table PATH_TO_PRINTED_RUN_DIRECTORY
cargo test --locked -p tracing-lance-cli --bin tracing-lance wait::tests:: -- --test-threads=1
```

The first printed path is the run directory; `sparse/`, `burst/`, and `deep/` go beneath it. Pin to four allowed CPUs with `taskset` to approximate the original affinity (0–3 on that host). New output is host- and load-specific, not a match requirement for the recorded timings. The local [interactive writer](sparse.rs) and sample loop come from the [earlier probe trial](../../design/reader/probe-trial0.gpt62a.md#two-followers-same-final-rename). The burst writer waits for its publication sample and flush response, not for sink progress; actual seals arrive more slowly than the target schedule. The run verifies that both sinks commit the final frame with no extra seal or producer shutdown, checks each database against a finite replay, and tests empty replay after its cursor.
