# Timeline pressure: owned page versus full pipe

The [original experiment report](../../design/reader/timeline-pressure0.gpt62a.md) contrasts an embedded blocking reader with a CLI pipe. Both SQLite sinks parked in the transaction for ordinal 71, at durable cursor 70. The embedded callback held its page remainder; the CLI filled its pipe writing ordinal 73. All four source segments were retired before the driver released any sink.

## Rerun

From the checkout root, with the [shared build prerequisites](../common/README.md), use x86-64 Linux, 4 KiB pages, `tee(2)`, and access to your children's `/proc/PID/{wchan,syscall,fd}`. Containers or restricted `/proc` can block these checks. The driver selects the first up to four allowed CPUs and verifies an 8 KiB pipe. Do not use the unbuffered pressure sink as a timing benchmark.

```sh
python3 experiments/common/build.py
python3 experiments/timeline-pressure/run.py
```

An uninterrupted reference and five treatments check ordered effects, exact frames and cursor after continuing, abandoning or losing in-flight work. Reruns log both samples per pipe arm (before and after retirement), and keep all products privately in the printed run directory.

## Original observation (November 29, 2026)

```sh
python3 experiments/timeline-pressure/check-recorded.py
```

[Transcript](recorded/transcript.txt) from `run-joowhnxh` retains all four pipe measurements and the source/SQLite checks. The two original final `tee` files were byte-identical, so [one exact copy](recorded/pipe.tee) is kept. The original driver checked the same bytes at both stages but overwrote its pre-retirement sample files. Compare the retained window to [original frames 72–73](recorded/hot-72-73.jsonl); [exact frame lengths](recorded/hot-frame-lengths.csv) are derived from the original hot JSONL, including LF. The sample is all 4,096 bytes of 72 plus 4,096 of the 16,771-byte 73. The 95,664-byte page and 88,434-byte embedded remainder are JSONL equivalents, not heap sizes. Selected original stderr files show callback continuation, abandonment, reopening and the killed pipe's `output_io`. Full replay, other logs, databases and source roots are not included.
