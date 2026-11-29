# Timeline acceptance across WAL retirement

The [original experiment report](../../design/reader/timeline-acceptance0.gpt62a.md) compares a hot uninterrupted reference to a pre-commit and a post-commit kill at ordinal 3. Both killed sinks ACKed `1,2`; once the only segment was unlinked, their durable cursors, not ACKs, resumed at `3,4` and `4` respectively.

## Rerun

From the checkout root on Linux with the [shared build prerequisites](../common/README.md):

```sh
python3 experiments/common/build.py
python3 experiments/timeline-acceptance/run.py
```

The driver waits for each `SIGSTOP`, kills the parked sink and then lets a real capture owner materialize and retire the source. It checks the recovered SQLite effects and cursors, exact suffixes and hot/cold replay, and empty replay at the terminal token. The new transcript and all run products stay under the printed private directory.

## Original observation (November 29, 2026)

[Transcript](recorded/transcript.txt) from `run-78l587xo` includes the original PIDs, park markers and exits, seal timestamp (Unix µs), floor transition, and observed SQLite prefixes. [Hot JSONL](recorded/hot.jsonl) is the original four frames including LF and exact timestamps; `sha256sum` gives `67c13b2e300e1b402e84153975ffed331479248c6b1a121a846c50fbd1335975`. The original cold stream was byte-identical. The [pre](recorded/pre.ack) and [post](recorded/post.ack) ACK files and the reference and resume ACK files retain exact parse/commit monotonic nanoseconds, not delivery timestamps. After unlink the recovered pre-commit state lacked event 3 and held token 2; the recovered post-commit state included exactly one event 3 and held token 3. Both final states included A's close and no observed close for B. The original databases, duplicate cold stream and retired source root are not included.
