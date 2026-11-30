# Timeline lab support

For [acceptance](../timeline-acceptance/README.md), [pressure](../timeline-pressure/README.md), and [latency](../timeline-latency/README.md). The shared [SQLite sink](sink.py) inserts the exact frame, applies its timeline effect and stores the supplied exclusive token in one transaction. It ACKs only after commit returns. This is experiment instrumentation, not a supported consumer.

The sink preserves `span_update` frames in its effects log but projects only span opens/closes and events; it does not fold span fields. The recorded fixtures did not emit updates and retain their original ordinals.

From the repository root on Linux:

```sh
python3 experiments/common/build.py
```

Use Python 3.11+ with `sqlite3` and assertions enabled, a Cargo/Rust toolchain compatible with the workspace lockfile (tested with Rust 1.99.0), and native build tools including a C/C++ compiler, linker and `protoc`. Cargo needs registry access or a populated cache (`build.py --offline`). Lance makes a cold build large; allow several GB of disk and memory, use `CARGO_BUILD_JOBS` to limit parallelism, and consider `RUSTFLAGS='-C link-arg=-fuse-ld=lld'` if `lld` is installed.

The build stages a small Cargo workspace in the ignored `.work/` directory with links to the checkout's sources. It derives a local lock from the checked-in `Cargo.lock`, verifies that the added fixtures do not change the locked third-party package set, then builds the shipped CLI and all lab fixtures with `--locked`. No original scratch, precompiled binaries, or specific artifact hashes are required. No source manifests are modified. Drivers print a new private run directory under `.work/runs/` and leave it for inspection; fresh UUIDs, timestamps and results are not the checked-in `recorded/` data. Run on a local filesystem that supports locking and physical retirement. These drivers generate their own synthetic roots, never take a live capture root as input, and do not remove old runs.
