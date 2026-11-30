# tracing-lance

Several Rust `tracing` producers can write to one local Lance dataset. Each
producer start gets its own native WAL shard and fresh run ID. An independent
archive owner publishes those rows to the same base table for ordinary Lance
queries. See the [capture guide](capture/README.md) for setup, mapping and limits.

The [native/2 schema reference](SCHEMA.md) lists every column and explains which
Rust `tracing` callbacks and values survive capture. The [epic and ticket
outline](ROADMAP.md) maps the qualified build to its evidence and proposes the
next work on tracing fidelity, span queries, archive operations and long histories.

`(capture_id, producer_seq)` is the occurrence address in both tiers. The
worker assigns consecutive sequences after admission; clocks and duplicate
payloads don't affect identity. A native `WalTailer` can observe durable rows
before any base commit. A fresh plain table query sees only archived rows.

The [reader and `tracing-lance tail`](reader/README.md) replay archived and hot
rows, resume after a caller-owned per-run bookmark, and follow new publications.
Use `tracing-lance tail --dataset "$DATASET" --source-id "$SOURCE" --once`
to drain a finite opening cut, or omit `--once` to follow. The workspace shares
`tracing-lance-native` across capture and read-only consumption. Old envelope
WAL and history crates remain excluded; open old roots with their original
revision. No automatic format migration, SQLite, Kubeless or OTel runtime.

```sh
mkdir -p .test-agent/native-demo
demo=$(mktemp -d "$PWD/.test-agent/native-demo/run.XXXXXXXX")
TMPDIR="$demo" CARGO_TARGET_DIR="$PWD/target" CARGO_PROFILE_DEV_DEBUG=0 \
  CARGO_BUILD_JOBS=3 RUSTFLAGS='-C link-arg=-fuse-ld=lld' \
  cargo +stable run --locked -p tracing-lance --example quickstart -- "$demo/trace.lance"
```

The [producer build design](design/tracing/producer-build0.gpt62a.md) and
[native storage preflight](design/tracing/native-storage-preflight0.gpt62s.md)
explain the WAL publication and reclamation choices.
