#!/usr/bin/env bash
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
scratch="$here/.scratch"
mkdir -p "$scratch/tmp" "$scratch/bin"
export TMPDIR="$scratch/tmp" CARGO_TARGET_DIR="$scratch/target"
# Give Cargo an ordinary example target in a private copy of the locked product
# workspace. No example/manifest edits in the checkout and no rlib discovery.
src=$(mktemp -d "$scratch/src-XXXXXX")
cp -R "$root"/{capture,storage,reader,Cargo.toml,Cargo.lock} "$src/"
cp "$here/fixture.rs" "$src/capture/examples/lost_reply.rs"
cd "$src"
cargo build --locked -p tracing-lance --example lost_reply
cargo build --locked -p tracing-lance-cli --bin tracing-lance
cp "$CARGO_TARGET_DIR/debug/examples/lost_reply" "$scratch/bin/fixture"
cp "$CARGO_TARGET_DIR/debug/tracing-lance" "$scratch/bin/"
