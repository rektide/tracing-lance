#!/usr/bin/env bash
set -euo pipefail

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
root=$(cd -- "$here/../.." && pwd -P)
scratch="$root/.test-agent/field-features"
mkdir -p "$scratch"
run=$(mktemp -d "$scratch/run.XXXXXXXX")
trap 'rm -rf -- "$run"' EXIT
export TMPDIR="$run"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export RUSTFLAGS="${RUSTFLAGS:--C link-arg=-fuse-ld=lld}"

build() {
    local role=$1
    shift
    cargo build --manifest-path "$here/Cargo.toml" --locked --no-default-features "$@"
    # Preserve each binary before the next configuration replaces this path.
    cp --reflink=auto -- "$CARGO_TARGET_DIR/debug/field-features" "$run/$role"
}

build off "$@"
build text --features list-struct "$@"
build signed --features i64 "$@"
build unsigned --features u64 "$@"
build float --features f64 "$@"
build wide --features i64,u64,f64 "$@"

printf 'Scratch filesystem: %s\n' "$(stat -f -c '%T' "$run")"
for writer in wide text signed unsigned float off; do
    order=normal
    [[ "$writer" != wide ]] || order=reverse
    uri="file://$run/table-$writer"
    "$run/$writer" create "$uri" "$order"
    if [[ "$writer" == wide ]]; then
        for reader in wide text signed unsigned float off; do
            "$run/$reader" read "$uri" "$writer" "$order"
        done
    else
        "$run/wide" read "$uri" "$writer" "$order"
    fi
done

# Use matching child order in these tests (unlike the reversed read fixture).
for writer in wide text; do
    uri="file://$run/append-$writer"
    "$run/$writer" create "$uri" normal
    if [[ "$writer" == wide ]]; then
        "$run/text" mixed-append "$uri" wide
    else
        "$run/wide" mixed-append "$uri" text
    fi
done

printf 'PASS: both read directions; base and retained WAL; mixed-width append probes\n'
