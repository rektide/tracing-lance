#!/usr/bin/env bash
set -euo pipefail
umask 077

here=$(cd -- "$(dirname -- "$0")" && pwd -P)
cd "$(git -C "$here" rev-parse --show-toplevel)"
tiers=${TAIL_PERF_TIERS:-1,64,256,1024}
split_runs=${TAIL_PERF_SPLIT_RUNS:-64}
export TMPDIR="$PWD/.test-agent/tmp" CARGO_TARGET_DIR="$PWD/target" CARGO_BUILD_JOBS=3
export CARGO_PROFILE_DEV_DEBUG=0 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
mkdir -p "$TMPDIR" .test-agent/native-tail-perf
work=$(mktemp -d "$PWD/.test-agent/native-tail-perf/run.XXXXXXXX")
printf 'Results: %s\n' "$work"

paths=(Cargo.toml Cargo.lock .cargo reader/Cargo.toml reader/src reader/cli/Cargo.toml reader/cli/src
       reader/examples/tail_cost.rs storage/native/Cargo.toml storage/native/src capture/Cargo.toml capture/src
       experiments/native-tail-checks/perf/{run.sh,witness.rs,summarize.py})
hash_inputs() {
    git ls-files -z --cached --others --exclude-standard --deduplicate -- "${paths[@]}" |
        while IFS= read -rd '' f; do if [[ -f $f ]]; then printf '%s\0' "$f"; fi; done |
        sort -z | xargs -0 sha256sum
}
{
    printf 'commit=%s\nhistory_tiers=%s\nsplit_runs=%s\nprofile=dev,unoptimized,debug=0; lld\n' "$(git rev-parse HEAD)" "$tiers" "$split_runs"
    date -u +%FT%TZ
    uname -srmo
    stat -f -c 'filesystem=%T' "$work"
    grep -m1 '^model name' /proc/cpuinfo
    rustc +stable --version
    cargo +stable --version
    git status --short -- "${paths[@]}"
} > "$work/revision.txt"
hash_inputs > "$work/inputs.sha256"

{
    cargo +stable build --locked -p tracing-lance-reader --features diagnostics --example tail_cost
    cp --reflink=auto "$CARGO_TARGET_DIR/debug/examples/tail_cost" "$work/tail_cost"
    cargo +stable build --locked -p tracing-lance-cli --bin tracing-lance
    cp --reflink=auto "$CARGO_TARGET_DIR/debug/tracing-lance" "$work/tracing-lance"
} 2>&1 | tee "$work/build.log"
hash_inputs > "$work/built-inputs.sha256"
cmp "$work/inputs.sha256" "$work/built-inputs.sha256"
(cd "$work" && sha256sum tail_cost tracing-lance) > "$work/executables.sha256"

# Keep phase logs and fixtures even on assertion/timeout. GNU timeout owns
# each process group, including child execs and CLI invocations.
{
    timeout --kill-after=20s 45m "$work/tail_cost" history "$work/history.lance" "$tiers"
    timeout --kill-after=10s 3m "$work/tail_cost" follow "$work/follow-1.lance" 1
    timeout --kill-after=10s 5m "$work/tail_cost" follow "$work/follow-64.lance" 64
    timeout --kill-after=15s 20m "$work/tail_cost" split "$work/split.lance" "$split_runs"
    timeout --kill-after=10s 2m "$work/tail_cost" cli-bytes "$work/frames.lance" "$work/tracing-lance" "$work"
} > "$work/raw.csv" 2> "$work/stderr.log"

python3 "$here/summarize.py" "$work" | tee "$work/summary.csv"
