#!/usr/bin/env bash
set -euo pipefail

if (( $# < 2 || $# > 4 )) || [[ $1 != before && $1 != after ]]; then
    echo "usage: $0 before|after REV|worktree [ENTRY_TIERS_CSV=1,64,256,1024] [QUIET_SAMPLES=40]" >&2
    exit 2
fi

mode=$1
ref=$2
tiers=${3:-1,64,256,1024}
samples=${4:-40}
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
root=$(git -C "$here" rev-parse --show-toplevel)
scratch="$root/.test-agent/correction"
mkdir -p "$scratch"
run=$(mktemp -d "$scratch/perf-$mode.XXXXXXXX")
printf 'Results: %s\n' "$run"
mkdir "$run/rev" "$run/tmp"

rev=$ref
if [[ $ref = worktree ]]; then rev=HEAD; fi
rev=$(git -C "$root" rev-parse --verify "$rev^{commit}")
git -C "$root" archive "$rev" | tar -x -C "$run/rev"
if [[ $ref = worktree ]]; then
    # Include new modules and removals in the two workspace members. Do not
    # copy the repository's target, ignored data sets, or any scratch tree.
    paths=(Cargo.toml Cargo.lock .cargo capture storage/native)
    git -C "$root" ls-files -z --cached --others --exclude-standard --deduplicate -- "${paths[@]}" > "$run/workspace-paths"
    while IFS= read -rd '' file; do
        if [[ -f "$root/$file" ]]; then
            (cd "$root" && cp -p --parents -- "$file" "$run/rev")
        else
            rm -f -- "$run/rev/$file"
        fi
    done < "$run/workspace-paths"
fi

cp "$here/perf-native.rs" "$run/rev/capture/examples/perf_native_owner.rs"
cp "$here/perf-native-$mode.inc" "$run/rev/capture/examples/perf_native_api.inc"
{
    printf 'mode=%s\nref=%s\nbase_commit=%s\ntiers=%s\nquiet_samples=%s\n' "$mode" "$ref" "$rev" "$tiers" "$samples"
    date -u +%FT%TZ
    uname -srmo
    stat -f -c 'filesystem=%T' "$run"
    grep -m1 '^model name' /proc/cpuinfo || true
    rustc +stable --version
    cargo +stable --version
    (cd "$run/rev" && rg --files -0 --hidden Cargo.toml Cargo.lock capture storage/native | sort -z | xargs -0 sha256sum)
} > "$run/revision.txt"

(
    cd "$run/rev"
    # Serialize builds of this experiment through the copy; Cargo also locks
    # the shared target against unrelated builds. Replay this exact binary.
    flock 9
    export TMPDIR="$run/tmp" CARGO_TARGET_DIR="$root/target" CARGO_BUILD_JOBS=3
    export CARGO_PROFILE_DEV_DEBUG=0 RUSTFLAGS='-C link-arg=-fuse-ld=lld'
    cargo +stable build --locked -p tracing-lance --example perf_native_owner
    cp --reflink=auto "$CARGO_TARGET_DIR/debug/examples/perf_native_owner" "$run/perf-native-owner"
) 9>"$scratch/perf-build.lock" 2>&1 | tee "$run/build.log"

TMPDIR="$run/tmp" "$run/perf-native-owner" "$run/events.lance" "$tiers" "$samples" 2> >(tee "$run/stderr.log" >&2) | tee "$run/measurements.csv"
