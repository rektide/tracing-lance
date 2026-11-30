#!/usr/bin/env bash
# From the repository root. LANCE_REPO can point to any checkout with v14.0.3.
set -euo pipefail
s="$PWD/.test-agent/lsm-freshness"
mkdir -p "$s/upstream" "$s/pb"
export TMPDIR="$s"
git -C "${LANCE_REPO:-$HOME/archive/lance-format/lance}" archive c7dc014f1e722ad7dcc9a731991e4f33bb8852bb protos | tar x -C "$s/upstream"
protoc -I"$s/upstream/protos" --python_out="$s/pb" "$s/upstream/protos/"{table,file,clustering,fragment_metadata}.proto
test -d "$s/venv" || uv venv --python 3.12 "$s/venv"
uv pip install --python "$s/venv/bin/python" pylance==14.0.3 lancedb==0.41.0 pyarrow==26.0.1 protobuf==7.36.2
PYTHONPATH="$s/pb" "$s/venv/bin/python" experiments/lsm-freshness/probe.py
