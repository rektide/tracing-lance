#!/usr/bin/env python3
"""Build the real CLI and Rust lab fixtures with Cargo, outside the source workspace."""

import argparse
import os
import re
import shutil
import subprocess
import tomllib

from lab import WORK

ROOT = WORK.parents[2]
PACKAGE = "tracing-lance-timeline-lab"
MANIFEST = """\
[package]
name = "tracing-lance-timeline-lab"
version.workspace = true
edition.workspace = true
publish.workspace = true

[dependencies]
tracing-lance = { path = "../capture" }
tracing-lance-reader = { path = "../reader" }
tracing.workspace = true
tracing-subscriber = { version = "0.3", default-features = false, features = ["registry"] }
uuid = { version = "1", features = ["v4"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"

[lib]
name = "timeline_direct"
path = "../experiments/timeline-pressure/direct.rs"
crate-type = ["cdylib"]

[[bin]]
name = "timeline-acceptance-fixture"
path = "../experiments/timeline-acceptance/fixture.rs"

[[bin]]
name = "timeline-pressure-fixture"
path = "../experiments/timeline-pressure/fixture.rs"

[[bin]]
name = "timeline-sparse-writer"
path = "../experiments/timeline-latency/sparse.rs"
"""


def dependencies(lock):
    """The added workspace member must not change any locked third-party package."""
    packages = tomllib.loads(lock.read_text())["package"]
    return {
        (p["name"], p["version"], p["source"], p.get("checksum"))
        for p in packages
        if "source" in p
    }


def link(source, dest):
    if not dest.is_symlink():
        dest.symlink_to(source, target_is_directory=True)
    if dest.resolve() != source:
        raise RuntimeError(f"Staged path {dest} does not resolve to {source}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--offline", action="store_true", help="Only use the local Cargo cache"
    )
    args = parser.parse_args()
    os.umask(0o077)
    stage = WORK / "workspace"
    (stage / "lab").mkdir(parents=True, exist_ok=True)
    (stage / "experiments").mkdir(exist_ok=True)
    for name in ("capture", "reader", "storage"):
        link(ROOT / name, stage / name)
    for name in ("timeline-acceptance", "timeline-pressure", "timeline-latency"):
        link(ROOT / "experiments" / name, stage / "experiments" / name)
    manifest, replacements = re.subn(
        r"(?m)^members\s*=\s*\[",
        'members = ["lab", ',
        (ROOT / "Cargo.toml").read_text(),
    )
    if replacements != 1:
        raise RuntimeError("Expected one members array in the source Cargo workspace")
    (stage / "Cargo.toml").write_text(manifest)
    (stage / "lab" / "Cargo.toml").write_text(MANIFEST)
    lock = stage / "Cargo.lock"
    shutil.copyfile(ROOT / "Cargo.lock", lock)
    target = WORK / "target"
    # Keep all generated paths private and predictable, including linker temporaries.
    (WORK / "tmp").mkdir(exist_ok=True)
    env = os.environ | {"CARGO_TARGET_DIR": str(target), "TMPDIR": str(WORK / "tmp")}

    def cargo(*args, **kwargs):
        subprocess.run(
            ["cargo", *args, *offline], cwd=stage, env=env, check=True, **kwargs
        )

    offline = ["--offline"] if args.offline else []
    cargo("metadata", "--format-version=1", stdout=subprocess.DEVNULL)
    if dependencies(lock) != dependencies(ROOT / "Cargo.lock"):
        raise RuntimeError(
            "Timeline fixture unexpectedly changed the locked third-party package set"
        )
    cargo("build", "--locked", "-p", "tracing-lance-cli", "-p", PACKAGE)


if __name__ == "__main__":
    main()
