"""Tag tracing numeric kinds in a native Lance JSON column; retain row identity."""

import json
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory

import lance
import pyarrow as pa


KINDS = ("i64", "u64", "f64")
ROWS = [
    [("repeat", "i64", 7), ("repeat", "u64", 7), ("msg", "text", "hi"),
     ("small", "i64", -(2**63)), ("large", "u64", 2**64 - 1), ("ms", "f64", 0.25)],
    [("count", "u64", 0)],
    [],
]


def select(fields, enabled):
    return [list(entry) for entry in fields if entry[1] == "text" or entry[1] in enabled]


def write_part(path, start, kinds, append=False):
    table = pa.table({
        "ordinal": pa.array(range(start, start + len(ROWS)), pa.uint64()),
        "fields": pa.array([json.dumps(select(fs, kinds), allow_nan=False) for fs in ROWS], pa.json_()),
    })
    lance.write_dataset(table, path, mode="append" if append else "create")


def read(path, kinds):
    ds = lance.dataset(path)
    assert ds.schema.field("fields").type == pa.json_()
    return [(r["ordinal"], select(json.loads(r["fields"]), kinds)) for r in ds.to_table().to_pylist()]


def main():
    masks = [{k for k, active in zip(KINDS, flags) if active} for flags in product([False, True], repeat=3)]
    scratch = Path(".test-agent/jsonb-field-features").resolve()
    scratch.mkdir(mode=0o700, parents=True, exist_ok=True)
    with TemporaryDirectory(dir=scratch) as root:
        for w, writer in enumerate(masks):
            path = Path(root) / f"{w}.lance"
            write_part(path, 1, writer)
            for reader in masks:
                omitted = set(KINDS) - (writer & reader)
                expected = [(n, [list(f) for f in fs if f[1] not in omitted]) for n, fs in enumerate(ROWS, start=1)]
                assert read(path, reader) == expected
        path = Path(root) / "mixed.lance"
        write_part(path, 1, {"i64"})
        write_part(path, 4, {"u64"}, append=True)
        expected = [(n, select(fs, {"i64"})) for n, fs in enumerate(ROWS, start=1)]
        expected += [(n, select(fs, {"u64"})) for n, fs in enumerate(ROWS, start=4)]
        assert read(path, KINDS) == expected
    print(f"Lance {lance.__version__}: 64 tagged JSON writer/reader masks passed; mixed append preserved six rows")


if __name__ == "__main__":
    main()
