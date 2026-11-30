"""External reads of a real SSTable. Run via run.sh; no WAL entry is opened."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import uuid

import lance
from lance.mem_wal import CompactedSsTable, LsmScanner, ShardSnapshot
import lancedb
import pyarrow as pa
from table_pb2 import ShardManifest  # generated from the pinned Lance source

SCHEMA = pa.schema(
    [
        pa.field(
            "id",
            pa.int64(),
            nullable=False,
            metadata={"lance-schema:unenforced-primary-key": "true"},
        ),
        pa.field("value", pa.int64(), nullable=False),
    ]
)


def batch(ids, values):
    return pa.table({"id": ids, "value": values}, schema=SCHEMA)


def manifest(root):
    # One manual shard in this fixture; list immutable manifests, not SSTable
    # directories (a partially written SSTable isn't a published generation).
    [shard] = (root / "t.lance" / "_mem_wal").iterdir()
    return max(
        (
            ShardManifest.FromString(p.read_bytes())
            for p in (shard / "manifest").glob("*.binpb")
        ),
        key=lambda m: m.version,
    )


def rows(table):
    return [(r["id"], r["value"]) for r in table.to_pylist()]


def child(root):
    ds = lance.dataset(root / "t.lance")
    m = manifest(root)
    snap = ShardSnapshot(str(uuid.UUID(bytes=m.shard_id.uuid))).with_current_generation(
        m.current_generation
    )
    for ss in m.sstables:
        snap.with_sstable(ss.generation, ss.path)

    def scan():
        return LsmScanner.from_snapshots(ds, [snap])

    raw = scan().to_table()
    page = scan().limit(None, offset=1).to_table()
    coords = scan().project(["id", "_rowid", "_rowaddr"]).with_memtable_gen().to_table()
    for row in coords.to_pylist():
        assert row["_rowid"] is None
        assert (row["_rowaddr"] is None) == (row["_memtable_gen"] > 0)
    # This public reader does its own discovery, manifest reads and exclusion.
    t = lancedb.connect(root).open_table("t")
    rte = t.search().to_arrow()
    print(
        json.dumps(
            dict(
                base=rows(ds.to_table()),
                raw=rows(raw),
                rte=rows(rte),
                page=rows(page),
                version=ds.version,
                sstables=len(m.sstables),
            )
        )
    )


def observe(root, phase, base, raw, rte, sstables):
    result = subprocess.run(
        [sys.executable, __file__, str(root)],
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        timeout=40,
    )
    r = json.loads(result.stdout)
    print(phase, r, flush=True)
    for name, expected in [("base", base), ("raw", raw), ("rte", rte)]:
        assert sorted(tuple(x) for x in r[name]) == sorted(expected), (phase, name, r)
    assert r["sstables"] == sstables, (phase, r)
    return r


def parent(root):
    a, b, c, d = (0, 0), (1, 7), (2, 7), (3, 7)
    shard = str(uuid.uuid4())
    ds = lance.write_dataset(
        batch([0], [0]), root / "t.lance", enable_stable_row_ids=True
    )
    ds.initialize_mem_wal()
    with ds.mem_wal_writer(
        shard, durable_write=True, max_memtable_batches=2, max_wal_buffer_size=1
    ) as w:
        w.put(batch([1], [7]))
        old = w.lsm_scanner()
        assert sorted(rows(old.to_table())) == [a, b]
        before = observe(root, "before flush", [a], [a], [a], 0)
        w.put(batch([2], [7]))
        assert sorted(rows(old.to_table())) == [a, b, c]  # same active Arc
        w.put(batch([3], [7]))  # rollover; third put remains active
        deadline = time.monotonic() + 10
        while not manifest(root).sstables:
            assert (
                time.monotonic() < deadline
            ), "timed out waiting for manifest publication"
            time.sleep(0.02)
        assert sorted(rows(old.to_table())) == [a, b, c]
        assert sorted(rows(w.lsm_scanner().to_table())) == [a, b, c, d]
        after = observe(root, "published, writer open", [a], [a, b, c], [a, b, c], 1)
        assert before["version"] == after["version"]
        # If we had consumed the one original row and resumed at offset 1,
        # we would repeat that row and miss one of the newly published rows.
        paged = [tuple(x) for x in after["page"]]
        assert a in paged and not {b, c}.issubset(paged)
    # Close flushes the remaining active generation without a further put.
    observe(root, "closed", [a], [a, b, c, d], [a, b, c, d], 2)

    # Deliberate negative control: compact both runs using a marked base
    # transaction, then change key 1 in base. Re-supplying the old SSTables
    # makes a stale positive generation shadow the newer base value.
    ds = lance.dataset(root / "t.lance")
    (
        ds.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .mark_sstables_as_compacted([CompactedSsTable(shard, 2)])
        .execute(batch([1, 2, 3], [7, 7, 7]))
    )
    ds.update({"value": "99"}, where="id = 1")
    updated = [a, (1, 99), c, d]
    observe(root, "compacted then updated", updated, [a, b, c, d], updated, 2)


if __name__ == "__main__":
    assert lance.__version__ == "14.0.3" and lancedb.__version__ == "0.41.0"
    if len(sys.argv) == 2:
        child(Path(sys.argv[1]))
    else:
        with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"]) as tmp:
            parent(Path(tmp))
