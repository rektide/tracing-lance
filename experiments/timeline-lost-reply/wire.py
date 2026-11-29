"""Private experiment protocol: one request and at most one reply per connection."""
import hashlib
import json
import sqlite3
import uuid

if not __debug__:
    raise RuntimeError("This experiment requires assertions; do not run with -O")

DEST = "timeline/test-feed"
CONTRACT = "append-complete-frame/v1"


def binding(frame):
    f = json.loads(frame)
    after = f['after']
    assert frame.endswith(b'\n') and after == f"tl1:{f['generation']}:{f['ordinal']}"
    # Each counterfactual uses a fresh, isolated instance of this logical feed.
    key = uuid.uuid5(uuid.UUID(f['generation']), DEST + ':' + after)
    return dict(destination=DEST, contract=CONTRACT, operation=str(key), after=after,
                sha256=hashlib.sha256(frame).hexdigest())


def encode(obj):
    return (json.dumps(obj, separators=(',', ':'), sort_keys=True) + '\n').encode()


def notice(event, **fields):
    print(encode(dict(event=event, **fields)).decode(), end='', flush=True)


def db(name, readonly=False):
    conn = sqlite3.connect('file:' + str(name) + ('?mode=ro' if readonly else ''), uri=True)
    if not readonly:
        assert conn.execute('pragma journal_mode=delete').fetchone() == ('delete',)
        conn.execute('pragma synchronous=FULL')
    conn.execute('pragma foreign_keys=on')
    return conn
