#!/usr/bin/env python3
"""Local synthetic lab sink. One DB per generation. Plain INSERT, no duplicate suppression."""
import argparse, ctypes as ct, json, os, signal, sqlite3, sys, time, traceback


def main():
    p = argparse.ArgumentParser()
    p.add_argument("db")
    p.add_argument("gen")
    p.add_argument("--stop", choices=["pre", "post"])
    p.add_argument("--at", type=int, default=3)
    p.add_argument("--delay-ms", type=float, default=0)
    p.add_argument("--direct-root")
    p.add_argument("--direct-library")
    p.add_argument("--after")
    p.add_argument("--abandon", action="store_true")
    p.add_argument("--unbuffered-through-stop", action="store_true")
    a = p.parse_args()
    if bool(a.direct_root) != bool(a.direct_library):
        p.error("--direct-root and --direct-library must be supplied together")
    db = sqlite3.connect(a.db, isolation_level=None)
    assert db.execute("pragma journal_mode=delete").fetchone() == ("delete",)
    db.execute("pragma synchronous=full")
    assert db.execute("pragma synchronous").fetchone() == (2,)
    db.executescript(
        """CREATE TABLE IF NOT EXISTS cursor(single INTEGER PRIMARY KEY CHECK(single=1), g TEXT, n INTEGER, token TEXT);
      CREATE TABLE IF NOT EXISTS effects(g TEXT, n INTEGER, frame BLOB NOT NULL, PRIMARY KEY(g,n));
      CREATE TABLE IF NOT EXISTS spans(c TEXT, s INTEGER, name TEXT, opened INTEGER, closed INTEGER, PRIMARY KEY(c,s));
      CREATE TABLE IF NOT EXISTS events(g TEXT, n INTEGER, c TEXT, parent INTEGER, fields TEXT, PRIMARY KEY(g,n));"""
    )
    if db.execute("select count(*) from cursor").fetchone() == (0,):
        db.execute("insert into cursor values(1,?,0,?)", (a.gen, "tl1:" + a.gen + ":0"))

    def stop(side, n):
        if a.stop == side and n == a.at:
            print(
                f"PARK {side} n={n} in_transaction={db.in_transaction}",
                file=sys.stderr,
                flush=True,
            )
            os.kill(os.getpid(), signal.SIGSTOP)

    def accept(raw):
        if not raw.endswith(b"\n"):
            raise RuntimeError("incomplete frame")
        f = json.loads(raw)
        parsed = time.monotonic_ns()
        r = f["row"]
        g = f["generation"]
        n = f["ordinal"]
        t = f["after"]
        assert g == a.gen and t == f"tl1:{g}:{n}"
        if a.delay_ms:
            time.sleep(a.delay_ms / 1000)
        db.execute("begin immediate")
        assert db.execute("select g,n from cursor").fetchone() == (g, n - 1)
        db.execute("insert into effects values(?,?,?)", (g, n, raw))
        c = r["capture_id"]
        s = r["span_id"]
        if r["kind"] == "span_open":
            db.execute("insert into spans values(?,?,?,?,null)", (c, s, r["name"], n))
        elif r["kind"] == "span_close":
            assert (
                db.execute(
                    "update spans set closed=? where c=? and s=? and closed is null",
                    (n, c, s),
                ).rowcount
                == 1
            )
        elif r["kind"] == "span_update":
            # The effect log above keeps the delta verbatim. This synthetic
            # projection tracks endpoints only; it does not fold span fields.
            assert s is not None
        elif r["kind"] == "event":
            assert s is None
            parent = r["parent_id"]
            if parent is not None:
                assert db.execute(
                    "select s from spans where c=? and s=? and closed is null",
                    (c, parent),
                ).fetchone() == (parent,)
            db.execute(
                "insert into events values(?,?,?,?,?)",
                (g, n, c, parent, r["fields_json"]),
            )
        else:
            raise RuntimeError("unexpected kind")
        assert (
            db.execute(
                "update cursor set n=?,token=? where single=1 and g=? and n=?",
                (n, t, g, n - 1),
            ).rowcount
            == 1
        )
        stop("pre", n)
        if a.abandon and n == a.at:
            db.execute("rollback")
            return 1
        db.execute("commit")
        committed = time.monotonic_ns()
        stop("post", n)
        print(json.dumps(dict(ack=n, parsed=parsed, committed=committed)), flush=True)
        return 0

    if a.direct_root:
        cb = ct.CFUNCTYPE(ct.c_int, ct.c_void_p, ct.c_size_t)

        @cb
        def submit(ptr, size):
            try:
                return accept(ct.string_at(ptr, size))
            except BaseException:
                traceback.print_exc()
                os._exit(10)

        replay = ct.CDLL(a.direct_library).replay
        replay.argtypes = [ct.c_char_p, ct.c_char_p, ct.c_char_p, cb]
        replay.restype = ct.c_int
        assert replay(
            os.fsencode(a.direct_root),
            a.gen.encode(),
            a.after and a.after.encode(),
            submit,
        ) == int(a.abandon)
    else:
        if a.unbuffered_through_stop:
            # No buffered reader may read past our park frame: one byte syscall
            # per byte through the cut. Not a timing workload.
            with os.fdopen(os.dup(0), "rb", buffering=0) as unbuf:
                for _ in range(a.at):
                    assert accept(unbuf.readline()) == 0
        for raw in sys.stdin.buffer:
            assert accept(raw) == 0
    db.close()


if __name__ == "__main__":
    main()
