"""Single-threaded private Unix-socket destination. Crash gates are driver-only."""
import json
import signal
import socket
import sys
from contextlib import closing
from pathlib import Path

from wire import binding, db, encode, notice


def publish(req, skip):
    frame = req['frame'].encode()
    b = req['binding']
    assert binding(frame) == b
    if not skip:
        with closing(db('remote.sqlite')) as con, con:
            seq = con.execute('insert into timeline(frame) values (?)', (frame,)).lastrowid
            con.execute('insert into receipts values (?,?,?)', (b['operation'], encode(b), seq))
        # Both inserts committed; no response has been sent.
    return dict(outcome='committed', binding=b) if not skip else None


def check(operation, policy):
    # No frame supplied, no call to publish, no writable connection. Never
    # synthesize success from the request: decode the destination's stored data.
    with closing(db('remote.sqlite', readonly=True)) as con:
        row = con.execute('select binding from receipts where operation=?', (operation,)).fetchone()
    if policy == 'opaque' or not row:
        return dict(outcome='unknown')
    b = json.loads(row[0])
    if policy.startswith('wrong-'):
        field = policy.removeprefix('wrong-')
        b[field] = {'operation': '00000000-0000-0000-0000-000000000000',
                    'contract': 'queue-for-append/v0', 'sha256': '0' * 64}[field]
    else:
        assert policy == 'exact'
    return dict(outcome='committed', binding=b)


def serve(gate, policy):
    with closing(db('remote.sqlite')) as con:
        con.executescript('''
          create table if not exists timeline(seq integer primary key, frame blob not null);
          create table if not exists receipts(operation text primary key, binding blob not null,
            seq integer unique not null references timeline(seq));
        ''')
    Path('rpc.sock').unlink(missing_ok=True)
    with socket.socket(socket.AF_UNIX) as server:
        server.bind('rpc.sock')
        server.listen()
        notice('ready')
        while True:
            client, _ = server.accept()
            with client, client.makefile('rb') as stream:
                req = json.loads(stream.readline())
                method = req['method']
                if method == 'apply':
                    n = json.loads(req['frame'])['ordinal']
                    notice('call', method=method, operation=req['binding']['operation'], ordinal=n)
                    reply = publish(req, skip=n == 3 and gate == 'before-effect')
                    if n == 3 and gate != 'none':
                        notice('withheld', committed=reply is not None)
                        # Keep the connection open and send zero reply bytes.
                        while True:
                            signal.pause()
                else:
                    assert method == 'check' and set(req) == {'method', 'operation'}
                    notice('call', method=method, operation=req['operation'])
                    reply = check(req['operation'], policy)
                    notice('observed', reply=reply)
                client.sendall(encode(reply))


if __name__ == '__main__':
    serve(*sys.argv[1:])
