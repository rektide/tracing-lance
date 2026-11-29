"""One serial owner. No destination DB access; recovery uses only the check RPC."""
import json
import socket
import subprocess
import sys
from contextlib import closing

from wire import binding, db, encode, notice


def rpc(**req):
    with socket.socket(socket.AF_UNIX) as s:
        s.connect('rpc.sock')
        s.sendall(encode(req))
        with s.makefile('rb') as f:
            return json.loads(f.readline())


def consume(cli, root, generation):
    with closing(db('local.sqlite')) as con:
        con.executescript('''
          create table if not exists progress(id integer primary key check(id=1), n integer, token text);
          insert or ignore into progress values (1,0,null);
          create table if not exists pending(id integer primary key check(id=1), descriptor blob not null);
        ''')
        n, token = con.execute('select n,token from progress').fetchone()
        row = con.execute('select descriptor from pending').fetchone()
        pending = json.loads(row[0]) if row else None
        args = [cli, 'tail', '--root', root, '--generation', generation, '--once']
        # Deliberately prefetch the finite suffix. Reading 4 does not submit it.
        cut = subprocess.check_output(args + (['--after', token] if token else []), timeout=45)
        frames = cut.splitlines(keepends=True)
        notice('read', after=token, ordinals=[json.loads(f)['ordinal'] for f in frames])
        assert not pending or frames, 'missing pending source row'
        for frame in frames:
            f = json.loads(frame)
            assert f['generation'] == generation and f['ordinal'] == n + 1
            b = binding(frame)
            if pending:
                assert b == pending, 'retained intent disagrees with source'
                reply = rpc(method='check', operation=pending['operation'])
                basis = 'lookup'
            else:
                with con:
                    con.execute('insert into pending values (1,?)', (encode(b),))
                reply = rpc(method='apply', binding=b, frame=frame.decode())
                basis = 'reply'
            if reply != dict(outcome='committed', binding=b):
                notice('hold', after=b['after'], reply=reply)
                return 3
            with con:
                assert con.execute('delete from pending where descriptor=?', (encode(b),)).rowcount == 1
                assert con.execute('update progress set n=?,token=? where id=1 and n=?',
                                   (f['ordinal'], f['after'], n)).rowcount == 1
            n, pending = f['ordinal'], None
            notice('advance', ordinal=n, basis=basis)
        return 0


if __name__ == '__main__':
    sys.exit(consume(*sys.argv[1:]))
