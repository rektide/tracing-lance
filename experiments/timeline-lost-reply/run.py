#!/usr/bin/env python3
"""Run and assert the hot/cold arms. Only the driver gets to inspect both databases."""
import hashlib
import json
import os
import platform
import signal
import sqlite3
import subprocess as sp
import sys
import tempfile
import time
import uuid
from contextlib import ExitStack, closing
from pathlib import Path

from wire import binding, db, encode

HERE = Path(__file__).resolve().parent
SCRATCH = HERE / '.scratch'
CLI, FIXTURE = (SCRATCH / 'bin' / name for name in ('tracing-lance', 'fixture'))


def source_state(root):
    read = lambda path: json.loads((root / path).read_bytes())
    return dict(head=read('head')['tip'], floor=read('floor')['point'], deleting=read('floor')['deleting'],
                segments=sorted(p.name for p in root.glob('segment-*')), manifests=len(list(
                    (root / 'events.lance/_versions').glob('*.manifest'))))


def tail(root, g, after=None):
    return sp.check_output([CLI, 'tail', '--root', root, '--generation', g, '--once'] +
                           (['--after', after] if after else []), timeout=45)


def spawn(stack, arm, phase, script, *args):
    def opened(ext):
        return stack.enter_context((arm / f'{phase}.{script}.{ext}').open('wb'))
    p = sp.Popen([sys.executable, HERE / (script + '.py'), *args], cwd=arm,
                 stdout=opened('jsonl'), stderr=opened('err'))
    def stop():
        if p.poll() is None:
            p.kill()
        p.wait(timeout=10)
    stack.callback(stop)
    return p


def wait_marker(path, word, proc):
    deadline = time.monotonic() + 55
    while encode(dict(event=word)).strip()[1:-1] not in path.read_bytes():
        assert proc.poll() is None and time.monotonic() < deadline, (word, path, proc.returncode)
        time.sleep(0.01)


def snapshot(arm, frames, expected_local, expected_remote):
    k = expected_remote
    with closing(db(arm / 'remote.sqlite', True)) as con:
        assert con.execute('pragma integrity_check').fetchone() == ('ok',)
        effects = [f for f, in con.execute('select frame from timeline order by seq')]
        receipts = list(con.execute('select operation,binding,seq from receipts order by seq'))
        assert effects == frames[:k]
        assert receipts == [(binding(f)['operation'], encode(binding(f)), i)
                            for i, f in enumerate(effects, 1)]
    with closing(db(arm / 'local.sqlite', True)) as con:
        assert con.execute('pragma integrity_check').fetchone() == ('ok',)
        n, token = con.execute('select n,token from progress').fetchone()
        pending = [json.loads(b) for b, in con.execute('select descriptor from pending')]
        assert n == expected_local and token == binding(frames[n - 1])['after']
        assert pending == ([binding(frames[2])] if n == 2 else [])
    return dict(cursor=token, pending=[b['operation'] for b in pending],
                effects=[json.loads(f)['ordinal'] for f in effects], receipts=len(receipts))


def phase(work, case, label, root, g, frames, *, gate='none', policy='exact'):
    arm = work / case
    arm.mkdir(exist_ok=True)
    hot = label == 'hot'
    lost = gate != 'none'
    held = not hot and policy != 'exact'
    remote = arm / 'remote.sqlite'
    before_hash = hashlib.sha256(remote.read_bytes()).hexdigest() if not hot else None
    dest_log = arm / (label + '.destination.jsonl')
    with ExitStack() as stack:
        server = spawn(stack, arm, label, 'destination', gate, policy)
        wait_marker(dest_log, 'ready', server)
        client = spawn(stack, arm, label, 'consumer', CLI, root, g)
        if lost:
            wait_marker(dest_log, 'withheld', server)
            assert client.poll() is None
            client.kill()  # Destination is parked before sendall, client still waiting.
        rc = client.wait(timeout=55)
        assert rc == (-signal.SIGKILL if lost else 3 if held else 0), (arm, label, rc)
        assert server.poll() is None
    def records(script):
        return [json.loads(line) for line in (arm / f'{label}.{script}.jsonl').read_bytes().splitlines()]
    c, d = records('consumer'), records('destination')
    assert c[0] == dict(event='read', after=None if hot else binding(frames[1])['after'],
                        ordinals=[1, 2, 3, 4] if hot else [3, 4])
    advances = [[e['ordinal'], e['basis']] for e in c if e['event'] == 'advance']
    assert advances == ([[i, 'reply'] for i in range(1, 3 if lost else 5)] if hot else
                        [] if held else [[3, 'lookup'], [4, 'reply']])
    by_id = {binding(f)['operation']: i for i, f in enumerate(frames, 1)}
    calls = [[e['method'], by_id[e['operation']]] for e in d if e['event'] == 'call']
    assert calls == ([['apply', i] for i in range(1, 4 if lost else 5)] if hot else
                     [['check', 3]] if held else [['check', 3], ['apply', 4]])
    observations = [e['reply'] for e in d if e['event'] == 'observed']
    withheld = [e['committed'] for e in d if e['event'] == 'withheld']
    assert withheld == ([gate == 'after-commit'] if lost else [])
    assert len(observations) == int(not hot)
    if not hot:
        reply = observations[0]
        if policy == 'opaque':
            assert reply == dict(outcome='unknown')
        else:
            actual, expected = reply['binding'], binding(frames[2])
            different = [key for key in expected if actual[key] != expected[key]]
            assert reply['outcome'] == 'committed' and set(actual) == set(expected)
            assert different == ([] if policy == 'exact' else [policy.removeprefix('wrong-')])
        if held:
            assert c[-1] == dict(event='hold', after=binding(frames[2])['after'], reply=reply)
            assert hashlib.sha256(remote.read_bytes()).hexdigest() == before_hash
    local_n = 2 if lost or held else 4
    remote_n = (2 if case == 'opaque-unapplied' else 3) if local_n == 2 else 4
    return dict(case=case, phase=label, consumer_pid=client.pid, destination_pid=server.pid, rc=rc,
                read=c[0]['ordinals'], cli_after=c[0]['after'], advances=advances, calls=calls,
                observed=observations, withheld_after_commit=withheld,
                **snapshot(arm, frames, local_n, remote_n))


def main():
    os.umask(0o077)
    work = Path(tempfile.mkdtemp(prefix='run-', dir=SCRATCH))
    print(work, flush=True)
    os.environ['TMPDIR'] = str(work)
    root, g = work / 'root', str(uuid.uuid4())
    cases = ['reference', 'exact', 'opaque-applied', 'opaque-unapplied', 'mismatch']
    def fixture(verb):
        (work / (verb + '.log')).write_bytes(sp.check_output([FIXTURE, verb, root, g], timeout=55))
    fixture('seed')
    hot = source_state(root)
    tip = dict(seq=1, end=4)
    assert (hot['head'], hot['floor'], hot['deleting'], hot['manifests']) == (tip, dict(seq=0, end=0), False, 1)
    assert len(hot['segments']) == 1 and (root / hot['segments'][0] / 'seal').is_file()
    raw = tail(root, g)
    frames = raw.splitlines(keepends=True)
    rows = [json.loads(f)['row'] for f in frames]
    assert [r['kind'] for r in rows] == ['span_open', 'span_open', 'event', 'span_close']
    assert [r['name'] for r in [rows[0], rows[1], rows[3]]] == ['A', 'B', 'A']
    assert len({r['capture_id'] for r in rows}) == 1
    assert rows[0]['span_id'] != rows[1]['span_id']
    assert rows[2]['parent_id'] == rows[0]['span_id'] == rows[3]['span_id']
    assert json.loads(rows[2]['fields_json']) == [['message', 'synthetic mark']]
    assert [json.loads(f)['after'] for f in frames] == [f'tl1:{g}:{i}' for i in range(1, 5)]
    (work / 'hot.jsonl').write_bytes(raw)
    out = [dict(schema='timeline-lost-reply/v1', run=work.name, generation=g, hot=hot,
                row3=binding(frames[2]), hot_sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw),
                kernel=platform.release(), python=platform.python_version(), sqlite=sqlite3.sqlite_version)]
    for case in cases:
        gate = 'none' if case == 'reference' else 'before-effect' if case == 'opaque-unapplied' else 'after-commit'
        out.append(phase(work, case, 'hot', root, g, frames, gate=gate))
    fixture('retire')
    cold = source_state(root)
    assert cold == dict(head=tip, floor=tip, deleting=False, segments=[], manifests=2)
    cold_raw = tail(root, g)
    assert cold_raw == raw
    out.append(dict(cold=cold, cold_sha256=hashlib.sha256(cold_raw).hexdigest()))
    for case, policies in zip(cases[1:], [['exact'], ['opaque'] * 2, ['opaque'] * 2,
                                          ['wrong-operation', 'wrong-contract', 'wrong-sha256']], strict=True):
        for i, policy in enumerate(policies, 1):
            out.append(phase(work, case, f'cold-{i}', root, g, frames, policy=policy))
    assert tail(root, g, out[1]['cursor']) == b''  # verified tip of reference
    path = work / 'result.jsonl'
    path.write_bytes(b''.join(encode(e) for e in out))
    print(f'PASS {path}')


if __name__ == '__main__':
    main()
