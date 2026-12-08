"""A native, account-free process-kill/restart test. Pass the built cuemesh binary.

Uses a temporary home, random loopback ports and a harmless stdio worker. Waits for the REAL lease deadline; no database edits.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'python'))
from cuemesh import CueMeshClient, CueMeshError  # noqa: E402


def worker(journal):
    """Persist a simulated external effect before the ambiguous acknowledgement."""
    for line in sys.stdin:
        rpc = json.loads(line)
        method = rpc['method']
        if method == 'initialize':
            result = {'protocolVersion': 1, 'agentCapabilities': {}}
        elif method == 'session/new':
            result = {'sessionId': 'owned-fixture'}
        elif method == 'session/prompt':
            blocks = [b['text'] for b in rpc['params']['prompt'] if b.get('type') == 'text']
            notes = [b for b in blocks if b.startswith('CueMesh personal notes (JSON data')]
            if blocks[-1].endswith('CRASH-WINDOW'):
                with journal.open('a', encoding='utf-8') as f:
                    f.write('effect\n')
                    f.flush()
                    os.fsync(f.fileno())
                # Wait for parent/pipe to close, without producing an acknowledgement.
                sys.stdin.read()
                return
            reply = 'note-present' if any('AURORA-27' in b for b in notes) else 'note-absent'
            if blocks[-1].endswith('CONTINUE-AFTER-RESTART'):
                # A new runtime must receive the durable history, not just current notes.
                reply += '+history-present' if any('REPORT-42' in b for b in blocks) else '+history-missing'
            print(json.dumps({'jsonrpc':'2.0', 'method':'session/update', 'params':{'sessionId':'owned-fixture',
                  'update':{'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':reply}}}}), flush=True)
            result = {'stopReason': 'end_turn'}
        elif method == 'session/close':
            result = {}
        else:
            raise ValueError(method)
        print(json.dumps({'jsonrpc':'2.0','id':rpc['id'],'result':result}), flush=True)


def in_seconds(seconds):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).strftime('%Y-%m-%dT%H:%M:%S+00:00')


def eventually(read, predicate, timeout):
    end = time.monotonic() + timeout
    while True:
        value = read()
        if predicate(value):
            return value
        if time.monotonic() >= end:
            raise AssertionError(f'timed out waiting for {read}: {value!r}')
        time.sleep(.15)


@contextmanager
def service(exe, home, manifests, token):
    env = {k:v for k,v in os.environ.items() if not k.startswith(('CUEMESH_', 'DCC_MCP_'))}
    env.update(CUEMESH_HOME=str(home), CUEMESH_TOKEN=token)
    proc = subprocess.Popen([exe, 'serve', '--mode', 'local', '--dir', manifests, '--bind', '127.0.0.1:0'],
                            env=env, stdin=subprocess.DEVNULL)
    record = home / 'run' / 'cuemesh.endpoint.json'
    def find_endpoint():
        if proc.poll() is not None:
            raise AssertionError(f'test service exited with {proc.returncode}')
        try:
            endpoint = json.loads(record.read_text(encoding='utf-8'))
            return endpoint['bind'] if endpoint['pid'] == proc.pid else None
        except (FileNotFoundError, json.JSONDecodeError):
            return None
    try:
        address = eventually(find_endpoint, bool, 15)
        yield CueMeshClient('http://' + address, token=token, timeout=5), proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=15)


def scenario(exe, root):
    home, manifest, journal = root/'home', root/'manifests', root/'test-effect.txt'
    manifest.mkdir()
    command = [sys.executable, str(Path(__file__).resolve()), '--worker', str(journal)]
    (manifest/'cuemesh.json').write_text(json.dumps({'apiVersion':'cuemesh.dev/v1','kind':'Team',
        'metadata':{'name':'restart-test'},'agents':[{'id':'lead','type':'generic',
        'entrypoints':{'acp':{'command':command,'cwd':str(root),'leader_memory':True}},
        'capabilities':{'acp':'supported','sessions':'supported'}}]}), encoding='utf-8')
    token = secrets.token_urlsafe(32)
    with service(exe, home, manifest, token) as (c, proc):
        note = c.remember('lead', 'AURORA-27', source='owner', event_key='preferred-tag', priority=10)
        c.append_feed(source='fixture', event_key='observation', kind='note', title='Archived record')
        sid = c.create_session('lead')['id']
        first = c.create_run(sid, 'Read context marker', idempotency_key='first')['id']
        assert c.wait_for_run(first, timeout=15)['output'] == 'note-present'
        safe_session = c.create_session('lead')['id']
        setup = c.create_run(safe_session, 'Project identifier: REPORT-42', idempotency_key='setup')['id']
        assert c.wait_for_run(setup, timeout=15)['status'] == 'completed'
        req = {'agent_id':'lead','session_id':sid,'prompt':'CRASH-WINDOW','max_attempts':3}
        run = c.request('POST','/api/v1/tasks',body=req,idempotency_key='crash')['id']
        eventually(lambda: journal.read_text() if journal.exists() else '', lambda v:v=='effect\n',15)
        assert c.run(run)['status'] == 'running'
        # Independent sessions run in parallel lanes now, so a due-now turn would
        # start immediately. Scheduling it a few seconds out keeps it genuinely
        # queued when the process dies, and only a web run gets leader recall.
        scheduled = in_seconds(8)
        pending = c.create_run(safe_session, 'CONTINUE-AFTER-RESTART',
                               idempotency_key='continuation', run_after=scheduled)['id']
        assert c.run(pending)['status'] == 'queued'
        dependent = c.create_run(sid, 'Waiting for predecessor', idempotency_key='dependent')['id']
        proc.kill()  # process crash after effect, before any completion receipt
        proc.wait(timeout=15)
    with service(exe, home, manifest, token) as (c, _):
        started = time.perf_counter()
        snapshot = c.resume_snapshot(sid)
        print(f'Recovery snapshot read in {(time.perf_counter()-started)*1000:.2f} ms (loopback sample).', flush=True)
        assert snapshot['session']['id'] == sid and snapshot['event_cursor'] >= 0
        assert any(m['excerpt']=='note-present' for m in snapshot['messages'])
        assert any(t['id']==run for t in snapshot['active_tasks'] + snapshot['recent_terminal_tasks'])
        assert any(e['event_key']=='observation' for e in c.feed()['items'])
        assert c.hot_memories('lead')['items'][0]['id'] == note['id']
        assert c.request('POST','/api/v1/tasks',body=req,idempotency_key='crash')['id'] == run
        resumed = c.wait_for_run(pending, timeout=15)
        assert resumed['output'] == 'note-present+history-present', resumed
        assert c.create_run(safe_session, 'CONTINUE-AFTER-RESTART',
                            idempotency_key='continuation', run_after=scheduled)['id'] == pending
        # There could be another live worker on this database. Never steal a live lease.
        final = eventually(lambda:c.run(run), lambda r:r['status'] in ('failed','completed','cancelled'),145)
        assert final['status'] == 'failed' and final['attempts'] == 1, final
        recovered = c.resume_snapshot(sid)
        receipt = next(r for r in recovered['recent_terminal_tasks'] if r['id'] == run)
        assert receipt['needs_reconciliation'], receipt
        assert journal.read_text() == 'effect\n'
        assert c.run(dependent)['status'] == 'cancelled'
        try:
            c.create_run(sid, 'Continue', idempotency_key='not-yet')
        except CueMeshError as exc:
            assert exc.status == 409, exc
        else:
            raise AssertionError('Ambiguous session allowed a new turn before reconciliation')
        # The owner inspects the independent effect journal; the gateway cannot infer this.
        resolution = {'resolution':'verified_safe_to_continue','note':'Verified one fixture effect, no outstanding work.'}
        url = f'/api/v1/sessions/{sid}/reconciliations/{run}'
        ack = c.request('POST', url, body=resolution)
        assert c.request('POST', url, body=resolution) == ack
        assert c.request('GET', url) == ack
        assert c.resume_snapshot(sid)['needs_reconciliation'] is False
        assert c.run(run)['status'] == 'failed'  # never rewrite the original receipt
        c.forget_memory('lead', note['id'])
        follow = c.create_run(sid, 'Read context after forgetting', idempotency_key='new-after-check')['id']
        assert c.wait_for_run(follow, timeout=15)['output'] == 'note-absent'
        print('PASS: queued turn continued with history/notes; uncertain effect applied once; blocked session continued only after acknowledgement.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--binary', type=Path)
    group.add_argument('--worker', type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        worker(args.worker)
    else:
        with tempfile.TemporaryDirectory() as directory:
            scenario(args.binary.resolve(strict=True), Path(directory))
