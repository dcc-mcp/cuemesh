"""ADR 0006 end to end: event-source fan-out and run lineage through the real binary.

No upstream accounts or network. Runs are scheduled in the future so they stay
queued; nothing here needs a model to answer.
"""
import argparse
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'python'))
from cuemesh import CueMeshClient, CueMeshError  # noqa: E402

SOURCE_SECRET = 'fanout-secret-' + secrets.token_hex(16)
TRIGGER_SECRET = 'trigger-secret-' + secrets.token_hex(16)


def worker():
    """An ACP agent that is never prompted in this test; it only has to start."""
    for line in sys.stdin:
        rpc = json.loads(line)
        result = {'initialize': {'protocolVersion': 1, 'agentCapabilities': {}},
                  'session/new': {'sessionId': 'fanout-fixture'}}.get(rpc['method'], {})
        print(json.dumps({'jsonrpc': '2.0', 'id': rpc['id'], 'result': result}), flush=True)


def eventually(read, predicate, timeout, label):
    end = time.monotonic() + timeout
    while True:
        value = read()
        if predicate(value):
            return value
        if time.monotonic() >= end:
            raise AssertionError(f'timed out waiting for {label}: {value!r}')
        time.sleep(0.2)


@contextmanager
def service(exe, home, manifests, token):
    env = {k: v for k, v in os.environ.items() if not k.startswith(('CUEMESH_', 'DCC_MCP_'))}
    env.update(CUEMESH_HOME=str(home), CUEMESH_TOKEN=token,
               CUEMESH_WEBHOOK_FANOUT=SOURCE_SECRET, CUEMESH_WEBHOOK_TRIGGER=TRIGGER_SECRET)
    proc = subprocess.Popen([exe, 'serve', '--mode', 'local', '--dir', manifests, '--bind', '127.0.0.1:0'],
                            env=env, stdin=subprocess.DEVNULL)
    record = home / 'run' / 'cuemesh.endpoint.json'

    def endpoint():
        if proc.poll() is not None:
            raise AssertionError(f'service exited with {proc.returncode}')
        try:
            data = json.loads(record.read_text(encoding='utf-8'))
            return data['bind'] if data['pid'] == proc.pid else None
        except (FileNotFoundError, json.JSONDecodeError):
            return None

    try:
        bind = eventually(endpoint, bool, 15, 'endpoint')
        yield 'http://' + bind, CueMeshClient('http://' + bind, token=token, timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=15)


def publish(base, source_id, event_id, event, *, secret=SOURCE_SECRET, stamp=None, extra_signature=''):
    """Sign exactly as https://www.standardwebhooks.com/ specifies."""
    body = json.dumps(event, separators=(',', ':')).encode()
    stamp = str(stamp if stamp is not None else int(time.time()))
    mac = hmac.new(secret.encode(), f'{event_id}.{stamp}.'.encode() + body, hashlib.sha256).digest()
    signature = (extra_signature + ' ' if extra_signature else '') + 'v1,' + base64.b64encode(mac).decode()
    request = urllib.request.Request(
        f'{base}/api/v1/work/events/{source_id}', data=body, method='POST',
        headers={'Content-Type': 'application/json', 'webhook-id': event_id,
                 'webhook-timestamp': stamp, 'webhook-signature': signature})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, json.loads(response.read() or b'{}')
    except urllib.error.HTTPError as error:
        payload = error.read()
        error.close()
        return error.code, json.loads(payload or b'{}')


def later(seconds):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).strftime('%Y-%m-%dT%H:%M:%S+00:00')


def fanout(base, c):
    ws = 'fanout-studio'
    c.request('PUT', f'/api/v1/workspaces/{ws}', body={'name': 'Fan-out studio'})
    review = c.request('POST', f'/api/v1/workspaces/{ws}/triggers', body={
        'source': 'dcc', 'event_type': 'dcc.file.exported', 'secret_env': 'CUEMESH_WEBHOOK_TRIGGER'})
    publish_trigger = c.request('POST', f'/api/v1/workspaces/{ws}/triggers', body={
        'source': 'dcc', 'event_type': 'dcc.file.exported', 'secret_env': 'CUEMESH_WEBHOOK_TRIGGER'})
    other = c.request('POST', f'/api/v1/workspaces/{ws}/triggers', body={
        'source': 'dcc', 'event_type': 'dcc.file.opened', 'secret_env': 'CUEMESH_WEBHOOK_TRIGGER'})
    source = c.request('POST', f'/api/v1/workspaces/{ws}/event-sources',
                       body={'secret_env': 'CUEMESH_WEBHOOK_FANOUT'})
    assert source['publish_url'] == f"/api/v1/work/events/{source['id']}", source
    event = {'event_type': 'dcc.file.exported', 'external_id': 'shot_010.abc',
             'title': 'Maya exported shot_010.abc'}

    status, first = publish(base, source['id'], 'export-1', event)
    assert status == 202, (status, first)
    delivered = {d['trigger_id'] for d in first['deliveries'] if 'delivery' in d}
    assert delivered == {review['id'], publish_trigger['id']}, first
    assert other['id'] not in delivered, 'an event fans out only to matching event types'

    # A retry of the same webhook-id returns the same receipts, not new work.
    status, again = publish(base, source['id'], 'export-1', event)
    assert status == 202, (status, again)
    original = {d['trigger_id']: d['delivery']['item_id'] for d in first['deliveries']}
    retried = {d['trigger_id']: d['delivery']['item_id'] for d in again['deliveries']}
    assert original == retried, (first, again)
    for trigger in (review, publish_trigger):
        items = c.request('GET', f"/api/v1/workspaces/{ws}/triggers/{trigger['id']}/deliveries")['items']
        assert len(items) == 1, (trigger['id'], items)

    # Same id, different bytes: refused rather than silently overwritten.
    status, conflict = publish(base, source['id'], 'export-1', {**event, 'title': 'changed'})
    assert status == 409, (status, conflict)

    # No matching trigger admits nothing.
    status, none = publish(base, source['id'], 'render-1',
                           {'event_type': 'dcc.render.finished', 'external_id': 'r1', 'title': 'Render done'})
    assert (status, none['matched']) == (200, 0), (status, none)

    # Signature checks: wrong secret, stale timestamp, and dual-signing during rotation.
    assert publish(base, source['id'], 'export-2', event, secret='not-the-secret-' * 3)[0] == 401
    assert publish(base, source['id'], 'export-2', event, stamp=int(time.time()) - 600)[0] == 401
    status, rotated = publish(base, source['id'], 'export-2', event, extra_signature='v1,AAAA')
    assert status == 202, (status, rotated)

    # A disabled source refuses events; the triggers keep their own ingress.
    c.request('DELETE', f"/api/v1/workspaces/{ws}/event-sources/{source['id']}")
    assert publish(base, source['id'], 'export-3', event)[0] == 404
    print('PASS: signed fan-out to matching triggers, dedupe, conflict, signature and rotation checks.', flush=True)


def lineage(c):
    sid = c.create_session('lead')['id']

    def run(content, **extra):
        return c.request('POST', f'/api/v1/sessions/{sid}/runs',
                         body={'content': content, 'run_after': later(3600), **extra})

    parent = run('parent')
    child = run('child', parent_run_id=parent['id'])
    assert child['parent_run_id'] == parent['id'] and child['on_parent_cancel'] == 'request_cancel', child
    grandchild = run('grandchild', parent_run_id=child['id'])
    kept = run('kept', parent_run_id=parent['id'], on_parent_cancel='abandon')

    tree = c.request('GET', f"/api/v1/runs/{parent['id']}/children")
    assert tree['parent'] is None
    assert {item['run_id'] for item in tree['children']} == {child['id'], kept['id']}, tree
    up = c.request('GET', f"/api/v1/runs/{grandchild['id']}/children")
    assert up['parent']['parent_run_id'] == child['id'], up

    for bad, code in (({'parent_run_id': 'run_missing'}, 404),
                      ({'on_parent_cancel': 'abandon'}, 400),
                      ({'parent_run_id': parent['id'], 'on_parent_cancel': 'terminate'}, 400)):
        try:
            run('bad', **bad)
            raise AssertionError(f'accepted {bad}')
        except CueMeshError as error:
            assert error.status == code, (bad, error.status)

    c.request('POST', f"/api/v1/runs/{parent['id']}/cancel")
    statuses = {r['id']: c.run(r['id'])['status'] for r in (parent, child, grandchild, kept)}
    assert statuses[parent['id']] == 'cancelled', statuses
    assert statuses[child['id']] == 'cancelled', statuses
    assert statuses[grandchild['id']] == 'cancelled', statuses
    assert statuses[kept['id']] == 'queued', statuses
    print('PASS: lineage links, children view, validation and cascading cancel with abandon.', flush=True)


def goals(c):
    """ADR 0007 over HTTP. A deadline already in the past makes the claim-time
    refusal deterministic: no model has to run for the limit to fire."""
    sid = c.create_session('lead')['id']
    past = (datetime.now(timezone.utc) - timedelta(seconds=5)).strftime('%Y-%m-%dT%H:%M:%S+00:00')

    root = c.request('POST', f'/api/v1/sessions/{sid}/runs', body={
        'content': 'bounded root', 'run_after': later(3600),
        'goal': {'objective': 'ship the turntable', 'max_runs': 3, 'max_total_tokens': 50000}})
    assert root['goal']['max_runs'] == 3 and root['goal']['status'] == 'active', root
    view = c.request('GET', f"/api/v1/runs/{root['id']}/goal")
    assert view['remaining'] == {'runs': 3, 'total_tokens': 50000, 'cost_micros': None}, view

    child = c.request('POST', f'/api/v1/sessions/{sid}/runs', body={
        'content': 'child', 'run_after': later(3600), 'parent_run_id': root['id']})
    # A child resolves to its root's goal.
    assert c.request('GET', f"/api/v1/runs/{child['id']}/goal")['goal']['root_run_id'] == root['id']

    for bad, code in (({'parent_run_id': root['id'], 'goal': {'max_runs': 1}}, 400),
                      ({'goal': {'max_runs': 0}}, 400),
                      ({'goal': {'deadline': 'tomorrow'}}, 400),
                      ({'goal': {'max_turns': 3}}, 422)):
        try:
            c.request('POST', f'/api/v1/sessions/{sid}/runs',
                      body={'content': 'bad', 'run_after': later(3600), **bad})
            raise AssertionError(f'accepted {bad}')
        except CueMeshError as error:
            assert error.status in (code, 400, 422), (bad, error.status)

    # The goal is part of the idempotency fingerprint: a replay must match it.
    keyed = {'content': 'keyed', 'run_after': later(3600), 'goal': {'max_runs': 2}}
    first = c.request('POST', f'/api/v1/sessions/{sid}/runs', body=keyed, idempotency_key='goal-key')
    again = c.request('POST', f'/api/v1/sessions/{sid}/runs', body=keyed, idempotency_key='goal-key')
    assert again['id'] == first['id'] and again['goal']['max_runs'] == 2, again
    for changed in ({'max_runs': 3}, None):
        body = {k: v for k, v in keyed.items() if k != 'goal'}
        if changed:
            body['goal'] = changed
        try:
            c.request('POST', f'/api/v1/sessions/{sid}/runs', body=body, idempotency_key='goal-key')
            raise AssertionError(f'replay with goal {changed} was accepted')
        except CueMeshError as error:
            assert error.status == 409, (changed, error.status)

    # A tree whose deadline has passed admits nothing: the first claim refuses it.
    late_sid = c.create_session('lead')['id']
    late = c.request('POST', f'/api/v1/sessions/{late_sid}/runs', body={
        'content': 'too late', 'goal': {'deadline': past}})
    refused = eventually(lambda: c.run(late['id']), lambda r: r['status'] == 'cancelled', 30, 'deadline refusal')
    assert refused['error'] == 'goal_limit:deadline', refused
    late_goal = c.request('GET', f"/api/v1/runs/{late['id']}/goal")['goal']
    assert (late_goal['status'], late_goal['stop_reason']) == ('exhausted', 'deadline'), late_goal
    print('PASS: goals over HTTP: remaining budget, child resolution, validation, deadline refusal.', flush=True)


def codex_worker():
    """Fake Codex app-server that calls the per-run cuemesh_automation MCP URL
    passed via `-c mcp_servers.cuemesh_automation.url=...` during a turn."""
    mcp_url = None
    for arg in sys.argv[1:]:
        if arg.startswith('mcp_servers.cuemesh_automation.url='):
            mcp_url = json.loads(arg.split('=', 1)[1])
    for line in sys.stdin:
        msg = json.loads(line)
        mid = msg.get('id')
        method = msg.get('method', '')
        if mid is None:
            continue
        if method == 'initialize':
            print(json.dumps({'id': mid, 'result': {}}), flush=True)
        elif method == 'thread/start':
            params = msg.get('params') or {}
            instructions = params.get('developerInstructions') or ''
            assert 'create_schedule' in instructions, f'missing automation note: {instructions!r}'
            print(json.dumps({
                'id': mid,
                'result': {
                    'thread': {'id': 'th_1'},
                    'sandbox': params.get('sandbox') or 'read-only',
                    'approvalPolicy': params.get('approvalPolicy') or 'on-request',
                }
            }), flush=True)
        elif method == 'turn/start':
            print(json.dumps({'id': mid, 'result': {'turn': {'id': 'tu_1'}}}), flush=True)
            assert mcp_url, f'expected cuemesh_automation MCP URL in argv: {sys.argv}'
            prompt_text = ' '.join(
                block.get('text', '') for block in msg.get('params', {}).get('input', [])
                if isinstance(block, dict)
            )
            if 'check dcc-mcp every 5 minutes' in prompt_text and '[Scheduled Task' not in prompt_text:
                req = urllib.request.Request(
                    mcp_url,
                    data=json.dumps({
                        'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
                        'params': {'name': 'create_schedule', 'arguments': {
                            'name': 'dcc-mcp-5m', 'every_minutes': 5,
                            'prompt': 'Check DCC-MCP status; quiet when normal.'
                        }}
                    }).encode('utf-8'),
                    headers={'Content-Type': 'application/json'},
                )
                with urllib.request.urlopen(req, timeout=10) as resp:
                    reply = json.loads(resp.read().decode('utf-8'))
                assert not reply['result']['isError'], reply
                body = json.loads(reply['result']['content'][0]['text'])
                delta = f"created {body['schedule']['id']}"
            else:
                delta = 'scheduled check ok'
            print(json.dumps({
                'method': 'item/agentMessage/delta',
                'params': {'threadId': 'th_1', 'turnId': 'tu_1', 'delta': delta}
            }), flush=True)
            print(json.dumps({
                'method': 'turn/completed',
                'params': {'threadId': 'th_1', 'turn': {'id': 'tu_1', 'status': 'completed'}}
            }), flush=True)
        else:
            print(json.dumps({'id': mid, 'error': {'code': -32601}}), flush=True)


def agent_automation_mcp(c):
    """A Codex turn creates a 5-minute CueMesh schedule via the per-run MCP
    endpoint, without ever holding the service token."""
    sid = c.create_session('codex-lead')['id']
    run = c.request('POST', f'/api/v1/sessions/{sid}/runs',
                    body={'content': 'check dcc-mcp every 5 minutes'})
    done = eventually(lambda: c.run(run['id']),
                      lambda r: r['status'] in ('completed', 'failed', 'cancelled'),
                      30, 'codex automation turn')
    assert done['status'] == 'completed', done
    schedules = c.request('GET', '/api/v1/personal/codex-lead/schedules')['schedules']
    assert len(schedules) == 1, schedules
    assert schedules[0]['name'] == 'dcc-mcp-5m', schedules[0]
    assert schedules[0]['schedule_expr'] == '*/5 * * * *', schedules[0]
    assert schedules[0]['enabled'] is True, schedules[0]
    print('PASS: agent created a 5-minute schedule through per-run cuemesh_automation MCP.', flush=True)


def scenario(exe, root):
    home, manifest = root / 'home', root / 'manifests'
    manifest.mkdir()
    command = [sys.executable, str(Path(__file__).resolve()), '--worker']
    codex_cmd = [sys.executable, str(Path(__file__).resolve()), '--codex-worker']
    (manifest / 'cuemesh.json').write_text(json.dumps({
        'apiVersion': 'cuemesh.dev/v1', 'kind': 'Team', 'metadata': {'name': 'fanout-test'},
        'agents': [
            {'id': 'lead', 'type': 'generic',
             'entrypoints': {'acp': {'command': command, 'cwd': str(root)}},
             'capabilities': {'acp': 'supported', 'sessions': 'supported'}},
            {'id': 'codex-lead', 'type': 'generic',
             'entrypoints': {'acp': {'command': codex_cmd, 'cwd': str(root), 'protocol': 'codex-app-server'}},
             'capabilities': {'acp': 'supported', 'sessions': 'supported'}},
        ],
    }), encoding='utf-8')
    with service(exe, home, manifest, secrets.token_urlsafe(32)) as (base, c):
        fanout(base, c)
        lineage(c)
        goals(c)
        agent_automation_mcp(c)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary')
    parser.add_argument('--worker', action='store_true')
    parser.add_argument('--codex-worker', action='store_true')
    args, _ = parser.parse_known_args()
    if args.worker:
        worker()
        return
    if args.codex_worker:
        codex_worker()
        return
    with tempfile.TemporaryDirectory(prefix='cuemesh-fanout-') as directory:
        scenario(Path(args.binary).resolve(strict=True), Path(directory))


if __name__ == '__main__':
    main()
