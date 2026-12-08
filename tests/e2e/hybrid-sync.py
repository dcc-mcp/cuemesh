"""Native two-process hybrid sync test (ADR 0005); no upstream accounts, DSNs or network.

python tests/e2e/hybrid-sync.py --binary /path/to/cuemesh

A hub (remote mode, owner token, CUEMESH_SYNC_NODES_FILE) and a node (local mode,
CUEMESH_SYNC_HUB_URL on loopback) run from separate temporary homes. Both are hard-killed
and restarted during the run; every wait is bounded and every child is always killed.
"""
import argparse
from contextlib import contextmanager
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import uuid

API = '/api/v1'
STATUS = API + '/sync/status'
CONFLICTS = API + '/sync/conflicts'
FAST = {'CUEMESH_SYNC_POLL_MS': '200', 'CUEMESH_SYNC_BACKOFF_MAX_MS': '1000'}


def fixture_env():
    # Never inherit a configured home, DSN, token, sync role, proxy or runtime credential.
    keep = {'SYSTEMROOT', 'WINDIR', 'PATH', 'TEMP', 'TMP', 'TMPDIR', 'LANG', 'LC_ALL'}
    return {**{k: v for k, v in os.environ.items() if k.upper() in keep},
            'NO_PROXY': '127.0.0.1', 'PYTHONDONTWRITEBYTECODE': '1'}


def worker():
    """Harmless ACP stdio agent used for one node-local run."""
    for line in sys.stdin:
        rpc = json.loads(line)
        method = rpc['method']
        if method == 'initialize':
            result = {'protocolVersion': 1, 'agentCapabilities': {}}
        elif method == 'session/new':
            result = {'sessionId': 'sync-fixture'}
        elif method == 'session/prompt':
            print(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {
                'sessionId': 'sync-fixture', 'update': {'sessionUpdate': 'agent_message_chunk',
                'content': {'type': 'text', 'text': 'node-local-ok'}}}}), flush=True)
            result = {'stopReason': 'end_turn'}
        elif method == 'session/close':
            result = {}
        else:
            raise ValueError(method)
        print(json.dumps({'jsonrpc': '2.0', 'id': rpc['id'], 'result': result}), flush=True)


def eventually(read, predicate, timeout, what):
    end = time.monotonic() + timeout
    while True:
        value = read()
        if predicate(value):
            return value
        if time.monotonic() >= end:
            raise AssertionError(f'timed out after {timeout}s waiting for {what}: {value!r}')
        time.sleep(.1)


class Terminal:
    def __init__(self, port, token):
        assert 0 < int(port) <= 65535
        self.port, self.token = int(port), token

    def as_token(self, token):
        return Terminal(self.port, token)

    def raw(self, method, path, body=None):
        # No DNS, proxies, redirects or cookies; loopback literal only.
        conn = HTTPConnection('127.0.0.1', self.port, timeout=10)
        headers = {'Authorization': 'Bearer ' + self.token} if self.token else {}
        if body is not None:
            headers['Content-Type'] = 'application/json'
        try:
            conn.request(method, path, None if body is None else json.dumps(body), headers=headers)
            with conn.getresponse() as r:
                data = r.read()
                try:
                    parsed = json.loads(data) if data else None
                except json.JSONDecodeError:
                    parsed = data.decode(errors='replace')
                return r.status, parsed
        finally:
            conn.close()

    def call(self, method, path, body=None, status=200):
        got, parsed = self.raw(method, path, body)
        expected = status if isinstance(status, tuple) else (status,)
        assert got in expected, f'{method} {path}: expected {status}, got {got}: {parsed!r}'
        return parsed


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class Service:
    """One CueMesh child with its own home; restartable; never outlives the test."""

    def __init__(self, binary, root, name, mode, bind, token, extra_env):
        self.binary, self.root, self.name, self.mode = binary, root, name, mode
        self.home = root / name / 'home'
        self.bind, self.token, self.extra_env = bind, token, extra_env
        self.proc = None
        self.terminal = None

    def start(self, timeout=30):
        env = {**fixture_env(), 'CUEMESH_HOME': str(self.home), 'CUEMESH_TOKEN': self.token,
               **self.extra_env}
        deadline = time.monotonic() + timeout
        attempt = 0
        while True:
            attempt += 1
            log = (self.root / self.name / f'service-{int(time.time()*1000)}-{attempt}.log').open('wb')
            self.proc = subprocess.Popen(
                [self.binary, 'serve', '--mode', self.mode, '--bind', self.bind,
                 '--dir', self.root / 'manifests', '--owner-pid', str(os.getpid())],
                cwd=self.root, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
            log.close()
            record = self.home / 'run' / 'cuemesh.endpoint.json'
            while time.monotonic() < deadline:
                if self.proc.poll() is not None:
                    break
                try:
                    endpoint = json.loads(record.read_bytes())
                except (FileNotFoundError, json.JSONDecodeError):
                    endpoint = {}
                if endpoint.get('pid') == self.proc.pid:
                    assert endpoint['product'] == 'CueMesh' and endpoint['mode'] == self.mode
                    port = int(re.fullmatch(r'127\.0\.0\.1:(\d+)', endpoint['bind'])[1])
                    self.terminal = Terminal(port, self.token)
                    return self.terminal
                time.sleep(.05)
            if self.proc.poll() is None:
                self.kill()
                raise AssertionError(f'{self.name} did not publish its endpoint')
            # A fixed hub port can briefly stay busy after a hard kill; retry within the deadline.
            if time.monotonic() >= deadline or attempt >= 20:
                raise AssertionError(f'{self.name} exited during startup with {self.proc.returncode}; '
                                     f'logs in {self.root / self.name}: {self.logs()[-4000:]}')
            time.sleep(.5)

    def logs(self):
        return '\n'.join(p.read_text(encoding='utf-8', errors='replace')
                         for p in sorted((self.root / self.name).glob('service-*.log')))

    def kill(self):
        # Hard kill: no graceful shutdown; only our own child.
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
        if self.proc:
            self.proc.wait(timeout=15)
        self.terminal = None


@contextmanager
def supervised(*services):
    try:
        yield services
    finally:
        for service in services:
            try:
                service.kill()
            except Exception as exc:  # keep cleaning the others
                print(f'cleanup {service.name}: {exc}', file=sys.stderr)


def write_grants(path, rows):
    pending = path.with_suffix('.next')
    pending.write_text(json.dumps(rows), encoding='utf-8')
    pending.chmod(0o600)
    os.replace(pending, path)


def feed_entry(key, agent='lead', source='node', title=None, padding=0):
    body = 'body of ' + key
    if padding:
        body += ' ' + 'x' * padding
    return {'source': source, 'agent_id': agent, 'kind': 'note', 'style': 'brief',
            'event_key': key, 'title': title or key, 'body': body}


def all_feed(t):
    items, before = [], None
    for _ in range(200):
        path = API + '/feed?limit=100' + ('' if before is None else f'&before={before}')
        page = t.call('GET', path)
        items += page['items']
        before = page.get('next_before')
        if before is None:
            return items
    raise AssertionError('feed paging did not terminate')


def key_counts(items, source):
    counts = {}
    for row in items:
        if row['source'] == source:
            counts[row['event_key']] = counts.get(row['event_key'], 0) + 1
    return counts


def subscription(label, view='digest', sources=('node',)):
    return {'view': view, 'label': label, 'active': True,
            'filter': {'agent_id': 'lead', 'sources': list(sources), 'kinds': ['note'],
                       'styles': ['brief'], 'since': '2000-01-01T00:00:00.000Z',
                       'until': '2100-01-01T00:00:00.000Z'}}


def config_of(sub):
    return {k: sub.get(k) for k in ('view', 'label', 'active', 'filter')}


def status(node):
    return node.call('GET', STATUS)


def drained(node, timeout=45):
    return eventually(lambda: status(node),
                      lambda s: s['pending'] == 0 and s['last_error_code'] is None and s['last_success_at'],
                      timeout, 'node outbox to drain')


def hot_contents(t, agent='lead'):
    return [m['content'] for m in t.call('GET', API + f'/agents/{agent}/memory/hot')['items']]


def open_conflicts(node):
    body = node.call('GET', CONFLICTS + '?open=true')
    return body if isinstance(body, list) else body.get('items', [])


def sub_conflicts(node, sub_id):
    return [c for c in open_conflicts(node)
            if 'subscription' in str(c.get('kind')) and str(c.get('entity_key', '')).endswith(sub_id)]


def scenario(binary, root):
    manifests = root / 'manifests'
    manifests.mkdir()
    command = [sys.executable, '-B', str(Path(__file__).resolve()), '--worker']
    (manifests / 'cuemesh.json').write_text(json.dumps({
        'apiVersion': 'cuemesh.dev/v1', 'kind': 'Team', 'metadata': {'name': 'hybrid-sync'},
        'agents': [{'id': 'lead', 'type': 'generic',
                    'entrypoints': {'acp': {'command': command, 'cwd': str(root)}},
                    'capabilities': {'acp': 'supported', 'sessions': 'supported'}}]}), encoding='utf-8')
    nodes_file = root / 'hub-nodes.json'
    write_grants(nodes_file, [])
    hub_port = free_port()
    owner_hub, owner_node = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    node_token = 'cm_node_' + secrets.token_urlsafe(32)
    hub = Service(binary, root, 'hub', 'remote', f'127.0.0.1:{hub_port}', owner_hub,
                  {'CUEMESH_SYNC_NODES_FILE': str(nodes_file)})
    node = Service(binary, root, 'node', 'local', '127.0.0.1:0', owner_node,
                   {'CUEMESH_SYNC_HUB_URL': f'http://127.0.0.1:{hub_port}',
                    'CUEMESH_SYNC_NODE_TOKEN': node_token, **FAST})
    for s in (hub, node):
        (root / s.name).mkdir()
    with supervised(hub, node):
        try:
            run_phases(hub, node, nodes_file, node_token)
        except BaseException:
            for s in (hub, node):
                print(f'---- {s.name} log tail ----\n{s.logs()[-6000:]}', file=sys.stderr)
            raise


def run_phases(hub, node, nodes_file, node_token):
    # ---- 1. Hub down: local writes commit, queue and report an error code.
    n = node.start()
    st = status(n)
    assert st['role'] == 'node', st
    node_id = str(uuid.UUID(st['node_id']))
    grant = [{'node_id': node_id, 'token_sha256': hashlib.sha256(node_token.encode()).hexdigest()}]
    write_grants(nodes_file, grant)
    offline = n.call('POST', API + '/feed', feed_entry('offline-1'))
    n.call('POST', API + '/agents/lead/memory',
           {'source': 'node', 'event_key': 'offline-note', 'content': 'node offline memory', 'priority': 5})
    studio = n.call('PUT', API + '/subscriptions/studio', subscription('studio from node'))
    ops = n.call('PUT', API + '/subscriptions/ops', subscription('ops from node', view='timeline'))
    sid = n.call('POST', API + '/sessions', {'agent_id': 'lead'}, status=201)['id']
    n.call('POST', API + f'/sessions/{sid}/messages', {'role': 'user', 'content': 'offline note'}, status=201)
    run = n.call('POST', API + f'/sessions/{sid}/runs', {'content': 'hello from node'}, status=202)['id']
    finished = eventually(lambda: n.call('GET', API + f'/runs/{run}'),
                          lambda r: r['status'] in ('completed', 'failed', 'cancelled'), 30, 'node-local run')
    assert finished['status'] == 'completed', finished
    st = eventually(lambda: status(n), lambda s: s['pending'] > 0 and s['last_error_code'] == 'hub_unreachable',
                    20, 'offline status')
    assert st['last_success_at'] is None and st['hub_lineage'] is None, st
    assert key_counts(all_feed(n), 'node') == {'offline-1': 1}, all_feed(n)
    assert hot_contents(n) == ['node offline memory']
    assert config_of(n.call('GET', API + '/subscriptions/studio')) == config_of(studio)
    node_messages = n.call('GET', API + f'/sessions/{sid}/messages')['messages']
    assert len(node_messages) >= 2, node_messages
    print(f'PASS 1: hub down; local writes committed, pending={st["pending"]}, error=hub_unreachable.', flush=True)

    # ---- 2. Hub up: the node drains, the hub has every record, hub-native data is pulled.
    h = hub.start()
    assert h.call('GET', STATUS)['role'] == 'hub'
    st = drained(n)
    lineage = st['hub_lineage']
    assert lineage and st['backfill_done'], st
    hub_feed = all_feed(h)
    mirrored = next(r for r in hub_feed if r['event_key'] == 'offline-1')
    assert mirrored['observed_at_ms'] == offline['observed_at_ms'], (mirrored, offline)
    assert mirrored['title'] == offline['title'] and mirrored['agent_id'] == 'lead'
    assert 'node offline memory' in hot_contents(h)
    for local in (studio, ops):
        assert config_of(h.call('GET', API + f'/subscriptions/{local["id"]}')) == config_of(local)
    assert h.call('GET', API + f'/sessions/{sid}')['id'] == sid
    archived = eventually(lambda: h.call('GET', API + f'/sessions/{sid}/messages')['messages'],
                          lambda m: {x['id'] for x in m} >= {x['id'] for x in node_messages}, 20,
                          'archived node messages')
    by_id = {m['id']: m for m in archived}
    for m in node_messages:
        assert (by_id[m['id']]['role'], by_id[m['id']]['content']) == (m['role'], m['content']), m
    h.call('POST', API + '/feed', feed_entry('hub-native-1', source='hub'))
    h.call('POST', API + '/agents/lead/memory',
           {'source': 'hub', 'event_key': 'hub-note', 'content': 'hub native memory', 'priority': 1})
    eventually(lambda: key_counts(all_feed(n), 'hub'), lambda c: c == {'hub-native-1': 1}, 20, 'hub-native pull')
    eventually(lambda: hot_contents(n), lambda c: 'hub native memory' in c, 20, 'hub memory pull')
    print('PASS 2: node drained; hub archived feed/memory/subscriptions/session; hub-native feed+memory pulled.',
          flush=True)

    # ---- 3. Hard-kill hub and node mid-run, restart both: no duplicates, cursors resume.
    # Build a backlog (grant withheld) so the hub kill lands mid-upload, not after a drained queue.
    write_grants(nodes_file, [])
    eventually(lambda: status(n)['last_error_code'], lambda c: c == 'unauthorized', 20, 'paused upload')
    # 1 KiB bodies keep the backlog larger than one 1 MiB push batch, so a kill
    # below lands between batches even when the machine drains quickly.
    burst_a = [f'burst-a-{i:03}' for i in range(1200)]
    for key in burst_a:
        n.call('POST', API + '/feed', feed_entry(key, padding=1000))
    for i in range(5):
        h.call('POST', API + '/feed', feed_entry(f'hub-b1-{i}', source='hub'))
    backlog = status(n)
    assert backlog['pending'] >= 1200, backlog
    write_grants(nodes_file, grant)
    mid = eventually(lambda: status(n), lambda s: s['pushed_through'] > backlog['pushed_through'], 30,
                     'first acknowledged batch of the backlog')
    hub.kill()
    print(f'  hub killed with node pending={mid["pending"]} pushed_through={mid["pushed_through"]}', flush=True)
    assert mid['pending'] > 0, 'hub kill did not land mid-upload; enlarge the backlog'
    burst_c = [f'burst-c-{i:03}' for i in range(1200)]
    for key in burst_c:
        n.call('POST', API + '/feed', feed_entry(key, padding=1000))
    offline_mid = status(n)
    assert offline_mid['pending'] > 0, offline_mid
    h = hub.start()
    for i in range(5):
        h.call('POST', API + '/feed', feed_entry(f'hub-b2-{i}', source='hub'))
    # Hard-kill the node while it is uploading (best effort: as soon as one batch is acknowledged).
    before = eventually(lambda: status(n), lambda s: s['pushed_through'] > offline_mid['pushed_through'], 30,
                        'first acknowledged batch after hub restart')
    node.kill()
    print(f'  node killed with pending={before["pending"]} pushed_through={before["pushed_through"]}', flush=True)
    assert before['pending'] > 0, 'node kill did not land mid-upload; enlarge the backlog'
    n = node.start()
    resumed = status(n)
    assert resumed['node_id'] == node_id, (before, resumed)
    assert resumed['pushed_through'] >= before['pushed_through'], (before, resumed)
    assert resumed['pull_after'] >= before['pull_after'], (before, resumed)
    st = drained(n, timeout=60)
    assert st['hub_lineage'] == lineage, st
    assert st['pushed_through'] >= before['pushed_through'] and st['pull_after'] >= before['pull_after']
    expected_node_keys = {'offline-1', *burst_a, *burst_c}
    hub_counts = key_counts(all_feed(h), 'node')
    assert set(hub_counts) == expected_node_keys, sorted(set(hub_counts) ^ expected_node_keys)
    dups = {k: c for k, c in hub_counts.items() if c != 1}
    assert not dups, f'duplicates on hub: {dups}'
    expected_hub_keys = {'hub-native-1', *(f'hub-b1-{i}' for i in range(5)), *(f'hub-b2-{i}' for i in range(5))}
    node_hub = eventually(lambda: key_counts(all_feed(n), 'hub'), lambda c: set(c) == expected_hub_keys, 20,
                          'hub feed pulled after restart')
    assert all(c == 1 for c in node_hub.values()), node_hub
    node_own = key_counts(all_feed(n), 'node')
    assert set(node_own) == expected_node_keys and all(c == 1 for c in node_own.values()), node_own
    print(f'PASS 3: after hard kills, {len(hub_counts)} node keys once each on hub, '
          f'{len(node_hub)} hub keys once each on node; cursors resumed '
          f'(pushed_through {before["pushed_through"]}->{st["pushed_through"]}, '
          f'pull_after {before["pull_after"]}->{st["pull_after"]}).', flush=True)

    # ---- 4. Concurrent subscription edits while disconnected -> visible conflicts.
    assert open_conflicts(n) == [], open_conflicts(n)
    write_grants(nodes_file, [])  # disconnect the node from the hub without stopping either
    eventually(lambda: status(n)['last_error_code'], lambda c: c == 'unauthorized', 20, 'disconnect')
    hub_studio = h.call('GET', API + '/subscriptions/studio')
    hub_ops = h.call('GET', API + '/subscriptions/ops')
    hub_studio = h.call('PUT', API + '/subscriptions/studio',
                        {**subscription('studio edited on hub'), 'expected_revision': hub_studio['revision']})
    hub_ops = h.call('PUT', API + '/subscriptions/ops',
                     {**subscription('ops edited on hub', view='compact'), 'expected_revision': hub_ops['revision']})
    local_studio = n.call('GET', API + '/subscriptions/studio')
    local_studio = n.call('PUT', API + '/subscriptions/studio',
                          {**subscription('studio edited on node'), 'expected_revision': local_studio['revision']})
    local_ops = n.call('GET', API + '/subscriptions/ops')
    local_ops = n.call('PUT', API + '/subscriptions/ops',
                       {**subscription('ops edited on node', view='timeline'),
                        'expected_revision': local_ops['revision']})
    write_grants(nodes_file, grant)
    conflicts = eventually(lambda: (sub_conflicts(n, 'studio'), sub_conflicts(n, 'ops')),
                           lambda c: c[0] and c[1], 30, 'subscription conflicts')
    assert status(n)['open_conflicts'] >= 2
    # Neither side was silently overwritten.
    assert n.call('GET', API + '/subscriptions/studio')['label'] == 'studio edited on node'
    assert h.call('GET', API + '/subscriptions/studio')['label'] == 'studio edited on hub'
    assert h.call('GET', API + '/subscriptions/ops')['label'] == 'ops edited on hub'
    print(f'  conflicts: studio={len(conflicts[0])} ops={len(conflicts[1])} '
          f'kinds={sorted({c["kind"] for c in conflicts[0] + conflicts[1]})}', flush=True)
    first = conflicts[0][0]['id']
    resolved = n.call('POST', CONFLICTS + f'/{first}', {'resolution': 'keep_server'})
    assert resolved.get('resolution') == 'keep_server' and resolved.get('resolved_at'), resolved
    n.call('POST', CONFLICTS + f'/{first}', {'resolution': 'keep_server'}, status=409)
    for c in conflicts[0][1:]:  # a second record for the same entity (push + pull), if any
        n.call('POST', CONFLICTS + f'/{c["id"]}', {'resolution': 'keep_server'}, status=(200, 409))
    n.call('POST', CONFLICTS + f'/{conflicts[1][0]["id"]}', {'resolution': 'bogus'}, status=400)
    for c in conflicts[1]:
        n.call('POST', CONFLICTS + f'/{c["id"]}', {'resolution': 'keep_local'}, status=(200, 409))
    drained(n)
    eventually(lambda: config_of(n.call('GET', API + '/subscriptions/studio')),
               lambda c: c == config_of(hub_studio), 20, 'keep_server applied locally')
    eventually(lambda: config_of(h.call('GET', API + '/subscriptions/ops')),
               lambda c: c == config_of(local_ops), 20, 'keep_local pushed to hub')
    assert config_of(n.call('GET', API + '/subscriptions/ops')) == config_of(local_ops)
    assert config_of(h.call('GET', API + '/subscriptions/studio')) == config_of(hub_studio)
    time.sleep(1.5)  # several poll cycles: a resolved value must not bounce back as a new conflict
    assert open_conflicts(n) == [], open_conflicts(n)
    assert status(n)['open_conflicts'] == 0
    print('PASS 4: concurrent edits became conflicts; keep_server and keep_local converged both sides.', flush=True)

    # ---- 5. Node-homed session is archived on the hub; the hub refuses to run it.
    refused = h.call('POST', API + f'/sessions/{sid}/runs', {'content': 'run on hub'}, status=409)
    assert refused == {'error': 'session_homed_elsewhere'}, refused
    refused = h.call('POST', API + f'/sessions/{sid}/messages', {'content': 'hub message'}, status=409)
    assert refused == {'error': 'session_homed_elsewhere'}, refused
    refused = h.call('POST', API + '/tasks', {'agent_id': 'lead', 'session_id': sid, 'prompt': 'x'}, status=409)
    assert refused == {'error': 'session_homed_elsewhere'}, refused
    n.call('POST', API + f'/sessions/{sid}/messages', {'role': 'user', 'content': 'still local'}, status=201)
    node_messages = n.call('GET', API + f'/sessions/{sid}/messages')['messages']
    eventually(lambda: {m['id'] for m in h.call('GET', API + f'/sessions/{sid}/messages')['messages']},
               lambda ids: ids >= {m['id'] for m in node_messages}, 20, 'later node message archived')
    print('PASS 5: node session archived on hub; hub run/message/task refused with session_homed_elsewhere.',
          flush=True)

    # ---- 6. Revoke: sync stops with an auth error, local writes continue; node token is not an owner.
    hub_node = h.as_token(node_token)
    hello = hub_node.call('GET', API + '/sync/hub/hello')
    assert hello == {'node_id': node_id, 'hub_lineage': lineage}, hello
    h.call('GET', API + '/sync/hub/hello', status=(401, 403))  # owner token is not a node credential
    for path in (API + '/feed', STATUS, API + '/subscriptions', API + f'/sessions/{sid}', API + '/sessions'):
        hub_node.call('GET', path, status=(401, 403))
    hub_node.call('POST', API + '/feed', feed_entry('forged', source='hub'), status=(401, 403))
    write_grants(nodes_file, [])
    hub_node.call('GET', API + '/sync/hub/hello', status=(401, 403))
    n.call('POST', API + '/feed', feed_entry('after-revoke'))
    n.call('POST', API + '/agents/lead/memory',
           {'source': 'node', 'event_key': 'after-revoke', 'content': 'written after revoke'})
    st = eventually(lambda: status(n), lambda s: s['last_error_code'] == 'unauthorized' and s['pending'] > 0,
                    20, 'revoked status')
    assert 'after-revoke' in key_counts(all_feed(n), 'node')
    assert 'written after revoke' in hot_contents(n)
    time.sleep(1.5)
    assert 'after-revoke' not in key_counts(all_feed(h), 'node')
    assert status(n)['pending'] >= st['pending']
    for path in (API + '/feed', STATUS):
        hub_node.call('GET', path, status=(401, 403))
    print(f'PASS 6: revoked node stopped syncing (unauthorized, pending={st["pending"]}); local writes succeeded; '
          'cm_node_ token rejected on owner routes.', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--binary', type=Path)
    group.add_argument('--worker', action='store_true', help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        worker()
    else:
        with TemporaryDirectory(prefix='cuemesh-hybrid-sync-') as tmp:
            scenario(args.binary.resolve(strict=True), Path(tmp))
        print('PASS: hybrid sync end-to-end.', flush=True)
