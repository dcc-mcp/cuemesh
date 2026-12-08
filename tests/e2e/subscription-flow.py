"""Native cross-terminal subscription/restart test; no upstream accounts or test DSNs.

python tests/e2e/subscription-flow.py --binary /path/to/cuemesh
The service runs in remote mode on an ephemeral loopback port, with no agents.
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
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

ROOT = Path(__file__).resolve().parents[2]
API = '/api/v1'
SUBS = API + '/subscriptions'
SUB = SUBS + '/studio'
RELAY = SUB + '/consumers/relay'
HOT = API + '/agents/lead/memory/hot'


def fixture_env():
    # Do not inherit a configured home, DSN, connector, proxy, or runtime credentials.
    keep = {'SYSTEMROOT', 'WINDIR', 'PATH', 'TEMP', 'TMP', 'TMPDIR', 'LANG', 'LC_ALL'}
    return {**{k: v for k, v in os.environ.items() if k.upper() in keep},
            'NO_PROXY': '127.0.0.1', 'PYTHONDONTWRITEBYTECODE': '1'}


class Terminal:
    def __init__(self, address, token):
        match = re.fullmatch(r'127\.0\.0\.1:([1-9][0-9]*)', address)
        assert match and 0 < int(match[1]) <= 65535, 'invalid fixture endpoint'
        self.address, self.port, self.token = address, int(match[1]), token

    @contextmanager
    def response(self, method, path, body=None, headers=None):
        # No DNS, proxies, redirects, discovery fallback or shared cookie jar.
        conn = HTTPConnection('127.0.0.1', self.port, timeout=10)
        h = {'Authorization': 'Bearer ' + self.token} if self.token else {}
        if body is not None:
            h['Content-Type'] = 'application/json'
        try:
            conn.request(method, path, None if body is None else json.dumps(body),
                         headers={**h, **(headers or {})})
            with conn.getresponse() as response:
                yield response
        finally:
            conn.close()

    def call(self, method, path, body=None, status=200, headers=None):
        with self.response(method, path, body, headers) as r:
            assert r.status == status, f'{method} {path}: expected {status}, got {r.status}'
            raw = r.read()
            return json.loads(raw) if raw and 200 <= status < 300 else None


@contextmanager
def service(binary, root, token):
    home = root / 'home'
    env = {**fixture_env(), 'CUEMESH_HOME': str(home), 'CUEMESH_TOKEN': token,
           'CUEMESH_SUBSCRIPTION_GRANTS_FILE': str(root / 'grants.json')}
    proc = subprocess.Popen([binary, 'serve', '--mode', 'remote', '--bind', '127.0.0.1:0',
                             '--dir', root / 'manifests', '--owner-pid', str(os.getpid())],
                            cwd=root, env=env, stdin=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            assert proc.poll() is None, 'fixture service exited during startup'
            try:
                record = json.loads((home / 'run' / 'cuemesh.endpoint.json').read_bytes())
            except (FileNotFoundError, json.JSONDecodeError):
                record = {}
            if record.get('pid') == proc.pid:
                assert record['product'] == 'CueMesh' and record['token_required'] and record['mode'] == 'remote'
                yield Terminal(record['bind'], token)
                return
            time.sleep(.05)
        raise AssertionError('fixture service did not publish its private endpoint')
    finally:
        if proc.poll() is None:
            proc.kill()  # intentional ungraceful restart; only our own child
        proc.wait(timeout=15)


def grants(root, rows):
    path = root / 'grants.json'
    pending = path.with_suffix('.next')
    pending.write_text(json.dumps(rows), encoding='utf-8')
    pending.chmod(0o600)
    pending.replace(path)


def append(owner, key, **changes):
    return owner.call('POST', API + '/feed', {
        'source': 'studio', 'agent_id': 'lead', 'kind': 'decision', 'style': 'brief',
        'event_key': key, 'title': key, **changes})


def keys(page):
    return [row['event_key'] for row in page['items']]


def next_feed(response):
    assert response.status == 200 and response.getheader('Content-Type').startswith('text/event-stream')
    until = time.monotonic() + 10
    frame = {}
    while time.monotonic() < until:
        raw = response.readline(64 * 1024)
        if not raw:
            raise AssertionError('SSE closed before delivery')
        line = raw.decode().rstrip('\r\n')
        if line == '':
            if frame.get('event') == 'feed':
                return frame['id'], json.loads(frame['data'])
            frame = {}
        elif not line.startswith(':'):
            name, _, value = line.partition(':')
            frame[name] = value.lstrip(' ')
    raise AssertionError('timed out waiting for feed event')


def expect_stream_closed(response):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        raw = response.readline(64 * 1024)
        if not raw:
            return
        assert not raw.startswith(b'data:'), 'revoked stream delivered private data'
    raise AssertionError('revoked stream was not closed')


def cache_worker(mode, address, path):
    # Run in a separate interpreter from the owner editor/relay, close and reopen
    # SQLite in another process while the service is stopped. No implicit fallback.
    sys.path.insert(0, str(ROOT / 'python'))
    from cuemesh import CueMeshClient, TerminalCache
    check = Terminal(address, None)
    client = CueMeshClient('http://' + check.address, token=os.environ['CUEMESH_TOKEN'], timeout=2)
    with TerminalCache(client, path, owner='fixture-owner') as cache:
        if mode == 'online':
            view = cache.sync_subscription('studio', consumer='terminal-two', page_size=2)
            hot = cache.refresh_hot_memories('lead')
        else:
            view = cache.offline_subscription('studio', consumer='terminal-two')
            hot = cache.offline_hot_memories('lead')
        assert view['stale'] is (mode == 'offline') and hot['stale'] is (mode == 'offline')
        assert view['last_sync'] and hot['last_sync']
        assert view['definition']['view'] == 'digest'
        assert keys(view) == ['third', 'second', 'first']
        assert [item['content'] for item in hot['items']] == ['approve version two']
    if mode == 'offline':
        with TerminalCache(client, path, owner='separate-account') as isolated:
            assert isolated.offline_subscription('studio', consumer='terminal-two') is None
            assert isolated.offline_hot_memories('lead') is None


def run_cache(mode, root, owner):
    subprocess.run([sys.executable, '-B', __file__, '--cache-worker', mode,
                    '--address', owner.address, '--cache-path', root / 'terminal-two.sqlite'],
                   cwd=root, env={**fixture_env(), 'CUEMESH_TOKEN': owner.token}, check=True, timeout=30)


def settings(view='digest', **extras):
    return {'view': view, 'label': 'Studio decisions', 'active': True,
            'filter': {'agent_id': 'lead', 'sources': ['studio'], 'kinds': ['decision'],
                       'styles': ['brief'], 'since': '2000-01-01T00:00:00.000Z',
                       'until': '2100-01-01T00:00:00.000Z'}, **extras}


def hot_conditional(owner):
    memory = API + '/agents/lead/memory'
    write = {'source': 'fixture', 'event_key': 'approval', 'content': 'approve version two'}
    with owner.response('GET', HOT) as empty:
        assert empty.status == 200 and json.load(empty)['items'] == []
        old_tag = empty.getheader('ETag')
    owner.call('POST', memory, write)
    with owner.response('GET', HOT, headers={'If-None-Match': old_tag}) as fresh:
        assert fresh.status == 200 and json.load(fresh)['items'][0]['content'] == write['content']
        tag = fresh.getheader('ETag')
        assert tag and tag != old_tag
    with owner.response('GET', HOT, headers={'If-None-Match': tag}) as same:
        assert same.status == 304 and same.getheader('ETag') == tag and not same.read()


def scenario(binary, root):
    manifests = root / 'manifests'
    manifests.mkdir()
    (manifests / 'cuemesh.json').write_text(json.dumps({
        'apiVersion': 'cuemesh.dev/v1', 'kind': 'Team', 'metadata': {'name': 'subs-fixture'},
        'agents': []}), encoding='utf-8')
    grants(root, [])
    token, relay_token = secrets.token_urlsafe(32), 'cm_sub_' + secrets.token_urlsafe(32)
    with service(binary, root, token) as owner:
        other, relay = Terminal(owner.address, token), Terminal(owner.address, relay_token)
        definition = owner.call('PUT', SUB, settings())
        rev = definition['revision']
        assert definition['filter']['styles'] == ['brief'] and definition['view'] == 'digest'
        assert other.call('GET', SUB) == definition
        assert other.call('GET', SUBS)['items'] == [definition]
        Terminal(owner.address, None).call('GET', SUBS, status=401)
        owner.call('PUT', SUBS + '/foreign', settings('timeline'))
        grant = {'subscription_id': 'studio', 'consumer': 'relay', 'revision': rev,
                 'token_sha256': hashlib.sha256(relay_token.encode()).hexdigest()}
        grants(root, [grant])
        relay.call('GET', SUB, status=401)
        relay.call('GET', API + '/feed', status=401)
        relay.call('GET', SUBS + '/foreign/consumers/relay/events', status=403)
        relay.call('GET', SUB + '/consumers/other/events', status=403)
        a = append(owner, 'first')['seq']
        append(owner, 'other-style', style='longform')
        append(owner, 'no-style', style=None)
        b = append(owner, 'second')['seq']
        append(owner, 'other-agent', agent_id='other')
        append(owner, 'other-source', source='news')
        append(owner, 'other-kind', kind='status')
        third = append(owner, 'third')
        c = third['seq']
        assert third['style'] == 'brief' and third['observed_at_ms'] > 0
        page = other.call('GET', SUB + '/history?limit=2')
        assert keys(page) == ['third', 'second'] and page['has_more']
        cursor = page['cursor']
        assert cursor == f'{rev}:{b}'
        # A recent first screen and its explicit from-now checkpoint are atomic;
        # ordinary history on another terminal must not change the bot checkpoint.
        preview = SUB + '/consumers/first-screen'
        boot = owner.call('POST', preview + '/bootstrap', {'revision': rev, 'limit': 2})
        assert keys(boot) == ['third', 'second'] and boot['high_water'] == c
        assert owner.call('GET', preview + '/checkpoint')['seq'] == c
        assert keys(owner.call('GET', preview + '/events')) == []
        owner.call('POST', preview + '/bootstrap', {'revision': rev}, status=409)
        relay.call('POST', RELAY + '/bootstrap', {'revision': rev}, status=401)
        relay.call('PUT', RELAY + '/checkpoint', {'revision': rev, 'seq': c}, status=409)
        catchup = relay.call('GET', RELAY + '/events?limit=2')
        assert keys(catchup) == ['first', 'second'] and catchup['has_more']
        relay.call('PUT', RELAY + '/checkpoint', {'revision': rev, 'seq': a})
        # Use a delivery cursor actually offered to this consumer, not the owner's history cursor.
        with relay.response('GET', RELAY + '/stream', headers={'Last-Event-ID': catchup['cursor']}) as stream:
            event_id, entry = next_feed(stream)
            assert event_id == f'{rev}:{c}' and entry == third
        # Display/reconnect and delivery attempts must never be treated as a durable ACK.
        assert other.call('GET', RELAY + '/checkpoint')['seq'] == a
        hot_conditional(owner)
        run_cache('online', root, other)
        assert other.call('GET', SUB + '/consumers/terminal-two/checkpoint')['seq'] == 0
    run_cache('offline', root, other)
    print('PASS: scoped stream, explicit ACK, conditional hot read and offline terminal cache.', flush=True)

    with service(binary, root, token) as owner:
        relay = Terminal(owner.address, relay_token)
        assert owner.call('GET', SUB) == definition
        assert keys(owner.call('GET', SUB + '/history?before=' + cursor)) == ['first']
        assert relay.call('GET', RELAY + '/checkpoint') == {'revision': rev, 'seq': a}
        assert keys(relay.call('GET', RELAY + '/events')) == ['second', 'third']
        with relay.response('GET', RELAY + '/stream', headers={'Last-Event-ID': f'{rev}:{c}'}) as stream:
            fourth = append(owner, 'live')
            event_id, entry = next_feed(stream)
            assert entry == fourth and event_id == f"{rev}:{fourth['seq']}"
            relay.call('PUT', RELAY + '/checkpoint', {'revision': rev, 'seq': fourth['seq']})
            grants(root, [])
            expect_stream_closed(stream)
        relay.call('GET', RELAY + '/events', status=401)
        grants(root, [grant])
        assert keys(relay.call('GET', RELAY + '/events')) == []
        changed = owner.call('PUT', SUB, settings('compact', expected_revision=rev))
        assert changed['revision'] != rev
        owner.call('GET', SUB + '/history?before=' + cursor, status=409)
        relay.call('GET', RELAY + '/events', status=409)
        # Exclusive time boundary: a range ending in the past excludes all seeded rows.
        old = settings(expected_revision=changed['revision'])
        old['filter']['until'] = '2001-01-01T00:00:00.000Z'
        owner.call('PUT', SUB, old)
        assert keys(owner.call('GET', SUB + '/history')) == []
    print('PASS: crash/restart preserved history and ACK; live relay delivery, revocation, '
          'revision invalidation and time/style filtering.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--binary', type=Path)
    group.add_argument('--cache-worker', choices=('online', 'offline'), help=argparse.SUPPRESS)
    parser.add_argument('--address', help=argparse.SUPPRESS)
    parser.add_argument('--cache-path', type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.cache_worker:
        cache_worker(args.cache_worker, args.address, args.cache_path)
    else:
        with TemporaryDirectory(prefix='cuemesh-subscriptions-') as tmp:
            scenario(args.binary.resolve(strict=True), Path(tmp))
