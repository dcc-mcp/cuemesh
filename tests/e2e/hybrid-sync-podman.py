"""Hybrid sync between a native node and a Podman hub on PostgreSQL (ADR 0005).

    python tests/e2e/hybrid-sync-podman.py --binary <cuemesh> --image <hub image>
        [--old-image <older hub image>] [--old-binary <older cuemesh>] [--workdir <dir>] [--keep]

A node (local mode, temporary SQLite home on this machine) syncs over loopback HTTP with
a hub container (remote mode, owner token) whose PostgreSQL runs in a second container on
a private Podman network. A loopback TCP switch between them stands in for the network:
switching it off partitions node and hub while both keep accepting writes. With
--old-image the hub starts on that image and is upgraded on the same PostgreSQL volume;
with --old-binary a second node starts on that build and is upgraded on the same home.

Only synthetic records and generated test credentials are used. Every container, network
and volume carries a unique run prefix and is removed at the end unless --keep is given;
nothing else is touched. The test database runs without TLS, on its private Podman
network only. Evidence is written to <workdir>/evidence.json.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

HERE = Path(__file__).resolve().parent
_SPEC = importlib.util.spec_from_file_location('hybrid_sync', HERE / 'hybrid-sync.py')
hs = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(hs)

API, STATUS, CONFLICTS = hs.API, hs.STATUS, hs.CONFLICTS
PG_IMAGE = 'docker.io/library/postgres:16'
NODES_FILE = '/var/lib/cuemesh/hub-nodes.json'
OFFLINE = ('hub_unreachable', 'hub_error')
SUBS = ('same', 'differ', 'gone', 'mixed', 'nodeonly', 'hubonly')
EVIDENCE = {}


def note(phase, **facts):
    EVIDENCE.setdefault(phase, {}).update(facts)
    print(f'{phase}: {json.dumps(facts, sort_keys=True, default=str)}', flush=True)


def podman(*args, env=None, stdin=None, check=True, timeout=300):
    done = subprocess.run(['podman', *map(str, args)], input=stdin, capture_output=True, text=True,
                          encoding='utf-8', errors='replace', timeout=timeout,
                          env=None if env is None else {**os.environ, **env})
    if check and done.returncode:
        raise AssertionError(f'podman {" ".join(map(str, args[:2]))} exited {done.returncode}: '
                             f'{done.stderr.strip()[-2000:]}')
    return done.stdout.strip()


def reachable(terminal):
    try:
        code, body = terminal.raw('GET', API + '/runtime')
    except OSError:
        return None
    return body if code == 200 else None


def binary_version(path):
    return subprocess.run([str(path), '--version'], capture_output=True, text=True, timeout=30).stdout.strip()


class Lab:
    """The Podman resources of one run; removes only what it created."""

    def __init__(self, run_id):
        self.prefix = f'cmsync-{run_id}'
        self.network = f'{self.prefix}-net'
        self.pg = f'{self.prefix}-pg'
        password = secrets.token_urlsafe(24)
        # Secrets reach Podman through its environment, never its arguments.
        self.env = {
            'POSTGRES_PASSWORD': password,
            'CUEMESH_TOKEN': secrets.token_urlsafe(32),
            'CUEMESH_DATABASE_URL': f'postgresql://cuemesh:{password}@{self.pg}:5432/cuemesh?sslmode=disable',
        }
        self.owner = self.env['CUEMESH_TOKEN']
        self.created = []
        self.hub = None
        self.generation = 0

    def track(self, kind, name):
        self.created.append((kind, name))
        return name

    def start_postgres(self):
        podman('network', 'create', self.track('network', self.network))
        volume = self.track('volume', f'{self.prefix}-pgdata')
        podman('volume', 'create', volume)
        podman('run', '-d', '--name', self.track('container', self.pg), '--network', self.network,
               '-e', 'POSTGRES_USER=cuemesh', '-e', 'POSTGRES_DB=cuemesh', '-e', 'POSTGRES_PASSWORD',
               '-v', f'{volume}:/var/lib/postgresql/data', PG_IMAGE, env=self.env)
        self.wait_postgres()

    def wait_postgres(self):
        # TCP readiness: the image's first-boot server listens on its socket only.
        hs.eventually(lambda: podman('exec', self.pg, 'pg_isready', '-h', '127.0.0.1', '-U', 'cuemesh',
                                     check=False),
                      lambda out: 'accepting connections' in out, 120, 'PostgreSQL on TCP')

    def psql(self, sql):
        return podman('exec', self.pg, 'psql', '-U', 'cuemesh', '-d', 'cuemesh', '-tAc', sql)

    def start_hub(self, image):
        self.generation += 1
        name = self.track('container', f'{self.prefix}-hub{self.generation}')
        home = self.track('volume', f'{self.prefix}-hubhome{self.generation}')
        podman('volume', 'create', home)
        podman('run', '--rm', '-v', f'{home}:/var/lib/cuemesh', '--entrypoint', 'sh', image, '-c',
               f"umask 077 && printf '[]' > {NODES_FILE}")
        port = hs.free_port()
        podman('run', '-d', '--name', name, '--network', self.network, '-p', f'127.0.0.1:{port}:7474',
               '-e', 'CUEMESH_TOKEN', '-e', 'CUEMESH_DATABASE_URL',
               '-e', f'CUEMESH_SYNC_NODES_FILE={NODES_FILE}', '-v', f'{home}:/var/lib/cuemesh',
               image, 'serve', '--mode', 'remote', '--bind', '0.0.0.0:7474', env=self.env)
        self.hub = name
        terminal = hs.Terminal(port, self.owner)
        try:
            hs.eventually(lambda: reachable(terminal), bool, 120, f'hub {name}')
        except AssertionError:
            print(podman('logs', '--tail', '80', name, check=False), file=sys.stderr)
            raise
        return terminal, port

    def grant(self, rows):
        podman('exec', '-i', self.hub, 'sh', '-c',
               f'umask 077 && cat > {NODES_FILE}.next && mv {NODES_FILE}.next {NODES_FILE}',
               stdin=json.dumps(rows))

    def remove_hub(self):
        removed, self.hub = self.hub, None
        podman('rm', '-f', removed)
        return removed

    def image_identity(self, image):
        return podman('image', 'inspect', image, '--format',
                      '{{.Id}} {{index .Labels "org.opencontainers.image.revision"}}')

    def cleanup(self):
        rank = {'container': 0, 'volume': 1, 'network': 2}
        for kind, name in sorted(reversed(self.created), key=lambda item: rank[item[0]]):
            if kind == 'container':
                podman('rm', '-f', '-v', name, check=False)
            elif kind == 'volume':
                podman('volume', 'rm', '-f', name, check=False)
            else:
                podman('network', 'rm', '-f', name, check=False)
        left = [podman(*what, '--filter', f'name={self.prefix}', '--format', '{{.Name}}', check=False)
                for what in (('volume', 'ls'), ('network', 'ls'))]
        left.append(podman('ps', '-a', '--filter', f'name={self.prefix}', '--format', '{{.Names}}',
                           check=False))
        note('cleanup', removed=[name for _, name in self.created], remaining=' '.join(left).split())


class Switch:
    """Loopback TCP forwarder standing in for one node's network path to the hub."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.online = True
        self.closed = False
        self.lock = threading.Lock()
        self.sockets = set()
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.bind(('127.0.0.1', 0))
        self.server.listen(64)
        self.port = self.server.getsockname()[1]
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while not self.closed:
            try:
                client, _ = self.server.accept()
            except OSError:
                return
            if not self.online:
                client.close()
                continue
            try:
                upstream = socket.create_connection(('127.0.0.1', self.target_port), timeout=5)
                upstream.settimeout(None)
            except OSError:
                client.close()
                continue
            with self.lock:
                admitted = self.online
                if admitted:
                    self.sockets.update((client, upstream))
            if not admitted:
                client.close()
                upstream.close()
                continue
            for source, sink in ((client, upstream), (upstream, client)):
                threading.Thread(target=self._pump, args=(source, sink), daemon=True).start()

    def _pump(self, source, sink):
        try:
            while data := source.recv(65536):
                sink.sendall(data)
        except OSError:
            pass
        finally:
            self._drop(source)
            self._drop(sink)

    def _drop(self, sock):
        with self.lock:
            self.sockets.discard(sock)
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()

    def set_online(self, online):
        with self.lock:
            self.online = online
            live = [] if online else list(self.sockets)
        for sock in live:
            self._drop(sock)

    def retarget(self, port):
        self.target_port = port

    def close(self):
        self.closed = True
        self.set_online(False)
        self.server.close()


def write_manifests(root):
    manifests = root / 'manifests'
    manifests.mkdir()
    command = [sys.executable, '-B', str(HERE / 'hybrid-sync.py'), '--worker']
    (manifests / 'cuemesh.json').write_text(json.dumps({
        'apiVersion': 'cuemesh.dev/v1', 'kind': 'Team', 'metadata': {'name': 'hybrid-sync-podman'},
        'agents': [{'id': 'lead', 'type': 'generic',
                    'entrypoints': {'acp': {'command': command, 'cwd': str(root)}},
                    'capabilities': {'acp': 'supported', 'sessions': 'supported'}}]}), encoding='utf-8')


def sub_or_none(t, sid):
    code, body = t.raw('GET', API + f'/subscriptions/{sid}')
    if code == 404:
        return None
    assert code == 200, (sid, code, body)
    return body


def label_of(t, sid):
    sub = sub_or_none(t, sid)
    return None if sub is None else sub['label']


def revision_of(t, sid):
    sub = sub_or_none(t, sid)
    return None if sub is None else sub['revision']


def create_sub(t, sid, label):
    return t.call('PUT', API + f'/subscriptions/{sid}', hs.subscription(label))


def edit_sub(t, sid, label):
    revision = t.call('GET', API + f'/subscriptions/{sid}')['revision']
    return t.call('PUT', API + f'/subscriptions/{sid}',
                  {**hs.subscription(label), 'expected_revision': revision})


def delete_sub(t, sid):
    revision = t.call('GET', API + f'/subscriptions/{sid}')['revision']
    t.call('DELETE', API + f'/subscriptions/{sid}?revision={revision}', status=204)


def counts(t, source, prefix):
    return {k: v for k, v in hs.key_counts(hs.all_feed(t), source).items() if k.startswith(prefix)}


def messages(t, sid):
    return {m['id']: (m['role'], m['content'])
            for m in t.call('GET', API + f'/sessions/{sid}/messages')['messages']}


def conflicts_by_key(t):
    grouped = {}
    for conflict in hs.open_conflicts(t):
        grouped.setdefault(conflict['entity_key'], []).append(conflict)
    return grouped


def resolve(t, conflicts, resolution):
    first, *rest = conflicts
    t.call('POST', CONFLICTS + f'/{first["id"]}', {'resolution': resolution})
    for extra in rest:  # a second record for the same entity is closed by the first
        t.call('POST', CONFLICTS + f'/{extra["id"]}', {'resolution': resolution}, status=(200, 409))


class Run:
    def __init__(self, args, root, lab):
        self.args, self.root, self.lab = args, root, lab
        self.binary = args.binary.resolve(strict=True)
        self.switches, self.services, self.grants = [], [], []
        self.h = self.hub_port = self.n = self.node = self.node_token = None
        self.node_id = self.lineage = self.first_image = self.p1_session = None

    def switch(self):
        switch = Switch(self.hub_port)
        self.switches.append(switch)
        return switch

    def make_node(self, binary, name, switch):
        token = 'cm_node_' + secrets.token_urlsafe(32)
        (self.root / name).mkdir()
        service = hs.Service(binary, self.root, name, 'local', '127.0.0.1:0', secrets.token_urlsafe(32),
                             {'CUEMESH_SYNC_HUB_URL': f'http://127.0.0.1:{switch.port}',
                              'CUEMESH_SYNC_NODE_TOKEN': token, **hs.FAST})
        self.services.append(service)
        return service, token

    def add_grant(self, terminal, token):
        node_id = str(uuid.UUID(hs.status(terminal)['node_id']))
        self.grants.append({'node_id': node_id, 'token_sha256': hashlib.sha256(token.encode()).hexdigest()})
        self.lab.grant(self.grants)
        return node_id


def runtime(t):
    body = t.call('GET', API + '/runtime')
    return {k: body.get(k) for k in ('version', 'database', 'mode')}


def phase_pairing(run, image):
    lab = run.lab
    lab.start_postgres()
    run.first_image = image
    run.h, run.hub_port = lab.start_hub(image)
    run.node, run.node_token = run.make_node(run.binary, 'node', run.switch())
    run.n = n = run.node.start()
    assert hs.status(n)['role'] == 'node'
    run.node_id = run.add_grant(n, run.node_token)
    st = hs.drained(n, 90)
    assert st['hub_lineage'] and st['backfill_done'], st
    run.lineage = st['hub_lineage']
    h = run.h
    assert h.call('GET', STATUS)['role'] == 'hub'
    versions = json.loads(podman('version', '--format', 'json'))
    note('P0 environment', podman_client=versions['Client']['Version'],
         podman_server=(versions.get('Server') or {}).get('Version'), postgres=lab.psql('show server_version'),
         hub_image=lab.image_identity(image), hub_runtime=runtime(h), node_binary=binary_version(run.binary),
         node_runtime=runtime(n), node_id=run.node_id, hub_lineage=run.lineage,
         topology=f'native node 127.0.0.1 -> switch :{run.switches[0].port} -> hub container {lab.hub} '
                  f'(127.0.0.1:{run.hub_port}->7474) -> {lab.pg} on {lab.network}')

    entry = hs.feed_entry('p1-basic-1')
    first = n.call('POST', API + '/feed', entry)
    retry_code, _ = n.raw('POST', API + '/feed', entry)
    sid = n.call('POST', API + '/sessions', {'agent_id': 'lead'}, status=201)['id']
    for content in ('p1 first note', 'p1 second note'):
        n.call('POST', API + f'/sessions/{sid}/messages', {'role': 'user', 'content': content}, status=201)
    for name in SUBS:
        create_sub(n, f'p3-{name}', f'{name} base')
    hs.drained(n, 60)
    hs.eventually(lambda: counts(h, 'node', 'p1-'), lambda c: c == {'p1-basic-1': 1}, 30, 'feed on hub')
    mirrored = next(r for r in hs.all_feed(h) if r['event_key'] == 'p1-basic-1')
    assert (mirrored['observed_at_ms'], mirrored['title']) == (first['observed_at_ms'], first['title'])
    local = messages(n, sid)
    hs.eventually(lambda: messages(h, sid), lambda m: m == local, 30, 'archived session on hub')
    for name in SUBS:
        assert hs.config_of(h.call('GET', API + f'/subscriptions/p3-{name}')) == \
            hs.config_of(n.call('GET', API + f'/subscriptions/p3-{name}'))
    assert counts(n, 'node', 'p1-') == {'p1-basic-1': 1}
    note('P1 pairing and node-to-hub', feed_retry_status=retry_code, hub_feed=counts(h, 'node', 'p1-'),
         session=sid, session_messages_equal=True, message_count=len(local),
         subscriptions_equal=len(SUBS), node_status=hs.status(n))
    run.p1_session = sid


def phase_hub_upgrade(run, image):
    n = run.n
    before = {'feed': counts(run.h, 'node', 'p1-'), 'messages': messages(run.h, run.p1_session),
              'subscriptions': {s: hs.config_of(run.h.call('GET', API + f'/subscriptions/p3-{s}')) for s in SUBS}}
    removed = run.lab.remove_hub()
    for i in range(5):
        n.call('POST', API + '/feed', hs.feed_entry(f'p2-during-{i}'))
    st = hs.eventually(lambda: hs.status(n), lambda s: s['pending'] >= 5 and s['last_error_code'] in OFFLINE,
                       30, 'hub gone')
    run.h, run.hub_port = run.lab.start_hub(image)
    for switch in run.switches:
        switch.retarget(run.hub_port)
    run.lab.grant(run.grants)
    drained = hs.drained(n, 90)
    assert drained['hub_lineage'] == run.lineage, (drained, run.lineage)
    after = {'feed': counts(run.h, 'node', 'p1-'), 'messages': messages(run.h, run.p1_session),
             'subscriptions': {s: hs.config_of(run.h.call('GET', API + f'/subscriptions/p3-{s}')) for s in SUBS}}
    assert after == before, (before, after)
    during = hs.eventually(lambda: counts(run.h, 'node', 'p2-'), lambda c: c == {f'p2-during-{i}': 1 for i in range(5)},
                           30, 'writes made while the hub was down')
    note('P2 hub replaced on the same PostgreSQL volume', removed_container=removed,
         from_image=run.lab.image_identity(run.first_image), to_image=run.lab.image_identity(image),
         pending_while_down=st['pending'],
         error_while_down=st['last_error_code'], lineage_kept=drained['hub_lineage'] == run.lineage,
         records_kept=after == before, written_while_down=during, postgres=run.lab.psql('show server_version'))


def phase_partition(run):
    n, h, path = run.n, run.h, run.switches[0]
    assert hs.open_conflicts(n) == [], hs.open_conflicts(n)
    path.set_online(False)
    hs.eventually(lambda: hs.status(n)['last_error_code'], lambda c: c in OFFLINE, 30, 'partition seen by node')
    sid = n.call('POST', API + '/sessions', {'agent_id': 'lead'}, status=201)['id']
    node_keys = {f'p3-node-{i:02}': 1 for i in range(20)}
    hub_keys = {f'p3-hub-{i:02}': 1 for i in range(20)}

    def node_side():
        for key in node_keys:
            n.call('POST', API + '/feed', hs.feed_entry(key))
        n.call('POST', API + '/agents/lead/memory',
               {'source': 'node', 'event_key': 'p3-node-mem', 'content': 'p3 node memory', 'priority': 3})
        for i in range(3):
            n.call('POST', API + f'/sessions/{sid}/messages', {'role': 'user', 'content': f'p3 offline {i}'},
                   status=201)
        edit_sub(n, 'p3-same', 'same final')
        edit_sub(n, 'p3-differ', 'node value')
        delete_sub(n, 'p3-gone')
        edit_sub(n, 'p3-mixed', 'node edit')
        edit_sub(n, 'p3-nodeonly', 'node only edit')

    def hub_side():
        for key in hub_keys:
            h.call('POST', API + '/feed', hs.feed_entry(key, source='hub'))
        h.call('POST', API + '/agents/lead/memory',
               {'source': 'hub', 'event_key': 'p3-hub-mem', 'content': 'p3 hub memory', 'priority': 3})
        edit_sub(h, 'p3-same', 'same final')
        edit_sub(h, 'p3-differ', 'hub value')
        delete_sub(h, 'p3-gone')
        delete_sub(h, 'p3-mixed')
        edit_sub(h, 'p3-hubonly', 'hub only edit')

    with ThreadPoolExecutor(2) as pool:
        for future in [pool.submit(node_side), pool.submit(hub_side)]:
            future.result()
    offline = hs.status(n)
    assert offline['pending'] > 0 and offline['last_error_code'] in OFFLINE, offline
    assert counts(n, 'node', 'p3-node-') == node_keys
    assert counts(h, 'node', 'p3-node-') == {} and counts(n, 'hub', 'p3-hub-') == {}
    local_messages = messages(n, sid)
    assert len(local_messages) == 3, local_messages
    note('P3a partition with writes on both sides', node_pending=offline['pending'],
         node_error=offline['last_error_code'], node_local_feed=len(counts(n, 'node', 'p3-node-')),
         hub_local_feed=len(counts(h, 'hub', 'p3-hub-')), node_session_messages=len(local_messages))

    path.set_online(True)
    hs.drained(n, 90)
    exchanged = hs.eventually(lambda: (counts(n, 'hub', 'p3-hub-'), counts(h, 'node', 'p3-node-')),
                              lambda c: c == (hub_keys, node_keys), 60, 'both sides exchanged')
    hs.eventually(lambda: ('p3 hub memory' in hs.hot_contents(n), 'p3 node memory' in hs.hot_contents(h)),
                  lambda c: all(c), 30, 'memories exchanged')
    hs.eventually(lambda: messages(h, sid), lambda m: m == local_messages, 30, 'partition session archived')
    hs.eventually(lambda: conflicts_by_key(n), lambda c: {'p3-differ', 'p3-mixed'} <= set(c), 30,
                  'explicit conflicts')
    time.sleep(1.5)  # several poll cycles: identical outcomes must not surface as conflicts later
    conflicts = conflicts_by_key(n)
    outcome = {s: (label_of(n, f'p3-{s}'), label_of(h, f'p3-{s}')) for s in SUBS}
    expected = {'same': ('same final', 'same final'), 'gone': (None, None),
                'nodeonly': ('node only edit', 'node only edit'), 'hubonly': ('hub only edit', 'hub only edit'),
                'differ': ('node value', 'hub value'), 'mixed': ('node edit', None)}
    assert outcome == expected, outcome
    assert set(conflicts) == {'p3-differ', 'p3-mixed'}, conflicts
    note('P3b reconnect', node_pending=hs.status(n)['pending'],
         feed_counts={'hub_on_node': len(exchanged[0]), 'node_on_hub': len(exchanged[1]),
                      'max_copies': max([*exchanged[0].values(), *exchanged[1].values()])},
         session_messages_equal=True, subscription_labels=outcome,
         revisions={s: (revision_of(n, f'p3-{s}'), revision_of(h, f'p3-{s}')) for s in SUBS},
         open_conflicts={k: [(c['code'], c['kind']) for c in v] for k, v in conflicts.items()})

    resolve(n, conflicts['p3-differ'], 'keep_local')
    resolve(n, conflicts['p3-mixed'], 'keep_server')
    hs.drained(n, 60)
    settled = hs.eventually(lambda: tuple(label_of(t, f'p3-{s}') for s in ('differ', 'mixed') for t in (n, h)),
                            lambda v: v == ('node value', 'node value', None, None), 30, 'resolutions applied')
    time.sleep(1.5)
    assert hs.open_conflicts(n) == [], hs.open_conflicts(n)
    note('P3c explicit resolution', differ='keep_local', mixed='keep_server', labels=settled,
         open_conflicts=hs.status(n)['open_conflicts'])


def phase_retries(run):
    path = run.switches[0]
    keys = [f'p4-burst-{i:03}' for i in range(240)]
    stop = threading.Event()
    flaps = [0]

    def flap():
        while not stop.is_set():
            path.set_online(False)
            time.sleep(.25)
            path.set_online(True)
            flaps[0] += 1
            time.sleep(.35)

    flapper = threading.Thread(target=flap, daemon=True)
    flapper.start()
    for i, key in enumerate(keys):
        run.n.call('POST', API + '/feed', hs.feed_entry(key, padding=1000))
        if i == len(keys) // 2:
            run.node.kill()  # hard kill with a backlog; the restart resumes the same outbox
            run.n = run.node.start()
    time.sleep(2)
    stop.set()
    flapper.join()
    path.set_online(True)
    hs.drained(run.n, 120)
    got = hs.eventually(lambda: counts(run.h, 'node', 'p4-burst-'), lambda c: len(c) == len(keys), 60,
                        'burst on hub')
    assert got == {k: 1 for k in keys}, {k: v for k, v in got.items() if v != 1}
    note('P4 retries under flapping and a hard kill', records=len(keys), flaps=flaps[0], node_restarts=1,
         hub_copies_max=max(got.values()), node_pending=hs.status(run.n)['pending'])


def phase_database_restart(run):
    before = counts(run.h, 'node', 'p')
    podman('restart', '-t', '10', run.lab.pg)
    run.lab.wait_postgres()
    run.n.call('POST', API + '/feed', hs.feed_entry('p5-after-db-restart'))
    hs.drained(run.n, 120)
    after = hs.eventually(lambda: counts(run.h, 'node', 'p'), lambda c: c.get('p5-after-db-restart') == 1, 60,
                          'write after database restart')
    assert all(after[k] == 1 for k in before), before
    note('P5 PostgreSQL restart under a running hub', records_before=len(before), records_after=len(after),
         copies_max=max(after.values()))


def phase_node_upgrade(run, old_binary):
    path = run.switch()
    legacy, token = run.make_node(old_binary, 'legacy', path)
    t = legacy.start()
    node_id = run.add_grant(t, token)
    hs.drained(t, 90)
    t.call('POST', API + '/feed', hs.feed_entry('p6-legacy-1'))
    sid = t.call('POST', API + '/sessions', {'agent_id': 'lead'}, status=201)['id']
    t.call('POST', API + f'/sessions/{sid}/messages', {'role': 'user', 'content': 'p6 legacy note'}, status=201)
    create_sub(t, 'p6-same', 'legacy base')
    hs.drained(t, 60)
    path.set_online(False)
    hs.eventually(lambda: hs.status(t)['last_error_code'], lambda c: c in OFFLINE, 30, 'legacy partition')
    edit_sub(t, 'p6-same', 'identical edit')
    edit_sub(run.h, 'p6-same', 'identical edit')
    path.set_online(True)
    hs.drained(t, 60)
    time.sleep(1.5)
    legacy_conflicts = hs.open_conflicts(t)
    old_version = binary_version(old_binary)

    legacy.kill()
    legacy.binary = run.binary  # upgrade in place on the same home
    t = legacy.start()
    assert str(uuid.UUID(hs.status(t)['node_id'])) == node_id
    t.call('POST', API + '/feed', hs.feed_entry('p6-after-upgrade'))
    st = hs.drained(t, 60)
    expected = {'p6-legacy-1': 1, 'p6-after-upgrade': 1}
    on_hub = hs.eventually(lambda: counts(run.h, 'node', 'p6-'), lambda c: c == expected, 30, 'legacy records')
    hs.eventually(lambda: messages(run.h, sid), lambda m: m == messages(t, sid), 30, 'legacy session')
    fan_in = hs.eventually(lambda: counts(run.n, 'node', 'p6-'), lambda c: c == expected, 60,
                           'records of the other node pulled by the first node')
    note('P6 older node, then in-place upgrade', old_binary=old_version, new_binary=binary_version(run.binary),
         identical_edit_conflicts_on_old_node=len(legacy_conflicts), node_id_kept=True,
         lineage=st['hub_lineage'] == run.lineage, hub_records=on_hub, pulled_by_first_node=fan_in,
         subscription=(label_of(t, 'p6-same'), label_of(run.h, 'p6-same')))


def phase_credentials(run):
    as_node = run.h.as_token(run.node_token)
    hello = as_node.call('GET', API + '/sync/hub/hello')
    assert str(uuid.UUID(hello['node_id'])) == run.node_id and hello['hub_lineage'] == run.lineage, hello
    run.h.call('GET', API + '/sync/hub/hello', status=(401, 403))
    refused = {path: as_node.raw('GET', path)[0]
               for path in (API + '/feed', STATUS, API + '/subscriptions', API + '/sessions')}
    assert all(code in (401, 403) for code in refused.values()), refused
    note('P7 credential scope', node_token_on_owner_routes=refused, owner_token_on_sync_route='refused')


def summary(run):
    n, h = run.n, run.h
    by_source = lambda t: {source: len(hs.key_counts(hs.all_feed(t), source)) for source in ('node', 'hub')}
    every = n.call('GET', CONFLICTS)
    rows = every if isinstance(every, list) else every.get('items', [])
    note('final', node_feed_keys=by_source(n), hub_feed_keys=by_source(h),
         conflicts=[(c['entity_key'], c['code'], c.get('resolution')) for c in rows],
         node_status={k: hs.status(n)[k] for k in ('pending', 'open_conflicts', 'last_error_code', 'backfill_done')})


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--binary', type=Path, required=True, help='node build under test')
    parser.add_argument('--image', required=True, help='hub image under test')
    parser.add_argument('--old-image', help='older hub image to start from and upgrade')
    parser.add_argument('--old-binary', type=Path, help='older node build to start from and upgrade')
    parser.add_argument('--workdir', type=Path, help='new directory for homes, logs and evidence')
    parser.add_argument('--keep', action='store_true', help='keep the Podman resources for inspection')
    args = parser.parse_args()
    run_id = uuid.uuid4().hex[:10]
    root = (args.workdir or Path(tempfile.gettempdir()) / f'cuemesh-sync-podman-{run_id}').resolve()
    root.mkdir(parents=True)
    write_manifests(root)
    lab = Lab(run_id)
    run = Run(args, root, lab)
    try:
        phase_pairing(run, args.old_image or args.image)
        phase_hub_upgrade(run, args.image)
        phase_partition(run)
        phase_retries(run)
        phase_database_restart(run)
        if args.old_binary:
            phase_node_upgrade(run, args.old_binary.resolve(strict=True))
        phase_credentials(run)
        summary(run)
        print('PASS: hybrid sync over Podman.', flush=True)
    except BaseException:
        for service in run.services:
            print(f'---- {service.name} log tail ----\n{service.logs()[-4000:]}', file=sys.stderr)
        if lab.hub:
            print(f'---- {lab.hub} log tail ----\n{podman("logs", "--tail", "60", lab.hub, check=False)}',
                  file=sys.stderr)
        raise
    finally:
        for service in run.services:
            try:
                service.kill()
            except Exception as exc:  # keep cleaning the rest
                print(f'cleanup {service.name}: {exc}', file=sys.stderr)
        for switch in run.switches:
            switch.close()
        if not args.keep:
            lab.cleanup()
        (root / 'evidence.json').write_text(json.dumps(EVIDENCE, indent=2, sort_keys=True, default=str),
                                            encoding='utf-8')
        print(f'evidence: {root / "evidence.json"}', flush=True)


if __name__ == '__main__':
    main()
