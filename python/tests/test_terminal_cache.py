import json
import os
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

from cuemesh import CueMeshClient, CueMeshError, SseEvent, TerminalCache


class Fixture(BaseHTTPRequestHandler):
    """Real urllib transport, controllable pages/statuses; never contacts a source."""

    def log_message(self, *_):
        pass

    def reply(self, status, payload=b'', headers=None):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Cache-Control', self.server.cache_control)
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(payload if isinstance(payload, bytes) else json.dumps(payload).encode())

    def do_GET(self):
        srv = self.server
        url = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        srv.calls.append((url.path, q, self.headers.get('If-None-Match')))
        if srv.status:
            # Some gateways return non-JSON 401/403. This must not hide revocation.
            return self.reply(srv.status, b'\xff', {'Location': srv.redirect} if srv.status == 302 else {})
        if url.path == '/api/v1/subscriptions/sub':
            return self.reply(200, srv.definition)
        items = srv.events
        rev = srv.definition['revision']
        if url.path.endswith('/stream'):
            srv.stream_headers = (self.headers.get('Last-Event-ID'), self.headers.get('Authorization'))
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.end_headers()
            self.wfile.write(b'event: feed\nid: 7:14\ndata: {"seq":14,"title":"new"}\n\n')
            return
        limit = int(q['limit'])
        if url.path.endswith('/history'):
            self.assert_revision(q['revision'])
            events = list(reversed(items))[:limit]
            return self.reply(200, dict(revision=rev, items=events, has_more=len(items) > limit,
                                        cursor=f"{rev}:{events[-1]['seq']}" if events else None, high_water=99))
        if '/events' in url.path:
            r, cursor = q['after'].split(':')
            self.assert_revision(r)
            if int(cursor) == srv.fail_after:
                return self.reply(503, {'error': 'temporary outage'})
            if srv.mid_conflict:
                return self.reply(409, {'error': 'edited'})
            new = [i for i in items if i['seq'] > int(cursor)]
            events = new[:limit]
            seq = events[-1]['seq'] if events else int(cursor)
            return self.reply(200, dict(revision=rev, items=events, has_more=len(new) > limit,
                                        cursor=f'{rev}:{seq + int(srv.bad_cursor)}', high_water=seq))
        if url.path.endswith('/hot'):
            agent = url.path.split('/')[-3]
            tag = f'"hot-{agent}-{limit}-{srv.mem_rev}"'
            if self.headers.get('If-None-Match') == tag:
                return self.reply(304, headers={'ETag': tag})
            notes = [{'agent_id': agent, 'id': i, 'content': v} for i, v in enumerate(srv.notes[:limit], 1)]
            return self.reply(200, dict(revision=srv.mem_rev, items=notes), {'ETag': tag})
        return self.reply(404)

    def assert_revision(self, revision):
        assert int(revision) == self.server.definition['revision']

    def do_DELETE(self):
        self.server.notes = []
        self.server.mem_rev += 1
        self.reply(204)


class CacheTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0), Fixture)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.thread.join()
        cls.server.server_close()

    def setUp(self):
        s = self.server
        self.base = f'http://127.0.0.1:{s.server_port}'
        self.client = CueMeshClient(self.base, token='owner-test-token-not-an-id', timeout=3)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name, 'cache.sqlite')
        s.definition = dict(id='sub', revision=7, view='digest', active=True, label='Reports',
                            filter=dict(kinds=['issue'], styles=['briefing']))
        s.events = [dict(seq=i, observed_at_ms=1700000000000 + i, title=f'Issue {i}', style='briefing',
                         source='workflow', kind='issue') for i in (2, 5, 8, 11, 14, 17)]
        s.calls, s.notes, s.mem_rev = [], ['existing memory', 'second memory'], 1
        s.cache_control = 'private, no-cache'
        s.status, s.fail_after, s.bad_cursor, s.mid_conflict = 0, None, False, False

    def cache(self, client=None, owner='studio-admin', **kw):
        return TerminalCache(client or self.client, self.db, owner=owner, **kw)

    def test_durable_pages_gap_free_resume_and_preview(self):
        with self.cache(max_items=3) as cache:
            history = cache.refresh_subscription_history('sub', limit=2)
            self.assertEqual([i['seq'] for i in history['items']], [17, 14])
            self.assertEqual(history['high_water'], 99)
            self.assertIsNone(cache.offline_subscription('sub'))  # preview never moves delivery
            self.server.fail_after = 5
            with self.assertRaises(CueMeshError) as err:
                cache.sync_subscription('sub', page_size=2)
            self.assertEqual(err.exception.status, 503)
            partial = cache.offline_subscription('sub')
            self.assertEqual(partial['cursor'], '7:5')
            self.assertEqual([i['seq'] for i in partial['items']], [5, 2])
            self.assertTrue(partial['has_more'] and partial['stale'])
        calls = len(self.server.calls)
        with self.cache(max_items=3) as cache:
            self.assertEqual(cache.offline_subscription('sub'), partial)
            self.assertEqual(cache.offline_subscriptions(), [dict(definition=self.server.definition,
                                                                  last_sync=partial['last_sync'], stale=True)])
            self.assertEqual(cache.offline_subscription_history('sub'), dict(history, stale=True))
            self.assertIsNone(cache.offline_subscription('sub', consumer='another-terminal'))
            self.assertEqual(calls, len(self.server.calls))
            self.server.fail_after = None
            chunk = cache.sync_subscription('sub', page_size=2, max_pages=1)
            self.assertEqual(chunk['cursor'], '7:11')
            self.assertTrue(chunk['has_more'])
            view = cache.sync_subscription('sub', page_size=2)
            self.assertFalse(view['stale'] or view['has_more'])
            self.assertEqual([i['seq'] for i in view['items']], [17, 14, 11])
            self.assertEqual(view['items'][0]['observed_at_ms'], 1700000000017)
            self.assertEqual(view['items'][0]['style'], 'briefing')
            self.assertEqual(view['definition'], self.server.definition)
            self.assertEqual(cache.sync_subscription('sub')['cursor'], '7:17')
            self.assertFalse(any('checkpoint' in c[0] for c in self.server.calls))
        self.assertNotIn(self.client.token.encode(), self.db.read_bytes())
        if os.name == 'posix':
            self.assertEqual(self.db.stat().st_mode & 0o777, 0o600)

    def test_invalid_page_and_sql_failure_never_advance_checkpoint(self):
        with self.cache() as cache:
            partial = cache.sync_subscription('sub', page_size=2, max_pages=1)
            self.server.bad_cursor = True
            with self.assertRaisesRegex(CueMeshError, 'cursor'):
                cache.sync_subscription('sub')
            self.assertEqual(cache.offline_subscription('sub'), dict(partial, stale=True))
            self.server.bad_cursor = False
            # Failure after writing the new cursor, before committing the rows.
            with closing(sqlite3.connect(self.db)) as db:
                db.execute("CREATE TRIGGER fail BEFORE INSERT ON cache_event BEGIN SELECT RAISE(ABORT,'full'); END")
            with self.assertRaises(sqlite3.IntegrityError):
                cache.sync_subscription('sub')
            self.assertEqual(cache.offline_subscription('sub'), dict(partial, stale=True))

    def test_no_store_purges_private_view_but_not_uncached_reads(self):
        with self.cache() as cache:
            cache.refresh_hot_memories('lead')
            cache.refresh_subscription_history('sub')
            self.server.cache_control = 'private, No-Store'
            # The 304 body is absent but cache directives must still apply.
            with self.assertRaisesRegex(CueMeshError, 'forbids storing'):
                cache.refresh_hot_memories('lead')
            self.assertIsNone(cache.offline_hot_memories('lead'))
            with self.assertRaisesRegex(CueMeshError, 'forbids storing'):
                cache.sync_subscription('sub')
            self.assertIsNone(cache.offline_subscription_history('sub'))
            self.assertEqual(self.client.subscription('sub'), self.server.definition)

    def test_cache_refuses_remote_plaintext_and_rebinding(self):
        with self.assertRaisesRegex(ValueError, 'HTTPS'):
            self.cache(client=CueMeshClient('http://instance.example', token='token'))
        with self.cache() as cache:
            cache.sync_subscription('sub')
            with patch.object(self.client, 'token', 'other-account-token'):
                with self.assertRaisesRegex(ValueError, 'binding'):
                    cache.offline_subscription('sub')

    def test_revision_edit_inactive_race_and_delete_remove_all_views(self):
        with self.cache() as cache:
            cache.refresh_subscription_history('sub')
            cache.sync_subscription('sub')
            self.server.definition.update(revision=9, view='compact')
            self.server.events = []
            changed = cache.sync_subscription('sub')
            self.assertEqual(changed['items'], [])
            self.assertEqual(changed['cursor'], '9:0')
            self.assertEqual(changed['definition']['view'], 'compact')
            self.assertIsNone(cache.offline_subscription_history('sub'))
            self.server.mid_conflict = True
            with self.assertRaises(CueMeshError) as err:
                cache.sync_subscription('sub')
            self.assertEqual(err.exception.status, 409)
            self.assertIsNone(cache.offline_subscription('sub'))
            self.server.mid_conflict = False
            cache.refresh_subscription_history('sub')
            self.server.definition['active'] = False
            with self.assertRaises(CueMeshError):
                cache.sync_subscription('sub')
            self.assertIsNone(cache.offline_subscription_history('sub'))
            self.server.definition['active'] = True
            cache.sync_subscription('sub')
            self.server.status = 404
            with self.assertRaises(CueMeshError):
                cache.refresh_subscription_history('sub')
            self.assertIsNone(cache.offline_subscription('sub'))

    def test_hot_etag_and_forget_exact_page_replacement(self):
        with self.cache() as cache:
            first = cache.refresh_hot_memories('lead', limit=2)
            self.assertFalse(first['stale'])
        with self.cache() as cache:
            offline = cache.offline_hot_memories('lead', limit=2)
            self.assertEqual(offline, dict(first, stale=True))
            same = cache.refresh_hot_memories('lead', limit=2)
            self.assertEqual(same['items'], first['items'])
            self.assertEqual(self.server.calls[-1][-1], first['etag'])
            # Remote forget -- owner on a second terminal deleted one item.
            self.server.notes.pop(0)
            self.server.mem_rev += 1
            latest = cache.refresh_hot_memories('lead', limit=1)
            self.assertIsNone(self.server.calls[-1][-1])
            self.assertIsNone(cache.offline_hot_memories('lead', limit=2))
            self.assertEqual([i['content'] for i in latest['items']], ['second memory'])
            cache.forget_memory('lead', 1)
            self.assertIsNone(cache.offline_hot_memories('lead', limit=1))
            self.assertEqual(cache.refresh_hot_memories('lead')['items'], [])

    def test_account_origin_isolation_and_auth_revocation(self):
        isolated = CueMeshClient(self.base + '/second-instance', token=self.client.token)
        with self.cache() as a, self.cache(owner='studio-b') as b, self.cache(client=isolated) as c:
            a.refresh_hot_memories('lead')
            a.sync_subscription('sub')
            self.assertIsNone(c.offline_hot_memories('lead'))
            self.assertIsNone(b.offline_subscription('sub'))
            b.refresh_hot_memories('lead')
            for status in (401, 403):
                self.server.status = 0
                a.refresh_hot_memories('lead')
                a.sync_subscription('sub')
                self.server.status = status
                with self.assertRaises(CueMeshError) as err:
                    a.refresh_hot_memories('lead')
                self.assertEqual(err.exception.status, status)
                self.assertIsNone(a.offline_hot_memories('lead'))
                self.assertIsNone(a.offline_subscription('sub'))
                self.assertIsNotNone(b.offline_hot_memories('lead'))
            b.purge()
            self.assertIsNone(b.offline_hot_memories('lead'))
        with self.assertRaises(ValueError):
            self.cache(owner=self.client.token)

    def test_no_redirect_or_arbitrary_auth_target(self):
        with self.cache() as cache:
            self.server.status = 302
            # A followed redirect would add another call (and forward owner credentials).
            self.server.redirect = self.base + '/unexpected'
            with self.assertRaises(CueMeshError) as err:
                cache.refresh_hot_memories('lead')
            self.assertEqual(err.exception.status, 302)
            self.assertEqual(len(self.server.calls), 1)
            for path in ('https://example.org/a', '//example.org/a'):
                with self.assertRaises(ValueError):
                    self.client.request('GET', path)
            with patch.object(self.client, 'base_url', self.base + '/another/'):
                with self.assertRaises(ValueError):
                    cache.refresh_hot_memories('lead')

    def test_stream_resume_and_explicit_bootstrap(self):
        stream = self.client.subscription_stream('sub', 'bot', revision=7, after='7:2', last_event_id='7:11')
        self.assertEqual(list(stream), [SseEvent('feed', {'seq': 14, 'title': 'new'}, '7:14')])
        self.assertEqual(self.server.calls[-1][:2], ('/api/v1/subscriptions/sub/consumers/bot/stream',
                                                      {'revision': '7', 'after': '7:2'}))
        self.assertEqual(self.server.stream_headers, ('7:11', 'Bearer ' + self.client.token))
        with patch.object(self.client, 'request') as request:
            self.client.bootstrap_subscription('sub', 'new-bot', revision=7, limit=2)
            request.assert_called_once_with('POST', '/api/v1/subscriptions/sub/consumers/new-bot/bootstrap',
                                            body={'revision': 7, 'limit': 2}, max_bytes=4 * 1024 * 1024)

    def test_cache_view_count_bounded(self):
        with self.cache() as cache:
            for n in range(65):
                cache.refresh_hot_memories('agent-' + str(n))
            self.assertIsNone(cache.offline_hot_memories('agent-0'))
            self.assertIsNotNone(cache.offline_hot_memories('agent-64'))
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM cache_view').fetchone()[0], 64)


if __name__ == '__main__':
    unittest.main()
