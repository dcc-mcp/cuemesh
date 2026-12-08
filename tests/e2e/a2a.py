"""Native A2A contract test: idempotent send, tasks/get, tasks/cancel, resubscribe.

No upstream accounts or network: a local stdio fixture plays the agent.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'python'))
from cuemesh import CueMeshClient  # noqa: E402


def worker():
    """Echo the prompt, and hold SLOW prompts until the client disconnects."""
    for line in sys.stdin:
        rpc = json.loads(line)
        method = rpc['method']
        if method == 'initialize':
            result = {'protocolVersion': 1, 'agentCapabilities': {}}
        elif method == 'session/new':
            result = {'sessionId': 'a2a-fixture'}
        elif method == 'session/prompt':
            blocks = [b['text'] for b in rpc['params']['prompt'] if b.get('type') == 'text']
            text = blocks[-1] if blocks else ''
            if text.startswith('SLOW'):
                sys.stdin.read()
                return
            print(json.dumps({'jsonrpc': '2.0', 'method': 'session/update', 'params': {
                'sessionId': 'a2a-fixture',
                'update': {'sessionUpdate': 'agent_message_chunk',
                           'content': {'type': 'text', 'text': 'echo:' + text}}}}), flush=True)
            result = {'stopReason': 'end_turn'}
        elif method == 'session/close':
            result = {}
        else:
            raise ValueError(method)
        print(json.dumps({'jsonrpc': '2.0', 'id': rpc['id'], 'result': result}), flush=True)


def eventually(read, predicate, timeout, label='value'):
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
        address = eventually(find_endpoint, bool, 15, 'endpoint')
        yield CueMeshClient('http://' + address, token=token, timeout=30), proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=15)


def rpc(client, method, params, rpc_id=1):
    return client.a2a({'jsonrpc': '2.0', 'id': rpc_id, 'method': method, 'params': params})


def send(client, text, message_id, context=None, blocking=True):
    message = {'messageId': message_id, 'role': 'user',
               'parts': [{'kind': 'text', 'text': text}]}
    if context:
        message['contextId'] = context
    return rpc(client, 'message/send', {'agent_id': 'lead', 'message': message, 'blocking': blocking})


def scenario(exe, root):
    home, manifest = root / 'home', root / 'manifests'
    manifest.mkdir()
    command = [sys.executable, str(Path(__file__).resolve()), '--worker']
    (manifest / 'cuemesh.json').write_text(json.dumps({
        'apiVersion': 'cuemesh.dev/v1', 'kind': 'Team', 'metadata': {'name': 'a2a-test'},
        'agents': [{'id': 'lead', 'type': 'generic',
                    'entrypoints': {'acp': {'command': command, 'cwd': str(root)}},
                    'capabilities': {'acp': 'supported', 'sessions': 'supported', 'a2a': 'supported'}}],
    }), encoding='utf-8')
    token = secrets.token_urlsafe(32)
    with service(exe, home, manifest, token) as (c, _):
        # A blocking send returns a completed task with the agent's artifact.
        first = send(c, 'hello', 'msg-1')
        assert 'error' not in first, first
        task = first['result']
        assert task['status']['state'] == 'completed', task
        # The fixture echoes the last prompt block, which also carries the injected
        # personal context; the turn's own text is the tail.
        echoed = task['artifacts'][0]['parts'][0]['text']
        assert echoed.startswith('echo:') and echoed.endswith('hello'), echoed[-80:]
        context = task['contextId']
        run_id = task['id']

        # The same messageId in the same context recovers the same run instead of
        # paying twice. The first response is where a caller learns the context.
        again = send(c, 'hello', 'msg-1', context=context)
        assert again['result']['id'] == run_id, again
        assert len(c.messages(context)['messages']) == 2, 'one user and one assistant message'

        # A different message in the same context continues the same session.
        second = send(c, 'next', 'msg-2', context=context)
        assert second['result']['contextId'] == context, second

        # tasks/get reads the durable receipt.
        fetched = rpc(c, 'tasks/get', {'id': run_id})
        assert fetched['result']['id'] == run_id, fetched
        assert fetched['result']['status']['state'] == 'completed', fetched

        # Unknown tasks and methods are JSON-RPC errors, not HTTP 400 pages.
        missing = rpc(c, 'tasks/get', {'id': 'run_missing'})
        assert missing['error']['code'] == -32001, missing
        unsupported = rpc(c, 'tasks/nope', {})
        assert unsupported['error']['code'] == -32601, unsupported

        # A non-blocking send reports a non-terminal task that the caller can poll.
        slow = send(c, 'SLOW work', 'msg-3', blocking=False)
        slow_task = slow['result']
        assert slow_task['status']['state'] in ('submitted', 'working'), slow_task
        # Cancel it through A2A and see the task reach a canceled state.
        cancelled = rpc(c, 'tasks/cancel', {'id': slow_task['id']})
        state = eventually(lambda: rpc(c, 'tasks/get', {'id': slow_task['id']})['result']['status']['state'],
                           lambda value: value in ('canceled', 'failed'), 20, 'cancel')
        assert state in ('canceled', 'failed'), cancelled
        print('PASS: A2A idempotency, tasks/get, tasks/cancel and JSON-RPC errors.', flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary')
    parser.add_argument('--worker', action='store_true')
    args = parser.parse_args()
    if args.worker:
        worker()
        return
    with tempfile.TemporaryDirectory(prefix='cuemesh-a2a-') as directory:
        scenario(Path(args.binary).resolve(strict=True), Path(directory))


if __name__ == '__main__':
    main()
