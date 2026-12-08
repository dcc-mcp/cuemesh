# Relay one subscription event to a WeCom group

This optional, operator-run [Python example](wecom_relay.py) reads **one** pending event and previews it on stdout. A separate, explicit command can send that exact sequence to a WeCom/企业微信 group robot. It uses the standard library (Python 3.10+), not a hosted service, inbound chat bot, or daemon. Starting CueMesh never starts the relay.

## Prepare the consumer

1. The owner creates a [saved subscription](../../docs/subscriptions.md) and gives this robot a dedicated consumer ID. **Choose the start position before previewing:** to start from now, have the owner bootstrap the unused consumer, or create a subscription with an explicit `since` bound. Without either, catch-up starts at the oldest matching entry. Don't share the consumer with another terminal or writer.
2. Have the owner configure a grant for **this subscription ID, its current revision and this consumer**. Supply the grant's plaintext scoped bearer as `CUEMESH_SUBSCRIPTION_RELAY_TOKEN` **only to the relay process**. The relay does not read `CUEMESH_TOKEN`, use an owner cookie, or create/update subscriptions or grants. Use a trusted service HTTPS origin with a valid certificate, or a private tunnel terminating on a literal loopback IP. No redirects, environment proxies or custom TLS verification bypasses.
3. Only for real sends: choose an authorized group, obtain its existing robot key from the group administrator, and supply **just the `key` component**, not the webhook URL, in `WECOM_GROUP_ROBOT_KEY` in the relay's secret environment. This is a [WeCom group robot webhook](https://developer.work.weixin.qq.com/document/path/91770), not a chat session, WeChat Moments post, or the CueMesh inbound WeCom integration. Never put either credential in CLI flags, a manifest, the CueMesh service environment, a prompt, a log, or your repository.

## Preview → approve one sequence

Example in PowerShell (placeholder IDs/revision; use the real grant's values). Replace the journal path with a path inside an **existing private directory** on a durable local disk, outside your checkout.

```powershell
$relay = 'examples/subscriptions/wecom_relay.py'
$scope = @('--origin','https://cuemesh.example','--subscription','release-notes','--revision','3','--consumer','studio-group')
python $relay @scope                              # preview only; no journal or WeCom key needed
$db = Join-Path $HOME 'private/relay.sqlite'
python $relay @scope --journal $db --init-journal # explicitly create once; never overwrites
python $relay @scope --journal $db --send-seq 42  # only if preview showed 42 and you intend to send it
```

By default the group sees only a fixed event label and numeric `(seq, revision)`, e.g. `CueMesh: Release (feed #42, revision 3)`. For a shareable short title, add `--include-title` to **both** the preview and send calls. The whole title is omitted unless it fits 160 UTF-8 bytes and contains only ASCII letters/digits/space/hyphen or basic Han characters; it is not partially cleaned and forwarded. Arbitrary kinds get `Feed update`. Body, metadata, actor IDs, URLs, links, Markdown and mention lists are never copied. Preview still registers an *offer* through the read API; it never advances a checkpoint, writes the journal, or contacts WeCom.

The destination is fixed to `https://qyapi.weixin.qq.com/cgi-bin/webhook/send`. The relay sends plain `text` with no mentions and requires both HTTP 200 **and integer `errcode: 0`**. Acceptance is not proof that every group member received or read it. The local journal is bound to the service origin, subscription, revision, consumer and robot key; it stores only a binding hash, sequence, attempt ID and acceptance flag (no bearer, key or message text).

## Restart or reconcile

- If CueMesh is unreachable before the webhook attempt, preview again later. A timeout, disconnect, unexpected/negative robot receipt, or crash after staging an intent leaves the attempt unresolved. **Do not try another journal, consumer, or key.** Repeating `--send-seq` on the same journal does not resend an uncertain attempt. Inspect the group for the sequence/revision; do not infer non-delivery from silence. If you cannot verify the outcome, leave it unresolved.
- After independently confirming it appeared, use `--journal $db --confirm-delivered 42` (with the same `$scope`): it records the operator's decision and advances only the matching checkpoint, without posting again. If the platform/admin has definitively established non-acceptance and the old process has stopped, `--confirm-absent 42` clears that intent only. This **neither sends nor ACKs**; preview and authorize a separate `--send-seq` if appropriate.
- If WeCom acceptance was recorded but the ACK or its response was lost, repeat `--send-seq 42` on the same journal. The relay checks the revision/position, then retries only the CueMesh ACK as needed. Keep the journal even after success. Run **one writer** per dedicated consumer; grant rotation or subscription edits may prevent further reads/ACKs. On revision/key changes, disk loss, restored backups or server rollback: fence old writers and reconcile outstanding deliveries before provisioning a new binding. The example does not promise exactly-once delivery, key migration, or seamless failover.

Each invocation performs bounded REST catch-up from the server's durable per-consumer ACK, oldest first, with `limit=1`; this script is not an SSE client or scheduler. A streaming client can instead use the API's `/stream` with `Last-Event-ID: revision:seq`; reconnecting after the last *received* frame is not a delivery ACK. After a disconnect, omit the cursor on `/events` to re-read all not-yet-acknowledged matches. See [subscriptions](../../docs/subscriptions.md) for the wire contract.

Offline tests from the checkout root (synthetic HTTP exchanges and a temporary local SQLite journal; **no network, accounts, keys or packages required**):

```sh
python -B -m unittest discover -s examples/subscriptions -v
```
