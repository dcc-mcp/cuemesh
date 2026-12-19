# Make your first CueMesh request

A chatbot, a DCC Buddy host integration and a work tracker can use one CueMesh server. Each app receives its own key. The operator decides which operations that key may call in one account and workspace.

**Have an existing SDK?** Start with [model protocols](./model-gateway.md) or [native tracker reads](./connections.md#native-reads). For code that works across trackers, use [work.get](./connections.md#one-operation-two-systems). To expose your own service, [build a plugin](./plugin.md).

## Discover the app's routes

Use a build with the [gateway configuration](./service-gateway.md) enabled. An operator supplies a CueMesh app key through a secret store as `CUEMESH_APP_KEY`. Keep vendor credentials on the server. The examples use the default loopback listener and a POSIX shell.

```sh
export CUE=http://127.0.0.1:7474
curl --fail-with-body -sS "$CUE/v1/services" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY"
```

Read `data[].alias`, `protocol` and `capabilities`. Pick an alias with the exact operation you need. Discovery describes grants. It cannot tell you whether a remote credential has expired.

## Send a model request

Choose an alias with `chat.completions`. This Python example uses the standard library and an app key injected into the process. Set `CUE_MODEL` to the alias.

```python
import json
import os
from urllib.request import Request, urlopen

base = os.environ.get("CUE", "http://127.0.0.1:7474")
headers = {"Authorization": "Bearer " + os.environ["CUEMESH_APP_KEY"],
           "Content-Type": "application/json"}
body = {"model": os.environ["CUE_MODEL"],
        "messages": [{"role": "user", "content": "Reply with the word ready."}]}
request = Request(base + "/v1/chat/completions", json.dumps(body).encode(), headers)
with urlopen(request, timeout=125) as response:
    print(json.load(response)["choices"][0]["message"]["content"])
```

This sends a prompt to the selected upstream and may incur charges. For local testing without provider credentials, use the [plugin exercise](./plugin.md).

## Pick the next API

- [Check compatibility](./compatibility.md) before reusing an SDK. Supported paths and stream formats depend on the selected connection.
- [Build a client](./clients.md) when you need durable sessions, trusted reply targets or host context.
- [Download machine contracts](./contracts.md) for generated clients, tools and coding agents.

These guides describe this source tree. Check the installed binary before assuming a release supports these routes.
