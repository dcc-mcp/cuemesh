# Pass a report between agents

Use `cuemesh.artifacts` when two agents already have access to the **same
CueMesh service and account**. Configure each `CueMeshClient` independently
using a [trusted connection](mesh-instances.md). Account IDs are local to
a service. The caller selects the service outside the message.

For a self-contained HTML report, use the exact `id` and `version` returned by
`publish_artifact` or `POST /api/v1/artifacts`. The sender fetches only the
manifest metadata, even if another revision has since become the head.

```python
from cuemesh.artifacts import ArtifactRef, pin_artifact, read_artifact_html

# Sender
ref = pin_artifact(sender, published["id"], version=published["version"])
message = {"report": ref.to_dict()}

# Recipient, after receiving the JSON message through a trusted channel
report = ArtifactRef.from_dict(message["report"])
html = read_artifact_html(recipient, report)
```

Only send the reference. Its `cuemesh.artifact.html.v1` schema carries the
account ID, artifact ID, exact version, SHA-256 and UTF-8 byte count of
`files["index.html"]`. It contains no URL, credentials or report contents.
Each read checks `/api/v1/accounts/me`, requests that version, and verifies
both the manifest entry and the returned bytes. Treat HTML as untrusted
data. The digest checks consistency with the reference. It cannot authenticate
the sender. The SDK never executes HTML or follows links to supporting files
or viewers.

The reference grants no access and has no separate revocation mechanism.
Credential revocation or artifact deletion blocks subsequent reads. A
receiver that already has a copy retains it. A new version needs a new
reference. The SDK accepts HTML from 1 byte to 2 MiB and bounds JSON reads.
Invalid references raise `ValueError`. On `CueMeshError`, stop and check
access or ask the sender for a fresh reference. Never retry with another
account, the latest version, a cached copy or a supplied URL.
