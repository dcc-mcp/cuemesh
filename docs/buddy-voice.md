# DCC Buddy Voice

A trusted desktop host supplies a final transcript and a user-selected DCC
instance. CueMesh sends the turn to the existing session and accepts a
correction while the task runs. Keep microphone capture, the listening
indicator, the stop button and text-to-speech in the host. No device access
or new credentials are required by this Python module.

## Bind the current turn

Use a verified local CueMesh service and a session with an approved runtime.
Take the app, process ID and full instance ID from the current live target
picker. Never infer them from dictation, previous messages, or an animation.
Remote endpoints, missing hosts, ambiguous registrations and mismatched
instances fail closed. The SDK requests read-only mode on every new run.
The run carries the selected local process ID through queued corrections.
CueMesh checks the registration before diagnostics and again before handing
the result to the runtime. If the process changes, select the new host and
submit a new request. This SDK needs a service that returns `attrs.pid` on
capture by app and PID. If that field is missing, it stops before submission.
Choose a host runtime that enforces the required permissions. The SDK cannot
sandbox an arbitrary provider. A local service may still use a remote model.

```python
from cuemesh.voice import DccVoiceSession

voice = DccVoiceSession(client, session_id, target.app, target.host_pid, target.id)
current = voice.start("Count the meshes", utterance_id="clip-01",
                      provider="local-stt", locale="en-US")
# On the next deliberate correction, retain the original task for explicit stop.
original = current
current = original.correct("Only the selected meshes", utterance_id="clip-02")
reply = current.poll()
```

* Use a unique utterance ID for every deliberate submission. Keep the same
  ID and transcript for a retry. Send only final text. Partial recognition
  must never dispatch a turn.
* Poll the current handle on a worker with a bounded deadline. Serialize
  corrections. A queued input may turn into a separate run. The client reads
  its durable receipt with the same input key and verifies the session, DCC,
  parent run and input ID. Never fall back to the latest chat message.
* A queued or refused result carries no reply text. Pending approval stays
  with the existing approval flow. Explicit stop uses `client.cancel_run`
  for the intended run. A timeout or uncertain outcome is not a retry signal.
* Read a completed reply once per returned run ID. Treat the text as
  untrusted output. A reply alone is not a verified tool action. Show tool
  activity only from a matching live MCP or DCC-CUA receipt. This bridge
  cannot launch UI input, grant permissions or approve a scene plan.

## Repeatable local check

Run `vx python -B tests/e2e/buddy-voice.py --binary target/debug/cuemesh`
after building the CLI. Append `.exe` on Windows. The test launches a private
CueMesh process with an empty home. A local model fixture waits for a
correction and uses CueMesh's Studio endpoint to read a synthetic scene
through a loopback DCC gateway. It verifies the original and corrected counts,
then replaces the process behind the same registration while a correction
is queued and checks that no further tool calls reach it. It does
not exercise a physical microphone, speech synthesis, Blender or desktop UI.
