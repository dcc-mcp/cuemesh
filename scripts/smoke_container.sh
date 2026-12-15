#!/usr/bin/env bash
set -euo pipefail
engine="$1"
image="$2"
python="${CUEMESH_SMOKE_PYTHON:-python3}"
token="$("$python" -c 'import secrets; print(secrets.token_urlsafe(24))')"
export CUEMESH_TOKEN="$token"
container="$("$engine" run -d --rm -p 127.0.0.1::7474 -e CUEMESH_TOKEN -e CUEMESH_WEB_ENABLED=true "$image")"
trap '"$engine" stop "$container" >/dev/null 2>&1 || true' EXIT
address="$("$engine" port "$container" 7474/tcp)"
endpoint="http://$address/api/v1/agents"
for _ in {1..30}; do
  if [ "$(curl -s --max-time 2 -o /dev/null -w '%{http_code}' "$endpoint")" = 401 ]; then
    curl -fsS --max-time 5 -H "Authorization: Bearer $token" "$endpoint" |
      "$python" -c 'import json, sys; data = json.load(sys.stdin); assert data["agents"]'
    "$python" scripts/verify_distribution_web.py "http://$address"
    "$engine" exec "$container" sh -c '
      set -eu
      checked=0
      for manifest in /app/examples/integrations/*/cuemesh.yaml; do
        [ -e "$manifest" ] || continue
        cuemesh check --dir "$(dirname "$manifest")"
        checked=$((checked + 1))
      done
      test "$checked" -gt 0
    '
    # Expand the paths in the container, where the archive is installed.
    # shellcheck disable=SC2016
    "$engine" exec "$container" sh -ec '
      test -s /app/START-HERE.md
      test -s /app/skills/cuemesh-quickstart/SKILL.md
      test -s /app/skills/cuemesh-quickstart/references/first-run.md
      for channel in wecom wechat feishu; do test -s "/app/examples/channels/$channel.cuemesh.yaml"; done
      set -- /app/python/cuemesh_client-*.whl
      test "$#" -eq 1 && test -s "$1"
    '
    exit 0
  fi
  sleep 1
done
"$engine" logs "$container"
exit 1
