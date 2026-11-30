#!/usr/bin/env bash
set -euo pipefail
engine="$1"
image="$2"
token="$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')"
export CUEMESH_TOKEN="$token"
container="$("$engine" run -d --rm -p 127.0.0.1::7474 -e CUEMESH_TOKEN "$image")"
trap '"$engine" stop "$container" >/dev/null 2>&1 || true' EXIT
address="$("$engine" port "$container" 7474/tcp)"
endpoint="http://$address/api/v1/agents"
for i in {1..30}; do
  if [ "$(curl -s --max-time 2 -o /dev/null -w '%{http_code}' "$endpoint")" = 401 ]; then
    curl -fsS --max-time 5 -H "Authorization: Bearer $token" "$endpoint" |
      python3 -c 'import json, sys; data = json.load(sys.stdin); assert data["agents"]'
    exit 0
  fi
  sleep 1
done
"$engine" logs "$container"
exit 1
