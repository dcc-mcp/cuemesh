"""Read-only CueMesh v1 recipes. Python 3.10+, standard library only."""
import argparse
from http.client import HTTPConnection, HTTPException
import json
import os
import re
from urllib.parse import urlencode

# Pin the reviewed combination. Never dispatch to a fuzzy search hit.
# name -> alias, connection, protocol, wire version, operation, input
READS = {
    "lan": ("issues", "multica-lan", "multica", "v1", "work.get", {"id": "ART-1"}),
    "cloud": ("cloud-issues", "multica-cloud", "multica", "v1", "work.get", {"id": "ART-1"}),
    "models": ("magpie", "magpie-primary", "openai", "v1", "models.list", {}),
    "pulls": ("github", "github-public", "github", "1", "github.pulls.list", {}),
    "tasks": ("production", "fpt-studio", "shotgrid", "v1", "work.list", {}),
    "task": ("production", "fpt-studio", "shotgrid", "v1", "work.get", {"id": "7"}),
    "echo": ("echo", "example-echo", "plugin", "1", "echo.read", {"text": "hello"}),
}


class GatewayError(Exception):
    pass


def request(port, key, path, body=None, headers=None, expected=200, *, response_headers=None):
    """One local request. No proxy, redirects, retries or error-body logging."""
    conn = HTTPConnection("127.0.0.1", port, timeout=25)
    try:
        conn.request("GET" if body is None else "POST", path,
                     None if body is None else json.dumps(body).encode(),
                     {"Authorization": "Bearer " + key, "Content-Type": "application/json",
                      **(headers or {})})
        response = conn.getresponse()
        if response.status != expected:
            raise GatewayError(f"HTTP {response.status}")
        if response_headers is not None:
            response_headers.update({k.lower(): v for k, v in response.getheaders()})
        if expected not in (200, 202):
            return None
        data = response.read(2_097_153)
        if len(data) > 2_097_152:
            raise GatewayError("response too large")
        return json.loads(data) if data else None
    finally:
        conn.close()


def directory(port, key, query=""):
    path = "/v1/services" + ("?" + urlencode({"q": query}) if query else "")
    result = request(port, key, path)
    if (result["gateway_version"] != 1 or result["has_more"] is not False
            or not isinstance(result["data"], list)):
        raise GatewayError("unsupported directory")
    return result["data"]


def read(port, key, name, *, usage=False, session=None):
    alias, connection, protocol, version, op, body = READS[name]
    rows = [r for r in directory(port, key) if r["alias"] == alias]
    if len(rows) != 1 or rows[0]["connection"] != connection:
        raise GatewayError("binding absent or changed")
    row = rows[0]
    if ((row["protocol"], row["version"]) != (protocol, version)
            or not isinstance(row["capabilities"], list) or op not in row["capabilities"]
            or not isinstance(row["writes"], list) or op in row["writes"]):
        raise GatewayError("unexpected protocol or read grant")
    path = f"/v1/services/{alias}/{op}"
    headers = {"X-CueMesh-Connection": connection}
    if usage:
        result = request(port, key, path + "/usage", headers=headers)
        if result["connection"] != connection:
            raise GatewayError("unexpected usage scope")
        return {"connection": connection, "requests": result["summary"]["requests"]}
    if row["status"] != "configured":
        raise GatewayError("check directory status")
    if session:
        headers["X-CueMesh-Session"] = session
    result = request(port, key, path, body, headers)
    # Project only the fields needed by this client. Omit titles and free text.
    if name == "models":
        return {"models": [m["id"] for m in result["data"]]}
    if name == "pulls":
        return {"pulls": [p["number"] for p in result["items"]]}
    if name == "echo":
        return {"matched": result["echo"] == body["text"]}
    items = result["items"] if name == "tasks" else [result]
    if any(item["connection"] != connection for item in items):
        raise GatewayError("unexpected result scope")
    return {"connection": connection, "ids": [i.get("identifier") or i["id"] for i in items]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, required=True, help="trusted local CueMesh port")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("directory").add_argument("query", nargs="?", default="")
    for command in ("read", "usage"):
        sub = commands.add_parser(command)
        sub.add_argument("name", choices=READS)
        if command == "read":
            sub.add_argument("--session")
    args = parser.parse_args()
    key = os.getenv("CUEMESH_APP_KEY", "")
    if not 1 <= args.port <= 65535 or not key.startswith("cmgw_") or len(key) < 37:
        parser.error("check --port and CUEMESH_APP_KEY")
    session = getattr(args, "session", None)
    if session is not None and (not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", session)
                                or session in (".", "..")):
        parser.error("invalid session")
    try:
        if args.command == "directory":
            fields = ("alias", "connection", "protocol", "version", "status", "capabilities", "writes")
            result = [{k: row[k] for k in fields} for row in directory(args.port, key, args.query)]
        else:
            result = read(args.port, key, args.name, usage=args.command == "usage", session=session)
        output = json.dumps(result)
        if key in output:
            raise GatewayError("unexpected credential in response")
        print(output)
    except GatewayError as error:
        raise SystemExit(str(error)) from None
    except (OSError, HTTPException, ValueError, KeyError, TypeError, AttributeError, RecursionError):
        raise SystemExit("local connection or response invalid") from None


if __name__ == "__main__":
    main()
