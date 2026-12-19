"""A loopback, read-only CueMesh plugin. No additional dependencies."""
import hmac
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Echo(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # Avoid storing paths, input or credentials.

    def do_POST(self):
        expected = "Bearer " + os.environ["SAMPLE_PLUGIN_KEY"]
        if self.path != "/v1/invoke" or not hmac.compare_digest(
            self.headers.get("Authorization", ""), expected
        ):
            self.send_error(403)
            return
        try:
            length = int(self.headers["Content-Length"] or "0")
            if not 0 < length <= 65536:
                raise ValueError
            request = json.loads(self.rfile.read(length))
            if request["version"] != 1 or request["capability"] != os.getenv("SAMPLE_OPERATION", "echo.read"):
                raise ValueError
            text = request["input"]["text"]
            if not isinstance(text, str):
                raise ValueError
        except (ValueError, TypeError, KeyError):
            self.send_error(400)
            return
        result = json.dumps({"version": 1, "result": {"echo": text}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(result)))
        self.end_headers()
        self.wfile.write(result)


if __name__ == "__main__":
    if not os.environ.get("SAMPLE_PLUGIN_KEY"):
        raise SystemExit("Set SAMPLE_PLUGIN_KEY first")
    ThreadingHTTPServer(("127.0.0.1", int(os.getenv("SAMPLE_PORT", "8717"))), Echo).serve_forever()
