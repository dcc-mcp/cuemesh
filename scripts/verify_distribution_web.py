"""Check embedded Web Chat bytes, content types, and browser/API authentication."""
import argparse
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

MIME = {
    ".html": "text/html",
    ".js": "text/javascript",
    ".css": "text/css",
    ".png": "image/png",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
    ".webmanifest": "application/manifest+json",
    ".txt": "text/plain",
}


def request(base, path, method="GET", headers=None, data=None):
    return urlopen(Request(base + path, data=data, headers=headers or {}, method=method), timeout=10)


def expect_status(base, path, status, **kwargs):
    try:
        with request(base, path, **kwargs) as response:
            assert response.status == status, (path, response.status)
    except HTTPError as error:
        assert error.code == status, (path, error.code)


def verify_branding(bundle):
    source = Path(__file__).resolve().parents[1] / "web" / "chat" / "public"
    for name in ("favicon.svg", "favicon.ico", "apple-touch-icon.png", "site.webmanifest",
                 "maskable-192.png", "maskable-512.png"):
        assert (bundle / name).read_bytes() == (source / name).read_bytes(), name


def verify_web(base, bundle):
    verify_branding(bundle)
    assert (bundle / "index.html").is_file()
    assert (bundle / "mcp-app-sandbox.html").is_file()
    assert list(bundle.glob("assets/*.js"))
    for file in sorted(bundle.rglob("*")):
        if not file.is_file():
            continue
        name = file.relative_to(bundle).as_posix()
        path = "/" if name == "index.html" else "/" + quote(name)
        with request(base, path) as response:
            assert response.read() == file.read_bytes(), f"Unexpected bytes at {path}"
            assert response.headers["X-Content-Type-Options"] == "nosniff", path
            expected = MIME.get(file.suffix)
            if expected:
                assert response.headers.get_content_type() == expected, path
    with request(base, "/console") as response:
        assert response.headers.get_content_type() == "text/html"
    expect_status(base, "/assets/missing.js", 404)
    expect_status(base, "/api/v1/missing", 404)


def browser_sign_in(base, token):
    route = "/api/v1/web-auth"
    bearer = {"Authorization": f"Bearer {token}"}
    origin = {"Sec-Fetch-Site": "same-origin"}
    with request(base, route) as response:
        assert json.load(response) == {"authorized": False, "signed_in": False}
    expect_status(base, "/api/v1/agents", 401)
    expect_status(base, route, 403, method="POST", headers=bearer)
    expect_status(base, route, 401, method="POST", headers=origin)
    with request(base, route, method="POST", headers=bearer | origin) as response:
        assert response.status == 204
        cookie = response.headers["Set-Cookie"]
        assert all(part in cookie for part in ("HttpOnly", "Secure", "SameSite=Strict", "Path=/api/v1"))
        credentials = {"Cookie": cookie.split(";", 1)[0]}
    expect_status(base, "/api/v1/agents", 200, headers=bearer)
    expect_status(base, "/api/v1/agents", 401, headers=credentials | {"Sec-Fetch-Site": "same-site"})
    expect_status(base, "/api/v1/agents", 200, headers=credentials | origin)
    return credentials | origin


if __name__ == "__main__":
    import os

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base")
    parser.add_argument("--bundle", type=Path, default=Path("web/chat/dist"))
    args = parser.parse_args()
    verify_web(args.base, args.bundle)
    if token := os.environ.get("CUEMESH_TOKEN"):
        browser_sign_in(args.base, token)
