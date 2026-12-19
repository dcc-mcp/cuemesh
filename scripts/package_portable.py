"""Produce a minimal local preview from a verified Windows distribution archive."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import struct
import tempfile
import zipfile

from package_distribution import digest, verify_build_paths, verify_windows_crt, write_checksum


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--output", type=Path, default=Path("dist"))
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.revision):
        raise SystemExit("Expected exact Git revision")
    version = Path("version.txt").read_text().strip()
    archive = args.archive
    if archive.name != f"cuemesh-v{version}-windows-x86_64.zip":
        raise SystemExit("Wrong target or version")
    checksum = archive.with_name(archive.name + ".sha256").read_text().split()[0]
    if digest(archive) != checksum:
        raise SystemExit("Distribution digest mismatch")
    with zipfile.ZipFile(archive) as package:
        files = {name: package.read(name) for name in ("cuemesh.exe", "LICENSE", "release.json")}
    exe = files["cuemesh.exe"]
    offset = struct.unpack_from("<I", exe, 0x3C)[0]
    if struct.unpack_from("<H", exe, offset + 4)[0] != 0x8664:
        raise SystemExit("Expected AMD64")
    if json.loads(files["release.json"]) != dict(binary="cuemesh.exe", sha256=hashlib.sha256(exe).hexdigest()):
        raise SystemExit("Executable digest mismatch")
    with tempfile.TemporaryDirectory() as scratch:
        path = Path(scratch) / "cuemesh.exe"
        path.write_bytes(exe)
        verify_build_paths(path)
        verify_windows_crt(path)
    files["BUILD.txt"] = f"CueMesh {version} portable preview\nWindows x86_64 MSVC release\nSource {args.revision}\n".encode()
    files["manifests/cuemesh.yaml"] = b"apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: portable }\nagents: []\n"
    for name in ("Start-CueMesh.ps1", "START-HERE.md"):
        files[name] = (Path(__file__).parent / "portable-windows" / name).read_bytes()
    for name in ("echo.json", "gateway.json", "trust.json"):
        files["examples/" + name] = (Path("examples/service-package") / name).read_bytes()
    if hashlib.sha256(files["examples/echo.json"]).hexdigest() != json.loads(files["examples/trust.json"])["pins"][0]["sha256"]:
        raise SystemExit("Sample pin mismatch")
    registry = json.loads(Path("examples/gateway/desktop.json").read_bytes())
    assert len(registry["apps"]) == 1 and registry["apps"][0]["key_sha256"] == "0" * 64
    for c in registry["connections"]:
        if c["protocol"] == "github":
            continue
        c["aliases"] = []
        c["secret_ref"] = "env:" + {"magpie-primary": "PREVIEW_MAGPIE", "multica-cloud": "PREVIEW_MULTICA_CLOUD",
                                     "multica-lan": "PREVIEW_MULTICA_LAN"}[c["id"]]
    for b in registry["apps"][0]["bindings"]:
        b["capabilities"] = [op for op in b["capabilities"] if op in ("models.list", "work.get", "github.pulls.list")]
    files["examples/directory.json"] = (json.dumps(registry, indent=2) + "\n").encode()
    args.output.mkdir(parents=True, exist_ok=True)
    output = args.output / f"cuemesh-v{version}-preview.{args.revision[:10]}-windows-x86_64.zip"
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as package:
        for name, raw in sorted(files.items()):
            package.writestr(name, raw)
    with zipfile.ZipFile(output) as package:
        assert package.testzip() is None and set(package.namelist()) == set(files)
    write_checksum(output)
    print(output, digest(output))


if __name__ == "__main__":
    main()
