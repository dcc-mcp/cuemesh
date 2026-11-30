"""Package and smoke-test the shipped CueMesh executable, not the build tree."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
import zipfile


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=("windows-x86_64", "linux-x86_64", "macos-aarch64"))
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args()
    system = {"win32": "windows", "linux": "linux", "darwin": "macos"}[sys.platform]
    machine = {"amd64": "x86_64", "x86_64": "x86_64", "arm64": "aarch64", "aarch64": "aarch64"}[platform.machine().lower()]
    if args.target != f"{system}-{machine}":
        raise SystemExit("Package smoke must run on the native target")
    version = Path("version.txt").read_text(encoding="ascii").strip()
    expected = json.loads(Path(".release-please-manifest.json").read_text(encoding="utf-8"))["."]
    if version != expected:
        raise SystemExit("version.txt and Release Please manifest disagree")
    manifest = Path("Cargo.toml").read_text(encoding="utf-8")
    lock = Path("Cargo.lock").read_text(encoding="utf-8")
    workspace = tomllib.loads(manifest)["workspace"]
    members = {tomllib.loads((Path(member) / "Cargo.toml").read_text(encoding="utf-8"))["package"]["name"]
               for member in workspace["members"]}
    versions = {package["name"]: package["version"] for package in tomllib.loads(lock)["package"]
                if package["name"] in members and "source" not in package}
    marker = "# x-release-please-version"
    if (workspace["package"]["version"] != version or versions != dict.fromkeys(members, version)
            or manifest.count(marker) != 1 or lock.count(marker) != len(members)):
        raise SystemExit("Cargo workspace versions or Release Please markers disagree")
    binary_name = "cuemesh.exe" if system == "windows" else "cuemesh"
    source = args.binary or Path("target/distribution/release") / binary_name
    output = Path("dist")
    output.mkdir(exist_ok=True)
    stem = f"cuemesh-v{version}-{args.target}"
    windows = system == "windows"
    archive = output / f"{stem}{'.zip' if windows else '.tar.gz'}"
    with tempfile.TemporaryDirectory(prefix="cuemesh-distribution-") as work:
        root = Path(work)
        staged = root / "package"
        staged.mkdir()
        shutil.copy2(source, staged / binary_name)
        shutil.copy2("LICENSE", staged / "LICENSE")
        shutil.copytree("examples/cuemesh", staged / "examples")
        (staged / "release.json").write_text(json.dumps({
            "binary": binary_name, "sha256": digest(staged / binary_name),
        }) + "\n", encoding="utf-8")
        unpacked = root / "download"
        if windows:
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as z:
                for entry in sorted(staged.rglob("*")):
                    if entry.is_file():
                        z.write(entry, entry.relative_to(staged))
            with zipfile.ZipFile(archive) as z:
                z.extractall(unpacked)
        else:
            with tarfile.open(archive, "w:gz") as tar:
                for entry in sorted(staged.iterdir()):
                    tar.add(entry, arcname=entry.name)
            with tarfile.open(archive) as tar:
                tar.extractall(unpacked, filter="data")
        exe = unpacked / binary_name
        env = {k: v for k, v in os.environ.items() if not k.startswith("CUEMESH_")}
        env["CUEMESH_HOME"] = str(root / "home")

        def cli(*argv):
            return subprocess.check_output([exe, *argv], cwd=unpacked, env=env,
                                           text=True, timeout=30).strip()

        if cli("--version") != f"cuemesh {version}":
            raise SystemExit("The shipped binary does not match the release version")
        cli("check", "--dir", "examples")
        if json.loads(cli("update", "check", "--manifest", "release.json"))["verified"] is not True:
            raise SystemExit("The shipped binary failed its release manifest check")
        endpoint = Path(env["CUEMESH_HOME"]) / "run" / "cuemesh.endpoint.json"
        with subprocess.Popen(
            [exe, "serve", "--mode", "local", "--dir", "examples", "--bind", "127.0.0.1:0"],
            cwd=unpacked, env=env, stdin=subprocess.DEVNULL,
        ) as service:
            try:
                deadline = time.monotonic() + 15
                while not endpoint.is_file() and service.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.1)
                if not endpoint.is_file():
                    raise SystemExit("The extracted package did not start a fresh local listener")
                agents = json.loads(cli("agents", "list"))
                if not agents.get("agents"):
                    raise SystemExit("The extracted package did not list local example agents")
            finally:
                if service.poll() is None:
                    service.terminate()
                service.wait(timeout=10)
    sidecar = archive.with_name(archive.name + ".sha256")
    sidecar.write_text(f"{digest(archive)}  {archive.name}\n", encoding="ascii", newline="\n")
    print(archive)


if __name__ == "__main__":
    main()
