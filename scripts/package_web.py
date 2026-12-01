"""Archive the exact Web Chat bundle embedded by the native and container builds."""
import zipfile
from pathlib import Path

from package_distribution import write_checksum
from verify_distribution_web import verify_branding


def main():
    bundle = Path("web/chat/dist")
    files = sorted(path for path in bundle.rglob("*") if path.is_file())
    if not (bundle / "index.html").is_file() or not list(bundle.glob("assets/*.js")):
        raise SystemExit("Build the Web Chat bundle first")
    verify_branding(bundle)
    version = Path("version.txt").read_text(encoding="ascii").strip()
    archive = Path("dist") / f"cuemesh-v{version}-web-chat.zip"
    archive.parent.mkdir(exist_ok=True)
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as output:
        for path in files:
            output.write(path, path.relative_to(bundle))
        output.write("LICENSE")
    with zipfile.ZipFile(archive) as output:
        assert output.testzip() is None
        for path in files:
            assert output.read(path.relative_to(bundle).as_posix()) == path.read_bytes(), path
    write_checksum(archive)
    print(archive)


if __name__ == "__main__":
    main()
