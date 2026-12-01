"""Build the release executable without embedding build-machine paths."""
import argparse
import os
from pathlib import Path
import subprocess


def distribution_environment():
    env = os.environ.copy()
    # Cargo's encoded form preserves paths containing spaces on all hosts.
    encoded = env.get("CARGO_ENCODED_RUSTFLAGS")
    if encoded is None:
        flags = env.get("RUSTFLAGS", "").split()
    else:
        flags = encoded.split("\x1f") if encoded else []
    roots = {
        Path.home(): "/build/home",
        Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo")).resolve(): "/build/cargo",
        Path.cwd().resolve(): "/build/cuemesh",
    }
    for source, target in sorted(roots.items(), key=lambda item: len(str(item[0]))):
        for spelling in dict.fromkeys((str(source), source.as_posix())):
            flags.append(f"--remap-path-prefix={spelling}={target}")
    env.pop("RUSTFLAGS", None)
    env["CARGO_ENCODED_RUSTFLAGS"] = "\x1f".join(flags)
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo", nargs="+", default=["vx", "cargo"],
                        help="Cargo command prefix, for example rustup run TOOLCHAIN cargo")
    parser.add_argument("--target-dir", default="target/distribution")
    args = parser.parse_args()
    subprocess.run(args.cargo + [
        "build", "--locked", "--release", "--bin", "cuemesh", "--features", "web-chat",
        "--target-dir", args.target_dir,
    ], env=distribution_environment(), check=True)


if __name__ == "__main__":
    main()
