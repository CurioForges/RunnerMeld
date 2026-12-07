"""Verify an extracted portable RunnerMeld host artifact (no Atelier SDK)."""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
from pathlib import Path


def host_target():
    os_name = {"Windows": "windows", "Linux": "linux"}.get(platform.system())
    arch = {"amd64": "x64", "x86_64": "x64", "arm64": "arm64", "aarch64": "arm64"}.get(
        platform.machine().lower()
    )
    if not os_name or not arch:
        raise ValueError("no native supervisor artifact for this host")
    return os_name, arch


def sha256(path):
    with path.open("rb") as stream:
        digest = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
        return digest.hexdigest()


def supervisor_filename(os_name):
    return "runnermeld-local-supervisor" + (".exe" if os_name == "windows" else "")


def verify(directory: Path) -> dict:
    os_name, arch = host_target()
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("format") != 1 or (manifest.get("os"), manifest.get("arch")) != (os_name, arch):
        raise ValueError("host artifact manifest format or target does not match")
    expected = {"LICENSE", "runner_environment.py", "host_bundle.py", supervisor_filename(os_name)}
    files = manifest.get("sha256")
    if not isinstance(files, dict) or set(files) != expected:
        raise ValueError("host artifact manifest has unexpected files")
    for name, digest in files.items():
        file = directory / name
        if file.is_symlink() or not file.is_file() or sha256(file) != digest:
            raise ValueError(f"host artifact checksum mismatch: {name}")
    return manifest


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path, nargs="?", default=Path(__file__).resolve().parent)
    args = cli.parse_args()
    try:
        print(json.dumps(verify(args.directory), sort_keys=True))
    except (ValueError, OSError, AttributeError) as error:
        cli.exit(1, f"{error}\n")
