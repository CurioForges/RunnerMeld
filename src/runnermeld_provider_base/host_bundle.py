"""Verify an extracted portable RunnerMeld host artifact (no Atelier SDK)."""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import re
import shutil
import tempfile
from zipfile import BadZipFile, ZipFile
from pathlib import Path


def host_target():
    os_name = {"Windows": "windows", "Linux": "linux", "Darwin": "macos"}.get(platform.system())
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


def payload_files(os_name):
    return {"LICENSE", "runner_environment.py", "host_bundle.py", "host_runtime.py", "runner.py", supervisor_filename(os_name)}


def verify(directory: Path) -> dict:
    os_name, arch = host_target()
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("format") != 2 or (manifest.get("os"), manifest.get("arch")) != (os_name, arch):
        raise ValueError("host artifact manifest format or target does not match")
    expected = payload_files(os_name)
    files = manifest.get("sha256")
    if not isinstance(files, dict) or set(files) != expected:
        raise ValueError("host artifact manifest has unexpected files")
    for name, digest in files.items():
        file = directory / name
        if file.is_symlink() or not file.is_file() or sha256(file) != digest:
            raise ValueError(f"host artifact checksum mismatch: {name}")
    return manifest


def stage_archive(archive: Path, expected_hash: str, destination: Path) -> dict:
    """Install a digest-pinned transport artifact into a new host directory."""
    if not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
        raise ValueError("a trusted SHA-256 digest is required")
    if destination.exists() or destination.is_symlink():
        raise ValueError("host artifact destination already exists")
    os_name, _ = host_target()
    expected = payload_files(os_name) | {"manifest.json"}
    with tempfile.TemporaryDirectory(dir=destination.parent) as temporary:
        work = Path(temporary)
        snapshot = work / "archive.zip"
        shutil.copyfile(archive, snapshot)
        if sha256(snapshot) != expected_hash:
            raise ValueError("host archive digest does not match")
        staging = work / "payload"
        staging.mkdir()
        with ZipFile(snapshot) as bundle:
            members = bundle.infolist()
            if len(members) != len(expected) or {m.filename for m in members} != expected:
                raise ValueError("host archive has unexpected or duplicate files")
            if sum(m.file_size for m in members) > 32 * 1024 * 1024:
                raise ValueError("host archive exceeds the unpacked size limit")
            for member in members:
                with bundle.open(member) as source, (staging / member.filename).open("xb") as out:
                    shutil.copyfileobj(source, out)
        manifest = verify(staging)
        if os_name != "windows":
            (staging / supervisor_filename(os_name)).chmod(0o755)
        staging.rename(destination)
        return manifest


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("directory", type=Path, nargs="?", default=Path(__file__).resolve().parent)
    cli.add_argument("--archive", type=Path)
    cli.add_argument("--sha256")
    args = cli.parse_args()
    if (args.archive is None) != (args.sha256 is None):
        cli.error("--archive and --sha256 must be supplied together")
    try:
        print(json.dumps(stage_archive(args.archive, args.sha256, args.directory)
                         if args.archive else verify(args.directory), sort_keys=True))
    except (ValueError, OSError, AttributeError, BadZipFile) as error:
        cli.exit(1, f"{error}\n")
