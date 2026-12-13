"""Build the pinned upstream act_runner with a native one-shot claim deadline."""

import argparse
from hashlib import file_digest
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile
from urllib.request import urlopen

REVISION = "8920c4a170603dc8f23e9e0d4ba0a9de13cd5f94"
UPSTREAM = "https://gitea.com/gitea/act_runner.git"
VERSION = "v0.2.13-runnermeld"
GO_VERSION = "1.24.13"
GO_HASHES = {
    "darwin-arm64.tar.gz": "f282d882c3353485e2fc6c634606d85caf36e855167d59b996dbeae19fa7629a",
    "linux-amd64.tar.gz": "1fc94b57134d51669c72173ad5d49fd62afb0f1db9bf3f798fd98ee423f8d730",
    "linux-arm64.tar.gz": "74d97be1cc3a474129590c67ebf748a96e72d9f3a2b6fef3ed3275de591d49b3",
    "windows-amd64.zip": "40b16bc8f00540a2cb02dff4de72b73e966fdd8d65f95e33d8e4080b48a2459a",
}


def native_go(work):
    os_name = platform.system().lower()
    arch = {"AMD64": "amd64", "X86_64": "amd64", "ARM64": "arm64", "AARCH64": "arm64"}[platform.machine().upper()]
    suffix = "zip" if os_name == "windows" else "tar.gz"
    target = f"{os_name}-{arch}.{suffix}"
    archive = work / f"go{GO_VERSION}.{target}"
    digest = GO_HASHES[target]
    with urlopen(f"https://go.dev/dl/{archive.name}", timeout=60) as response, archive.open("wb") as output:
        shutil.copyfileobj(response, output)
    with archive.open("rb") as stream:
        if file_digest(stream, "sha256").hexdigest() != digest:
            raise ValueError("Go toolchain checksum mismatch")
    shutil.unpack_archive(archive, work)
    return work / "go" / "bin" / ("go.exe" if os_name == "windows" else "go")


def build(output, source, go):
    patch = Path(__file__).resolve().with_name("runner-idle.patch")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="native-runner-", dir=output.parent) as temp:
        work = Path(temp)
        compiler = go or native_go(work)
        tree = work / "source"
        tree.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=tree, check=True)
        subprocess.run(["git", "-c", "credential.helper=", "fetch", "-q", "--no-tags", "--depth=1", source, REVISION], cwd=tree, check=True)
        revision = subprocess.check_output(["git", "rev-parse", "FETCH_HEAD"], cwd=tree, text=True).strip()
        if revision != REVISION:
            raise ValueError("Upstream Runner revision mismatch")
        subprocess.run(["git", "-c", "core.autocrlf=false", "checkout", "-q", "--detach", revision], cwd=tree, check=True)
        subprocess.run(["git", "apply", "-"], cwd=tree, check=True,
                       input=patch.read_text(encoding="utf-8").encode())
        exe = work / output.name
        version = f"gitea.com/gitea/act_runner/internal/pkg/ver.version={VERSION}"
        env = {**os.environ, "CGO_ENABLED":"0", "GOTOOLCHAIN":"local"}
        subprocess.run([str(compiler), "build", "-trimpath", "-ldflags", f"-s -w -X {version}",
                        "-o", str(exe), "."], cwd=tree, env=env, check=True)
        marker = subprocess.check_output([str(exe), "--version"], text=True)
        if VERSION not in marker.split():
            raise ValueError("Built Runner version marker mismatch")
        exe.replace(output)
    with output.open("rb") as stream:
        print(file_digest(stream, "sha256").hexdigest())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--source", default=UPSTREAM, help="Pinned upstream Git object source")
    parser.add_argument("--go", type=Path, help="Use an already verified Go executable")
    args = parser.parse_args()
    build(args.output.resolve(), args.source, args.go.resolve() if args.go else None)
