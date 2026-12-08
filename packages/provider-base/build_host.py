"""Build the native-tool host archive, separate from the Python wheel."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import tomllib
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

PROJECT = Path(__file__).resolve().parent
REPO = PROJECT.parents[1]
sys.path.insert(0, str(REPO / "src"))

from runnermeld_provider_base import host_bundle, host_runtime, runner, runner_environment


def build(output: Path, target_dir: Path, offline: bool) -> Path:
    os_name, arch = host_bundle.host_target()
    rustc = subprocess.check_output(["rustc", "-vV"], text=True)
    target = next(line.removeprefix("host: ") for line in rustc.splitlines() if line.startswith("host: "))
    rust_arch = {"x64": "x86_64", "arm64": "aarch64"}[arch]
    rust_os = "darwin" if os_name == "macos" else os_name
    if target.split("-", 1)[0] != rust_arch or rust_os not in target.split("-"):
        raise ValueError(f"Rust host {target} does not match {os_name}/{arch}")
    crate = PROJECT / "supervisor" / "Cargo.toml"
    version = tomllib.loads(crate.read_text(encoding="utf-8"))["package"]["version"]
    subprocess.run(["cargo", "build", "--locked", "--release", "--manifest-path", str(crate),
                    "--target", target, "--target-dir", str(target_dir),
                    *(["--offline"] if offline else [])], check=True)
    supervisor = host_bundle.supervisor_filename(os_name)
    binary = target_dir / target / "release" / supervisor
    with tempfile.TemporaryDirectory() as tmp:
        evidence = subprocess.check_output([str(binary), "inspect", str(Path(tmp).resolve())], text=True)
        if evidence.strip() != "unverified":
            raise RuntimeError("native supervisor smoke test disagrees with the contract")

    sources = {
        "LICENSE": REPO / "LICENSE",
        "runner_environment.py": Path(runner_environment.__file__),
        "host_bundle.py": Path(host_bundle.__file__),
        "host_runtime.py": Path(host_runtime.__file__),
        "runner.py": Path(runner.__file__),
        supervisor: binary,
    }
    manifest = {
        "format": 2, "runner_version": host_runtime.RUNNER_VERSION, "environment": runner_environment.PROFILE,
        "supervisor_version": version, "os": os_name, "arch": arch, "rust_target": target,
        "sha256": {name: host_bundle.sha256(path) for name, path in sources.items()},
    }
    output.mkdir(parents=True, exist_ok=True)
    artifact = output / f"runnermeld-host-{version}-{os_name}-{arch}.zip"
    def put(zipped, name, content, executable=False):
        entry = ZipInfo(name)
        entry.create_system = 3
        entry.external_attr = (0o100755 if executable else 0o100644) << 16
        zipped.writestr(entry, content, compress_type=ZIP_DEFLATED)

    # Write beside the final file; a failed build must not leave a partial ZIP.
    with tempfile.TemporaryDirectory(dir=output) as tmp:
        staged = Path(tmp) / artifact.name
        with ZipFile(staged, "w") as zipped:
            put(zipped, "manifest.json", (json.dumps(manifest, sort_keys=True) + "\n").encode())
            for name, path in sorted(sources.items()):
                put(zipped, name, path.read_bytes(), executable=(name == supervisor))
        digest = host_bundle.sha256(staged)
        sidecar = artifact.with_suffix(".zip.sha256")
        staged_sidecar = staged.with_suffix(".zip.sha256")
        staged_sidecar.write_text(f"{digest}  {artifact.name}\n", encoding="ascii", newline="\n")
        staged.replace(artifact)
        staged_sidecar.replace(sidecar)
    return artifact


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_directory", type=Path)
    parser.add_argument("--target-dir", type=Path, default=REPO / ".runtime" / "provider-host-target")
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    print(build(args.output_directory.resolve(), args.target_dir.resolve(), args.offline))
