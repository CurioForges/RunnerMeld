"""Pack an on-architecture CNB native host, Runner and preinstalled Python deps.

Run on Linux with the same Python major/minor as the CNB image. The supplied
dependency directory is a pip --target install from trusted locked wheels.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from runnermeld_provider_base import host_bundle
from runnermeld_provider_base.host_runtime import verified_runner

SOURCES = ("provider_cnb", "runnermeld_provider_base")
RUNNER_LICENSE = "lib/act_runner-LICENSE.txt"
CORE_FILES = ("host.zip", "native-runner", "manifest.json", RUNNER_LICENSE)


def build(bundle: Path, runner: Path, runner_hash: str, deps: Path, output: Path):
    target = host_bundle.host_target()
    if target[0] != "linux" or sys.version_info[:2] != (3, 12):
        raise ValueError("Build CNB artifacts natively on Linux using Python 3.12")
    runner = verified_runner(runner, runner_hash)
    with TemporaryDirectory() as temp:
        host_bundle.stage_archive(bundle, host_bundle.sha256(bundle), Path(temp) / "native")
    manifest = {"arch": target[1], "host_sha256": host_bundle.sha256(bundle), "runner_sha256": runner_hash}
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        staged = Path(temp) / output.name
        seen = set(CORE_FILES)
        with ZipFile(staged, "w", ZIP_DEFLATED) as artifact:
            artifact.write(bundle, "host.zip")
            artifact.write(runner, "native-runner")
            artifact.write(Path(__file__).with_name("act-runner-LICENSE.txt"), RUNNER_LICENSE)
            artifact.writestr("manifest.json", json.dumps(manifest))
            for root, packages in ((deps, None), (ROOT / "src", SOURCES)):
                paths = (root,) if packages is None else [root / name for name in packages]
                for directory in paths:
                    for file in sorted(directory.rglob("*")):
                        if not file.is_file():
                            continue
                        relative = file.relative_to(root)
                        if (file.is_symlink() or "__pycache__" in relative.parts or file.suffix == ".pyc"
                            or relative.parts[0] == "bin" or (packages is not None and file.suffix != ".py")):
                            continue
                        name = "lib/" + relative.as_posix()
                        if name in seen:
                            raise ValueError("Duplicate path in CNB host artifact")
                        seen.add(name)
                        artifact.write(file, name)
        staged.replace(output)
    return host_bundle.sha256(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host-archive", type=Path, required=True)
    parser.add_argument("--runner", type=Path, required=True)
    parser.add_argument("--runner-sha256", required=True)
    parser.add_argument("--deps", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(build(args.host_archive, args.runner, args.runner_sha256, args.deps, args.output))
