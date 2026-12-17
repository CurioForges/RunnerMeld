"""Build the independent wheel from the repository's single source tree."""
from __future__ import annotations

import argparse
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_directory", type=Path)
    opts = parser.parse_args()
    project = Path(__file__).resolve().parent
    repo = project.parents[1]

    with TemporaryDirectory(prefix="runnermeld-provider-base-") as tmp:
        stage = Path(tmp)
        shutil.copy2(project / "pyproject.toml", stage)
        shutil.copy2(repo / "LICENSE", stage)
        shutil.copytree(repo / "src/runnermeld_provider_base",
                        stage / "src/runnermeld_provider_base",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        shutil.copy2(repo / "docs/cluster-provider-v1.json", stage / "src/runnermeld_provider_base")
        # Use the preinstalled, repository-compatible setuptools and wheel.
        subprocess.run(
            [sys.executable, "-m", "pip", "wheel", "--no-index", "--no-deps", "--no-build-isolation",
             "--wheel-dir", str(opts.output_directory.resolve()), str(stage)],
            check=True,
        )


if __name__ == "__main__":
    main()
