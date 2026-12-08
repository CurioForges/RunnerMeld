#!/usr/bin/env python3
"""Check the pinned Linux host artifact and its real supervisor, without Gitea."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from runnermeld_provider_base import host_bundle


# The supervisor invokes <executable> daemon -c <config>. This child emulates
# a short task in flight, but deliberately is not an act_runner or a CI job.
CHILD = '''#!/usr/bin/env python3
from pathlib import Path
import signal
import sys
import time

root = Path(sys.argv[3]).parent
stopping = False

def finish_task(_signum, _frame):
    global stopping
    stopping = True

signal.signal(signal.SIGINT, finish_task)
signal.signal(signal.SIGTERM, finish_task)
(root / "child_ready").touch()
deadline = time.monotonic() + 16
while not stopping:
    if time.monotonic() >= deadline:
        raise SystemExit(4)
    time.sleep(0.02)
time.sleep(0.35)
(root / "child_finished_task").touch()
'''


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def wait_for(check, description: str, *, seconds: float = 8) -> None:
    deadline = time.monotonic() + seconds
    while not check():
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out waiting for {description}")
        time.sleep(0.04)


def probe(archive: Path, expected_hash: str) -> dict:
    require(host_bundle.host_target() == ("linux", "x64"), "P0 probe requires Linux x64")
    with tempfile.TemporaryDirectory(prefix="runnermeld-azure-host-") as scratch:
        root = Path(scratch).resolve()
        bundle = root / "bundle"
        manifest = host_bundle.stage_archive(archive, expected_hash, bundle)
        supervisor = bundle / host_bundle.supervisor_filename("linux")

        def control(action: str, launch: Path) -> str:
            return subprocess.check_output(
                [str(supervisor), action, str(launch)], text=True, timeout=3,
            ).strip()

        fenced = root / "fenced"
        fenced.mkdir()
        control("prepare", fenced)
        control("fence", fenced)
        require(control("inspect", fenced) == "never_started", "missing fence evidence")

        launch = root / "launch"
        launch.mkdir()
        config = launch / "fixture.yaml"
        config.touch()
        child = root / "fixture-runner"
        child.write_text(CHILD, encoding="utf-8")
        child.chmod(0o700)
        control("prepare", launch)

        with subprocess.Popen([str(supervisor), "run", str(launch), str(child), str(config)]) as worker:
            try:
                wait_for(lambda: (launch / "child_ready").is_file(), "child readiness")
                require(control("inspect", launch) == "running", "missing running supervisor evidence")
                control("graceful", launch)
                wait_for(lambda: (launch / "child_finished_task").is_file(), "child task after graceful signal")
                require(worker.wait(timeout=5) == 0, "supervisor did not exit cleanly")
                require(control("inspect", launch) == "exited", "missing supervisor exit evidence")
            finally:
                if worker.poll() is None:
                    # Clean up only the child launched in this private fixture.
                    try:
                        control("force", launch)
                        worker.wait(timeout=18)
                    except (OSError, subprocess.SubprocessError):
                        worker.kill()
                        worker.wait(timeout=5)

        return {
            "bundle_format": manifest["format"],
            "bundle_sha256": expected_hash,
            "bundle_environment_profile": manifest.get("environment"),
            "target": "linux-x64",
            "fenced_launch": "never_started",
            "graceful_after_owned_child_completed": "exited",
            "child_kind": "synthetic",
            "azure_run_id": os.environ.get("BUILD_BUILDID"),
            "azure_job_id": os.environ.get("SYSTEM_JOBID"),
        }


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--archive", type=Path, required=True)
    cli.add_argument("--sha256", required=True, help="digest pinned independently of the download")
    args = cli.parse_args()
    try:
        print(json.dumps(probe(args.archive, args.sha256), sort_keys=True))
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        cli.exit(1, f"Azure host probe failed: {error}\n")


if __name__ == "__main__":
    main()
