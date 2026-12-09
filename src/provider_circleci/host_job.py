"""Start one native Gitea Runner on an authenticated CircleCI host."""
from __future__ import annotations

import argparse
from contextlib import nullcontext
import os
from pathlib import Path
import subprocess
import tempfile

from runnermeld_provider_base.host_bundle import host_target
from runnermeld_provider_base.hosted_runtime import private_unix_runtime, private_windows_runtime

from .native_host import decode_grant, host_identity, run_one_shot
from .shapes import SHAPES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("archive", "runner"):
        parser.add_argument(f"--{argument}", required=True, type=Path)
        parser.add_argument(f"--{argument}-sha256", required=True)
    parser.add_argument("--spec", choices=SHAPES, required=True)
    parser.add_argument("--account")
    parser.add_argument("--windows-root", type=Path)
    args = parser.parse_args()
    try:
        target = SHAPES[args.spec][:2]
        if host_target() != target:
            raise ValueError("Unexpected host architecture")
        identity = host_identity(os.environ, args.spec)
        grant = os.environ.pop("RM_HOST_BOOTSTRAP")
        decode_grant(grant, identity)
        if target[0] == "windows":
            if args.windows_root is None or args.account is not None:
                raise ValueError("Expected a private Windows host")
            allowed = {"PATH", "SYSTEMROOT", "WINDIR", "SYSTEMDRIVE", "PROGRAMDATA",
                       "PROGRAMFILES", "COMSPEC", "PATHEXT", "RM_WINDOWS_REGISTER_NO_PROFILE"}
            system = {key: value for key, value in os.environ.items() if key.upper() in allowed}
            directory = nullcontext(args.windows_root)
        else:
            if not args.account or args.windows_root is not None:
                raise ValueError("Expected a dedicated Unix workload account")
            system = {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "en_US.UTF-8" if target[0] == "macos" else "C.UTF-8",
                      "HOME": "/var/root" if target[0] == "macos" else "/root"}
            os.umask(0o077)
            Path(f"/var/tmp/runnermeld-circleci-claim-{identity.workflow}-{identity.job}").mkdir(mode=0o700)
            directory = tempfile.TemporaryDirectory(prefix="runnermeld-circleci-", dir="/var/tmp")
        os.environ.clear()
        os.environ.update(system)
        with directory as root:
            artifacts = (Path(root), args.archive, args.archive_sha256, args.runner, args.runner_sha256)
            if args.windows_root is not None:
                runtime = private_windows_runtime(*artifacts)
            else:
                runtime = private_unix_runtime(*artifacts, args.account, target=target, clean_env=target[0] == "linux")
                os.umask(0o022)
            run_one_shot(runtime, identity, grant, publish=lambda line: print(line, flush=True))
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "RunnerMeld CircleCI host could not start or authenticate\n")


if __name__ == "__main__":
    main()
