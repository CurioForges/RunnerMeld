"""Native one-shot Runner execution on the target host; standard library only."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path
if __package__:
    from . import host_bundle, runner_environment
    from .runner import endpoint, parameters
else:  # also the standalone entry point in the native artifact
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import host_bundle
    import runner_environment
    from runner import endpoint, parameters


FLAGS = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0


class HostRuntime:
    def __init__(self, work: Path, witness: Path, supervisor: Path, runner: Path | None = None, *, docker_image: str | None = None):
        if docker_image and (os.name != "posix" or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_./:@-]{0,254}", docker_image)):
            raise ValueError("invalid Docker job image")
        self.docker_image = docker_image
        self.work = work.resolve()
        self.witness = witness.resolve()
        self.cfg = self.work / "config.yaml"
        self.helper = supervisor.resolve(strict=True)
        self.runner = runner.resolve(strict=True) if runner is not None else None

    def control(self, action: str) -> str:
        return subprocess.run(
            [str(self.helper), action, str(self.witness)], stdin=subprocess.DEVNULL,
            capture_output=True, text=True, timeout=10, check=True, creationflags=FLAGS,
        ).stdout.strip()

    def register(self, target: dict, token: str) -> None:
        target = parameters(target)
        if self.runner is None:
            raise ValueError("missing Runner binary")
        self.work.mkdir(parents=True, exist_ok=True)
        executor = f"docker://{self.docker_image}" if self.docker_image else "host"
        labels = [f"{label.split(':', 1)[0]}:{executor}" for label in target["labels"]]
        self.cfg.write_text(
            "log:\n  level: info\nrunner:\n  file: .runner\n  capacity: 1\n"
            "  fetch_interval: 10s\n  fetch_timeout: 15s\n  shutdown_timeout: 10800s\n  labels:\n"
            + "".join(f'    - "{label}"\n' for label in labels)
            + "cache:\n  enabled: false\n",
            encoding="utf-8",
        )
        # Do not preserve native registration output: it may contain credentials.
        args = ["register", "--no-interactive", "--ephemeral",
                "--instance", target["url"], "--token", token, "--name", target["name"],
                "--labels", ",".join(labels), "-c", str(self.cfg)]
        options = dict(cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                       timeout=60, check=True, creationflags=FLAGS)
        if os.name == "nt" and os.environ.get("RM_WINDOWS_EXEC_CREDENTIAL_FILE"):
            action = ("register-no-profile" if os.environ.get("RM_WINDOWS_REGISTER_NO_PROFILE") == "1"
                      else "register")
            completed = subprocess.run([str(self.helper), action, str(self.runner)],
                                       input=json.dumps(args).encode(),
                                       **{**options, "stdout": subprocess.PIPE})
            for line in completed.stdout.splitlines():
                if re.fullmatch(rb"RunnerMeld startup phase=register_(?:spawn|child_wait) elapsed_ms=[0-9]+", line):
                    print(line.decode("ascii"), flush=True)
        else:
            subprocess.run([str(self.runner), *args], stdin=subprocess.DEVNULL, **options)

    def identity(self, target: dict) -> int | None:
        try:
            doc = json.loads((self.work / ".runner").read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            return None
        if not isinstance(doc, dict):
            raise ValueError("invalid Runner identity")
        rid = doc.get("id")
        if type(rid) is not int or rid <= 0 or doc.get("name") != target["name"] or endpoint(doc.get("address", "")) != target["url"]:
            raise ValueError("Runner identity conflict")
        return rid

    def cleanup_identity(self) -> None:
        (self.work / ".runner").unlink(missing_ok=True)

    def spawn(self, os_name: str, arch: str) -> subprocess.Popen:
        if self.runner is None:
            raise ValueError("missing Runner binary")
        if self.docker_image:
            return self._spawn_daemon(os.environ.copy())

        preparation = subprocess.run(
            [sys.executable, str(Path(runner_environment.__file__).resolve()), "prepare",
             os_name, arch, str(self.work / "environment")],
            cwd=self.work, stdin=subprocess.DEVNULL, capture_output=True, text=True,
            timeout=240, check=True, creationflags=FLAGS,
        )
        env_spec = json.loads(preparation.stdout)
        env = {**os.environ, "PATH": env_spec["path"], "RUNNERMELD_ENVIRONMENT": env_spec["profile"]}
        if env_spec.get("pythonpath"):
            env["PYTHONPATH"] = env_spec["pythonpath"]
        return self._spawn_daemon(env)

    def _spawn_daemon(self, env: dict) -> subprocess.Popen:
        # A persistent file, not an inherited pipe that breaks on Provider restart.
        with (self.work / "daemon.log").open("ab") as log:
            return subprocess.Popen(
                [str(self.helper), "run", str(self.witness), str(self.runner), str(self.cfg)],
                cwd=self.work, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                env=env, creationflags=FLAGS, start_new_session=(os.name != "nt"),
            )


# The verified reference binary. Local may explicitly select another trusted binary.
RUNNER_VERSION = "0.2.13"


def verified_runner(path: Path, digest: str, *, expected_version: str | None = RUNNER_VERSION) -> Path:
    runner = path.resolve(strict=True)
    if not re.fullmatch(r"[0-9a-f]{64}", digest) or host_bundle.sha256(runner) != digest:
        raise ValueError("Runner artifact checksum mismatch")
    version = subprocess.check_output([str(runner), "--version"], text=True, timeout=10,
                                      creationflags=FLAGS)
    if expected_version and not re.search(rf"\bv?{re.escape(expected_version)}\b", version):
        raise ValueError("Runner version does not match the host specification")
    return runner


def native_fact(output: str) -> tuple[str, str | None]:
    if output in {"exited", "never_started", "running"}:
        return output, None
    if output.startswith("runner_graceful"):
        return "stopping", output
    return "unknown", None


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--work", type=Path, required=True)
    cli.add_argument("--witness", type=Path, required=True)
    cli.add_argument("--supervisor", type=Path)
    cli.add_argument("--runner", type=Path)
    cli.add_argument("--runner-sha256")
    cli.add_argument("--docker-image")
    cli.add_argument("action", choices=["register", "identity", "prepare", "spawn", "inspect",
                                       "fence", "graceful", "force", "cleanup"])
    cli.add_argument("--os")
    cli.add_argument("--arch")
    args = cli.parse_args()
    try:
        os_name, _ = host_bundle.host_target()
        runner = None
        if args.action in {"register", "spawn"}:
            if args.runner is None or not args.runner_sha256:
                cli.error("register and spawn require --runner and a trusted --runner-sha256")
            runner = verified_runner(args.runner, args.runner_sha256,
                                     expected_version=None if args.docker_image else RUNNER_VERSION)
        default_supervisor = Path(__file__).resolve().with_name(host_bundle.supervisor_filename(os_name))
        host = HostRuntime(args.work, args.witness, args.supervisor or default_supervisor, runner,
                           docker_image=args.docker_image)
        if args.action == "register":
            payload = json.load(sys.stdin)
            host.register(payload["target"], payload["registration_token"])
        elif args.action == "identity":
            print(json.dumps(host.identity(parameters(json.load(sys.stdin)))))
        elif args.action == "spawn":
            if (args.os, args.arch) != host_bundle.host_target():
                cli.error("spawn requires the actual host --os and --arch")
            return host.spawn(args.os, args.arch).wait()
        elif args.action == "cleanup":
            host.cleanup_identity()
        else:
            print(host.control(args.action))
    except (OSError, ValueError, AttributeError, KeyError, TypeError, subprocess.SubprocessError):
        # A subprocess or parsed input error can contain registration credentials.
        cli.exit(1, f"host {args.action} failed\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
