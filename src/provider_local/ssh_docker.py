"""OpenSSH transport for the common one-shot host runtime on a Docker node."""
from __future__ import annotations

import json
import os
import shlex
import subprocess

from runnermeld_provider_base.host_runtime import FLAGS


class SshDockerRuntime:
    def __init__(self, host: str, root: str, resource_id: str, image: str, digest: str):
        self.host = host
        self.root = root
        self.slot = resource_id
        self.image = image
        self.digest = digest

    def _command(self, action, *extra):
        root = self.root
        # OpenSSH passes one command string to the remote POSIX shell. Keep all
        # arguments quoted; registration payload is sent over stdin, never argv.
        command = shlex.join([
            "python3", f"{root}/host_runtime.py", "--work", f"{root}/work/{self.slot}",
            "--witness", f"{root}/control/{self.slot}", "--supervisor", f"{root}/runnermeld-local-supervisor",
            "--runner", f"{root}/act_runner", "--runner-sha256", self.digest,
            "--docker-image", self.image, action, *extra,
        ])
        return ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
                "-o", "ConnectTimeout=8", "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2",
                "--", self.host, command]

    def _call(self, action, payload=None, timeout=20):
        return subprocess.run(
            self._command(action), input=json.dumps(payload) if payload is not None else "",
            capture_output=True, encoding="utf-8", timeout=timeout, check=True, creationflags=FLAGS,
        ).stdout.strip()

    def register(self, target, token):
        self._call("register", {"target": target, "registration_token": token}, timeout=75)

    def identity(self, target):
        return json.loads(self._call("identity", target))

    def cleanup_identity(self):
        self._call("cleanup")

    def control(self, action):
        return self._call(action)

    def spawn(self, os_name, arch):
        return subprocess.Popen(
            self._command("spawn", "--os", os_name, "--arch", arch), stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=FLAGS,
            start_new_session=os.name != "nt",
        )
