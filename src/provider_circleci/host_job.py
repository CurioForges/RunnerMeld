"""CircleCI ARM64 macOS job using the existing hosted Runner and native OIDC."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import tempfile
from time import monotonic
from urllib.error import HTTPError
from urllib.request import Request, build_opener

from runnermeld_provider_base.host_control import read, sign
from runnermeld_provider_base.hosted_runtime import HostedRunner, private_unix_runtime, serve_hosted_runner
from runnermeld_provider_base.runner import NoRedirect

from .session import HostIdentity, HostChannelUnavailable, _registration_token, _target
from .state import validate_callback_url


def host_identity(env):
    if env["RM_SOURCE_REVISION"] != env["CIRCLE_SHA1"]:
        raise ValueError("CircleCI checked out a different host revision")
    return HostIdentity(env["RM_PIPELINE_ID"], env["CIRCLE_WORKFLOW_ID"],
                        int(env["CIRCLE_BUILD_NUM"]), env["CIRCLE_SHA1"],
                        env["RM_RESOURCE_ID"], env["RM_OPERATION_ID"])


def ownership_label(resource):
    return "runnermeld-" + resource


class HostApi:
    def __init__(self, url, oidc, identity):
        self.url, self.identity = validate_callback_url(url), identity
        if not oidc or not oidc.isascii() or len(oidc) > 6990:
            raise ValueError("CircleCI did not provide its native job identity")
        self._oidc = oidc
        self._opener = build_opener(NoRedirect())

    def _post(self, body):
        request = Request(self.url, data=json.dumps(body).encode(), method="POST", headers={
            "Content-Type": "application/json", "Authorization": "Bearer " + self._oidc,
        })
        try:
            with self._opener.open(request, timeout=8) as response:
                raw = response.read(8193)
                value = json.loads(raw) if len(raw) <= 8192 else None
        except HTTPError as err:
            err.close()
            if err.code in {400, 401, 403, 405} or 300 <= err.code < 400:
                raise ValueError("CircleCI host callback rejected the request") from None
            raise HostChannelUnavailable() from None
        except (OSError, ValueError):
            raise HostChannelUnavailable() from None
        if not isinstance(value, dict):
            raise HostChannelUnavailable()
        return value

    async def call(self, action, **values):
        return await asyncio.to_thread(self._post, {"resource_id": self.identity.resource, "action": action, **values})

    async def bootstrap(self):
        value = await self.call("bootstrap")
        key = bytes.fromhex(value["key"])
        if len(key) != 32:
            raise ValueError("Invalid host control key")
        return _target(value["target"]), _registration_token(value["registration"]), key

    async def read_command(self):
        return (await self.call("command")).get("frame")

    async def write_fact(self, wire):
        if (await self.call("fact", frame=wire)).get("ok") is not True:
            raise HostChannelUnavailable()


async def serve(api, runtime, *, interval=2):
    timeout = monotonic() + 90
    while monotonic() < timeout:
        try:
            target, token, key = await api.bootstrap()
            break
        except HostChannelUnavailable:
            await asyncio.sleep(interval)
    else:
        raise TimeoutError("CircleCI host did not receive its bootstrap")
    scope = api.identity.scope()
    target["labels"] = [*target["labels"], ownership_label(api.identity.resource)]
    await serve_hosted_runner(
        api, HostedRunner(runtime, target, token), api_error=HostChannelUnavailable, interval=interval,
        decode=lambda wire: read(wire, key, **scope, lane="command"),
        encode=lambda sequence, action, native_id: sign(
            key, **scope, lane="fact", sequence=sequence, action=action, registration_id=native_id),
        finish=lambda action, phase: (action == "fence" and phase == "never_started")
                                    or (action != "register" and phase == "exited"),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("archive", "runner"):
        parser.add_argument(f"--{argument}", required=True, type=Path)
        parser.add_argument(f"--{argument}-sha256", required=True)
    parser.add_argument("--account", required=True)
    parser.add_argument("--native-context", action="store_true")
    args = parser.parse_args()
    try:
        if args.native_context:
            from .native_host import decode_grant, host_identity as native_identity, run_one_shot
            identity = native_identity(os.environ)
            grant = os.environ.pop("RM_HOST_BOOTSTRAP")
            decode_grant(grant, identity)  # Verify before touching native artifacts.
        else:
            identity = host_identity(os.environ)
            api = HostApi(os.environ["RM_CONTROL_URL"], os.environ["CIRCLE_OIDC_TOKEN_V3"], identity)
        os.environ.clear()
        os.environ.update(PATH="/usr/local/bin:/usr/bin:/bin", LANG="en_US.UTF-8", HOME="/var/root")
        os.umask(0o077)
        Path(f"/var/tmp/runnermeld-circleci-claim-{identity.workflow}-{identity.job}").mkdir(mode=0o700)
        with tempfile.TemporaryDirectory(prefix="runnermeld-circleci-", dir="/var/tmp") as root:
            runtime = private_unix_runtime(Path(root), args.archive, args.archive_sha256,
                                           args.runner, args.runner_sha256, args.account,
                                           target=("macos", "arm64"))
            os.umask(0o022)
            if args.native_context:
                run_one_shot(runtime, identity, grant, publish=lambda line: print(line, flush=True))
            else:
                asyncio.run(serve(api, runtime))
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        parser.exit(1, "RunnerMeld CircleCI host could not start or authenticate\n")


if __name__ == "__main__":
    main()
