# Local: resident Docker execution with one-shot Runner identities

RunnerMeld treats each Debian Docker assignment like any other ephemeral
allocation. Gitea never receives a permanent registration for the execution
container. The container and its worker process remain up between jobs. Logical
start authorizes one identity to claim at most one job. Logical stop withdraws
that identity's polling and lets a claimed job finish; it never stops the
container, kills the worker, or affects another lease. The shared provider
lifecycle observes exit and removes only the allocation's exact identity.

The worker embeds Gitea act_runner v0.6.1 libraries. Registration and job execution
use the native Gitea protocol; no Gitea reverse-proxy interception, SSH scheduler,
or job container per free slot is required. The existing Docker daemon runs the
actual jobs, as it does for stock act_runner.

Build on Linux from src/provider_local/resident_worker with Go 1.26 and go build.
Run the resulting binary as the execution container's resident entrypoint.
Reuse the trusted local Docker image, Docker socket, and an exclusive private
persistent state directory. The worker needs:

- RM_RESIDENT_CONTROL: HTTPS address of the kernel-managed gitea_runner port.
- RM_RESIDENT_CA: path to the control port's CA certificate.
- RM_RESIDENT_KEY_FILE: private file with a random, URL-safe worker token.
- RM_RESIDENT_ROOT: private persistent directory used by this worker only.
- RM_RESIDENT_GITEA: exact canonical HTTPS base URL of the Gitea instance.
- RM_RESIDENT_IMAGE: local job-executor Docker image.
- RM_RESIDENT_RUNNER_CONFIG: native act_runner YAML configuration;
  runner.capacity sets the worker's hard physical limit.

Supply RUNNERMELD_LOCAL_RESIDENT_PEER to the Local domain with a private JSON
file containing host (worker alias), token_sha256, certificate, and private_key.
The last two point to the port's PEM certificate and key. Add the managed
gitea_runner binding to Local and a Linux spec with resident=true,
host=<worker alias>, and the intended capacity. Configure matching capacity
on both sides. Stop the previous stock runner and confirm its old registration
will no longer receive jobs before enabling the replacement.
