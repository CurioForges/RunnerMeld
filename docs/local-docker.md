# Local Docker capacity over SSH

A Docker host is compute owned by the Local provider, not a reference to an already registered Gitea Runner. Each allocation gets a fresh, capacity-one ephemeral Gitea Runner with the regular architecture labels and the additional **local** label. Gitea dispatches the job; Local controls the remote process and reclaims that allocation. A Docker job runs in the explicitly configured image, which must already provide the common RunnerMeld job environment. The Local controller does not install toolchains into that image.

1. On the Linux node, prepare Docker, Python 3, the job image and a private runtime base directory. Allow the account used by the node's OpenSSH session to run Docker and write that directory. Docker access confers substantial privileges: use a dedicated host and allow only trusted workflows.
2. Put the provider-base files host_runtime.py, host_bundle.py, runner_environment.py and runner.py in that directory, alongside the node's native act_runner and the compiled runnermeld-local-supervisor. Use the pinned SHA-256 of the chosen act_runner artifact. Verify the host key in the Local domain's OpenSSH account before enabling it.
3. Set docker_bundle_root, docker_runner_sha256 and docker_image in Local settings. Add a specification with the SSH host alias, docker_arch (x64 or arm64), and the independent capacity for that node. The direct host can keep its own capacity. There is no shared cap between the direct host and the Docker node.
4. Before enabling the managed node, stop any old standalone Runner that could independently claim the same jobs. Keep its configuration if you need rollback; do not attach its .runner registration to the managed node.
5. Route Linux non-build jobs with runs-on: [local, linux-x64] (or linux-arm64). Verify a managed allocation creates and releases the Gitea identity, and that a fifth job waits when a four-slot Docker node is full.

The registration token goes to the existing host runtime over SSH stdin. The SSH account, host key, artifact pin and runtime directory must remain available until outstanding allocations and cleanup obligations are closed.
