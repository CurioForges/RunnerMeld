# Independent Cluster refactor: Gitea CE contract evidence

Baseline: `8597233d3681075a457154e29313bc79b9e4af32`.

Run with verified upstream Linux amd64 Gitea CE and act_runner binaries:

```sh
python3 tests/probe_gitea_ce.py --gitea /path/to/gitea --runner /path/to/act_runner
```

The probe uses a disposable loopback-only SQLite instance, a private synthetic
repository, two native ephemeral runners, and two host jobs containing only
`sleep`. It does not use production data, credentials, Jenkins/Actions services,
or any external Provider compute.

Observed with Gitea CE 1.27.3 and act_runner 0.2.13:

| Observation | Result |
| --- | --- |
| Read instance-wide jobs and runners | Both endpoints returned HTTP 200. |
| Read back the pause flag | PATCH returned 200; GET reported `disabled: true`. |
| Queue jobs with one of the two runners paused | One job was assigned to the enabled runner; its sibling remained queued. |
| Re-enable the first runner | Both jobs were then in progress simultaneously, assigned to different numeric Runner IDs. |
| Pause an already executing runner | The same two jobs remained in progress after pause, then completed. |
| Point-read the exact jobs | Both returned `status: completed`, `conclusion: success`, and the same job ID, Runner ID and Runner name. |
| GET a current global registration token at the admin runner registration-token route | HTTP 404 on this CE build. Do not assume the configured token’s scope is provable through this route. |

This is a native Gitea contract smoke test, **not** a full Cluster end-to-end
result, not proof of ordering between concurrent FetchTask and pause, and not
a pass for the full T23 race acceptance. In particular, keep destructive idle
reclamation gated until its race boundary is proven. Windows, live Provider
operations, historical migration and the complete fault matrix are not covered.

Upstream binaries: [Gitea CE](https://dl.gitea.com/gitea/1.27.3/) and
[act_runner](https://dl.gitea.com/gitea-runner/0.2.13/).

## Windows Kernel integration probe

The independent Cluster build at `8f65df6d733b4fba4d2529be7282ffdc9fda7e00`
ran on Windows with genuine Atelier Kernel 0.0.5, the Rust/Python 0.0.4
SDKs, and an isolated test database. The fixture substitutes Gitea, the Local
Provider's resource operation, and the Runner executable. It does not reach
the production Gitea or any cloud service.

```powershell
cargo build --offline --locked --manifest-path src/cluster/Cargo.toml
python tests/probe_cluster_windows.py --kernel .runtime/kernel/atelier-kernel.exe --cluster src/cluster/target/debug/runnermeld-cluster.exe --sdk-python .runtime/sdk/python/atelier_sdk-0.0.4-py3-none-any.whl --work-root .runtime/tests
```

- Idle Local capacity was 64; zero Runner identities were precreated and the
  six-second steady idle observation added zero Gitea job reads.
- A matching queue job resulted in exactly one durable Local identity. A
  failed registration did not request a Provider slot.
- After registration recovered, a synthetic Provider refusal of the Local slot
  left the Cluster blocked, closed the confirmed-rejected attempt without a
  resource ID, and did not launch the Runner daemon.
- All 38 Cluster Rust tests passed on Windows. This is not a positive native
  daemon launch, real Gitea scheduling, live Provider, pause race, or full
  history migration acceptance test.

## Windows Cluster with real Gitea and a real native Runner

```powershell
python tests/probe_cluster_ce_windows.py --gitea <verified-gitea.exe> --runner <verified-act_runner.exe> --kernel .runtime/kernel/atelier-kernel.exe --cluster src/cluster/target/debug/runnermeld-cluster.exe --sdk-python .runtime/sdk/python/atelier_sdk-0.0.4-py3-none-any.whl --work-root .runtime/tests
```

Prerequisites: Windows x64, the Cluster build from the previous section,
PowerShell 7 on PATH, and the regular RunnerMeld host tools. If Node 22 or jq
is absent, the unmodified Cluster host preparation can fetch its pinned tools.
The probe creates fresh loopback Gitea and Kernel SQLite instances under
the given work root and uses one synthetic job and one controlled Local Provider.

With Kernel 0.0.5, SDK 0.0.4, Gitea CE 1.27.3 and act_runner 0.2.13:

1. Idle reconciliation created no allocations.
2. Before the Provider returned a slot, its handler read back the exact
   `requesting` Allocation from the Kernel ledger. It then granted host access.
3. Cluster registered and launched a real `act_runner`. The native Windows job
   succeeded; a Gitea point read returned the same numeric Runner ID and name.
4. Queue shrink did not release the slot: Cluster reported
   `local_drain_unverified` and retained the executing Allocation.
5. A separate, simulated Provider hard limit exercised the explicit stop path.
   The Provider handler verified the persisted `releasing` intent and the
   matching operation/resource IDs before acknowledging, after which the
   Allocation was closed.

The harness manually requests reconciliation. This is not a live-Provider
test, webhook/trigger acceptance test, or proof of safe ordinary idle drain.
The hard-limit path is not evidence that pause is a claim barrier. No Provider,
Kernel/SDK, production settings or runtime code was changed by this test.
