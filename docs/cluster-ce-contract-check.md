# Independent Cluster refactor: Gitea CE contract evidence

> 本页保留此前版本的验收证据。当前 A02 供给语义与可运行的验收见 [A02 运行契约](cluster-a02-acceptance.md)。历史队列缩容和求解用例只适用于相应的原始提交。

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

## User-approved update: one-shot Local and cloud

The previous Local design kept a registered daemon and reused a host slot
across jobs. The updated design replaces that exception: every new
Allocation owns one unique, ephemeral Gitea Runner and at most one actual
job. Gitea still assigns jobs; Cluster never binds a queued job in advance.
Local gets host-slot admission before registration/start; cloud provisions
its existing startup script through the unchanged Provider contract.
Local Runner rows are no longer created. The Web view uses actual allocations
for new Local and cloud capacity and keeps legacy rows for visibility.

An observed numeric Runner ID, name, Gitea URL and job ID are required for
terminal release. Local additionally waits for the owned process to exit.
The Worker can look at a bounded page of recent jobs if a short job was
missed by the running list, then reads the exact job before release.
The bounded lookup is not a completeness proof. No terminal evidence,
an incomplete lookup, or a first claim still in doubt leaves the slot
owned; ordinary queue shrink never calls the hard-stop branch.

The Windows positive probe uses real Kernel, Gitea, native act_runner and
the unmodified Local Provider. It submits two sequential synthetic jobs,
sends a signed event via the Kernel ingress for each, and asserts that two
different numeric Runner IDs use two different slots and allocations.
Each slot is confirmed released by the Local Provider and each allocation
is closed with the exact Gitea job ID. It does not use manual reconciliation.

```powershell
cargo build --offline --locked --manifest-path src/cluster/Cargo.toml
python tests/probe_cluster_ce_windows.py --gitea <verified-gitea.exe> --runner <verified-act_runner.exe> --kernel .runtime/kernel/atelier-kernel.exe --cluster src/cluster/target/debug/runnermeld-cluster.exe --sdk-python .runtime/sdk/python/atelier_sdk-0.0.4-py3-none-any.whl --work-root .runtime/tests --real-local-provider-src src
```

The synthetic Windows probe verifies idle and slot-denial behavior. Its
`--unclaimed` case withdraws demand after a daemon starts but before it
claims any job. It checks that the slot is retained until an independent,
explicit hard limit is simulated, then verifies the exact release intent.

```powershell
python tests/probe_cluster_windows.py --kernel .runtime/kernel/atelier-kernel.exe --cluster src/cluster/target/debug/runnermeld-cluster.exe --sdk-python .runtime/sdk/python/atelier_sdk-0.0.4-py3-none-any.whl --work-root .runtime/tests
python tests/probe_cluster_windows.py --kernel .runtime/kernel/atelier-kernel.exe --cluster src/cluster/target/debug/runnermeld-cluster.exe --sdk-python .runtime/sdk/python/atelier_sdk-0.0.4-py3-none-any.whl --work-root .runtime/tests --unclaimed
```

The prior reusable-Local tests are historical evidence at
`89a3a625e1c837faa4f19a8fdb50bee089d5c6a3`, not acceptance of the updated
design. Existing reusable Local capacity/obligations are not silently
converted or restarted. Production migration, arbitrary token scope,
full Gitea-to-Web delivery, Linux native execution, real cloud Providers and
safe withdrawal of an already-started unclaimed Runner remain unverified.
No production service or live cloud allocation was used.

## Azure release acknowledgement versus terminal state

The isolated live smoke reproduced Azure acknowledging cancellation as
`cancelling` while the old Provider had already reported `released`. The
Provider now retains `releasing` after the request, or `uncertain` when no
matching status can be verified. It reads the exact Azure build and pipeline
before advancing, and only a completed build with a recognized outcome frees
capacity. A retry observing `cancelling` waits instead of issuing another
cancel. An ambiguous create cannot trigger a duplicate create or give back
capacity. All Provider spec counts and the Cluster's resource reader count
`uncertain` as occupied, not available.

Regression tests use stubbed Azure responses and also check admission
accounting for all four Providers. No second live cloud run was launched
for the fix. Previously recorded terminal rows are not migrated by it.

## T16/T23: withdraw before the first confirmed claim

- Local now reads the authoritative matching queue after admission and again
  before allowing the native daemon to spawn. A withdrawn Local allocation
  with positive pre-spawn ledger evidence enters the existing durable
  release path without starting a daemon. If the slot reply was lost,
  the same release intent waits for the exact Provider resource by
  `client_ref`; a missing record does not free capacity.
- The same planner selects only the excess count. Once a one-shot Runner
  could have fetched its first task, Cluster records withdrawal, checks
  the exact Gitea Runner identity, requests pause, and verifies readback.
  A withdrawn Runner is not counted as available. Its resource remains
  occupied unless the ordinary positive terminal evidence or an independent
  Provider hard limit arrives.
- A successful Gitea pause still does not acknowledge outstanding FetchTask
  requests. act_runner 0.2.13 [cancels the polling context during shutdown](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/internal/app/poll/poller.go);
  merely observing daemon exit is not a server-side fence for a claim whose
  reply was lost. No timer, offline status or empty read authorizes a kill.

On Windows, run the existing synthetic fixture with `--before-spawn`,
`--late-slot` and `--unclaimed`. The first two exercise ordinary withdrawal
and recovery of a late host slot without registering or starting a Runner.
The last verifies that a successful pause retains the slot and that a
separately simulated hard limit releases it. It does not claim a server
pause/claim race has been fenced. No Provider code or API contract changed.

## PR #2 review follow-up: Local release and cleanup

- **Release authorization**: all Provider release attempts (initial, retry and late resource binding) share the Allocation gate. Older rows without proof and interrupted stops with no tracked child keep the slot occupied and report `local_release_exit_unverified`. An explicit pre-spawn record can resume; the state `releasing` and Provider replies alone do not prove Local exit. Routine Cluster shutdown no longer explicitly kills job daemons; this does not promise independent process supervision or reattachment after a hard host/Kernel shutdown.
- **Identity and cleanup**: new assignment writes have one numeric Gitea Runner ID. Old nested IDs are read conservatively and a disagreement is rejected. Historical requested job IDs are not assignment evidence. Local release queues exact URL, name, numeric ID and Local identity for the existing durable cleanup worker before calling the Provider. Unreadable files are retained for retry. A lost registration that leaves neither a stored numeric ID nor a matching local identity is not auto-deleted based on its name alone.
- **Boundaries and reads**: normal allocation and assignment paths no longer derive identity from historical RunnerRecord. Its remaining uses guard migration, target changes and older cleanup; Web displays historical records but an open one-shot Allocation wins any duplicate projection. Gitea cleanup discovery reuses the pass snapshot and uses exact ID revalidation before a delete; the pre-spawn demand rechecks remain intentional. Event/known-obligation waits no longer enter full reconcile backoff; recoverable releases and cleanup keep their own targeted tick. Only transient failure handling keeps full retries.
- **Removed remaining dead paths**: test-only simulated intent/availability policies and unused pending-state branches. Old non-native settings remain compatible (they do not launch synthetic runners); old Allocation states without verified meaning still count as occupied.
- **Verification**: run the Rust suite, Web projection tests and isolated Windows probes. The `--release-restart` probe injects the persisted stop intent into the disposable ledger, tests recovery without a child handle and delivers a late slot; it asserts the operation ID is preserved and no Provider release RPC is called. This is a restart-state injection, not an OS power-loss test. The unclaimed probe checks the exact fixture daemon has exited before the Provider release. This does not establish a Gitea first-claim fence (T23), automatic recovery of every detached daemon, or termination of detached workload subprocess trees.


## T23: native graceful shutdown is not a claim barrier

> This experiment remains valid. The old decision printed below was superseded by
> the revised [T23 acceptance](cluster-refactor-acceptance.md): Local graceful
> shutdown now closes compute ownership after trustworthy process exit; Gitea
> task completion and safe removal of a busy remote identity stay separate.

The executable tested is **act_runner v0.2.13** against **Gitea CE 1.27.3**, not an emulator.
Run the native-only fixture with independently verified binaries:

    python tests/probe_gitea_ce.py --graceful --hold-claim-response --gitea PATH --runner PATH

This uses a disposable Gitea database/repository, loopback-only networking, isolated
host-executor jobs and a 60-second Runner shutdown window. It does not start Cluster,
allocate a Provider resource, route real jobs, or contact production.

- [Signal integration](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/main.go#L14-L18)
  hands SIGINT/SIGTERM to Cobra. The [native daemon](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/internal/app/cmd/daemon.go#L152-L182)
  waits for the current polling run or signal, then calls Shutdown with its configured
  deadline. The [default is zero](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/internal/pkg/config/config.example.yaml#L22-L31).
- [Poller shutdown](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/internal/app/poll/poller.go#L38-L55)
  uses independent polling and job contexts. [Shutdown and polling](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/internal/app/poll/poller.go#L82-L140)
  cancel polling immediately and only cancel executing jobs if their wait expires.
  [FetchTask](https://gitea.com/gitea/act_runner/src/tag/v0.2.13/internal/app/poll/poller.go#L156-L174)
  uses the canceled polling context; a transport error returns before starting the job.
  A longer shutdown timeout helps an already-received task, not an undelivered response.
- **Idle and actually executing:** the native signal made an idle Runner exit normally. In
  the active case, the fixture waits for a file created by the workflow body before
  sending the signal, verifies the Runner remains alive, and verifies that the exact
  Gitea job completes successfully before its Runner exits. Windows uses a hidden,
  private console with an isolated process group; Linux uses SIGTERM. The current
  Cluster Windows supervisor has no such targeted console setup, and this harness
  does not assert that it does.
- **Claim committed, response not delivered:** the fixture delayed a successful response
  on the loopback Runner transport, independently confirmed that Gitea assigned the
  exact job to that Runner, and then sent the native signal before delivering the
  response. The native process exited normally, the workflow body never ran, and Gitea
  still reported that job in progress immediately afterward. This only asserts the state
  at exit, not how quickly a later server maintenance pass may recover it.
- **Cloud boundary:** the bootstrap invokes the same native daemon, but Cluster has no
  common allocation-bound shutdown/completion channel in the existing contract. Azure
  and CircleCI expose pipeline identifiers, not a Runner signal endpoint. CNB can return
  workspace SSH information, but that is not a common exact Runner shutdown/exit receipt.
  Resource deletion/cancellation is not Runner shutdown and was not tested here.

**Decision at the time of the original probe:** do not enable ordinary post-admission shutdown/release using this signal as
proof. Keep existing pre-spawn withdrawal and known-terminal release. T23 still needs an
ordering guarantee across the Runner and Gitea claim boundary (finish outstanding claim
delivery before exit, or an authoritative server cancellation/return of that claim).
Cloud additionally needs a common Runner-level request and exact exit evidence, separate
from Provider release. Cluster queue polling, a longer timeout and exit status zero
cannot supply those guarantees. No production lifecycle, Provider API, Kernel or SDK
changes are part of this evidence commit.


### Revised T23 probes

The portable probe can also run with --cluster-supervisor PATH, verifying that
the production signal adapter writes its exact child-exit evidence. The
Windows real Kernel/CE/Local probe exposes --t23 for four runners and real
cancellation of a queued workflow; the Windows isolated-ledger probe
--supervised-restart interrupts Cluster during ordinary graceful shutdown and
replays the same release operation through a lost reply. Neither invokes cloud
destruction or changes how Gitea records the unfinished claim.
