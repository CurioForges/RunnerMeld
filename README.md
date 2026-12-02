# RunnerMeld

Quota-aware, auto-hibernating Runner host management built on [Atelier Kernel](https://git.curioforge.top/Atelier/core-kernel).

RunnerMeld manages **when pre-registered Runner hosts run and when they stop** — stepping in only when **free quota runs low** or **no jobs need execution** (plus waking hosts when queued jobs arrive). Runner registration and job execution remain 100% pass-through via Gitea's native runner mechanism.

> **Project status:** early design and scaffolding. The v1 contract is a design baseline, not a claim of production readiness or working provider integrations.

## Architecture

```text
Gitea (native workflow queue & native act_runner connection)
   ▲                                            │
   │ native runner online / job execution       │ read-only queue & runner busy state
   │ (pass-through, pre-registered on host)     ▼
managed runner hosts  ◄── start / stop ── runner_cluster ◄── admission ── runner_web
   ▲                                            ▲                            ▲
   └─────── provider_a / provider_b ────────────┴───── full snapshots ───────┘
```

- **Pass-through Runner plane:** each managed host registers its own native Gitea Runner (`act_runner`) directly. RunnerMeld never touches runner registration tokens or proxies job execution.
- **Cluster (`runner_cluster`):** observes Gitea queued jobs and runner busy states; wakes a quota-healthy host on demand, drains/switches hosts when free quota hits soft limits, force-stops at hard limits, and hibernates idle hosts after a grace window.
- **Providers (`provider_<name>`):** encapsulate vendor power APIs (`start_host` / `stop_host`), native free-quota dimensions, soft/hard admission stages, and authoritative reconciliation.
- **Web (`runner_web`):** observability, provider quota/config view, and scheduling admission toggle — never a job submission API or direct host power switch.
- **Atelier Kernel:** generic multi-domain runtime and IPC substrate, unmodified for RunnerMeld.

## Repository layout

```text
src/
├── runner_web/       # Web observability & configuration domain
├── runner_cluster/   # Host wake/idle/quota control loop & Gitea read-only observer
└── provider_mock/    # Development provider skeleton; no real cloud resources

docs/                 # Versioned domain and message contracts
tests/                # Contract and assembly tests
kernel_boot.json      # Development variant assembly
```

Each directory directly under `src/` is one independently hosted domain. Add real providers as `src/provider_<name>/`; do not create shared runtime imports between domains.

## Contract

The current baseline is [运行器集群契约 v1](docs/运行器集群契约-v1.md). It defines:

- pass-through native runner registration and read-only Gitea queue/runner observation;
- snapshot-only state synchronization (`sync_provider` / `get_snapshot`) with `(provider_epoch, revision)` ordering;
- managed `host_id` lifecycle (`stopped` / `starting` / `running` / `stopping`) and idempotent `operation_id` power controls (`start_host` / `stop_host`);
- native free-quota dimensions and 4-stage admission (`healthy`, `soft_limit`, `hard_limit`, `blocked`);
- wake-on-demand, idle hibernation, graceful soft-limit drain, and hard-limit cutoff rules;
- secret-safe provider configuration via `secret_ref`.

## Development

Prerequisites:

- Python 3.11+
- A compatible prebuilt Atelier Kernel runtime
- The matching Atelier Python SDK Wheel, or Node.js SDK Tarball for Node domains

RunnerMeld does not build Atelier Kernel or its SDKs from source. Place downloaded release artifacts under the ignored `.runtime/` directory:

```text
.runtime/
├── kernel/           # Prebuilt atelier-kernel for the current OS/architecture
└── sdk/
    ├── python/       # atelier_sdk-<version>-py3-none-any.whl
    └── nodejs/       # atelier-sdk-<version>.tgz
```

Install matching artifacts and assemble the variant:

```bash
python3 -m pip install -e .
python3 -m pip install .runtime/sdk/python/atelier_sdk-<version>-py3-none-any.whl
.runtime/kernel/atelier-kernel --check ./kernel_boot.json
```

The kernel, Python SDK, and Node.js SDK must come from the same compatible release. Do not substitute a Git source checkout for these artifacts.

Run local contract checks:

```bash
python3 -m unittest discover -s tests -v
python3 -m compileall -q src
```

The mock domain is intentionally not connected to a real provider. Secret values must never be placed in `kernel_boot.json`, ordinary domain messages, snapshots, logs, or commits.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Provider additions must implement the complete aligned 9-Handler contract and pass the shared contract checks without adding vendor-specific logic to `runner_cluster`.

## Security

See [SECURITY.md](SECURITY.md). Do not disclose vulnerabilities or credentials in public issues.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
