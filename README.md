# RunnerMeld

Heterogeneous, quota-aware ephemeral Runner infrastructure built on [Atelier Kernel](https://gitlab.com/AtelierAll/Kernel).

RunnerMeld aggregates compute providers behind aligned domain contracts. Gitea remains the workflow and job entry point; RunnerMeld manages provider capacity, reservations, ephemeral compute instances, and quota awareness.

> **Project status:** early design and scaffolding. The v1 contract is a design baseline, not a claim of production readiness or working provider integrations.

## Architecture

```text
Gitea / external development platform
                  │
                  ▼
          runner_cluster
          │             │
          ▼             ▼
   provider_a       provider_b
          │             │
          └──────┬──────┘
                 ▼
      ephemeral compute resources

provider_* ── full snapshots ──▶ runner_web
provider_* ── full snapshots ──▶ runner_cluster
runner_web ── quota/config ────▶ provider_*
runner_web ── admission control ▶ runner_cluster
```

- **Web** is an observability and provider-configuration surface, never a job submission API.
- **Cluster** performs provider-independent matching and scheduling.
- **Providers** own vendor APIs, native quota units, reservations, resource lifecycles, and reconciliation.
- **Atelier Kernel** remains generic infrastructure and is not modified for RunnerMeld.

## Repository layout

```text
src/
├── runner_web/       # Web domain
├── runner_cluster/   # Cluster domain and Gitea integration boundary
└── provider_mock/    # Development provider; no real cloud resources

docs/                 # Versioned domain and message contracts
tests/                # Contract and structure tests
kernel_boot.json      # Development variant assembly
```

Each directory directly under `src/` is one independently hosted domain. Add real providers as `src/provider_<name>/`; do not create shared runtime imports between domains.

## Contract

The current baseline is [运行器集群契约 v1](docs/运行器集群契约-v1.md). It defines:

- snapshot-only state synchronization and recovery;
- provider epoch and persistent revision handling;
- `profile_id`, `allocation_id`, `reservation_id`, and `instance_id`;
- asynchronous provisioning and release semantics;
- native quota units, reservations, and free-admission decisions;
- secret-safe provider configuration;
- the Gitea external-job completion boundary.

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

See [CONTRIBUTING.md](CONTRIBUTING.md). Provider additions must implement the complete aligned Handler contract and pass the shared contract checks without adding vendor-specific logic to the cluster.

## Security

See [SECURITY.md](SECURITY.md). Do not disclose vulnerabilities or credentials in public issues.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
