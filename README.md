# RunnerMeld

Heterogeneous compute supply and runner availability control system built on [Atelier Kernel](https://git.curioforge.top/Atelier/core-kernel) — **not a secondary scheduler**.

RunnerMeld decouples **resident native Runner daemons** from **on-demand compute resource lifecycles**, and strictly enforces a **Single Source of Truth** model over Atelier Kernel's Storage Hub (`kernel.storage`).

> **Project status:** early design and scaffolding. The v1 architecture contract is a design baseline, not a claim of production readiness or working provider integrations.

## Architecture

```text
                       ┌──────────────────────┐
                       │         web          │
                       │  Stateless Display · │
                       │  Config · Commands   │
                       └───┬──────────────┬───┘
            manage runners │              │ configure & toggle supply
                           ▼              ▼
┌────────────────────────────┐          ┌────────────────────────────┐
│          cluster           │─────────▶│     provider_<vendor>      │
│  Owns: logical runners &   │ create / │  Owns: specs, compute      │
│  execution sessions        │ access / │  resources & native quota  │
└──────┬──────────────┬──────┘ release  └──────┬──────────────┬──────┘
       │              │                        │              │
       │              ▼                        ▼              │
       │        ┌────────────────────────────────────┐        │
       │        │   Atelier Kernel Storage Hub       │        │
       │        │  store_cluster · store_provider_*  │        │
       │        │ (write-isolated, cross-read SSOT)  │        │
       │        └────────────────────────────────────┘        │
       ▼                                                      ▼
 Gitea native scheduler                             Actual compute resources
(all online runners visible)                        (on-demand, released idle)
```

Core principles:

- **Single Source of Truth (zero state replicas):** every state record is owned and mutated solely by the domain where the change happens (`store_cluster` or `store_provider_<vendor>`). Other domains read authoritative records directly via `storage_query(domain=...)` rather than copying snapshots across domains.
- **Zero secondary scheduling:** no multi-provider candidate pools, no provider priorities, no cross-provider failover routing, and no secondary label matching. Each logical Runner is statically bound to a single `(provider_id, spec_id)` and independently visible to Gitea's native scheduler.
- **Spec-level availability reconciliation (`cluster`):** reconciles online `act_runner` daemon counts per `(provider_id, spec_id)` directly from authoritative `spec.allocatable` and target `spec.capacity` records.
- **Standalone generic compute domains (`provider_<vendor>`):** completely unaware of Gitea, `cluster`, or `web`, implementing an aligned 10-handler compute contract with atomic quota/capacity checks on `create_resource` and `start_resource`.

### Local managed Runner (development)

Build the Provider-owned helper with `cargo build --locked --manifest-path packages/provider-base/supervisor/Cargo.toml`.
Configure its absolute path and the verified native act_runner binary in the Local Provider settings, not in Cluster.
Use an isolated deployment with Local enabled. Existing v2 runtime ledgers require a stopped, verified clean cutover; do not delete runtime data on startup.
See [architecture](docs/架构设计.md) and [acceptance evidence](docs/cluster-refactor-acceptance.md).

## Repository layout

```text
src/
├── web/                         # Web console and settings
├── cluster/                     # Runner supervision and availability
├── provider_cnb/                # CNB Cloud
├── provider_azure_pipelines/    # Azure Pipelines
├── provider_circleci/           # CircleCI
└── provider_local/              # Local Host and its native Runner supervisor (opt-in)

docs/                 # Architecture design, storage schemas, and handler contracts
tests/                # Static contract, single-source-of-truth, and assembly tests
kernel_boot.json      # Development variant assembly
```

Each directory directly under `src/` is one independently hosted domain (`web`, `cluster`, and `provider_<vendor>`). Do not create shared runtime imports between domains.

## Architecture & Contract

The shared execution contract is defined in [运行器基础环境](docs/运行器基础环境.md).

The authoritative design baseline is [架构设计 (v1)](docs/架构设计.md). It defines:

- Single Source of Truth public read schemas on `kernel.storage` (`store_provider_<vendor>` and `store_cluster`) plus ephemeral `StateChanged` wakeup hints (`kernel.notify`);
- `(provider_id, spec_id)` availability reconciliation (`drain_all` / `reconcile_capacity`) and `spec.capacity` target concurrency invariants;
- sidebar-free single-page `web` console with a compact settings toggle, rendering provider-registered declarative schemas (`web.register_settings_schema`) through unified UI widgets and passing edited values straight back to each owning domain;
- orthogonal, non-overlapping handler definitions for `web` (2 handlers), `cluster` (8 handlers), and `provider_<vendor>` (10 handlers);
- write-ahead session allocation ledgers and redacted-on-read secret configuration (`secret` widget).

## Development

Prerequisites:

- Python 3.11+
- Rust and Cargo to run the Cluster domain from source
- A compatible prebuilt Atelier Kernel runtime
- The matching Atelier Python SDK Wheel, or Node.js SDK Tarball for Node domains

RunnerMeld does not build Atelier Kernel or its SDKs from source. Place downloaded release artifacts under the ignored `.runtime/` directory:

```text
.runtime/
├── kernel/           # Prebuilt atelier-kernel for the current OS/architecture
└── sdk/
    ├── python/       # atelier_sdk-<version>-py3-none-any.whl
    ├── rust/         # Extracted atelier-sdk matching src/cluster/Cargo.toml
    └── nodejs/       # atelier-sdk-<version>.tgz
```

Configure pip to authenticate to the private Atelier PyPI registry through your credential store. Then install matching artifacts and assemble the variant:

```bash
python3 -m pip install --index-url https://git.curioforge.top/api/packages/Atelier/pypi/simple --no-deps atelier-provider-http==0.1.0
python3 -m pip install -e .
python3 -m pip install .runtime/sdk/python/atelier_sdk-<version>-py3-none-any.whl
.runtime/kernel/atelier-kernel --check ./kernel_boot.json
```

Run local contract checks:

```bash
python3 -m unittest discover -s tests -v
python3 -m compileall -q src
```

Secret values must never be placed in `kernel_boot.json`, `store_<domain_id>` records, messages, logs, or commits.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Provider additions must implement the complete aligned 10-handler compute contract and public `store_provider_<vendor>` schemas without introducing Gitea/Runner concepts or multi-copy snapshot caches.

## Security

See [SECURITY.md](SECURITY.md). Do not disclose vulnerabilities or credentials in public issues.

## License

Apache-2.0. See [LICENSE](LICENSE). See also [NOTICE](NOTICE).
