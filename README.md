<p align="center">
  <img src="docs/runnermeld.svg" width="112" height="112" alt="RunnerMeld"/>
</p>

<h1 align="center">RunnerMeld</h1>

<p align="center">Pool free CI compute for Gitea Actions. Start runners on demand, use them for one job, then reclaim the compute.</p>

RunnerMeld is a free, open-source project built on [Atelier Kernel](https://github.com/CurioForges/Kernel). It brings free capacity from Azure Pipelines, CNB Cloud and CircleCI into a single Gitea Actions instance. A Local Host provider supports direct-host capacity and a [resident Debian Docker Runner](docs/local-docker.md).

**RunnerMeld manages capacity, not jobs.** Gitea still matches jobs to runners and owns their execution results. RunnerMeld brings native Gitea runners online when capacity is needed and reclaims the resources it created. Cloud admission is limited to eligible free capacity; there is no paid-capacity fallback.

## One-command local deployment

From a terminal, run the command for your OS. It downloads the installer to a local file, fetches RunnerMeld into `~/RunnerMeld`, installs the CLI in that checkout and runs `runnermeld deploy`.

**Linux / macOS (Bash)**

```bash
installer=$(mktemp) && curl -fsSL 'https://raw.githubusercontent.com/CurioForges/RunnerMeld/master/install.sh' -o "$installer" && bash "$installer"
```

**Windows (PowerShell)**

```powershell
$installer = Join-Path $env:TEMP 'runnermeld-install.ps1'; Invoke-WebRequest -UseBasicParsing 'https://raw.githubusercontent.com/CurioForges/RunnerMeld/master/install.ps1' -OutFile $installer -ErrorAction Stop; & $installer
```

Review [install.sh](install.sh) or [install.ps1](install.ps1) before running if you want to inspect what it does. The deployment requires Git, Python 3.11.4+, Node.js 20+ (including npm), Rust/Cargo and a native linker. `runnermeld deploy --help` lists all options. The command verifies pinned Atelier artifacts, prepares Python and Node dependencies, builds Cluster and starts the console at [127.0.0.1:8795](http://127.0.0.1:8795/). It starts an unconfigured instance: no Gitea or cloud credentials are inferred and no cloud jobs are submitted. Configure Gitea and enable only the providers you intend to use in the console.

The installer downloads the pinned Kernel and SDKs from [Kernel v0.0.6](https://github.com/CurioForges/Kernel/releases/tag/v0.0.6) and the separate [Provider HTTP wheel](https://github.com/CurioForges/RunnerMeld/releases/tag/provider-http-v0.1.0) from public GitHub Releases. No Gitea or GitHub token is required to install. The Gitea and provider credentials you configure in the running app are separate. For a pre-populated cache, toolchain requirements and persistent data, see [deployment details](docs/deployment.md).

## How it works

1. Gitea Actions events wake Cluster. Cluster decides how much runner capacity is needed and records each allocation.
2. The chosen provider creates compute, prepares the host, and registers and starts a native one-shot Gitea runner. Gitea assigns the job.
3. The provider handles runner exit, identity cleanup and resource release. Cluster records the Gitea job result separately, so it can still be shown after compute is reclaimed.

| Layer | Owns |
| --- | --- |
| **Cluster** | Capacity decisions, allocation ownership and observed Gitea job results. It does not run or stop runner processes. |
| **Provider domains** | Supported specs, free quota and concurrency, compute provisioning, runner lifecycle, cleanup and resource release. |
| **Web** | A read-only projection of domain facts plus settings and management commands. No independent business-state database. |
| **Atelier Kernel** | Domain hosting, messaging, persistence and control-plane operations. |

Quota and concurrency are separate from OS/architecture availability. A shared pool with one free slot can still offer several specifications. Provider availability depends on the configured account, plan and hosted images.

## One environment contract, different bootstraps

The [RunnerMeld base environment](docs/运行器基础环境.md) defines the common tool and environment checks. Providers import the same [Provider base library](src/runnermeld_provider_base) for host preparation and the one-shot runner lifecycle. Workflows should see the required tools and environment variables regardless of the provider. The provider's choice of image, archive, template or checkout is how it gets to that common entry point, not a separate environment contract.

| Provider | How the host is started |
| --- | --- |
| **CNB Cloud** | Ordinary builds download a SHA-256-pinned x64 or ARM64 host ZIP containing the runtime, Runner and startup dependencies. The `cnb-host-*` prereleases are bootstrap artifacts, not RunnerMeld application releases. |
| **CircleCI** | A pinned project template checks out the host code and invokes the OS-specific bootstrap; the native Runner is obtained separately. |
| **Azure Pipelines** | A configured pipeline template starts the host with the runtime archive and native Runner as inputs. |
| **Local Host** | The local supervisor prepares the environment and starts the configured native Runner on the machine. |

A source checkout, a prebuilt host bundle, and the optional base tool ZIP are different delivery formats. They neither change the environment contract nor require every provider to ship the same package.

## Cluster and Provider v1 interface

The [shared JSON registration declarations](docs/cluster-provider-v1.json) are the sole wire definition for v1. See the [shared contract](docs/cluster-provider-v1.md) for behavior and Runner registration authorization.

## Documentation

- [Architecture and domain contracts](docs/架构设计.md)
- [Common runner environment and provider entry points](docs/运行器基础环境.md)
- [Provider base construction](docs/provider-base-construction.md)
- [Cluster end-to-end acceptance notes](docs/cluster-refactor-acceptance.md)
- [Contributing and adding a provider](CONTRIBUTING.md)

## Development

Use matching prebuilt [Atelier Kernel and SDK artifacts](https://git.curioforge.top/Atelier/core-kernel/releases) rather than rebuilding the kernel inside RunnerMeld. For controller deployment, use the [public v0.0.6 artifacts](https://github.com/CurioForges/Kernel/releases/tag/v0.0.6). The development assembly is [`kernel_boot.json`](kernel_boot.json). Keep binaries and SDKs under the ignored `.runtime/` directory; see the configured paths in the assembly and [Cluster Cargo manifest](src/cluster/Cargo.toml).

```text
src/cluster/                 Capacity and allocation control
src/provider_*/              Independently hosted provider adapters
src/runnermeld_provider_base/ Shared library, not a hosted domain
src/web/                     Web console and settings
packages/provider-base/       Shared host packaging and native supervisor
docs/                        Architecture, contracts and acceptance notes
```

Prerequisites are Python 3.11+, Node.js 20+ for the Web domain, Rust/Cargo for Cluster and the native supervisor, and locally installed SDK artifacts. After installing the matching Python SDK and provider dependencies (including `atelier-provider-http` through your configured Atelier package index), typical local checks are:

```sh
python3 -m pip install -e .
python3 -m unittest discover -s tests -v
node --test src/web/test/web.test.mjs
cargo test --locked --manifest-path src/cluster/Cargo.toml
.runtime/kernel/atelier-kernel --check ./kernel_boot.json
```

Enable only configured providers. Keep credentials in the owning domain's secret settings; never put them in the boot file, public resource records, or logs. See [SECURITY.md](SECURITY.md) for reporting issues.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
