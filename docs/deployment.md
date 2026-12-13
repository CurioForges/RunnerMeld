# Local deployment

Start with the [one-line installer for your OS](../README.md#one-command-local-deployment). It never overwrites an existing checkout. Set `RUNNERMELD_INSTALL_DIR` to change the destination, or `RUNNERMELD_INSTALL_REF` to select a branch or tag from the public repository; the default is `master`. On managed Windows hosts, the script respects PowerShell execution policy.

Once installed, the CLI is available at `~/RunnerMeld/.runtime/cli/bin/runnermeld` on Linux/macOS or `$HOME/RunnerMeld/.runtime/cli/Scripts/runnermeld.exe` on Windows. Run it with `deploy --project-dir <checkout>`, or add its directory to your own PATH to use `runnermeld deploy` directly. If first deployment stops because an artifact is missing, supply the verified cache and rerun that installed command rather than cloning again.

If you already have a RunnerMeld checkout, install the CLI once with pipx (using Python 3.11.4 or newer):

```sh
pipx install --pip-args="--no-deps" .
runnermeld deploy
```

The same commands work in PowerShell. The CLI installs without provider dependencies; the deploy command installs those into a separate instance virtual environment. Without pipx, activate a dedicated Python virtual environment and use `python -m pip install --no-deps .` for the one-time CLI install instead. After changing the checkout to a newer version, reinstall the CLI from that version.

Run `runnermeld --help` or `runnermeld deploy --help` for built-in help. Deploy from the checkout root or pass `--project-dir <checkout>` from another directory.

## Prerequisites

- Python 3.11.4+ with venv and pip; Node.js 20+ with npm; Rust/Cargo and a native linker. On Windows use the MSVC build tools. On Linux install the system OpenSSL development package and pkg-config for the Rust HTTP client.
- The launcher selects a pinned kernel for Windows x64, Linux x64/ARM64 or macOS ARM64. This is the **controller platform**, not the OS or architecture of jobs that its providers can start.
- Deployment downloads the Kernel, SDKs and Provider HTTP wheel anonymously from public GitHub Releases. It does not read artifact tokens or connect to a Gitea instance during installation.

## Local-cache alternative

Put the files below in `.runtime/deploy-assets/github-v0.0.8/` or pass `--assets /path/to/files`. All five files (one platform-specific runtime, three SDKs and one provider wheel) are checked against pinned SHA-256 hashes. A complete cache skips the release downloads, not the initial toolchain dependency downloads.

| File | Source |
| --- | --- |
| `Atelier-Kernel-runtime-<target>-v0.0.8.zip` or `.tar.gz` | [Kernel v0.0.8](https://github.com/CurioForges/Kernel/releases/tag/v0.0.8); use the archive for the controller OS/arch |
| `atelier_sdk-0.0.8-py3-none-any.whl` | Same public release |
| `atelier-sdk-0.0.8.tgz` | Same public release |
| `atelier-sdk-0.0.8.crate` | Same public release; matches the locked controller Cluster dependency |
| `atelier_provider_http-0.1.0-py3-none-any.whl` | [Provider HTTP wheel](https://github.com/CurioForges/RunnerMeld/releases/tag/provider-http-v0.1.0) |

## Where it runs

The console binds to loopback by default; pass `--port 8875` to use a different port. The process runs in the foreground. Stop it with Ctrl+C. The ledger and stored domain configuration live under `data/deploy/`; use `--data-dir <path>` to keep separate instances, with a different port for each. The command does not remove that directory. Use `--prepare-only` to install, build and check the boot configuration without starting.

An empty ledger has no configured cloud capacity. Complete Gitea and provider settings in the console before expecting jobs to run.


## A02 managed Runner artifact

Build the patched one-shot Runner using [the pinned build](../packages/provider-base/build_runner.py).
Use that executable for direct Local configuration. Use the matching CircleCI template revision,
build both CNB host bundles, and stage `native-runner.exe` next to the Azure Windows host sources
with its SHA-256. The default native idle claim window is five minutes. The [A02 cutover checklist](cluster-a02-acceptance.md#cutover-and-rollback)
covers Kernel 0.0.8, the request migration, and rollback.
