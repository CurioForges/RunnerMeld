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
- The CLI first checks the artifact cache. For Kernel and SDK cache misses it tries public GitHub Release downloads anonymously. The pinned tags are public, but do not yet have the binary release assets. Until those assets are published, use the verified cache below or explicitly opt in to the private mirror:

  ```sh
  runnermeld deploy --gitea-kernel-fallback
  ```

- The separate provider HTTP package is currently in the authenticated Atelier registry. If it is missing from the cache, or if you opt into the mirror, the CLI prompts for a read-only Gitea token. Set `RUNNERMELD_ARTIFACT_TOKEN` for unattended use. The token is never used on GitHub or passed to subprocesses. It does not replace the instance's runtime credentials.

## Local-cache alternative

Put the files below in `.runtime/deploy-assets/` or pass `--assets /path/to/files`. A complete cache eliminates the need for the **Atelier artifact token**, not for public package registry access on a first build. All five files are checked against pinned SHA-256 hashes.

| File | Source |
| --- | --- |
| `Atelier-Kernel-runtime-<target>-v0.0.6.zip` or `.tar.gz` | [Kernel v0.0.6](https://git.curioforge.top/Atelier/core-kernel/releases/tag/v0.0.6); use the archive for the controller OS/arch |
| `atelier_sdk-0.0.4-py3-none-any.whl` | [Kernel v0.0.4 SDK assets](https://git.curioforge.top/Atelier/core-kernel/releases/tag/v0.0.4) |
| `atelier-sdk-0.0.4.tgz` | Same SDK release |
| `atelier-sdk-0.0.4.crate` | Same SDK release; matches the locked Cluster dependency |
| `atelier_provider_http-0.1.0-py3-none-any.whl` | [Atelier package registry](https://git.curioforge.top/Atelier/-/packages/pypi/atelier-provider-http/0.1.0) |

## Where it runs

The console binds to loopback by default; pass `--port 8875` to use a different port. The process runs in the foreground. Stop it with Ctrl+C. The ledger and stored domain configuration live under `data/deploy/`; use `--data-dir <path>` to keep separate instances, with a different port for each. The command does not remove that directory. Use `--prepare-only` to install, build and check the boot configuration without starting.

An empty ledger has no configured cloud capacity. Complete Gitea and provider settings in the console before expecting jobs to run. The artifact token cannot replace those credentials.
