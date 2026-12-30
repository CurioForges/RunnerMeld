# Local deployment

Start with the [one-line installer for your OS](../README.md#one-command-local-deployment). It never overwrites an existing checkout. Set `RUNNERMELD_INSTALL_DIR` to change the destination, or `RUNNERMELD_INSTALL_REF` to select a branch or tag from the public repository; the default is `master`. On managed Windows hosts, the script respects PowerShell execution policy.

Once installed, the CLI is available at `~/RunnerMeld/.runtime/cli/bin/runnermeld` on Linux/macOS or `$HOME/RunnerMeld/.runtime/cli/Scripts/runnermeld.exe` on Windows. Run it with `deploy --project-dir <checkout>`, or add its directory to your own PATH to use `runnermeld deploy` directly. If first deployment stops because an artifact is missing, supply the verified cache and rerun that installed command rather than cloning again.

If you already have a RunnerMeld checkout, install the CLI once with pipx (using Python 3.11.4 or newer):

```sh
pipx install --pip-args="--no-deps" .
runnermeld deploy --kernel-runtime /path/to/abi2-runtime
```

The same commands work in PowerShell. The CLI installs without provider dependencies; the deploy command installs those into a separate instance virtual environment. Without pipx, activate a dedicated Python virtual environment and use `python -m pip install --no-deps .` for the one-time CLI install instead. After changing the checkout to a newer version, reinstall the CLI from that version.

Run `runnermeld --help` or `runnermeld deploy --help` for built-in help. Deploy from the checkout root or pass `--project-dir <checkout>` from another directory.

## Prerequisites

- Python 3.11.4+ with venv and pip; Node.js 20+ with npm; Rust/Cargo and a native linker. On Windows use the MSVC build tools. On Linux install the system OpenSSL development package and pkg-config for the Rust HTTP client.
- Supply `--kernel-runtime <directory>` or set `RUNNERMELD_KERNEL_RUNTIME` to a matching unpacked native Kernel runtime. The directory must contain the executable and ABI 2 client library for the controller OS/architecture. The candidate release is not published yet, so the installer does not claim a pinned public ABI 2 release.
- The CLI installs the separate provider HTTP wheel and normal language dependencies, including generic Node Koffi. There are no language-specific Atelier SDK packages. No Gitea credentials are required during installation.

## Local-cache alternative

Place `atelier_provider_http-0.1.0-py3-none-any.whl` in `.runtime/deploy-assets/` or pass `--assets /path/to/cache`. The wheel is checked against its pinned SHA-256. Obtain the executable and client library together from the appropriate verified Kernel artifact or source build.

## Where it runs

The console binds to loopback by default; pass `--port 8875` to use a different port. The process runs in the foreground. Stop it with Ctrl+C. The ledger and stored domain configuration live under `data/deploy/`; use `--data-dir <path>` to keep separate instances, with a different port for each. The command does not remove that directory. Use `--prepare-only` to install, build and check the six individual domain process specifications without starting.

An empty ledger has no configured cloud capacity. Complete Gitea and provider settings in the console before expecting jobs to run.

An existing pre-ABI2 database must not be opened as a live new Kernel database without validation. Preserve the original database and historical kernel records; rehearse any business-data transfer into a fresh compatible database before switching production. Never attach two active controllers to the same Gitea/provider workload.
