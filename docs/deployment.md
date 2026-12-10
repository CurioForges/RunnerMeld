# Local deployment

From a RunnerMeld checkout, run `python3 scripts/deploy.py` (or `python scripts/deploy.py` in Windows PowerShell).

## Prerequisites

- Python 3.11.4+ with venv and pip; Node.js 20+ with npm; Rust/Cargo and a native linker. On Windows use the MSVC build tools. On Linux install the system OpenSSL development package and pkg-config for the Rust HTTP client.
- The launcher selects a pinned kernel for Windows x64, Linux x64/ARM64 or macOS ARM64. This is the **controller platform**, not the OS or architecture of jobs that its providers can start.
- For a first run without a local artifact cache, enter a read-only token when prompted, or set `RUNNERMELD_ARTIFACT_TOKEN` locally for unattended operation. It needs access to the Atelier Kernel releases and provider package registry. Don't paste it into a command or commit it. The script only uses it for the pinned Gitea downloads; subprocesses and the started instance don't receive it. Python/npm/Cargo dependencies may also need their configured registry access.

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
