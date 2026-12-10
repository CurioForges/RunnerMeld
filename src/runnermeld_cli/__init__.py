"""Prepare and run a local RunnerMeld instance from a source checkout."""
import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
import platform
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
import zipfile

ORIGIN = "https://git.curioforge.top"
RELEASE = "/Atelier/core-kernel/releases/download"
GITHUB_RELEASE = "https://github.com/CurioForges/Kernel/releases/download"
TOKEN = "RUNNERMELD_ARTIFACT_TOKEN"
SDK = "0.0.4"  # Matches the Rust path dependency and the SDK used by the live domains.
KERNEL = "0.0.6"
TARGETS = {
    ("Windows", "x64"): ("windows-x86_64", "zip", "c96831f3af5ac249a31148355a52639e4eceffe7b1752424bf37d7d4317cfba7"),
    ("Linux", "x64"): ("linux-x86_64", "tar.gz", "452a65f5adf9617e8eb47d1908cc8e1491c54ff4418878b0f2022fc127f1f432"),
    ("Linux", "arm64"): ("linux-aarch64", "tar.gz", "9e2cfaafa788cb6a1fa2237b58bf6112d4a27843786b0ed1a6715e5adc079fba"),
    ("Darwin", "arm64"): ("darwin-arm64", "tar.gz", "662e9fefb2e53e0c2f95aa184c039df582270dcb3ccf2ab8aaeb14cb5aacde7a"),
}
SDK_ASSETS = (
    (f"atelier_sdk-{SDK}-py3-none-any.whl", "5cb2b3812ae404ce0688dd7b7e9fad58914cb02ef8cf1516c424bbdc170dca9a"),
    (f"atelier-sdk-{SDK}.tgz", "e9bcea71bcfbf0b88a5bb31303525c46cb9185b38529baa8d1ad501fc1028222"),
    (f"atelier-sdk-{SDK}.crate", "9cb29065d5775b3f4698861d33bc188020dfc83a9ac0657193d1936b35f9f66f"),
)
HTTP_WHEEL = "atelier_provider_http-0.1.0-py3-none-any.whl"
HTTP_DIGEST = "d25974129a05aa1d89cb006838e7996fb005c03d007dd01922aaa7dd7d2e5ebf"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # Never forward the artifact token to a redirected endpoint.
        return None


def digest(path):
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


class PublicReleaseRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urlsplit(newurl)
        if target.scheme != "https" or target.netloc not in {
            "github.com", "release-assets.githubusercontent.com", "objects.githubusercontent.com",
        }:
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def from_cache(cache, name, expected):
    dest = cache / name
    if not dest.is_file():
        return None
    if digest(dest) != expected:
        raise ValueError(f"SHA-256 mismatch for cached {name}; replace it with the pinned release asset")
    return dest


def download(cache, name, expected, request, redirect):
    dest = cache / name
    with urllib.request.build_opener(redirect).open(request, timeout=25) as response:
        with tempfile.TemporaryDirectory(dir=cache) as directory:
            staged = Path(directory) / name
            with staged.open("wb") as out:
                while chunk := response.read(1024 * 1024):
                    if out.tell() + len(chunk) > 32 * 1024 * 1024:
                        raise ValueError(f"Unexpected size for {name}")
                    out.write(chunk)
            if digest(staged) != expected:
                raise ValueError(f"SHA-256 mismatch for downloaded {name}")
            os.replace(staged, dest)
    return dest


def fetch(cache, name, path, expected, token):
    cached = from_cache(cache, name, expected)
    if cached is not None:
        return cached
    if not token:
        raise ValueError(f"Missing {name}; set {TOKEN} for the Atelier Gitea or place the verified asset in {cache}")
    request = urllib.request.Request(ORIGIN + path, headers={"Authorization": f"token {token}"})
    try:
        return download(cache, name, expected, request, NoRedirect())
    except urllib.error.HTTPError as e:
        raise ValueError(f"Could not download {name} (HTTP {e.code}); check Gitea repository and package read access") from None


def fetch_kernel_asset(cache, name, version, expected, private_token=None):
    cached = from_cache(cache, name, expected)
    if cached is not None:
        return cached
    request = urllib.request.Request(f"{GITHUB_RELEASE}/v{version}/{name}")
    try:
        return download(cache, name, expected, request, PublicReleaseRedirect())
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise ValueError(f"GitHub could not serve {name} (HTTP {exc.code})") from None
        if private_token is None:
            raise ValueError(
                f"GitHub has no published binary asset {name} (HTTP 404). "
                f"Place the verified file in {cache}, or explicitly opt into "
                "the Atelier Gitea fallback with --gitea-kernel-fallback."
            ) from None
    return fetch(cache, name, f"{RELEASE}/v{version}/{name}", expected, private_token())


def command(*args, cwd=None, capture=False):
    # Only fetch() receives artifact credentials; never pass them to compilers or package installers.
    env = {k: v for k, v in os.environ.items() if k.upper() != TOKEN}
    return subprocess.run([str(a) for a in args], cwd=cwd, env=env, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def archive_kernel(source, app, exe):
    with tempfile.TemporaryDirectory(dir=app) as d:
        stage = Path(d) / exe.name
        if source.suffix == ".zip":
            with zipfile.ZipFile(source) as package:
                names = [n for n in package.infolist() if Path(n.filename).name == exe.name and not n.is_dir()]
                if len(names) != 1:
                    raise ValueError("Expected exactly one kernel executable in the release")
                with package.open(names[0]) as src, stage.open("wb") as out:
                    shutil.copyfileobj(src, out)
        else:
            with tarfile.open(source, "r:gz") as package:
                names = [n for n in package.getmembers() if Path(n.name).name == exe.name and n.isfile()]
                if len(names) != 1:
                    raise ValueError("Expected exactly one kernel executable in the release")
                with package.extractfile(names[0]) as src, stage.open("wb") as out:
                    shutil.copyfileobj(src, out)
        stage.chmod(0o755)
        if not exe.is_file() or digest(exe) != digest(stage):
            os.replace(stage, exe)


def rust_sdk(crate, runtime):
    sdk = runtime / "sdk" / "rust"
    sdk.mkdir(parents=True, exist_ok=True)
    dest = sdk / f"atelier-sdk-{SDK}"
    with tempfile.TemporaryDirectory(dir=sdk) as d:
        with tarfile.open(crate, "r:gz") as package:
            package.extractall(d, filter="data")
        source = Path(d) / dest.name
        if not (source / "Cargo.toml").is_file():
            raise ValueError("Unexpected Rust SDK archive layout")
        if dest.exists():
            for original in source.rglob("*"):
                if original.is_file():
                    present = dest / original.relative_to(source)
                    if not present.is_file() or digest(original) != digest(present):
                        raise ValueError(f"The existing Rust SDK at {dest} does not match the pinned release")
        else:
            source.rename(dest)


def configure(template, node, python, cluster, data, port):
    root = template.parent
    config = json.loads(template.read_text(encoding="utf-8"))
    config.update(db_path=str(data / "runner-meld-v3.db"), project_root=str(data))
    for domain in config["domains"]:
        domain["working_dir"] = str((root / domain.get("working_dir", ".")).resolve())
        if domain["domain_id"] == "cluster":
            domain.update(command=str(cluster), args=[])
        elif domain["domain_id"] == "web":
            domain["command"] = str(node)
            domain["ports"][0]["listen"] = f"127.0.0.1:{port}"
        else:
            domain["command"] = str(python)
    return config


def prepare(args):
    root = args.project_dir.resolve()
    runtime = root / ".runtime"
    for path in ("kernel_boot.json", "src/cluster/Cargo.toml", "src/web/package.json"):
        if not (root / path).is_file():
            raise ValueError(f"Not a RunnerMeld source checkout: {root}. Run from the checkout or use --project-dir.")
    if sys.version_info < (3, 11, 4):
        raise ValueError("Python 3.11.4 or newer is required")
    system = platform.system()
    machine = platform.machine().lower()
    arch = {"amd64": "x64", "x86_64": "x64", "aarch64": "arm64", "arm64": "arm64"}.get(machine)
    if (system, arch) not in TARGETS:
        raise ValueError(f"No pinned kernel release for {system}/{machine}")
    tools = {name: shutil.which(name) for name in ("node", "cargo")}
    if not all(tools.values()):
        raise ValueError("Install Node.js (with npm) and Rust/Cargo first")
    node = Path(tools["node"]).resolve()
    if int(command(node, "--version", capture=True).strip().lstrip("v").split(".")[0]) < 20:
        raise ValueError("Node.js 20 or newer is required")
    if system == "Windows":
        npm_cli = node.parent / "node_modules" / "npm" / "bin" / "npm-cli.js"
        if not npm_cli.is_file():
            raise ValueError("Use a Windows Node.js installation that includes npm beside node.exe")
        npm = (node, npm_cli)
    else:
        if not shutil.which("npm"):
            raise ValueError("npm must be installed alongside Node.js")
        npm = ("npm",)
    if not args.prepare_only:
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", args.port))
            except OSError:
                raise ValueError(f"127.0.0.1:{args.port} is unavailable; choose another --port") from None
    data = args.data_dir.resolve() if args.data_dir else root / "data" / "deploy"
    cache = args.assets.resolve() if args.assets else runtime / "deploy-assets"
    app = runtime / "deploy"
    app.mkdir(parents=True, exist_ok=True)
    cache.mkdir(parents=True, exist_ok=True)
    target, suffix, expected = TARGETS[(system, arch)]
    name = f"Atelier-Kernel-runtime-{target}-v{KERNEL}.{suffix}"
    token = None

    def get_private_token():
        nonlocal token
        if token is None:
            token = os.environ.get(TOKEN) or ""
            if not token and sys.stdin.isatty():
                token = getpass.getpass("Atelier Gitea read token (not saved): ").strip()
        return token

    private_fallback = get_private_token if args.gitea_kernel_fallback else None
    kernel_zip = fetch_kernel_asset(cache, name, KERNEL, expected, private_fallback)
    wheel, tgz, crate = [fetch_kernel_asset(cache, n, SDK, h, private_fallback) for n, h in SDK_ASSETS]
    http_wheel = from_cache(cache, HTTP_WHEEL, HTTP_DIGEST)
    if http_wheel is None:
        http_wheel = fetch(cache, HTTP_WHEEL,
                           f"/api/packages/Atelier/pypi/files/atelier-provider-http/0.1.0/{HTTP_WHEEL}",
                           HTTP_DIGEST, get_private_token())
    ext = ".exe" if system == "Windows" else ""
    exe = app / f"atelier-kernel{ext}"
    archive_kernel(kernel_zip, app, exe)
    if command(exe, "--version", capture=True).strip() != f"atelier-kernel {KERNEL}":
        raise ValueError(f"Expected Atelier Kernel {KERNEL}")
    rust_sdk(crate, runtime)
    venv_dir = app / "venv"
    python = venv_dir / ("Scripts/python.exe" if ext else "bin/python")
    if not python.is_file():
        command(sys.executable, "-m", "venv", venv_dir)
    command(python, "-m", "pip", "--disable-pip-version-check", "install", wheel, http_wheel, "--editable", root)
    command(*npm, "install", "--ignore-scripts", "--no-audit", "--no-fund", "--no-save", "--package-lock=false",
            tgz, cwd=root / "src/web")
    command(*npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund", cwd=root / "src/provider_azure_pipelines")
    cargo_target = app / "cargo"
    command(tools["cargo"], "build", "--release", "--locked", "--target-dir", cargo_target,
            "--manifest-path", root / "src/cluster/Cargo.toml")
    cluster = cargo_target / "release" / f"runnermeld-cluster{ext}"
    data.mkdir(parents=True, exist_ok=True)
    cfg = app / f"boot-{args.port}.json"
    with tempfile.TemporaryDirectory(dir=app) as d:
        staged = Path(d) / "boot.json"
        staged.write_text(json.dumps(configure(root / "kernel_boot.json", node, python, cluster, data, args.port),
                                     indent=2) + "\n", encoding="utf-8")
        command(exe, "--check", staged, cwd=root)
        os.replace(staged, cfg)
    if not args.prepare_only:
        print(f"RunnerMeld: http://127.0.0.1:{args.port}/ — Ctrl+C to stop", flush=True)
        command(exe, "--config", cfg, "--headless", cwd=root)
    else:
        print(f"Prepared and checked {cfg}", flush=True)


def main(argv=None):
    cli = argparse.ArgumentParser(prog="runnermeld", description="RunnerMeld controller CLI.")
    commands = cli.add_subparsers(dest="command", required=True)
    deploy = commands.add_parser(
        "deploy", help="Prepare and start a local instance from a source checkout",
        description=__doc__,
        epilog="Example: runnermeld deploy --project-dir ./RunnerMeld --port 8875",
    )
    deploy.add_argument("--project-dir", type=Path, default=Path.cwd(),
                        help="RunnerMeld source checkout (default: current directory)")
    deploy.add_argument("--port", type=int, default=8795, help="Local HTTP port (default: 8795)")
    deploy.add_argument("--data-dir", type=Path, help="Persistent data (default: checkout/data/deploy)")
    deploy.add_argument("--assets", type=Path,
                        help="Read and cache pinned files (default: checkout/.runtime/deploy-assets)")
    deploy.add_argument("--gitea-kernel-fallback", action="store_true",
                        help="Opt into authenticated Atelier Gitea for missing GitHub Kernel/SDK releases")
    deploy.add_argument("--prepare-only", action="store_true", help="Install, build and validate without starting")
    args = cli.parse_args(argv)
    if not 1024 <= args.port <= 65535:
        deploy.error("--port must be 1024–65535")
    try:
        prepare(args)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        deploy.exit(1, f"Deployment stopped: {exc}\n")
    except KeyboardInterrupt:
        return 130
    return 0
