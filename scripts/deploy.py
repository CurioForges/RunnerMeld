"""Prepare and run a local RunnerMeld instance from a source checkout."""
import argparse
import getpass
import hashlib
import json
import os
from pathlib import Path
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

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / ".runtime"
ORIGIN = "https://git.curioforge.top"
RELEASE = "/Atelier/core-kernel/releases/download"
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


def fetch(cache, name, path, expected, token):
    dest = cache / name
    if dest.is_file():
        if digest(dest) != expected:
            raise ValueError(f"SHA-256 mismatch for cached {name}; replace it with the pinned release asset")
        return dest
    if not token:
        raise ValueError(f"Missing {name}; set {TOKEN} for the Atelier Gitea or place the verified asset in {cache}")
    request = urllib.request.Request(ORIGIN + path, headers={"Authorization": f"token {token}"})
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=25) as response:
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
    except urllib.error.HTTPError as e:
        raise ValueError(f"Could not download {name} (HTTP {e.code}); check Gitea repository and package read access") from None
    return dest


def command(*args, cwd=ROOT, capture=False):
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


def rust_sdk(crate):
    sdk = RUNTIME / "sdk" / "rust"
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
    config = json.loads(template.read_text(encoding="utf-8"))
    config.update(db_path=str(data / "runner-meld-v3.db"), project_root=str(data))
    for domain in config["domains"]:
        domain["working_dir"] = str((ROOT / domain.get("working_dir", ".")).resolve())
        if domain["domain_id"] == "cluster":
            domain.update(command=str(cluster), args=[])
        elif domain["domain_id"] == "web":
            domain["command"] = str(node)
            domain["ports"][0]["listen"] = f"127.0.0.1:{port}"
        else:
            domain["command"] = str(python)
    return config


def prepare(args):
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
    data = args.data_dir.resolve()
    cache = args.assets.resolve()
    app = RUNTIME / "deploy"
    app.mkdir(parents=True, exist_ok=True)
    cache.mkdir(parents=True, exist_ok=True)
    target, suffix, expected = TARGETS[(system, arch)]
    name = f"Atelier-Kernel-runtime-{target}-v{KERNEL}.{suffix}"
    token = os.environ.get(TOKEN)
    names = [name, HTTP_WHEEL, *(n for n, _ in SDK_ASSETS)]
    if not token and sys.stdin.isatty() and any(not (cache / n).is_file() for n in names):
        token = getpass.getpass("Atelier Gitea read token (not saved): ").strip() or None
    kernel_zip = fetch(cache, name, f"{RELEASE}/v{KERNEL}/{name}", expected, token)
    wheel, tgz, crate = [fetch(cache, n, f"{RELEASE}/v{SDK}/{n}", h, token) for n, h in SDK_ASSETS]
    http_wheel = fetch(cache, HTTP_WHEEL, f"/api/packages/Atelier/pypi/files/atelier-provider-http/0.1.0/{HTTP_WHEEL}",
                       HTTP_DIGEST, token)
    ext = ".exe" if system == "Windows" else ""
    exe = app / f"atelier-kernel{ext}"
    archive_kernel(kernel_zip, app, exe)
    if command(exe, "--version", capture=True).strip() != f"atelier-kernel {KERNEL}":
        raise ValueError(f"Expected Atelier Kernel {KERNEL}")
    rust_sdk(crate)
    venv_dir = app / "venv"
    python = venv_dir / ("Scripts/python.exe" if ext else "bin/python")
    if not python.is_file():
        command(sys.executable, "-m", "venv", venv_dir)
    command(python, "-m", "pip", "--disable-pip-version-check", "install", wheel, http_wheel, "--editable", ROOT)
    command(*npm, "install", "--ignore-scripts", "--no-audit", "--no-fund", "--no-save", "--package-lock=false",
            tgz, cwd=ROOT / "src/web")
    command(*npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund", cwd=ROOT / "src/provider_azure_pipelines")
    cargo_target = app / "cargo"
    command(tools["cargo"], "build", "--release", "--locked", "--target-dir", cargo_target,
            "--manifest-path", ROOT / "src/cluster/Cargo.toml")
    cluster = cargo_target / "release" / f"runnermeld-cluster{ext}"
    data.mkdir(parents=True, exist_ok=True)
    cfg = app / f"boot-{args.port}.json"
    with tempfile.TemporaryDirectory(dir=app) as d:
        staged = Path(d) / "boot.json"
        staged.write_text(json.dumps(configure(ROOT / "kernel_boot.json", node, python, cluster, data, args.port),
                                     indent=2) + "\n", encoding="utf-8")
        command(exe, "--check", staged)
        os.replace(staged, cfg)
    if not args.prepare_only:
        print(f"RunnerMeld: http://127.0.0.1:{args.port}/ — Ctrl+C to stop", flush=True)
        command(exe, "--config", cfg, "--headless")
    else:
        print(f"Prepared and checked {cfg}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--port", type=int, default=8795)
    p.add_argument("--data-dir", type=Path, default=ROOT / "data" / "deploy")
    p.add_argument("--assets", type=Path, default=RUNTIME / "deploy-assets",
                   help="Read pinned files here first, then cache downloads here")
    p.add_argument("--prepare-only", action="store_true", help="Install, build and validate without starting")
    args = p.parse_args()
    if not 1024 <= args.port <= 65535:
        p.error("--port must be 1024–65535")
    try:
        prepare(args)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        p.exit(1, f"Deployment stopped: {exc}\n")
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
