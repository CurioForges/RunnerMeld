"""Prepare and run a local RunnerMeld instance from a source checkout."""
import argparse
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
import tempfile
import time
import ctypes
import secrets
import urllib.error
import urllib.request

GITHUB_RELEASE = "https://github.com/CurioForges/Kernel/releases/download"
PROVIDER_HTTP_RELEASE = "https://github.com/CurioForges/RunnerMeld/releases/download/provider-http-v0.1.0"
HTTP_WHEEL = "atelier_provider_http-0.1.0-py3-none-any.whl"
HTTP_DIGEST = "d25974129a05aa1d89cb006838e7996fb005c03d007dd01922aaa7dd7d2e5ebf"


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


def fetch_release_asset(cache, name, release_url, expected):
    cached = from_cache(cache, name, expected)
    if cached is not None:
        return cached
    request = urllib.request.Request(f"{release_url}/{name}")
    try:
        return download(cache, name, expected, request, PublicReleaseRedirect())
    except urllib.error.HTTPError as exc:
        raise ValueError(
            f"GitHub could not serve {name} (HTTP {exc.code}); "
            f"retry or place the verified asset in {cache}."
        ) from None


def command(*args, cwd=None, capture=False):
    return subprocess.run([str(a) for a in args], cwd=cwd, check=True, text=True,
                          stdout=subprocess.PIPE if capture else None).stdout


def native_runtime(directory):
    """Use a matched, explicitly supplied ABI2 runtime (release or source build)."""
    directory = directory.resolve()
    system = platform.system()
    exe = directory / ("atelier-kernel.exe" if system == "Windows" else "atelier-kernel")
    library = directory / {"Windows":"atelier_client.dll", "Darwin":"libatelier_client.dylib"}.get(system,"libatelier_client.so")
    if not exe.is_file() or not library.is_file():
        raise ValueError("--kernel-runtime must contain the matching Kernel executable and native client library")
    abi = ctypes.CDLL(str(library))
    abi.atelier_version.restype = ctypes.c_uint32
    if abi.atelier_version() >> 16 != 2:
        raise ValueError("RunnerMeld requires the native Atelier ABI 2 runtime")
    return exe, library


def configure(template, node, python, cluster, data, port, library=None):
    root = template.parent
    config = json.loads(template.read_text(encoding="utf-8"))
    config.update(db_path=str(data / "runner-meld-v3.db"), project_root=str(data))
    for domain in config["domains"]:
        domain["working_dir"] = str((root / domain.get("working_dir", ".")).resolve())
        if library is not None:
            domain.setdefault("env", {})["ATELIER_CLIENT"] = str(library)
        if domain["domain_id"] == "cluster":
            domain.update(command=str(cluster), args=[])
        elif domain["domain_id"] == "runnermeld_web":
            domain["command"] = str(node)
            domain["args"] = [str(root / "src/runnermeld_web/domain.mjs")]
            domain["ports"][0]["listen"] = f"127.0.0.1:{port}"
        else:
            domain["command"] = str(python)
            domain.setdefault("env", {})["PYTHONPATH"] = str(root / "src")
    return config


def prepare(args):
    root = args.project_dir.resolve()
    runtime = root / ".runtime"
    for path in ("kernel_boot.json", "src/cluster/Cargo.toml", "src/runnermeld_web/package.json"):
        if not (root / path).is_file():
            raise ValueError(f"Not a RunnerMeld source checkout: {root}. Run from the checkout or use --project-dir.")
    if sys.version_info < (3, 11, 4):
        raise ValueError("Python 3.11.4 or newer is required")
    system = platform.system()
    if args.kernel_runtime is None:
        raise ValueError("Supply --kernel-runtime with a matching ABI 2 build or unpacked release")
    exe, library = native_runtime(args.kernel_runtime)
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
    http_wheel = fetch_release_asset(cache, HTTP_WHEEL, PROVIDER_HTTP_RELEASE, HTTP_DIGEST)
    ext = ".exe" if system == "Windows" else ""
    venv_dir = app / "venv"
    python = venv_dir / ("Scripts/python.exe" if ext else "bin/python")
    if not python.is_file():
        command(sys.executable, "-m", "venv", venv_dir)
    command(python, "-m", "pip", "--disable-pip-version-check", "install", http_wheel, "--editable", root)
    command(*npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund", cwd=root / "src/runnermeld_web")
    command(*npm, "ci", "--ignore-scripts", "--no-audit", "--no-fund", cwd=root / "src/provider_azure_pipelines")
    cargo_target = app / "cargo"
    command(tools["cargo"], "build", "--release", "--locked", "--target-dir", cargo_target,
            "--manifest-path", root / "src/cluster/Cargo.toml")
    cluster = cargo_target / "release" / f"runnermeld-cluster{ext}"
    data.mkdir(parents=True, exist_ok=True)
    cfg = app / f"boot-{args.port}.json"
    config = configure(root / "kernel_boot.json", node, python, cluster, data, args.port, library)
    specs = app / f"domains-{args.port}"
    specs.mkdir(exist_ok=True)
    for domain in config["domains"]:
        path = specs / f'{domain["domain_id"]}.json'
        path.write_text(json.dumps(domain,indent=2)+"\n", encoding="utf-8")
        command(exe, "--check", path, cwd=root)
    cfg.write_text(json.dumps(config,indent=2)+"\n",encoding="utf-8")
    if args.prepare_only:
        print(f"Prepared and checked {cfg}", flush=True)
        return
    start_instance(exe, config, specs, root, args.port)


def start_instance(exe, config, specs, root, port):
    """Only launch the kernel and ask its native supervisor to assemble domains."""
    pipe = "runnermeld-" + hashlib.sha256(config["db_path"].encode()).hexdigest()[:16]
    token = secrets.token_hex(32)
    env = dict(os.environ, ATELIER_CONTROL_TOKEN=token)
    process = subprocess.Popen([str(exe), "--db", config["db_path"], "--root", config["project_root"],
                                "--control-pipe", pipe, "--control-token", token], cwd=root)
    def control(*args):
        p = subprocess.run([str(exe),"control",*map(str,args),"--pipe",pipe],env=env,
                           capture_output=True,text=True,encoding="utf-8")
        if p.returncode:
            raise ValueError(p.stderr or p.stdout or "Kernel control failed")
        reply=json.loads(p.stdout)
        if not reply.get("ok"):
            raise ValueError(str(reply))
        return reply["data"]
    def domains():
        return {d["domain_id"]:d for d in control("list")["domains"]}
    try:
        deadline=time.monotonic()+30
        while True:
            if process.poll() is not None:
                raise ValueError(f"Kernel exited during startup ({process.returncode})")
            try:
                current=domains()
                break
            except (ValueError,OSError):
                if time.monotonic()>=deadline: raise
                time.sleep(.2)
        # An existing assembly belongs to the kernel; don't attach a second copy.
        for d in config["domains"]:
            name=d["domain_id"]
            if name not in current:
                control("attach","--spec",specs/f"{name}.json")
        deadline=time.monotonic()+60
        wanted={d["domain_id"] for d in config["domains"]}
        while True:
            current=domains()
            if all(current.get(name,{}).get("status")=="active" for name in wanted): break
            if any(current.get(name,{}).get("status")=="faulted" for name in wanted):
                raise ValueError("A RunnerMeld domain failed startup: "+str({n:current.get(n,{}).get("status") for n in wanted}))
            if process.poll() is not None or time.monotonic()>=deadline:
                raise ValueError("RunnerMeld domain startup did not complete")
            time.sleep(.2)
        print(f"RunnerMeld: http://127.0.0.1:{port}/ — Ctrl+C to stop",flush=True)
        code=process.wait()
        if code: raise ValueError(f"Kernel exited ({code})")
    except KeyboardInterrupt:
        # The foreground console delivers Ctrl+C to the kernel as well.
        # Let it close its persisted assembly; do not detach the domains.
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.terminate()
            process.wait()
        raise
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait()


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
                        help="Read and cache verified provider dependency files")
    deploy.add_argument("--kernel-runtime", type=Path, default=os.environ.get("RUNNERMELD_KERNEL_RUNTIME"), help="Matching ABI 2 native runtime directory (or RUNNERMELD_KERNEL_RUNTIME)")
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
