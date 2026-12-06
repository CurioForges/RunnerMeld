"""RunnerMeld's host-executor environment, executed before act_runner starts."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile


PROFILE = "runnermeld-base-v2"
RUNNER_VERSION = "0.2.13"
NODE_VERSION = "22.23.5"
NODE_HASHES = {
    ("linux", "x64"): "c54118104acc524633b5abe106bbf44a53126ec8b4e5fa105cb92b5d7de8a1a1",
    ("linux", "arm64"): "8bd3dc69eee8f3f226315a80d7d1d4faccf217a4c8fae500168ac2e38f3bdba3",
    ("macos", "x64"): "c53383238206b9ae4db23c5d8a63645e2e753bec8ab51a49cc81939aa64e9422",
    ("macos", "arm64"): "e7131995759b61a0170b646010d2ad35a5d37b4cb0d471f3e8317eac6f742f3d",
    ("windows", "x64"): "4a191082e9706866830379d577d2cc8a50c776fcd9436a8d061b063ed0d9a0e3",
    ("windows", "arm64"): "c1856817f611738c77534efbff8a5a17990593eab24046bc8d2c23a77a160d13",
}
JQ_VERSION = "1.8.2"
JQ_HASHES = {
    ("linux", "x64"): "b1c22172dd303f3be49e935aa56aa48a8b7a46e0bc838b4997d3bb451495870f",
    ("linux", "arm64"): "8b85c817833814ddca00a144c33705546355afccf0cf39b188f3cdb48b852309",
    ("macos", "x64"): "e94b266e3c26690550006abe63152b782280f4e14374accdf04cbde844f00bc0",
    ("macos", "arm64"): "2d75340ba57a4b4b4c8708a21c2dc8e958a48aaa8bba13b27f77f6e4c0eca07e",
    ("windows", "x64"): "a6fc67fedaf9128a3309a1e2ebb8b986aeccf70122ee46d2cb4849e423f0c627",
    ("windows", "arm64"): "083b5377392bc57cf27052b6d20a2d927770683bca844632901ff38b4b7b0ac7",
}
PIP_WHEEL_URL = (
    "https://files.pythonhosted.org/packages/44/3c/"
    "d717024885424591d5376220b5e836c2d5293ce2011523c9de23ff7bf068/pip-25.3-py3-none-any.whl"
)
PIP_HASH = "9655943313a94722b7774661c21049070f6bbb0a1516bf02f7c8d5d9201514cd"


def output(command):
    return subprocess.check_output(command, text=True, stderr=subprocess.STDOUT).strip()


def download(url, destination):
    subprocess.run(
        ["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "2",
         "--connect-timeout", "15", "--max-time", "90", "--output", str(destination), url],
        check=True,
    )


def cached_download(url, target, digest, executable=False):
    if target.is_file():
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as temporary:
        artifact = Path(temporary) / target.name
        download(url, artifact)
        if hashlib.sha256(artifact.read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"{target.name} checksum mismatch")
        if executable:
            artifact.chmod(0o755)
        artifact.replace(target)


def prepend_env(name, path):
    existing = os.environ.get(name)
    os.environ[name] = str(path) + (os.pathsep + existing if existing else "")


def prepare_ci_tools(os_name, arch, work):
    jq_command = ["jq", "--version"]
    try:
        jq = output(jq_command)
    except (OSError, subprocess.CalledProcessError):
        cpu = "amd64" if arch == "x64" else arch
        suffix = ".exe" if os_name == "windows" else ""
        artifact = f"jq-{os_name}-{cpu}{suffix}"
        binary = work / f"jq-{JQ_VERSION}" / f"jq{suffix}"
        cached_download(f"https://github.com/jqlang/jq/releases/download/jq-{JQ_VERSION}/{artifact}",
                        binary, JQ_HASHES[(os_name, arch)], executable=True)
        prepend_env("PATH", binary.parent)
        jq = output(jq_command)

    pip_command = [sys.executable, "-m", "pip", "--version"]
    try:
        pip = output(pip_command)
    except (OSError, subprocess.CalledProcessError):
        wheel = work / PIP_WHEEL_URL.rsplit("/", 1)[1]
        cached_download(PIP_WHEEL_URL, wheel, PIP_HASH)
        prepend_env("PYTHONPATH", wheel)
        pip = output(pip_command)
    return jq, pip.split()[1]


def versions(windows, arch):
    node_arch, node = output(["node", "-p", "process.arch + ' ' + process.versions.node"]).split()
    if node_arch != arch or node.split(".")[0] != NODE_VERSION.split(".")[0]:
        raise ValueError(f"expected Node.js {NODE_VERSION.split('.')[0]} on {arch}")
    npm = output(["npm.cmd" if windows else "npm", "--version"])
    return node, npm


def prepare(os_name, arch, work):
    actual_os = {"Linux": "linux", "Darwin": "macos", "Windows": "windows"}.get(platform.system())
    actual_arch = {"x86_64": "x64", "amd64": "x64", "aarch64": "arm64", "arm64": "arm64"}.get(
        platform.machine().lower()
    )
    if (actual_os, actual_arch) != (os_name, arch) or (os_name, arch) not in NODE_HASHES:
        raise RuntimeError(f"expected {os_name}/{arch}, detected {actual_os}/{actual_arch}")
    if sys.version_info < (3, 9):
        raise RuntimeError("Python 3.9 or newer is required")
    windows = os_name == "windows"
    shells = ["pwsh", "powershell"] if windows else ["bash"]
    for tool in ["git", "curl", "tar", *shells]:
        if not shutil.which(tool):
            raise RuntimeError(f"required host tool missing: {tool}")
    output(["git", "--version"])
    output(["curl", "--version"])
    output(["tar", "--version"])
    for shell in shells:
        output([shell, "-NoProfile", "-Command", "exit 0"] if windows else [shell, "-c", "true"])

    try:
        node, npm = versions(windows, arch)
    except (OSError, subprocess.CalledProcessError, ValueError):
        distribution_os = {"macos": "darwin", "windows": "win"}.get(os_name, os_name)
        distribution = f"node-v{NODE_VERSION}-{distribution_os}-{arch}"
        ext = "zip" if windows else "tar.gz"
        install = work / distribution
        node_bin = install if windows else install / "bin"
        if not (node_bin / ("node.exe" if windows else "node")).is_file():
            with tempfile.TemporaryDirectory(dir=work) as temporary:
                archive = Path(temporary) / f"{distribution}.{ext}"
                download(f"https://nodejs.org/dist/v{NODE_VERSION}/{archive.name}", archive)
                if hashlib.sha256(archive.read_bytes()).hexdigest() != NODE_HASHES[(os_name, arch)]:
                    raise RuntimeError("Node.js distribution checksum mismatch")
                subprocess.run(["tar", "-xf", str(archive), "-C", temporary], check=True)
                (Path(temporary) / distribution).rename(install)
        prepend_env("PATH", node_bin)
        node, npm = versions(windows, arch)
    jq, pip = prepare_ci_tools(os_name, arch, work)
    return {"profile": PROFILE, "os": os_name, "arch": arch, "node": node, "npm": npm, "jq": jq, "pip": pip}


def launch(os_name, arch, work):
    labels = [label.strip() for label in os.environ["RM_LABELS"].split(",") if label.strip()]
    if any(":" in label and label.split(":", 1)[1] != "host" for label in labels):
        raise SystemExit("runner environment requires host executor labels")
    labels = [label if ":" in label else f"{label}:host" for label in labels]
    suffix = ".exe" if os_name == "windows" else ""
    runner = work / ("act_runner" + suffix)
    release_os = "darwin" if os_name == "macos" else os_name
    release_arch = "amd64" if arch == "x64" else arch
    release = f"act_runner-{RUNNER_VERSION}-{release_os}-{release_arch}{suffix}"
    download(f"https://dl.gitea.com/gitea-runner/{RUNNER_VERSION}/{release}", runner)
    runner.chmod(0o755)
    registration = subprocess.run(
        [str(runner), "register", "--no-interactive", "--instance", os.environ["RM_ENDPOINT"],
         "--token", os.environ.pop("RM_TOKEN"), "--name", os.environ["RM_INSTANCE_NAME"],
         "--labels", ",".join(labels), "--ephemeral"],
        cwd=work,
    )
    if registration.returncode:
        sys.exit(registration.returncode)
    subprocess.run([str(runner), "daemon"], cwd=work, check=True)


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("mode", choices=["prepare", "bootstrap"])
    cli.add_argument("os")
    cli.add_argument("arch")
    cli.add_argument("work", type=Path)
    args = cli.parse_args()
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    try:
        evidence = prepare(args.os, args.arch, work)
        if args.mode == "prepare":
            print(json.dumps({"path": os.environ["PATH"], "pythonpath": os.environ.get("PYTHONPATH"), **evidence}),
                  flush=True)
        else:
            print(json.dumps(evidence), flush=True)
    except (RuntimeError, OSError, subprocess.CalledProcessError, ValueError) as error:
        cli.exit(1, f"{PROFILE} preparation failed: {error}\n")
    if args.mode == "bootstrap":
        os.environ["RUNNERMELD_ENVIRONMENT"] = PROFILE
        launch(args.os, args.arch, work)


if __name__ == "__main__":
    main()
