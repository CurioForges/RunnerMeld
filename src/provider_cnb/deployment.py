"""Validate pinned CNB deployment artifacts and render the fixed native bootstrap."""
from __future__ import annotations

import json
import re
import shlex
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


@dataclass(frozen=True)
class HostArtifact:
    arch: str
    url: str
    sha256: str


def load_artifacts(path):
    if not path:
        return {}
    file = Path(path)
    with file.open(encoding="utf-8") as source:
        doc = json.loads(source.read(16_385))
    if not isinstance(doc, dict) or not set(doc) <= {"x64", "arm64"}:
        raise ValueError("Invalid CNB host manifest")
    out = {}
    for arch, row in doc.items():
        if not isinstance(row, dict) or set(row) != {"url", "sha256"}:
            raise ValueError("Invalid CNB host artifact")
        url, sha = row["url"], row["sha256"]
        if not isinstance(url, str) or len(url) > 1024 or any(c.isspace() for c in url):
            raise ValueError("Invalid CNB host artifact URL")
        parts = urlsplit(url)
        if (parts.scheme != "https" or not parts.hostname or parts.username or parts.password
                or parts.query or parts.fragment or not parts.path
                or not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha)):
            raise ValueError("A public HTTPS URL with an exact CNB artifact digest is required")
        out[arch] = HostArtifact(arch, url, sha)
    return out


def bootstrap_script(artifact: HostArtifact) -> str:
    if artifact.arch not in {"x64", "arm64"}:
        raise ValueError("Invalid CNB host architecture")
    return f"""set -eu
umask 077
root=$(mktemp -d /var/tmp/runnermeld-cnb-bundle.XXXXXXXX)
trap 'rm -rf -- "$root"' EXIT
curl --silent --show-error --fail --location --proto '=https' --proto-redir '=https' --max-time 35 --max-filesize 67108864 -o "$root/artifact.zip" {shlex.quote(artifact.url)}
python3 -I - "$root" {shlex.quote(artifact.sha256)} {artifact.arch} <<'PYCODE'
import hashlib, json, pathlib, re, sys, zipfile
root = pathlib.Path(sys.argv[1])
artifact = root / "artifact.zip"
with artifact.open("rb") as stream:
    if hashlib.file_digest(stream, "sha256").hexdigest() != sys.argv[2]:
        raise ValueError("CNB host artifact digest mismatch")
with zipfile.ZipFile(artifact) as bundle:
    rows = bundle.infolist()
    names = [entry.filename for entry in rows]
    if len(rows) > 4000 or len(set(names)) != len(names) or sum(row.file_size for row in rows) > 134217728:
        raise ValueError("Invalid CNB host artifact size")
    for name in names:
        if name not in {{"host.zip", "native-runner", "manifest.json"}} and (
            not name.startswith("lib/") or any(not re.fullmatch(r"[a-zA-Z0-9_.+-]+", part)
            or part in {{".", ".."}} for part in name.split("/"))
        ):
            raise ValueError("Unexpected file in CNB host artifact")
    bundle.extractall(root)
manifest=json.loads((root / "manifest.json").read_text())
if set(manifest) != {{"arch", "host_sha256", "runner_sha256"}} or manifest["arch"] != sys.argv[3]:
    raise ValueError("CNB host artifact does not match architecture")
with (root / "args").open("w") as args:
    for name in ("host_sha256", "runner_sha256"):
        digest=manifest[name]
        if not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{{64}}",digest):
            raise ValueError("Invalid embedded checksum")
        print(digest, file=args)
PYCODE
host_sha=$(sed -n '1p' "$root/args")
runner_sha=$(sed -n '2p' "$root/args")
if id rm-runner >/dev/null 2>&1; then exit 1; fi
/usr/sbin/useradd --create-home --user-group --shell /usr/sbin/nologin rm-runner
python3 -I -S -c 'import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module("provider_cnb.host_job",run_name="__main__")' "$root/lib" --arch {artifact.arch} --account rm-runner --archive "$root/host.zip" --archive-sha256 "$host_sha" --runner "$root/native-runner" --runner-sha256 "$runner_sha"
"""
