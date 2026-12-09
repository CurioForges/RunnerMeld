"""Shared Runner targets and exact Gitea instance identity operations."""
from __future__ import annotations

import json
import re
from urllib.error import HTTPError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


def endpoint(value: str) -> str:
    parts = urlsplit(value.strip())
    if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
        raise ValueError("invalid Gitea endpoint")
    port = parts.port
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    if port and (parts.scheme, port) not in {("http", 80), ("https", 443)}:
        host += f":{port}"
    return urlunsplit((parts.scheme, host, parts.path.rstrip("/"), "", ""))


def parameters(data: object) -> dict:
    if not isinstance(data, dict) or data.get("mode") != "ephemeral":
        raise ValueError("expected ephemeral Runner parameters")
    url, name, labels = (data.get(key) for key in ("url", "name", "labels"))
    if not isinstance(url, str) or not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,96}", name):
        raise ValueError("invalid Runner target or name")
    if not isinstance(labels, list) or not 1 <= len(labels) <= 32 or any(
        not isinstance(x, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}(:host)?", x) for x in labels
    ):
        raise ValueError("invalid host-mode labels")
    return {"url": endpoint(url), "name": name, "labels": labels, "mode": "ephemeral"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def gitea_runner(target: dict, admin: str, rid: int, method: str = "GET") -> dict | None:
    req = Request(f"{target['url']}/api/v1/admin/actions/runners/{rid}", method=method,
                  headers={"Authorization": f"token {admin}", "Accept": "application/json"})
    try:
        with build_opener(NoRedirect()).open(req, timeout=10) as reply:
            if method == "DELETE":
                if reply.status != 204:
                    raise ValueError("Runner delete not confirmed")
                return None
            row = json.loads(reply.read(65536))
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    if not isinstance(row, dict) or row.get("id") != rid or row.get("name") != target["name"] or row.get("ephemeral") is not True:
        raise ValueError("Gitea Runner identity conflict")
    if not isinstance(row.get("busy"), bool) or not isinstance(row.get("status"), str):
        raise ValueError("unverifiable Gitea Runner state")
    return row


def gitea_owned_runner(target: dict, admin: str, marker: str) -> int | None:
    """Recover only a specific ephemeral instance Runner with the allocation marker."""
    req = Request(f"{target['url']}/api/v1/admin/actions/runners",
                  headers={"Authorization": f"token {admin}", "Accept": "application/json"})
    with build_opener(NoRedirect()).open(req, timeout=10) as reply:
        body = json.loads(reply.read(4 * 1024 * 1024 + 1))
        if "Link" in reply.headers:
            raise ValueError("Runner list is not a complete identity observation")
    rows = body.get("runners") if isinstance(body, dict) else None
    total = body.get("total_count") if isinstance(body, dict) else None
    if not isinstance(rows, list) or type(total) is not int or total != len(rows):
        raise ValueError("Runner list is not a complete identity observation")
    if any(not isinstance(row, dict) or not isinstance(row.get("name"), str) for row in rows):
        raise ValueError("Malformed Runner list")
    matches = [row for row in rows if row["name"] == target["name"]]
    if not matches:
        return None  # Not positive proof of an absent registration.
    if len(matches) != 1:
        raise ValueError("Gitea Runner name is ambiguous")
    candidate = matches[0]
    rid = candidate.get("id")
    if type(rid) is not int or rid <= 0:
        raise ValueError("Invalid Gitea Runner identity")
    exact = gitea_runner(target, admin, rid)
    if exact is None:
        return None
    labels = exact.get("labels")
    if not isinstance(labels, list) or marker not in {
        label.get("name") for label in labels if isinstance(label, dict) and isinstance(label.get("name"), str)
    }:
        raise ValueError("Gitea Runner has no allocation marker")
    return rid
