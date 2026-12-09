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


_RUNNER_PAGE_SIZE = 50
_MAX_RUNNER_PAGES = 200


def _has_marker(row: dict, marker: str) -> bool:
    labels = row.get("labels")
    if labels is None:
        return False
    if not isinstance(labels, list) or any(
        not isinstance(label, dict) or not isinstance(label.get("name"), str) for label in labels
    ):
        raise ValueError("Invalid Gitea Runner labels")
    return any(label["name"] == marker for label in labels)


def _runner_inventory(target: dict, admin: str, marker: str) -> dict[int, tuple[str, bool]]:
    url = f"{target['url']}/api/v1/admin/actions/runners"
    opener = build_opener(NoRedirect())
    inventory = {}
    total = None
    for page in range(1, _MAX_RUNNER_PAGES + 1):
        req = Request(f"{url}?page={page}&limit={_RUNNER_PAGE_SIZE}",
                      headers={"Authorization": f"token {admin}", "Accept": "application/json"})
        with opener.open(req, timeout=10) as reply:
            raw = reply.read(4 * 1024 * 1024 + 1)
            if len(raw) > 4 * 1024 * 1024:
                raise OSError("Gitea Runner page exceeded its size bound")
            try:
                body = json.loads(raw)
            except (ValueError, RecursionError) as exc:
                raise OSError("Invalid Gitea Runner page") from exc
        rows = body.get("runners") if isinstance(body, dict) else None
        count = body.get("total_count") if isinstance(body, dict) else None
        if (not isinstance(rows, list) or type(count) is not int or count < 0
                or (total is not None and count != total) or len(inventory) + len(rows) > count
                or (not rows and len(inventory) != count)):
            raise OSError("Gitea Runner inventory is incomplete or changed during pagination")
        total = count
        for row in rows:
            if (not isinstance(row, dict) or not isinstance(row.get("name"), str)
                    or type(row.get("id")) is not int or row["id"] <= 0):
                raise OSError("Malformed Gitea Runner inventory")
            rid = row["id"]
            if rid in inventory:
                raise OSError("Gitea Runner pagination repeated an identity")
            inventory[rid] = (row["name"], _has_marker(row, marker))
        if len(inventory) == total:
            return inventory
    raise OSError("Gitea Runner inventory exceeded its page bound")


def gitea_owned_runner(target: dict, admin: str, marker: str) -> int | None:
    """Return an exact ephemeral Runner, or None after a stable full absence check."""
    inventory = _runner_inventory(target, admin, marker)
    matches = [(rid, name, owned) for rid, (name, owned) in inventory.items()
               if name == target["name"] or owned]
    if not matches:
        # Gitea has no snapshot cursor. Recheck absence against the same
        # inventory so a disappearing/moving page cannot silently close debt.
        if _runner_inventory(target, admin, marker) != inventory:
            raise OSError("Gitea Runner inventory changed during absence verification")
        return None
    if len(matches) != 1 or matches[0][1:] != (target["name"], True):
        raise ValueError("Gitea Runner name or allocation marker is ambiguous")
    rid = matches[0][0]
    exact = gitea_runner(target, admin, rid)
    if exact is None:
        raise OSError("Gitea Runner vanished between inventory and identity read")
    if not _has_marker(exact, marker):
        raise ValueError("Gitea Runner has no allocation marker")
    return rid
