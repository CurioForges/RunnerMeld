"""GetMac (Apple M4 macOS ARM64) compute Provider domain implementing the 10-handler contract."""

from __future__ import annotations

import asyncio
import uuid
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any

from atelier_sdk import AtelierDomain, DomainExecutionFailed, DomainRequestError

from .client import GetMacApiError, GetMacClient
from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_quota_from_usage,
    build_settings_schema,
    default_config,
    default_quota,
    default_specs,
    is_configured,
    mask_secret_hint,
    recompute_spec_admission,
    utc_now,
    validate_config_update,
)

domain = AtelierDomain("provider_getmac")


def _fail(code: str, message: str, *, retryable: bool = False, details: dict[str, Any] | None = None):
    raise DomainExecutionFailed(
        {
            "error": {
                "code": code,
                "message": message,
                "retryable": retryable,
                "details": details or {},
            }
        }
    )


def _extract_rows(result: Any) -> list[dict[str, Any]]:
    if not isinstance(result, dict):
        return []
    raw = result.get("records")
    if raw is None:
        raw = result.get("rows")
    if raw is None:
        raw = result.get("items")
    if not isinstance(raw, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        data = item.get("data")
        rows.append(data if isinstance(data, dict) else item)
    return rows


class GetMacComputeProvider:
    """GetMac Apple M4 macOS VM compute provider backed by `store_provider_getmac`."""

    def __init__(self, sdk_domain: Any, client_factory=GetMacClient) -> None:
        self.sdk = sdk_domain
        self._client_factory = client_factory
        self.lock = asyncio.Lock()
        self.config: dict[str, Any] = default_config()
        self.specs: dict[str, dict[str, Any]] = default_specs()
        self.quota: dict[str, Any] = default_quota()
        self.resources: dict[str, dict[str, Any]] = {}
        self.op_dedup: dict[str, dict[str, Any]] = {}
        self.meta: dict[str, Any] = {}
        self._ephemeral_access: dict[str, dict[str, Any]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._managed_ssh_key_path: str = ""
        self._managed_ssh_public_key: str = ""

    def _ensure_managed_ssh_keypair(self) -> tuple[str, str]:
        """Auto-generate a dedicated ed25519 keypair once under data/provider_getmac/."""
        import os
        import subprocess

        key_dir = os.path.abspath(os.path.join("data", "provider_getmac"))
        os.makedirs(key_dir, exist_ok=True)
        priv_path = os.path.join(key_dir, "id_ed25519")
        pub_path = priv_path + ".pub"
        if not (os.path.isfile(priv_path) and os.path.isfile(pub_path)):
            try:
                if os.path.isfile(priv_path):
                    os.remove(priv_path)
                if os.path.isfile(pub_path):
                    os.remove(pub_path)
                subprocess.run(
                    ["ssh-keygen", "-t", "ed25519", "-N", "", "-C", "runnermeld-getmac", "-f", priv_path, "-q"],
                    check=True,
                    capture_output=True,
                )
            except Exception as exc:  # noqa: BLE001
                self.sdk.logger.warn(f"Failed to auto-generate GetMac SSH keypair: {exc}", component=PROVIDER_ID)
                return "", ""
        try:
            with open(pub_path, "r", encoding="utf-8") as fh:
                pub_text = fh.read().strip()
        except OSError:
            pub_text = ""
        self._managed_ssh_key_path = priv_path
        self._managed_ssh_public_key = pub_text
        return priv_path, pub_text

    def _make_client(self) -> GetMacClient:
        return self._client_factory(
            usage_base=self.config["usage_base"],
            api_base=self.config["api_base"],
            usage_token=self.config.get("usage_api_token", ""),
            cloud_api_key=self.config.get("cloud_api_key", ""),
        )

    def _spawn(self, coro) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def bootstrap(self) -> None:
        async with self.lock:
            cfg_rows = _extract_rows(await self.sdk.storage_query(record_id="global"))
            if cfg_rows:
                self.config = {**default_config(), **cfg_rows[0]}

            spec_rows = _extract_rows(await self.sdk.storage_query(category="spec"))
            if spec_rows:
                self.specs = {str(s["spec_id"]): s for s in spec_rows if isinstance(s.get("spec_id"), str)}
            else:
                self.specs = default_specs()

            quota_rows = _extract_rows(await self.sdk.storage_query(record_id="current"))
            if quota_rows:
                self.quota = quota_rows[0]
            else:
                self.quota = default_quota()

            res_rows = _extract_rows(await self.sdk.storage_query(category="resource"))
            self.resources = {
                str(r["resource_id"]): r for r in res_rows if isinstance(r.get("resource_id"), str)
            }

            op_rows = _extract_rows(await self.sdk.storage_query(category="op_dedup"))
            self.op_dedup = {
                str(o["operation_id"]): o for o in op_rows if isinstance(o.get("operation_id"), str)
            }

            self._ensure_managed_ssh_keypair()
            await self._persist_all_locked()

    async def _persist_all_locked(self) -> None:
        for dim in self.quota.get("dimensions") or []:
            if dim.get("name") == "getmac_m4_minutes":
                dim["soft_limit_remaining"] = int(self.config["minutes_soft_remaining"])
                dim["hard_limit_remaining"] = int(self.config["minutes_hard_remaining"])
        self.meta = recompute_spec_admission(self.config, self.quota, self.specs, self.resources)
        await self.sdk.storage_insert("global", "config", self.config, upsert=True)
        await self.sdk.storage_insert("state", "provider_meta", self.meta, upsert=True)
        await self.sdk.storage_insert("current", "quota", self.quota, upsert=True)
        for sid, spec in self.specs.items():
            await self.sdk.storage_insert(f"spec:{sid}", "spec", spec, upsert=True)
        for rid, res in self.resources.items():
            await self.sdk.storage_insert(f"res:{rid}", "resource", res, upsert=True)

    async def _notify_changed(self, category: str, record_id: str | None = None) -> None:
        try:
            await self.sdk.notify(
                "info",
                f"{PROVIDER_ID} {category} updated",
                title="StateChanged",
                details={"category": category, "record_id": record_id},
            )
        except Exception:  # noqa: BLE001
            pass

    async def register_settings_with_ui(self) -> None:
        try:
            await self.sdk.request(
                "web.register_settings_schema",
                "RegisterSettingsSchema",
                {},
                build_settings_schema(),
                timeout=3.0,
            )
            self.sdk.logger.info("Registered GetMac settings schema with web host", component=PROVIDER_ID)
        except (DomainRequestError, Exception):  # noqa: BLE001
            pass

    def get_config_schema(self) -> dict[str, Any]:
        return build_settings_schema()

    def get_redacted_config(self) -> dict[str, Any]:
        values = deepcopy(self.config)
        for key in ("usage_api_token", "cloud_api_key"):
            raw = str(values.get(key) or "")
            values[key] = ""
            values[f"{key}_configured"] = bool(raw)
            values[f"{key}_hint"] = mask_secret_hint(raw)
        if not self._managed_ssh_public_key:
            self._ensure_managed_ssh_keypair()
        values["ssh_public_key"] = self._managed_ssh_public_key
        return {"values": values}

    async def set_config(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        values = data.get("values") if isinstance(data.get("values"), dict) else data
        op_id = str(data.get("operation_id") or "")

        should_reconcile = False
        async with self.lock:
            if op_id and op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            try:
                next_cfg = validate_config_update(self.config, values)
            except ValueError as exc:
                _fail("invalid_request", str(exc))

            self.config = next_cfg
            if "macos-arm64" in self.specs:
                self.specs["macos-arm64"]["image"] = self.config.get("image", "macos-15")
            should_reconcile = is_configured(self.config) and bool(self.config.get("enabled", True))
            await self._persist_all_locked()
            result = {
                "updated": True,
                "provider_status": self.meta["status"],
                "values": self.get_redacted_config()["values"],
            }
            if op_id:
                rec = {"operation_id": op_id, "action": "set_config", "result": result, "updated_at": utc_now()}
                self.op_dedup[op_id] = rec
                await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        if should_reconcile:
            try:
                await self.reconcile({"quota_only": False})
            except DomainExecutionFailed as exc:
                self.sdk.logger.warn(
                    f"GetMac post-save reconcile failed: {exc.payload.get('error', {}).get('message', '')}",
                    component=PROVIDER_ID,
                )

        await self._notify_changed("spec", "state")
        return result

    async def set_enabled(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not isinstance(data.get("enabled"), bool):
            _fail("invalid_request", "enabled 必须为布尔值")
        enabled = data["enabled"]
        spec_id = data.get("spec_id")
        op_id = str(data.get("operation_id") or "")

        async with self.lock:
            if op_id and op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            if spec_id is not None:
                sid = str(spec_id)
                if sid not in self.specs:
                    _fail("not_found", f"未知算力规格 '{sid}'")
                self.specs[sid]["enabled"] = enabled
            else:
                self.config["enabled"] = enabled
            await self._persist_all_locked()
            result = {
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "enabled": enabled,
                "provider_status": self.meta["status"],
            }
            if op_id:
                rec = {"operation_id": op_id, "action": "set_enabled", "result": result, "updated_at": utc_now()}
                self.op_dedup[op_id] = rec
                await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("spec", f"spec:{spec_id}" if spec_id else "state")
        return result

    async def create_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        client_ref = str(data.get("client_ref") or "").strip()
        spec_id = str(data.get("spec_id") or "").strip()
        if not op_id or not client_ref or not spec_id:
            _fail("invalid_request", "create_resource 必须提供 operation_id、client_ref 与 spec_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            for existing in self.resources.values():
                if existing.get("client_ref") == client_ref and existing.get("state") in ACTIVE_RESOURCE_STATES:
                    return {
                        "resource_id": existing["resource_id"],
                        "spec_id": existing["spec_id"],
                        "state": existing["state"],
                        "idempotent_hit": True,
                    }
            if spec_id not in self.specs:
                _fail("not_found", f"未知算力规格 '{spec_id}'")
            self.meta = recompute_spec_admission(self.config, self.quota, self.specs, self.resources)
            spec = self.specs[spec_id]
            if not self.config.get("enabled", True) or not spec.get("enabled", True):
                _fail("disabled", f"厂商或规格 '{spec_id}' 已停用")
            if not str(self.config.get("cloud_api_key") or "").strip() or not str(self.config.get("project_id") or "").strip():
                _fail("disabled", "GetMac 尚未配置 Cloud API Key 或 project_id")
            if not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason == "quota_unavailable" else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail("capacity_unavailable", f"规格 '{spec_id}' 并发容量已达上限", retryable=True)

            project_id = self.config["project_id"]
            image = str(spec.get("image") or self.config.get("image") or "macos-15")
            client = self._make_client()

            res_id = f"gm-{uuid.uuid4().hex[:8]}"
            now = utc_now()
            resource = {
                "resource_id": res_id,
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "lifecycle_mode": "ephemeral",
                "state": "creating",
                "client_ref": client_ref,
                "provider_instance_ref": None,
                "image": image,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            self.resources[res_id] = resource
            await self._persist_all_locked()

        try:
            inst = await client.create_instance(project_id, image=image, name=res_id)
            inst_id = str(inst.get("id") or inst.get("instance_id") or "").strip()
            inst_state = str(inst.get("status") or inst.get("state") or "").lower()
        except GetMacApiError as exc:
            async with self.lock:
                if res_id in self.resources:
                    self.resources[res_id]["state"] = "failed"
                    self.resources[res_id]["last_error"] = str(exc)
                    self.resources[res_id]["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            _fail("provider_error", str(exc), retryable=exc.retryable)

        initial_state = "ready" if inst_state in ("running", "ready") else "creating"
        async with self.lock:
            res = self.resources[res_id]
            res["provider_instance_ref"] = inst_id or None
            res["state"] = initial_state
            res["updated_at"] = utc_now()
            if initial_state == "ready" and inst_id:
                self._ephemeral_access[res_id] = {
                    "protocol": "ssh",
                    "instance_id": inst_id,
                    "host": str(inst.get("ssh_host") or inst.get("host") or ""),
                    "port": int(inst.get("ssh_port") or 22),
                    "user": str(inst.get("ssh_user") or "runner"),
                }
            await self._persist_all_locked()
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": initial_state,
                "provider_instance_ref": inst_id or None,
            }
            rec = {"operation_id": op_id, "action": "create_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.info(
            f"GetMac created instance {inst_id} ({res_id}, spec={spec_id})",
            component=PROVIDER_ID,
        )
        startup_script = str(data.get("startup_script") or "")
        startup_env = data.get("startup_env") if isinstance(data.get("startup_env"), dict) else {}
        if initial_state in ("creating", "ready") and inst_id:
            self._spawn(self._poll_instance_ready(res_id, inst_id))
            if startup_script.strip():
                self._spawn(self._run_startup_via_ssh(res_id, inst_id, startup_script, startup_env))
        return result

    def _resolve_ssh_key_path(self) -> str | None:
        import os

        if not self._managed_ssh_key_path or not os.path.isfile(self._managed_ssh_key_path):
            self._ensure_managed_ssh_keypair()
        if self._managed_ssh_key_path and os.path.isfile(self._managed_ssh_key_path):
            return self._managed_ssh_key_path
        configured = str(self.config.get("ssh_private_key_path") or "").strip()
        if configured:
            expanded = os.path.expanduser(configured)
            if os.path.isfile(expanded):
                return expanded
        return None

    async def _run_startup_via_ssh(
        self,
        res_id: str,
        inst_id: str,
        startup_script: str,
        startup_env: dict[str, Any],
    ) -> None:
        """Connect to GetMac SSH gateway (`<inst_id>@ssh.getmac.io:22`) and execute startup_script."""
        import os
        import time

        key_path = self._resolve_ssh_key_path()
        if not key_path:
            msg = "未找到 GetMac SSH 私钥；请在 https://cloud.getmac.io/ssh-keys 添加公钥并在设置中填写 ssh_private_key_path"
            async with self.lock:
                res = self.resources.get(res_id)
                if res and res.get("state") in ("creating", "ready"):
                    res["state"] = "failed"
                    res["last_error"] = msg
                    res["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            self.sdk.logger.warn(f"GetMac SSH bootstrap aborted for {inst_id}: {msg}", component=PROVIDER_ID)
            return

        # Build env exports + script delivered strictly via stdin (never in argv)
        env_lines: list[str] = []
        for k, v in startup_env.items():
            ks = str(k).strip()
            if not ks or not all(ch.isalnum() or ch == "_" for ch in ks):
                continue
            vs = str(v).replace("'", "'\"'\"'")
            env_lines.append(f"export {ks}='{vs}'")
        payload = ("\n".join(env_lines) + "\n" + startup_script + "\n").encode("utf-8")

        null_hosts = "NUL" if os.name == "nt" else "/dev/null"
        cmd = [
            "ssh",
            "-o", "StrictHostKeyChecking=no",
            "-o", f"UserKnownHostsFile={null_hosts}",
            "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=10",
            "-o", "ServerAliveInterval=15",
            "-o", "ServerAliveCountMax=4",
            "-i", key_path,
            f"{inst_id}@ssh.getmac.io",
            "bash -s",
        ]

        # Phase 1: wait for VM to leave `creating` (pending) and reach `ready` (running) — up to 20m
        for _ in range(240):
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
                if res.get("state") == "ready":
                    break
            await asyncio.sleep(5.0)
        else:
            async with self.lock:
                res = self.resources.get(res_id)
                if res and res.get("state") == "creating":
                    res["state"] = "failed"
                    res["last_error"] = "等待 GetMac 虚拟机进入 running 状态超时（20分钟）"
                    res["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            self.sdk.logger.warn(f"GetMac VM {inst_id} ({res_id}) stayed pending > 20m", component=PROVIDER_ID)
            return

        # Phase 2: VM is running; connect via ssh.getmac.io:22 (up to 5m retry window)
        last_err = ""
        for attempt in range(1, 61):
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
            t0 = time.monotonic()
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                _, stderr_bytes = await proc.communicate(payload)
                rc = proc.returncode or 0
                elapsed = time.monotonic() - t0
                stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
            except Exception as exc:
                rc = 255
                elapsed = time.monotonic() - t0
                stderr_text = str(exc)

            if rc == 0:
                async with self.lock:
                    res = self.resources.get(res_id)
                    if res and res.get("state") in ("creating", "ready"):
                        res["state"] = "released"
                        res["updated_at"] = utc_now()
                        await self._persist_all_locked()
                await self._notify_changed("resource", f"res:{res_id}")
                self.sdk.logger.info(
                    f"GetMac SSH startup completed for {inst_id} ({res_id}, elapsed={elapsed:.1f}s)",
                    component=PROVIDER_ID,
                )
                self._spawn(self._post_release_quota_refresh())
                return

            last_err = stderr_text[:240] if stderr_text else f"ssh exit code {rc}"
            # Early boot rejects SSH (rc=255 in < 15s); retry until VM is reachable
            if rc == 255 and elapsed < 15.0 and attempt < 60:
                await asyncio.sleep(5.0)
                continue

            async with self.lock:
                res = self.resources.get(res_id)
                if res and res.get("state") in ("creating", "ready"):
                    res["state"] = "failed"
                    res["last_error"] = f"GetMac SSH 执行失败 (rc={rc}): {last_err}"
                    res["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            self.sdk.logger.warn(
                f"GetMac SSH bootstrap failed for {inst_id} ({res_id}, rc={rc}): {last_err}",
                component=PROVIDER_ID,
            )
            return

        async with self.lock:
            res = self.resources.get(res_id)
            if res and res.get("state") in ("creating", "ready"):
                res["state"] = "failed"
                res["last_error"] = f"等待 GetMac SSH 网关就绪超时: {last_err}"
                res["updated_at"] = utc_now()
                await self._persist_all_locked()
        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.warn(f"GetMac SSH gateway timed out for {inst_id} ({res_id}): {last_err}", component=PROVIDER_ID)

    async def _poll_instance_ready(self, res_id: str, inst_id: str) -> None:
        client = self._make_client()
        for step in range(240):
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
                cur_state = res.get("state")
            await asyncio.sleep(3.0 if cur_state == "creating" and step < 40 else 15.0)
            try:
                inst = await client.get_instance(inst_id, project_id=str(self.config.get("project_id") or ""))
                st = str(inst.get("status") or inst.get("state") or "").lower()
                if st in ("running", "ready") and cur_state == "creating":
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") != "creating":
                            return
                        res["state"] = "ready"
                        res["updated_at"] = utc_now()
                        self._ephemeral_access[res_id] = {
                            "protocol": "ssh",
                            "instance_id": inst_id,
                            "host": str(inst.get("ssh_host") or inst.get("host") or ""),
                            "port": int(inst.get("ssh_port") or 22),
                            "user": str(inst.get("ssh_user") or "runner"),
                        }
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                elif st in ("terminated", "deleted", "failed"):
                    new_state = "failed" if st == "failed" else "released"
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        res["state"] = new_state
                        if new_state == "failed":
                            res["last_error"] = f"GetMac instance {inst_id} ended with '{st}'"
                        res["updated_at"] = utc_now()
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                    if new_state == "failed":
                        self.sdk.logger.warn(f"GetMac instance {inst_id} ({res_id}) failed", component=PROVIDER_ID)
                    else:
                        self.sdk.logger.info(f"GetMac instance {inst_id} ({res_id}) terminated", component=PROVIDER_ID)
                    self._spawn(self._post_release_quota_refresh())
                    return
            except GetMacApiError:
                pass

    async def acquire_access(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not str(data.get("resource_id") or "").strip():
            _fail("invalid_request", "acquire_access 必须提供 resource_id")
        res_id = str(data["resource_id"]).strip()

        async with self.lock:
            res = self.resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("state") != "ready":
                _fail("conflict", f"计算资源 '{res_id}' 当前处于 {res.get('state')}，仅 ready 状态可签发接入凭据")
            access = deepcopy(self._ephemeral_access.get(res_id)) or {
                "protocol": "ssh",
                "instance_id": str(res.get("provider_instance_ref") or ""),
            }

        lease_exp = (datetime.now(timezone.utc) + timedelta(minutes=60)).isoformat().replace("+00:00", "Z")
        return {"resource_id": res_id, "state": "ready", "access": access, "lease_expires_at": lease_exp}

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "GetMac 仅支持 ephemeral 临时实例，不支持 start_resource")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "GetMac 仅支持 ephemeral 临时实例，请直接调用 release_resource")

    async def release_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        res_id = str(data.get("resource_id") or "").strip()
        if not op_id or not res_id:
            _fail("invalid_request", "release_resource 必须提供 operation_id 与 resource_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            res = self.resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("state") == "released":
                return {"resource_id": res_id, "state": "released", "idempotent_hit": True}
            inst_id = res.get("provider_instance_ref")
            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._persist_all_locked()
            client = self._make_client()

        if inst_id and is_configured(self.config):
            try:
                await client.delete_instance(inst_id, project_id=str(self.config.get("project_id") or ""))
            except GetMacApiError as exc:
                self.sdk.logger.warn(f"GetMac delete_instance({inst_id}) error: {exc}", component=PROVIDER_ID)

        async with self.lock:
            res = self.resources[res_id]
            res["state"] = "released"
            res["updated_at"] = utc_now()
            await self._persist_all_locked()
            result = {"resource_id": res_id, "state": "released"}
            rec = {"operation_id": op_id, "action": "release_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        if is_configured(self.config):
            self._spawn(self._post_release_quota_refresh())
        return result

    async def _post_release_quota_refresh(self) -> None:
        await asyncio.sleep(2.0)
        try:
            await self.reconcile({"quota_only": True})
        except Exception:  # noqa: BLE001
            pass

    async def reconcile(self, data: dict[str, Any]) -> dict[str, Any]:
        quota_only = bool(isinstance(data, dict) and data.get("quota_only"))
        async with self.lock:
            if not is_configured(self.config):
                self.quota = default_quota()
                await self._persist_all_locked()
                return {
                    "provider_id": PROVIDER_ID,
                    "reconciled": False,
                    "provider_status": self.meta["status"],
                    "reason": "unconfigured",
                    "observed_at": utc_now(),
                }
            client = self._make_client()

        try:
            usage_resp = await client.get_usage()
        except GetMacApiError as exc:
            keep_recent = False
            if exc.retryable and self.quota.get("status") == "authoritative" and self.quota.get("observed_at"):
                try:
                    obs = datetime.fromisoformat(str(self.quota["observed_at"]).replace("Z", "+00:00"))
                    if (datetime.now(timezone.utc) - obs).total_seconds() < 1800:
                        keep_recent = True
                except Exception:  # noqa: BLE001
                    keep_recent = False
            if keep_recent:
                self.sdk.logger.warn(
                    f"GetMac usage reconcile transient error (keeping recent authoritative quota): {exc}",
                    component=PROVIDER_ID,
                )
            else:
                async with self.lock:
                    self.quota["status"] = "unknown"
                    self.quota["observed_at"] = utc_now()
                    await self._persist_all_locked()
                await self._notify_changed("quota", "current")
            _fail("provider_error", f"拉取 GetMac 权威用量失败: {exc}", retryable=exc.retryable)

        active_insts: list[tuple[str, str]] = []
        if not quota_only:
            async with self.lock:
                for rid, res in self.resources.items():
                    if res.get("state") in ("creating", "ready") and res.get("provider_instance_ref"):
                        active_insts.append((rid, str(res["provider_instance_ref"])))

        pid_for_query = str(usage_resp.get("project_id") or self.config.get("project_id") or "").strip()
        inst_states: dict[str, str] = {}
        for rid, iid in active_insts:
            try:
                inst = await client.get_instance(iid, project_id=pid_for_query)
                st = str(inst.get("status") or inst.get("state") or "").lower()
                if st:
                    inst_states[rid] = st
            except GetMacApiError as exc:
                if exc.status_code == 404:
                    inst_states[rid] = "deleted"

        res_changed = False
        async with self.lock:
            pid = str(usage_resp.get("project_id") or "").strip()
            if pid:
                self.config["project_id"] = pid
            cap_limit = usage_resp.get("instance_count_limit")
            if isinstance(cap_limit, (int, float)) and int(cap_limit) >= 1 and "macos-arm64" in self.specs:
                self.specs["macos-arm64"]["capacity"] = int(cap_limit)
            for rid, st in inst_states.items():
                res = self.resources.get(rid)
                if res and res.get("state") in ("creating", "ready"):
                    if st in ("terminated", "deleted", "failed"):
                        res["state"] = "failed" if st == "failed" else "released"
                        res["updated_at"] = utc_now()
                        res_changed = True
            self.quota = build_quota_from_usage(usage_resp, self.config, self.specs)
            await self._persist_all_locked()
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "quota_only": quota_only,
                "provider_status": self.meta["status"],
                "quota_status": self.quota["status"],
                "observed_at": self.quota["observed_at"],
            }

        if res_changed:
            await self._notify_changed("resource")
        await self._notify_changed("quota", "current")
        return out


provider = GetMacComputeProvider(domain)


@domain.handler("get_config_schema")
async def get_config_schema(_msg: Any) -> dict[str, Any]:
    return provider.get_config_schema()


@domain.handler("get_config")
async def get_config(_msg: Any) -> dict[str, Any]:
    return provider.get_redacted_config()


@domain.handler("set_config")
async def set_config(msg: Any) -> dict[str, Any]:
    return await provider.set_config(msg.data)


@domain.handler("set_enabled")
async def set_enabled(msg: Any) -> dict[str, Any]:
    return await provider.set_enabled(msg.data)


@domain.handler("create_resource")
async def create_resource(msg: Any) -> dict[str, Any]:
    return await provider.create_resource(msg.data)


@domain.handler("acquire_access")
async def acquire_access(msg: Any) -> dict[str, Any]:
    return await provider.acquire_access(msg.data)


@domain.handler("start_resource")
async def start_resource(msg: Any) -> dict[str, Any]:
    return await provider.start_resource(msg.data)


@domain.handler("stop_resource")
async def stop_resource(msg: Any) -> dict[str, Any]:
    return await provider.stop_resource(msg.data)


@domain.handler("release_resource")
async def release_resource(msg: Any) -> dict[str, Any]:
    return await provider.release_resource(msg.data)


@domain.handler("reconcile")
async def reconcile(msg: Any) -> dict[str, Any]:
    return await provider.reconcile(msg.data)


@domain.on_observation
def _on_observation(payload: Any) -> None:
    if isinstance(payload, dict) and (payload.get("domain") == "web" or payload.get("domain_id") == "web"):
        if str(payload.get("status") or payload.get("state") or "").lower() == "active":
            provider._spawn(provider.register_settings_with_ui())


async def _on_start() -> None:
    await provider.bootstrap()

    async def _post_start() -> None:
        try:
            await domain.subscribe_observer()
        except Exception:  # noqa: BLE001
            pass
        await provider.register_settings_with_ui()
        if is_configured(provider.config) and provider.config.get("enabled", True):
            try:
                await provider.reconcile({"quota_only": False})
            except DomainExecutionFailed:
                pass

    provider._spawn(_post_start())


async def _on_close() -> None:
    for task in list(provider._bg_tasks):
        task.cancel()


if __name__ == "__main__":
    asyncio.run(domain.run_async(on_start=_on_start, on_close=_on_close))
