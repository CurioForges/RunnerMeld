"""CNB Cloud (cnb.cool) generic compute Provider domain implementing the 10-handler contract.

Stores authoritative state in `store_provider_cnb` via `kernel.storage`, queries
authoritative monthly core-hour quotas from `/{org_slug}/-/charge/quota` and
`/{org_slug}/-/charge/volume`, provisions on-demand Cloud-Native Dev workspaces
via `/{repo}/-/workspace/start`, issues SSH access descriptors solely via
`acquire_access`, and stops/deletes workspaces on `stop_resource`/`release_resource`.
"""

from __future__ import annotations

import asyncio
import base64
import uuid
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any

from atelier_sdk import AtelierDomain, DomainExecutionFailed, DomainRequestError

from .client import CnbApiError, CnbClient, parse_ssh_command
from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_quota_from_cnb,
    build_settings_schema,
    default_config,
    default_quota,
    default_specs,
    is_configured,
    mask_secret_hint,
    recompute_spec_admission,
    sync_specs_from_cnb_quota,
    utc_now,
    validate_config_update,
)

domain = AtelierDomain("provider_cnb")
BUILD_TERMINAL_STATES = ("success", "failed", "error", "cancel", "canceled", "timeout")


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


class CnbComputeProvider:
    """Real CNB Cloud compute provider backed by `store_provider_cnb`."""

    def __init__(self, sdk_domain: Any, client_factory=CnbClient) -> None:
        self.sdk = sdk_domain
        self._client_factory = client_factory
        self.lock = asyncio.Lock()
        self.config: dict[str, Any] = default_config()
        self.specs: dict[str, dict[str, Any]] = default_specs()
        self.quota: dict[str, Any] = default_quota()
        self.resources: dict[str, dict[str, Any]] = {}
        self.op_dedup: dict[str, dict[str, Any]] = {}
        self.meta: dict[str, Any] = {}
        # Ephemeral SSH access descriptors live ONLY in memory while state == "ready"
        self._ephemeral_access: dict[str, dict[str, Any]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _make_client(self) -> CnbClient:
        return self._client_factory(self.config["api_base"], self.config["api_token"])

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

            await self._persist_all_locked()

    async def _persist_all_locked(self) -> None:
        self._sync_quota_thresholds_locked()
        self.meta = recompute_spec_admission(self.config, self.quota, self.specs, self.resources)
        await self.sdk.storage_insert("global", "config", self.config, upsert=True)
        await self.sdk.storage_insert("state", "provider_meta", self.meta, upsert=True)
        await self.sdk.storage_insert("current", "quota", self.quota, upsert=True)
        for sid, spec in self.specs.items():
            await self.sdk.storage_insert(f"spec:{sid}", "spec", spec, upsert=True)
        for rid, res in self.resources.items():
            await self.sdk.storage_insert(f"res:{rid}", "resource", res, upsert=True)

    def _sync_quota_thresholds_locked(self) -> None:
        for dim in self.quota.get("dimensions") or []:
            if dim.get("name") == "dev_cpu_core_hours":
                dim["soft_limit_remaining"] = int(self.config["cpu_soft_remaining_hours"])
                dim["hard_limit_remaining"] = int(self.config["cpu_hard_remaining_hours"])
            elif dim.get("name") == "dev_gpu_core_hours":
                dim["soft_limit_remaining"] = int(self.config["gpu_soft_remaining_hours"])
                dim["hard_limit_remaining"] = int(self.config["gpu_hard_remaining_hours"])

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
            self.sdk.logger.info("Registered CNB settings schema with web host", component=PROVIDER_ID)
        except (DomainRequestError, Exception):  # noqa: BLE001
            pass

    def get_config_schema(self) -> dict[str, Any]:
        return build_settings_schema()

    def get_redacted_config(self) -> dict[str, Any]:
        values = deepcopy(self.config)
        raw_token = str(values.get("api_token") or "")
        values["api_token"] = ""
        values["api_token_configured"] = bool(raw_token)
        values["api_token_hint"] = mask_secret_hint(raw_token)
        values["spec_capacities"] = [
            {
                "spec_id": spec["spec_id"],
                "branch": spec.get("branch", "main"),
                "capacity": int(spec["capacity"]),
                "enabled": bool(spec["enabled"]),
            }
            for spec in sorted(self.specs.values(), key=lambda s: s["spec_id"])
        ]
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
                next_cfg, spec_updates = validate_config_update(self.config, values)
            except ValueError as exc:
                _fail("invalid_request", str(exc))

            if spec_updates is not None:
                incoming_ids = {item["spec_id"] for item in spec_updates}
                removed_ids = [sid for sid in list(self.specs.keys()) if sid not in incoming_ids]
                for sid in removed_ids:
                    if int(self.specs[sid].get("active_count", 0)) > 0:
                        _fail("conflict", f"规格 '{sid}' 仍有活跃资源，无法删除")
                for sid in removed_ids:
                    self.specs.pop(sid, None)
                    await self.sdk.storage_delete(record_id=f"spec:{sid}")
                now = utc_now()
                for item in spec_updates:
                    sid = item["spec_id"]
                    if sid in self.specs:
                        self.specs[sid]["branch"] = item["branch"]
                        self.specs[sid]["capacity"] = item["capacity"]
                        self.specs[sid]["enabled"] = item["enabled"]
                    else:
                        is_gpu = "gpu" in sid.lower()
                        arch = "arm64" if "arm64" in sid.lower() else "x64"
                        self.specs[sid] = {
                            "spec_id": sid,
                            "display_name": f"CNB {sid}",
                            "branch": item["branch"],
                            "enabled": item["enabled"],
                            "allocatable": False,
                            "supply_stage": "blocked",
                            "allocatable_reason": None,
                            "capacity": item["capacity"],
                            "active_count": 0,
                            "os": "linux",
                            "arch": arch,
                            "lifecycle_mode": "ephemeral",
                            "execution_protocols": ["ssh"],
                            "hardware": {
                                "cpu_cores": 8,
                                "memory_mb": 32768 if is_gpu else 16384,
                                "disk_gb": 100 if is_gpu else 64,
                                "gpu": "cnb-gpu" if is_gpu else None,
                            },
                            "boot_timeout_seconds": 240 if is_gpu else 180,
                            "capabilities": {"stoppable": True, "persistent_workspace": False},
                            "updated_at": now,
                        }

            self.config = next_cfg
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
                    f"CNB post-save reconcile failed: {exc.payload.get('error', {}).get('message', '')}",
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
            if not is_configured(self.config):
                _fail("disabled", "CNB 厂商尚未配置组织路径、宿主仓库或访问令牌")
            if not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason in ("quota_unavailable", "quota_dimension_missing") else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail(
                    "capacity_unavailable",
                    f"规格 '{spec_id}' 并发容量已达上限 ({spec['active_count']}/{spec['capacity']})",
                    retryable=True,
                )

            repo = self.config["workspace_repo"]
            branch = str(spec.get("branch") or "main")
            client = self._make_client()

            # Reserve slot before calling CNB API
            res_id = f"cnb-{uuid.uuid4().hex[:8]}"
            now = utc_now()
            resource = {
                "resource_id": res_id,
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "lifecycle_mode": spec["lifecycle_mode"],
                "state": "creating",
                "client_ref": client_ref,
                "provider_instance_ref": None,
                "branch": branch,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            self.resources[res_id] = resource
            await self._persist_all_locked()

        startup_script = str(data.get("startup_script") or "").strip()
        raw_env = data.get("startup_env") if isinstance(data.get("startup_env"), dict) else {}
        is_build_mode = bool(startup_script)

        # Call CNB Open API outside lock
        try:
            if is_build_mode:
                arch = str(spec.get("arch") or "x64").lower()
                cnb_tag = "cnb:arch:arm64:v8" if arch == "arm64" else "cnb:arch:amd64"
                cpus = int((spec.get("hardware") or {}).get("cpu_cores") or 8)
                event_name = "api_trigger_compute"
                build_branch = "main"
                inline_yaml = (
                    f"{build_branch}:\n"
                    f"  {event_name}:\n"
                    f"    - runner:\n"
                    f"        tags: {cnb_tag}\n"
                    f"        cpus: {cpus}\n"
                    f"      docker:\n"
                    f"        image: rust:bookworm\n"
                    f"      stages:\n"
                    f"        - name: bootstrap\n"
                    f"          script: |\n"
                    f"            set -eu\n"
                    f"            if ! command -v node >/dev/null 2>&1; then\n"
                    f"              apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nodejs >/dev/null\n"
                    f"            fi\n"
                    f"            printf '%s' \"$RM_BOOTSTRAP_B64\" | base64 -d > /tmp/rm_bootstrap.sh\n"
                    f"            chmod +x /tmp/rm_bootstrap.sh\n"
                    f"            bash /tmp/rm_bootstrap.sh\n"
                )
                build_env = {str(k): str(v) for k, v in raw_env.items()}
                build_env["RM_BOOTSTRAP_B64"] = base64.b64encode(startup_script.encode("utf-8")).decode("ascii")
                start_resp = await client.start_build(
                    repo,
                    branch=build_branch,
                    event=event_name,
                    title=f"Compute {spec_id} {res_id}",
                    config_yaml=inline_yaml,
                    env=build_env,
                )
            else:
                start_resp = await client.start_workspace(repo, branch=branch)
            sn = str(start_resp.get("sn") or "").strip()
        except CnbApiError as exc:
            async with self.lock:
                if res_id in self.resources:
                    self.resources[res_id]["state"] = "failed"
                    self.resources[res_id]["last_error"] = str(exc)
                    self.resources[res_id]["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            _fail("provider_error", str(exc), retryable=exc.retryable)

        initial_state = "ready" if is_build_mode else "creating"
        async with self.lock:
            res = self.resources[res_id]
            res["mode"] = "build" if is_build_mode else "workspace"
            res["state"] = initial_state
            res["provider_instance_ref"] = sn or None
            res["updated_at"] = utc_now()
            await self._persist_all_locked()
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": initial_state,
                "provider_instance_ref": sn or None,
                "build_log_url": start_resp.get("buildLogUrl"),
            }
            rec = {"operation_id": op_id, "action": "create_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.info(
            f"CNB created {res_id} (spec={spec_id}, mode={'build' if is_build_mode else 'workspace'}, sn={sn})",
            component=PROVIDER_ID,
        )
        if is_build_mode:
            if sn:
                self._spawn(self._poll_build_lifecycle(res_id, repo, sn))
        else:
            self._spawn(self._poll_workspace_ready(res_id, repo, sn))
        return result

    async def _poll_build_lifecycle(self, res_id: str, repo: str, sn: str) -> None:
        """Track CNB cloud-native build until terminal state so failures/completions free slots."""
        client = self._make_client()
        for _ in range(360):
            await asyncio.sleep(10.0)
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
            try:
                info = await client.get_build_status(repo, sn)
                st = str(info.get("status") or "").lower()
                if st in ("success", "failed", "error", "cancel", "canceled", "timeout"):
                    new_state = "released" if st == "success" else "failed"
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        res["state"] = new_state
                        if new_state == "failed":
                            res["last_error"] = f"CNB build {sn} ended with status '{st}'"
                        res["updated_at"] = utc_now()
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                    if new_state == "failed":
                        self.sdk.logger.warn(f"CNB build {sn} ({res_id}) failed: {st}", component=PROVIDER_ID)
                    else:
                        self.sdk.logger.info(f"CNB build {sn} ({res_id}) completed", component=PROVIDER_ID)
                    self._spawn(self._post_release_quota_refresh())
                    return
            except CnbApiError:
                pass

    async def _poll_workspace_ready(self, res_id: str, repo: str, sn: str) -> None:
        """Poll CNB workspace detail until SSH access becomes available."""
        client = self._make_client()
        for _ in range(60):
            await asyncio.sleep(3.0)
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") != "creating":
                    return
            try:
                if sn:
                    detail = await client.get_workspace_detail(repo, sn)
                    ssh_cmd = str(detail.get("ssh") or "").strip()
                    remote_ssh = str(detail.get("remoteSsh") or "").strip()
                    if ssh_cmd or remote_ssh:
                        access = parse_ssh_command(ssh_cmd, remote_ssh)
                        async with self.lock:
                            res = self.resources.get(res_id)
                            if not res or res.get("state") != "creating":
                                return
                            res["state"] = "ready"
                            res["updated_at"] = utc_now()
                            self._ephemeral_access[res_id] = access
                            await self._persist_all_locked()
                        await self._notify_changed("resource", f"res:{res_id}")
                        self.sdk.logger.info(
                            f"CNB workspace {sn} ({res_id}) is ready",
                            component=PROVIDER_ID,
                        )
                        return
            except CnbApiError:
                # Workspace still provisioning; keep polling
                pass

        async with self.lock:
            res = self.resources.get(res_id)
            if res and res.get("state") == "creating":
                res["state"] = "uncertain"
                res["last_error"] = "等待 CNB 工作空间就绪超时，请触发对账确认状态"
                res["updated_at"] = utc_now()
                await self._persist_all_locked()
        await self._notify_changed("resource", f"res:{res_id}")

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
            access = deepcopy(self._ephemeral_access.get(res_id))
            sn = res.get("provider_instance_ref")
            repo = self.config["workspace_repo"]

        if not access and sn:
            try:
                detail = await self._make_client().get_workspace_detail(repo, sn)
                access = parse_ssh_command(str(detail.get("ssh") or ""), str(detail.get("remoteSsh") or ""))
                async with self.lock:
                    self._ephemeral_access[res_id] = deepcopy(access)
            except CnbApiError as exc:
                _fail("provider_error", str(exc), retryable=exc.retryable)

        if not access:
            _fail("conflict", f"计算资源 '{res_id}' 尚无可用 SSH 接入描述符")

        lease_exp = (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat().replace("+00:00", "Z")
        return {
            "resource_id": res_id,
            "state": "ready",
            "access": access,
            "lease_expires_at": lease_exp,
        }

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        res_id = str(data.get("resource_id") or "").strip()
        if not res_id:
            _fail("invalid_request", "start_resource 必须提供 resource_id")
        async with self.lock:
            res = self.resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("lifecycle_mode") != "reusable":
                _fail("invalid_request", "CNB 临时型工作空间请使用 create_resource，不支持 start_resource")
        _fail("not_implemented", "CNB 当前规格均采用 ephemeral 即用即放模式")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        op_id = str(data.get("operation_id") or "").strip()
        res_id = str(data.get("resource_id") or "").strip()
        if not op_id or not res_id:
            _fail("invalid_request", "stop_resource 必须提供 operation_id 与 resource_id")

        async with self.lock:
            if op_id in self.op_dedup:
                return deepcopy(self.op_dedup[op_id]["result"])
            res = self.resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            sn = res.get("provider_instance_ref")
            res["state"] = "stopping"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._persist_all_locked()
            client = self._make_client()

        if sn and is_configured(self.config):
            try:
                await client.stop_workspace(sn)
            except CnbApiError as exc:
                self.sdk.logger.warn(f"CNB stop_workspace({sn}) error: {exc}", component=PROVIDER_ID)

        async with self.lock:
            res = self.resources[res_id]
            res["state"] = "stopped"
            res["updated_at"] = utc_now()
            await self._persist_all_locked()
            result = {"resource_id": res_id, "state": "stopped"}
            rec = {"operation_id": op_id, "action": "stop_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        if is_configured(self.config):
            self._spawn(self._post_release_quota_refresh())
        return result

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
            sn = res.get("provider_instance_ref")
            if res.get("state") == "creating" and not sn:
                _fail("resource_not_ready", "CNB 尚未返回资源 ID，暂无法释放", retryable=True)
            mode = res.get("mode", "workspace")
            repo = self.config["workspace_repo"]
            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._persist_all_locked()
            client = self._make_client()

        if sn:
            if not is_configured(self.config):
                _fail("provider_unavailable", "CNB 配置不可用，无法释放计算资源", retryable=True)
            try:
                if mode == "build":
                    try:
                        await client.stop_build(repo, sn)
                    except CnbApiError as exc:
                        if exc.status_code != 422 or "STOP_FAIL_WRONG_STATUS" not in str(exc):
                            raise
                        info = await client.get_build_status(repo, sn)
                        if str(info.get("status") or "").lower() not in BUILD_TERMINAL_STATES:
                            raise exc
                else:
                    try:
                        await client.stop_workspace(sn)
                    except CnbApiError:
                        pass  # Deletion is the authoritative release operation.
                    await client.delete_workspace(sn)
            except CnbApiError as exc:
                _fail("provider_error", str(exc), retryable=exc.retryable)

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
            org_slug = self.config["org_slug"]
            repo = self.config["workspace_repo"]
            client = self._make_client()

        # 1. Fetch authoritative monthly quota & usage from CNB Open API
        try:
            quota_resp, volume_resp = await asyncio.gather(
                client.get_charge_quota(org_slug),
                client.get_charge_volume(org_slug),
            )
        except CnbApiError as exc:
            async with self.lock:
                self.quota["status"] = "unknown"
                self.quota["observed_at"] = utc_now()
                await self._persist_all_locked()
            await self._notify_changed("quota", "current")
            _fail("provider_error", f"拉取 CNB 月度额度失败: {exc}", retryable=exc.retryable)

        # 2. Optionally reconcile live workspace & active build states
        ws_by_sn: dict[str, dict[str, Any]] = {}
        ws_fetched = False
        active_builds: list[tuple[str, str]] = []
        if not quota_only:
            try:
                ws_list = await client.list_workspaces(slug=repo, page_size=100)
                ws_by_sn = {str(w.get("sn")): w for w in ws_list if w.get("sn")}
                ws_fetched = True
            except CnbApiError as exc:
                self.sdk.logger.warn(f"CNB list_workspaces error: {exc}", component=PROVIDER_ID)
            async with self.lock:
                for rid, res in self.resources.items():
                    if res.get("mode") == "build" and res.get("state") in ("creating", "ready", "uncertain") and res.get("provider_instance_ref"):
                        active_builds.append((rid, str(res["provider_instance_ref"])))

        build_status_map: dict[str, str] = {}
        for rid, bsn in active_builds:
            try:
                binfo = await client.get_build_status(repo, bsn)
                bst = str(binfo.get("status") or "").lower()
                if bst:
                    build_status_map[rid] = bst
            except CnbApiError:
                pass

        res_changed = False
        async with self.lock:
            removed_specs = sync_specs_from_cnb_quota(self.specs, quota_resp)
            for sid in removed_specs:
                await self.sdk.storage_delete(record_id=f"spec:{sid}")
            self.quota = build_quota_from_cnb(quota_resp, volume_resp, self.config, self.specs)
            if not quota_only:
                for rid, bst in build_status_map.items():
                    res = self.resources.get(rid)
                    if res and res.get("state") in ("creating", "ready", "uncertain"):
                        if bst in BUILD_TERMINAL_STATES:
                            res["state"] = "released" if bst == "success" else "failed"
                            res["updated_at"] = utc_now()
                            res_changed = True
                if ws_fetched:
                    for res in self.resources.values():
                        sn = res.get("provider_instance_ref")
                        if not sn or res.get("mode") == "build":
                            continue
                        remote = ws_by_sn.get(sn)
                        if remote:
                            remote_status = str(remote.get("status") or "").lower()
                            if remote_status == "running" and res.get("state") in ("creating", "uncertain"):
                                res["state"] = "ready"
                                res["updated_at"] = utc_now()
                                res_changed = True
                            elif remote_status == "closed" and res.get("state") in ("ready", "creating", "uncertain"):
                                res["state"] = "released"
                                res["updated_at"] = utc_now()
                                self._ephemeral_access.pop(res["resource_id"], None)
                                res_changed = True
                        elif res.get("state") in ("uncertain", "ready", "creating"):
                            res["state"] = "released"
                            res["updated_at"] = utc_now()
                            self._ephemeral_access.pop(res["resource_id"], None)
                            res_changed = True
            await self._persist_all_locked()
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "quota_only": quota_only,
                "provider_status": self.meta["status"],
                "quota_status": self.quota["status"],
                "dimensions": len(self.quota.get("dimensions") or []),
                "observed_at": self.quota["observed_at"],
            }

        if res_changed:
            await self._notify_changed("resource")
        await self._notify_changed("quota", "current")
        return out


provider = CnbComputeProvider(domain)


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
