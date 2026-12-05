"""Azure Pipelines (Windows / macOS / Linux) compute Provider domain implementing the 10-handler contract."""

from __future__ import annotations

import asyncio
import base64
import uuid
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any

from atelier_sdk import AtelierDomain, DomainExecutionFailed, DomainRequestError

from .client import AzurePipelinesApiError, AzurePipelinesClient
from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_quota_from_builds,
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

domain = AtelierDomain("provider_azure_pipelines")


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


class AzurePipelinesComputeProvider:
    """Azure Pipelines multi-OS compute provider backed by `store_provider_azure_pipelines`."""

    def __init__(self, sdk_domain: Any, client_factory=AzurePipelinesClient) -> None:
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
        self._quota_recovery: asyncio.Task[Any] | None = None

    def _make_client(self) -> AzurePipelinesClient:
        return self._client_factory(
            self.config["api_base"],
            self.config["organization"],
            self.config["api_token"],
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

            await self._persist_all_locked()

    async def _persist_all_locked(self) -> None:
        for dim in self.quota.get("dimensions") or []:
            if dim.get("name") == "azure_hosted_minutes":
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
            self.sdk.logger.info("Registered Azure Pipelines settings schema with web host", component=PROVIDER_ID)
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
                "vm_image": spec.get("vm_image", "windows-latest"),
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
                        self.specs[sid]["vm_image"] = item["vm_image"]
                        self.specs[sid]["capacity"] = item["capacity"]
                        self.specs[sid]["enabled"] = item["enabled"]
                    else:
                        sl = sid.lower()
                        os_name = "macos" if "mac" in sl else "windows" if "win" in sl else "linux"
                        arch = "arm64" if "arm" in sl or os_name == "macos" else "x64"
                        self.specs[sid] = {
                            "spec_id": sid,
                            "display_name": f"Azure Hosted {sid} ({item['vm_image']})",
                            "vm_image": item["vm_image"],
                            "enabled": item["enabled"],
                            "allocatable": False,
                            "supply_stage": "blocked",
                            "allocatable_reason": None,
                            "capacity": item["capacity"],
                            "active_count": 0,
                            "os": os_name,
                            "arch": arch,
                            "lifecycle_mode": "ephemeral",
                            "execution_protocols": ["pipeline"],
                            "hardware": {"cpu_cores": 2, "memory_mb": 7168, "disk_gb": 14, "gpu": None},
                            "boot_timeout_seconds": 240,
                            "capabilities": {"stoppable": False, "persistent_workspace": False},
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
                    f"Azure Pipelines post-save reconcile failed: {exc.payload.get('error', {}).get('message', '')}",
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
            if not is_configured(self.config) or not str(self.config.get("pipeline_id") or "").strip():
                _fail("disabled", "Azure Pipelines 尚未配置 pipeline_id 或 PAT")
            if not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason == "quota_unavailable" else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail("capacity_unavailable", f"规格 '{spec_id}' 并发容量已达上限", retryable=True)
            for pool in self.meta.get("shared_pools") or []:
                if spec_id in (pool.get("spec_ids") or []):
                    occupied = int(pool.get("active", 0)) + int(pool.get("reserved", 0))
                    limit = int(pool.get("limit", 1))
                    if occupied >= limit:
                        _fail(
                            "capacity_unavailable",
                            f"共享并发池 '{pool.get('pool_id')}' 已满 ({occupied}/{limit})",
                            retryable=True,
                            details={
                                "pool_id": pool.get("pool_id"),
                                "limit": limit,
                                "occupied": occupied,
                            },
                        )

            project = self.config["project"]
            pipe_id = self.config["pipeline_id"]
            branch = str(self.config.get("default_branch") or "main")
            vm_image = str(spec.get("vm_image") or "windows-latest")
            client = self._make_client()

            res_id = f"azp-{uuid.uuid4().hex[:8]}"
            now = utc_now()
            resource = {
                "resource_id": res_id,
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "lifecycle_mode": "ephemeral",
                "state": "creating",
                "client_ref": client_ref,
                "provider_instance_ref": None,
                "vm_image": vm_image,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            self.resources[res_id] = resource
            await self._persist_all_locked()

        raw_env = data.get("startup_env") if isinstance(data.get("startup_env"), dict) else {}
        startup_script = str(data.get("startup_script") or "").strip()
        tpl_params: dict[str, Any] = {"vmImage": vm_image}
        if raw_env:
            if raw_env.get("RM_ENDPOINT"):
                tpl_params["rmEndpoint"] = str(raw_env["RM_ENDPOINT"])
            if raw_env.get("RM_TOKEN"):
                tpl_params["rmToken"] = str(raw_env["RM_TOKEN"])
            if raw_env.get("RM_LABELS"):
                tpl_params["rmLabels"] = str(raw_env["RM_LABELS"])
            if raw_env.get("RM_INSTANCE_NAME"):
                tpl_params["rmInstanceName"] = str(raw_env["RM_INSTANCE_NAME"])
        if startup_script:
            tpl_params["rmBootstrapB64"] = base64.b64encode(startup_script.encode("utf-8")).decode("ascii")

        try:
            try:
                run = await client.run_pipeline(
                    project,
                    pipe_id,
                    branch=branch,
                    template_parameters=tpl_params,
                )
            except AzurePipelinesApiError as exc:
                if not startup_script and exc.status_code == 400 and "Unexpected parameter" in str(exc):
                    run = await client.run_pipeline(
                        project,
                        pipe_id,
                        branch=branch,
                        template_parameters=None,
                    )
                else:
                    raise
            run_id = str(run.get("id") or "").strip()
            run_state = str(run.get("state") or "").lower()
            web_url = str((run.get("_links") or {}).get("web", {}).get("href") or "")
        except AzurePipelinesApiError as exc:
            async with self.lock:
                if res_id in self.resources:
                    self.resources[res_id]["state"] = "failed"
                    self.resources[res_id]["last_error"] = str(exc)
                    self.resources[res_id]["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            _fail("provider_error", str(exc), retryable=exc.retryable)

        initial_state = "ready" if run_state == "inprogress" else "creating"
        async with self.lock:
            res = self.resources[res_id]
            res["provider_instance_ref"] = run_id or None
            res["state"] = initial_state
            res["updated_at"] = utc_now()
            if initial_state == "ready" and run_id:
                self._ephemeral_access[res_id] = {
                    "protocol": "pipeline",
                    "run_id": run_id,
                    "vm_image": vm_image,
                    "web_url": web_url,
                }
            await self._persist_all_locked()
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": initial_state,
                "provider_instance_ref": run_id or None,
            }
            rec = {"operation_id": op_id, "action": "create_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.info(
            f"Azure Pipelines started run #{run_id} ({res_id}, spec={spec_id}, vmImage={vm_image})",
            component=PROVIDER_ID,
        )
        if initial_state in ("creating", "ready") and run_id:
            self._spawn(self._poll_run_ready(res_id, project, pipe_id, run_id, vm_image))
        return result

    async def _poll_run_ready(self, res_id: str, project: str, pipe_id: str, run_id: str, vm_image: str) -> None:
        client = self._make_client()
        for step in range(360):
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
                cur_state = res.get("state")
            await asyncio.sleep(3.0 if cur_state == "creating" and step < 40 else 10.0)
            try:
                run = await client.get_run(project, pipe_id, run_id)
                st = str(run.get("state") or "").lower()
                if st == "inprogress" and cur_state == "creating":
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") != "creating":
                            return
                        res["state"] = "ready"
                        res["updated_at"] = utc_now()
                        self._ephemeral_access[res_id] = {
                            "protocol": "pipeline",
                            "run_id": run_id,
                            "vm_image": vm_image,
                            "web_url": str((run.get("_links") or {}).get("web", {}).get("href") or ""),
                        }
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                elif st == "completed":
                    bres = str(run.get("result") or "").lower()
                    new_state = "released" if bres in ("succeeded", "partiallysucceeded") else "failed"
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        res["state"] = new_state
                        if new_state == "failed":
                            res["last_error"] = f"Azure Pipelines run #{run_id} ended with '{bres or 'failed'}'"
                        res["updated_at"] = utc_now()
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                    if new_state == "failed":
                        self.sdk.logger.warn(f"Azure Pipelines run #{run_id} ({res_id}) failed: {bres}", component=PROVIDER_ID)
                    else:
                        self.sdk.logger.info(f"Azure Pipelines run #{run_id} ({res_id}) completed", component=PROVIDER_ID)
                    self._spawn(self._post_release_quota_refresh())
                    return
            except AzurePipelinesApiError:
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
                "protocol": "pipeline",
                "run_id": str(res.get("provider_instance_ref") or ""),
                "vm_image": str(res.get("vm_image") or ""),
            }

        lease_exp = (datetime.now(timezone.utc) + timedelta(minutes=60)).isoformat().replace("+00:00", "Z")
        return {"resource_id": res_id, "state": "ready", "access": access, "lease_expires_at": lease_exp}

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "Azure Pipelines 仅支持 ephemeral 临时运行，不支持 start_resource")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "Azure Pipelines 仅支持 ephemeral 临时运行，请直接调用 release_resource")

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
            run_id = res.get("provider_instance_ref")
            if res.get("state") == "creating" and not run_id:
                _fail("resource_not_ready", "Azure 构建尚未返回 ID，暂无法取消", retryable=True)
            project = self.config["project"]
            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._persist_all_locked()
            client = self._make_client()

        release_uncertain_err: str | None = None
        if run_id:
            if not is_configured(self.config):
                release_uncertain_err = "Azure Pipelines 配置不可用，无法取消构建"
            else:
                try:
                    await client.cancel_build(project, run_id)
                except AzurePipelinesApiError as exc:
                    self.sdk.logger.warn(f"Azure Pipelines cancel_build({run_id}) error: {exc}", component=PROVIDER_ID)
                    release_uncertain_err = str(exc)

        async with self.lock:
            res = self.resources[res_id]
            if release_uncertain_err is not None:
                res["state"] = "uncertain"
                res["last_error"] = release_uncertain_err
                res["updated_at"] = utc_now()
                await self._persist_all_locked()
                result = {"resource_id": res_id, "state": "uncertain"}
            else:
                res["state"] = "released"
                res["last_error"] = None
                res["updated_at"] = utc_now()
                await self._persist_all_locked()
                result = {"resource_id": res_id, "state": "released"}
                rec = {"operation_id": op_id, "action": "release_resource", "result": result, "updated_at": utc_now()}
                self.op_dedup[op_id] = rec
                await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        if release_uncertain_err is None and is_configured(self.config):
            self._spawn(self._post_release_quota_refresh())
        return result

    async def _post_release_quota_refresh(self) -> None:
        await asyncio.sleep(2.0)
        try:
            await self.reconcile({"quota_only": True})
        except Exception:  # noqa: BLE001
            pass

    async def _recover_quota_after_network_failure(self) -> None:
        delay = 5
        while True:
            await asyncio.sleep(delay)
            async with self.lock:
                if (
                    self.quota.get("status") != "unknown"
                    or not self.config.get("enabled", True)
                    or not is_configured(self.config)
                ):
                    return
            try:
                await self.reconcile({"quota_only": True})
            except DomainExecutionFailed as exc:
                error = exc.payload["error"]
                if not error.get("retryable") or not error.get("details", {}).get("network_error"):
                    return
                delay = min(delay * 2, 60)
            else:
                self.sdk.logger.info("Azure Pipelines quota recovered after a network failure", component=PROVIDER_ID)
                return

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
            project = self.config["project"]
            pipe_id = str(self.config.get("pipeline_id") or "").strip()
            client = self._make_client()

        if not pipe_id:
            try:
                pipes = await client.list_pipelines(project)
                if pipes:
                    pipe_id = str(pipes[0].get("id") or "").strip()
                    if pipe_id:
                        async with self.lock:
                            self.config["pipeline_id"] = pipe_id
            except AzurePipelinesApiError as exc:
                _fail("provider_error", f"连接 Azure DevOps 获取流水线列表失败: {exc}", retryable=exc.retryable)

        now_dt = datetime.now(timezone.utc)
        month_start_iso = datetime(now_dt.year, now_dt.month, 1, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        try:
            builds = await client.list_builds(project, min_time=month_start_iso)
        except AzurePipelinesApiError as exc:
            network_error = exc.retryable and exc.status_code is None
            async with self.lock:
                self.quota["status"] = "unknown"
                self.quota["observed_at"] = utc_now()
                await self._persist_all_locked()
                if network_error and (self._quota_recovery is None or self._quota_recovery.done()):
                    self._quota_recovery = self._spawn(self._recover_quota_after_network_failure())
            await self._notify_changed("quota", "current")
            _fail(
                "provider_error", f"拉取 Azure Pipelines 月度构建用量失败: {exc}",
                retryable=exc.retryable, details={"network_error": network_error},
            )

        builds_by_id = {str(b.get("id")): b for b in builds if b.get("id") is not None}
        async with self.lock:
            for res in self.resources.values():
                if res.get("state") in ACTIVE_RESOURCE_STATES:
                    ref = str(res.get("provider_instance_ref") or "").strip()
                    if ref and ref in builds_by_id:
                        b = builds_by_id[ref]
                        bst = str(b.get("status") or "").lower()
                        bres = str(b.get("result") or "").lower()
                        if bst == "completed":
                            res["state"] = "released" if bres in ("succeeded", "partiallysucceeded", "canceled") else "failed"
                            res["updated_at"] = utc_now()
            self.quota = build_quota_from_builds(builds, self.config, self.specs, now=now_dt)
            await self._persist_all_locked()
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "quota_only": quota_only,
                "provider_status": self.meta["status"],
                "quota_status": self.quota["status"],
                "observed_at": self.quota["observed_at"],
            }

        await self._notify_changed("quota", "current")
        return out


provider = AzurePipelinesComputeProvider(domain)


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
