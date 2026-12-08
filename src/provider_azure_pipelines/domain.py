"""Azure Pipelines Multi-OS Compute Provider Domain (`provider_azure_pipelines`).

Exposes Microsoft-hosted Windows (`windows-latest`), Linux (`ubuntu-latest`), and
macOS (`macOS-latest`) agents via Azure DevOps REST API 7.1, implementing the
aligned 10-handler compute contract backed directly by `store_provider_azure_pipelines`
as sole SSOT (zero resident mutable business replicas).
"""

from __future__ import annotations

import asyncio
import base64
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any
import uuid

from atelier_sdk import AtelierDomain, DomainExecutionFailed
from runnermeld_provider_base.peer_link import create_provider_peer_link
from runnermeld_provider_base.store import ProviderStore, StorageReadError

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


def _fail(code: str, message: str, *, retryable: bool = False, details: dict[str, Any] | None = None) -> None:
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


def _build_scope(config: dict[str, Any]) -> list[str]:
    return [str(config.get(k) or "").strip().rstrip("/") for k in (
        "api_base", "organization", "project", "pipeline_id",
    )]


def _matches_build(build: dict[str, Any], run_id: str, pipe_id: str) -> bool:
    definition = build.get("definition")
    return (run_id.isdecimal() and pipe_id.isdecimal()
            and str(build.get("id")) == run_id and isinstance(definition, dict)
            and str(definition.get("id")) == pipe_id)


def _build_ended(build: dict[str, Any]) -> bool:
    return str(build.get("status") or "").lower() == "completed" and str(
        build.get("result") or ""
    ).lower() in {"succeeded", "partiallysucceeded", "failed", "canceled", "cancelled"}


def _sync_quota_thresholds(config: dict[str, Any], quota: dict[str, Any]) -> None:
    for dim in quota.get("dimensions") or []:
        if dim.get("name") == "azure_hosted_minutes":
            dim["soft_limit_remaining"] = int(config["minutes_soft_remaining"])
            dim["hard_limit_remaining"] = int(config["minutes_hard_remaining"])


def _format_redacted_config(config: dict[str, Any], specs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    values = deepcopy(config)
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
        for spec in sorted(specs.values(), key=lambda s: s["spec_id"])
    ]
    return {"values": values}


class AzurePipelinesComputeProvider:
    """Azure Pipelines multi-OS compute provider backed directly by `store_provider_azure_pipelines`."""

    def __init__(self, sdk_domain: Any, client_factory=AzurePipelinesClient) -> None:
        self.sdk = sdk_domain
        self.store = ProviderStore(sdk_domain, PROVIDER_ID)
        self.peer_link = create_provider_peer_link(sdk_domain, PROVIDER_ID, build_settings_schema)
        self._client_factory = client_factory
        self.lock = asyncio.Lock()
        self._ephemeral_access: dict[str, dict[str, Any]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._quota_recovery: asyncio.Task[Any] | None = None

    def _make_client(self, config: dict[str, Any]) -> AzurePipelinesClient:
        return self._client_factory(
            config["api_base"],
            config["organization"],
            config["api_token"],
        )

    def _spawn(self, coro) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def _load_state_locked(
        self,
    ) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, Any], dict[str, dict[str, Any]]]:
        try:
            config, _ = await self.store.load_config(default_config)
            specs, _ = await self.store.load_specs(default_specs)
            quota, _ = await self.store.load_quota(default_quota)
            resources = await self.store.load_resources()
            return config, specs, quota, resources
        except StorageReadError as exc:
            _fail("storage_error", str(exc), retryable=True)
            raise  # unreachable

    async def _check_op_dedup_locked(
        self,
        op_id: str,
        action: str,
        payload: dict[str, Any],
    ) -> dict[str, Any] | None:
        try:
            status, cached = await self.store.lookup_op_dedup(op_id, action, payload)
        except StorageReadError as exc:
            _fail("storage_error", str(exc), retryable=True)
            return None
        if status == "hit" and cached is not None:
            return deepcopy(cached)
        if status == "conflict":
            _fail("conflict", f"operation_id '{op_id}' 已被用于不同的操作或参数载荷")
        return None

    async def _publish_locked(
        self,
        config: dict[str, Any],
        quota: dict[str, Any],
        specs: dict[str, dict[str, Any]],
        resources: dict[str, dict[str, Any]],
        *,
        write_config: bool = False,
        changed_resources: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        _sync_quota_thresholds(config, quota)
        meta = recompute_spec_admission(config, quota, specs, resources)
        await self.store.publish_supply(
            config=config if write_config else None,
            meta=meta,
            quota=quota,
            specs=specs,
            changed_resources=changed_resources,
        )
        return meta

    async def bootstrap(self) -> None:
        async with self.lock:
            config, has_cfg = await self.store.load_config(default_config)
            specs, _ = await self.store.load_specs(default_specs)
            quota, _ = await self.store.load_quota(default_quota)
            resources = await self.store.load_resources()
            await self._publish_locked(config, quota, specs, resources, write_config=not has_cfg)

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
        await self.peer_link.notify_peer(
            "cluster",
            "cluster.notify_provider_changed",
            "NotifyProviderChanged",
            {"provider_id": PROVIDER_ID, "category": category, "record_id": record_id},
        )

    async def register_settings_with_ui(self) -> None:
        await self.peer_link.start()

    def get_config_schema(self) -> dict[str, Any]:
        return build_settings_schema()

    async def get_redacted_config(self) -> dict[str, Any]:
        async with self.lock:
            try:
                config, _ = await self.store.load_config(default_config)
                specs, _ = await self.store.load_specs(default_specs)
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
            return _format_redacted_config(config, specs)

    async def set_config(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict):
            _fail("invalid_request", "请求载荷必须为对象")
        values = data.get("values") if isinstance(data.get("values"), dict) else data
        op_id = str(data.get("operation_id") or "")

        should_reconcile = False
        async with self.lock:
            cached = await self._check_op_dedup_locked(op_id, "set_config", data)
            if cached is not None:
                return cached
            config, specs, quota, resources = await self._load_state_locked()
            try:
                next_cfg, spec_updates = validate_config_update(config, values)
            except ValueError as exc:
                _fail("invalid_request", str(exc))

            if _build_scope(config) != _build_scope(next_cfg) and any(
                r.get("state") in ACTIVE_RESOURCE_STATES for r in resources.values()
            ):
                _fail("conflict", "Cannot change Azure target while resources still occupy capacity")

            if _build_scope(config) != _build_scope(next_cfg) or config.get("api_token") != next_cfg.get("api_token"):
                quota = default_quota()

            removed_ids: list[str] = []
            if spec_updates is not None:
                incoming_ids = {item["spec_id"] for item in spec_updates}
                removed_ids = [sid for sid in list(specs.keys()) if sid not in incoming_ids]
                for sid in removed_ids:
                    if int(specs[sid].get("active_count", 0)) > 0:
                        _fail("conflict", f"规格 '{sid}' 仍有活跃资源，无法删除")
                for sid in removed_ids:
                    specs.pop(sid, None)
                now = utc_now()
                for item in spec_updates:
                    sid = item["spec_id"]
                    if sid in specs:
                        specs[sid]["vm_image"] = item["vm_image"]
                        specs[sid]["capacity"] = item["capacity"]
                        specs[sid]["enabled"] = item["enabled"]
                    else:
                        sl = sid.lower()
                        os_name = "macos" if "mac" in sl else "windows" if "win" in sl else "linux"
                        arch = "arm64" if "arm" in sl or os_name == "macos" else "x64"
                        specs[sid] = {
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

            should_reconcile = is_configured(next_cfg) and bool(next_cfg.get("enabled", True))
            for sid in removed_ids:
                await self.sdk.storage_delete(record_id=f"spec:{sid}")
            meta = await self._publish_locked(next_cfg, quota, specs, resources, write_config=True)
            result = {
                "updated": True,
                "provider_status": meta["status"],
                "values": _format_redacted_config(next_cfg, specs)["values"],
            }
            await self.store.record_op_dedup(op_id, "set_config", data, result)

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
            cached = await self._check_op_dedup_locked(op_id, "set_enabled", data)
            if cached is not None:
                return cached
            config, specs, quota, resources = await self._load_state_locked()
            if spec_id is not None:
                sid = str(spec_id)
                if sid not in specs:
                    _fail("not_found", f"未知算力规格 '{sid}'")
                specs[sid]["enabled"] = enabled
                write_cfg = False
            else:
                config["enabled"] = enabled
                write_cfg = True
            meta = await self._publish_locked(config, quota, specs, resources, write_config=write_cfg)
            result = {
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "enabled": enabled,
                "provider_status": meta["status"],
            }
            await self.store.record_op_dedup(op_id, "set_enabled", data, result)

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
            cached = await self._check_op_dedup_locked(op_id, "create_resource", data)
            if cached is not None:
                return cached
            config, specs, quota, resources = await self._load_state_locked()
            for existing in resources.values():
                if existing.get("client_ref") == client_ref and existing.get("state") in ACTIVE_RESOURCE_STATES:
                    return {
                        "resource_id": existing["resource_id"],
                        "spec_id": existing["spec_id"],
                        "state": existing["state"],
                        "idempotent_hit": True,
                    }
            if spec_id not in specs:
                _fail("not_found", f"未知算力规格 '{spec_id}'")
            meta = recompute_spec_admission(config, quota, specs, resources)
            spec = specs[spec_id]
            if not config.get("enabled", True) or not spec.get("enabled", True):
                _fail("disabled", f"厂商或规格 '{spec_id}' 已停用")
            if not is_configured(config) or not str(config.get("pipeline_id") or "").strip():
                _fail("disabled", "Azure Pipelines 尚未配置 pipeline_id 或 PAT")
            if not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason == "quota_unavailable" else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail("capacity_unavailable", f"规格 '{spec_id}' 并发容量已达上限", retryable=True)
            for pool in meta.get("shared_pools") or []:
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

            project = config["project"]
            pipe_id = config["pipeline_id"]
            branch = str(config.get("default_branch") or "main")
            vm_image = str(spec.get("vm_image") or "windows-latest")
            client = self._make_client(config)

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
                "azure_build_scope": _build_scope(config),
                "vm_image": vm_image,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            resources[res_id] = resource
            await self._publish_locked(config, quota, specs, resources, changed_resources=[resource])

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
                config, specs, quota, resources = await self._load_state_locked()
                if res_id in resources:
                    resources[res_id]["state"] = "uncertain" if exc.outcome_unknown else "failed"
                    resources[res_id]["last_error"] = str(exc)
                    resources[res_id]["updated_at"] = utc_now()
                    await self._publish_locked(
                        config, quota, specs, resources, changed_resources=[resources[res_id]]
                    )
            await self._notify_changed("resource", f"res:{res_id}")
            _fail("provider_error", str(exc), retryable=exc.retryable)

        # A successful response without an exact build ID can still have enqueued a run.
        recognized_id = run_id.isdecimal() and int(run_id) > 0
        initial_state = ("ready" if run_state == "inprogress" else "creating") if recognized_id else "uncertain"
        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources[res_id]
            res["provider_instance_ref"] = run_id if recognized_id else None
            res["state"] = initial_state
            res["updated_at"] = utc_now()
            if initial_state == "ready" and recognized_id:
                self._ephemeral_access[res_id] = {
                    "protocol": "pipeline",
                    "run_id": run_id,
                    "vm_image": vm_image,
                    "web_url": web_url,
                }
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": initial_state,
                "provider_instance_ref": run_id if recognized_id else None,
            }
            await self.store.record_op_dedup(op_id, "create_resource", data, result)

        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.info(
            f"Azure Pipelines started run #{run_id} ({res_id}, spec={spec_id}, vmImage={vm_image})",
            component=PROVIDER_ID,
        )
        if initial_state in ("creating", "ready") and recognized_id:
            self._spawn(self._poll_run_ready(res_id, project, pipe_id, run_id, vm_image))
        return result

    async def _poll_run_ready(self, res_id: str, project: str, pipe_id: str, run_id: str, vm_image: str) -> None:
        async with self.lock:
            config, _ = await self.store.load_config(default_config)
            client = self._make_client(config)
        for step in range(360):
            async with self.lock:
                res = await self.store.load_resource(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
                cur_state = res.get("state")
            await asyncio.sleep(3.0 if cur_state == "creating" and step < 40 else 10.0)
            try:
                run = await client.get_run(project, pipe_id, run_id)
                if str(run.get("id")) != str(run_id):
                    continue
                st = str(run.get("state") or "").lower()
                if st == "inprogress" and cur_state == "creating":
                    async with self.lock:
                        config, specs, quota, resources = await self._load_state_locked()
                        res = resources.get(res_id)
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
                        await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
                    await self._notify_changed("resource", f"res:{res_id}")
                elif st == "completed":
                    bres = str(run.get("result") or "").lower()
                    if bres not in {"succeeded", "partiallysucceeded", "failed", "canceled", "cancelled"}:
                        continue
                    new_state = "failed" if bres == "failed" else "released"
                    async with self.lock:
                        config, specs, quota, resources = await self._load_state_locked()
                        res = resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        res["state"] = new_state
                        if new_state == "failed":
                            res["last_error"] = f"Azure Pipelines run #{run_id} ended with '{bres or 'failed'}'"
                        res["updated_at"] = utc_now()
                        await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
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
            try:
                res = await self.store.load_resource(res_id)
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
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
            cached = await self._check_op_dedup_locked(op_id, "release_resource", data)
            if cached is not None:
                return cached
            config, specs, quota, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if not res:
                _fail("not_found", "Unknown Azure resource")
            if res.get("state") == "released":
                return {"resource_id": res_id, "state": "released", "idempotent_hit": True}
            run_id = str(res.get("provider_instance_ref") or "").strip()
            if not run_id.isdecimal() or int(run_id) <= 0:
                _fail("resource_not_ready", "Azure build ID is unconfirmed", retryable=True)
            scope = _build_scope(config)
            if not is_configured(config) or res.get("azure_build_scope", scope) != scope:
                _fail("conflict", "Azure build target is unconfirmed")
            project, pipe_id = config["project"], scope[3]
            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            client = self._make_client(config)

        state, error = "releasing", None
        try:
            # Read before a cancel so replay after a crash never blindly repeats a write.
            build = await client.get_build(project, run_id)
            if not _matches_build(build, run_id, pipe_id):
                state, error = "uncertain", "Azure build identity did not match"
            elif _build_ended(build):
                state = "released"
            else:
                remote = str(build.get("status") or "").lower()
                if remote in {"notstarted", "inprogress", "postponed"}:
                    receipt = await client.cancel_build(project, run_id)
                    if str(receipt.get("id")) != run_id:
                        state, error = "uncertain", "Azure cancellation receipt did not match"
                    # A successful PATCH only acknowledges the request, never frees the slot.
                elif remote not in {"cancelling", "canceling"}:
                    state, error = "uncertain", "Azure cancellation or terminal status is not confirmed"
        except AzurePipelinesApiError:
            state, error = "uncertain", "Azure build status or cancellation could not be confirmed"

        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if (not res or _build_scope(config) != scope
                or str(res.get("provider_instance_ref") or "") != run_id):
                _fail("conflict", "Azure build ownership changed during release", retryable=True)
            # A concurrent authoritative reconcile may already have seen completion.
            if res.get("state") in ("released", "failed"):
                state, error = "released", None
            res["state"] = state
            res["last_error"] = error
            res["updated_at"] = utc_now()
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            result = {"resource_id": res_id, "state": state}
            if state == "released":
                await self.store.record_op_dedup(op_id, "release_resource", data, result)

        await self._notify_changed("resource", f"res:{res_id}")
        if state == "released":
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
                try:
                    config, _ = await self.store.load_config(default_config)
                    quota, _ = await self.store.load_quota(default_quota)
                except StorageReadError:
                    return
                if (
                    quota.get("status") != "unknown"
                    or not config.get("enabled", True)
                    or not is_configured(config)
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
            config, specs, quota, resources = await self._load_state_locked()
            if not is_configured(config):
                quota = default_quota()
                meta = await self._publish_locked(config, quota, specs, resources)
                return {
                    "provider_id": PROVIDER_ID,
                    "reconciled": False,
                    "provider_status": meta["status"],
                    "reason": "unconfigured",
                    "observed_at": utc_now(),
                }
            project = config["project"]
            pipe_id = str(config.get("pipeline_id") or "").strip()
            observed_scope = _build_scope(config)
            observed_token = config.get("api_token")
            client = self._make_client(config)

        discovered_pipe_id = ""
        if not pipe_id:
            try:
                pipes = await client.list_pipelines(project)
                if pipes:
                    discovered_pipe_id = str(pipes[0].get("id") or "").strip()
            except AzurePipelinesApiError as exc:
                _fail("provider_error", f"连接 Azure DevOps 获取流水线列表失败: {exc}", retryable=exc.retryable)

        now_dt = datetime.now(timezone.utc)
        month_start_iso = datetime(now_dt.year, now_dt.month, 1, tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        try:
            builds = await client.list_builds(project, min_time=month_start_iso)
        except AzurePipelinesApiError as exc:
            network_error = exc.retryable and exc.status_code is None
            async with self.lock:
                config, specs, quota, resources = await self._load_state_locked()
                if _build_scope(config) != observed_scope or config.get("api_token") != observed_token:
                    _fail("conflict", "Azure target changed during refresh", retryable=True)
                if discovered_pipe_id:
                    config["pipeline_id"] = discovered_pipe_id
                quota = default_quota()
                await self._publish_locked(config, quota, specs, resources, write_config=bool(discovered_pipe_id))
                if network_error and (self._quota_recovery is None or self._quota_recovery.done()):
                    self._quota_recovery = self._spawn(self._recover_quota_after_network_failure())
            await self._notify_changed("quota", "current")
            _fail(
                "provider_error", f"拉取 Azure Pipelines 月度构建用量失败: {exc}",
                retryable=exc.retryable, details={"network_error": network_error},
            )

        builds_by_id = {str(b.get("id")): b for b in builds if b.get("id") is not None}
        changed_resources: list[dict[str, Any]] = []
        async with self.lock:
            config, specs, _quota, resources = await self._load_state_locked()
            if _build_scope(config) != observed_scope or config.get("api_token") != observed_token:
                _fail("conflict", "Azure target changed during refresh", retryable=True)
            if discovered_pipe_id:
                config["pipeline_id"] = discovered_pipe_id
            current_scope = _build_scope(config)
            for res in resources.values():
                if res.get("state") in ACTIVE_RESOURCE_STATES and res.get("azure_build_scope", current_scope) == current_scope:
                    ref = str(res.get("provider_instance_ref") or "").strip()
                    b = builds_by_id.get(ref)
                    if b and _matches_build(b, ref, current_scope[3]) and _build_ended(b):
                        outcome = str(b.get("result")).lower()
                        res["state"] = "failed" if outcome == "failed" and res["state"] in ("ready", "creating", "starting") else "released"
                        res["updated_at"] = utc_now()
                        changed_resources.append(res)
            quota = build_quota_from_builds(builds, config, specs, now=now_dt)
            meta = await self._publish_locked(
                config,
                quota,
                specs,
                resources,
                write_config=bool(discovered_pipe_id),
                changed_resources=changed_resources,
            )
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "quota_only": quota_only,
                "provider_status": meta["status"],
                "quota_status": quota["status"],
                "organization_quota_status": quota["organization_quota_status"],
                "observed_at": quota["observed_at"],
            }

        await self._notify_changed("quota", "current")
        return out


provider = AzurePipelinesComputeProvider(domain)


@domain.handler("get_config_schema")
async def get_config_schema(_msg: Any) -> dict[str, Any]:
    return provider.get_config_schema()


@domain.handler("get_config")
async def get_config(_msg: Any) -> dict[str, Any]:
    return await provider.get_redacted_config()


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


async def _on_start() -> None:
    await provider.bootstrap()

    async def _post_start() -> None:
        await provider.register_settings_with_ui()
        try:
            config, _ = await provider.store.load_config(default_config)
        except StorageReadError:
            return
        if is_configured(config) and config.get("enabled", True):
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
