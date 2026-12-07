"""CircleCI Multi-Architecture Compute Provider Domain (`provider_circleci`).

Exposes Linux x64, Linux ARM64, and Windows x64 ephemeral compute through
CircleCI API v2, implementing the aligned 10-handler compute contract backed
directly by `store_provider_circleci` as sole SSOT (zero resident business replicas).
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

from .client import CircleCiApiError, CircleCiClient
from .state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_quota_from_insights,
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

domain = AtelierDomain("provider_circleci")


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


def _sync_quota_thresholds(config: dict[str, Any], quota: dict[str, Any]) -> None:
    for dim in quota.get("dimensions") or []:
        if dim.get("name") == "circleci_credits":
            dim["soft_limit_remaining"] = int(config["credits_soft_remaining"])
            dim["hard_limit_remaining"] = int(config["credits_hard_remaining"])


def _format_redacted_config(config: dict[str, Any], specs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    values = deepcopy(config)
    raw_token = str(values.get("api_token") or "")
    values["api_token"] = ""
    values["api_token_configured"] = bool(raw_token)
    values["api_token_hint"] = mask_secret_hint(raw_token)
    values["spec_capacities"] = [
        {
            "spec_id": spec["spec_id"],
            "resource_class": spec.get("resource_class", "medium"),
            "capacity": int(spec["capacity"]),
            "enabled": bool(spec["enabled"]),
        }
        for spec in sorted(specs.values(), key=lambda s: s["spec_id"])
    ]
    return {"values": values}


class CircleCiComputeProvider:
    """CircleCI multi-architecture compute provider backed directly by `store_provider_circleci`."""

    def __init__(self, sdk_domain: Any, client_factory=CircleCiClient) -> None:
        self.sdk = sdk_domain
        self.store = ProviderStore(sdk_domain, PROVIDER_ID)
        self.peer_link = create_provider_peer_link(sdk_domain, PROVIDER_ID, build_settings_schema)
        self._client_factory = client_factory
        self.lock = asyncio.Lock()
        self._ephemeral_access: dict[str, dict[str, Any]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _make_client(self, config: dict[str, Any]) -> CircleCiClient:
        return self._client_factory(config["api_base"], config["api_token"])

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
                        specs[sid]["resource_class"] = item["resource_class"]
                        specs[sid]["capacity"] = item["capacity"]
                        specs[sid]["enabled"] = item["enabled"]
                    else:
                        sl = sid.lower()
                        os_name = "windows" if "win" in sl else "macos" if "mac" in sl else "linux"
                        arch = "arm64" if "arm" in sl else "x64"
                        specs[sid] = {
                            "spec_id": sid,
                            "display_name": f"CircleCI {sid} ({item['resource_class']})",
                            "resource_class": item["resource_class"],
                            "credits_per_min": 40 if os_name == "windows" else 13 if arch == "arm64" else 10,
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
                            "hardware": {"cpu_cores": 2, "memory_mb": 4096, "disk_gb": 20, "gpu": None},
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
                    f"CircleCI post-save reconcile failed: {exc.payload.get('error', {}).get('message', '')}",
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

        script = str(data.get("startup_script") or "")
        encoded = base64.b64encode(script.encode("utf-8")).decode("ascii")
        # CircleCI documents a limit of 512 characters per pipeline parameter.
        chunk_size = 500
        if len(encoded) > 24 * chunk_size:
            _fail("invalid_request", "startup_script exceeds the CircleCI pipeline transport limit")
        bootstrap_params = {
            f"rm_bootstrap_{index // chunk_size:02d}": encoded[index:index + chunk_size]
            for index in range(0, len(encoded), chunk_size)
        }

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

            recompute_spec_admission(config, quota, specs, resources)
            spec = specs[spec_id]
            if not config.get("enabled", True) or not spec.get("enabled", True):
                _fail("disabled", f"厂商或规格 '{spec_id}' 已停用")
            if not is_configured(config) or not str(config.get("project_slug") or "").strip():
                _fail("disabled", "CircleCI 尚未配置宿主项目路径（project_slug）或 API Token")
            if not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason == "quota_unavailable" else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail(
                    "capacity_unavailable",
                    f"规格 '{spec_id}' 并发容量已达上限 ({spec['active_count']}/{spec['capacity']})",
                    retryable=True,
                )

            project_slug = config["project_slug"]
            branch = str(config.get("default_branch") or "main")
            rc = str(spec.get("resource_class") or "medium")
            client = self._make_client(config)

            res_id = f"cci-{uuid.uuid4().hex[:8]}"
            now = utc_now()
            resource = {
                "resource_id": res_id,
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "lifecycle_mode": "ephemeral",
                "state": "creating",
                "client_ref": client_ref,
                "provider_instance_ref": None,
                "workflow_id": None,
                "resource_class": rc,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            resources[res_id] = resource
            await self._publish_locked(config, quota, specs, resources, changed_resources=[resource])

        raw_env = data.get("startup_env") if isinstance(data.get("startup_env"), dict) else {}
        pipe_params: dict[str, Any] = {"rm_spec_id": spec_id, "rm_resource_class": rc}
        for k, v in raw_env.items():
            key_l = str(k).strip().lower()
            val_s = str(v)
            if key_l and len(val_s) <= 500:
                pipe_params[key_l] = val_s
        pipe_params.update(bootstrap_params)

        try:
            pipe = await client.trigger_pipeline(
                project_slug,
                branch=branch,
                parameters=pipe_params,
            )
            pipe_id = str(pipe.get("id") or "").strip()
        except CircleCiApiError as exc:
            async with self.lock:
                config, specs, quota, resources = await self._load_state_locked()
                if res_id in resources:
                    resources[res_id]["state"] = "failed"
                    resources[res_id]["last_error"] = str(exc)
                    resources[res_id]["updated_at"] = utc_now()
                    await self._publish_locked(
                        config, quota, specs, resources, changed_resources=[resources[res_id]]
                    )
            await self._notify_changed("resource", f"res:{res_id}")
            _fail("provider_error", str(exc), retryable=exc.retryable)

        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources[res_id]
            res["provider_instance_ref"] = pipe_id or None
            res["updated_at"] = utc_now()
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": "creating",
                "provider_instance_ref": pipe_id or None,
            }
            await self.store.record_op_dedup(op_id, "create_resource", data, result)

        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.info(
            f"CircleCI triggered pipeline {pipe_id} ({res_id}, spec={spec_id}, rc={rc})",
            component=PROVIDER_ID,
        )
        if pipe_id:
            self._spawn(self._poll_pipeline_workflow(res_id, pipe_id, rc))
        return result

    async def _poll_pipeline_workflow(self, res_id: str, pipe_id: str, rc: str) -> None:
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
                workflows = await client.list_pipeline_workflows(pipe_id)
                if workflows:
                    wf = workflows[0]
                    wf_id = str(wf.get("id") or "")
                    st = str(wf.get("status") or "").lower()
                    transitioned = False
                    terminal = False
                    async with self.lock:
                        config, specs, quota, resources = await self._load_state_locked()
                        res = resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        if wf_id:
                            res["workflow_id"] = wf_id
                        if st == "running" and res.get("state") == "creating":
                            res["state"] = "ready"
                            res["updated_at"] = utc_now()
                            self._ephemeral_access[res_id] = {
                                "protocol": "pipeline",
                                "pipeline_id": pipe_id,
                                "workflow_id": wf_id,
                                "resource_class": rc,
                            }
                            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
                            transitioned = True
                        elif st in ("success", "failed", "canceled", "error", "failing", "unauthorized"):
                            new_state = "released" if st == "success" else "failed"
                            res["state"] = new_state
                            if new_state == "failed":
                                res["last_error"] = f"CircleCI workflow {wf_id or pipe_id} ended with '{st}'"
                            res["updated_at"] = utc_now()
                            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
                            transitioned = True
                            terminal = True
                    if transitioned:
                        await self._notify_changed("resource", f"res:{res_id}")
                    if terminal:
                        if st != "success":
                            self.sdk.logger.warn(f"CircleCI workflow {wf_id or pipe_id} ({res_id}) failed: {st}", component=PROVIDER_ID)
                        else:
                            self.sdk.logger.info(f"CircleCI workflow {wf_id or pipe_id} ({res_id}) completed", component=PROVIDER_ID)
                        self._spawn(self._post_release_quota_refresh())
                        return
            except CircleCiApiError:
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
                "pipeline_id": str(res.get("provider_instance_ref") or ""),
                "workflow_id": str(res.get("workflow_id") or ""),
                "resource_class": str(res.get("resource_class") or ""),
            }

        lease_exp = (datetime.now(timezone.utc) + timedelta(minutes=60)).isoformat().replace("+00:00", "Z")
        return {
            "resource_id": res_id,
            "state": "ready",
            "access": access,
            "lease_expires_at": lease_exp,
        }

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "CircleCI 仅支持 ephemeral 临时 Pipeline 运行，不支持 start_resource")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "CircleCI 仅支持 ephemeral 临时 Pipeline 运行，请直接调用 release_resource")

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
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("state") == "released":
                return {"resource_id": res_id, "state": "released", "idempotent_hit": True}
            wf_id = res.get("workflow_id")
            pipe_id = res.get("provider_instance_ref")
            if res.get("state") == "creating" and not (wf_id or pipe_id):
                _fail("resource_not_ready", "CircleCI 流水线尚未返回 ID，暂无法取消", retryable=True)
            configured = is_configured(config)
            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            client = self._make_client(config)

        if wf_id or pipe_id:
            if not configured:
                _fail("provider_unavailable", "CircleCI 配置不可用，无法取消工作流", retryable=True)
            try:
                if not wf_id:
                    workflows = await client.list_pipeline_workflows(pipe_id)
                    wf_id = workflows[0].get("id") if workflows else None
                    if not wf_id:
                        _fail("provider_unavailable", "CircleCI 工作流尚未生成，暂无法取消", retryable=True)
                await client.cancel_workflow(wf_id)
            except CircleCiApiError as exc:
                _fail("provider_error", str(exc), retryable=exc.retryable)

        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources[res_id]
            res["state"] = "released"
            res["updated_at"] = utc_now()
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            result = {"resource_id": res_id, "state": "released"}
            await self.store.record_op_dedup(op_id, "release_resource", data, result)
            configured = is_configured(config)

        await self._notify_changed("resource", f"res:{res_id}")
        if configured:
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
            org_slug = str(config.get("org_slug") or "").strip()
            client = self._make_client(config)

        # Auto-discover org_slug from /me/collaborations if omitted
        discovered_org_slug = ""
        if not org_slug:
            try:
                collabs = await client.list_collaborations()
                for c in collabs:
                    slug = str(c.get("slug") or "").strip()
                    if slug:
                        discovered_org_slug = slug
                        break
                    vcs = str(c.get("vcs_type") or "gh").lower()
                    vcs_short = "gh" if vcs in ("github", "gh") else "bb" if vcs in ("bitbucket", "bb") else vcs
                    name = str(c.get("name") or "").strip()
                    if name:
                        discovered_org_slug = f"{vcs_short}/{name}"
                        break
                if discovered_org_slug:
                    org_slug = discovered_org_slug
            except CircleCiApiError as exc:
                _fail("provider_error", f"识别 CircleCI 组织失败: {exc}", retryable=exc.retryable)

        if not org_slug:
            _fail("invalid_request", "未找到关联的 CircleCI 组织，请手动填写 org_slug（如 gh/CurioForges）")

        try:
            summary_resp = await client.get_org_summary(org_slug, window="last-30-days")
        except CircleCiApiError as exc:
            async with self.lock:
                config, specs, quota, resources = await self._load_state_locked()
                if discovered_org_slug:
                    config["org_slug"] = discovered_org_slug
                quota["status"] = "unknown"
                quota["observed_at"] = utc_now()
                await self._publish_locked(config, quota, specs, resources, write_config=bool(discovered_org_slug))
            await self._notify_changed("quota", "current")
            _fail("provider_error", f"拉取 CircleCI Credits 用量失败: {exc}", retryable=exc.retryable)

        active_pipes: list[tuple[str, str]] = []
        if not quota_only:
            async with self.lock:
                resources = await self.store.load_resources()
                for rid, res in resources.items():
                    if res.get("state") in ("creating", "ready") and res.get("provider_instance_ref"):
                        active_pipes.append((rid, str(res["provider_instance_ref"])))

        pipe_states: dict[str, tuple[str, str]] = {}
        for rid, pid_ref in active_pipes:
            try:
                wfs = await client.list_pipeline_workflows(pid_ref)
                if wfs:
                    pipe_states[rid] = (str(wfs[0].get("id") or ""), str(wfs[0].get("status") or "").lower())
            except CircleCiApiError:
                pass

        changed_resources: list[dict[str, Any]] = []
        async with self.lock:
            config, specs, _quota, resources = await self._load_state_locked()
            if discovered_org_slug:
                config["org_slug"] = discovered_org_slug
            quota = build_quota_from_insights(summary_resp, config, specs)
            for rid, (wf_id, st) in pipe_states.items():
                res = resources.get(rid)
                if res and res.get("state") in ("creating", "ready"):
                    if wf_id:
                        res["workflow_id"] = wf_id
                    if st in ("success", "failed", "canceled", "error", "failing", "unauthorized"):
                        res["state"] = "released" if st == "success" else "failed"
                        res["updated_at"] = utc_now()
                        changed_resources.append(res)
            meta = await self._publish_locked(
                config,
                quota,
                specs,
                resources,
                write_config=bool(discovered_org_slug),
                changed_resources=changed_resources,
            )
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "quota_only": quota_only,
                "org_slug": org_slug,
                "provider_status": meta["status"],
                "quota_status": quota["status"],
                "specs_count": len(specs),
                "observed_at": quota["observed_at"],
            }

        if changed_resources:
            await self._notify_changed("resource")
        await self._notify_changed("quota", "current")
        return out


provider = CircleCiComputeProvider(domain)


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
