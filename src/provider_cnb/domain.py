"""CNB Cloud Compute Provider Domain (`provider_cnb`).

Independent, consumer-agnostic compute provider implementing the aligned
10-handler compute contract backed directly by `store_provider_cnb` as sole SSOT
(zero resident mutable business replicas) and CNB's real Open API.
"""

from __future__ import annotations

import asyncio
import base64
import re
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any
import uuid

from atelier_sdk import AtelierDomain, DomainExecutionFailed
from runnermeld_provider_base.peer_link import create_provider_peer_link
from runnermeld_provider_base.store import ProviderStore, StorageReadError

from .build import DEFAULT_CPU_CORES, EVENT as BUILD_EVENT, render as render_build, terminal as build_ended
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
    remaining_free_core_seconds,
    sync_specs_from_cnb_quota,
    utc_now,
    validate_config_update,
)

domain = AtelierDomain("provider_cnb")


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
        if dim.get("name") == "dev_cpu_core_hours":
            dim["soft_limit_remaining"] = int(config["cpu_soft_remaining_hours"])
            dim["hard_limit_remaining"] = int(config["cpu_hard_remaining_hours"])
        elif dim.get("name") == "dev_gpu_core_hours":
            dim["soft_limit_remaining"] = int(config["gpu_soft_remaining_hours"])
            dim["hard_limit_remaining"] = int(config["gpu_hard_remaining_hours"])


def _format_redacted_config(config: dict[str, Any], specs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    values = deepcopy(config)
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
        for spec in sorted(specs.values(), key=lambda s: s["spec_id"])
    ]
    return {"values": values}


class CnbComputeProvider:
    """Real CNB Cloud compute provider backed directly by `store_provider_cnb`."""

    def __init__(self, sdk_domain: Any, client_factory=CnbClient) -> None:
        self.sdk = sdk_domain
        self.store = ProviderStore(sdk_domain, PROVIDER_ID)
        self.peer_link = create_provider_peer_link(sdk_domain, PROVIDER_ID, build_settings_schema)
        self._client_factory = client_factory
        self.lock = asyncio.Lock()
        # Ephemeral SSH access descriptors live ONLY in memory while state == "ready"
        self._ephemeral_access: dict[str, dict[str, Any]] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _make_client(self, config: dict[str, Any]) -> CnbClient:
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
                        specs[sid]["branch"] = item["branch"]
                        specs[sid]["capacity"] = item["capacity"]
                        specs[sid]["enabled"] = item["enabled"]
                    else:
                        is_gpu = "gpu" in sid.lower()
                        arch = "arm64" if "arm64" in sid.lower() else "x64"
                        specs[sid] = {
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

        startup_script = str(data.get("startup_script") or "").strip()
        raw_env = data.get("startup_env") if isinstance(data.get("startup_env"), dict) else {}
        is_build_mode = bool(startup_script)
        mode = "build" if is_build_mode else "workspace"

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
            if not is_configured(config):
                _fail("disabled", "CNB 厂商尚未配置组织路径、宿主仓库或访问令牌")
            if not is_build_mode and not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason in ("quota_unavailable", "quota_dimension_missing") else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail(
                    "capacity_unavailable",
                    f"规格 '{spec_id}' 并发容量已达上限 ({spec['active_count']}/{spec['capacity']})",
                    retryable=True,
                )

            repo = config["workspace_repo"]
            branch = str((config.get("build_branch") or "main") if is_build_mode else (spec.get("branch") or "main"))
            spec_arch = str(spec.get("arch") or "x64").lower()
            spec_cpus = DEFAULT_CPU_CORES if is_build_mode else int((spec.get("hardware") or {}).get("cpu_cores") or 8)
            client = self._make_client(config)

            # Reserve slot in authoritative storage before calling CNB API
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
                "mode": mode,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            resources[res_id] = resource
            await self._publish_locked(config, quota, specs, resources, changed_resources=[resource])

        # Call the CNB SDK outside the lock. A missing ref is not a cloud
        # resource, and must not cause a fallback to another architecture.
        try:
            branch_info = await client.get_branch(repo, branch)
            if branch_info.get("name") not in {branch, f"refs/heads/{branch}"}:
                raise CnbApiError("CNB did not confirm the exact requested branch")
            if is_build_mode:
                # This legacy submission is a CI pipeline, not a dev workspace.
                # Refuse any unrecognized/non-CPU specification instead of
                # starting a different class of compute than the request.
                if (spec.get("hardware") or {}).get("gpu") or spec_arch not in {"x64", "arm64"}:
                    raise CnbApiError("CNB build does not match the requested compute spec")
                try:
                    quota_doc, usage_doc = await asyncio.gather(
                        client.get_charge_quota(config["org_slug"]),
                        client.get_charge_volume(config["org_slug"]),
                    )
                except CnbApiError as exc:
                    # No mutation has been attempted yet; the outcome is known.
                    raise CnbApiError("CNB build free quota unavailable", retryable=exc.retryable) from None
                remaining = remaining_free_core_seconds(quota_doc, usage_doc, "ci_in_sec")
                floor = max(300 * spec_cpus, 3600 * int(config["cpu_hard_remaining_hours"]))
                if remaining is None or remaining <= floor:
                    raise CnbApiError("CNB build free quota unavailable or insufficient")
                try:
                    inline_yaml = render_build(branch, spec_arch, spec_cpus)
                except ValueError as exc:
                    raise CnbApiError(str(exc)) from None
                commit = branch_info.get("commit")
                revision = commit.get("sha") if isinstance(commit, dict) else None
                if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", revision):
                    raise CnbApiError("CNB build source commit is unverified")
                build_env = {str(k): str(v) for k, v in raw_env.items()}
                build_env["RM_BOOTSTRAP_B64"] = base64.b64encode(startup_script.encode("utf-8")).decode("ascii")
                start_resp = await client.start_build(
                    repo,
                    branch=branch,
                    sha=revision,
                    event=BUILD_EVENT,
                    title=f"Compute {spec_id} {res_id}",
                    config_yaml=inline_yaml,
                    env=build_env,
                )
            else:
                prior_workspaces = await client.workspace_inventory(repo, branch)
                if any(row.get("branch") == branch for row in prior_workspaces):
                    raise CnbApiError("CNB workspace already exists on the requested branch")
                start_resp = await client.start_workspace(repo, branch=branch)
            sn = str(start_resp.get("sn") or "").strip()
            if is_build_mode and start_resp.get("success") is False and not sn:
                raise CnbApiError("CNB build submission rejected")
            if not sn:
                # A response without a newly issued SN cannot be used to take
                # ownership of an existing workspace or assume nothing started.
                raise CnbApiError("CNB returned no new resource SN", outcome_unknown=True)
        except CnbApiError as exc:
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
            _fail("provider_error", str(exc), retryable=exc.retryable,
                  details={"resource_id": res_id, "outcome_unknown": exc.outcome_unknown})

        initial_state = "creating"
        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources[res_id]
            res["mode"] = "build" if is_build_mode else "workspace"
            res["state"] = initial_state
            res["provider_instance_ref"] = sn or None
            res["updated_at"] = utc_now()
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": initial_state,
                "provider_instance_ref": sn or None,
                "build_log_url": start_resp.get("buildLogUrl"),
            }
            await self.store.record_op_dedup(op_id, "create_resource", data, result)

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
        async with self.lock:
            config, _ = await self.store.load_config(default_config)
            client = self._make_client(config)
        for _ in range(360):
            await asyncio.sleep(10.0)
            async with self.lock:
                res = await self.store.load_resource(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
            try:
                info = await client.get_build_status(repo, sn)
                st = str(info.get("status") or "").lower()
                if build_ended(info):
                    new_state = "released" if st == "success" else "failed"
                    async with self.lock:
                        config, specs, quota, resources = await self._load_state_locked()
                        res = resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        res["state"] = new_state
                        if new_state == "failed":
                            res["last_error"] = f"CNB build {sn} ended with status '{st}'"
                        res["updated_at"] = utc_now()
                        await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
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
        async with self.lock:
            config, _ = await self.store.load_config(default_config)
            client = self._make_client(config)
        for _ in range(60):
            await asyncio.sleep(3.0)
            async with self.lock:
                res = await self.store.load_resource(res_id)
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
                            config, specs, quota, resources = await self._load_state_locked()
                            res = resources.get(res_id)
                            if not res or res.get("state") != "creating":
                                return
                            res["state"] = "ready"
                            res["updated_at"] = utc_now()
                            self._ephemeral_access[res_id] = access
                            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
                        await self._notify_changed("resource", f"res:{res_id}")
                        self.sdk.logger.info(
                            f"CNB workspace {sn} ({res_id}) is ready",
                            component=PROVIDER_ID,
                        )
                        return
            except CnbApiError:
                pass

        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if res and res.get("state") == "creating":
                res["state"] = "uncertain"
                res["last_error"] = "等待 CNB 工作空间就绪超时，请触发对账确认状态"
                res["updated_at"] = utc_now()
                await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
        await self._notify_changed("resource", f"res:{res_id}")

    async def acquire_access(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not str(data.get("resource_id") or "").strip():
            _fail("invalid_request", "acquire_access 必须提供 resource_id")
        res_id = str(data["resource_id"]).strip()

        async with self.lock:
            try:
                res = await self.store.load_resource(res_id)
                config, _ = await self.store.load_config(default_config)
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("state") != "ready":
                _fail("conflict", f"计算资源 '{res_id}' 当前处于 {res.get('state')}，仅 ready 状态可签发接入凭据")
            if res.get("mode") == "build":
                _fail("conflict", "CNB builds do not expose Workspace SSH access")
            access = deepcopy(self._ephemeral_access.get(res_id))
            sn = res.get("provider_instance_ref")
            repo = config["workspace_repo"]
            client = self._make_client(config)

        if not access and sn:
            try:
                detail = await client.get_workspace_detail(repo, sn)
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
            try:
                res = await self.store.load_resource(res_id)
            except StorageReadError as exc:
                _fail("storage_error", str(exc), retryable=True)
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
            cached = await self._check_op_dedup_locked(op_id, "stop_resource", data)
            if cached is not None:
                return cached
            config, specs, quota, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("mode") == "build":
                _fail("invalid_request", "CNB build stop requires release_resource; cancellation is not graceful")
            sn = res.get("provider_instance_ref")
            res["state"] = "stopping"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            configured = is_configured(config)
            client = self._make_client(config)

        if sn and configured:
            try:
                await client.stop_workspace(sn)
            except CnbApiError as exc:
                self.sdk.logger.warn(f"CNB stop_workspace({sn}) error: {exc}", component=PROVIDER_ID)

        async with self.lock:
            config, specs, quota, resources = await self._load_state_locked()
            res = resources[res_id]
            res["state"] = "stopped"
            res["updated_at"] = utc_now()
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            result = {"resource_id": res_id, "state": "stopped"}
            await self.store.record_op_dedup(op_id, "stop_resource", data, result)
            configured = is_configured(config)

        await self._notify_changed("resource", f"res:{res_id}")
        if configured:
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
            cached = await self._check_op_dedup_locked(op_id, "release_resource", data)
            if cached is not None:
                return cached
            config, specs, quota, resources = await self._load_state_locked()
            res = resources.get(res_id)
            if not res:
                _fail("not_found", f"未找到计算资源 '{res_id}'")
            if res.get("state") == "released":
                return {"resource_id": res_id, "state": "released", "idempotent_hit": True}
            sn = res.get("provider_instance_ref")
            if res.get("state") in {"creating", "uncertain"} and not sn:
                _fail("resource_not_ready", "CNB 尚未返回资源 ID，暂无法释放", retryable=True)
            mode = res.get("mode", "workspace")
            repo = config["workspace_repo"]
            configured = is_configured(config)
            res["state"] = "releasing"
            res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            await self._publish_locked(config, quota, specs, resources, changed_resources=[res])
            client = self._make_client(config)

        if sn:
            if not configured:
                _fail("provider_unavailable", "CNB 配置不可用，无法释放计算资源", retryable=True)
            try:
                if mode == "build":
                    info = await client.get_build_status(repo, sn)
                    if not build_ended(info):
                        try:
                            await client.stop_build(repo, sn)
                        except CnbApiError as exc:
                            if exc.status_code != 422 or "STOP_FAIL_WRONG_STATUS" not in str(exc):
                                raise
                        info = await client.get_build_status(repo, sn)
                        if not build_ended(info):
                            _fail("resource_not_ready", "CNB build termination is not confirmed", retryable=True)
                else:
                    branch = res.get("branch")
                    if not isinstance(branch, str) or not branch:
                        _fail("provider_error", "CNB workspace branch is not recorded")
                    if not await client.release_workspace(repo, branch, sn):
                        _fail("resource_not_ready", "CNB workspace closure/deletion is not confirmed", retryable=True)
            except CnbApiError as exc:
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
            org_slug = config["org_slug"]
            repo = config["workspace_repo"]
            client = self._make_client(config)

        # 1. Fetch authoritative monthly quota & usage from CNB Open API
        try:
            quota_resp, volume_resp = await asyncio.gather(
                client.get_charge_quota(org_slug),
                client.get_charge_volume(org_slug),
            )
        except CnbApiError as exc:
            async with self.lock:
                config, specs, quota, resources = await self._load_state_locked()
                quota["status"] = "unknown"
                quota["observed_at"] = utc_now()
                await self._publish_locked(config, quota, specs, resources)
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
                resources = await self.store.load_resources()
                for rid, res in resources.items():
                    if res.get("mode") == "build" and res.get("state") in ("creating", "ready", "uncertain") and res.get("provider_instance_ref"):
                        active_builds.append((rid, str(res["provider_instance_ref"])))

        build_status_map: dict[str, str] = {}
        for rid, bsn in active_builds:
            try:
                binfo = await client.get_build_status(repo, bsn)
                bst = str(binfo.get("status") or "").lower()
                if build_ended(binfo):
                    build_status_map[rid] = bst
            except CnbApiError:
                pass

        changed_resources: list[dict[str, Any]] = []
        async with self.lock:
            config, specs, _quota, resources = await self._load_state_locked()
            removed_specs = sync_specs_from_cnb_quota(specs, quota_resp)
            for sid in removed_specs:
                await self.sdk.storage_delete(record_id=f"spec:{sid}")
            quota = build_quota_from_cnb(quota_resp, volume_resp, config, specs)
            if not quota_only:
                for rid, bst in build_status_map.items():
                    res = resources.get(rid)
                    if res and res.get("state") in ("creating", "ready", "uncertain"):
                        res["state"] = "released" if bst == "success" else "failed"
                        res["updated_at"] = utc_now()
                        changed_resources.append(res)
                if ws_fetched:
                    for res in resources.values():
                        sn = res.get("provider_instance_ref")
                        if not sn or res.get("mode") == "build":
                            continue
                        remote = ws_by_sn.get(sn)
                        if remote:
                            remote_status = str(remote.get("status") or "").lower()
                            if remote_status == "running" and res.get("state") in ("creating", "uncertain"):
                                res["state"] = "ready"
                                res["updated_at"] = utc_now()
                                changed_resources.append(res)
                            elif remote_status == "closed" and res.get("state") in ("ready", "creating", "uncertain"):
                                # Further release still has to delete the closed workspace.
                                res["state"] = "stopping"
                                res["updated_at"] = utc_now()
                                self._ephemeral_access.pop(res["resource_id"], None)
                                changed_resources.append(res)
            meta = await self._publish_locked(
                config, quota, specs, resources, changed_resources=changed_resources
            )
            out = {
                "provider_id": PROVIDER_ID,
                "reconciled": True,
                "quota_only": quota_only,
                "provider_status": meta["status"],
                "quota_status": quota["status"],
                "dimensions": len(quota.get("dimensions") or []),
                "observed_at": quota["observed_at"],
            }

        if changed_resources:
            await self._notify_changed("resource")
        await self._notify_changed("quota", "current")
        return out


provider = CnbComputeProvider(domain)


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
