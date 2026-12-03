"""RunnerMeld `provider_blacksmith` domain (Python + packaged `atelier_sdk` 0.0.4).

Manages ephemeral Blacksmith Apple M4 / Windows / Linux compute via GitHub Actions
`workflow_dispatch`, tracks monthly free-minute consumption, and enforces strict-free
admission with zero upper-layer consumer coupling.
"""

from __future__ import annotations

import asyncio
import base64
import uuid
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any

from atelier_sdk import AtelierDomain, DomainExecutionFailed, DomainRequestError

from provider_blacksmith.client import BlacksmithApiError, BlacksmithClient
from provider_blacksmith.state import (
    ACTIVE_RESOURCE_STATES,
    PROVIDER_ID,
    build_quota_from_runs,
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

domain = AtelierDomain("provider_blacksmith")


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


def _extract_rows(result: Any) -> list[dict[str, Any]]:
    if not isinstance(result, dict):
        return []
    raw = result.get("records") or result.get("rows") or result.get("items") or []
    if not isinstance(raw, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        data = item.get("data")
        rows.append(data if isinstance(data, dict) else item)
    return rows


class BlacksmithComputeProvider:
    """Blacksmith GitHub Actions compute provider backed by `store_provider_blacksmith`."""

    def __init__(self, sdk_domain: Any, client_factory=BlacksmithClient) -> None:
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

    def _make_client(self) -> BlacksmithClient:
        return self._client_factory(
            api_base=self.config["api_base"],
            github_token=self.config.get("github_token", ""),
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
            if dim.get("name") == "blacksmith_free_minutes":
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
            self.sdk.logger.info("Registered Blacksmith settings schema with web host", component=PROVIDER_ID)
        except (DomainRequestError, Exception):  # noqa: BLE001
            pass

    def get_config_schema(self) -> dict[str, Any]:
        return build_settings_schema()

    def get_redacted_config(self) -> dict[str, Any]:
        values = deepcopy(self.config)
        raw = str(values.get("github_token") or "")
        values["github_token"] = ""
        values["github_token_configured"] = bool(raw)
        values["github_token_hint"] = mask_secret_hint(raw)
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
            should_reconcile = is_configured(self.config) and bool(self.config.get("enabled", True))
            await self._persist_all_locked()
            result = {
                "updated": True,
                "provider_id": PROVIDER_ID,
                "provider_status": self.meta["status"],
                "reconciled": False,
                "updated_at": self.meta["updated_at"],
            }
            if op_id:
                rec = {"operation_id": op_id, "action": "set_config", "result": result, "updated_at": utc_now()}
                self.op_dedup[op_id] = rec
                await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("config", "global")
        if should_reconcile:
            try:
                await self.reconcile({"quota_only": True})
                result["reconciled"] = True
                result["provider_status"] = self.meta["status"]
            except DomainExecutionFailed as exc:
                self.sdk.logger.warn(
                    f"Blacksmith post-save reconcile failed: {exc.payload.get('error', {}).get('message', '')}",
                    component=PROVIDER_ID,
                )
        return result

    async def set_enabled(self, data: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(data, dict) or not isinstance(data.get("enabled"), bool):
            _fail("invalid_request", "set_enabled 必须提供布尔值 enabled")
        spec_id = data.get("spec_id")
        enabled = data["enabled"]

        async with self.lock:
            if spec_id is None:
                self.config["enabled"] = enabled
                target = "provider"
            else:
                sid = str(spec_id)
                if sid not in self.specs:
                    _fail("not_found", f"未找到算力规格 '{sid}'")
                self.specs[sid]["enabled"] = enabled
                target = f"spec:{sid}"
            await self._persist_all_locked()
            out = {
                "provider_id": PROVIDER_ID,
                "target": target,
                "enabled": enabled,
                "provider_status": self.meta["status"],
                "updated_at": self.meta["updated_at"],
            }

        await self._notify_changed("spec" if spec_id else "provider_meta")
        return out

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
                _fail("disabled", "Blacksmith 尚未配置 GitHub Token 或桥接仓库")
            if not spec.get("allocatable", False):
                reason = spec.get("allocatable_reason") or spec.get("supply_stage")
                code = "quota_unavailable" if reason == "quota_unavailable" else "quota_exhausted"
                _fail(code, f"规格 '{spec_id}' 当前不可分配: {reason}")
            if int(spec["active_count"]) >= int(spec["capacity"]):
                _fail("capacity_unavailable", f"规格 '{spec_id}' 并发容量已达上限", retryable=True)

            repo_slug = self.config["repo_slug"]
            wf_file = self.config["workflow_file"]
            branch = self.config.get("branch") or "main"
            runner_label = str(spec.get("runner_label") or "blacksmith-2vcpu-ubuntu-2404")
            client = self._make_client()

            res_id = f"bs-{uuid.uuid4().hex[:8]}"
            now = utc_now()
            resource = {
                "resource_id": res_id,
                "provider_id": PROVIDER_ID,
                "spec_id": spec_id,
                "lifecycle_mode": "ephemeral",
                "state": "creating",
                "client_ref": client_ref,
                "provider_instance_ref": None,
                "runner_label": runner_label,
                "created_at": now,
                "updated_at": now,
                "last_error": None,
            }
            self.resources[res_id] = resource
            await self._persist_all_locked()

        # Build generic workflow_dispatch inputs
        inputs: dict[str, str] = {
            "runner_label": runner_label,
            "resource_id": res_id,
        }
        startup_env = data.get("startup_env")
        if isinstance(startup_env, dict):
            key_map = {
                "RM_ENDPOINT": "rm_endpoint",
                "RM_TOKEN": "rm_token",
                "RM_LABELS": "rm_labels",
                "RM_INSTANCE_NAME": "rm_instance_name",
            }
            for ek, ik in key_map.items():
                if ek in startup_env and startup_env[ek] is not None:
                    inputs[ik] = str(startup_env[ek])
        startup_script = data.get("startup_script")
        if isinstance(startup_script, str) and startup_script.strip():
            inputs["rm_bootstrap_b64"] = base64.b64encode(startup_script.encode("utf-8")).decode("ascii")

        # Record pre-dispatch run IDs so we can locate the newly created run
        known_ids: set[str] = set()
        try:
            prev_runs = await client.list_workflow_runs(repo_slug, wf_file, per_page=10)
            known_ids = {str(r.get("id")) for r in prev_runs if r.get("id")}
        except BlacksmithApiError:
            pass

        try:
            await client.dispatch_workflow(repo_slug, wf_file, ref=branch, inputs=inputs)
        except BlacksmithApiError as exc:
            async with self.lock:
                if res_id in self.resources:
                    self.resources[res_id]["state"] = "failed"
                    self.resources[res_id]["last_error"] = str(exc)
                    self.resources[res_id]["updated_at"] = utc_now()
                    await self._persist_all_locked()
            await self._notify_changed("resource", f"res:{res_id}")
            _fail("provider_error", str(exc), retryable=exc.retryable)

        async with self.lock:
            result = {
                "resource_id": res_id,
                "spec_id": spec_id,
                "state": "creating",
                "provider_instance_ref": None,
            }
            rec = {"operation_id": op_id, "action": "create_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)

        await self._notify_changed("resource", f"res:{res_id}")
        self.sdk.logger.info(
            f"Blacksmith dispatched {wf_file} ({res_id}, spec={spec_id}, label={runner_label})",
            component=PROVIDER_ID,
        )
        self._spawn(self._poll_run_lifecycle(res_id, repo_slug, wf_file, known_ids))
        return result

    async def _poll_run_lifecycle(
        self,
        res_id: str,
        repo_slug: str,
        wf_file: str,
        known_ids: set[str],
    ) -> None:
        client = self._make_client()
        run_id: str | None = None

        # Phase 1: discover newly created run_id (up to 30s)
        for _ in range(15):
            await asyncio.sleep(2.0)
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
            try:
                runs = await client.list_workflow_runs(repo_slug, wf_file, per_page=10)
                for r in runs:
                    rid = str(r.get("id") or "")
                    title = str(r.get("display_title") or "")
                    if rid and (res_id in title or rid not in known_ids):
                        run_id = rid
                        break
                if run_id:
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if res:
                            res["provider_instance_ref"] = run_id
                            res["updated_at"] = utc_now()
                            await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                    break
            except BlacksmithApiError:
                pass

        if not run_id:
            return

        # Phase 2: track run until terminal state (up to 60 min)
        for step in range(360):
            async with self.lock:
                res = self.resources.get(res_id)
                if not res or res.get("state") not in ("creating", "ready"):
                    return
                cur_state = res.get("state")
            await asyncio.sleep(3.0 if cur_state == "creating" and step < 30 else 10.0)
            try:
                run = await client.get_workflow_run(repo_slug, run_id)
                st = str(run.get("status") or "").lower()
                if st == "in_progress" and cur_state == "creating":
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") != "creating":
                            return
                        res["state"] = "ready"
                        res["updated_at"] = utc_now()
                        self._ephemeral_access[res_id] = {
                            "protocol": "workflow_dispatch",
                            "run_id": run_id,
                            "html_url": str(run.get("html_url") or ""),
                        }
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                elif st == "completed":
                    concl = str(run.get("conclusion") or "").lower()
                    new_state = "released" if concl == "success" else "failed"
                    async with self.lock:
                        res = self.resources.get(res_id)
                        if not res or res.get("state") not in ("creating", "ready"):
                            return
                        res["state"] = new_state
                        if new_state == "failed":
                            res["last_error"] = f"Blacksmith run #{run_id} ended with '{concl or 'failed'}'"
                        res["updated_at"] = utc_now()
                        await self._persist_all_locked()
                    await self._notify_changed("resource", f"res:{res_id}")
                    if new_state == "failed":
                        self.sdk.logger.warn(f"Blacksmith run #{run_id} ({res_id}) failed: {concl}", component=PROVIDER_ID)
                    else:
                        self.sdk.logger.info(f"Blacksmith run #{run_id} ({res_id}) completed", component=PROVIDER_ID)
                    self._spawn(self._schedule_quota_refresh())
                    return
            except BlacksmithApiError:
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
                "protocol": "workflow_dispatch",
                "run_id": str(res.get("provider_instance_ref") or ""),
            }

        lease_exp = (datetime.now(timezone.utc) + timedelta(minutes=60)).isoformat().replace("+00:00", "Z")
        return {"resource_id": res_id, "state": "ready", "access": access, "lease_expires_at": lease_exp}

    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "Blacksmith 仅支持 ephemeral 临时运行，不支持 start_resource")

    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]:
        _fail("invalid_request", "Blacksmith 仅支持 ephemeral 临时运行，请直接调用 release_resource")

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
            repo_slug = self.config["repo_slug"]
            client = self._make_client()

        if run_id and is_configured(self.config):
            try:
                await client.cancel_workflow_run(repo_slug, run_id)
            except BlacksmithApiError:
                pass

        async with self.lock:
            res = self.resources.get(res_id)
            if res:
                res["state"] = "released"
                res["updated_at"] = utc_now()
            self._ephemeral_access.pop(res_id, None)
            result = {"resource_id": res_id, "state": "released"}
            rec = {"operation_id": op_id, "action": "release_resource", "result": result, "updated_at": utc_now()}
            self.op_dedup[op_id] = rec
            await self.sdk.storage_insert(f"op:{op_id}", "op_dedup", rec, upsert=True)
            await self._persist_all_locked()

        await self._notify_changed("resource", f"res:{res_id}")
        self._spawn(self._schedule_quota_refresh())
        return result

    async def _schedule_quota_refresh(self) -> None:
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
            repo_slug = self.config["repo_slug"]
            wf_file = self.config["workflow_file"]
            client = self._make_client()

        try:
            runs = await client.list_workflow_runs(repo_slug, wf_file, per_page=100)
        except BlacksmithApiError as exc:
            keep_recent = False
            if exc.retryable and self.quota.get("status") == "authoritative" and self.quota.get("observed_at"):
                try:
                    obs = datetime.fromisoformat(str(self.quota["observed_at"]).replace("Z", "+00:00"))
                    if (datetime.now(timezone.utc) - obs).total_seconds() < 1800:
                        keep_recent = True
                except Exception:  # noqa: BLE001
                    keep_recent = False
            if not keep_recent:
                async with self.lock:
                    self.quota["status"] = "unknown"
                    self.quota["observed_at"] = utc_now()
                    await self._persist_all_locked()
                await self._notify_changed("quota", "current")
            _fail("provider_error", f"拉取 Blacksmith 运行记录失败: {exc}", retryable=exc.retryable)

        runs_by_id = {str(r.get("id")): r for r in runs if isinstance(r, dict) and r.get("id")}
        res_changed = False
        async with self.lock:
            self.quota = build_quota_from_runs(runs, self.config, self.specs)
            if not quota_only:
                for res in self.resources.values():
                    if res.get("state") in ("creating", "ready", "uncertain"):
                        ref = str(res.get("provider_instance_ref") or "")
                        remote = runs_by_id.get(ref) if ref else None
                        if remote and str(remote.get("status") or "").lower() == "completed":
                            concl = str(remote.get("conclusion") or "").lower()
                            res["state"] = "released" if concl == "success" else "failed"
                            res["updated_at"] = utc_now()
                            res_changed = True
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


provider = BlacksmithComputeProvider(domain)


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
