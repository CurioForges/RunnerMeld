"""Bind the existing Provider wire contract to an in-process implementation."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Protocol

from runnermeld_provider_base.abi import DomainExecutionFailed

from .contracts import provider_contracts


class ProviderHandlers(Protocol):
    """Domain logic called by the wire layer; not the resource adapter interface."""

    def default_config(self) -> dict[str, Any]: ...
    def default_specs(self) -> dict[str, Any]: ...
    def format_config(self, config: dict, specs: dict) -> dict[str, Any]: ...
    async def get_web_view(self, source: str) -> dict[str, Any]: ...
    async def get_cluster_supply(self, data: dict[str, Any]) -> dict[str, Any]: ...
    def get_config_schema(self) -> dict[str, Any]: ...
    async def get_redacted_config(self) -> dict[str, Any]: ...
    async def set_config(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def set_enabled(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def create_resource(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def acquire_access(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def start_resource(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def stop_resource(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def release_resource(self, data: dict[str, Any]) -> dict[str, Any]: ...
    async def reconcile(self, data: dict[str, Any]) -> dict[str, Any]: ...


def register_handlers(domain: Any, provider: ProviderHandlers, provider_id: str,
                      config_fields: dict[str, Any]) -> None:
    """Use the original message envelope and gate managed actions on its sender."""

    contracts = provider_contracts(
        provider_id, provider.get_config_schema(),
        provider.format_config(provider.default_config(), provider.default_specs())["values"],
        config_fields,
    )

    @domain.handler("get_web_view", contracts["get_web_view"])
    async def get_web_view(msg: Any) -> dict[str, Any]:
        return await provider.get_web_view(getattr(msg, "source_domain", ""))

    @domain.handler("get_cluster_supply", contracts["get_cluster_supply"])
    async def get_cluster_supply(msg: Any) -> dict[str, Any]:
        if msg.source_domain != "cluster":
            raise DomainExecutionFailed({"error": {"code": "unauthorized",
                "message": "Only Cluster can request scheduling supply", "retryable": False, "details": {}}})
        return await provider.get_cluster_supply(msg.data)

    @domain.handler("get_config_schema", contracts["get_config_schema"])
    async def get_config_schema(_msg: Any) -> dict[str, Any]:
        return provider.get_config_schema()

    @domain.handler("get_config", contracts["get_config"])
    async def get_config(_msg: Any) -> dict[str, Any]:
        return await provider.get_redacted_config()

    def bind(name: str, action: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]],
             *, managed_control: bool = False) -> None:
        async def handler(msg: Any) -> dict[str, Any]:
            data = msg.data
            if managed_control and isinstance(data, dict) and "runner_contract" in data:
                if msg.source_domain != "cluster":
                    raise DomainExecutionFailed({"error": {
                        "code": "unauthorized",
                        "message": "Managed control requires the Cluster domain",
                        "retryable": False,
                        "details": {},
                    }})
            return await action(data)

        domain.handler(name, contracts[name])(handler)

    bind("set_config", provider.set_config)
    bind("set_enabled", provider.set_enabled)
    bind("create_resource", provider.create_resource, managed_control=True)
    bind("acquire_access", provider.acquire_access)
    bind("start_resource", provider.start_resource, managed_control=True)
    bind("stop_resource", provider.stop_resource, managed_control=True)
    bind("release_resource", provider.release_resource, managed_control=True)
    bind("reconcile", provider.reconcile)
