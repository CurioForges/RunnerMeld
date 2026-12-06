"""Generic cross-domain registration and lifecycle-driven reconnection helper.

Implements the standard Atelier Kernel peer collaboration pattern:
1. On domain startup, subscribe to `KernelObserver` (`DomainStatusChanged` /
   `DomainStateSnapshot`) and attempt registration with every declared peer.
2. If a peer is not yet online (or fails), keep it unregistered and wait for
   the observer to report that peer `active`, then automatically register.
3. If a peer goes offline and restarts with a new `generation`, automatically
   re-register so business handlers stay connected without polling or relying
   on best-effort `kernel.notify`.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable


@dataclass(frozen=True)
class ObservedDomainState:
    domain_id: str
    generation: int
    status: str


@dataclass
class RegistrationSpec:
    target_domain: str
    target_handler: str
    message_type: str
    payload_factory: Callable[[], dict[str, Any]]
    timeout: float = 3.0


def _parse_single_domain_state(item: Any, fallback_id: str = "") -> ObservedDomainState | None:
    if not isinstance(item, dict):
        return None
    domain_id = str(item.get("domain_id") or item.get("domain") or fallback_id).strip()
    if not domain_id:
        return None
    status = str(item.get("status") or item.get("state") or "").strip().lower()
    raw_gen = item.get("generation")
    if raw_gen is None:
        raw_gen = item.get("instance_id", 0)
    try:
        generation = int(raw_gen or 0)
    except (TypeError, ValueError):
        generation = 0
    return ObservedDomainState(domain_id=domain_id, generation=generation, status=status)


def extract_observed_domain_states(payload: Any) -> list[ObservedDomainState]:
    if not isinstance(payload, dict):
        return []
    event = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    details = event.get("details") if isinstance(event.get("details"), dict) else event

    out: list[ObservedDomainState] = []
    domains = details.get("domains")
    if isinstance(domains, list):
        for item in domains:
            st = _parse_single_domain_state(item)
            if st is not None:
                out.append(st)
    elif isinstance(domains, dict):
        for did, item in domains.items():
            st = _parse_single_domain_state(item, fallback_id=str(did))
            if st is not None:
                out.append(st)
    else:
        st = _parse_single_domain_state(details)
        if st is not None:
            out.append(st)
    return out


class PeerRegistrationLink:
    """Manages reliable startup registration and restart re-registration across peers."""

    def __init__(self, sdk: Any, source_domain_id: str) -> None:
        self.sdk = sdk
        self.source_domain_id = source_domain_id
        self._specs: dict[str, RegistrationSpec] = {}
        self._registered_generations: dict[str, int] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._started = False

    def add_registration(
        self,
        target_domain: str,
        target_handler: str,
        message_type: str,
        payload_factory: Callable[[], dict[str, Any]],
        *,
        timeout: float = 3.0,
    ) -> None:
        self._specs[target_domain] = RegistrationSpec(
            target_domain=target_domain,
            target_handler=target_handler,
            message_type=message_type,
            payload_factory=payload_factory,
            timeout=timeout,
        )
        self._locks.setdefault(target_domain, asyncio.Lock())

    def registered_generation(self, target_domain: str) -> int | None:
        return self._registered_generations.get(target_domain)

    async def start(self) -> None:
        """Subscribe to `KernelObserver` and attempt initial registration with all peers."""
        if not self._started:
            self._started = True
            on_obs = getattr(self.sdk, "on_observation", None)
            if callable(on_obs):
                on_obs(self.handle_observation)
            sub_obs = getattr(self.sdk, "subscribe_observer", None)
            if callable(sub_obs):
                try:
                    await sub_obs()
                except Exception:  # noqa: BLE001
                    pass

        generations = await self._query_active_generations()
        for target_domain in list(self._specs.keys()):
            gen = generations.get(target_domain, 0)
            await self._try_register(target_domain, gen)

    async def _query_active_generations(self) -> dict[str, int]:
        query_rt = getattr(self.sdk, "query_runtime", None)
        if not callable(query_rt):
            return {}
        try:
            rt = await query_rt()
        except Exception:  # noqa: BLE001
            return {}
        return {
            st.domain_id: st.generation
            for st in extract_observed_domain_states(rt)
            if st.status == "active"
        }

    async def handle_observation(self, payload: Any) -> None:
        for st in extract_observed_domain_states(payload):
            if st.domain_id not in self._specs:
                continue
            if st.status == "active":
                if self._registered_generations.get(st.domain_id) != st.generation:
                    await self._try_register(st.domain_id, st.generation)
            else:
                self._registered_generations.pop(st.domain_id, None)

    async def _try_register(self, target_domain: str, generation: int) -> bool:
        spec = self._specs.get(target_domain)
        if spec is None:
            return False
        lock = self._locks.setdefault(target_domain, asyncio.Lock())
        async with lock:
            if self._registered_generations.get(target_domain) == generation and generation > 0:
                return True
            req = getattr(self.sdk, "request", None)
            if not callable(req):
                return False
            try:
                await req(
                    spec.target_handler,
                    spec.message_type,
                    {},
                    spec.payload_factory(),
                    timeout=spec.timeout,
                )
            except Exception:  # noqa: BLE001
                self._registered_generations.pop(target_domain, None)
                return False
            self._registered_generations[target_domain] = generation
            return True

    async def notify_peer(
        self,
        target_domain: str,
        target_handler: str,
        message_type: str,
        data: dict[str, Any],
        *,
        timeout: float = 3.0,
    ) -> bool:
        """Send a reliable business notification to a peer handler.

        If delivery fails (e.g., peer is offline/restarting), clears the cached
        registration generation so the observer will automatically re-register once
        the peer comes back online.
        """
        req = getattr(self.sdk, "request", None)
        if not callable(req):
            return False
        try:
            await req(target_handler, message_type, {}, data, timeout=timeout)
            return True
        except Exception:  # noqa: BLE001
            self._registered_generations.pop(target_domain, None)
            return False


def create_provider_peer_link(
    sdk: Any,
    provider_id: str,
    schema_factory: Callable[[], dict[str, Any]],
) -> PeerRegistrationLink:
    """Create the standard peer link for any compute provider domain.

    Automatically handles:
    - Registering provider settings schema with `web` (and re-registering if `web` restarts)
    - Registering the provider with `cluster` (and re-registering if `cluster` starts late or restarts)
    """
    link = PeerRegistrationLink(sdk, provider_id)
    link.add_registration(
        "web",
        "web.register_settings_schema",
        "RegisterSettingsSchema",
        schema_factory,
        timeout=3.0,
    )
    link.add_registration(
        "cluster",
        "cluster.register_provider",
        "RegisterProvider",
        lambda: {"provider_id": provider_id},
        timeout=3.0,
    )
    return link
