"""Generic cross-domain registration and lifecycle-driven reconnection helper.

Implements the standard Atelier Kernel peer collaboration pattern:
- Follows Kernel's domain-state-observation contract (`stream_id` + monotonic `revision`).
- Verifies target `generation` is still current when a registration RPC completes (R05).
- Separates subscription state, active peer state, and confirmed registration state;
  applies bounded one-shot backoff recovery when a peer stays `active` but a single
  subscription/registration/notification RPC fails (R02), with zero steady-state polling.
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


@dataclass(frozen=True)
class ObservationEnvelope:
    stream_id: str | None
    revision: int | None
    is_snapshot: bool
    states: list[ObservedDomainState]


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


def extract_observation_envelope(payload: Any) -> ObservationEnvelope:
    if not isinstance(payload, dict):
        return ObservationEnvelope(stream_id=None, revision=None, is_snapshot=False, states=[])
    event = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    details = event.get("details") if isinstance(event.get("details"), dict) else event
    msg_type = str(event.get("message_type") or event.get("event_type") or "")
    raw_sid = details.get("stream_id")
    stream_id = str(raw_sid).strip() if isinstance(raw_sid, str) and raw_sid.strip() else None
    raw_rev = details.get("revision")
    revision: int | None = None
    if raw_rev is not None:
        try:
            revision = int(raw_rev)
        except (TypeError, ValueError):
            revision = None
    is_snapshot = msg_type == "DomainStateSnapshot" or "domains" in details

    states: list[ObservedDomainState] = []
    domains = details.get("domains")
    if isinstance(domains, list):
        for item in domains:
            st = _parse_single_domain_state(item)
            if st is not None:
                states.append(st)
    elif isinstance(domains, dict):
        for did, item in domains.items():
            st = _parse_single_domain_state(item, fallback_id=str(did))
            if st is not None:
                states.append(st)
    else:
        st = _parse_single_domain_state(details)
        if st is not None:
            states.append(st)
    return ObservationEnvelope(stream_id=stream_id, revision=revision, is_snapshot=is_snapshot, states=states)


def extract_observed_domain_states(payload: Any) -> list[ObservedDomainState]:
    return extract_observation_envelope(payload).states


def _classify_peer_error(exc: Exception) -> str:
    """Classify a peer RPC error for R16 recovery boundaries:
    - 'business_rejected': non-retryable business/contract rejection (do NOT replay)
    - 'target_offline': target domain absent/stopped (wait for KernelObserver active event)
    - 'transient': temporary transport/storage failure while target is active (bounded retry)
    """
    payload = getattr(exc, "payload", None)
    if isinstance(payload, dict):
        err = payload.get("error")
        if isinstance(err, dict):
            code = str(err.get("code") or "").lower()
            if err.get("retryable") is False or code in ("invalid_request", "conflict", "not_found", "disabled"):
                return "business_rejected"
    msg = str(exc).lower()
    if any(k in msg for k in ("contract_invalid", "invalid_request", "conflict")):
        return "business_rejected"
    if any(k in msg for k in ("target_invalid", "target invalid", "unknown target", "stopped", "offline", "not active")):
        return "target_offline"
    return "transient"


class PeerRegistrationLink:
    """Manages reliable startup registration, stream/revision ordering, and bounded failure recovery."""

    def __init__(
        self,
        sdk: Any,
        source_domain_id: str,
        *,
        retry_delays: tuple[float, ...] = (0.2, 0.5, 1.0, 2.0, 4.0),
    ) -> None:
        self.sdk = sdk
        self.source_domain_id = source_domain_id
        self._retry_delays = retry_delays
        self._specs: dict[str, RegistrationSpec] = {}
        self._stream_id: str | None = None
        self._last_revision: int = 0
        self._latest_active_generations: dict[str, int] = {}
        self._registered_generations: dict[str, int] = {}
        self._pending_notify: dict[str, tuple[str, str, dict[str, Any], float]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._obs_lock = asyncio.Lock()
        self._callback_bound = False
        self._subscribed = False
        self._bg_tasks: dict[str, asyncio.Task[Any]] = {}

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

    @property
    def subscribed(self) -> bool:
        return self._subscribed

    def _spawn_recovery(self, key: str, coro: Any) -> None:
        existing = self._bg_tasks.get(key)
        if existing is not None and not existing.done():
            coro.close()
            return
        task = asyncio.create_task(coro)
        self._bg_tasks[key] = task
        task.add_done_callback(lambda _t, k=key: self._bg_tasks.pop(k, None))

    async def start(self) -> None:
        """Subscribe to `KernelObserver` and attempt initial registration with all active peers."""
        if not self._callback_bound:
            on_obs = getattr(self.sdk, "on_observation", None)
            if callable(on_obs):
                on_obs(self.handle_observation)
            self._callback_bound = True

        await self._ensure_subscribed()

        generations = await self._query_active_generations()
        for target_domain in list(self._specs.keys()):
            if target_domain in generations:
                gen = generations[target_domain]
                self._latest_active_generations[target_domain] = gen
                ok = await self._try_register(target_domain, gen)
                if not ok:
                    self._schedule_register_recovery(target_domain, gen)

    async def _ensure_subscribed(self) -> bool:
        if self._subscribed:
            return True
        sub_obs = getattr(self.sdk, "subscribe_observer", None)
        if not callable(sub_obs):
            self._subscribed = True
            return True
        try:
            await sub_obs()
            self._subscribed = True
            return True
        except Exception:  # noqa: BLE001
            self._spawn_recovery("subscribe", self._retry_subscribe())
            return False

    async def _retry_subscribe(self) -> None:
        sub_obs = getattr(self.sdk, "subscribe_observer", None)
        if not callable(sub_obs):
            self._subscribed = True
            return
        for delay in self._retry_delays:
            await asyncio.sleep(delay)
            if self._subscribed:
                return
            try:
                await sub_obs()
                self._subscribed = True
                # Re-sync active generations once subscription succeeds
                generations = await self._query_active_generations()
                for target_domain, gen in generations.items():
                    if target_domain in self._specs:
                        self._latest_active_generations[target_domain] = gen
                        if self._registered_generations.get(target_domain) != gen:
                            await self._try_register(target_domain, gen)
                return
            except Exception:  # noqa: BLE001
                continue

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

    def _accept_envelope(self, env: ObservationEnvelope) -> bool:
        if env.stream_id is not None and env.stream_id != self._stream_id:
            # R15/FI-20: New observer stream replaces the full generation/registration baseline.
            self._stream_id = env.stream_id
            self._last_revision = env.revision or 0
            self._latest_active_generations.clear()
            self._registered_generations.clear()
            return True
        if env.revision is not None:
            if env.revision < self._last_revision:
                return False
            self._last_revision = env.revision
        return True

    async def handle_observation(self, payload: Any) -> None:
        env = extract_observation_envelope(payload)
        is_snapshot = isinstance(payload, dict) and (
            payload.get("message_type") == "DomainStateSnapshot"
            or (isinstance(payload.get("details"), dict) and isinstance(payload["details"].get("domains"), list))
            or isinstance(payload.get("domains"), list)
        )
        if not env.states and not is_snapshot:
            return
        to_register: list[tuple[str, int]] = []
        async with self._obs_lock:
            if not self._accept_envelope(env):
                return
            present_ids: set[str] = set()
            for st in env.states:
                present_ids.add(st.domain_id)
                if st.domain_id not in self._specs:
                    continue
                if st.status == "active":
                    known = self._latest_active_generations.get(st.domain_id)
                    if known is not None and st.generation > 0 and st.generation < known:
                        continue
                    self._latest_active_generations[st.domain_id] = st.generation
                    if self._registered_generations.get(st.domain_id) != st.generation:
                        to_register.append((st.domain_id, st.generation))
                else:
                    known = self._latest_active_generations.get(st.domain_id)
                    if known is not None and st.generation > 0 and st.generation < known:
                        continue
                    self._latest_active_generations.pop(st.domain_id, None)
                    self._registered_generations.pop(st.domain_id, None)
            if is_snapshot:
                for tracked in list(self._latest_active_generations.keys()):
                    if tracked not in present_ids:
                        self._latest_active_generations.pop(tracked, None)
                        self._registered_generations.pop(tracked, None)

        for target_domain, gen in to_register:
            ok = await self._try_register(target_domain, gen)
            if not ok and self._latest_active_generations.get(target_domain) == gen:
                self._schedule_register_recovery(target_domain, gen)

    def _schedule_register_recovery(self, target_domain: str, generation: int) -> None:
        async def _recover() -> None:
            for delay in self._retry_delays:
                await asyncio.sleep(delay)
                if self._registered_generations.get(target_domain) == generation:
                    return
                if self._latest_active_generations.get(target_domain) != generation:
                    return
                if await self._try_register(target_domain, generation):
                    return

        self._spawn_recovery(f"reg:{target_domain}:{generation}", _recover())

    async def _try_register(self, target_domain: str, generation: int) -> bool:
        spec = self._specs.get(target_domain)
        if spec is None:
            return False
        lock = self._locks.setdefault(target_domain, asyncio.Lock())
        async with lock:
            start_stream = self._stream_id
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
                if self._stream_id == start_stream and self._registered_generations.get(target_domain) == generation:
                    self._registered_generations.pop(target_domain, None)
                return False
            # Verify stream and target generation have not changed while RPC was in flight (R05/R15).
            if self._stream_id != start_stream or self._latest_active_generations.get(target_domain) != generation:
                return False
            self._registered_generations[target_domain] = generation
            # Registration itself triggers a full reconcile on the peer, subsuming stale pending notifications.
            self._pending_notify.pop(target_domain, None)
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
        """Send a reliable business notification to a peer handler (R16).

        Classifies failures explicitly:
        - business_rejected: non-retryable rejection -> never replayed
        - target_offline: target absent/stopped -> clears registration and waits for KernelObserver
        - transient: temporary failure while target is active -> coalesced bounded recovery
        """
        req = getattr(self.sdk, "request", None)
        if not callable(req):
            return False
        try:
            await req(target_handler, message_type, {}, data, timeout=timeout)
            self._pending_notify.pop(target_domain, None)
            return True
        except Exception as exc:  # noqa: BLE001
            kind = _classify_peer_error(exc)
            if kind == "business_rejected":
                return False
            self._registered_generations.pop(target_domain, None)
            if kind == "target_offline":
                self._latest_active_generations.pop(target_domain, None)
                self._pending_notify.pop(target_domain, None)
                return False
            self._pending_notify[target_domain] = (target_handler, message_type, dict(data), timeout)
            self._schedule_notify_recovery(target_domain)
            return False

    def _schedule_notify_recovery(self, target_domain: str) -> None:
        async def _recover() -> None:
            req = getattr(self.sdk, "request", None)
            if not callable(req):
                return
            for delay in self._retry_delays:
                await asyncio.sleep(delay)
                pending = self._pending_notify.get(target_domain)
                if pending is None:
                    return
                # Only retry while target is known active (or no observer state yet);
                # if observer explicitly marked it offline, wait for re-registration instead.
                if self._subscribed and target_domain not in self._latest_active_generations:
                    return
                handler, mtype, payload, timeout = pending
                try:
                    await req(handler, mtype, {}, payload, timeout=timeout)
                    if self._pending_notify.get(target_domain) == pending:
                        self._pending_notify.pop(target_domain, None)
                    return
                except Exception as exc:  # noqa: BLE001
                    kind = _classify_peer_error(exc)
                    if kind in ("business_rejected", "target_offline"):
                        self._pending_notify.pop(target_domain, None)
                        return
                    continue

        self._spawn_recovery(f"notify:{target_domain}", _recover())


def create_provider_peer_link(
    sdk: Any,
    provider_id: str,
    schema_factory: Callable[[], dict[str, Any]],
) -> PeerRegistrationLink:
    """Create the standard peer link for any compute provider domain."""
    link = PeerRegistrationLink(sdk, provider_id)
    link.add_registration(
        "runnermeld_web",
        "runnermeld_web.register_settings_schema",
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
