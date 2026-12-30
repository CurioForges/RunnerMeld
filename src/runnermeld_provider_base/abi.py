"""RunnerMeld Python domain binding to the native Atelier ABI 2.

Only ctypes ownership and asyncio callback marshalling live here. The native
client owns IPC, receipt correlation, lifecycle, routing and causal scopes.
"""
from __future__ import annotations

import asyncio
import contextvars
import ctypes as c
import inspect
import json
import os
from types import SimpleNamespace

U, S, P = c.c_uint64, c.c_char_p, c.c_void_p
Callback = c.CFUNCTYPE(P, U, S)


class DomainExecutionFailed(Exception):
    def __init__(self, payload):
        self.payload = payload
        super().__init__(str(payload))


class DomainRequestError(Exception):
    def __init__(self, status, message_id=None, data=None):
        self.status, self.message_id, self.data, self.payload = status, message_id, data, data
        super().__init__(f"{status}: {data}")


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")


class Native:
    def __init__(self):
        self.lib = c.CDLL(os.environ["ATELIER_CLIENT"])
        self.lib.atelier_version.restype = c.c_uint32
        if self.lib.atelier_version() >> 16 != 2:
            raise RuntimeError("Atelier ABI 2 is required")
        for name, args in {
            "open": [S], "close": [U], "handler": [U,S,P], "on": [U,S,P],
            "run": [U,S,P,P], "bindings": [U], "defer": [], "finish": [U,P],
            "ok": [S], "fail": [S], "request": [U,S,S,S,P], "log": [U,S,S,S],
            **{x: [U,S,S] for x in ("storage", "notify", "observer", "runtime")},
        }.items():
            fn = getattr(self.lib, "atelier_" + name)
            fn.argtypes, fn.restype = args, P
            setattr(self, name, fn)
        self.lib.atelier_free.argtypes, self.lib.atelier_free.restype = [P], None

    def take(self, ptr):
        if not ptr:
            raise RuntimeError("Native ABI returned no result")
        try:
            result = json.loads(c.string_at(ptr))
        finally:
            self.lib.atelier_free(ptr)
        if "error" in result:
            error = result["error"]
            if error["status"] == "local_timeout":
                raise asyncio.TimeoutError()
            raise DomainRequestError(**error)
        return result["ok"]


class AtelierDomain:
    def __init__(self, domain):
        self.domain = domain
        self._definitions = []
        self._listeners = []
        self._pins = []
        self._scope = contextvars.ContextVar("runner_scope", default=None)
        self._native = None
        self.handle = None

    def _current(self):
        key = self._scope.get()
        return key[0] if key and key[1] else self.handle

    def _callback(self, fn, *, handler=False, hook=False):
        if fn is None:
            return None
        native = self._native

        async def dispatch(scope, payload):
            # Long-lived tasks spawned by startup or event callbacks use the
            # owner handle. Nested handler work uses the borrowed ABI scope.
            live = [scope, handler]
            token = self._scope.set(live)
            try:
                arg = SimpleNamespace(**payload) if handler else payload
                result = fn() if hook else fn(arg)
                if inspect.isawaitable(result):
                    result = await result
                output = native.ok(encode(result))
            except (Exception, asyncio.CancelledError) as exc:
                data = exc.payload if isinstance(exc, DomainExecutionFailed) else {"error":"handler_exception", "reason":str(exc)}
                output = native.fail(encode(data))
            finally:
                live[1] = False
                self._scope.reset(token)
            native.take(native.finish(scope, output))

        @Callback
        def enter(scope, payload):
            try:
                value = json.loads(payload)
                asyncio.run_coroutine_threadsafe(dispatch(scope, value), self._loop)
                return native.defer()
            except Exception as exc:
                return native.fail(encode({"error":"callback_exception", "reason":str(exc)}))

        self._pins.append(enter)
        return enter

    def handler(self, name, contract):
        def register(fn):
            self._definitions.append((dict(contract, name=name), fn))
            return fn
        return register

    def on_observation(self, fn):
        if self.handle is None:
            self._listeners.append(fn)
        else:
            self._native.take(self._native.on(self.handle, b"observation", self._callback(fn)))

    async def run_async(self, *, on_start=None, on_close=None):
        self._loop = asyncio.get_running_loop()
        self._native = native = Native()
        self.handle = native.take(native.open(encode({"abi":2,"domain":self.domain})))
        try:
            for contract, fn in self._definitions:
                native.take(native.handler(self.handle, encode(contract), self._callback(fn, handler=True)))
            for fn in self._listeners:
                native.take(native.on(self.handle, b"observation", self._callback(fn)))
            start, close = self._callback(on_start,hook=True), self._callback(on_close,hook=True)
            await asyncio.to_thread(lambda: native.take(native.run(self.handle, None, start, close)))
        finally:
            await asyncio.to_thread(lambda: native.take(native.close(self.handle)))
            self.handle = None
            self._pins.clear()

    @property
    def bindings(self):
        return self._native.take(self._native.bindings(self.handle))

    async def request(self, target, message_type, params=None, data=None, *, timeout=None):
        body = {"params": params or {}, "data": {} if data is None else data}
        if timeout is not None:
            body["timeout_ms"] = int(timeout * 1000)
        native, scope = self._native, self._current()
        return await asyncio.to_thread(lambda: native.take(native.request(scope,
            target.encode(), message_type.encode(), encode(body), None)))

    async def _facility(self, method, operation, params=None, data=None):
        body = {"params": params or {}}
        if data is not None:
            body["data"] = data
        native, scope = self._native, self._current()
        return await asyncio.to_thread(lambda: native.take(getattr(native, method)(scope,
            operation.encode(), encode(body))))

    async def storage_query(self, **params):
        return await self._facility("storage", "StorageQuery", params)

    async def storage_insert(self, record_id, category, data, upsert=True, **params):
        return await self._facility("storage", "StorageInsert", dict(record_id=record_id, category=category, upsert=upsert, **params), data)

    async def storage_delete(self, **params):
        return await self._facility("storage", "StorageDelete", params)

    async def notify(self, level, message, title="", details=None):
        return await self._facility("notify", title or "Notification", {"level":level,"severity":level},
            {"title":title,"message":message,"details":details or {}})

    async def subscribe_observer(self, **params):
        return await self._facility("observer", "SubscribeObserver", params)

    async def query_runtime(self, **params):
        return await self._facility("runtime", "QueryRuntime", params)
