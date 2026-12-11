"""Authenticated command/receipt channel, served on the kernel-owned Local port."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import ssl
import threading
import time
import uuid

from runnermeld_provider_base.lifecycle import AdapterUnavailable, IdentityConflict, RunnerFact

_MAX_PENDING = 64
_MAX_MESSAGE = 32768


@dataclass(frozen=True)
class WorkerPeer:
    host: str
    token_sha256: str
    certificate: str
    private_key: str

    @classmethod
    def load(cls, path):
        peer = cls(**json.loads(Path(path).read_text(encoding="utf-8-sig")))
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", peer.host) or not re.fullmatch(
            r"[0-9a-f]{64}", peer.token_sha256
        ):
            raise ValueError("Invalid Local resident worker peer")
        return peer


class LeaseChannel:
    def __init__(self, peer):
        self.peer = peer
        self.pending = {}
        self.last_poll = 0.0

    @property
    def ready(self):
        return self.last_poll > 0 and time.monotonic() - self.last_poll < 8

    async def exchange(self, route, payload):
        if route == "poll" and payload == {}:
            self.last_poll = time.monotonic()
            return [data for data, _ in self.pending.values()]
        if route != "receipt" or not isinstance(payload, dict):
            raise ValueError
        ident, result = payload.get("ID"), payload.get("Fact")
        if not isinstance(ident, str) or not isinstance(result, dict):
            raise ValueError
        entry = self.pending.pop(ident, None)
        if entry is not None and not entry[1].done():
            entry[1].set_result(result)
        return {}

    async def command(self, action, slot, **payload):
        if not self.ready or len(self.pending) >= _MAX_PENDING:
            raise AdapterUnavailable()
        ident = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[ident] = ({"ID": ident, "Action": action, "Slot": slot, **payload}, future)
        try:
            fact = await asyncio.wait_for(future, 11 if action == "register" else 3)
        except TimeoutError:
            raise AdapterUnavailable() from None
        finally:
            self.pending.pop(ident, None)
        if fact.get("error") == "identity_conflict":
            raise IdentityConflict()
        if fact.get("error"):
            raise AdapterUnavailable()
        return fact


class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def process_request(self, sock, addr):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(sock)
            return
        try:
            super().process_request(sock, addr)
        except BaseException:
            self.connections.release()
            raise

    def process_request_thread(self, sock, addr):
        try:
            super().process_request_thread(sock, addr)
        finally:
            self.connections.release()


class LeaseEndpoint:
    def __init__(self, binding, channel):
        loop = asyncio.get_running_loop()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def handle(self):
                try:
                    super().handle()
                except (OSError, TimeoutError):
                    # A disappearing worker is not a server crash or an accepted receipt.
                    return

            def do_POST(self):
                route = {"/resident/v1/poll": "poll", "/resident/v1/receipt": "receipt"}.get(self.path)
                auth = self.headers.get_all("Authorization", [])
                length = self.headers.get_all("Content-Length", [])
                if route is None:
                    self.send_error(404)
                    return
                if len(auth) != 1 or not re.fullmatch(r"Bearer [A-Za-z0-9_-]{32,128}", auth[0]) or not hmac.compare_digest(
                    hashlib.sha256(auth[0][7:].encode("ascii")).hexdigest(), channel.peer.token_sha256
                ):
                    self.send_error(401)
                    return
                if (len(length) != 1 or not re.fullmatch(r"[0-9]{1,5}", length[0]) or
                    not 0 < int(length[0]) <= _MAX_MESSAGE or self.headers.get("Transfer-Encoding") or
                    self.headers.get_content_type() != "application/json"):
                    self.send_error(400)
                    return
                try:
                    obj = json.loads(self.rfile.read(int(length[0])))
                    future = asyncio.run_coroutine_threadsafe(channel.exchange(route, obj), loop)
                    try:
                        body = json.dumps(future.result(timeout=2)).encode()
                    finally:
                        if not future.done():
                            future.cancel()
                except (ValueError, RecursionError, TimeoutError, OSError):
                    self.send_error(400)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(channel.peer.certificate, channel.peer.private_key)
        self.server = _Server((binding["host"], binding["port"]), Handler, bind_and_activate=False)
        self.server.connections = threading.BoundedSemaphore(16)
        receive = self.server.get_request

        def get_request():
            connection, addr = receive()
            connection.settimeout(5)
            return ctx.wrap_socket(connection, server_side=True, do_handshake_on_connect=False), addr

        self.server.get_request = get_request
        try:
            self.server.server_bind()
            self.server.server_activate()
        except BaseException:
            self.server.server_close()
            raise
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    async def close(self):
        await asyncio.to_thread(self.server.shutdown)
        self.server.server_close()
        await asyncio.to_thread(self.thread.join)


class ResidentLease:
    def __init__(self, channel, slot):
        self.channel = channel
        self.slot = slot

    async def register(self, target, token, operation_id):
        labels = list(dict.fromkeys([x.removesuffix(":host") for x in target["labels"]] + [self.slot]))
        await self.channel.command("register", self.slot, URL=target["url"], Name=target["name"],
                                   Token=token, Labels=labels)

    async def identity(self, target):
        fact = await self.channel.command("identity", self.slot, URL=target["url"], Name=target["name"])
        return fact.get("runner_id")

    async def prepare_launch(self):
        pass

    async def launch(self, spec, operation_id):
        await self.channel.command("start", self.slot)

    async def inspect(self):
        phase = (await self.channel.command("inspect", self.slot)).get("phase")
        return RunnerFact(phase if phase in {"running", "stopping", "exited", "never_started"} else "unknown")

    async def fence_launch(self):
        return (await self.channel.command("fence", self.slot)).get("phase") == "never_started"

    async def request_stop(self, mode, operation_id):
        await self.channel.command("stop", self.slot)

    async def finish_identity_cleanup(self):
        await self.channel.command("cleanup", self.slot)
