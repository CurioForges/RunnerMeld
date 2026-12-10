"""Dedicated Gitea Runner Connect endpoint for a single resident Local Runner."""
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
from urllib import error, request

from runnermeld_provider_base.runner import NoRedirect, endpoint

PREFIX = "/api/actions/runner.v1.RunnerService/"
RPCS = {"Declare", "FetchTask", "UpdateTask", "UpdateLog"}
LIMIT = 16 * 1024 * 1024
HEADERS = ("Content-Type", "Content-Encoding", "Accept-Encoding", "Connect-Protocol-Version",
           "Connect-Timeout-Ms", "X-Runner-Uuid", "X-Runner-Token", "User-Agent",
           "X-Gitea-Actions-Capabilities")


@dataclass(frozen=True)
class RunnerPeer:
    upstream: str
    spec_id: str
    runner_id: int
    runner_name: str
    uuid: str
    token_sha256: str
    certificate: str
    private_key: str
    forwarding_token: str = ""

    @classmethod
    def load(cls, path):
        peer = cls(**json.loads(Path(path).read_text(encoding="utf-8-sig")))
        if (endpoint(peer.upstream) != peer.upstream or not peer.upstream.startswith("https://")
                or type(peer.runner_id) is not int or peer.runner_id < 1
                or not all(re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", v)
                           for v in (peer.spec_id, peer.runner_name, peer.uuid))
                or not re.fullmatch(r"[0-9a-f]{64}", peer.token_sha256)
                or (peer.forwarding_token and not re.fullmatch(r"[0-9a-f]{64}", peer.forwarding_token))):
            raise ValueError("Invalid resident Runner gateway configuration")
        return peer

    def authentic(self, headers):
        ids, tokens = headers.get_all("X-Runner-Uuid", []), headers.get_all("X-Runner-Token", [])
        if len(ids) != 1 or len(tokens) != 1 or not ids[0].isascii() or not 1 <= len(tokens[0]) <= 512:
            return False
        digest = hashlib.sha256(tokens[0].encode("utf-8")).hexdigest()
        return hmac.compare_digest(ids[0], self.uuid) and hmac.compare_digest(digest, self.token_sha256)


class GatewayServer(ThreadingHTTPServer):
    daemon_threads = True

    def process_request(self, sock, addr):
        if self.connections.acquire(blocking=False):
            try:
                super().process_request(sock, addr)
            except BaseException:
                self.connections.release()
                raise
        else:
            self.shutdown_request(sock)

    def process_request_thread(self, sock, addr):
        try:
            super().process_request_thread(sock, addr)
        finally:
            self.connections.release()


class RunnerGateway:
    def __init__(self, binding, peer, allow_fetch, *, fetch_budget=8):
        self.peer = peer
        self.allow_fetch = allow_fetch
        self.loop = asyncio.get_running_loop()
        self.fetch_budget = fetch_budget
        self.fetch_lock = threading.Lock()
        self.server = GatewayServer((binding["host"], binding["port"]), self._handler(), bind_and_activate=False)
        self.server.connections = threading.BoundedSemaphore(24)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(peer.certificate, peer.private_key)
        try:
            self.server.server_bind()
            self.server.server_activate()
        except BaseException:
            self.server.server_close()
            raise
        base_get = self.server.get_request

        def get_request():
            conn, peername = base_get()
            conn.settimeout(12)
            # Do TLS handshakes inside the bounded request worker, not accept().
            return ctx.wrap_socket(conn, server_side=True, do_handshake_on_connect=False), peername

        self.server.get_request = get_request
        self.thread = threading.Thread(target=self.server.serve_forever, name="resident-runner-gateway", daemon=True)
        self.thread.start()

    async def close(self):
        await asyncio.to_thread(self.server.shutdown)
        self.server.server_close()
        await asyncio.to_thread(self.thread.join)

    def _handler(self):
        gateway = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                # The runner credential and task data are never logged here.
                return

            def reply(self, status, body=b"", headers=None):
                self.send_response(status)
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def empty_task(self, content_type):
                self.reply(200, b"{}" if content_type == "application/json" else b"",
                           {"Content-Type": content_type})

            def do_POST(self):
                rpc = self.path.removeprefix(PREFIX)
                if not self.path.startswith(PREFIX) or rpc not in RPCS:
                    self.reply(404)
                    return
                if not gateway.peer.authentic(self.headers):
                    self.reply(401)
                    return
                content_type = self.headers.get_content_type()
                if content_type not in {"application/proto", "application/json"}:
                    self.reply(415)
                    return
                lengths = self.headers.get_all("Content-Length", [])
                if (self.headers.get("Transfer-Encoding") or len(lengths) != 1
                        or not re.fullmatch(r"[0-9]{1,8}", lengths[0]) or int(lengths[0]) > LIMIT):
                    self.reply(413)
                    return
                try:
                    payload = self.rfile.read(int(lengths[0]))
                    if len(payload) != int(lengths[0]):
                        self.reply(400)
                        return
                    if rpc == "FetchTask":
                        if not gateway.fetch_lock.acquire(blocking=False):
                            self.empty_task(content_type)
                            return
                        try:
                            pending = asyncio.run_coroutine_threadsafe(gateway.allow_fetch(), gateway.loop)
                            try:
                                allowed = pending.result(timeout=gateway.fetch_budget)
                            except Exception:
                                pending.cancel()
                                allowed = False
                            if not allowed:
                                self.empty_task(content_type)
                                return
                            self.forward(payload)
                        finally:
                            gateway.fetch_lock.release()
                    else:
                        # Never gate job progress, logs or results on new admission.
                        self.forward(payload)
                except (OSError, ValueError):
                    self.close_connection = True

            def forward(self, payload):
                headers = {key: self.headers[key] for key in HEADERS if key in self.headers}
                if gateway.peer.forwarding_token:
                    # Distinguish the return hop at the existing Gitea ingress.
                    # Never copy a client-supplied value for this header.
                    headers["X-RunnerMeld-Forwarded"] = gateway.peer.forwarding_token
                req = request.Request(gateway.peer.upstream + self.path, data=payload, headers=headers, method="POST")
                try:
                    try:
                        result = request.build_opener(NoRedirect()).open(req, timeout=10)
                    except error.HTTPError as exc:
                        result = exc
                    with result:
                        body = result.read(LIMIT + 1)
                        if len(body) > LIMIT or 300 <= result.code < 400:
                            self.reply(502)
                            return
                        self.reply(result.code, body, {key: result.headers[key] for key in HEADERS
                                   if key in result.headers and not key.lower().startswith("x-runner-")})
                except (OSError, ValueError):
                    self.reply(502)

        return Handler
