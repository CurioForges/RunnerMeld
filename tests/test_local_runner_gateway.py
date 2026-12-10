import asyncio
from email.message import Message
import hashlib
from http.client import HTTPConnection
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from provider_local.runner_gateway import PREFIX, RunnerGateway, RunnerPeer


class GatewayTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.uuid, self.token = "runner-uuid", "sample-runner-token"
        self.peer = RunnerPeer("https://gitea.invalid", "debian-docker", 3, "debian", self.uuid,
                               hashlib.sha256(self.token.encode()).hexdigest(), "", "", "a"*64)
        self.allowed, self.forwarded = False, []
        async def gate():
            return self.allowed

        # The HTTP contract is tested in-process; kernel-port integration covers real TLS.
        with patch("provider_local.runner_gateway.ssl.SSLContext") as tls:
            tls.return_value.wrap_socket.side_effect = lambda conn, **_: conn
            self.gateway = RunnerGateway({"host": "127.0.0.1", "port": 0}, self.peer, gate)
        self.addAsyncCleanup(self.gateway.close)

    async def test_only_fetch_is_gated_and_untrusted_runner_never_forwards(self):
        def caller(rpc, token):
            conn = HTTPConnection("127.0.0.1", self.gateway.server.server_port, timeout=5)
            try:
                conn.request("POST", PREFIX + rpc, b"{}", {"Content-Type": "application/json",
                              "X-Runner-Uuid": self.uuid, "X-Runner-Token": token,
                              "X-RunnerMeld-Forwarded": "untrusted"})
                reply = conn.getresponse()
                return reply.status, reply.read()
            finally:
                conn.close()

        class Response:
            code = 200
            headers = Message()
            headers["Content-Type"] = "application/json"

            def read(self, _limit):
                return b'{"upstream":true}'

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

        def upstream(req, timeout):
            self.assertEqual(req.get_header("X-runnermeld-forwarded"), self.peer.forwarding_token)
            self.forwarded.append(req.full_url)
            return Response()

        with patch("provider_local.runner_gateway.request.build_opener") as mock:
            mock.return_value.open.side_effect = upstream
            self.assertEqual(await asyncio.to_thread(caller, "FetchTask", self.token), (200, b"{}"))
            self.assertEqual(await asyncio.to_thread(caller, "FetchTask", "wrong"), (401, b""))
            self.assertEqual(await asyncio.to_thread(caller, "Register", self.token), (404, b""))
            self.assertEqual(self.forwarded, [])
            self.assertEqual(await asyncio.to_thread(caller, "UpdateTask", self.token), (200, b'{"upstream":true}'))
            self.allowed = True
            self.assertEqual(await asyncio.to_thread(caller, "FetchTask", self.token), (200, b'{"upstream":true}'))
        self.assertEqual(self.forwarded, [self.peer.upstream + PREFIX + op for op in ("UpdateTask", "FetchTask")])
