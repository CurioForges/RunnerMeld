"""Actual HTTP requests against the authenticated CircleCI handoff."""
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, SkipTest
from unittest.mock import patch

try:
    import jwt
    from aiohttp.test_utils import TestClient, TestServer
except ImportError as exc:
    raise SkipTest("Install the circleci-host extra to test the host callback") from exc
from cryptography.hazmat.primitives.asymmetric import rsa

from provider_circleci.callback import Callback, CLAIM, PATH
from provider_circleci.session import HostIdentity, derive_key, seal_bootstrap
from runnermeld_provider_base.host_control import sign

ORG = "a7d0bd7c-810e-48a2-96a0-b065c351e5e8"
PROJECT = ORG
WF = "6a190aa9-d42b-47b6-bdb4-672e9364d064"
JOB = "dc357641-c2da-4ffa-82d4-7ac2eaa70098"
ID = HostIdentity("e804723f-5761-4c87-9a46-b53a448e9f1c", WF, 8, "a" * 40, "cci-"+"b" * 32, "start-test")
ISSUER = f"https://oidc.circleci.com/org/{ORG}"
SECRET = "a" * 40
RECEIPT = {"org": ORG, "project": PROJECT, "definition": PROJECT, "repository": "Example/Runner",
           "pipeline": ID.pipeline, "job_uuid": JOB, "workflow": ID.workflow, "job": ID.job,
           "branch": "circleci/host", "revision": ID.revision, "submission": "accepted",
           "parameters": {"rm_operation_id": ID.operation}}
TARGET = {"url": "https://git.example.test", "name": "ci", "mode": "ephemeral", "labels": ["macos-arm64"]}


class Store:
    def __init__(self):
        self.rows = {}
        self.sdk = self
        self.resource = {"state": "creating", "circleci_run": deepcopy(RECEIPT),
                         "runner_runtime": {"phase": "registering", "operations": {}}}

    async def storage_insert(self, rid, _category, state, **_):
        self.rows[rid] = deepcopy(state)

    async def storage_delete(self, *, record_id):
        del self.rows[record_id]

    async def read_one(self, rid):
        return self.rows.get(rid)

    async def load_resource(self, rid):
        return self.resource if rid == ID.resource else None

    async def load_config(self, _):
        return {"api_token": SECRET}, True


class CallbackTests(IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.private = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    def identity_token(self, edits=None):
        now = datetime.now(timezone.utc)
        claims = {"iss": ISSUER, "aud": ORG, "iat": now, "exp": now + timedelta(minutes=5), "sub": "circleci"}
        claims.update({CLAIM+k: v for k,v in {
            "org-id": ORG, "project-id": PROJECT, "pipeline-id": PROJECT, "run-id": ID.pipeline,
            "job-id": JOB, "workflow-id": WF, "config-ref": "refs/heads/circleci/host",
            "checkout-ref": "refs/heads/circleci/host", "config-source": "github.com/Example/Runner",
            "checkout-source": "github.com/Example/Runner", "ssh-rerun": False,
        }.items()})
        return jwt.encode(claims | (edits or {}), self.private, algorithm="RS256", headers={"kid": "fixture"})

    async def asyncSetUp(self):
        self.store = Store()
        lock = asyncio.Lock()
        domain = SimpleNamespace(store=self.store, default_config=dict, _runtime_lock=lambda _: lock)
        self.callback = Callback(domain)
        self.channel = self.callback.channel(ID)
        self.key = derive_key(SECRET, ID, b"control")
        await self.channel.write("bootstrap", seal_bootstrap(SECRET, ID, TARGET, "runner-registration"), None)
        self.client = TestClient(TestServer(self.callback.app()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)
        patcher = patch("provider_circleci.callback.keys",
                        return_value=SimpleNamespace(get_signing_key_from_jwt=lambda _:
                                                     SimpleNamespace(key=self.private.public_key())))
        patcher.start()
        self.addCleanup(patcher.stop)

    async def post(self, action, token=None, **params):
        return await self.client.post(PATH, json={"resource_id": ID.resource, "action": action, **params},
                                      headers={"Authorization": "Bearer " + (token or self.identity_token())})

    async def test_only_exact_signed_job_receives_bootstrap_and_facts(self):
        for edits in ({CLAIM+"job-id": ID.pipeline}, {CLAIM+"config-ref": "refs/heads/other"},
                      {CLAIM+"run-id": JOB}, {"aud": "other"}, {CLAIM+"ssh-rerun": True},
                      {"exp": datetime.now(timezone.utc)-timedelta(minutes=2)}):
            self.assertEqual((await self.post("bootstrap", self.identity_token(edits))).status, 403)
        response = await self.post("bootstrap")
        self.assertEqual(response.status, 200)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        body = await response.json()
        self.assertEqual(body["registration"], "runner-registration")
        self.assertEqual(body["key"], self.key.hex())
        self.assertNotIn("runner-registration", repr(self.store.rows))
        command = sign(self.key, **ID.scope(), lane="command", sequence=1, action="register")
        await self.channel.write("command", command, None)
        self.assertEqual((await (await self.post("command")).json())["frame"], command)
        future = sign(self.key, **ID.scope(), lane="fact", sequence=2, action="running")
        self.assertEqual((await self.post("fact", frame=future)).status, 403)
        wire = sign(self.key, **ID.scope(), lane="fact", sequence=1, action="registered", registration_id=5)
        self.assertEqual((await self.post("fact", frame=wire)).status, 200)
        self.assertEqual(await self.channel.read("fact"), wire)
        self.assertEqual((await self.post("bootstrap")).status, 403)
        self.store.resource["state"] = "released"
        self.assertEqual((await self.post("command")).status, 409)
