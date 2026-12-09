import asyncio
from collections import Counter
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock, patch

from provider_circleci.host_job import host_identity, serve
from provider_circleci.mailbox import (GiteaMailbox, HostIdentity, MailboxError, derive_key,
                                       open_bootstrap, seal_bootstrap)
from runnermeld_provider_base.host_control import read, sign

SECRET = "a" * 40
TARGET = {"url": "https://example.test/gitea", "name": "ci", "mode": "ephemeral", "labels": ["macos-arm64"]}
IDENTITY = HostIdentity("a7d0bd7c-810e-48a2-96a0-b065c351e5e8",
                        "6a190aa9-d42b-47b6-bdb4-672e9364d064",
                        123, "b" * 40, "cci-" + "c" * 32, "start-id")
NATIVE_TOKEN = "test-native-token"


class MemoryMailbox:
    identity = IDENTITY

    def __init__(self):
        self.wire = None
        self.fact = None
        self.fail_fact = True

    async def read(self, lane):
        assert lane == "bootstrap"
        return seal_bootstrap(SECRET, IDENTITY, TARGET, NATIVE_TOKEN)

    async def read_command(self):
        return self.wire

    async def write_fact(self, wire):
        if self.fail_fact:
            self.fail_fact = False
            raise MailboxError()
        self.fact = wire


class HostTests(IsolatedAsyncioTestCase):
    def test_bootstrap_is_encrypted_and_rejects_another_attempt(self):
        wire = seal_bootstrap(SECRET, IDENTITY, TARGET, NATIVE_TOKEN)
        self.assertNotIn(NATIVE_TOKEN, wire)
        self.assertNotIn(TARGET["url"], wire)
        self.assertEqual(open_bootstrap(SECRET, IDENTITY, wire), (TARGET, NATIVE_TOKEN))
        for other in (replace(IDENTITY, job=124), replace(IDENTITY, revision="d" * 40),
                      replace(IDENTITY, operation="another"), replace(IDENTITY, pipeline=IDENTITY.workflow)):
            with self.assertRaises(ValueError):
                open_bootstrap(SECRET, other, wire)
        with self.assertRaises(ValueError):
            open_bootstrap("z" * 40, IDENTITY, wire)
        with self.assertRaises(ValueError):
            seal_bootstrap(SECRET, IDENTITY, {**TARGET, "url": "http://example.test"}, NATIVE_TOKEN)

    def test_circleci_job_checks_real_checkout_revision(self):
        env = {"RM_PIPELINE_ID": IDENTITY.pipeline, "CIRCLE_WORKFLOW_ID": IDENTITY.workflow,
               "CIRCLE_BUILD_NUM": str(IDENTITY.job), "CIRCLE_SHA1": IDENTITY.revision,
               "RM_SOURCE_REVISION": IDENTITY.revision, "RM_RESOURCE_ID": IDENTITY.resource,
               "RM_OPERATION_ID": IDENTITY.operation}
        self.assertEqual(host_identity(env), IDENTITY)
        with self.assertRaises(ValueError):
            host_identity({**env, "CIRCLE_SHA1": "d" * 40})

    async def test_shared_runner_registers_launches_and_stops_exactly_once(self):
        mailbox = MemoryMailbox()
        host = Mock()
        calls = Counter()
        state = "never_started"

        def control(action):
            nonlocal state
            calls[action] += 1
            if action == "graceful":
                state = "exited"
            return state

        def spawn(*_):
            nonlocal state
            calls["spawn"] += 1
            state = "running"

        host.control.side_effect = control
        host.spawn.side_effect = spawn
        host.identity.return_value = 91
        key = derive_key(SECRET, IDENTITY, b"control")

        async def command(seq, verb, expected, runner=None):
            mailbox.wire = sign(key, **IDENTITY.scope(), lane="command", sequence=seq, action=verb)
            while True:
                fact = mailbox.fact
                if fact and read(fact, key, **IDENTITY.scope(), lane="fact") == (seq, expected, runner):
                    return
                await asyncio.sleep(0.001)

        with patch("provider_circleci.host_job.serve_hosted_runner",
                   wraps=__import__("provider_circleci.host_job", fromlist=["serve_hosted_runner"]).serve_hosted_runner) as shared:
            async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
                tasks.create_task(serve(mailbox, host, SECRET, interval=0.001))
                await command(1, "register", "registered", 91)
                await command(2, "prepare", "prepared")
                await command(3, "launch", "running")
                await command(4, "graceful", "exited")
            shared.assert_awaited_once()
        host.register.assert_called_once()
        self.assertEqual(host.register.call_args.args[1], NATIVE_TOKEN)
        self.assertEqual(host.register.call_args.args[0]["labels"][-1], "runnermeld-" + IDENTITY.resource)
        self.assertEqual((calls["prepare"], calls["spawn"], calls["graceful"]), (1, 1, 1))

    async def test_gitea_mailbox_uses_compare_and_swap_for_updates(self):
        mailbox = GiteaMailbox("https://git.example.test", "owner/private-mailbox", "main", SECRET, IDENTITY)
        with patch.object(mailbox, "_query", side_effect=[
            {"path": IDENTITY.path("fact"), "type": "file", "encoding": "base64",
             "content": "YWJj", "sha": "d" * 40},
            None,
        ]) as transport:
            await mailbox.write_fact("changed")
            method, lane, data = transport.call_args.args
            self.assertEqual((method, lane, data["sha"]), ("PUT", "fact", "d" * 40))
        with self.assertRaises(ValueError):
            GiteaMailbox("http://git.example.test", "owner/private-mailbox", "main", SECRET, IDENTITY)
