from dataclasses import replace
from unittest import IsolatedAsyncioTestCase

from provider_circleci.native_host import host_identity
from provider_circleci.session import (HostIdentity,
                                       open_bootstrap, seal_bootstrap)

SECRET = "a" * 40
TARGET = {"url": "https://example.test/gitea", "name": "ci", "mode": "ephemeral", "labels": ["macos-arm64"]}
IDENTITY = HostIdentity("a7d0bd7c-810e-48a2-96a0-b065c351e5e8",
                        "6a190aa9-d42b-47b6-bdb4-672e9364d064",
                        123, "b" * 40, "cci-" + "c" * 32, "start-id")
NATIVE_TOKEN = "test-native-token"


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
               "CIRCLE_JOB": "runnermeld-macos-arm64", "CIRCLE_SHA1": IDENTITY.revision,
               "RM_SOURCE_REVISION": IDENTITY.revision, "RM_RESOURCE_ID": IDENTITY.resource,
               "RM_OPERATION_ID": IDENTITY.operation}
        self.assertEqual(host_identity(env, "macos-arm64"), replace(IDENTITY, job=1))
        with self.assertRaises(ValueError):
            host_identity(env, "linux-arm64")
        with self.assertRaises(ValueError):
            host_identity({**env, "CIRCLE_SHA1": "d" * 40}, "macos-arm64")
