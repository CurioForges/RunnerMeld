from copy import deepcopy
import unittest
from unittest.mock import AsyncMock, Mock

from provider_circleci.native_host import FACT_PREFIX, encode_grant, run_one_shot
from provider_circleci.native_managed import GATE, STEP, NativeCircleCiResource
from provider_circleci.session import HostIdentity, derive_key
from runnermeld_provider_base.host_control import read
from runnermeld_provider_base.lifecycle import ManagedRunner
import test_provider_circleci as prior
from test_provider_circleci import CONFIG, PROJECT, PIPELINE, WF, TARGET


class NativeGateTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        old, self.client = prior.ProviderTests().set_up_resource()
        self.store = old.store
        self.r = old.row
        self.r.update(client_ref="owner", runner_contract=1, state="creating")
        self.r["runner_runtime"]["operations"].clear()
        self.r["runner_runtime"]["phase"] = "reserved"
        self.config = {**CONFIG, "native_context": True, "host_callback_url": ""}
        self.adapter = old.adapter
        self.client.get_pipeline_values.return_value["pipeline.git.branch"] = self.config["host_branch"]
        self.client.list_pipeline_workflows.return_value = [{"name": "runnermeld-hosted", "id": WF, "status": "on_hold"}]
        self.client.list_workflow_jobs.return_value = [{"name": GATE, "type": "approval",
                                                         "status": "on_hold", "id": PROJECT}]
        self.client.find_host_context.return_value = None
        self.client.create_host_context.return_value = PIPELINE

    async def test_grant_requires_durable_common_start_authorization(self):
        phases = []
        self.store.save_resource.side_effect = lambda row: phases.append(deepcopy(row["runner_runtime"]))
        def grant(*args, **kwargs):
            self.assertEqual(phases[-1]["phase"], "start_authorized")
            self.assertNotIn("gitea_runner_id", phases[-1])
        self.client.set_host_context_secret.side_effect = grant
        await ManagedRunner(self.store, self.adapter).start({
            "operation_id":"start-test", "client_ref":"owner", "runner_contract":1,
            "runner":TARGET, "registration_token":"temporary-test-token", "admin_api_token":"admin-test"},
            self.r, self.config, {})
        self.assertEqual(self.r["runner_runtime"]["phase"], "start_authorized")
        self.assertNotIn("gitea_runner_id", self.r["runner_runtime"])
        self.client.approve_host_job.assert_awaited_once_with(WF, PROJECT)
        self.assertNotIn("temporary-test-token", repr(self.r))
        p = self.client.trigger_bound_pipeline.await_args.kwargs["parameters"]
        self.assertEqual(set(p), {"rm_resource_id", "rm_operation_id", "rm_source_revision", "rm_host_context"})

    async def test_graceful_does_not_cancel_after_secret_may_have_been_delivered(self):
        runtime = self.r["runner_runtime"]
        runtime["operations"]["start"] = {"id":"start-test"}
        resource = self.adapter.open_resource(self.config, self.r)
        self.assertIsInstance(resource, NativeCircleCiResource)
        await resource.register(TARGET, "temporary-test-token", "start-test")
        resource.receipt()["registration_sent"] = True
        await resource.request_stop("graceful", "stop")
        self.client.cancel_workflow.assert_not_awaited()

    async def test_cloud_running_without_signed_host_fact_is_unknown(self):
        self.r["runner_runtime"]["operations"]["start"] = {"id":"start-test"}
        resource = self.adapter.open_resource(self.config, self.r)
        await resource.register(TARGET, "temporary-test-token", "start-test")
        resource.receipt().update(registration_sent=True, workflow=WF)
        self.client.list_workflow_jobs.return_value += [{"name":"runnermeld-macos-arm64", "type":"build",
                                                          "status":"running", "id":PIPELINE}]
        self.client.list_workflow_jobs.return_value[0]["status"] = "success"
        self.client.get_host_log.return_value = "ordinary log, no signed fact"
        self.assertEqual((await resource.inspect()).phase, "unknown")
        self.assertNotIn("gitea_runner_id", self.r["runner_runtime"])
        self.client.get_host_log.assert_awaited_once_with(PIPELINE, STEP)


class NativeHostTests(unittest.TestCase):
    def test_reject_foreign_launch_before_registration(self):
        one = HostIdentity(PIPELINE, WF, 1, "c"*40, "cci-"+"e"*32, "start")
        two = HostIdentity(PIPELINE, PROJECT, 1, "c"*40, "cci-"+"e"*32, "start")
        runtime = Mock()
        key = derive_key(CONFIG["api_token"], one, b"control")
        with self.assertRaises(ValueError):
            run_one_shot(runtime, two, encode_grant(one, key, TARGET, "dummy"))
        runtime.assert_not_called()
        runtime.register.assert_not_called()

    def test_native_register_run_and_exit_publish_bound_signed_facts(self):
        identity = HostIdentity(PIPELINE, WF, 1, "c"*40, "cci-"+"e"*32, "start")
        runtime = Mock()
        runtime.identity.return_value = 31
        runtime.control.side_effect = ["prepared", "running", "exited"]
        facts = []
        key = derive_key(CONFIG["api_token"], identity, b"control")
        run_one_shot(runtime, identity, encode_grant(identity, key, TARGET, "dummy"),
                     publish=facts.append, wait=lambda _seconds: None)
        self.assertEqual([read(x.removeprefix(FACT_PREFIX), key, **identity.scope(), lane="fact") for x in facts],
                         [(1, "registered", 31), (2, "running", None), (3, "exited", None)])
        self.assertTrue(all("dummy" not in x for x in facts))
