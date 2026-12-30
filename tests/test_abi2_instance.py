"""Live integration smoke for a separately started, unconfigured ABI2 instance.

Set RUNNERMELD_ABI2_TEST_URL, RUNNERMELD_ABI2_TEST_DB, and
RUNNERMELD_ABI2_TEST_KERNEL to the explicitly provisioned test instance.
The actual six production domain implementations run; no cloud credentials or
production state are required by these tests.
"""
import json
import os
from pathlib import Path
import subprocess
import unittest
import urllib.request

URL=os.environ.get("RUNNERMELD_ABI2_TEST_URL")
DB=os.environ.get("RUNNERMELD_ABI2_TEST_DB")
KERNEL=os.environ.get("RUNNERMELD_ABI2_TEST_KERNEL")
PROVIDERS={"provider_local","provider_cnb","provider_circleci","provider_azure_pipelines"}

@unittest.skipUnless(URL and DB and KERNEL,"requires a separately running ABI2 test instance")
class Abi2InstanceTests(unittest.TestCase):
    def read(self,path):
        with urllib.request.urlopen(URL+path,timeout=15) as res:
            return json.load(res)

    def call(self,target,kind,params=None,data=None):
        p=subprocess.run([KERNEL,"call",target,json.dumps({"message_type":kind,"params":params or {},"data":data or {}}),"--envelope","--db",DB],capture_output=True,timeout=30)
        result=json.loads(p.stdout)
        self.assertEqual(p.returncode,0,result.get("status"))
        self.assertEqual(result["status"],"completed")
        return result["data"]

    def test_all_provider_contracts_and_config_roundtrip(self):
        for domain in sorted(PROVIDERS):
            with self.subTest(domain=domain):
                catalog=self.call("kernel.registry","QueryHandlers",{"domain":domain,"scope":"all"})
                self.assertEqual(len(catalog["handlers"]),12)
                self.assertTrue(self.call(domain+".get_config_schema","GetConfigSchema")["sections"])
                self.assertIn("enabled",self.call(domain+".get_config","GetConfig")["values"])
                self.assertEqual(self.call(domain+".reconcile","ReconcileProvider")["provider_id"],domain)
        old=self.call("provider_local.get_config","GetConfig")["values"]["display_name"]
        try:
            self.call("provider_local.set_config","SetConfig",data={"values":{"display_name":"ABI2 integration test"}})
            self.assertEqual(self.call("provider_local.get_config","GetConfig")["values"]["display_name"],"ABI2 integration test")
        finally:
            self.call("provider_local.set_config","SetConfig",data={"values":{"display_name":old}})
        self.assertEqual(self.call("provider_local.get_config","GetConfig")["values"]["display_name"],old)

    def test_web_projection_and_settings(self):
        info=self.call("runnermeld_web.get_info","GetWebInfo")
        self.assertEqual(info["domain_id"],"runnermeld_web")
        self.assertEqual(set(info["registered_settings_domains"]),PROVIDERS|{"cluster"})
        overview=self.read("/api/overview?refresh=1")
        self.assertTrue(overview["kernel_connected"])
        self.assertTrue(overview["cluster"]["online"])
        self.assertEqual(overview["view_status"],"complete")
        self.assertEqual({p["provider_id"] for p in overview["providers"] if p["online"]},PROVIDERS)
        groups=self.read("/api/settings/groups")["groups"]
        self.assertEqual({g["domain_id"] for g in groups if g["online"] and not g["error"]},PROVIDERS|{"cluster"})
        self.assertIsInstance(self.read("/api/history")["jobs"],list)
