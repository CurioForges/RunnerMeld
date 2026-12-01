"""Static checks for domain assembly and aligned Provider Handler contracts."""

import ast
import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
PROVIDER_HANDLERS = {
    "get_snapshot",
    "get_quota",
    "get_config_schema",
    "get_config",
    "set_config",
    "set_enabled",
    "estimate",
    "reserve",
    "provision",
    "get_status",
    "release",
    "reconcile",
}


def registered_handlers(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    handlers = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            if not isinstance(decorator.func, ast.Attribute):
                continue
            if decorator.func.attr != "handler" or not decorator.args:
                continue
            name = decorator.args[0]
            if isinstance(name, ast.Constant) and isinstance(name.value, str):
                handlers.add(name.value)
    return handlers


class ContractTests(unittest.TestCase):
    def test_provider_handlers_are_aligned(self):
        providers = sorted(path for path in SRC.glob("provider_*") if path.is_dir())
        self.assertTrue(providers, "at least one development provider is required")
        for provider in providers:
            with self.subTest(provider=provider.name):
                actual = registered_handlers(provider / "domain.py")
                self.assertEqual(PROVIDER_HANDLERS, actual)

    def test_cluster_handlers(self):
        actual = registered_handlers(SRC / "runner_cluster" / "domain.py")
        self.assertEqual(
            {
                "sync_provider",
                "get_snapshot",
                "set_provider_enabled",
                "refresh_provider",
            },
            actual,
        )

    def test_web_handlers(self):
        actual = registered_handlers(SRC / "runner_web" / "domain.py")
        self.assertEqual({"sync_provider"}, actual)

    def test_boot_domains_match_source_directories(self):
        boot = json.loads((ROOT / "kernel_boot.json").read_text(encoding="utf-8"))
        configured = {item["domain_id"] for item in boot["domains"]}
        source_domains = {path.name for path in SRC.iterdir() if path.is_dir()}
        self.assertEqual(source_domains, configured)
        self.assertEqual(len(configured), len(boot["domains"]))


if __name__ == "__main__":
    unittest.main()
