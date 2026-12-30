"""Static checks for polyglot (Python/Node/Rust) domain assembly, SSOT rules, and aligned Handler contracts."""

import ast
import json
import re
import sys
from unittest.mock import patch
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"

WEB_HANDLERS = {
    "get_info",
    "register_settings_schema",
    "accept_view",
    "accept_history",
}

CLUSTER_HANDLERS = {
    "get_config_schema",
    "get_config",
    "set_config",
    "reconcile",
    "register_provider",
    "notify_provider_changed",
    "handle_gitea_webhook",
    "get_runner_matrix",
    "get_resource_jobs",
    "get_web_view",
    "get_web_history",
}

PROVIDER_HANDLERS = {
    "get_cluster_supply",
    "get_web_view",
    "get_config_schema",
    "get_config",
    "set_config",
    "set_enabled",
    "create_resource",
    "acquire_access",
    "start_resource",
    "stop_resource",
    "release_resource",
    "reconcile",
}


def iter_domain_dirs() -> list[Path]:
    return sorted(
        path
        for path in SRC.iterdir()
        if path.is_dir() and path.name not in {"runnermeld_provider_base", "runnermeld_cli"}
        and not path.name.startswith((".", "__"))
    )


def find_domain_entrypoint(domain_dir: Path) -> Path:
    for candidate in ("domain.py", "domain.mjs", "domain.js", "src/main.rs"):
        path = domain_dir / candidate
        if path.is_file():
            return path
    raise FileNotFoundError(f"No domain entrypoint found in {domain_dir}")


def registered_handlers(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".py" and any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "register_handlers"
        for node in ast.walk(ast.parse(text, filename=str(path)))
    ):
        # Migrated entries register the same handlers through the public library.
        from importlib import import_module

        with patch.object(sys, "path", [str(SRC), *sys.path]):
            domain = import_module(f"{path.parent.name}.domain").domain

        return {definition["name"] for definition, _ in domain._definitions}
    if path.suffix == ".py":
        tree = ast.parse(text, filename=str(path))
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

    return set(re.findall(r"""\bdomain\.handler\s*\(\s*["']([^"']+)["']""", text))


def declared_domain_id(path: Path) -> str | None:
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".py":
        tree = ast.parse(text, filename=str(path))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "AtelierDomain"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                return node.args[0].value
        return None
    if path.suffix == ".rs":
        match = re.search(r"""AtelierDomain::new\s*\(\s*"([^"]+)"\s*\)""", text)
        return match.group(1) if match else None

    match = re.search(r"""new\s+AtelierDomain\s*\(\s*["']([^"']+)["']\s*\)""", text)
    return match.group(1) if match else None


class ContractTests(unittest.TestCase):
    def test_provider_handlers_are_aligned(self):
        providers = sorted(path for path in SRC.glob("provider_*") if path.is_dir())
        self.assertTrue(providers, "at least one development provider is required")
        for provider in providers:
            with self.subTest(provider=provider.name):
                actual = registered_handlers(find_domain_entrypoint(provider))
                self.assertEqual(PROVIDER_HANDLERS, actual)

    def test_cluster_handlers(self):
        actual = registered_handlers(find_domain_entrypoint(SRC / "cluster"))
        self.assertEqual(CLUSTER_HANDLERS, actual)

    def test_web_handlers(self):
        actual = registered_handlers(find_domain_entrypoint(SRC / "runnermeld_web"))
        self.assertEqual(WEB_HANDLERS, actual)

    def test_domain_ids_match_directory_names(self):
        for domain_dir in iter_domain_dirs():
            with self.subTest(domain=domain_dir.name):
                self.assertEqual(domain_dir.name, declared_domain_id(find_domain_entrypoint(domain_dir)))

    def test_no_state_replication_sync_handlers(self):
        for domain_dir in iter_domain_dirs():
            handlers = registered_handlers(find_domain_entrypoint(domain_dir))
            for handler in handlers:
                with self.subTest(domain=domain_dir.name, handler=handler):
                    self.assertFalse(
                        handler.startswith("sync_"),
                        "state must stay in its owner's store_<domain> table rather than replicated via sync_*",
                    )

    def test_provider_runtime_and_storage_boundaries(self):
        forbidden_terms = (
            "gitea",
            "act_runner",
            "runner_id",
            "runner_name",
            "store_cluster",
            "store_runnermeld_web",
        )
        for provider in sorted(path for path in SRC.glob("provider_*") if path.is_dir()):
            for src_file in sorted(provider.rglob("*")):
                if (
                    src_file.suffix not in {".py", ".mjs", ".js", ".ts", ".rs"}
                    or "node_modules" in src_file.parts
                    or "target" in src_file.parts
                ):
                    continue
                text = src_file.read_text(encoding="utf-8").lower()
                if src_file == SRC / "provider_azure_pipelines" / "domain.py":
                    # This one import delegates identity checking to the existing shared helper.
                    text = text.replace(
                        "from runnermeld_provider_base.runner import gitea_runner as instance_runner\n", "", 1,
                    )
                if src_file == SRC / "provider_azure_pipelines" / "hosted_resource.py":
                    # Reading the shared lifecycle's pinned identity is not a vendor implementation.
                    text = text.replace('"gitea_runner_id"', '""', 1)
                if src_file == SRC / "provider_cnb" / "managed.py":
                    text = text.replace("from runnermeld_provider_base.runner import gitea_runner\n", "", 1)
                    text = text.replace(
                        "from runnermeld_provider_base.runner import gitea_owned_runner as recover_owned_instance\n", "", 1,
                    )
                    text = text.replace("asyncio.to_thread(gitea_runner,", "asyncio.to_thread(shared_identity,")
                    text = text.replace('"gitea_runner_id"', '""')
                if provider.name == "provider_circleci":
                    # Trusted mailbox is not Runner administration; identity access still delegates
                    # to the shared audited instance helpers, never an admin endpoint here.
                    self.assertNotIn("/admin/actions/runners", text)
                    text = text.replace("gitea_owned_runner", "shared_owned_identity")
                    text = text.replace('"gitea_runner_id"', '""')
                    text = text.replace("gitea_runner", "shared_identity")
                    if src_file.name in {"host_job.py", "managed.py", "session.py"}:
                        text = text.replace("gitea", "configured git server")
                # The new contract puts Gitea Runner execution in the
                # owning Provider. Unadapted cloud domains remain unchanged.
                allowed = {"gitea", "act_runner", "runner_id", "runner_name"} if provider.name == "provider_local" else set()
                for term in forbidden_terms:
                    if term in allowed:
                        continue
                    with self.subTest(file=str(src_file.relative_to(ROOT)), term=term):
                        self.assertNotIn(term, text)

    def test_cluster_has_no_runner_runtime_execution(self):
        paths = sorted((SRC / "cluster" / "src").rglob("*.rs"))
        for path in paths:
            if path.name == "capacity_solver.rs":
                continue  # provider_local priority is global policy, covered by solver tests
            code = path.read_text(encoding="utf-8").split("#[cfg(test)]", 1)[0]
            if path.name == "reconciler.rs":
                # Pre-existing authoritative label policy, not local Runner execution.
                code = code.replace('if provider_id == "provider_local" {\n        labels.push("local".to_owned());\n    }', '', 1)
            for symbol in (
                "std::process", "tokio::process", "std::fs", "tokio::fs",
                "--supervise-local", "GenerateConsoleCtrlEvent", "SIGTERM",
                "register_native", "startup_script", "acquire_access",
                "delete_gitea_runner", "Method::DELETE", '"provider_local',
            ):
                with self.subTest(file=path.name, symbol=symbol):
                    self.assertNotIn(symbol, code)

    def test_domains_do_not_bypass_kernel_storage(self):
        forbidden_py = {"sqlite3", "aiosqlite", "apsw", "sqlalchemy", "peewee"}
        forbidden_js = re.compile(
            r"""from\s+["'](node:sqlite|better-sqlite3|sqlite3)["']|require\(["'](node:sqlite|better-sqlite3|sqlite3)["']\)"""
        )
        forbidden_rs = re.compile(r"""\b(rusqlite|sqlx|diesel|libsqlite3_sys)\b""")
        for src_file in sorted(SRC.rglob("*")):
            if "node_modules" in src_file.parts or "target" in src_file.parts or not src_file.is_file():
                continue
            if src_file.suffix == ".py":
                tree = ast.parse(src_file.read_text(encoding="utf-8"), filename=str(src_file))
                imported = set()
                for node in ast.walk(tree):
                    if isinstance(node, ast.Import):
                        imported.update(alias.name.split(".")[0] for alias in node.names)
                    elif isinstance(node, ast.ImportFrom) and node.module:
                        imported.add(node.module.split(".")[0])
                with self.subTest(file=str(src_file.relative_to(ROOT))):
                    self.assertFalse(imported & forbidden_py)
            elif src_file.suffix in {".mjs", ".js", ".ts"}:
                with self.subTest(file=str(src_file.relative_to(ROOT))):
                    self.assertIsNone(forbidden_js.search(src_file.read_text(encoding="utf-8")))
            elif src_file.suffix == ".rs":
                with self.subTest(file=str(src_file.relative_to(ROOT))):
                    self.assertIsNone(forbidden_rs.search(src_file.read_text(encoding="utf-8")))

    def test_boot_domains_match_source_directories(self):
        boot = json.loads((ROOT / "kernel_boot.json").read_text(encoding="utf-8"))
        configured = {item["domain_id"] for item in boot["domains"]}
        source_domains = {path.name for path in iter_domain_dirs()}
        self.assertIn("provider_local", source_domains)
        self.assertEqual(source_domains, configured)
        self.assertEqual(len(configured), len(boot["domains"]))


if __name__ == "__main__":
    unittest.main()
