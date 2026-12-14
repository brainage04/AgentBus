import argparse
import json
import os
import tempfile
import unittest
from importlib import resources
from pathlib import Path

import bus_fixture  # noqa: F401
from agent_bus import core, install


def run_install(home: Path, *harnesses: str, apply: bool = False, strip_comments: bool = False) -> int:
    return install.run(argparse.Namespace(harness=list(harnesses), apply=apply, home=home, strip_comments=strip_comments))


class InstallTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="ab-inst-")
        self.addCleanup(self._tmp.cleanup)
        self.home = Path(self._tmp.name)

    def test_preview_writes_nothing(self):
        run_install(self.home, "agy", "opencode", "devin", "omp")
        self.assertEqual(list(self.home.rglob("*")), [])

    def test_apply_merges_without_touching_other_servers_and_is_idempotent(self):
        cfg = self.home / ".gemini/config/mcp_config.json"
        cfg.parent.mkdir(parents=True)
        cfg.write_text(json.dumps({"mcpServers": {"other": {"command": "x"}}, "keep": 1}))
        hooks = self.home / ".gemini/config/hooks.json"
        hooks.write_text(json.dumps({"existing-group": {"PreInvocation": []}}))
        run_install(self.home, "agy", apply=True)
        data = json.loads(cfg.read_text())
        self.assertEqual(data["keep"], 1)
        self.assertIn("other", data["mcpServers"])
        self.assertIn("command", data["mcpServers"]["agent-bus"])
        hook_data = json.loads(hooks.read_text())
        self.assertIn("existing-group", hook_data)
        self.assertEqual(set(hook_data["agent-bus"]), {"SessionStart", "PreInvocation"})
        self.assertTrue(hook_data["agent-bus"]["SessionStart"][0]["command"].endswith("SessionStart"))
        before = cfg.read_text()
        run_install(self.home, "agy", apply=True)
        self.assertEqual(cfg.read_text(), before)

    def test_opencode_comments_need_explicit_consent(self):
        target = self.home / ".config/opencode/opencode.jsonc"
        target.parent.mkdir(parents=True)
        target.write_text('{\n  // keep me\n  "mcp": {"x": {"type": "local", "command": ["x"],},},\n}\n')
        with self.assertRaises(core.AgentBusError) as ctx:
            run_install(self.home, "opencode", apply=True)
        self.assertEqual(ctx.exception.code, "jsonc_comments_present")
        run_install(self.home, "opencode", apply=True, strip_comments=True)
        data = json.loads(target.read_text())
        self.assertEqual(set(data["mcp"]), {"x", "agent-bus"})
        self.assertEqual(data["mcp"]["agent-bus"]["type"], "local")

    def test_strings_that_look_like_comments_survive(self):
        text, had = install._strip_jsonc('{"url": "http://a//b", "n": [1,2,],}')
        self.assertFalse(had)
        self.assertEqual(json.loads(text), {"url": "http://a//b", "n": [1, 2]})

    def test_symlinked_targets_and_invalid_json_are_refused(self):
        real = self.home / "real.json"
        real.write_text("{}")
        link = self.home / ".config/devin/mcp_config.json"
        link.parent.mkdir(parents=True)
        os.symlink(real, link)
        with self.assertRaises(core.AgentBusError) as ctx:
            run_install(self.home, "devin", apply=True)
        self.assertEqual(ctx.exception.code, "unsafe_target")
        link.unlink()
        link.write_text("[1]")
        with self.assertRaises(core.AgentBusError) as ctx:
            run_install(self.home, "devin")
        self.assertEqual(ctx.exception.code, "invalid_json")

    def test_symlinks_above_the_home_directory_are_the_users_own_layout(self):
        real = self.home / "real-home"
        real.mkdir()
        linked = self.home / "linked-home"
        os.symlink(real, linked)
        run_install(linked, "devin", apply=True)
        self.assertTrue((real / ".config/devin/mcp_config.json").is_file())

    def test_symlinked_directories_below_the_home_directory_are_refused(self):
        elsewhere = self.home / "dotfiles"
        elsewhere.mkdir()
        home = self.home / "h"
        home.mkdir()
        os.symlink(elsewhere, home / ".config")
        with self.assertRaises(core.AgentBusError) as ctx:
            run_install(home, "devin", apply=True)
        self.assertEqual(ctx.exception.code, "unsafe_target")

    def test_omp_extension_is_copied_from_the_package(self):
        run_install(self.home, "omp", apply=True)
        dest = self.home / ".omp/agent/extensions/agent-bus.ts"
        packaged = resources.files("agent_bus.integrations.omp").joinpath("agent-bus.ts").read_text(encoding="utf-8")
        self.assertEqual(dest.read_text(encoding="utf-8"), packaged)

    def test_claude_and_muse_commands_point_at_the_mcp_server(self):
        result = install.plan(self.home, ["claude", "muse"])
        self.assertEqual(result["commands"]["claude"][:6], ["claude", "mcp", "add", "--scope", "user", "agent-bus"])
        self.assertEqual(result["commands"]["muse"][:5], ["muse", "mcp", "add", "agent-bus", "--user"])
        self.assertIn("UserPromptSubmit", result["notes"]["claude_hook"])

    def test_a_failing_harness_command_makes_the_installer_exit_non_zero(self):
        bindir = self.home / "bin"
        bindir.mkdir()
        (bindir / "claude").write_text("#!/bin/sh\necho nope >&2\nexit 3\n")
        (bindir / "claude").chmod(0o755)
        old = os.environ["PATH"]
        os.environ["PATH"] = f"{bindir}:{old}"
        self.addCleanup(os.environ.__setitem__, "PATH", old)
        self.assertEqual(install.run(argparse.Namespace(harness=["claude"], apply=True, home=Path.home(), strip_comments=False)), 1)

    def test_cli_managed_harnesses_refuse_an_alternate_home(self):
        with self.assertRaises(core.AgentBusError):
            run_install(self.home, "muse", apply=True)

    def test_unknown_harness_is_rejected(self):
        with self.assertRaises(core.AgentBusError):
            run_install(self.home, "emacs")


if __name__ == "__main__":
    unittest.main()
