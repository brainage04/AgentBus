import json
import os
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path

from bus_fixture import BusTestCase, SUBPROCESS_TIMEOUT_S


class AgyHookTests(BusTestCase):
    def setUp(self):
        super().setUp()
        self.db = self.base / "summaries.db"
        con = sqlite3.connect(self.db)
        con.executescript(
            "CREATE TABLE conversation_summaries (conversation_id TEXT, parent_conversation_id TEXT, nesting_depth INTEGER);"
            "CREATE TABLE conversation_parents (conversation_id TEXT, parent_id TEXT);"
            "INSERT INTO conversation_summaries VALUES ('root-1', NULL, 0), ('child-1', 'root-1', 1), ('deep-1', NULL, 2);"
            "INSERT INTO conversation_parents VALUES ('via-parents-1', 'root-1');"
        )
        con.commit()
        con.close()

    def hook(self, event: str, conv_id: str, *, extra_env: dict[str, str] | None = None, **payload) -> dict:
        env = {
            **self.env, "AGENT_BUS_HOOK_PID": str(os.getpid()), "AGY_CONVERSATION_SUMMARIES_DB": str(self.db),
            "XDG_STATE_HOME": str(self.base / "state"), **(extra_env or {}),
        }
        res = subprocess.run(
            [sys.executable, "-m", "agent_bus.agy_hook", event], env=env, input=json.dumps({"conversationId": conv_id, "cwd": str(self.base), **payload}),
            capture_output=True, text=True, timeout=SUBPROCESS_TIMEOUT_S, check=False,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        return json.loads(res.stdout)

    def peers(self) -> list[dict]:
        return self.rpc("peers")["peers"]

    def test_session_start_registers_a_root_conversation_as_a_mailbox_peer(self):
        self.assertEqual(self.hook("SessionStart", "root-1"), {})
        (peer,) = self.peers()
        self.assertEqual((peer["peer_id"], peer["harness"], peer["endpoint_kind"], peer["pid"]), ("agy:root-1", "agy", "mailbox_only", os.getpid()))

    def test_subagents_and_unknown_conversations_never_become_peers(self):
        for conv in ("child-1", "deep-1", "via-parents-1", "not-in-db"):
            self.hook("SessionStart", conv)
        self.assertEqual(self.peers(), [])
        self.hook("SessionStart", "root-1", extra_env={"ANTIGRAVITY_SOURCE_METADATA": json.dumps({"rootConversationId": "other-root"})})
        self.assertEqual(self.peers(), [])

    def test_headless_agy_runs_never_become_peers_but_interactive_ones_do(self):
        wrapper = self.base / "agy"
        wrapper.write_text('#!/bin/sh\nshift\n"$@"\n')  # an ancestor named agy whose first argument is the mode flag
        wrapper.chmod(0o755)
        env = {**self.env, "AGY_CONVERSATION_SUMMARIES_DB": str(self.db), "XDG_STATE_HOME": str(self.base / "state")}

        payload = json.dumps({"conversationId": "root-1", "cwd": str(self.base)})
        script = (
            f"echo '{payload}' | {sys.executable} -m agent_bus.agy_hook SessionStart >/dev/null; "
            f"{sys.executable} -m agent_bus.cli peers --json"
        )

        def peers_seen_while_agy_is_alive(mode: str) -> list[str]:
            res = subprocess.run([str(wrapper), mode, "sh", "-c", script], env=env, capture_output=True, text=True, timeout=SUBPROCESS_TIMEOUT_S)
            return [p["peer_id"] for p in json.loads(res.stdout)["peers"]]

        self.assertEqual(peers_seen_while_agy_is_alive("-p"), [])
        self.assertEqual(peers_seen_while_agy_is_alive("chat"), ["agy:root-1"])

    def test_missing_database_fails_closed(self):
        self.db.unlink()
        self.hook("SessionStart", "root-1")
        self.assertEqual(self.peers(), [])

    def test_first_invocation_injects_waiting_messages_once(self):
        self.hook("SessionStart", "root-1")
        self.send("agy:root-1", "while you were away")
        out = self.hook("PreInvocation", "root-1", invocationNum=0)
        self.assertIn("while you were away", out["injectSteps"][0]["systemMessage"]["systemMessage"])
        self.assertEqual(self.hook("PreInvocation", "root-1", invocationNum=0), {})
        self.send("agy:root-1", "later")
        self.assertEqual(self.hook("PreInvocation", "root-1", invocationNum=3), {})
        self.assertEqual(self.rpc("inbox", peer="agy:root-1")["count"], 1)

    def test_credentialless_refresh_keeps_a_push_endpoint_registered_by_the_agent(self):
        env = {**self.env, "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:4242", "ANTIGRAVITY_CSRF_TOKEN": "csrf-abc-123"}
        subprocess.run(
            [sys.executable, "-m", "agent_bus.cli", "register", "--harness", "agy", "--peer-id", "agy:root-1", "--session-id", "root-1", "--pid", str(os.getpid())],
            env=env, check=True, capture_output=True, timeout=SUBPROCESS_TIMEOUT_S,
        )
        self.hook("PreInvocation", "root-1", invocationNum=1)
        self.assertEqual(self.peers()[0]["endpoint_kind"], "agy_agentapi")

    def test_a_bus_failure_never_breaks_the_hook(self):
        res = subprocess.run(
            [sys.executable, "-m", "agent_bus.agy_hook", "SessionStart"], env={**self.env, "AGENT_BUS_RUNTIME_DIR": "relative"}, input="not json",
            capture_output=True, text=True, timeout=SUBPROCESS_TIMEOUT_S,
        )
        self.assertEqual((res.returncode, json.loads(res.stdout)), (0, {}))


if __name__ == "__main__":
    unittest.main()
