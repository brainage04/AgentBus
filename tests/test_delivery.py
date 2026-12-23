import json
import os
import socket
import threading
import unittest
from pathlib import Path

import bus_fixture
from bus_fixture import BusTestCase, make_script
from agent_bus import core
from agent_bus.delivery import AdapterBins
from agent_bus.daemon import _resolve_bin


class FakeHarnessBins:
    """Shell scripts that stand in for the agy, muse and opencode executables and log what they were asked to do."""

    def __init__(self, base: Path):
        self.log = base / "calls.log"
        self.agy = make_script(base, "agy", f'echo "agy $*|CSRF=$ANTIGRAVITY_CSRF_TOKEN|LS=$ANTIGRAVITY_LS_ADDRESS|LEAK=$SECRET_LEAK" >> {self.log}\necho \'{{}}\'\n')
        self.muse = make_script(base, "muse", f'echo "muse $*|stdin=$(cat)" >> {self.log}\n')
        self.opencode = make_script(base, "opencode", f'echo "opencode $*" >> {self.log}\n')
        self.bins = AdapterBins(agy=str(self.agy), muse=str(self.muse), opencode=str(self.opencode))

    def calls(self) -> list[str]:
        return self.log.read_text().splitlines() if self.log.exists() else []


class PushDeliveryTests(BusTestCase):
    def setUp(self):
        self.fakes = FakeHarnessBins(Path(__import__("tempfile").mkdtemp(prefix="abf-")))
        self.addCleanup(__import__("shutil").rmtree, self.fakes.log.parent, True)
        self.bins = self.fakes.bins
        super().setUp()

    def test_missing_adapter_is_not_discovered_after_startup(self):
        late = self.base / "late-muse"
        self.server.bins = AdapterBins(muse=_resolve_bin(str(late)))
        make_script(self.base, late.name, "cat >/dev/null\n")
        self.register("muse:m1", harness="muse", endpoint_kind="muse_cli")
        receipt = self.send("muse:m1", "hello")
        self.assertEqual((receipt["status"], receipt["persisted"]), ("failed", True))
        self.assertIn("muse", receipt["detail"])
        self.assertEqual(self.rpc("inbox", peer="muse:m1")["messages"][0]["body"], "hello")

    def test_relative_adapter_path_is_pinned_at_startup(self):
        self.assertEqual(_resolve_bin(os.path.relpath(self.fakes.muse)), str(self.fakes.muse))

    def test_agy_push_uses_a_scrubbed_environment_and_the_peer_credentials(self):
        os.environ["SECRET_LEAK"] = "leaked"
        self.addCleanup(os.environ.pop, "SECRET_LEAK", None)
        self.register("agy:c1", harness="agy", session_id="conv-1", name="agyone", endpoint_kind="agy_agentapi", endpoint_ref="127.0.0.1:4242", secrets={"csrf_token": "csrf-secret-1"})
        receipt = self.send("agyone", "ping", subject="topic")
        self.assertEqual((receipt["status"], receipt["persisted"]), ("delivered_push", True))
        call = "\n".join(self.fakes.calls())
        self.assertIn("agentapi send-message --title=agent-bus from cli: topic conv-1", call)
        self.assertIn("CSRF=csrf-secret-1|LS=127.0.0.1:4242|LEAK=", call)
        self.assertNotIn("leaked", call)
        self.assertIn('[agent-bus message id=', call)
        self.assertIn('from peer=cli harness=cli name="cli"]', call)

    def test_agy_secrets_never_appear_in_details_or_peer_listings(self):
        self.register("agy:c1", harness="agy", session_id="conv-1", name="agyone", endpoint_kind="agy_agentapi", endpoint_ref="127.0.0.1:4242", secrets={"csrf_token": "csrf-secret-1"})
        self.assertNotIn("csrf-secret-1", json.dumps(self.rpc("peers")))
        self.assertEqual(oct(core.secret_file_for_peer(self.rdir, "agy:c1").stat().st_mode & 0o777), "0o600")
        self.rpc("deregister", peer="agy:c1")
        self.assertFalse(core.secret_file_for_peer(self.rdir, "agy:c1").exists())

    def test_muse_push_and_headless_refusal_falls_back_to_the_mailbox(self):
        self.register("muse:m1", harness="muse", session_id="muse-1", name="musey", endpoint_kind="muse_cli")
        self.assertEqual(self.send("musey", "hello")["status"], "delivered_push")
        self.assertIn("muse session-message send --target muse-1|stdin=[agent-bus message id=", self.fakes.calls()[0])
        make_script(self.fakes.log.parent, "muse", 'echo "error: target_surface_excluded" >&2\nexit 1\n')
        receipt = self.send("musey", "again")
        self.assertEqual(receipt["status"], "queued_mailbox")
        self.assertIn("headless", receipt["detail"])
        undelivered = self.rpc("drain", peer="muse:m1", undelivered_only=True, ack=False)["messages"]
        self.assertEqual([m["body"] for m in undelivered], ["again"])

    def test_opencode_push_failure_keeps_the_message(self):
        self.register("opencode:o1", harness="opencode", session_id="oc-1", name="ocode", endpoint_kind="opencode_api", endpoint_ref="http://127.0.0.1:4096")
        self.assertEqual(self.send("ocode", "x")["status"], "delivered_push")
        self.assertIn("api --server http://127.0.0.1:4096 session.prompt --param sessionID=oc-1", self.fakes.calls()[0])
        make_script(self.fakes.log.parent, "opencode", "echo boom >&2\nexit 3\n")
        receipt = self.send("ocode", "y")
        self.assertEqual((receipt["status"], receipt["persisted"]), ("failed", True))
        self.assertIn("boom", receipt["detail"])
        self.assertEqual(self.rpc("inbox", peer="opencode:o1")["count"], 2)

    def test_drain_during_an_active_push_sees_nothing_and_the_push_still_completes(self):
        started, release = self.fakes.log.parent / "started", self.fakes.log.parent / "release"
        make_script(self.fakes.log.parent, "muse", f"touch {started}\nwhile [ ! -f {release} ]; do sleep 0.05; done\ncat >/dev/null\n")
        self.register("muse:m1", harness="muse", session_id="muse-1", name="musey", endpoint_kind="muse_cli")
        result: dict = {}
        thread = threading.Thread(target=lambda: result.update(self.send("musey", "slow")))
        thread.start()
        for _ in range(200):
            if started.exists():
                break
            __import__("time").sleep(0.02)
        self.assertTrue(started.exists(), "the adapter never started")
        self.assertEqual(self.rpc("inbox", peer="muse:m1", unread_only=False)["messages"][0]["delivery_status"], "delivering")
        self.assertEqual(self.rpc("drain", peer="muse:m1", undelivered_only=True, ack=True)["count"], 0)
        release.touch()
        thread.join(10)
        self.assertEqual(result["status"], "delivered_push")

    def test_a_slow_push_does_not_fail_a_later_mailbox_recipient_of_the_same_broadcast(self):
        from unittest import mock

        make_script(self.fakes.log.parent, "muse", "exec sleep 5\n")
        self.register("muse:m1", harness="muse", session_id="muse-1", name="a-slow", endpoint_kind="muse_cli")
        self.register("cli:b", name="b-mail")
        with mock.patch.object(core, "MAX_BROADCAST_WORKERS", 1), mock.patch.object(core, "BROADCAST_DEADLINE_S", 0.6):
            res = self.rpc("broadcast", body="all hands")
        statuses = {r["recipient_peer_id"]: r["status"] for r in res["receipts"]}
        self.assertEqual(statuses, {"muse:m1": "failed", "cli:b": "queued_mailbox"})
        self.assertEqual(res["failed"], 1)

    def test_missing_adapter_binary_is_a_failed_receipt_not_a_crash(self):
        self.register("muse:m1", harness="muse", session_id="muse-1", name="musey", endpoint_kind="muse_cli")
        os.unlink(self.fakes.muse)
        receipt = self.send("musey", "x")
        self.assertEqual((receipt["status"], receipt["persisted"]), ("failed", True))
        self.assertEqual(self.rpc("inbox", peer="muse:m1")["count"], 1)


class OmpSocketTests(BusTestCase):
    def serve_omp(self, sock_path: Path, expected_token: str, reply: dict) -> list[dict]:
        received: list[dict] = []
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(sock_path))
        listener.listen(4)
        self.addCleanup(listener.close)

        def run() -> None:
            while True:
                try:
                    conn, _ = listener.accept()
                except OSError:
                    return
                with conn:
                    frame = json.loads(conn.makefile("rb").readline())
                    received.append(frame)
                    ok = frame.get("push_token") == expected_token
                    conn.sendall((json.dumps(reply if ok else {"ok": False, "error": "unauthorized push token"}) + "\n").encode())

        threading.Thread(target=run, daemon=True).start()
        return received

    def register_omp(self, token: str, sock_name: str = "omp-t.sock") -> Path:
        sock_path = self.rdir / sock_name
        self.register("omp:s1", harness="omp", session_id="s1", name="ompone", endpoint_kind="omp_socket", endpoint_ref=str(sock_path), secrets={"push_token": token})
        return sock_path

    def test_push_carries_the_token_and_formatted_text(self):
        sock_path = self.rdir / "omp-t.sock"
        received = self.serve_omp(sock_path, "tok-abcdef", {"ok": True, "delivery": "followUp"})
        self.register_omp("tok-abcdef")
        receipt = self.send("ompone", "wake up", priority="urgent")
        self.assertEqual(receipt["status"], "delivered_push")
        self.assertEqual(received[0]["type"], "deliver")
        self.assertEqual(received[0]["message"]["priority"], "urgent")
        self.assertIn("wake up", received[0]["formatted"])

    def test_rejected_token_leaves_the_message_in_the_mailbox_without_leaking_the_token(self):
        sock_path = self.rdir / "omp-t.sock"
        self.serve_omp(sock_path, "other-token", {"ok": True})
        self.register_omp("tok-abcdef")
        receipt = self.send("ompone", "x")
        self.assertEqual(receipt["status"], "failed")
        self.assertNotIn("tok-abcdef", receipt["detail"])
        self.assertEqual(self.rpc("inbox", peer="omp:s1")["count"], 1)

    def test_a_listener_that_trickles_its_ack_cannot_hold_the_push_past_one_deadline(self):
        import time
        from unittest import mock

        sock_path = self.rdir / "omp-t.sock"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        listener.bind(str(sock_path))
        listener.listen(1)
        self.addCleanup(listener.close)

        def trickle() -> None:
            conn, _ = listener.accept()
            with conn:
                conn.makefile("rb").readline()
                try:
                    for _ in range(40):
                        conn.sendall(b" ")
                        time.sleep(0.1)
                except OSError:
                    pass

        threading.Thread(target=trickle, daemon=True).start()
        self.register_omp("tok-abcdef")
        started = time.monotonic()
        with mock.patch.object(core, "OMP_DELIVERY_TIMEOUT_S", 1.0):
            receipt = self.send("ompone", "x")
        self.assertEqual(receipt["status"], "failed")
        self.assertRegex(receipt["detail"], "deadline exceeded|timed out")
        self.assertLess(time.monotonic() - started, 2.5)

    def test_socket_must_live_inside_the_runtime_directory(self):
        with self.assertRaises(core.AgentBusError) as ctx:
            self.register("omp:s2", harness="omp", endpoint_kind="omp_socket", endpoint_ref=str(self.base / "elsewhere.sock"), secrets={"push_token": "t"})
        self.assertEqual(ctx.exception.code, "invalid_endpoint_ref")

    def test_listener_owned_by_another_process_is_refused(self):
        # The registered pid is the test process; a socket served by a different process must not receive the push.
        import subprocess, sys
        sock_path = self.rdir / "omp-x.sock"
        code = f"import socket,time;s=socket.socket(socket.AF_UNIX);s.bind({str(sock_path)!r});s.listen(1);time.sleep(30)"
        proc = subprocess.Popen([sys.executable, "-c", code])
        self.addCleanup(bus_fixture.stop_process, proc)
        for _ in range(100):
            if sock_path.exists():
                break
            __import__("time").sleep(0.05)
        self.register_omp("t-1", "omp-x.sock")
        receipt = self.send("ompone", "x")
        self.assertEqual(receipt["status"], "failed")
        self.assertIn("PID mismatch", receipt["detail"])


if __name__ == "__main__":
    unittest.main()
