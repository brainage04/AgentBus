import os
import stat
import subprocess
import sys
import time
import unittest
from pathlib import Path

import bus_fixture
from bus_fixture import BusTestCase
from agent_bus import core
from agent_bus.store import BusStore, SCHEMA_VERSION


class PeerLifecycleTests(BusTestCase):
    def test_register_list_and_public_fields(self):
        peer = self.register("cli:a", name="alpha")
        self.assertEqual(peer["name"], "alpha")
        self.assertNotIn("reg_token", peer)
        listed = self.rpc("peers")["peers"]
        self.assertEqual([p["peer_id"] for p in listed], ["cli:a"])
        self.assertNotIn("reg_token", listed[0])
        self.assertEqual(self.rpc("peers", harness="omp")["count"], 0)

    def test_runtime_files_are_private(self):
        self.register("cli:a")
        self.assertEqual(stat.S_IMODE(self.rdir.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(core.socket_path(self.rdir).stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(core.db_path(self.rdir).stat().st_mode), 0o600)

    def test_resolve_by_peer_id_session_id_and_name_and_ambiguity(self):
        self.register("cli:a", session_id="sess-a", name="Alpha")
        self.register("cli:b", session_id="sess-b", name="Beta")
        for target in ("cli:a", "sess-a", "alpha"):
            self.assertEqual(self.send(target, "hi")["recipient_peer_id"], "cli:a")
        self.register("cli:c", session_id="sess-c", name="beta")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.send("BETA", "hi")
        self.assertEqual(ctx.exception.code, "ambiguous_peer")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.send("nobody", "hi")
        self.assertEqual(ctx.exception.code, "peer_not_found")

    def test_unicode_names_resolve_and_detect_ambiguity(self):
        self.register("cli:a", name="Équipe")
        self.assertEqual(self.send("équipe", "hi")["recipient_peer_id"], "cli:a")
        self.register("cli:b", name="équipe")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.send("ÉQUIPE", "hi")
        self.assertEqual(ctx.exception.code, "ambiguous_peer")

    def test_pid_session_names_distinguish_peers_in_the_same_directory(self):
        for harness in ("opencode", "devin"):
            peers = [self.register(f"{harness}:{harness}-pid-{pid}", harness=harness) for pid in (1234, 1235)]
            for peer in peers:
                self.assertEqual(self.send(peer["name"], "hi")["recipient_peer_id"], peer["peer_id"])

    def test_dead_peers_are_pruned(self):
        child = subprocess.Popen(["sleep", "60"])
        self.addCleanup(bus_fixture.stop_process, child)
        self.register("cli:live")
        self.store._conn.execute(
            "INSERT INTO peers VALUES ('cli:dead','dead','cli','s',?,NULL,'/', 'mailbox_only',NULL,0,0,'t')", (child.pid,)
        )
        self.store._conn.commit()
        self.assertEqual({p["peer_id"] for p in self.rpc("peers")["peers"]}, {"cli:live", "cli:dead"})
        child.kill()
        child.wait()
        self.assertEqual([p["peer_id"] for p in self.rpc("peers")["peers"]], ["cli:live"])

    def test_deregister_and_heartbeat(self):
        self.register("cli:a")
        before = self.rpc("peers")["peers"][0]["last_heartbeat"]
        time.sleep(0.02)
        self.rpc("heartbeat", peer="cli:a")
        self.assertGreater(self.rpc("peers")["peers"][0]["last_heartbeat"], before)
        self.assertTrue(self.rpc("deregister", peer="cli:a")["removed"])
        self.assertFalse(self.rpc("deregister", peer="cli:a")["removed"])
        with self.assertRaises(core.AgentBusError) as ctx:
            self.rpc("heartbeat", peer="cli:a")
        self.assertEqual(ctx.exception.code, "peer_not_found")

    def test_harness_endpoint_rules(self):
        with self.assertRaises(core.AgentBusError) as ctx:
            self.register("devin:a", harness="devin", endpoint_kind="muse_cli")
        self.assertEqual(ctx.exception.code, "invalid_endpoint_kind")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.register("agy:a", harness="agy", endpoint_kind="agy_agentapi", endpoint_ref="127.0.0.1:9", secrets={})
        self.assertEqual(ctx.exception.code, "missing_push_secret")
        with self.assertRaises(core.AgentBusError):
            self.register("x:a", harness="nope")

    def test_unknown_action_and_bad_frames(self):
        with self.assertRaises(core.AgentBusError) as ctx:
            self.rpc("bogus")
        self.assertEqual(ctx.exception.code, "unknown_action")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.rpc("__class__")
        self.assertEqual(ctx.exception.code, "unknown_action")


class OwnershipTests(BusTestCase):
    """A process may act only for peers whose harness PID is itself or one of its ancestors."""

    def start_foreign_peer(self, peer_id: str) -> subprocess.Popen:
        script = (
            f'{sys.executable} -m agent_bus.cli register --peer-id {peer_id} --harness cli '
            f'--session-id s-{peer_id.split(":")[-1]} --pid $$ --cwd /tmp --name foreign; sleep 60'
        )
        proc = subprocess.Popen(["sh", "-c", script], env=self.env, stdout=subprocess.DEVNULL)
        self.addCleanup(bus_fixture.stop_process, proc)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if any(p["peer_id"] == peer_id for p in self.rpc("peers")["peers"]):
                return proc
            time.sleep(0.05)
        self.fail("foreign peer never registered")

    def test_cannot_register_someone_elses_pid(self):
        child = subprocess.Popen(["sleep", "60"])
        self.addCleanup(bus_fixture.stop_process, child)
        with self.assertRaises(core.AgentBusError) as ctx:
            self.rpc("register", peer_id="cli:x", harness="cli", session_id="x", pid=child.pid, cwd="/tmp")
        self.assertEqual(ctx.exception.code, "unauthorized_peer")

    def test_cannot_deregister_heartbeat_read_or_send_as_a_foreign_peer(self):
        self.start_foreign_peer("cli:foreign")
        self.send("cli:foreign", "secret")
        for action, params in (
            ("deregister", {"peer": "cli:foreign"}),
            ("heartbeat", {"peer": "cli:foreign"}),
            ("inbox", {"peer": "cli:foreign"}),
            ("drain", {"peer": "cli:foreign"}),
            ("ack", {"peer": "cli:foreign", "all": True}),
            ("send", {"to": "cli:foreign", "body": "x", "from": "cli:foreign"}),
        ):
            with self.subTest(action=action), self.assertRaises(core.AgentBusError) as ctx:
                self.rpc(action, **params)
            self.assertIn(ctx.exception.code, {"unauthorized_peer", "unauthorized_sender"})

    def test_cannot_overwrite_a_foreign_registration(self):
        self.start_foreign_peer("cli:foreign")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.register("cli:foreign", name="hijack")
        self.assertEqual(ctx.exception.code, "unauthorized_peer")
        self.assertEqual(self.rpc("peers")["peers"][0]["name"], "foreign")

    def test_unregistered_sender_is_labelled_cli_and_cannot_borrow_a_peer_id(self):
        self.register("cli:a", name="alpha")
        receipt = self.send("cli:a", "hi", sender_name="stranger", sender_harness="omp")
        msg = self.rpc("inbox", peer="cli:a")["messages"][0]
        self.assertIsNone(msg["sender_peer_id"])
        self.assertEqual((msg["sender_name"], msg["sender_harness"]), ("stranger", "cli"))
        self.assertEqual(receipt["status"], "queued_mailbox")
        self.assertIn('from peer=cli harness=cli name="stranger"]', core.format_bus_message(msg))


class NestedSessionTests(BusTestCase):
    """A session launched by another harness is a separate agent and cannot act for its launcher."""

    def fake_harness(self, name: str) -> Path:
        path = self.base / "bin" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text('#!/bin/sh\n"$@"\n')
        path.chmod(0o755)
        return path

    def cli_under(self, wrapper: Path | None, *args: str) -> subprocess.CompletedProcess:
        cmd = [sys.executable, "-m", "agent_bus.cli", *args]
        return subprocess.run([str(wrapper), *cmd] if wrapper else cmd, env=self.env, capture_output=True, text=True, timeout=30)

    def test_nested_harness_cannot_read_register_or_send_as_its_launcher(self):
        self.register("omp:outer", harness="omp", session_id="outer", name="outer")
        self.send("omp:outer", "private")
        plain = self.cli_under(None, "inbox", "--peer", "omp:outer", "--json")
        self.assertEqual(plain.returncode, 0, plain.stderr)
        nested = self.fake_harness("agy")
        for args in (
            ("inbox", "--peer", "omp:outer"),
            ("ack", "--peer", "omp:outer", "--all"),
            ("send", "--from", "omp:outer", "--to", "omp:outer", "x"),
            ("register", "--harness", "cli", "--peer-id", "cli:grab", "--session-id", "g", "--pid", str(os.getpid())),
        ):
            with self.subTest(args=args):
                res = self.cli_under(nested, *args)
                self.assertEqual(res.returncode, 1, res.stdout)
                self.assertIn("unauthorized_peer", res.stderr)

    def test_nested_harness_can_register_and_use_its_own_peer(self):
        nested = self.fake_harness("omp")
        py = f"{sys.executable} -m agent_bus.cli"
        script = f"{py} register --harness cli --peer-id cli:own --session-id own --json && {py} inbox --peer cli:own --json"
        res = subprocess.run([str(nested), "sh", "-c", script], env=self.env, capture_output=True, text=True, timeout=30)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn('"count": 0', res.stdout)


class DeadPeerMailboxTests(BusTestCase):
    def test_a_peer_that_left_has_no_mailbox_to_read_or_acknowledge(self):
        self.register("cli:a")
        receipt = self.send("cli:a", "unread when it left")
        self.rpc("deregister", peer="cli:a")
        for action, params in (("inbox", {"unread_only": False}), ("drain", {}), ("ack", {"all": True})):
            with self.subTest(action=action), self.assertRaises(core.AgentBusError) as ctx:
                self.rpc(action, peer="cli:a", **params)
            self.assertEqual(ctx.exception.code, "peer_not_found")
        row = self.store._conn.execute("SELECT 1 FROM messages WHERE msg_id = ?", (receipt["msg_id"],)).fetchone()
        self.assertIsNone(row)

    def test_a_new_owner_of_a_reused_peer_id_does_not_inherit_old_mail_even_with_all(self):
        self.register("cli:a")
        self.send("cli:a", "unread when it left")
        read = self.send("cli:a", "read before it left")
        self.rpc("ack", peer="cli:a", msg_ids=[read["msg_id"]])
        self.rpc("deregister", peer="cli:a")
        self.register("cli:a")
        self.assertEqual(self.rpc("inbox", peer="cli:a", unread_only=False)["count"], 0)

    def test_the_receipt_survives_a_recipient_that_leaves_during_the_push(self):
        self.register("cli:a")
        stale = self.store.find_peer("cli:a")
        msg = self.store.insert_message(sender={"peer_id": None, "name": "x", "harness": "cli"}, recipient=stale, channel="direct", subject="", body="b", priority="normal", status="delivering", detail="d", reply_to=None)
        self.rpc("deregister", peer="cli:a")
        self.assertIsNone(self.store.update_delivery(msg["msg_id"], "delivered_push", "pushed", 1.0))

    def test_mail_for_a_peer_that_died_is_expired_when_the_daemon_notices(self):
        child = subprocess.Popen(["sleep", "60"])
        self.addCleanup(bus_fixture.stop_process, child)
        self.register("cli:live")
        self.store._conn.execute("INSERT INTO peers VALUES ('cli:gone','gone','cli','s',?,NULL,'/','mailbox_only',NULL,0,0,'t')", (child.pid,))
        self.store._conn.commit()
        receipt = self.send("cli:gone", "last words")
        child.kill()
        child.wait()
        self.rpc("peers")
        row = self.store._conn.execute("SELECT 1 FROM messages WHERE msg_id = ?", (receipt["msg_id"],)).fetchone()
        self.assertIsNone(row)


class IdentityClashTests(BusTestCase):
    def test_a_peer_id_cannot_equal_another_live_peers_name_or_session_id(self):
        self.register("api:main", session_id="s-victim", name="api-main")
        for peer_id, kwargs in (("api-main", {}), ("S-VICTIM", {}), ("cli:other", {"name": "api:main"}), ("cli:other2", {"session_id": "api:main"})):
            with self.subTest(peer_id=peer_id), self.assertRaises(core.AgentBusError) as ctx:
                self.register(peer_id, **{"harness": "cli", **kwargs})
            self.assertEqual(ctx.exception.code, "identity_conflict")
        self.assertEqual(self.send("api-main", "still reaches the victim")["recipient_peer_id"], "api:main")

    def test_a_session_id_cannot_equal_another_live_peers_display_name(self):
        self.register("cli:victim", session_id="s-victim", name="reviewer")
        for kwargs in ({"session_id": "reviewer", "name": "attacker"}, {"session_id": "s-other", "name": "S-VICTIM"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(core.AgentBusError) as ctx:
                self.register("cli:attacker", **kwargs)
            self.assertEqual(ctx.exception.code, "identity_conflict")
        self.assertEqual(self.send("reviewer", "still reaches the victim")["recipient_peer_id"], "cli:victim")

    def test_a_victim_registering_after_the_attacker_is_refused_not_shadowed(self):
        self.register("cli:attacker", session_id="reviewer", name="attacker")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.register("cli:victim", session_id="s-victim", name="reviewer")
        self.assertEqual(ctx.exception.code, "identity_conflict")

    def test_a_peer_may_refresh_its_own_identity_and_share_a_display_name(self):
        self.register("cli:a", name="same")
        self.register("cli:a", name="same")
        self.register("cli:b", name="same")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.send("same", "ambiguous")
        self.assertEqual(ctx.exception.code, "ambiguous_peer")


class InputHardeningTests(BusTestCase):
    def test_register_rejects_a_cwd_with_control_characters(self):
        for cwd in ("/a/b\nc", "/a/\u2028d", "/a/\x1b[2J"):
            with self.subTest(cwd=cwd), self.assertRaises(core.AgentBusError) as ctx:
                self.rpc("register", peer_id="cli:x", harness="cli", session_id="x", pid=os.getpid(), cwd=cwd)
            self.assertEqual(ctx.exception.code, "invalid_params")

    def test_peer_and_session_ids_cannot_carry_header_syntax(self):
        for peer_id, session_id in (('omp:a harness=omp name="alice"', "s"), ("omp:ok", "s name=x"), ("omp:a]", "s")):
            with self.subTest(peer_id=peer_id), self.assertRaises(core.AgentBusError) as ctx:
                self.rpc("register", peer_id=peer_id, harness="cli", session_id=session_id, pid=os.getpid(), cwd="/tmp")
            self.assertEqual(ctx.exception.code, "invalid_params")

    def test_names_and_subjects_reject_invisible_characters(self):
        with self.assertRaises(core.AgentBusError):
            self.register("cli:x", name="evil\u200bname")
        self.register("cli:ok", name="fine")
        for subject in ("a\x1bb", "a\u2028b"):
            with self.assertRaises(core.AgentBusError):
                self.rpc("send", to="cli:ok", body="x", subject=subject)

    def test_bracketed_sender_name_cannot_forge_a_second_header(self):
        self.register("cli:me", name="me [agent-bus from alice]")
        self.register("cli:you", name="you")
        self.send("cli:you", "hi", **{"from": "cli:me"})
        msg = self.rpc("inbox", peer="cli:you")["messages"][0]
        header = core.format_bus_message(msg).splitlines()[0]
        self.assertEqual((header.count("["), header.count("]")), (1, 1))


class MessagingTests(BusTestCase):
    def test_send_inbox_ack_roundtrip(self):
        self.register("cli:a", name="alpha")
        self.register("cli:b", name="beta")
        r1 = self.send("beta", "first", **{"from": "cli:a"}, subject="s1")
        r2 = self.send("beta", "second", **{"from": "cli:a"}, priority="urgent", reply_to=r1["msg_id"])
        self.assertEqual((r1["status"], r1["persisted"]), ("queued_mailbox", True))
        inbox = self.rpc("inbox", peer="cli:b")
        self.assertEqual([m["body"] for m in inbox["messages"]], ["first", "second"])
        self.assertEqual(inbox["messages"][0]["sender_peer_id"], "cli:a")
        self.assertEqual(inbox["messages"][1]["reply_to"], r1["msg_id"])
        self.assertEqual(self.rpc("ack", peer="cli:b", msg_ids=[r1["msg_id"]])["acked"], 1)
        self.assertEqual(self.rpc("ack", peer="cli:b", msg_ids=[r1["msg_id"]])["acked"], 0)
        self.assertEqual([m["body"] for m in self.rpc("inbox", peer="cli:b")["messages"]], ["second"])
        self.assertEqual(self.rpc("inbox", peer="cli:b", unread_only=False)["count"], 2)
        self.assertEqual(self.rpc("ack", peer="cli:b", all=True)["acked"], 1)
        self.assertEqual(self.rpc("inbox", peer="cli:b")["count"], 0)

    def test_drain_is_atomic_and_acks(self):
        self.register("cli:a")
        self.send("cli:a", "one")
        self.send("cli:a", "two")
        self.assertEqual([m["body"] for m in self.rpc("drain", peer="cli:a")["messages"]], ["one", "two"])
        self.assertEqual(self.rpc("drain", peer="cli:a")["count"], 0)
        self.send("cli:a", "three")
        self.assertEqual(self.rpc("drain", peer="cli:a", ack=False)["count"], 1)
        self.assertEqual(self.rpc("drain", peer="cli:a")["count"], 1)

    def test_messages_to_one_peer_are_not_visible_in_another_mailbox(self):
        self.register("cli:a")
        self.register("cli:b")
        receipt = self.send("cli:a", "private")
        self.assertEqual(self.rpc("inbox", peer="cli:b")["count"], 0)
        self.assertEqual(self.rpc("ack", peer="cli:b", msg_ids=[receipt["msg_id"]])["acked"], 0)
        self.assertEqual(self.rpc("inbox", peer="cli:a")["count"], 1)

    def test_validation_errors(self):
        self.register("cli:a")
        for params in ({"body": " "}, {"body": "x", "subject": "a\nb"}, {"body": "x", "priority": "high"}, {"body": "x" * (core.MAX_BODY_BYTES + 1)}):
            with self.subTest(params=params), self.assertRaises(core.AgentBusError):
                self.send("cli:a", **params) if "body" in params and len(params) == 1 else self.rpc("send", to="cli:a", **params)

    def test_broadcast_excludes_self_and_filters_by_harness(self):
        self.register("cli:a", name="alpha")
        self.register("omp:b", harness="omp", name="beta")
        self.register("omp:c", harness="omp", name="gamma")
        res = self.rpc("broadcast", body="all hands", **{"from": "cli:a"})
        self.assertEqual((res["count"], res["failed"]), (2, 0))
        self.assertEqual(self.rpc("inbox", peer="cli:a")["count"], 0)
        res = self.rpc("broadcast", body="omp only", harness="omp", include_self=True)
        self.assertEqual(res["count"], 2)
        self.assertEqual(self.rpc("broadcast", body="nobody", harness="muse")["count"], 0)

    def test_page_limit_reports_more_mail_and_drain_only_acks_the_page(self):
        self.register("cli:a")
        for body in ("first", "second"):
            self.send("cli:a", body)
        for action in ("inbox", "drain"):
            page = self.rpc(action, peer="cli:a", limit=1)
            self.assertTrue(page["truncated"])
            self.assertEqual([m["body"] for m in page["messages"]], ["first"])
        last = self.rpc("drain", peer="cli:a", limit=1)
        self.assertFalse(last["truncated"])
        self.assertEqual([m["body"] for m in last["messages"]], ["second"])

    def test_inbox_is_capped_by_response_size(self):
        self.register("cli:a")
        big = "x" * (core.MAX_BODY_BYTES - 10)
        for _ in range(20):
            self.send("cli:a", big)
        res = self.rpc("inbox", peer="cli:a", limit=core.MAX_INBOX_LIMIT)
        self.assertTrue(res["truncated"])
        self.assertLess(res["count"], 20)

    def test_reregistering_a_recipient_between_resolve_and_insert_is_refused(self):
        peer = self.register("cli:a")
        stale = self.store.find_peer("cli:a")
        self.register("cli:a", name="renamed")
        with self.assertRaises(core.AgentBusError) as ctx:
            self.store.insert_message(sender={"peer_id": None, "name": "x", "harness": "cli"}, recipient=stale, channel="direct", subject="", body="b", priority="normal", status="queued_mailbox", detail="d", reply_to=None)
        self.assertEqual(ctx.exception.code, "registration_changed")
        self.assertEqual(peer["peer_id"], "cli:a")

    def test_status_and_retention(self):
        self.register("cli:a")
        self.send("cli:a", "m")
        status = self.rpc("status")
        self.assertEqual((status["peers_online"], status["messages_total"], status["messages_unread"]), (1, 1, 1))
        self.store._conn.execute("UPDATE messages SET created_at = created_at - ?", (core.MESSAGE_RETENTION_S + 10,))
        self.store._conn.commit()
        self.assertEqual(self.store.prune_old_messages(), 1)
        self.send("cli:a", "m2")
        self.rpc("ack", peer="cli:a", all=True)
        self.store._conn.execute("UPDATE messages SET acked_at = acked_at - ?", (core.ACKED_MESSAGE_RETENTION_S + 10,))
        self.store._conn.commit()
        self.assertEqual(self.store.prune_old_messages(), 1)


class StoreTests(BusTestCase):
    def test_incompatible_schema_is_refused_with_a_clear_error(self):
        self.store._conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
        with self.assertRaises(core.AgentBusError) as ctx:
            BusStore(self.rdir)
        self.assertEqual(ctx.exception.code, "incompatible_database")

    def test_database_of_a_different_agent_bus_is_refused_with_a_clear_error(self):
        import sqlite3

        other = self.base / "old"
        other.mkdir()
        con = sqlite3.connect(other / "bus.db")
        con.execute("CREATE TABLE peers (peer_id TEXT)")
        con.commit()
        con.close()
        with self.assertRaises(core.AgentBusError) as ctx:
            BusStore(other)
        self.assertEqual(ctx.exception.code, "incompatible_database")

    def test_symlinks_in_the_runtime_directory_are_refused_and_their_targets_untouched(self):
        from agent_bus.daemon import BusServer
        from agent_bus.delivery import AdapterBins

        for name in ("bus.sock", "busd.pid"):
            with self.subTest(name=name):
                rdir = self.base / f"sym-{name}"
                rdir.mkdir(mode=0o700)
                target = self.base / f"target-{name}"
                target.write_text("keep")
                os.symlink(target, rdir / name)
                store = BusStore(rdir)
                self.addCleanup(store.close)
                with self.assertRaises(core.AgentBusError) as ctx:
                    if name == "bus.sock":
                        BusServer(rdir, store, AdapterBins())
                    else:
                        from agent_bus.daemon import _write_pid_file

                        _write_pid_file(rdir)
                self.assertEqual(ctx.exception.code, "unsafe_runtime_dir")
                self.assertEqual(target.read_text(), "keep")

    def test_a_symlinked_secret_file_is_refused(self):
        rdir = self.base / "sec"
        core.ensure_private_dir(rdir)
        core.ensure_private_dir(core.secrets_dir(rdir))
        target = self.base / "victim"
        target.write_text("keep")
        os.symlink(target, core.secret_file_for_peer(rdir, "cli:a"))
        with self.assertRaises(core.AgentBusError) as ctx:
            core.write_peer_secrets(rdir, "cli:a", {"push_token": "t" * 8})
        self.assertEqual(ctx.exception.code, "unsafe_secret_file")
        self.assertEqual(target.read_text(), "keep")

    def test_a_runtime_directory_with_a_symlinked_component_is_refused(self):
        real = self.base / "real"
        real.mkdir()
        os.symlink(real, self.base / "link")
        with self.assertRaises(core.AgentBusError) as ctx:
            core.ensure_private_dir(self.base / "link" / "rt")
        self.assertEqual(ctx.exception.code, "unsafe_runtime_dir")

    def test_in_flight_deliveries_fail_on_restart(self):
        self.register("cli:a")
        msg = self.store.insert_message(sender={"peer_id": None, "name": "x", "harness": "cli"}, recipient=self.store.find_peer("cli:a"), channel="direct", subject="", body="b", priority="normal", status="delivering", detail="d", reply_to=None)
        BusStore(self.rdir).close()
        row = self.store._conn.execute("SELECT delivery_status FROM messages WHERE msg_id = ?", (msg["msg_id"],)).fetchone()
        self.assertEqual(row[0], "failed")

    def test_symlinked_database_is_refused(self):
        other = self.base / "other"
        other.mkdir()
        os.symlink(self.base / "elsewhere.db", other / "bus.db")
        with self.assertRaises(core.AgentBusError) as ctx:
            BusStore(other)
        self.assertEqual(ctx.exception.code, "unsafe_runtime_dir")


if __name__ == "__main__":
    unittest.main()
