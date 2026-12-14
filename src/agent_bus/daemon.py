"""agent-busd: Unix-socket daemon that owns the peer roster, the mailbox and push delivery."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import shutil
import signal
import socketserver
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from . import core
from .delivery import AdapterBins, deliver_to_peer
from .store import BusStore, public_peer

REQUEST_QUEUE_SIZE = 128
SERVER_POLL_INTERVAL_S = 0.25


def _int_param(value: object, name: str) -> int:
    if isinstance(value, bool):
        raise core.AgentBusError("invalid_params", f"{name} must be an integer")
    try:
        return int(value)  # type: ignore[call-overload]
    except (TypeError, ValueError) as exc:
        raise core.AgentBusError("invalid_params", f"{name} must be an integer, got {value!r}") from exc


def _opt_str(value: object) -> str | None:
    return str(value).strip() if value else None


class BusServer(socketserver.ThreadingUnixStreamServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = REQUEST_QUEUE_SIZE

    def __init__(self, rdir: Path, store: BusStore, bins: AdapterBins):
        self.rdir = rdir
        self.store = store
        self.bins = bins
        self.started_at = time.time()
        self.pid = os.getpid()
        spath = core.socket_path(rdir)
        if spath.is_symlink():
            raise core.AgentBusError("unsafe_runtime_dir", f"Refusing symlink socket: {spath}")
        spath.unlink(missing_ok=True)
        old_umask = os.umask(0o177)
        try:
            super().__init__(str(spath), BusRequestHandler)
            try:
                os.chmod(spath, core.PRIVATE_FILE_MODE)
            except OSError:
                self.server_close()
                spath.unlink(missing_ok=True)
                raise
        finally:
            os.umask(old_umask)


class BusRequestHandler(socketserver.StreamRequestHandler):
    server: BusServer

    def handle(self) -> None:
        self.connection.settimeout(core.SOCKET_TIMEOUT_S)
        peer_pid, peer_uid = core.peer_creds_of_socket(self.connection)
        if peer_uid is None or peer_pid is None or peer_pid <= 0:
            self._send({"ok": False, "error": {"code": "no_peer_credentials", "message": "Missing socket peer credentials"}})
            return
        if peer_uid != os.getuid():
            self._send({"ok": False, "error": {"code": "uid_mismatch", "message": "Socket peer UID mismatch"}})
            return
        try:
            line = self.rfile.readline(core.MAX_FRAME_BYTES + 1)
        except OSError:
            return
        if not line:
            return
        if len(line) > core.MAX_FRAME_BYTES:
            self._send({"ok": False, "error": {"code": "frame_too_large", "message": f"Frame exceeds {core.MAX_FRAME_BYTES} bytes"}})
            return
        try:
            req = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self._send({"ok": False, "error": {"code": "invalid_json", "message": f"Malformed JSON request: {exc}"}})
            return
        if not isinstance(req, dict):
            self._send({"ok": False, "error": {"code": "invalid_request", "message": "Request must be a JSON object"}})
            return
        try:
            self._send({"ok": True, "result": Dispatcher(self.server, peer_pid).dispatch(req)})
        except core.AgentBusError as exc:
            self._send({"ok": False, "error": {"code": exc.code, "message": exc.message, "detail": exc.detail}})
        except Exception as exc:  # last-resort boundary: the client always gets a framed answer
            self._send({"ok": False, "error": {"code": "internal_error", "message": str(exc)}})

    def _send(self, payload: dict) -> None:
        try:
            self.wfile.write((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
            self.wfile.flush()
        except OSError:
            pass


class Dispatcher:
    """Handles one request. `owners` is the caller's process tree: a process may act only for peers whose harness PID
    is the caller itself or one of its ancestors."""

    def __init__(self, server: BusServer, caller_pid: int):
        self.server = server
        self.store = server.store
        self.owners = set(core.owner_chain(caller_pid))

    def dispatch(self, req: dict) -> dict:
        action = req.get("action")
        params = req.get("params") if isinstance(req.get("params"), dict) else {}
        handler = getattr(self, f"_do_{action}", None) if isinstance(action, str) and action.isidentifier() else None
        if handler is None:
            raise core.AgentBusError("unknown_action", f"Unknown action: {action!r}")
        return handler(params)

    # --- authorization ---

    def _owned_peer(self, target: str, what: str) -> dict | None:
        """The live peer `target`, after checking that the caller owns it. None when no such live peer exists."""
        peer = self.store.find_peer(target)
        if peer is not None and peer["pid"] not in self.owners:
            raise core.AgentBusError("unauthorized_peer", f"Caller does not own peer {peer['peer_id']!r}; cannot {what}")
        return peer

    def _sender(self, params: dict) -> dict:
        raw_from = str(params.get("from") or "").strip()
        if raw_from:
            peer = self._owned_peer(raw_from, "send as it")
            if peer is not None:
                return peer
        name = core.sanitize_header_text(str(params.get("sender_name") or raw_from or "cli"), "sender_name") or "cli"
        return {"peer_id": None, "name": name, "harness": "cli", "reg_token": None}

    def _mailbox_peer_id(self, params: dict, action: str) -> str:
        """Only a live peer's own process tree may touch its mailbox. A peer that left has no mailbox to open."""
        target = str(params.get("peer") or "").strip()
        if not target:
            raise core.AgentBusError("invalid_params", f"{action} requires peer")
        peer = self._owned_peer(target, f"{action} its mailbox")
        if peer is None:
            raise core.AgentBusError("peer_not_found", f"No live peer matches {target!r}; a peer that left has no mailbox")
        return peer["peer_id"]

    # --- actions ---

    def _do_status(self, _params: dict) -> dict:
        summary = self.store.status_summary()
        summary.update(
            daemon_pid=self.server.pid,
            started_at=self.server.started_at,
            uptime_seconds=round(time.time() - self.server.started_at, 2),
            runtime_dir=str(self.server.rdir),
            socket=str(core.socket_path(self.server.rdir)),
            db=str(core.db_path(self.server.rdir)),
            protocol_version=core.PROTOCOL_VERSION,
        )
        return summary

    def _do_shutdown(self, _params: dict) -> dict:
        threading.Thread(target=self.server.shutdown, daemon=True).start()
        return {"stopping": True, "daemon_pid": self.server.pid}

    def _do_register(self, params: dict) -> dict:
        harness = str(params.get("harness") or "").strip()
        if harness not in core.VALID_HARNESSES:
            raise core.AgentBusError("invalid_harness", f"Unsupported harness {harness!r}; expected one of {sorted(core.VALID_HARNESSES)}")
        session_id = core.sanitize_identifier(str(params.get("session_id") or ""), "session_id")
        cwd = core.sanitize_path(str(params.get("cwd") or "").strip(), "cwd")
        if not cwd or not os.path.isabs(cwd):
            raise core.AgentBusError("invalid_params", "register requires absolute cwd")
        secrets_raw = params.get("secrets")
        peer = self.store.register_peer(
            peer_id=core.sanitize_identifier(str(params.get("peer_id") or f"{harness}:{session_id}"), "peer_id"),
            name=core.derive_peer_name(explicit_name=params.get("name"), cwd=cwd, harness=harness, session_id=session_id),
            harness=harness,
            session_id=session_id,
            pid=_int_param(params.get("pid"), "pid"),
            cwd=cwd,
            endpoint_kind=str(params.get("endpoint_kind") or "mailbox_only").strip(),
            endpoint_ref=_opt_str(params.get("endpoint_ref")),
            secrets={str(k): str(v) for k, v in secrets_raw.items() if isinstance(v, str) and v} if isinstance(secrets_raw, dict) else None,
            owner_pids=self.owners,
            keep_agentapi_endpoint=bool(params.get("keep_agentapi_endpoint", False)),
        )
        return {"peer": public_peer(peer)}

    def _do_deregister(self, params: dict) -> dict:
        target = str(params.get("peer") or "").strip()
        if not target:
            raise core.AgentBusError("invalid_params", "deregister requires peer")
        peer = self._owned_peer(target, "deregister it")
        if peer is None:
            return {"removed": False, "peer_id": target}
        removed = self.store.deregister_peer_exact(peer["peer_id"], peer["pid"], peer["reg_token"])
        return {"removed": removed, "peer_id": peer["peer_id"], **({"name": peer["name"]} if removed else {})}

    def _do_heartbeat(self, params: dict) -> dict:
        target = str(params.get("peer") or "").strip()
        if not target:
            raise core.AgentBusError("invalid_params", "heartbeat requires peer")
        peer = self._owned_peer(target, "heartbeat it")
        if peer is None:
            raise core.AgentBusError("peer_not_found", f"No live peer matches {target!r}")
        new_pid = _int_param(params["pid"], "pid") if params.get("pid") is not None else None
        return {"peer": public_peer(self.store.heartbeat_peer(peer["peer_id"], new_pid=new_pid, owner_pids=self.owners))}

    def _do_peers(self, params: dict) -> dict:
        peers = [public_peer(p) for p in self.store.list_peers(harness=_opt_str(params.get("harness")))]
        return {"peers": peers, "count": len(peers)}

    def _do_send(self, params: dict) -> dict:
        target = str(params.get("to") or "").strip()
        if not target:
            raise core.AgentBusError("invalid_params", "send requires non-empty to")
        body = core.validate_body_text(params.get("body"))
        subject = core.sanitize_header_text(str(params.get("subject") or ""), "subject")
        raw_reply = params.get("reply_to")
        reply_to = core.sanitize_identifier(str(raw_reply), "reply_to") if raw_reply else None
        sender = self._sender(params)
        recipient = self.store.resolve_peer(target)
        receipt = self._persist_and_deliver(
            sender=sender, recipient=recipient, channel="direct", subject=subject, body=body,
            priority=str(params.get("priority") or "normal").strip(), reply_to=reply_to,
        )
        return {"receipt": receipt}

    def _do_broadcast(self, params: dict) -> dict:
        body = core.validate_body_text(params.get("body"))
        subject = core.sanitize_header_text(str(params.get("subject") or ""), "subject")
        priority = str(params.get("priority") or "normal").strip()
        sender = self._sender(params)
        include_self = bool(params.get("include_self", False))
        recipients = [
            p for p in self.store.list_peers(harness=_opt_str(params.get("harness")))
            if include_self or not sender["peer_id"] or p["peer_id"] != sender["peer_id"]
        ]
        if not recipients:
            return {"count": 0, "failed": 0, "receipts": []}
        deadline = time.monotonic() + core.BROADCAST_DEADLINE_S

        def deliver_one(rec: dict) -> dict:
            try:
                return self._persist_and_deliver(
                    sender=sender, recipient=rec, channel="broadcast", subject=subject, body=body,
                    priority=priority, reply_to=None, deadline=deadline,
                )
            except Exception as exc:  # one bad recipient must not abort the broadcast
                return {
                    "msg_id": None, "recipient_peer_id": rec["peer_id"], "recipient_name": rec["name"],
                    "recipient_harness": rec["harness"], "endpoint_kind": rec["endpoint_kind"], "status": "failed",
                    "detail": core.sanitize_detail(str(exc)), "persisted": False, "delivered_at": None,
                }

        with ThreadPoolExecutor(max_workers=min(core.MAX_BROADCAST_WORKERS, len(recipients))) as pool:
            receipts = list(pool.map(deliver_one, recipients))
        return {"count": len(receipts), "failed": sum(r["status"] == "failed" for r in receipts), "receipts": receipts}

    def _do_inbox(self, params: dict) -> dict:
        peer_id = self._mailbox_peer_id(params, "inbox")
        msgs, truncated = self.store.read_mailbox(
            peer_id=peer_id,
            unread_only=bool(params.get("unread_only", True)),
            undelivered_only=bool(params.get("undelivered_only", False)),
            limit=_int_param(params.get("limit", core.DEFAULT_INBOX_LIMIT), "limit"),
            ack=False,
        )
        return {"peer_id": peer_id, "count": len(msgs), "truncated": truncated, "messages": msgs}

    def _do_drain(self, params: dict) -> dict:
        peer_id = self._mailbox_peer_id(params, "drain")
        msgs, truncated = self.store.read_mailbox(
            peer_id=peer_id,
            unread_only=True,
            undelivered_only=bool(params.get("undelivered_only", False)),
            limit=_int_param(params.get("limit", core.DEFAULT_INBOX_LIMIT), "limit"),
            ack=bool(params.get("ack", True)),
        )
        return {"peer_id": peer_id, "count": len(msgs), "truncated": truncated, "messages": msgs}

    def _do_ack(self, params: dict) -> dict:
        peer_id = self._mailbox_peer_id(params, "ack")
        msg_ids = params.get("msg_ids") if isinstance(params.get("msg_ids"), list) else None
        acked = self.store.ack_messages(peer_id=peer_id, msg_ids=msg_ids, ack_all=bool(params.get("all", False)))
        return {"acked": acked, "peer_id": peer_id}

    # --- delivery ---

    def _persist_and_deliver(
        self,
        *,
        sender: dict,
        recipient: dict,
        channel: str,
        subject: str,
        body: str,
        priority: str,
        reply_to: str | None,
        deadline: float | None = None,
    ) -> dict:
        def receipt(msg: dict) -> dict:
            return {
                "msg_id": msg["msg_id"],
                "recipient_peer_id": recipient["peer_id"],
                "recipient_name": recipient["name"],
                "recipient_harness": recipient["harness"],
                "endpoint_kind": recipient["endpoint_kind"],
                "status": msg["delivery_status"],
                "detail": msg["delivery_detail"],
                "persisted": True,
                "delivered_at": msg["delivered_at"],
            }

        is_push = recipient["endpoint_kind"] != "mailbox_only"
        out_of_time = deadline is not None and deadline - time.monotonic() <= core.BROADCAST_MIN_REMAINING_S
        if out_of_time:
            status, detail = "failed", "broadcast deadline exceeded; message persisted in mailbox"
        elif is_push:
            status, detail = "delivering", "native push in flight"
        else:
            status, detail = "queued_mailbox", "queued for hook/MCP inbox drain"
        msg = self.store.insert_message(
            sender=sender, recipient=recipient, channel=channel, subject=subject, body=body,
            priority=priority, reply_to=reply_to, status=status, detail=detail,
        )
        if out_of_time or not is_push:
            return receipt(msg)
        if not core.is_pid_alive(recipient["pid"], recipient.get("pid_start_ticks")):
            msg = self.store.update_delivery(msg["msg_id"], "failed", "recipient exited before delivery; message kept in mailbox") or {
                **msg, "delivery_status": "failed", "delivery_detail": "recipient exited before delivery"}
            return receipt(msg)
        try:
            status, detail = deliver_to_peer(self.server.rdir, recipient, msg, self.server.bins, deadline=deadline)
        except Exception as exc:  # an adapter bug must not lose the already-persisted message
            status, detail = "failed", core.sanitize_detail(f"delivery adapter error: {exc}")
        delivered_at = time.time() if status == "delivered_push" else None
        # The recipient can leave during the push, which deletes its mailbox rows. Report what happened anyway.
        msg = self.store.update_delivery(msg["msg_id"], status, detail, delivered_at) or {
            **msg, "delivery_status": status, "delivery_detail": detail, "delivered_at": delivered_at}
        return receipt(msg)


def _write_pid_file(rdir: Path) -> Path:
    pid_file = rdir / "busd.pid"
    if pid_file.is_symlink():
        raise core.AgentBusError("unsafe_runtime_dir", f"Refusing symlink pid file: {pid_file}")
    fd, tmp_name = tempfile.mkstemp(prefix=".busd-pid-", dir=rdir)
    try:
        os.fchmod(fd, core.PRIVATE_FILE_MODE)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"pid": os.getpid(), "started_at": time.time()}) + "\n")
        os.replace(tmp_name, pid_file)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
    return pid_file


def run_daemon(rdir: Path, bins: AdapterBins) -> int:
    if not rdir.is_absolute():
        raise core.AgentBusError("invalid_runtime_dir", f"Runtime directory must be absolute: {rdir}")
    clean_env = core.build_minimal_env()
    os.environ.clear()
    os.environ.update(clean_env)
    rdir = core.ensure_private_dir(rdir)
    lock_fd = core.open_private_nofollow(rdir / "busd.lock", os.O_CREAT | os.O_RDWR)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(lock_fd)
        print(f"agent-busd: already running for {rdir}", file=sys.stderr)
        return 0
    store = server = None
    try:
        store = BusStore(rdir)
        server = BusServer(rdir, store, bins)
        pid_file = _write_pid_file(rdir)
    except Exception:
        if server is not None:
            server.server_close()
            core.socket_path(rdir).unlink(missing_ok=True)
        if store is not None:
            store.close()
        os.close(lock_fd)
        raise
    stop_event = threading.Event()

    def pruner() -> None:
        while not stop_event.wait(core.PRUNE_INTERVAL_S):
            try:
                store.prune_dead_peers()
                store.prune_old_messages()
            except Exception as exc:  # keep pruning on the next tick; sqlite may be briefly busy
                print(f"agent-busd: prune failed: {exc}", file=sys.stderr)

    threading.Thread(target=pruner, name="agent-bus-pruner", daemon=True).start()

    def on_signal(_signum: int, _frame: object) -> None:
        stop_event.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)
    try:
        server.serve_forever(poll_interval=SERVER_POLL_INTERVAL_S)
    finally:
        stop_event.set()
        server.server_close()
        store.close()
        core.socket_path(rdir).unlink(missing_ok=True)
        pid_file.unlink(missing_ok=True)
        os.close(lock_fd)
    return 0


def _resolve_bin(name: str) -> str:
    """Pin an adapter executable to an absolute path when the daemon starts, so a later PATH cannot change it."""
    return shutil.which(name) or name


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="agent-busd", description="Cross-harness agent-bus daemon")
    parser.add_argument("--runtime-dir", type=Path, help="Runtime directory (default: $XDG_RUNTIME_DIR/agent-bus)")
    parser.add_argument("--foreground", action="store_true", help="Accepted for service units; the daemon always runs in the foreground")
    parser.add_argument("--agy-bin", default="agy", help="agy executable used for push delivery")
    parser.add_argument("--muse-bin", default="muse", help="muse executable used for push delivery")
    parser.add_argument("--opencode-bin", default="opencode", help="opencode executable used for push delivery")
    args = parser.parse_args(argv)
    try:
        rdir = args.runtime_dir if args.runtime_dir is not None else core.runtime_dir()
        bins = AdapterBins(agy=_resolve_bin(args.agy_bin), muse=_resolve_bin(args.muse_bin), opencode=_resolve_bin(args.opencode_bin))
        return run_daemon(rdir, bins)
    except core.AgentBusError as exc:
        print(f"agent-busd: {exc.message}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
