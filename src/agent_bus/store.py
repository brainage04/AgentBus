"""SQLite WAL store: live peer roster and durable mailbox."""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from . import core

SCHEMA_VERSION = 1
SQLITE_CONNECT_TIMEOUT_S = 10.0
SQLITE_BUSY_TIMEOUT_MS = 5000

SCHEMA = """
CREATE TABLE peers (
    peer_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    harness TEXT NOT NULL,
    session_id TEXT NOT NULL,
    pid INTEGER NOT NULL,
    pid_start_ticks INTEGER,
    cwd TEXT NOT NULL,
    endpoint_kind TEXT NOT NULL,
    endpoint_ref TEXT,
    registered_at REAL NOT NULL,
    last_heartbeat REAL NOT NULL,
    reg_token TEXT NOT NULL
);
CREATE INDEX idx_peers_name ON peers (lower(name));
CREATE INDEX idx_peers_session ON peers (session_id);
CREATE TABLE messages (
    msg_id TEXT PRIMARY KEY,
    created_at REAL NOT NULL,
    sender_peer_id TEXT,
    sender_name TEXT NOT NULL,
    sender_harness TEXT NOT NULL,
    recipient_peer_id TEXT NOT NULL,
    recipient_name TEXT NOT NULL,
    recipient_harness TEXT NOT NULL,
    channel TEXT NOT NULL,
    subject TEXT NOT NULL,
    body TEXT NOT NULL,
    priority TEXT NOT NULL,
    reply_to TEXT,
    delivery_status TEXT NOT NULL,
    delivery_detail TEXT NOT NULL,
    delivered_at REAL,
    acked_at REAL,
    acked_by TEXT
);
CREATE INDEX idx_messages_recipient_unread ON messages (recipient_peer_id, acked_at, created_at);
CREATE INDEX idx_messages_created ON messages (created_at);
"""

PUBLIC_PEER_KEYS = (
    "peer_id", "name", "harness", "session_id", "pid", "cwd", "endpoint_kind", "registered_at", "last_heartbeat",
)


def public_peer(peer: dict) -> dict:
    """The fields of a peer that clients may see (never the registration token or endpoint secrets)."""
    return {k: peer[k] for k in PUBLIC_PEER_KEYS}


class BusStore:
    def __init__(self, rdir: Path):
        self.rdir = core.ensure_private_dir(rdir)
        self.db_file = core.db_path(self.rdir)
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{self.db_file}{suffix}")
            if p.is_symlink():
                raise core.AgentBusError("unsafe_runtime_dir", f"Refusing symlink database file: {p}")
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_file), check_same_thread=False, timeout=SQLITE_CONNECT_TIMEOUT_S)
        self._conn.row_factory = sqlite3.Row
        self._conn.create_function("unicode_lower", 1, str.lower, deterministic=True)
        os.chmod(self.db_file, core.PRIVATE_FILE_MODE)
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
            version = self._conn.execute("PRAGMA user_version").fetchone()[0]
            if version == 0 and self._conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'peers'").fetchone():
                self._conn.close()
                raise core.AgentBusError(
                    "incompatible_database",
                    f"{self.db_file} was created by a different agent-bus. Stop that daemon and delete the database file.",
                )
            if version == 0:
                self._conn.executescript(SCHEMA + f"PRAGMA user_version = {SCHEMA_VERSION};")
            elif version != SCHEMA_VERSION:
                self._conn.close()
                raise core.AgentBusError(
                    "incompatible_database",
                    f"{self.db_file} has schema version {version}, expected {SCHEMA_VERSION}. "
                    "Stop agent-busd and delete the database file.",
                )
            self._conn.execute(
                "UPDATE messages SET delivery_status = 'failed', "
                "delivery_detail = 'daemon restarted during in-flight delivery' WHERE delivery_status = 'delivering'"
            )
            self._conn.commit()
            for suffix in ("", "-wal", "-shm"):
                p = Path(f"{self.db_file}{suffix}")
                if p.exists() and not p.is_symlink():
                    os.chmod(p, core.PRIVATE_FILE_MODE)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # --- rows ---

    @staticmethod
    def _peer(row: sqlite3.Row) -> dict:
        return {k: row[k] for k in row.keys()}

    _msg = _peer

    def _drop_mailbox(self, peer_id: str) -> None:
        """Delete the mail addressed to a peer that left. Nobody can read it, and a new owner of the same ID must not."""
        self._conn.execute("DELETE FROM messages WHERE recipient_peer_id = ?", (peer_id,))

    def prune_dead_peers(self) -> list[str]:
        with self._lock:
            rows = self._conn.execute("SELECT peer_id, pid, pid_start_ticks FROM peers").fetchall()
            dead = [r["peer_id"] for r in rows if not core.is_pid_alive(r["pid"], r["pid_start_ticks"])]
            if dead:
                self._conn.executemany("DELETE FROM peers WHERE peer_id = ?", [(p,) for p in dead])
                for peer_id in dead:
                    self._drop_mailbox(peer_id)
                self._conn.commit()
                for peer_id in dead:
                    core.delete_peer_secrets(self.rdir, peer_id)
            return dead

    def prune_old_messages(self) -> int:
        now = time.time()
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM messages WHERE created_at < ? OR (acked_at IS NOT NULL AND acked_at < ?)",
                (now - core.MESSAGE_RETENTION_S, now - core.ACKED_MESSAGE_RETENTION_S),
            )
            self._conn.commit()
            return cur.rowcount

    # --- peers ---

    def register_peer(
        self,
        *,
        peer_id: str,
        name: str,
        harness: str,
        session_id: str,
        pid: int,
        cwd: str,
        endpoint_kind: str,
        endpoint_ref: str | None,
        secrets: dict[str, str] | None,
        owner_pids: set[int],
        keep_agentapi_endpoint: bool = False,
    ) -> dict:
        """Insert or refresh a peer. `owner_pids` are the caller's process-tree PIDs: only the owner of a live
        registration may overwrite it."""
        if harness not in core.VALID_HARNESSES:
            raise core.AgentBusError("invalid_harness", f"Unsupported harness {harness!r}; expected one of {sorted(core.VALID_HARNESSES)}")
        allowed = core.HARNESS_ENDPOINT_ALLOWLIST[harness]
        if endpoint_kind not in allowed:
            raise core.AgentBusError(
                "invalid_endpoint_kind",
                f"Harness {harness!r} does not allow endpoint_kind {endpoint_kind!r}; allowed: {sorted(allowed)}",
            )
        validated_ref = core.validate_endpoint(endpoint_kind, endpoint_ref, self.rdir)
        if pid <= 0 or not core.is_pid_alive(pid):
            raise core.AgentBusError("invalid_pid", f"Cannot register dead or invalid PID {pid}")
        if pid not in owner_pids:
            raise core.AgentBusError("unauthorized_peer", f"PID {pid} is not the caller or one of its ancestors")
        start_ticks = core.proc_start_ticks(pid)
        required = {"agy_agentapi": "csrf_token", "omp_socket": "push_token"}.get(endpoint_kind)
        if required:
            if not secrets or not secrets.get(required):
                raise core.AgentBusError("missing_push_secret", f"{endpoint_kind} requires the {required} secret")
            extra = set(secrets) - {required}
            if extra:
                raise core.AgentBusError("invalid_secrets", f"Disallowed secret keys for {endpoint_kind}: {sorted(extra)}")
            filtered: dict[str, str] | None = {required: secrets[required]}
        elif secrets:
            raise core.AgentBusError("invalid_secrets", f"endpoint_kind {endpoint_kind!r} does not accept secrets")
        else:
            filtered = None
        reg_token = uuid.uuid4().hex
        now = time.time()
        with self._lock:
            self.prune_dead_peers()
            existing = self._conn.execute("SELECT * FROM peers WHERE peer_id = ?", (peer_id,)).fetchone()
            if existing is not None and existing["pid"] not in owner_pids:
                raise core.AgentBusError("unauthorized_peer", f"Peer {peer_id!r} is registered by another process")
            if (
                keep_agentapi_endpoint
                and endpoint_kind == "mailbox_only"
                and existing is not None
                and harness == "agy"
                and existing["session_id"] == session_id
                and existing["pid"] == pid
                and existing["pid_start_ticks"] == start_ticks
                and existing["endpoint_kind"] == "agy_agentapi"
            ):
                kept = core.read_peer_secrets(self.rdir, peer_id)
                if kept.get("csrf_token") and kept.get("reg_token") == existing["reg_token"]:
                    endpoint_kind, validated_ref, filtered = "agy_agentapi", existing["endpoint_ref"], {"csrf_token": kept["csrf_token"]}
            self._refuse_identity_clash(peer_id, name, session_id)
            previous_secrets = core.read_peer_secrets(self.rdir, peer_id) if existing is not None else {}
            core.write_peer_secrets(self.rdir, peer_id, {**filtered, "reg_token": reg_token} if filtered else None)
            try:
                self._conn.execute(
                    """
                    INSERT INTO peers (peer_id, name, harness, session_id, pid, pid_start_ticks, cwd,
                        endpoint_kind, endpoint_ref, registered_at, last_heartbeat, reg_token)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(peer_id) DO UPDATE SET
                        name = excluded.name, harness = excluded.harness, session_id = excluded.session_id,
                        pid = excluded.pid, pid_start_ticks = excluded.pid_start_ticks, cwd = excluded.cwd,
                        endpoint_kind = excluded.endpoint_kind, endpoint_ref = excluded.endpoint_ref,
                        last_heartbeat = excluded.last_heartbeat, reg_token = excluded.reg_token
                    """,
                    (peer_id, name, harness, session_id, pid, start_ticks, cwd, endpoint_kind, validated_ref,
                     existing["registered_at"] if existing is not None else now, now, reg_token),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                core.write_peer_secrets(self.rdir, peer_id, previous_secrets or None)
                raise
            return self._peer(self._conn.execute("SELECT * FROM peers WHERE peer_id = ?", (peer_id,)).fetchone())

    def _refuse_identity_clash(self, peer_id: str, name: str, session_id: str) -> None:
        """Peer ID, session ID and name are three ways to address a peer. A value of one kind must not equal a value
        of another kind on a different live peer, or the new peer would capture mail meant for the other one.
        Equal values of the same kind stay allowed: they make addressing ambiguous, which fails safe."""
        mine = {"peer ID": peer_id.lower(), "name": name.lower(), "session ID": session_id.lower()}
        for other in self._conn.execute("SELECT peer_id, name, session_id FROM peers WHERE peer_id != ?", (peer_id,)):
            theirs = {"peer ID": other["peer_id"].lower(), "name": other["name"].lower(), "session ID": other["session_id"].lower()}
            for my_kind, my_value in mine.items():
                for their_kind, their_value in theirs.items():
                    if my_kind != their_kind and my_value == their_value:
                        raise core.AgentBusError(
                            "identity_conflict",
                            f"Your {my_kind} {my_value!r} equals the {their_kind} of live peer {other['peer_id']!r}",
                        )

    def deregister_peer(self, peer_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM peers WHERE peer_id = ?", (peer_id,))
            if cur.rowcount:
                self._drop_mailbox(peer_id)
            self._conn.commit()
            core.delete_peer_secrets(self.rdir, peer_id)
            return cur.rowcount > 0

    def deregister_peer_exact(self, peer_id: str, pid: int, reg_token: str) -> bool:
        """Delete only if the registration is still the one the caller saw."""
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM peers WHERE peer_id = ? AND pid = ? AND reg_token = ?", (peer_id, pid, reg_token)
            )
            if cur.rowcount:
                self._drop_mailbox(peer_id)
            self._conn.commit()
            if cur.rowcount:
                core.delete_peer_secrets(self.rdir, peer_id)
            return cur.rowcount > 0

    def heartbeat_peer(self, peer_id: str, *, new_pid: int | None, owner_pids: set[int]) -> dict:
        with self._lock:
            self.prune_dead_peers()
            row = self._conn.execute("SELECT * FROM peers WHERE peer_id = ?", (peer_id,)).fetchone()
            if row is None:
                raise core.AgentBusError("peer_not_found", f"Peer {peer_id!r} registration expired")
            pid, ticks = row["pid"], row["pid_start_ticks"]
            if new_pid is not None and new_pid != pid:
                if not core.is_pid_alive(new_pid) or new_pid not in owner_pids:
                    raise core.AgentBusError("invalid_pid", f"Heartbeat PID {new_pid} is not a live caller ancestor")
                pid, ticks = new_pid, core.proc_start_ticks(new_pid)
            self._conn.execute(
                "UPDATE peers SET last_heartbeat = ?, pid = ?, pid_start_ticks = ? WHERE peer_id = ?",
                (time.time(), pid, ticks, peer_id),
            )
            self._conn.commit()
            return self._peer(self._conn.execute("SELECT * FROM peers WHERE peer_id = ?", (peer_id,)).fetchone())

    def list_peers(self, *, harness: str | None = None) -> list[dict]:
        with self._lock:
            self.prune_dead_peers()
            where, params = ("WHERE harness = ? ", (harness,)) if harness else ("", ())
            rows = self._conn.execute(f"SELECT * FROM peers {where}ORDER BY name, peer_id", params).fetchall()
            return [self._peer(r) for r in rows]

    def find_peer(self, target: str, *, prune: bool = True) -> dict | None:
        """Resolve by exact peer_id, then unique session_id, then unique case-insensitive name."""
        with self._lock:
            if prune:
                self.prune_dead_peers()
            key = target.strip()
            if not key:
                return None
            row = self._conn.execute("SELECT * FROM peers WHERE peer_id = ?", (key,)).fetchone()
            if row is not None:
                return self._peer(row)
            for label, sql, value in (("session_id", "session_id = ?", key), ("name", "unicode_lower(name) = ?", key.lower())):
                rows = self._conn.execute(f"SELECT * FROM peers WHERE {sql}", (value,)).fetchall()
                if len(rows) == 1:
                    return self._peer(rows[0])
                if len(rows) > 1:
                    ids = [r["peer_id"] for r in rows]
                    raise core.AgentBusError(
                        "ambiguous_peer",
                        f"Target {target!r} matches several live peers by {label}: {', '.join(ids)}. Address by peer_id.",
                        {"candidate_ids": ids},
                    )
            return None

    def resolve_peer(self, target: str) -> dict:
        with self._lock:
            peer = self.find_peer(target)
            if peer is not None:
                return peer
            live = ", ".join(f"{p['name']} ({p['peer_id']})" for p in self.list_peers()) or "none"
        raise core.AgentBusError("peer_not_found", f"No live peer matches {target!r}. Online peers: {live}")

    # --- messages ---

    def insert_message(
        self,
        *,
        sender: dict,
        recipient: dict,
        channel: str,
        subject: str,
        body: str,
        priority: str,
        reply_to: str | None,
        status: str,
        detail: str,
    ) -> dict:
        """Persist a message. Fails when a registered sender or the recipient re-registered since resolution."""
        if priority not in core.VALID_PRIORITIES:
            raise core.AgentBusError("invalid_priority", f"Unsupported priority {priority!r}; expected normal or urgent")
        msg_id = str(uuid.uuid4())
        with self._lock:
            for who, label in ((sender, "Sender"), (recipient, "Recipient")):
                if who.get("reg_token"):
                    row = self._conn.execute("SELECT reg_token FROM peers WHERE peer_id = ?", (who["peer_id"],)).fetchone()
                    if row is None or row["reg_token"] != who["reg_token"]:
                        raise core.AgentBusError("registration_changed", f"{label} registration changed during send; retry")
            self._conn.execute(
                """
                INSERT INTO messages (msg_id, created_at, sender_peer_id, sender_name, sender_harness,
                    recipient_peer_id, recipient_name, recipient_harness, channel, subject, body, priority,
                    reply_to, delivery_status, delivery_detail)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (msg_id, time.time(), sender["peer_id"], sender["name"], sender["harness"],
                 recipient["peer_id"], recipient["name"], recipient["harness"], channel, subject, body,
                 priority, reply_to, status, detail),
            )
            self._conn.commit()
            return self._msg(self._conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone())

    def update_delivery(self, msg_id: str, status: str, detail: str, delivered_at: float | None = None) -> dict | None:
        """Record the delivery outcome. None when the recipient left meanwhile and its mailbox is gone."""
        with self._lock:
            self._conn.execute(
                "UPDATE messages SET delivery_status = ?, delivery_detail = ?, delivered_at = ? WHERE msg_id = ?",
                (status, detail, delivered_at, msg_id),
            )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
            return self._msg(row) if row is not None else None

    @staticmethod
    def _cap_by_bytes(items: list[dict]) -> tuple[list[dict], bool]:
        kept: list[dict] = []
        used = 0
        for item in items:
            size = len(json.dumps(item, ensure_ascii=False).encode("utf-8")) + 4
            if used + size > core.MAX_INBOX_RESPONSE_BYTES:
                return kept, True
            kept.append(item)
            used += size
        return kept, False

    def read_mailbox(
        self,
        *,
        peer_id: str,
        unread_only: bool,
        undelivered_only: bool,
        limit: int,
        ack: bool,
    ) -> tuple[list[dict], bool]:
        """Select (and with `ack` atomically acknowledge) a peer's messages, oldest unread first."""
        clamped = max(1, min(int(limit), core.MAX_INBOX_LIMIT))
        clauses = ["recipient_peer_id = ?"]
        if unread_only:
            clauses.append("acked_at IS NULL")
        if undelivered_only:
            clauses.append("delivery_status IN ('queued_mailbox', 'failed')")
        order = "ASC" if unread_only else "DESC"
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM messages WHERE {' AND '.join(clauses)} ORDER BY created_at {order} LIMIT ?",
                (peer_id, clamped + 1),
            ).fetchall()
            more = len(rows) > clamped
            if more:
                rows.pop()
            msgs, truncated = self._cap_by_bytes([self._msg(r) for r in rows])
            if ack:
                now = time.time()
                updates = []
                for m in msgs:
                    if m["acked_at"] is None:
                        m["acked_at"], m["acked_by"] = now, peer_id
                        updates.append((now, peer_id, m["msg_id"]))
                if updates:
                    self._conn.executemany(
                        "UPDATE messages SET acked_at = ?, acked_by = ? WHERE msg_id = ? AND acked_at IS NULL",
                        updates,
                    )
                    self._conn.commit()
            return msgs, more or truncated

    def ack_messages(self, *, peer_id: str, msg_ids: list[str] | None, ack_all: bool) -> int:
        now = time.time()
        with self._lock:
            if ack_all:
                cur = self._conn.execute(
                    "UPDATE messages SET acked_at = ?, acked_by = ? WHERE recipient_peer_id = ? AND acked_at IS NULL",
                    (now, peer_id, peer_id),
                )
                self._conn.commit()
                return cur.rowcount
            ids = [m.strip() for m in (msg_ids or ()) if isinstance(m, str) and m.strip()]
            if not ids:
                raise core.AgentBusError("missing_msg_ids", "Provide one or more message IDs or pass all=true")
            count = 0
            for mid in ids:
                count += self._conn.execute(
                    "UPDATE messages SET acked_at = ?, acked_by = ? WHERE msg_id = ? AND recipient_peer_id = ? AND acked_at IS NULL",
                    (now, peer_id, mid, peer_id),
                ).rowcount
            self._conn.commit()
            return count

    def status_summary(self) -> dict:
        evicted = self.prune_dead_peers()
        with self._lock:
            return {
                "peers_online": self._conn.execute("SELECT COUNT(*) FROM peers").fetchone()[0],
                "peers_by_harness": {
                    r["harness"]: r["cnt"]
                    for r in self._conn.execute("SELECT harness, COUNT(*) AS cnt FROM peers GROUP BY harness")
                },
                "evicted_dead_peers": len(evicted),
                "messages_total": self._conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0],
                "messages_unread": self._conn.execute("SELECT COUNT(*) FROM messages WHERE acked_at IS NULL").fetchone()[0],
            }
