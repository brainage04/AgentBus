"""Antigravity (`agy`) hook: registers each interactive root conversation on the bus and injects waiting messages.

Configure it for the `SessionStart` and `PreInvocation` hook events (`agent-bus install agy` does this). It always
prints `{}` on failure so a bus problem never breaks an agy turn.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

from . import core

HEARTBEAT_INTERVAL_S = 60
CLI_TIMEOUT_S = 4
DB_CONNECT_TIMEOUT_S = 0.5
HEADLESS_FLAGS = frozenset({"-p", "--print", "--prompt"})
AGY_COMMS = frozenset({"agy", "antigravity"})
SUMMARIES_DB = Path(".gemini/antigravity-cli/conversation_summaries.db")


def _bus_command() -> list[str]:
    return [sys.executable, "-m", "agent_bus.cli"]


def _state_dir() -> Path:
    raw = os.environ.get("XDG_STATE_HOME", "").strip()
    base = raw if raw and os.path.isabs(raw) else str(Path.home() / ".local/state")
    return Path(base) / "agent-bus"


def _is_agy_comm(pid: int) -> bool:
    comm = core.proc_comm(pid).lower()
    return comm in AGY_COMMS or comm.startswith("language_server")


def find_agy_pid() -> int:
    """The long-lived `agy` (or language server) ancestor of this hook, else the hook's parent."""
    override = os.environ.get("AGENT_BUS_HOOK_PID", "").strip()
    if override.isdigit():
        return int(override)
    for pid in core.ancestor_chain(os.getppid()):
        if _is_agy_comm(pid):
            return pid
    return os.getppid()


def is_headless() -> bool:
    """True for `agy -p ...`: a one-shot run whose conversation is not a peer."""
    for pid in core.ancestor_chain(os.getppid()):
        if core.proc_comm(pid).lower() in AGY_COMMS:
            try:
                argv = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
            except OSError:
                return False
            return any(a.decode("utf-8", "replace") in HEADLESS_FLAGS or a.startswith((b"--prompt=", b"--print=")) for a in argv[1:])
    return False


def _db_state(conv_id: str, *, require_row: bool) -> str:
    """'subagent', 'root' or 'unknown' from agy's conversation database."""
    db = Path(os.environ.get("AGY_CONVERSATION_SUMMARIES_DB") or Path.home() / SUMMARIES_DB)
    if not db.is_file():
        return "unknown" if require_row else "root"
    try:
        con = sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro", uri=True, timeout=DB_CONNECT_TIMEOUT_S)
    except (OSError, sqlite3.Error):
        return "unknown"
    try:
        if con.execute("SELECT 1 FROM conversation_parents WHERE conversation_id = ? LIMIT 1", (conv_id,)).fetchone():
            return "subagent"
        row = con.execute(
            "SELECT parent_conversation_id, nesting_depth FROM conversation_summaries WHERE conversation_id = ? LIMIT 1",
            (conv_id,),
        ).fetchone()
        if row is None:
            return "unknown" if require_row else "root"
        parent_id, depth = row
        if parent_id:
            return "subagent"
        try:
            return "subagent" if int(depth or 0) > 0 else "root"
        except (TypeError, ValueError):
            return "unknown"
    except sqlite3.Error:
        return "unknown"
    finally:
        con.close()


def is_confirmed_root(conv_id: str) -> bool:
    """True only when agy's database has this conversation and it has no parent. Subagents never become peers."""
    meta_raw = os.environ.get("ANTIGRAVITY_SOURCE_METADATA")
    if meta_raw:
        try:
            root = json.loads(meta_raw).get("rootConversationId")
        except (ValueError, AttributeError):
            root = None
        if isinstance(root, str) and root and root != conv_id:
            return False
    return _db_state(conv_id, require_row=True) == "root"


def _run_bus(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run([*_bus_command(), *args], capture_output=True, text=True, timeout=CLI_TIMEOUT_S, check=False)


def _register(conv_id: str, cwd: str) -> bool:
    has_ls_credentials = bool(os.environ.get("ANTIGRAVITY_LS_ADDRESS") and os.environ.get("ANTIGRAVITY_CSRF_TOKEN"))
    cmd = ["register", "--peer-id", f"agy:{conv_id}", "--harness", "agy", "--session-id", conv_id,
           "--pid", str(find_agy_pid()), "--cwd", cwd, "--json",
           "--endpoint-kind", "agy_agentapi" if has_ls_credentials else "mailbox_only"]
    if not has_ls_credentials:
        # Hooks carry no LS credentials (docs/harnesses.md, Antigravity). Keep the agy_agentapi endpoint that an earlier
        # `agent-bus register`, run by the agent as a command, created instead of downgrading it to a mailbox.
        cmd.append("--keep-agentapi-endpoint")
    return _run_bus(*cmd).returncode == 0


def _drain_undelivered(conv_id: str) -> dict:
    proc = _run_bus("drain-hook", "--harness", "agy", "--peer", f"agy:{conv_id}", "--undelivered-only", "--ack")
    if proc.returncode != 0 or not proc.stdout.strip():
        return {}
    try:
        parsed = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _stamp_is_fresh(stamp: Path, now: float) -> bool:
    try:
        return not stamp.is_symlink() and now - stamp.lstat().st_mtime < HEARTBEAT_INTERVAL_S
    except FileNotFoundError:
        return False


def _touch_stamp(stamp: Path) -> None:
    stamp.parent.mkdir(parents=True, exist_ok=True, mode=core.PRIVATE_DIR_MODE)
    if stamp.is_symlink():
        return
    try:
        fd = os.open(str(stamp), os.O_CREAT | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), core.PRIVATE_FILE_MODE)
    except OSError:
        return
    try:
        os.utime(fd, None)
    finally:
        os.close(fd)


def handle(event: str, payload: dict) -> dict:
    conv_id = str(payload.get("conversationId") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    if not conv_id or is_headless() or not is_confirmed_root(conv_id):
        return {}
    workspace_paths = [str(p) for p in (payload.get("workspacePaths") or ()) if isinstance(p, str)]
    cwd = str(payload.get("cwd") or (workspace_paths[0] if workspace_paths else os.getcwd()))
    safe_conv = re.sub(r"[^\w-]", "_", conv_id)
    stamp = _state_dir() / f"hook-{safe_conv}"
    now = time.time()
    if event == "SessionStart" or not _stamp_is_fresh(stamp, now):
        if _register(conv_id, cwd):
            _touch_stamp(stamp)
    if event != "SessionStart" and payload.get("invocationNum", 0) == 0:
        return _drain_undelivered(conv_id)
    return {}


def main() -> None:
    try:
        payload = json.load(sys.stdin)
        event = sys.argv[1] if len(sys.argv) > 1 else str(payload.get("hookEventName") or "")
        result = handle(event, payload) if isinstance(payload, dict) else {}
    except Exception as exc:  # a hook must fail open so a bus error never breaks an agy turn
        print(f"agent-bus agy hook: {exc}", file=sys.stderr)
        result = {}
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
