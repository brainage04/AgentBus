"""Native push delivery to a peer's harness. A failed push never loses the message: it stays in the mailbox."""
from __future__ import annotations

import json
import os
import socket
import stat
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path

from . import core

MUSE_HEADLESS_REFUSAL = "target_surface_excluded"
SOCKET_RECV_CHUNK = 4096


@dataclass(frozen=True)
class AdapterBins:
    """Executables the daemon runs to push into `agy`, `muse` and `opencode` sessions (resolved through PATH)."""

    agy: str | None = None
    muse: str | None = None
    opencode: str | None = None


def _failed_deadline() -> tuple[str, str]:
    return "failed", "broadcast deadline exceeded; message persisted in mailbox"


def _run(cmd: list[str], env: dict[str, str], timeout: float, stdin: str | None = None):
    return subprocess.run(cmd, env=env, input=stdin, capture_output=True, text=True, timeout=timeout, check=False)


def _deliver_agy(rdir: Path, recipient: dict, msg: dict, formatted: str, bins: AdapterBins, timeout: float) -> tuple[str, str]:
    if bins.agy is None:
        return "failed", "agy executable unavailable at daemon startup"
    try:
        secrets = core.read_peer_secrets(rdir, recipient["peer_id"])
    except core.AgentBusError as exc:
        return "failed", core.sanitize_detail(exc.message)
    ls_addr = (recipient.get("endpoint_ref") or "").strip()
    csrf = secrets.get("csrf_token", "")
    if not ls_addr or not core.LOCAL_LS_ADDR_RE.match(ls_addr) or not csrf:
        return "failed", "missing validated agy LS address or CSRF token; message persisted in mailbox"
    if not recipient.get("reg_token") or secrets.get("reg_token") != recipient["reg_token"]:
        return "failed", "agy push secret registration token mismatch; message persisted in mailbox"
    title = f"agent-bus from {msg['sender_name']}"
    if msg.get("subject"):
        title = f"{title}: {msg['subject']}"
    env = core.build_minimal_env(
        None, allowlist=core.ADAPTER_ENV_ALLOWLIST,
        extra={"ANTIGRAVITY_LS_ADDRESS": ls_addr, "ANTIGRAVITY_CSRF_TOKEN": csrf},
    )
    try:
        proc = _run([bins.agy, "agentapi", "send-message", f"--title={title}", recipient["session_id"], formatted], env, timeout)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return "failed", core.sanitize_detail(f"agy agentapi exec failed: {exc}", secrets)
    parsed_err = None
    if proc.stdout.strip():
        try:
            parsed = json.loads(proc.stdout)
            if isinstance(parsed, dict) and parsed.get("error"):
                parsed_err = str(parsed["error"])
        except json.JSONDecodeError:
            pass
    if proc.returncode != 0 or parsed_err:
        reason = parsed_err or proc.stderr.strip() or proc.stdout.strip() or f"exit status {proc.returncode}"
        return "failed", core.sanitize_detail(f"agy agentapi send-message failed: {reason}", secrets)
    return "delivered_push", "pushed via agy agentapi send-message"


def _deliver_omp(rdir: Path, recipient: dict, msg: dict, formatted: str, deadline: float | None) -> tuple[str, str]:
    now = time.monotonic()
    omp_deadline = min(deadline, now + core.OMP_DELIVERY_TIMEOUT_S) if deadline is not None else now + core.OMP_DELIVERY_TIMEOUT_S
    if omp_deadline - now <= core.BROADCAST_MIN_REMAINING_S:
        return _failed_deadline()
    try:
        secrets = core.read_peer_secrets(rdir, recipient["peer_id"])
    except core.AgentBusError as exc:
        return "failed", core.sanitize_detail(exc.message)
    push_token = secrets.get("push_token", "")
    if not push_token:
        return "failed", "missing omp push_token; message persisted in mailbox"
    if not recipient.get("reg_token") or secrets.get("reg_token") != recipient["reg_token"]:
        return "failed", "omp push secret registration token mismatch; message persisted in mailbox"
    sock_ref = (recipient.get("endpoint_ref") or "").strip()
    if not sock_ref:
        return "failed", "missing omp extension socket path; message persisted in mailbox"
    sock_file = Path(sock_ref)
    if not sock_file.exists() or sock_file.is_symlink():
        return "failed", f"omp extension socket unavailable: {sock_ref}"
    st = sock_file.lstat()
    if st.st_uid != os.getuid() or not stat.S_ISSOCK(st.st_mode):
        return "failed", f"omp extension socket owner/type invalid: {sock_ref}"
    payload = json.dumps({"type": "deliver", "push_token": push_token, "message": msg, "formatted": formatted}, ensure_ascii=False) + "\n"
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(max(omp_deadline - time.monotonic(), 0.001))
            sock.connect(sock_ref)
            peer_pid, uid = core.peer_creds_of_socket(sock)
            if uid is not None and uid != os.getuid():
                return "failed", "omp socket peer UID mismatch"
            expected_pid = recipient.get("pid")
            if expected_pid and peer_pid != expected_pid:
                return "failed", "omp socket listener PID mismatch; refusing push"
            sock.sendall(payload.encode("utf-8"))
            chunks: list[bytes] = []
            total = 0
            while True:
                rem = omp_deadline - time.monotonic()
                if rem <= 0.0:
                    return "failed", "omp socket delivery deadline exceeded"
                sock.settimeout(rem)
                chunk = sock.recv(SOCKET_RECV_CHUNK)
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if b"\n" in chunk or total > core.MAX_FRAME_BYTES:
                    break
        raw = b"".join(chunks).decode("utf-8", errors="replace").strip()
        ack = json.loads(raw) if raw else {}
        if isinstance(ack, dict) and ack.get("ok") is True:
            return "delivered_push", f"pushed via omp extension socket ({ack.get('delivery', 'followUp')})"
        err = ack.get("error") if isinstance(ack, dict) else raw
        return "failed", core.sanitize_detail(f"omp extension rejected delivery: {err or 'no ack'}", secrets)
    except (OSError, json.JSONDecodeError) as exc:
        return "failed", core.sanitize_detail(f"omp socket delivery failed: {exc}", secrets)


def _deliver_muse(recipient: dict, formatted: str, bins: AdapterBins, timeout: float) -> tuple[str, str]:
    if bins.muse is None:
        return "failed", "muse executable unavailable at daemon startup"
    env = core.build_minimal_env(None, allowlist=core.ADAPTER_ENV_ALLOWLIST)
    try:
        proc = _run([bins.muse, "session-message", "send", "--target", recipient["session_id"]], env, timeout, stdin=formatted)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return "failed", core.sanitize_detail(f"muse session-message exec failed: {exc}")
    if proc.returncode != 0:
        reason = proc.stderr.strip() or proc.stdout.strip() or f"exit status {proc.returncode}"
        if MUSE_HEADLESS_REFUSAL in reason:
            return "queued_mailbox", "muse session does not accept pushes (headless); queued for inbox"
        return "failed", core.sanitize_detail(f"muse session-message send failed: {reason}")
    return "delivered_push", "pushed via muse session-message send"


def _deliver_opencode(recipient: dict, formatted: str, bins: AdapterBins, timeout: float) -> tuple[str, str]:
    if bins.opencode is None:
        return "failed", "opencode executable unavailable at daemon startup"
    server_url = (recipient.get("endpoint_ref") or "").strip()
    if server_url and not core.LOCAL_HTTP_URL_RE.match(server_url):
        return "failed", "invalid non-loopback opencode server URL; message persisted in mailbox"
    cmd = [bins.opencode, "api"]
    if server_url:
        cmd += ["--server", server_url]
    cmd += ["session.prompt", "--param", f"sessionID={recipient['session_id']}", "--data", json.dumps({"text": formatted}, ensure_ascii=False)]
    env = core.build_minimal_env(None, allowlist=core.ADAPTER_ENV_ALLOWLIST)
    try:
        proc = _run(cmd, env, timeout)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        return "failed", core.sanitize_detail(f"opencode api exec failed: {exc}")
    if proc.returncode != 0:
        reason = proc.stderr.strip() or proc.stdout.strip() or f"exit status {proc.returncode}"
        return "failed", core.sanitize_detail(f"opencode api session.prompt failed: {reason}")
    return "delivered_push", "pushed via opencode api session.prompt"


def deliver_to_peer(
    rdir: Path,
    recipient: dict,
    msg: dict,
    bins: AdapterBins,
    *,
    deadline: float | None = None,
) -> tuple[str, str]:
    """Push `msg` to the recipient's harness. Returns (status, detail); never types into a terminal."""
    kind = recipient["endpoint_kind"]
    if kind == "mailbox_only":
        return "queued_mailbox", "queued for hook/MCP inbox drain"
    formatted = core.format_bus_message(msg)
    if kind == "omp_socket":
        return _deliver_omp(rdir, recipient, msg, formatted, deadline)
    budget = core.DELIVERY_TIMEOUT_S
    if deadline is not None:
        rem = deadline - time.monotonic()
        budget = 0.0 if rem < core.MIN_DELIVERY_TIMEOUT_S else min(budget, rem)
    if budget <= 0.0:
        return _failed_deadline()
    if kind == "agy_agentapi":
        return _deliver_agy(rdir, recipient, msg, formatted, bins, budget)
    if kind == "muse_cli":
        return _deliver_muse(recipient, formatted, bins, budget)
    if kind == "opencode_api":
        return _deliver_opencode(recipient, formatted, bins, budget)
    return "failed", f"unknown endpoint_kind: {kind}"
