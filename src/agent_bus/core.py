"""Shared constants, validation, process inspection, runtime-directory handling and the RPC client."""
from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import time
import unicodedata
from pathlib import Path

PROTOCOL_VERSION = 1
MAX_FRAME_BYTES = 1024 * 1024
MAX_INBOX_RESPONSE_BYTES = MAX_FRAME_BYTES - 16_384
MAX_BODY_BYTES = 64 * 1024
MAX_HEADER_CHARS = 200
MAX_PATH_CHARS = 4096
MAX_NAME_DIR_CHARS = 64
MAX_ID_CHARS = 128
SOCKET_TIMEOUT_S = 20.0
BROADCAST_DEADLINE_S = 16.0
BROADCAST_MIN_REMAINING_S = 0.2
MIN_DELIVERY_TIMEOUT_S = 0.5
DAEMON_START_TIMEOUT_S = 20.0
DAEMON_POLL_INTERVAL_S = 0.05
CONNECT_RETRY_ATTEMPTS = 6
CONNECT_RETRY_BASE_S = 0.02
DELIVERY_TIMEOUT_S = 15.0
OMP_DELIVERY_TIMEOUT_S = 5.0
PRUNE_INTERVAL_S = 15.0
ACKED_MESSAGE_RETENTION_S = 7 * 24 * 3600
MESSAGE_RETENTION_S = 30 * 24 * 3600
DEFAULT_INBOX_LIMIT = 50
MAX_INBOX_LIMIT = 500
MAX_BROADCAST_WORKERS = 8
MAX_ANCESTOR_DEPTH = 16
PRIVATE_DIR_MODE = 0o700
PRIVATE_FILE_MODE = 0o600
MAX_SOCKET_PATH_BYTES = 107
OMP_SOCKET_HASH_CHARS = 16
MIN_SECRET_REDACT_CHARS = 4
MAX_DETAIL_CHARS = 500

VALID_HARNESSES = frozenset({"agy", "omp", "muse", "opencode", "claude", "devin", "cli"})
VALID_PRIORITIES = frozenset({"normal", "urgent"})
VALID_ENDPOINT_KINDS = frozenset({"agy_agentapi", "omp_socket", "muse_cli", "opencode_api", "mailbox_only"})
HARNESS_ENDPOINT_ALLOWLIST: dict[str, frozenset[str]] = {
    "agy": frozenset({"agy_agentapi", "mailbox_only"}),
    "omp": frozenset({"omp_socket", "mailbox_only"}),
    "muse": frozenset({"muse_cli", "mailbox_only"}),
    "opencode": frozenset({"opencode_api", "mailbox_only"}),
    "claude": frozenset({"mailbox_only"}),
    "devin": frozenset({"mailbox_only"}),
    "cli": frozenset({"mailbox_only"}),
}
SELF_REGISTERING_HARNESSES = ("agy", "omp")
SESSION_ENV_KEYS = (
    ("agy", "ANTIGRAVITY_CONVERSATION_ID"),
    ("omp", "PI_SESSION_ID"),
    ("muse", "MUSE_SESSION_ID"),
    ("opencode", "OPENCODE_SESSION_ID"),
    ("claude", "CLAUDE_CODE_SESSION_ID"),
    ("devin", "DEVIN_SESSION_ID"),
)

# Unicode categories that are invisible or break a line: control, format (zero-width), line and paragraph separators.
INVISIBLE_CATEGORIES = frozenset({"Cc", "Cf", "Zl", "Zp"})

IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9._:@-]+$")
BODY_QUOTE_PREFIX = "| "

LOCAL_LS_ADDR_RE = re.compile(r"^(?:https?://)?(?:localhost|127\.0\.0\.1|\[::1\]):[0-9]{1,5}$", re.I)
LOCAL_HTTP_URL_RE = re.compile(r"^https?://(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]{1,5})?(?:/[^\s\x00]*)?$", re.I)

# The daemon and its adapters never inherit harness API keys or tokens: only these variables pass through.
DAEMON_ENV_ALLOWLIST = frozenset(
    {
        "PATH", "HOME", "USER", "LOGNAME", "LANG", "TERM", "TZ", "TMPDIR",
        "XDG_RUNTIME_DIR", "XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_DATA_HOME", "AGENT_BUS_RUNTIME_DIR",
    }
)
ADAPTER_ENV_ALLOWLIST = DAEMON_ENV_ALLOWLIST - {"AGENT_BUS_RUNTIME_DIR"}


class AgentBusError(RuntimeError):
    """Structured error raised by agent-bus operations."""

    def __init__(self, code: str, message: str, detail: dict | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.detail = detail or {}


def build_minimal_env(
    source: dict[str, str] | None = None,
    *,
    allowlist: frozenset[str] = DAEMON_ENV_ALLOWLIST,
    extra: dict[str, str] | None = None,
) -> dict[str, str]:
    env = source if source is not None else os.environ
    out = {k: v for k, v in env.items() if k in allowlist or k.startswith("LC_")}
    out.setdefault("PATH", os.defpath)
    out.setdefault("HOME", str(Path.home()))
    if extra:
        out.update(extra)
    return out


# --- runtime directory -----------------------------------------------------------------------------------------


def runtime_dir(env: dict[str, str] | None = None) -> Path:
    """`$AGENT_BUS_RUNTIME_DIR`, else `$XDG_RUNTIME_DIR/agent-bus`, else `/run/user/<uid>/agent-bus`.

    The last form is where systemd puts `XDG_RUNTIME_DIR`. A harness can remove that variable from the MCP servers it
    starts (docs/harnesses.md, Muse), so the default must not depend on it.
    """
    source = env if env is not None else os.environ
    override = source.get("AGENT_BUS_RUNTIME_DIR", "").strip()
    if override:
        path = Path(override)
    else:
        xdg = source.get("XDG_RUNTIME_DIR", "").strip() or f"/run/user/{os.getuid()}"
        path = Path(xdg) / "agent-bus"
    return validate_runtime_dir(path)


def validate_runtime_dir(path: Path) -> Path:
    if not path.is_absolute():
        raise AgentBusError("invalid_runtime_dir", f"Runtime directory must be absolute: {path}")
    longest = path / f"omp-{'0' * OMP_SOCKET_HASH_CHARS}.sock"
    if len(os.fsencode(longest)) > MAX_SOCKET_PATH_BYTES:
        raise AgentBusError(
            "invalid_runtime_dir",
            f"Choose a shorter runtime directory. The omp socket path exceeds {MAX_SOCKET_PATH_BYTES} bytes: {path}",
        )
    return path


def _check_no_symlink_components(path: Path) -> None:
    cur = Path("/")
    for part in path.parts[1:]:
        cur = cur / part
        if cur.is_symlink():
            raise AgentBusError("unsafe_runtime_dir", f"Refusing symlink component in private path: {cur}")


def open_private_nofollow(path: Path, flags: int, mode: int = PRIVATE_FILE_MODE) -> int:
    _check_no_symlink_components(path)
    try:
        fd = os.open(str(path), flags | getattr(os, "O_NOFOLLOW", 0), mode)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise AgentBusError("unsafe_runtime_dir", f"Refusing symlink file: {path}") from exc
        raise
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid():
        os.close(fd)
        raise AgentBusError("unsafe_runtime_dir", f"Private file owner/type invalid: {path}")
    return fd


def ensure_private_dir(path: Path) -> Path:
    if not path.is_absolute():
        raise AgentBusError("invalid_runtime_dir", f"Runtime directory must be absolute: {path}")
    _check_no_symlink_components(path)
    try:
        path.mkdir(parents=True, exist_ok=True, mode=PRIVATE_DIR_MODE)
    except OSError as exc:
        raise AgentBusError(
            "runtime_dir_unavailable",
            f"Cannot create {path}: {exc.strerror}. Set AGENT_BUS_RUNTIME_DIR to a writable absolute directory.",
        ) from exc
    st = path.lstat()
    if not stat.S_ISDIR(st.st_mode):
        raise AgentBusError("unsafe_runtime_dir", f"Runtime path is not a directory: {path}")
    if st.st_uid != os.getuid():
        raise AgentBusError("unsafe_runtime_dir", f"Runtime directory owner mismatch on {path}")
    os.chmod(path, PRIVATE_DIR_MODE)
    return path


def socket_path(rdir: Path) -> Path:
    return rdir / "bus.sock"


def db_path(rdir: Path) -> Path:
    return rdir / "bus.db"


def secrets_dir(rdir: Path) -> Path:
    return rdir / "secrets"


# --- per-peer push secrets ---------------------------------------------------------------------------------------


def secret_file_for_peer(rdir: Path, peer_id: str) -> Path:
    return secrets_dir(rdir) / f"{hashlib.sha256(peer_id.encode('utf-8')).hexdigest()}.json"


def write_peer_secrets(rdir: Path, peer_id: str, secrets: dict[str, str] | None) -> None:
    sdir = ensure_private_dir(secrets_dir(rdir))
    target = secret_file_for_peer(rdir, peer_id)
    if target.is_symlink():
        raise AgentBusError("unsafe_secret_file", f"Refusing symlink secret file for peer {peer_id}")
    if not secrets:
        target.unlink(missing_ok=True)
        return
    fd, tmp_name = tempfile.mkstemp(prefix=".secret-", dir=sdir)
    try:
        os.fchmod(fd, PRIVATE_FILE_MODE)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(secrets, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, target)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def read_peer_secrets(rdir: Path, peer_id: str) -> dict[str, str]:
    target = secret_file_for_peer(rdir, peer_id)
    if not target.exists() or target.is_symlink():
        return {}
    st = target.lstat()
    if st.st_uid != os.getuid() or (st.st_mode & 0o077):
        raise AgentBusError("unsafe_secret_file", f"Secret file permissions/owner invalid for peer {peer_id}")
    data = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        return {}
    return {str(k): str(v) for k, v in data.items() if isinstance(v, str)}


def delete_peer_secrets(rdir: Path, peer_id: str) -> None:
    try:
        secret_file_for_peer(rdir, peer_id).unlink(missing_ok=True)
    except OSError:
        pass


# --- process inspection (Linux /proc) -----------------------------------------------------------------------------


def proc_uid(pid: int) -> int | None:
    if pid <= 0:
        return None
    try:
        for line in Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("Uid:"):
                return int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    return None


def proc_stat_info(pid: int) -> tuple[str, int, int] | None:
    """Return (state, ppid, start_ticks) from /proc/<pid>/stat, or None if unavailable."""
    if pid <= 0:
        return None
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    rparen = raw.rfind(")")
    if rparen < 0:
        return None
    fields = raw[rparen + 2 :].split()
    if len(fields) < 20:
        return None
    try:
        return fields[0], int(fields[1]), int(fields[19])
    except (ValueError, IndexError):
        return None


def proc_comm(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/comm").read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return ""


def proc_argv0_basename(pid: int) -> str:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return ""
    first = raw.split(b"\0", 1)[0].decode("utf-8", errors="replace")
    return Path(first).name if first else ""


def proc_start_ticks(pid: int) -> int | None:
    info = proc_stat_info(pid)
    return info[2] if info is not None else None


def is_pid_alive(pid: int, expected_start_ticks: int | None = None) -> bool:
    """True for a live, non-zombie process owned by this user (and, when given, started at `expected_start_ticks`)."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    uid = proc_uid(pid)
    if uid is None or uid != os.getuid():
        return False
    info = proc_stat_info(pid)
    if info is None or info[0] == "Z":
        return False
    return not (expected_start_ticks and info[2] != expected_start_ticks)


def ancestor_chain(pid: int) -> list[int]:
    """`pid` followed by its ancestors, nearest first, stopping before init."""
    chain: list[int] = []
    cur = pid
    for _ in range(MAX_ANCESTOR_DEPTH):
        if cur <= 1 or cur in chain:
            break
        chain.append(cur)
        info = proc_stat_info(cur)
        if info is None:
            break
        cur = info[1]
    return chain


def matches_harness_proc(pid: int, harness: str) -> bool:
    comm, argv0 = proc_comm(pid), proc_argv0_basename(pid)
    if harness == "agy":
        return (
            comm in ("agy", "antigravity")
            or comm.startswith("language_server")
            or argv0 in ("agy", "antigravity")
            or argv0.startswith("language_server")
        )
    if harness == "muse":
        return comm == "muse" or comm.startswith("muse-bin-") or argv0 == "muse" or argv0.startswith("muse-bin-")
    if harness in ("omp", "opencode", "claude", "devin"):
        return harness in (comm, argv0)
    return False


def is_harness_process(pid: int) -> bool:
    return any(matches_harness_proc(pid, h) for h in VALID_HARNESSES if h != "cli")


def owner_chain(pid: int) -> list[int]:
    """The processes a caller may act for: its own ancestors up to and including the nearest harness process.

    A session started by another session (for example `agy -p` run from an omp shell) is a separate agent, so
    it stops at its own harness and cannot act for the harness that launched it.
    """
    chain = ancestor_chain(pid)
    for i, p in enumerate(chain):
        if is_harness_process(p):
            return chain[: i + 1]
    return chain


def find_harness_pid(harness: str, start_pid: int | None = None, *, fallback_pid: int | None = None) -> int:
    """Walk up /proc from `start_pid` to the long-lived harness process."""
    for walk in ancestor_chain(start_pid if start_pid is not None else os.getpid()):
        if matches_harness_proc(walk, harness):
            return walk
    if fallback_pid is not None:
        return fallback_pid
    return os.getppid()


def session_id_from_env(harness: str, env: dict[str, str]) -> str:
    """The harness's session ID from the first of its session variables that is set, else an empty string."""
    for name, key in SESSION_ENV_KEYS:
        if name == harness and env.get(key, "").strip():
            return env[key].strip()
    return ""


def detect_hosting_harness(start_pid: int | None = None, env: dict[str, str] | None = None) -> tuple[str, int]:
    """Identify the harness hosting this process and its long-lived PID."""
    source = env if env is not None else os.environ
    declared = next((name for name, key in SESSION_ENV_KEYS if source.get(key, "").strip()), None)
    for walk in ancestor_chain(start_pid if start_pid is not None else os.getppid()):
        for harness, key in SESSION_ENV_KEYS:
            if matches_harness_proc(walk, harness):
                if declared and harness in SELF_REGISTERING_HARNESSES and not source.get(key, "").strip():
                    return declared, os.getpid()
                return harness, walk
    return declared or "cli", os.getpid()


def detect_self_peer_id(env: dict[str, str] | None = None) -> str | None:
    source = env if env is not None else os.environ
    explicit = source.get("AGENT_BUS_PEER_ID", "").strip()
    if explicit:
        return explicit
    harness, pid = detect_hosting_harness(env=source)
    if harness == "cli":
        return None
    session = session_id_from_env(harness, source)
    if not session and harness in SELF_REGISTERING_HARNESSES:
        return None
    return f"{harness}:{session or pid_session_id(harness, pid)}"


def pid_session_id(harness: str, pid: int) -> str:
    return f"{harness}-pid-{pid}"


def peer_creds_of_socket(conn: socket.socket) -> tuple[int | None, int | None]:
    if not hasattr(socket, "SO_PEERCRED"):
        return None, None
    creds = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    pid, uid, _gid = struct.unpack("3i", creds)
    return pid, uid


# --- validation -------------------------------------------------------------------------------------------------


def has_invisible_chars(value: str) -> bool:
    return any(unicodedata.category(c) in INVISIBLE_CATEGORIES for c in value)


def strip_invisible_chars(value: str) -> str:
    return "".join(c for c in value if unicodedata.category(c) not in INVISIBLE_CATEGORIES)


def sanitize_header_text(value: str, field: str) -> str:
    if has_invisible_chars(value):
        raise AgentBusError("invalid_params", f"{field} must not contain control, zero-width or line-separator characters")
    cleaned = value.strip()
    if len(cleaned) > MAX_HEADER_CHARS:
        raise AgentBusError("invalid_params", f"{field} exceeds {MAX_HEADER_CHARS} characters")
    return cleaned


def sanitize_path(value: str, field: str) -> str:
    if has_invisible_chars(value) or len(value) > MAX_PATH_CHARS:
        raise AgentBusError("invalid_params", f"{field} must be at most {MAX_PATH_CHARS} characters without control characters")
    return value


def sanitize_identifier(value: str, field: str) -> str:
    """Peer IDs, session IDs and message IDs: letters, digits and `. _ : @ -`, so they cannot carry header syntax."""
    cleaned = sanitize_header_text(value, field)
    if not cleaned:
        raise AgentBusError("invalid_params", f"{field} must be non-empty")
    if not IDENTIFIER_RE.fullmatch(cleaned):
        raise AgentBusError("invalid_params", f"{field} may contain only letters, digits and . _ : @ -")
    if len(cleaned) > MAX_ID_CHARS:
        raise AgentBusError("invalid_params", f"{field} exceeds {MAX_ID_CHARS} characters")
    if cleaned.startswith("-"):
        raise AgentBusError("invalid_params", f"{field} must not start with '-'")
    return cleaned


def validate_body_text(body: object) -> str:
    if not isinstance(body, str) or not body.strip():
        raise AgentBusError("invalid_params", "Message body must be a non-empty string")
    if "\x00" in body:
        raise AgentBusError("invalid_params", "Message body must not contain NUL bytes")
    if len(body.encode("utf-8")) > MAX_BODY_BYTES:
        raise AgentBusError("invalid_params", f"Message body exceeds {MAX_BODY_BYTES} bytes")
    return body


def derive_peer_name(*, explicit_name: str | None, cwd: str, harness: str, session_id: str) -> str:
    if explicit_name and explicit_name.strip():
        return sanitize_header_text(explicit_name.strip(), "name")
    base = strip_invisible_chars(Path(cwd).name)[:MAX_NAME_DIR_CHARS].strip() if cwd and cwd != "/" else ""
    if base in {"tmp", "home", Path.home().name}:
        base = ""
    pid = session_id.removeprefix(f"{harness}-pid-")
    if pid != session_id and pid.isdecimal():
        return f"{base}-{harness}-{pid}" if base else f"{harness}-{pid}"
    short = re.sub(r"[^a-zA-Z0-9_-]", "", session_id)[:8] or "session"
    return f"{base or harness}-{short}"


def validate_endpoint(endpoint_kind: str, endpoint_ref: str | None, rdir: Path) -> str | None:
    if endpoint_kind not in VALID_ENDPOINT_KINDS:
        raise AgentBusError(
            "invalid_endpoint_kind",
            f"Unsupported endpoint_kind {endpoint_kind!r}; expected one of {sorted(VALID_ENDPOINT_KINDS)}",
        )
    ref = endpoint_ref.strip() if isinstance(endpoint_ref, str) and endpoint_ref.strip() else None
    if ref and ("\x00" in ref or "\n" in ref or "\r" in ref):
        raise AgentBusError("invalid_endpoint_ref", "endpoint_ref contains control characters")
    if endpoint_kind == "agy_agentapi":
        if not ref or not LOCAL_LS_ADDR_RE.match(ref):
            raise AgentBusError("invalid_endpoint_ref", f"agy_agentapi requires loopback host:port, got {ref!r}")
        return ref
    if endpoint_kind == "omp_socket":
        if not ref or not os.path.isabs(ref):
            raise AgentBusError("invalid_endpoint_ref", "omp_socket requires an absolute socket path")
        if len(os.fsencode(ref)) > MAX_SOCKET_PATH_BYTES:
            raise AgentBusError("invalid_endpoint_ref", f"omp_socket path exceeds {MAX_SOCKET_PATH_BYTES} bytes")
        sock_p = Path(ref)
        _check_no_symlink_components(sock_p)
        if sock_p.parent.resolve() != rdir.resolve():
            raise AgentBusError("invalid_endpoint_ref", f"omp_socket path must reside directly inside {rdir}")
        return str(sock_p)
    if endpoint_kind == "opencode_api":
        if ref is not None and not LOCAL_HTTP_URL_RE.match(ref):
            raise AgentBusError("invalid_endpoint_ref", f"opencode_api server URL must be loopback http(s), got {ref!r}")
        return ref
    if ref is not None:
        raise AgentBusError("invalid_endpoint_ref", f"endpoint_kind {endpoint_kind!r} does not accept endpoint_ref")
    return None


def sanitize_detail(text: str, secrets: dict[str, str] | None = None) -> str:
    cleaned = text.strip()
    for val in (secrets or {}).values():
        if val and len(val) >= MIN_SECRET_REDACT_CHARS:
            cleaned = cleaned.replace(val, "[REDACTED]")
    if len(cleaned) > MAX_DETAIL_CHARS:
        cleaned = cleaned[: MAX_DETAIL_CHARS - 3] + "..."
    return cleaned


def header_safe(value: str) -> str:
    """Brackets would let a name close the header early and open a second one."""
    return value.replace("[", "(").replace("]", ")")


def escape_for_terminal(text: str, *, keep_newlines: bool = False) -> str:
    """Replace control and zero-width characters so printing a message cannot drive the terminal."""
    out = []
    for c in text:
        if keep_newlines and c in "\n\t":
            out.append(c)
        elif unicodedata.category(c) in INVISIBLE_CATEGORIES:
            out.append(f"\\x{ord(c):02x}" if ord(c) < 0x100 else f"\\u{ord(c):04x}")
        else:
            out.append(c)
    return "".join(out)


def format_bus_message(msg: dict) -> str:
    """Render a message for an agent. Identity fields precede the quoted name and every body line is quoted with
    `| `, so neither a name nor a body can forge a header or footer, whatever look-alike characters it uses."""
    msg_id = msg["msg_id"]
    sender_peer = header_safe(msg.get("sender_peer_id") or "cli")
    # Identity fields come first and the free-form name is a quoted JSON string, so a name cannot imitate them.
    name = json.dumps(header_safe(msg["sender_name"]), ensure_ascii=False)
    lines = [f"[agent-bus message id={msg_id} from peer={sender_peer} harness={msg['sender_harness']} name={name}]"]
    if msg.get("subject"):
        lines.append(f"Subject: {msg['subject']}")
    if msg.get("priority") == "urgent":
        lines.append("Priority: urgent")
    if msg.get("reply_to"):
        lines.append(f"In-Reply-To: {msg['reply_to']}")
    lines.append("")
    lines.extend(BODY_QUOTE_PREFIX + line for line in msg["body"].splitlines())
    lines.append(f"[end agent-bus message id={msg_id}]")
    return "\n".join(lines)


# --- daemon startup and RPC client --------------------------------------------------------------------------------


def _can_connect_socket(spath: Path) -> bool:
    if spath.is_symlink() or not spath.exists():
        return False
    try:
        st = spath.lstat()
        if st.st_uid != os.getuid() or not stat.S_ISSOCK(st.st_mode):
            return False
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(1.0)
            s.connect(str(spath))
        return True
    except OSError as exc:
        return exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK)


def ensure_daemon(rdir: Path, env: dict[str, str] | None = None) -> None:
    """Start agent-busd on the first client call, serialized by a start lock, with a scrubbed environment."""
    source = env if env is not None else os.environ
    ensure_private_dir(rdir)
    spath = socket_path(rdir)
    if spath.is_symlink():
        raise AgentBusError("unsafe_runtime_dir", f"Refusing symlink socket: {spath}")
    if _can_connect_socket(spath):
        return
    fd = open_private_nofollow(rdir / "start.lock", os.O_CREAT | os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if _can_connect_socket(spath):
            return
        log_path = rdir / "busd.log"
        # The daemon runs the same code as the client that starts it, never a PYTHONPATH the client's caller supplied.
        child_env = build_minimal_env(
            source, extra={"AGENT_BUS_RUNTIME_DIR": str(rdir), "PYTHONPATH": str(Path(__file__).resolve().parents[1])}
        )
        for attempt in range(2):
            log_fd = open_private_nofollow(log_path, os.O_CREAT | os.O_WRONLY | os.O_APPEND)
            try:
                proc = subprocess.Popen(
                    [sys.executable, "-m", "agent_bus.daemon", "--runtime-dir", str(rdir)],
                    cwd="/",
                    stdin=subprocess.DEVNULL,
                    stdout=log_fd,
                    stderr=log_fd,
                    start_new_session=True,
                    close_fds=True,
                    env=child_env,
                )
            finally:
                os.close(log_fd)
            deadline = time.monotonic() + DAEMON_START_TIMEOUT_S
            while time.monotonic() < deadline:
                if _can_connect_socket(spath):
                    return
                rc = proc.poll()
                if rc is not None:
                    if rc == 0 and attempt == 0:
                        break  # another daemon held the lock and exited cleanly; retry once
                    raise AgentBusError(
                        "daemon_start_failed",
                        f"agent-busd exited with code {rc} before opening {spath} (check {log_path})",
                    )
                time.sleep(DAEMON_POLL_INTERVAL_S)
            else:
                break
        raise AgentBusError(
            "daemon_start_timeout",
            f"agent-busd did not open {spath} within {DAEMON_START_TIMEOUT_S:.1f}s (check {log_path})",
        )
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def send_rpc_raw(rdir: Path, request: dict, *, timeout: float = SOCKET_TIMEOUT_S) -> dict:
    spath = socket_path(rdir)
    if spath.is_symlink():
        raise AgentBusError("unsafe_runtime_dir", f"Refusing symlink socket: {spath}")
    encoded = (json.dumps(request, ensure_ascii=False) + "\n").encode("utf-8")
    if len(encoded) > MAX_FRAME_BYTES:
        raise AgentBusError("frame_too_large", f"RPC request exceeds {MAX_FRAME_BYTES} bytes")
    last_exc: OSError | None = None
    raw = ""
    for attempt in range(CONNECT_RETRY_ATTEMPTS):
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(timeout)
                sock.connect(str(spath))
                _pid, uid = peer_creds_of_socket(sock)
                if uid is not None and uid != os.getuid():
                    raise AgentBusError("uid_mismatch", "Refusing daemon socket owned by a different user")
                sock.sendall(encoded)
                chunks: list[bytes] = []
                total = 0
                while True:
                    chunk = sock.recv(65536)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    total += len(chunk)
                    if b"\n" in chunk:
                        break
                    if total > MAX_FRAME_BYTES:
                        raise AgentBusError("frame_too_large", f"Daemon response exceeded {MAX_FRAME_BYTES} bytes")
                raw = b"".join(chunks).decode("utf-8", errors="replace").strip()
                break
        except OSError as exc:
            last_exc = exc
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK) and attempt + 1 < CONNECT_RETRY_ATTEMPTS:
                time.sleep(CONNECT_RETRY_BASE_S * (2**attempt))
                continue
            if exc.errno in (errno.ENOENT, errno.ECONNREFUSED):
                raise AgentBusError("daemon_unreachable", f"agent-busd is not running at {spath}") from exc
            raise AgentBusError("socket_error", f"RPC socket error on {spath}: {exc}") from exc
    else:
        raise AgentBusError("socket_error", f"RPC socket error on {spath}: {last_exc}")
    if not raw:
        raise AgentBusError("empty_response", "agent-busd closed connection without responding")
    try:
        resp = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise AgentBusError("invalid_response", f"agent-busd returned invalid JSON: {exc}") from exc
    if not isinstance(resp, dict):
        raise AgentBusError("invalid_response", "agent-busd returned non-object response")
    if not resp.get("ok"):
        err = resp.get("error") or {}
        raise AgentBusError(
            str(err.get("code") or "daemon_error"),
            str(err.get("message") or "Unknown daemon error"),
            err.get("detail") if isinstance(err.get("detail"), dict) else None,
        )
    return resp.get("result") or {}


def bus_request(
    action: str,
    params: dict | None = None,
    *,
    env: dict[str, str] | None = None,
    auto_start: bool = True,
) -> dict:
    source = env if env is not None else os.environ
    rdir = runtime_dir(source)
    if auto_start:
        ensure_daemon(rdir, source)
    return send_rpc_raw(rdir, {"v": PROTOCOL_VERSION, "action": action, "params": params or {}})
