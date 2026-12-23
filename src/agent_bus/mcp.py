"""Stdio MCP server (JSON-RPC 2.0) exposing the bus as tools, for harnesses without a native integration.

On startup it registers the hosting session as a peer (`claude`, `muse`, `opencode`, `devin`, or `cli`), heartbeats
while alive and deregisters on exit. `agy` and `omp` register themselves (hook and extension), so for them the server
only exposes the tools.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import threading

from . import core
from .registration import build_register_params

SERVER_NAME = "agent-bus"
SUPPORTED_PROTOCOL_VERSIONS = ("2024-11-05", "2025-03-26", "2025-06-18")
DEFAULT_PROTOCOL_VERSION = SUPPORTED_PROTOCOL_VERSIONS[0]
HEARTBEAT_INTERVAL_S = 60.0
JSONRPC_PARSE_ERROR = -32700
JSONRPC_INVALID_REQUEST = -32600
JSONRPC_METHOD_NOT_FOUND = -32601
JSONRPC_INVALID_PARAMS = -32602

_HARNESS_FILTER = {"type": "string", "enum": sorted(core.VALID_HARNESSES), "description": "Optional harness filter."}
_PRIORITY = {"type": "string", "enum": ["normal", "urgent"], "description": "Delivery priority (default normal)."}
_SUBJECT = {"type": "string", "description": "Optional short subject line."}

TOOLS = [
    {
        "name": "agent_bus_peers",
        "description": "List live coding-agent sessions registered on the agent-bus.",
        "inputSchema": {"type": "object", "properties": {"harness": _HARNESS_FILTER}, "additionalProperties": False},
    },
    {
        "name": "agent_bus_send",
        "description": (
            "Send a message to another live session by peer_id, session_id or unique name. The daemon stores it in the "
            "recipient's mailbox first, tries a native push, and returns a receipt that says which happened."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "to": {"type": "string", "description": "Recipient peer_id, session_id, or unique display name."},
                "body": {"type": "string", "description": "Message body text."},
                "subject": _SUBJECT,
                "priority": _PRIORITY,
                "reply_to": {"type": "string", "description": "Optional msg_id this message replies to."},
            },
            "required": ["to", "body"],
            "additionalProperties": False,
        },
    },
    {
        "name": "agent_bus_broadcast",
        "description": "Send a message to every live session (excluding this one by default).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "body": {"type": "string", "description": "Broadcast message body."},
                "subject": _SUBJECT,
                "priority": _PRIORITY,
                "harness": _HARNESS_FILTER,
                "include_self": {"type": "boolean", "description": "Also send to this session (default false)."},
            },
            "required": ["body"],
            "additionalProperties": False,
        },
    },
    {
        "name": "agent_bus_inbox",
        "description": "Read unread (or all) mailbox messages for this session or a named peer.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "peer": {"type": "string", "description": "Peer ID or name (default: this session)."},
                "unread_only": {"type": "boolean", "description": "Only unacknowledged messages (default true)."},
                "limit": {"type": "integer", "minimum": 1, "maximum": core.MAX_INBOX_LIMIT, "description": "Max messages to return."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "agent_bus_ack",
        "description": "Acknowledge mailbox messages by ID, or all unread messages for a peer.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "peer": {"type": "string", "description": "Peer ID or name (default: this session)."},
                "msg_ids": {"type": "array", "items": {"type": "string"}, "description": "Message IDs to acknowledge."},
                "all": {"type": "boolean", "description": "Acknowledge all unread messages for this peer."},
            },
            "additionalProperties": False,
        },
    },
]


class McpSession:
    """Registers the hosting session on first use and keeps the registration alive."""

    def __init__(self, harness_override: str | None = None) -> None:
        self.harness_override = harness_override
        self.peer_id: str | None = core.detect_self_peer_id()
        self.owned_registration = False
        self._stop = threading.Event()
        self._registration_lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def ensure_registered(self) -> str | None:
        if self.owned_registration:
            return self.peer_id
        env = dict(os.environ)
        if env.get("AGENT_BUS_PEER_ID", "").strip():
            return self.peer_id
        if self.harness_override:
            harness, host_pid = self.harness_override, core.find_harness_pid(self.harness_override, fallback_pid=os.getpid())
        else:
            harness, host_pid = core.detect_hosting_harness(env=env)
        if harness in core.SELF_REGISTERING_HARNESSES:
            return self.peer_id
        params = build_register_params(env, harness=harness, pid=host_pid)
        core.bus_request("register", params, env=env)
        self.peer_id = params["peer_id"]
        self.owned_registration = True
        self._start_heartbeat(host_pid, params, env)
        return self.peer_id

    def _start_heartbeat(self, host_pid: int, params: dict, env: dict[str, str]) -> None:
        def loop() -> None:
            while not self._stop.wait(HEARTBEAT_INTERVAL_S):
                try:
                    try:
                        core.bus_request("heartbeat", {"peer": self.peer_id, "pid": host_pid}, auto_start=False)
                    except core.AgentBusError as exc:
                        if exc.code != "peer_not_found":
                            raise
                        with self._registration_lock:
                            if not self._stop.is_set():
                                core.bus_request("register", params, env=env, auto_start=False)
                except core.AgentBusError:
                    pass  # daemon down or the peer was pruned; retry on the next tick

        self._thread = threading.Thread(target=loop, name="agent-bus-mcp-heartbeat", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        with self._registration_lock:
            if self.owned_registration and self.peer_id:
                try:
                    core.bus_request("deregister", {"peer": self.peer_id}, auto_start=False)
                except core.AgentBusError:
                    pass
                self.owned_registration = False


def _write_message(msg: dict) -> None:
    sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def _error_response(req_id: object, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _tool_result(data: dict, *, is_error: bool = False) -> dict:
    return {"content": [{"type": "text", "text": json.dumps(data, indent=2, ensure_ascii=False)}], "isError": is_error}


def _limit(raw: object) -> int:
    if raw is None:
        return core.DEFAULT_INBOX_LIMIT
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise core.AgentBusError("invalid_params", f"limit must be an integer, got {raw!r}")
    return raw


def _require_text(arguments: dict, *names: str) -> str | None:
    missing = [n for n in names if not isinstance(arguments.get(n), str) or not arguments[n].strip()]
    return f"{' and '.join(names)} must be non-empty strings" if missing else None


def handle_tool_call(name: str, arguments: dict, session: McpSession) -> dict:
    me = session.ensure_registered()
    if name == "agent_bus_peers":
        return _tool_result(core.bus_request("peers", {"harness": arguments["harness"]} if arguments.get("harness") else {}))
    if name == "agent_bus_send":
        problem = _require_text(arguments, "to", "body")
        if problem:
            return _tool_result({"error": "invalid_params", "message": problem}, is_error=True)
        res = core.bus_request("send", {
            "to": arguments["to"], "body": arguments["body"], "subject": arguments.get("subject") or "",
            "priority": arguments.get("priority") or "normal", "reply_to": arguments.get("reply_to"), "from": me,
        })
        return _tool_result(res["receipt"], is_error=res["receipt"].get("status") == "failed")
    if name == "agent_bus_broadcast":
        problem = _require_text(arguments, "body")
        if problem:
            return _tool_result({"error": "invalid_params", "message": problem}, is_error=True)
        res = core.bus_request("broadcast", {
            "body": arguments["body"], "subject": arguments.get("subject") or "", "priority": arguments.get("priority") or "normal",
            "harness": arguments.get("harness"), "include_self": bool(arguments.get("include_self", False)), "from": me,
        })
        return _tool_result(res, is_error=bool(res["failed"]))
    if name in ("agent_bus_inbox", "agent_bus_ack"):
        peer = arguments.get("peer") or me
        if not peer:
            return _tool_result({"error": "missing_peer", "message": "Provide peer or run inside a registered harness session"}, is_error=True)
        if name == "agent_bus_inbox":
            return _tool_result(core.bus_request("inbox", {
                "peer": peer, "unread_only": bool(arguments.get("unread_only", True)), "limit": _limit(arguments.get("limit")),
            }))
        return _tool_result(core.bus_request("ack", {
            "peer": peer, "msg_ids": arguments.get("msg_ids") or [], "all": bool(arguments.get("all", False)),
        }))
    raise core.AgentBusError("unknown_tool", f"Unknown MCP tool: {name}")


def handle_jsonrpc(req: dict, session: McpSession) -> dict | None:
    if "id" not in req:
        return None
    req_id, method = req["id"], req.get("method")
    params = req.get("params") if isinstance(req.get("params"), dict) else {}
    if method == "initialize":
        client_version = params.get("protocolVersion")
        try:
            session.ensure_registered()
        except core.AgentBusError as exc:
            print(f"agent-bus-mcp: registration failed: {exc.message}", file=sys.stderr)
        return {"jsonrpc": "2.0", "id": req_id, "result": {
            "protocolVersion": client_version if client_version in SUPPORTED_PROTOCOL_VERSIONS else DEFAULT_PROTOCOL_VERSION,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": _version()},
        }}
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        tool_name = params.get("name")
        arguments = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        if not isinstance(tool_name, str) or not tool_name:
            return _error_response(req_id, JSONRPC_INVALID_PARAMS, "tools/call requires tool name")
        try:
            return {"jsonrpc": "2.0", "id": req_id, "result": handle_tool_call(tool_name, arguments, session)}
        except core.AgentBusError as exc:
            if exc.code == "unknown_tool":
                return _error_response(req_id, JSONRPC_INVALID_PARAMS, exc.message)
            err = {"error": exc.code, "message": exc.message, "detail": exc.detail}
            return {"jsonrpc": "2.0", "id": req_id, "result": _tool_result(err, is_error=True)}
        except Exception as exc:  # protocol boundary: a tool bug must not kill the stdio server
            return {"jsonrpc": "2.0", "id": req_id, "result": _tool_result({"error": "internal_error", "message": str(exc)}, is_error=True)}
    return _error_response(req_id, JSONRPC_METHOD_NOT_FOUND, f"Method not found: {method}")


def _version() -> str:
    from . import __version__

    return __version__


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="agent-bus-mcp", description="Stdio MCP server for agent-bus")
    parser.add_argument("--harness", choices=sorted(core.VALID_HARNESSES), help="Override harness detection")
    args = parser.parse_args(argv)
    session = McpSession(harness_override=args.harness)
    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError as exc:
                _write_message(_error_response(None, JSONRPC_PARSE_ERROR, f"Parse error: {exc}"))
                continue
            if not isinstance(req, dict):
                _write_message(_error_response(None, JSONRPC_INVALID_REQUEST, "Invalid Request: expected JSON object"))
                continue
            resp = handle_jsonrpc(req, session)
            if resp is not None:
                _write_message(resp)
    finally:
        session.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
