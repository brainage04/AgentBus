"""`agent-bus` command line client."""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

from . import core
from .registration import DEFAULT_CSRF_ENV, DEFAULT_PUSH_TOKEN_ENV, build_register_params


def _print_json(data: dict) -> None:
    print(json.dumps(data, indent=2, ensure_ascii=False))


def _self_peer(args: argparse.Namespace) -> str:
    peer = getattr(args, "peer", None) or core.detect_self_peer_id()
    if not peer:
        raise core.AgentBusError("missing_peer", "Pass --peer or set AGENT_BUS_PEER_ID (harnesses also set a session variable)")
    return peer


def _read_body(args: argparse.Namespace) -> str:
    if args.stdin or (not args.body and not sys.stdin.isatty()):
        body = sys.stdin.read()
    elif args.body:
        body = " ".join(args.body)
    else:
        raise core.AgentBusError("missing_body", "Provide message text as arguments or via --stdin")
    return core.validate_body_text(body)


def _cmd_register(args: argparse.Namespace) -> int:
    env = dict(os.environ)
    harness, pid = args.harness, args.pid
    if not harness:
        harness, host_pid = core.detect_hosting_harness(env=env)
        pid = pid or (os.getppid() if harness == "cli" else host_pid)
    params = build_register_params(
        env,
        harness=harness,
        peer_id=args.peer_id,
        name=args.name,
        session_id=args.session_id,
        pid=pid,
        cwd=args.cwd,
        endpoint_kind=args.endpoint_kind,
        endpoint_ref=args.endpoint_ref,
        agy_ls_address=args.agy_ls_address,
        agy_csrf_token_env=args.agy_csrf_token_env,
        push_token_env=args.push_token_env,
        keep_agentapi_endpoint=args.keep_agentapi_endpoint,
    )
    res = core.bus_request("register", params)
    if args.json:
        _print_json(res)
    else:
        p = res["peer"]
        print(f"Registered {p['name']} ({p['peer_id']}) [{p['harness']}, {p['endpoint_kind']}, pid={p['pid']}]")
    return 0


def _cmd_deregister(args: argparse.Namespace) -> int:
    peer = _self_peer(args)
    try:
        res = core.bus_request("deregister", {"peer": peer}, auto_start=not args.no_autostart)
    except core.AgentBusError as exc:
        if not (args.no_autostart and exc.code == "daemon_unreachable"):
            raise
        res = {"removed": False, "peer_id": peer}
    if args.json:
        _print_json(res)
    else:
        print(f"Deregistered {res['peer_id']}" if res.get("removed") else f"Peer not registered: {peer}")
    return 0


def _cmd_heartbeat(args: argparse.Namespace) -> int:
    params: dict = {"peer": _self_peer(args)}
    if args.pid is not None:
        params["pid"] = args.pid
    res = core.bus_request("heartbeat", params)
    if args.json:
        _print_json(res)
    else:
        print(f"Heartbeat OK: {res['peer']['name']} ({res['peer']['peer_id']})")
    return 0


def _cmd_peers(args: argparse.Namespace) -> int:
    res = core.bus_request("peers", {"harness": args.harness} if args.harness else {})
    if args.json:
        _print_json(res)
        return 0
    if not res["peers"]:
        print("No live peers registered.")
        return 0
    for p in res["peers"]:
        age = max(0, int(time.time() - p["last_heartbeat"]))
        print(core.escape_for_terminal(f"{p['name']}\t{p['peer_id']}\t{p['harness']}\t{p['endpoint_kind']}\tpid={p['pid']}\tcwd={p['cwd']}\tseen={age}s"))
    return 0


def _sender_params(args: argparse.Namespace) -> dict:
    return {
        "from": args.sender or core.detect_self_peer_id(),
        "sender_name": args.sender_name,
        "subject": args.subject or "",
        "priority": args.priority,
    }


def _print_receipt(r: dict) -> None:
    print(core.escape_for_terminal(f"{r['status']}: {r['msg_id']} -> {r['recipient_name']} ({r['recipient_peer_id']}): {r['detail']}"))


def _cmd_send(args: argparse.Namespace) -> int:
    params = {**_sender_params(args), "to": args.to, "body": _read_body(args), "reply_to": args.reply_to}
    receipt = core.bus_request("send", params)["receipt"]
    if args.json:
        _print_json(receipt)
    else:
        _print_receipt(receipt)
    return 0 if receipt["status"] != "failed" else 1


def _cmd_broadcast(args: argparse.Namespace) -> int:
    params = {**_sender_params(args), "body": _read_body(args), "harness": args.harness, "include_self": args.include_self}
    res = core.bus_request("broadcast", params)
    if args.json:
        _print_json(res)
    elif not res["receipts"]:
        print("No recipients online for broadcast.")
    else:
        for r in res["receipts"]:
            _print_receipt(r)
    return 1 if res["failed"] else 0


def _cmd_inbox(args: argparse.Namespace) -> int:
    peer = _self_peer(args)
    if args.ack and not args.all:
        res = core.bus_request("drain", {"peer": peer, "limit": args.limit, "ack": True})
    else:
        res = core.bus_request("inbox", {"peer": peer, "unread_only": not args.all, "limit": args.limit})
        ids = [m["msg_id"] for m in res["messages"] if m.get("acked_at") is None]
        if args.ack and ids:
            core.bus_request("ack", {"peer": res["peer_id"], "msg_ids": ids})
    if args.json:
        _print_json(res)
        return 0
    if not res["messages"]:
        print(f"Inbox empty for {res['peer_id']}.")
        return 0
    for m in res["messages"]:
        state = "acked" if m.get("acked_at") else "unread"
        print(f"({state})")
        print(core.escape_for_terminal(core.format_bus_message(m), keep_newlines=True))
        print()
    return 0


def _cmd_ack(args: argparse.Namespace) -> int:
    res = core.bus_request("ack", {"peer": _self_peer(args), "msg_ids": args.msg_ids, "all": args.all})
    if args.json:
        _print_json(res)
    else:
        print(f"Acknowledged {res['acked']} message(s).")
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    res = core.bus_request("status", auto_start=not args.no_autostart)
    if args.json:
        _print_json(res)
    else:
        print(
            f"agent-busd pid={res['daemon_pid']} up={res['uptime_seconds']}s "
            f"peers={res['peers_online']} messages={res['messages_total']} unread={res['messages_unread']}"
        )
        print(f"socket={res['socket']}")
        print(f"db={res['db']}")
    return 0


def _cmd_shutdown(args: argparse.Namespace) -> int:
    try:
        res = core.bus_request("shutdown", auto_start=False)
    except core.AgentBusError as exc:
        if exc.code != "daemon_unreachable":
            raise
        res = {"stopping": False}
    print("agent-busd stopping" if res.get("stopping") else "agent-busd is not running")
    return 0


def _hook_peer(args: argparse.Namespace) -> str:
    """The peer a hook drains. For Claude Code that is the peer registered by the Claude process this hook runs
    under: the hook's session ID changes after /clear while the MCP server keeps the ID it started with."""
    if args.harness == "claude" and not args.peer and not os.environ.get("AGENT_BUS_PEER_ID", "").strip():
        pid = core.find_harness_pid("claude", fallback_pid=0)
        if pid:
            for p in core.bus_request("peers", {"harness": "claude"})["peers"]:
                if p["pid"] == pid:
                    return p["peer_id"]
    return _self_peer(args)


def _cmd_drain_hook(args: argparse.Namespace) -> int:
    """Atomically drain unread messages in the JSON shape a harness hook injects into the session."""
    try:
        res = core.bus_request(
            "drain",
            {"peer": _hook_peer(args), "undelivered_only": bool(args.undelivered_only), "limit": args.limit, "ack": bool(args.ack)},
        )
    except core.AgentBusError as exc:
        if exc.code not in ("peer_not_found", "missing_peer"):
            raise
        res = {"messages": []}  # a hook runs before or without a registered session; that is not an error
    messages = res["messages"]
    if not messages:
        if args.harness in ("agy", "claude"):
            print("{}")
        elif args.json:
            _print_json({"count": 0, "messages": []})
        return 0
    rendered = "\n\n".join(core.format_bus_message(m) for m in messages)
    if args.harness == "agy":
        print(json.dumps({"injectSteps": [{"systemMessage": {"systemMessage": rendered}}]}, ensure_ascii=False))
    elif args.harness == "claude":
        print(json.dumps({"hookSpecificOutput": {"hookEventName": args.hook_event, "additionalContext": rendered}}, ensure_ascii=False))
    elif args.json:
        _print_json({"count": len(messages), "peer_id": res["peer_id"], "messages": messages})
    else:
        print(core.escape_for_terminal(rendered, keep_newlines=True))
    return 0


def _cmd_install(args: argparse.Namespace) -> int:
    from . import install

    return install.run(args)


def build_parser() -> argparse.ArgumentParser:
    from . import install

    parser = argparse.ArgumentParser(prog="agent-bus", description="Message bus between live coding-agent sessions")
    sub = parser.add_subparsers(dest="command", required=True)

    def add(name: str, help_: str, func, *, peer: bool = False, as_json: bool = True) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=help_)
        if peer:
            p.add_argument("--peer", help="Peer ID, session ID or name (default: this session)")
        if as_json:
            p.add_argument("--json", action="store_true")
        p.set_defaults(func=func)
        return p

    p = add("register", "Register or refresh this session as a peer", _cmd_register)
    p.add_argument("--peer-id")
    p.add_argument("--name")
    p.add_argument("--harness", choices=sorted(core.VALID_HARNESSES))
    p.add_argument("--session-id")
    p.add_argument("--pid", type=int, help="Harness PID; must be this process or one of its ancestors")
    p.add_argument("--cwd")
    p.add_argument("--endpoint-kind", choices=sorted(core.VALID_ENDPOINT_KINDS))
    p.add_argument("--endpoint-ref")
    p.add_argument("--agy-ls-address")
    p.add_argument("--agy-csrf-token-env", default=DEFAULT_CSRF_ENV)
    p.add_argument("--push-token-env", default=DEFAULT_PUSH_TOKEN_ENV)
    p.add_argument("--keep-agentapi-endpoint", action="store_true",
                   help="Keep an existing agy_agentapi endpoint when this mailbox_only registration refreshes the peer")

    p = add("deregister", "Remove a peer from the roster", _cmd_deregister, peer=True)
    p.add_argument("--no-autostart", action="store_true")

    p = add("heartbeat", "Refresh a peer's liveness timestamp", _cmd_heartbeat, peer=True)
    p.add_argument("--pid", type=int)

    p = add("peers", "List live peers", _cmd_peers)
    p.add_argument("--harness", choices=sorted(core.VALID_HARNESSES))

    for name, func, help_ in (("send", _cmd_send, "Send a direct message to one peer"), ("broadcast", _cmd_broadcast, "Send a message to every live peer")):
        p = add(name, help_, func)
        if name == "send":
            p.add_argument("--to", required=True)
            p.add_argument("--reply-to")
        else:
            p.add_argument("--harness", choices=sorted(core.VALID_HARNESSES))
            p.add_argument("--include-self", action="store_true")
        p.add_argument("--from", dest="sender", help="Sender peer (default: this session)")
        p.add_argument("--sender-name", help="Display name when sending without a registered peer")
        p.add_argument("--subject")
        p.add_argument("--priority", choices=sorted(core.VALID_PRIORITIES), default="normal")
        p.add_argument("--stdin", action="store_true")
        p.add_argument("body", nargs="*")

    p = add("inbox", "Read messages from a peer's mailbox", _cmd_inbox, peer=True)
    p.add_argument("--all", action="store_true", help="Include acknowledged messages")
    p.add_argument("--limit", type=int, default=core.DEFAULT_INBOX_LIMIT)
    p.add_argument("--ack", action="store_true", help="Acknowledge unread messages after reading")

    p = add("ack", "Acknowledge messages", _cmd_ack, peer=True)
    p.add_argument("--all", action="store_true")
    p.add_argument("msg_ids", nargs="*")

    p = add("status", "Show daemon and mailbox status", _cmd_status)
    p.add_argument("--no-autostart", action="store_true")

    add("shutdown", "Stop the daemon", _cmd_shutdown, as_json=False)

    p = add("drain-hook", "Drain unread messages in a harness hook's JSON format", _cmd_drain_hook, peer=True)
    p.add_argument("--harness", choices=("agy", "claude", "generic"), default="generic")
    p.add_argument("--hook-event", default="UserPromptSubmit", help="Claude Code hookEventName")
    p.add_argument("--limit", type=int, default=core.DEFAULT_INBOX_LIMIT)
    p.add_argument("--undelivered-only", action="store_true")
    p.add_argument("--ack", action="store_true")

    p = add("install", "Preview or apply harness configuration for the bus", _cmd_install, as_json=False)
    install.add_arguments(p)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except core.AgentBusError as exc:
        print(f"agent-bus: [{exc.code}] {exc.message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
