"""`agent-bus install`: preview (default) or apply the configuration that connects each harness to the bus."""
from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from importlib import resources
from pathlib import Path

from . import core

SERVER_NAME = "agent-bus"
INSTALLABLE = ("agy", "opencode", "devin", "claude", "muse", "omp")
OMP_EXTENSION_NAME = "agent-bus.ts"
OMP_EXTENSION_PACKAGE = "agent_bus.integrations.omp"
CLI_TIMEOUT_S = 30

CLAUDE_HOOK_SNIPPET = {
    "hooks": {
        "UserPromptSubmit": [
            {"hooks": [{"type": "command", "command": "agent-bus drain-hook --harness claude --hook-event UserPromptSubmit --ack"}]}
        ]
    }
}


def _command(console_script: str, module: str) -> tuple[str, list[str]]:
    """Command and args that run an agent-bus entry point: the console script installed beside this Python (so a
    pipx or venv install wins over an older copy on PATH), else one on PATH, else `python -m`."""
    sibling = Path(sys.executable).parent / console_script
    if sibling.is_file() and os.access(sibling, os.X_OK):
        return str(sibling), []
    found = shutil.which(console_script)
    return (found, []) if found else (sys.executable, ["-m", module])


def _strip_jsonc(raw: str) -> tuple[str, bool]:
    """Strip // and /* */ comments and trailing commas strictly outside JSON strings.

    Returns (clean_json_text, had_comments).
    """
    no_comments: list[str] = []
    i = 0
    n = len(raw)
    in_str = False
    escaped = False
    had_comments = False
    while i < n:
        ch = raw[i]
        if in_str:
            no_comments.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            no_comments.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and raw[i + 1] == "/":
            had_comments = True
            i += 2
            while i < n and raw[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and raw[i + 1] == "*":
            had_comments = True
            end = raw.find("*/", i + 2)
            if end < 0:
                raise core.AgentBusError("invalid_json", "Unterminated /* comment in JSONC file")
            i = end + 2
            continue
        no_comments.append(ch)
        i += 1

    text = "".join(no_comments)
    out: list[str] = []
    i = 0
    n = len(text)
    in_str = False
    escaped = False
    while i < n:
        ch = text[i]
        if in_str:
            out.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_str = False
            i += 1
            continue
        if ch == '"':
            in_str = True
            out.append(ch)
            i += 1
            continue
        if ch == ",":
            j = i + 1
            while j < n and text[j] in " \t\r\n":
                j += 1
            if j < n and text[j] in "}]":
                i += 1
                continue
        out.append(ch)
        i += 1
    return "".join(out), had_comments


def _check_not_symlinked(target: Path, home: Path) -> None:
    """Refuse a symlinked target or a symlinked directory between `home` and the target. Links above `home`, such
    as a relocated /home, are the user's own layout."""
    below_home = [target, *(p for p in target.parents if home in p.parents)]
    if any(p.is_symlink() for p in below_home):
        raise core.AgentBusError("unsafe_target", f"Refusing symlink target: {target}")


def _atomic_write_text(target: Path, text: str, home: Path) -> None:
    _check_not_symlinked(target, home)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".agent-bus-install-", dir=target.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_name, target.stat().st_mode & 0o777 if target.exists() else core.PRIVATE_FILE_MODE)
        os.replace(tmp_name, target)
    finally:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)


def _load_json_object(target: Path, *, jsonc: bool, strip_comments: bool) -> dict:
    if not target.exists():
        return {}
    raw = target.read_text(encoding="utf-8").strip()
    if not raw:
        return {}
    text = raw
    if jsonc:
        text, had_comments = _strip_jsonc(raw)
        if had_comments and not strip_comments:
            raise core.AgentBusError(
                "jsonc_comments_present",
                f"{target}: contains comments that a JSON rewrite would drop; rerun with --strip-comments to allow",
            )
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise core.AgentBusError("invalid_json", f"{target}: cannot parse JSON ({exc})") from exc
    if not isinstance(data, dict):
        raise core.AgentBusError("invalid_json", f"{target}: expected top-level JSON object")
    return data


def _plan_merge(
    target: Path, home: Path, section_key: str, entry: dict, *, jsonc: bool = False, strip_comments: bool = False
) -> tuple[dict, bool]:
    """Return (new file content, changed) with `entry` set under data[section_key]["agent-bus"]."""
    _check_not_symlinked(target, home)
    data = _load_json_object(target, jsonc=jsonc, strip_comments=strip_comments)
    section = data.setdefault(section_key, {})
    if not isinstance(section, dict):
        raise core.AgentBusError("invalid_json", f"{target}: {section_key!r} is not a JSON object")
    changed = section.get(SERVER_NAME) != entry
    section[SERVER_NAME] = entry
    return data, changed


def plan(home: Path, targets: list[str], *, strip_comments: bool = False) -> dict:
    """Everything `install` would do: JSON files to merge, CLI commands to run, files to copy, snippets to show."""
    mcp_cmd, mcp_args = _command("agent-bus-mcp", "agent_bus.mcp")
    hook_cmd, hook_args = _command("agent-bus-agy-hook", "agent_bus.agy_hook")
    files: list[dict] = []
    commands: dict[str, list[str]] = {}
    copies: list[dict] = []
    notes: dict[str, object] = {}
    for harness in targets:
        if harness == "agy":
            files.append({"path": home / ".gemini/config/mcp_config.json", "section": "mcpServers", "entry": {"command": mcp_cmd, "args": mcp_args}})
            hook = shlex.join([hook_cmd, *hook_args])
            files.append({
                "path": home / ".gemini/config/hooks.json",
                "top_level_group": {
                    event: [{"type": "command", "command": f"{hook} {event}", "timeout": 10}] for event in ("SessionStart", "PreInvocation")
                },
            })
        elif harness == "opencode":
            files.append({
                "path": home / ".config/opencode/opencode.jsonc", "section": "mcp", "jsonc": True,
                "entry": {"type": "local", "command": [mcp_cmd, *mcp_args], "enabled": True},
            })
        elif harness == "devin":
            files.append({
                "path": home / ".config/devin/mcp_config.json", "section": "mcpServers",
                "entry": {"command": mcp_cmd, "args": mcp_args, "transport": "stdio"},
            })
        elif harness == "claude":
            commands["claude"] = ["claude", "mcp", "add", "--scope", "user", SERVER_NAME, "--", mcp_cmd, *mcp_args]
            notes["claude_hook"] = f"Merge into ~/.claude/settings.json to inject waiting messages: {json.dumps(CLAUDE_HOOK_SNIPPET)}"
        elif harness == "muse":
            commands["muse"] = ["muse", "mcp", "add", SERVER_NAME, "--user", "--", mcp_cmd, *mcp_args]
        elif harness == "omp":
            copies.append({"dest": home / ".omp/agent/extensions" / OMP_EXTENSION_NAME})
    results: list[dict] = []
    for f in files:
        if "top_level_group" in f:
            _check_not_symlinked(f["path"], home)
            data = _load_json_object(f["path"], jsonc=False, strip_comments=False)
            changed = data.get(SERVER_NAME) != f["top_level_group"]
            data[SERVER_NAME] = f["top_level_group"]
        else:
            data, changed = _plan_merge(f["path"], home, f["section"], f["entry"], jsonc=f.get("jsonc", False), strip_comments=strip_comments)
        results.append({"path": f["path"], "data": data, "changed": changed})
    return {"files": results, "commands": commands, "copies": copies, "notes": notes}


def _omp_extension_source() -> str:
    return resources.files(OMP_EXTENSION_PACKAGE).joinpath(OMP_EXTENSION_NAME).read_text(encoding="utf-8")


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("harness", nargs="*", metavar="HARNESS", help=f"Harnesses to configure (default: all of {', '.join(INSTALLABLE)})")
    parser.add_argument("--apply", action="store_true", help="Write the changes (default: preview only)")
    parser.add_argument("--home", type=Path, default=Path.home(), help="Home directory that holds the harness configs")
    parser.add_argument("--strip-comments", action="store_true", help="Allow rewriting opencode.jsonc even though comments are lost")


def run(args: argparse.Namespace) -> int:
    targets = list(args.harness) or list(INSTALLABLE)
    unknown = [t for t in targets if t not in INSTALLABLE]
    if unknown:
        raise core.AgentBusError("invalid_params", f"Unknown harness {unknown}; choose from {', '.join(INSTALLABLE)}")
    if set(targets) & {"claude", "muse"} and args.home.resolve() != Path.home().resolve():
        raise core.AgentBusError(
            "invalid_params", "claude and muse are configured through their own CLIs, which always use your real home; drop --home or omit them"
        )
    result = plan(args.home, targets, strip_comments=args.strip_comments)
    verb = "Applying" if args.apply else "Preview (pass --apply to write)"
    print(f"{verb}:")
    for f in result["files"]:
        state = "up to date" if not f["changed"] else ("written" if args.apply else "would change")
        if args.apply and f["changed"]:
            _atomic_write_text(f["path"], json.dumps(f["data"], indent=2, ensure_ascii=False) + "\n", args.home)
        print(f"  {f['path']}: {state}")
    for c in result["copies"]:
        dest: Path = c["dest"]
        current = dest.read_text(encoding="utf-8") if dest.is_file() else None
        source = _omp_extension_source()
        state = "up to date" if current == source else ("written" if args.apply else "would change")
        if args.apply and current != source:
            _atomic_write_text(dest, source, args.home)
        print(f"  {dest}: {state}")
    failed = False
    for name, cmd in result["commands"].items():
        print(f"  {name}: {' '.join(cmd)}")
        if args.apply:
            if not shutil.which(cmd[0]):
                print(f"    skipped: {cmd[0]} not found on PATH", file=sys.stderr)
                continue
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=CLI_TIMEOUT_S, check=False)
            print(f"    {'ok' if proc.returncode == 0 else 'failed: ' + (proc.stderr.strip() or proc.stdout.strip())}")
            failed = failed or proc.returncode != 0
    for note in result["notes"].values():
        print(f"  note: {note}")
    return 1 if failed else 0
