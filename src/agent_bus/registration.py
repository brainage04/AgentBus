"""Build the `register` request for the harness a process runs in. Shared by the CLI and the MCP server."""
from __future__ import annotations

import os

from . import core

DEFAULT_CSRF_ENV = "ANTIGRAVITY_CSRF_TOKEN"
DEFAULT_PUSH_TOKEN_ENV = "AGENT_BUS_PUSH_TOKEN"


def build_register_params(
    env: dict[str, str],
    *,
    harness: str | None = None,
    peer_id: str | None = None,
    name: str | None = None,
    session_id: str | None = None,
    pid: int | None = None,
    cwd: str | None = None,
    endpoint_kind: str | None = None,
    endpoint_ref: str | None = None,
    agy_ls_address: str | None = None,
    agy_csrf_token_env: str = DEFAULT_CSRF_ENV,
    push_token_env: str = DEFAULT_PUSH_TOKEN_ENV,
    keep_agentapi_endpoint: bool = False,
) -> dict:
    host_pid = None
    if not harness:
        harness, host_pid = core.detect_hosting_harness(env=env)
    if pid is None:
        pid = host_pid if host_pid is not None else core.find_harness_pid(harness)
    env_session = core.session_id_from_env(harness, env)
    session_id = session_id or env_session or core.pid_session_id(harness, pid)
    explicit_session = bool(env_session)

    if not endpoint_kind:
        ls_addr = agy_ls_address or env.get("ANTIGRAVITY_LS_ADDRESS")
        if harness == "agy" and ls_addr and env.get(agy_csrf_token_env):
            endpoint_kind = "agy_agentapi"
        elif harness == "omp" and endpoint_ref:
            endpoint_kind = "omp_socket"
        elif harness == "muse" and explicit_session:
            endpoint_kind = "muse_cli"
        elif harness == "opencode" and explicit_session and (endpoint_ref or env.get("OPENCODE_SERVER_URL")):
            endpoint_kind = "opencode_api"
            endpoint_ref = endpoint_ref or env.get("OPENCODE_SERVER_URL")
        else:
            endpoint_kind = "mailbox_only"

    secrets: dict[str, str] | None = None
    if endpoint_kind == "agy_agentapi":
        ls_addr = (agy_ls_address or env.get("ANTIGRAVITY_LS_ADDRESS", "")).strip()
        csrf = env.get(agy_csrf_token_env, "").strip()
        if not ls_addr or not csrf:
            raise core.AgentBusError(
                "missing_agy_credentials",
                f"agy_agentapi needs ANTIGRAVITY_LS_ADDRESS and {agy_csrf_token_env} in the environment. "
                "agy sets them for commands the agent runs, not for hooks.",
            )
        endpoint_ref, secrets = ls_addr, {"csrf_token": csrf}
    elif endpoint_kind == "omp_socket":
        token = env.get(push_token_env, "").strip()
        if not token:
            raise core.AgentBusError("missing_omp_push_token", f"omp_socket requires {push_token_env} in the environment")
        secrets = {"push_token": token}

    return {
        "peer_id": peer_id or env.get("AGENT_BUS_PEER_ID", "").strip() or f"{harness}:{session_id}",
        "name": name or env.get("AGENT_BUS_NAME", "").strip() or None,
        "harness": harness,
        "session_id": session_id,
        "pid": pid,
        "cwd": cwd or os.getcwd(),
        "endpoint_kind": endpoint_kind,
        "endpoint_ref": endpoint_ref,
        "secrets": secrets,
        "keep_agentapi_endpoint": keep_agentapi_endpoint,
    }
