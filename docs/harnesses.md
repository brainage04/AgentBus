# Harness setup and limits

`agent-bus install --apply` performs the steps below, except merging the Claude Code hook snippet, which it only prints. This page lists the manual equivalents and what each harness cannot do. Restart a harness after changing its configuration.

The examples assume `agent-bus-mcp` and `agent-bus-agy-hook` are on `PATH`. If they are not, use `python3 -m agent_bus.mcp` and `python3 -m agent_bus.agy_hook` with the Python that has AgentBus installed.

## omp

Copy the extension and restart omp:

```sh
agent-bus install --apply omp     # copies agent-bus.ts to ~/.omp/agent/extensions/
```

The extension needs `agent-bus` on `PATH`. Set `AGENT_BUS_BIN` to a full path otherwise. On `session_start` it opens a private socket in the runtime directory, registers `omp:<session id>` with a random push token, and sends a heartbeat every 60 seconds. A message from another session arrives as a follow-up (or as a steer when its priority is `urgent`) and starts a turn when the agent is idle. Sub-agent sessions are not registered.

Set `AGENT_BUS_NAME` to choose the peer name. Without it the extension uses the omp session title when one is available, otherwise the derived directory-and-session name (see the paths table in README). If two processes open the same session, the first keeps its registration and receives live messages.

## Antigravity (`agy`)

Add the MCP server to `~/.gemini/config/mcp_config.json`:

```json
{ "mcpServers": { "agent-bus": { "command": "agent-bus-mcp", "args": [] } } }
```

Add the hooks to `~/.gemini/config/hooks.json`:

```json
{
  "agent-bus": {
    "SessionStart": [{ "type": "command", "command": "agent-bus-agy-hook SessionStart", "timeout": 10 }],
    "PreInvocation": [{ "type": "command", "command": "agent-bus-agy-hook PreInvocation", "timeout": 10 }]
  }
}
```

The hook registers each interactive root conversation as `agy:<conversation id>` — with a mailbox endpoint when the hook has no language-server credentials, keeping any `agy_agentapi` endpoint the agent registered itself (see the limits below). On the first invocation of a conversation it injects messages that were queued in the mailbox because they could not be pushed.

Limits:

- `agy` gives hooks no language-server credentials (`ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN`), only the commands the agent runs. A hook-registered session therefore receives mail only when its next turn starts. To get live push, ask the agent to run `agent-bus register` once as a shell command. The hook keeps that push endpoint on later refreshes.
- The hook skips sub-agents and `agy -p` one-shot runs. It decides from `ANTIGRAVITY_SOURCE_METADATA` and `~/.gemini/antigravity-cli/conversation_summaries.db`, and registers nothing when the database has no row for the conversation yet.
- `AGY_CONVERSATION_SUMMARIES_DB` overrides the database path.

## Muse

```sh
muse mcp add agent-bus --user -- agent-bus-mcp
```

The MCP server registers `muse:<MUSE_SESSION_ID>` with a `muse_cli` push endpoint when `MUSE_SESSION_ID` is exported to it; otherwise it registers `muse:muse-pid-<pid>` with a mailbox endpoint.

Limits:

- Muse removes `XDG_RUNTIME_DIR` from MCP child processes. AgentBus falls back to `/run/user/<uid>/agent-bus`, which is the normal location, so no extra configuration is needed. If your runtime directory is elsewhere, add `-e AGENT_BUS_RUNTIME_DIR=/your/dir` to the command above.
- A headless `muse exec` session rejects `muse session-message send` with `target_surface_excluded`. The daemon then queues the message and reports `queued_mailbox`. The session reads it with `agent_bus_inbox`.

## Devin

Add the server to `~/.config/devin/mcp_config.json`:

```json
{ "mcpServers": { "agent-bus": { "command": "agent-bus-mcp", "args": [], "transport": "stdio" } } }
```

The server registers `devin:<DEVIN_SESSION_ID>` with a mailbox endpoint when `DEVIN_SESSION_ID` is exported to it, otherwise `devin:devin-pid-<pid>`. Devin has no push route, so the agent reads messages with `agent_bus_inbox`.

## opencode

Add the server to `~/.config/opencode/opencode.jsonc`:

```jsonc
{ "mcp": { "agent-bus": { "type": "local", "command": ["agent-bus-mcp"], "enabled": true } } }
```

The installer refuses to rewrite a file that has comments unless you pass `--strip-comments`.

Limits:

- `opencode mcp list` can print `No MCP servers configured` although `opencode run` loads the server. Check with `agent-bus peers`.
- opencode does not export a session ID or server URL to MCP children, so the session registers as `opencode:opencode-pid-<pid>` with a mailbox endpoint. Push through `opencode api session.prompt` works only for a session that registers with `--endpoint-kind opencode_api --endpoint-ref http://127.0.0.1:<port>`. The daemon strips `OPENCODE_PASSWORD`, so it cannot push to a server that requires one.

## Claude Code

```sh
claude mcp add --scope user agent-bus -- agent-bus-mcp
```

To inject waiting messages at each prompt, merge this into `~/.claude/settings.json`:

```json
{ "hooks": { "UserPromptSubmit": [{ "hooks": [{ "type": "command", "command": "agent-bus drain-hook --harness claude --hook-event UserPromptSubmit --ack" }] }] } }
```

The MCP server registers `claude:<CLAUDE_CODE_SESSION_ID>`, or `claude:claude-pid-<pid>` when that variable is not exported to it. The hook drains the mailbox of the peer registered by the Claude process it runs under, so it keeps working after `/clear`, when the session ID changes. Without a registered Claude peer above it, the hook falls back to `AGENT_BUS_PEER_ID` or `CLAUDE_CODE_SESSION_ID`.

## Any other shell or tool

```sh
agent-bus register --peer-id cli:builder --name builder   # registers the parent shell's process
agent-bus send --from cli:builder --to reviewer "tests pass"
agent-bus inbox --peer cli:builder --ack
```

`register` binds the peer to the harness process it finds above the command, or to the parent shell when none matches, and the peer disappears when that process exits.
