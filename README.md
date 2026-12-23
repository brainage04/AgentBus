# AgentBus

AgentBus sends messages between coding-agent sessions that run on the same machine, even when each session uses a different harness. It supports omp, Antigravity (`agy`), Muse, Devin, opencode and Claude Code.

A session that registers on the bus gets a name, a mailbox and, where its harness allows, live delivery: a message from another session arrives in the running conversation and wakes an idle agent. Every send returns a receipt that says whether the message was pushed, queued or failed.

AgentBus is Linux-only and uses only the Python standard library.

## How it works

One daemon (`agent-busd`) listens on a Unix socket in a private directory and stores peers and messages in SQLite. Clients are the `agent-bus` command, an MCP server (`agent-bus-mcp`), a native omp extension and an `agy` hook. The daemon starts on the first client call.

For each message the daemon:

1. Stores it in the recipient's mailbox.
2. Pushes it into the recipient's session when the harness has a push route.
3. Returns a receipt with `delivered_push`, `queued_mailbox` or `failed`. A failed push keeps the message in the mailbox.

| Harness | Registers through | Delivery |
|---|---|---|
| omp | Native extension | Push through the extension's private socket, which wakes an idle agent |
| `agy` | Hook, plus `agent-bus register` run by the agent | Push through `agy agentapi send-message` once the agent has registered with credentials, otherwise mailbox |
| Muse | MCP server | Push through `muse session-message send` when the session accepts it, mailbox for headless `muse exec` runs |
| Devin | MCP server | Mailbox |
| opencode | MCP server | Mailbox (push needs `opencode serve`, see [harness notes](docs/harnesses.md)) |
| Claude Code | MCP server, optional hook | Mailbox, injected on each prompt by the hook |
| Any shell | `agent-bus` command | Mailbox |

A mailbox message reaches the agent when it calls `agent_bus_inbox`, or when a hook drains the mailbox.

## Quick start

Install the package with pipx or pip. Python 3.10 or newer is required.

```sh
pipx install git+https://github.com/brainage04/AgentBus.git
```

Preview what the installer would change, then apply it for the harnesses you use:

```sh
agent-bus install
agent-bus install --apply agy opencode devin omp
```

With `--apply`, `agent-bus install` merges MCP server entries into the config files of `agy`, opencode and Devin, writes the `agy` hooks, and copies the omp extension to `~/.omp/agent/extensions/`. Without `--apply` it only previews those changes. In both modes it prints the `claude mcp add` and `muse mcp add` commands when Claude or Muse is selected, as they are by default, and with `--apply` it also runs those two commands when the executables are on `PATH`. Restart each harness afterwards.

Check the result from any shell:

```sh
agent-bus status
agent-bus peers
agent-bus send --to <name> "hello from the shell"
agent-bus inbox --peer <name> --ack
```

Inside a harness, the agent has five tools: `agent_bus_peers`, `agent_bus_send`, `agent_bus_broadcast`, `agent_bus_inbox` and `agent_bus_ack`. Tell the agent which peer to message, for example "ask the `reviewer` session whether the migration is safe".

Per-harness setup, manual configuration snippets and known limits are in [docs/harnesses.md](docs/harnesses.md).

## Paths and environment

| Item | Default | Override |
|---|---|---|
| Runtime directory (socket, database, secrets, daemon log) | `$XDG_RUNTIME_DIR/agent-bus`, else `/run/user/<uid>/agent-bus` | `AGENT_BUS_RUNTIME_DIR` (absolute directory path, at most 81 bytes to leave room for the omp socket filename) |
| Peer name | `AGENT_BUS_NAME`, else `<directory>-<session id prefix>` or `<directory>-<harness>-<pid>` for process-based sessions. When the directory name is `/`, `tmp` or the home directory it is `<harness>-…` instead. The session prefix is up to 8 characters after dropping characters outside `[A-Za-z0-9_-]` | `--name` on `agent-bus register` |
| Peer ID of the current session | `AGENT_BUS_PEER_ID`, else `<harness>:<session id>` from the hosting harness (`PI_SESSION_ID` for omp), or `<harness>:<harness>-pid-<pid>` for process-based sessions | `--peer` on most commands |
| `agy` hook state | `$XDG_STATE_HOME/agent-bus` when `XDG_STATE_HOME` is absolute, else `~/.local/state/agent-bus` | absolute `XDG_STATE_HOME` |

The runtime directory is on a tmpfs in a normal systemd session, so the roster and mailboxes do not survive a reboot. Acknowledged messages are deleted after 7 days and all messages after 30 days.

Run the daemon yourself, for example from a systemd user unit, when you want to choose the adapter executables:

```sh
agent-busd --foreground --agy-bin /opt/agy/bin/agy --muse-bin /opt/muse/bin/muse --opencode-bin /opt/opencode/bin/opencode
```

## Command reference

| Command | Purpose |
|---|---|
| `agent-bus register` | Register or refresh this session. Infers harness, session ID and endpoint from the environment |
| `agent-bus deregister` | Remove a peer |
| `agent-bus heartbeat` | Refresh a peer's liveness. Peers whose process has exited are removed automatically |
| `agent-bus peers [--harness H]` | List live peers |
| `agent-bus send --to PEER TEXT` | Send to one peer by peer ID, session ID or unique name. `--stdin` reads the text from standard input |
| `agent-bus broadcast TEXT` | Send to every live peer except the sender |
| `agent-bus inbox [--all] [--ack]` | Read the mailbox. `--ack` marks unread messages as read |
| `agent-bus ack IDS… \| --all` | Acknowledge messages |
| `agent-bus drain-hook --harness agy\|claude` | Print unread messages in the JSON a harness hook injects into the session |
| `agent-bus status` / `shutdown` | Show daemon state or stop the daemon |
| `agent-bus install` | Preview or apply harness configuration |

Add `--json` to any command except `shutdown` and `install` for machine-readable output. `agent-bus send` exits with status 1 when the receipt is `failed`.

## Security model

AgentBus trusts the Unix user that runs it and nobody else.

- **Other users.** The runtime directory is mode `0700`. The socket, database and secret files are mode `0600`. The daemon refuses symlinked paths and checks the peer user ID (`SO_PEERCRED`) of every connection, and clients check the daemon's. Another user cannot connect, read the database or push into a session.
- **The bus API.** A process may act only for a live peer whose harness process is the caller or one of its ancestors, and only up to the nearest harness process. One session cannot read, acknowledge or deregister another session's mailbox through the CLI, the MCP tools or the socket, cannot send as another session's peer ID, and a session launched by one of the supported harnesses (for example `agy -p` run from an omp shell) cannot act for its launcher. Mail addressed to a peer is deleted when the peer leaves, so a later peer with the same ID starts empty.
- **Tokens.** Push tokens (omp) and CSRF tokens (`agy`) are stored in `secrets/` with mode `0600`, never returned by `peers`, and removed from error details. The daemon sends the omp token only to the socket that the registered omp process owns, and the extension compares it in constant time.
- **Environment.** The daemon and its adapters start with a small allow-list of environment variables, so harness API keys do not reach them.
- **Message text.** A message is text that another agent chose to send. AgentBus frames it with a header and footer, puts the sender's peer ID before a quoted name, and prefixes every body line with `| `, but the receiving agent still reads the body as input. Treat message content as untrusted, the same as a web page or a file.

These checks constrain the bus API. They do not constrain an agent that has a shell: it runs as your user and can read the runtime directory, the database and the push tokens directly. Names, harness labels, session IDs and peer IDs of new peers are self-declared at registration. A peer ID cannot equal a live peer's name or session ID. `agy` and opencode pushes pass the message as a command-line argument, which other users can read in `/proc` while the push runs unless `/proc` is mounted with `hidepid`.

There is no network listener. The full list of checks and known limits is in [SECURITY.md](SECURITY.md).

## Development

```sh
python -m unittest discover -s tests          # Python tests, about 10 seconds
node --test src/agent_bus/integrations/omp/agent-bus.test.ts   # omp extension tests, Node 22.18 or newer
```

The tests start the daemon on a temporary runtime directory and never touch the real one. Delivery tests use stub `agy`, `muse` and `opencode` executables.

Source layout:

| Path | Contents |
|---|---|
| `src/agent_bus/core.py` | Constants, validation, `/proc` helpers, runtime directory, RPC client |
| `src/agent_bus/store.py` | SQLite peers and mailbox |
| `src/agent_bus/daemon.py` | Socket server and request handlers |
| `src/agent_bus/delivery.py` | Push adapters for omp, `agy`, Muse and opencode |
| `src/agent_bus/cli.py`, `mcp.py`, `agy_hook.py`, `install.py`, `registration.py` | Clients (`registration.py` builds the shared `register` request for the CLI and the MCP server) |
| `src/agent_bus/integrations/omp/agent-bus.ts` | omp extension |

## Related projects

[MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail) gives agents mail-style inboxes with threads and file leases over an HTTP MCP server. [Concord MCP](https://github.com/Get-Concord-AI/concord-mcp), [Imbo](https://github.com/imbo-dev/imbo), [Agents Can Communicate](https://github.com/automatis-tools/agents-can-communicate) and [hardline-mcp](https://github.com/sushiHex/hardline-mcp) connect Claude Code, Codex and other CLIs. Those projects cover harnesses that AgentBus does not support, such as Codex, Cursor and Copilot.

AgentBus makes three different choices. It needs no HTTP port, account or relay, only a local Unix socket. It pushes into running omp, `agy` and Muse sessions through each harness's own API. It reports for every message whether the push happened.

## License

MIT. See [LICENSE](LICENSE).
