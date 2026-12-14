# Changelog

## 0.1.0 (unreleased)

First public release, extracted from a private setup with its history.

- One daemon (`agent-busd`) with a Unix socket, SQLite peer roster and mailbox, and push delivery to omp, `agy`, Muse and opencode.
- Clients: `agent-bus` CLI, `agent-bus-mcp` stdio MCP server, omp extension and `agy` hook. `agent-bus install` configures them.
- The runtime directory defaults to `/run/user/<uid>/agent-bus` when `XDG_RUNTIME_DIR` is missing, so Muse works without extra configuration.
- A push that Muse refuses for a headless session is reported as `queued_mailbox` instead of `failed`.
- The omp extension honors `AGENT_BUS_NAME`.
- Peers can be acted on only by processes in the peer's process tree, up to the nearest harness process. Only live peers have a mailbox, and mail addressed to a peer is deleted when it leaves.
- A peer ID, session ID or name cannot equal a value of another kind on a different live peer. A sender that is not a live peer always shows as `peer=cli harness=cli`.
- Message headers put the peer ID and harness before a quoted display name. Every body line is prefixed with `| `.
- Peer, session and message IDs are limited to letters, digits and `. _ : @ -`.
- The daemon runs the code of the client that started it and ignores that client's `PYTHONPATH`.
- Delivered messages are framed. Names lose brackets, headers reject control and zero-width characters, and body lines that imitate the frame are escaped.
- Acknowledged messages expire after 7 days and all messages after 30 days.
