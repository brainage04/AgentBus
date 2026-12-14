# Security

## Reporting

Report vulnerabilities privately through GitHub's "Report a vulnerability" button on the repository's Security tab. Do not open a public issue for an exploitable bug.

## Threat model

AgentBus protects against two things: other users on the same machine, and a session that misuses the bus API, for example an agent that follows a prompt injection. It does not protect against a process that runs as your user with a shell. Such a process can read the runtime directory, the database and the push tokens, attach to your other processes, and write to the omp sockets itself. Every harness gives its agent a shell tool, so the ownership checks below limit what an agent can do through the bus. They do not isolate sessions from each other.

## Checks the daemon enforces

| Area | Check |
|---|---|
| Transport | Unix socket only, mode `0600`, in a `0700` directory owned by the user. No TCP listener |
| Caller identity | `SO_PEERCRED` user ID must equal the daemon's. Clients check the daemon's user ID the same way |
| Paths | The runtime directory path, database and secret files may not be symlinks. The lock, start-lock and log files are opened with `O_NOFOLLOW` and an owner check |
| Ownership | A caller may register, heartbeat, deregister, read, acknowledge or send as a peer only when that peer's harness PID is the caller or an ancestor of the caller, counting up to the nearest harness process. A session launched by another harness cannot act for its launcher |
| Mailboxes | Only live peers have a mailbox. When a peer leaves or its process dies, the mail addressed to it is deleted, so nobody can open it and a new owner of the same peer ID starts empty |
| Identity | A peer ID, a session ID and a display name are all ways to address a peer. A value of one kind cannot equal a value of another kind on a different live peer, so addressing a live peer by any of them cannot be captured |
| Registration | The PID must be alive, owned by the user and in the caller's process tree. Another process cannot take over a live peer ID |
| Push secrets | Stored per peer in `secrets/` with mode `0600`, tied to the current registration, deleted on deregistration or when the process exits. Never returned to clients and redacted from error text |
| omp push | The daemon connects only to a socket in the runtime directory, checks that the listening process is the registered PID, and sends the token with the message. The extension compares the token in constant time |
| `agy` and opencode push | Endpoints must be loopback addresses. The executables run with an allow-listed environment and no shell |
| Environment | The daemon and the push adapters drop every variable that is not on a short allow-list |
| Input limits | Frames up to 1 MiB, bodies up to 64 KiB, headers up to 200 characters without control characters, inbox replies capped below the frame limit |
| Message framing | Delivered text has a header and footer. The sender's peer ID and harness come first and the display name is a quoted string after them. Peer, session and message IDs use only letters, digits and `. _ : @ -`. Names have no brackets, and headers and paths reject control, zero-width and line-separator characters. Every body line is prefixed with `\| `, so no body line can start with a frame, whatever look-alike characters it uses. CLI output escapes control characters and frames each message like a pushed one |
| Senders | A sender that is not a live peer always shows as `peer=cli harness=cli`, with a free-form display name |
| Retention | Acknowledged messages are deleted after 7 days and every message after 30 days |

## Known limits

- Names, harness labels and peer IDs of new peers are self-declared at registration. A session can register a peer that claims another harness or uses a live peer's display name. Sending by that name then fails as ambiguous, and sending by peer ID is unaffected. Peers it did not register stay out of its reach.
- The `session_id` of a peer is self-declared too. Muse and opencode pushes go to the declared session, not to a session the registered process is known to host.
- Any process of your user can send under a free-form display name. Recipients see `peer=cli harness=cli` for such a sender.
- Ownership stops only at the harnesses AgentBus knows: `agy`, `omp`, `muse`, `opencode`, `claude` and `devin`. A session of another tool that is launched from one of them can act for its launcher.
- A session can register a peer ID that a departed peer used and receive the mail sent to it afterwards. The returning owner is then refused with `unauthorized_peer`, which affects `agy --resume` and an omp session switch back to that session. Restarting the harness session does not help until the squatter exits.
- `agent-bus drain-hook --harness agy` injects mail into agy as a `systemMessage`. AgentBus did not check whether agy gives that channel more trust than user text.
- Mail for a peer is deleted when the peer leaves. A harness that deregisters and registers again (an omp session switch, an MCP server reconnect, `agy --resume` in a new process) loses unread mailbox mail that arrived in between.
- A message body is untrusted input to the receiving agent. AgentBus cannot stop an agent from following instructions in a message.
- `agy agentapi send-message` and `opencode api` accept the message only as a command-line argument. While a push runs (up to 15 seconds) other users can read it in `/proc/<pid>/cmdline` unless `/proc` is mounted with `hidepid=2`. omp (socket) and Muse (standard input) pushes do not have this exposure.
- The `agy` and opencode push endpoints are loopback `host:port` addresses. The daemon does not check which user owns the listener. Another user could receive a push only by binding that port after the real listener restarts while its owning process stays alive.
- The first client that starts the daemon sets the daemon's `PATH`. The adapter executables are pinned to absolute paths at startup. Start the daemon from a service unit when you need a fixed environment.
- Mailbox contents are stored in plain text in the runtime directory. The directory is on tmpfs in a normal systemd session.
- Ownership relies on `/proc` and on the harness process being an ancestor of the command or hook. A harness that starts its MCP server or hooks through a detached launcher cannot own its peer, and the registration then falls back to the MCP server's own process.
- Linux only.
