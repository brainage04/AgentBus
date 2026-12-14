// agent-bus extension for omp: registers each interactive omp session as a bus peer, listens on a private
// per-session Unix socket (authenticated by a per-session push token) for instant delivery through pi.sendMessage,
// and exposes the agent_bus_* tools inside omp.
import type { ExtensionAPI, ExtensionContext } from "@oh-my-pi/pi-coding-agent";
import { execFile, spawnSync } from "node:child_process";
import * as crypto from "node:crypto";
import * as fs from "node:fs";
import * as net from "node:net";
import * as path from "node:path";

export const BUS_CUSTOM_TYPE = "agent-bus";
const BUS_DETAILS_KEY = "agentBus";
const DEFAULT_AGENT_BUS_BIN = "agent-bus";
const MAX_FRAME_BYTES = 1024 * 1024;
const HEARTBEAT_INTERVAL_MS = 60_000;
const CLI_TIMEOUT_MS = 20_000;
const SOCKET_IDLE_TIMEOUT_MS = 5_000;
const PRIVATE_DIR_MODE = 0o700;
const PRIVATE_FILE_MODE = 0o600;
const SOCKET_HASH_CHARS = 16;
const MAX_SOCKET_PATH_BYTES = 107;
const PUSH_TOKEN_BYTES = 32;
const HARNESSES = ["agy", "omp", "muse", "opencode", "claude", "devin", "cli"];

export interface IncomingBusFrame {
	type: string;
	push_token?: string;
	formatted?: string;
	message?: {
		msg_id?: string;
		sender_name?: string;
		sender_harness?: string;
		subject?: string;
		body?: string;
		priority?: string;
	};
}

export function resolveRuntimeDir(env: NodeJS.ProcessEnv = process.env): string | null {
	const override = env.AGENT_BUS_RUNTIME_DIR?.trim();
	if (override) return path.isAbsolute(override) ? override : null;
	const xdg = env.XDG_RUNTIME_DIR?.trim() || (typeof process.getuid === "function" ? `/run/user/${process.getuid()}` : "");
	if (!xdg || !path.isAbsolute(xdg)) return null;
	return path.join(xdg, "agent-bus");
}

function hasSymlinkComponent(targetPath: string): boolean {
	const resolved = path.resolve(targetPath);
	const parts = resolved.split(path.sep).filter(Boolean);
	let cur = path.sep;
	for (const part of parts) {
		cur = path.join(cur, part);
		try {
			if (fs.lstatSync(cur).isSymbolicLink()) return true;
		} catch {
			break;
		}
	}
	return false;
}

function ensurePrivateDir(dirPath: string): boolean {
	if (hasSymlinkComponent(dirPath)) return false;
	fs.mkdirSync(dirPath, { recursive: true, mode: PRIVATE_DIR_MODE });
	const st = fs.lstatSync(dirPath);
	if (!st.isDirectory() || st.isSymbolicLink()) return false;
	if (typeof process.getuid === "function" && st.uid !== process.getuid()) return false;
	fs.chmodSync(dirPath, PRIVATE_DIR_MODE);
	return true;
}

export function socketPathForSession(runtimeDir: string, sessionId: string): string {
	const hash = crypto.createHash("sha256").update(`${process.pid}:${sessionId}`).digest("hex").slice(0, SOCKET_HASH_CHARS);
	return path.join(runtimeDir, `omp-${hash}.sock`);
}

function agentBusBin(env: NodeJS.ProcessEnv = process.env): string {
	return env.AGENT_BUS_BIN?.trim() || DEFAULT_AGENT_BUS_BIN;
}

function runBusCliAsync(
	args: string[],
	cwd: string,
	env: NodeJS.ProcessEnv = process.env,
): Promise<{ code: number; stdout: string; stderr: string }> {
	return new Promise(resolve => {
		execFile(
			agentBusBin(env),
			args,
			{ cwd, env, encoding: "utf8", timeout: CLI_TIMEOUT_MS, maxBuffer: MAX_FRAME_BYTES },
			(error, stdout, stderr) => {
				const code = error && typeof (error as { code?: unknown }).code === "number"
					? Number((error as { code: number }).code)
					: error ? 1 : 0;
				resolve({ code, stdout: stdout ?? "", stderr: stderr ?? (error ? String(error.message) : "") });
			},
		);
	});
}

function runBusCliSync(
	args: string[],
	cwd: string,
	env: NodeJS.ProcessEnv = process.env,
): { status: number | null; stdout: string; stderr: string } {
	const r = spawnSync(agentBusBin(env), args, {
		cwd,
		env,
		encoding: "utf8",
		timeout: CLI_TIMEOUT_MS,
	});
	return { status: r.error ? null : r.status, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
}

function tokensEqual(expected: string, provided: unknown): boolean {
	if (typeof provided !== "string" || !provided) return false;
	const a = Buffer.from(expected, "utf8");
	const b = Buffer.from(provided, "utf8");
	if (a.length !== b.length) return false;
	return crypto.timingSafeEqual(a, b);
}

export function deliverIncomingFrame(
	pi: Pick<ExtensionAPI, "sendMessage">,
	frame: IncomingBusFrame,
	expectedPushToken: string,
): { ok: true; delivery: "followUp" | "steer" } | { ok: false; error: string } {
	if (!frame || frame.type !== "deliver") {
		return { ok: false, error: "unsupported frame type" };
	}
	if (!tokensEqual(expectedPushToken, frame.push_token)) {
		return { ok: false, error: "unauthorized push token" };
	}
	const content =
		typeof frame.formatted === "string" && frame.formatted.trim()
			? frame.formatted.trim()
			: typeof frame.message?.body === "string" && frame.message.body.trim()
				? `[agent-bus from ${frame.message.sender_name ?? "peer"}]\n\n${frame.message.body.trim()}`
				: "";
	if (!content) {
		return { ok: false, error: "empty message content" };
	}
	const deliverAs: "followUp" | "steer" = frame.message?.priority === "urgent" ? "steer" : "followUp";
	pi.sendMessage(
		{
			customType: BUS_CUSTOM_TYPE,
			content,
			display: true,
			attribution: "agent",
			details: {
				[BUS_DETAILS_KEY]: {
					senderName: frame.message?.sender_name,
					senderHarness: frame.message?.sender_harness,
					msgId: frame.message?.msg_id,
				},
			},
		},
		{ deliverAs, triggerTurn: true },
	);
	return { ok: true, delivery: deliverAs };
}

function sessionDisplayName(pi: ExtensionAPI, ctx: ExtensionContext): string | undefined {
	const mgr = ctx?.sessionManager as {
		getSessionName?: () => string | undefined;
		getHeader?: () => { title?: string } | undefined;
	} | undefined;
	const fromMgr = mgr?.getSessionName?.()?.trim() || mgr?.getHeader?.()?.title?.trim();
	const fromPi = typeof pi.getSessionName === "function" ? pi.getSessionName()?.trim() : "";
	return fromMgr || fromPi || undefined;
}

function makeObjectSchema(
	pi: ExtensionAPI,
	props: Record<string, { type: string; description: string; enum?: string[]; optional?: boolean; itemsType?: string }>,
): unknown {
	const tb = (pi as unknown as { typebox?: { Type?: Record<string, (...args: unknown[]) => unknown> } }).typebox?.Type;
	if (tb && typeof tb.Object === "function") {
		const shape: Record<string, unknown> = {};
		for (const [k, spec] of Object.entries(props)) {
			let field: unknown;
			if (spec.enum && typeof tb.Union === "function" && typeof tb.Literal === "function") {
				field = tb.Union(spec.enum.map(v => tb.Literal(v)), { description: spec.description });
			} else if (spec.type === "boolean") {
				field = tb.Boolean({ description: spec.description });
			} else if (spec.type === "integer") {
				field = tb.Integer({ description: spec.description });
			} else if (spec.type === "array") {
				field = tb.Array(tb.String(), { description: spec.description });
			} else {
				field = tb.String({ description: spec.description });
			}
			shape[k] = spec.optional && typeof tb.Optional === "function" ? tb.Optional(field) : field;
		}
		return tb.Object(shape, { additionalProperties: false });
	}

	const jsonProps: Record<string, unknown> = {};
	const required: string[] = [];
	for (const [k, spec] of Object.entries(props)) {
		const entry: Record<string, unknown> = { type: spec.type, description: spec.description };
		if (spec.enum) entry.enum = spec.enum;
		if (spec.type === "array") entry.items = { type: spec.itemsType ?? "string" };
		jsonProps[k] = entry;
		if (!spec.optional) required.push(k);
	}
	return { type: "object", properties: jsonProps, required, additionalProperties: false };
}

interface ActiveRegistration {
	sessionId: string;
	peerId: string;
	cwd: string;
	sockPath: string;
	pushToken: string;
	server: net.Server;
	sockets: Set<net.Socket>;
	heartbeat: ReturnType<typeof setInterval>;
}

export default function agentBusExtension(pi: ExtensionAPI): void {
	let active: ActiveRegistration | null = null;
	let generation = 0;
	let lifecycleChain: Promise<void> = Promise.resolve();
	let exitHookInstalled = false;

	const enqueue = (fn: () => Promise<void>): Promise<void> => {
		const next = lifecycleChain.then(fn, fn);
		lifecycleChain = next.catch(() => {});
		return next;
	};

	const cleanupSocketOnly = (sockPath: string) => {
		try {
			fs.unlinkSync(sockPath);
		} catch {}
	};

	const closeServerImmediate = (server: net.Server, sockets: Set<net.Socket>): Promise<void> => {
		for (const sock of sockets) {
			try {
				sock.destroy();
			} catch {}
		}
		sockets.clear();
		return new Promise<void>(resolve => {
			try {
				server.close(() => resolve());
			} catch {
				resolve();
			}
		});
	};

	const stopActiveInternal = async (deregister: boolean) => {
		const current = active;
		active = null;
		if (!current) return;
		clearInterval(current.heartbeat);
		await closeServerImmediate(current.server, current.sockets);
		cleanupSocketOnly(current.sockPath);
		if (deregister) {
			await runBusCliAsync(["deregister", "--no-autostart", "--peer", current.peerId, "--json"], current.cwd);
		}
	};

	const stopActive = (deregister: boolean): Promise<void> => {
		generation += 1;
		return enqueue(() => stopActiveInternal(deregister));
	};

	const startForSession = (ctx: ExtensionContext): Promise<void> => {
		const myGen = ++generation;
		return enqueue(async () => {
			await stopActiveInternal(true);
			if (myGen !== generation) return;
			if (ctx.agent?.kind === "sub") return;
			const sessionId = ctx.sessionManager?.getSessionId?.();
			const cwd = ctx.cwd || process.cwd();
			if (!sessionId) return;

			const explicitName = process.env.AGENT_BUS_NAME?.trim() || sessionDisplayName(pi, ctx);
			const rdir = resolveRuntimeDir(process.env);
			if (!rdir) return;

			const sockPath = socketPathForSession(rdir, sessionId);
			if (Buffer.byteLength(sockPath) > MAX_SOCKET_PATH_BYTES) {
				ctx.ui.notify(`AgentBus socket path exceeds ${MAX_SOCKET_PATH_BYTES} bytes. Set a shorter AGENT_BUS_RUNTIME_DIR.`, "error");
				return;
			}
			if (!ensurePrivateDir(rdir)) return;
			cleanupSocketOnly(sockPath);

			const pushToken = crypto.randomBytes(PUSH_TOKEN_BYTES).toString("hex");
			const openSockets = new Set<net.Socket>();

			const server = net.createServer(socket => {
				openSockets.add(socket);
				socket.setTimeout(SOCKET_IDLE_TIMEOUT_MS);
				const chunks: Buffer[] = [];
				let totalBytes = 0;
				let finished = false;

				const respond = (obj: Record<string, unknown>) => {
					if (finished) return;
					finished = true;
					try {
						socket.end(`${JSON.stringify(obj)}\n`);
					} catch {}
				};

				socket.on("close", () => {
					openSockets.delete(socket);
				});
				socket.on("timeout", () => {
					respond({ ok: false, error: "socket read timeout" });
					socket.destroy();
				});
				socket.on("data", chunk => {
					if (finished) return;
					const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
					totalBytes += buf.length;
					if (totalBytes > MAX_FRAME_BYTES) {
						respond({ ok: false, error: "frame too large" });
						socket.destroy();
						return;
					}
					chunks.push(buf);
					const combined = Buffer.concat(chunks);
					const nl = combined.indexOf(0x0a);
					if (nl === -1) return;
					const line = combined.subarray(0, nl).toString("utf8").trim();
					try {
						const parsed = JSON.parse(line) as IncomingBusFrame;
						respond(deliverIncomingFrame(pi, parsed, pushToken));
					} catch (err) {
						respond({ ok: false, error: err instanceof Error ? err.message : String(err) });
					}
				});
				socket.on("error", () => {
					openSockets.delete(socket);
				});
			});

			await new Promise<void>((resolve, reject) => {
				server.once("error", reject);
				server.listen(sockPath, () => {
					server.off("error", reject);
					try {
						fs.chmodSync(sockPath, PRIVATE_FILE_MODE);
					} catch {}
					server.unref();
					resolve();
				});
			});

			if (myGen !== generation) {
				await closeServerImmediate(server, openSockets);
				cleanupSocketOnly(sockPath);
				return;
			}

			const peerId = `omp:${sessionId}`;
			const regArgs = [
				"register",
				"--peer-id",
				peerId,
				"--harness",
				"omp",
				"--session-id",
				sessionId,
				"--pid",
				String(process.pid),
				"--cwd",
				cwd,
				"--endpoint-kind",
				"omp_socket",
				"--endpoint-ref",
				sockPath,
				"--json",
			];
			if (explicitName) regArgs.push("--name", explicitName);

			const regEnv = { ...process.env, AGENT_BUS_PUSH_TOKEN: pushToken };
			let reg = await runBusCliAsync(regArgs, cwd, regEnv);
			if (reg.code !== 0 && myGen === generation) {
				reg = await runBusCliAsync(regArgs, cwd, regEnv);
			}
			if (reg.code !== 0 || myGen !== generation) {
				await closeServerImmediate(server, openSockets);
				cleanupSocketOnly(sockPath);
				if (reg.code === 0 && myGen !== generation) {
					await runBusCliAsync(["deregister", "--no-autostart", "--peer", peerId, "--json"], cwd);
				}
				return;
			}

			const heartbeat = setInterval(() => {
				void runBusCliAsync(["heartbeat", "--peer", peerId, "--pid", String(process.pid), "--json"], cwd);
			}, HEARTBEAT_INTERVAL_MS);
			heartbeat.unref();

			active = {
				sessionId,
				peerId,
				cwd,
				sockPath,
				pushToken,
				server,
				sockets: openSockets,
				heartbeat,
			};

			if (!exitHookInstalled) {
				exitHookInstalled = true;
				process.once("exit", () => {
					if (!active) return;
					const current = active;
					active = null;
					clearInterval(current.heartbeat);
					cleanupSocketOnly(current.sockPath);
					try {
						runBusCliSync(["deregister", "--no-autostart", "--peer", current.peerId, "--json"], current.cwd);
					} catch {}
				});
			}
		});
	};

	pi.on("session_start", async (_event, ctx) => {
		try {
			await startForSession(ctx);
		} catch {}
	});

	pi.on("session_switch", async (_event, ctx) => {
		try {
			await startForSession(ctx);
		} catch {}
	});

	pi.on("session_shutdown", async () => {
		await stopActive(true);
	});

	const runTool = async (args: string[], ctx: ExtensionContext) => {
		const cwd = ctx?.cwd || active?.cwd || process.cwd();
		const res = await runBusCliAsync(args, cwd);
		const text = (res.stdout.trim() || res.stderr.trim() || "(no output)").trim();
		return {
			content: [{ type: "text" as const, text }],
			isError: res.code !== 0,
		};
	};

	const selfPeer = (ctx: ExtensionContext): string | undefined => {
		if (active?.peerId) return active.peerId;
		const sid = ctx?.sessionManager?.getSessionId?.();
		return sid ? `omp:${sid}` : undefined;
	};

	if (typeof pi.registerTool === "function") {
		pi.registerTool({
			name: "agent_bus_peers",
			label: "Agent Bus Peers",
			description: "List live coding-agent sessions registered on the agent-bus.",
			parameters: makeObjectSchema(pi, {
				harness: {
					type: "string",
					enum: HARNESSES,
					description: "Optional harness filter",
					optional: true,
				},
			}),
			async execute(_id, params: { harness?: string }, _signal, _onUpdate, ctx) {
				const args = ["peers", "--json"];
				if (params?.harness) args.push("--harness", params.harness);
				return runTool(args, ctx);
			},
		});

		pi.registerTool({
			name: "agent_bus_send",
			label: "Agent Bus Send",
			description: "Send a message to another live harness session by peer_id, session_id, or unique name.",
			parameters: makeObjectSchema(pi, {
				to: { type: "string", description: "Recipient peer_id, session_id, or unique name" },
				body: { type: "string", description: "Message body text" },
				subject: { type: "string", description: "Optional subject line", optional: true },
				priority: { type: "string", enum: ["normal", "urgent"], description: "normal or urgent", optional: true },
				reply_to: { type: "string", description: "Optional message ID being replied to", optional: true },
			}),
			async execute(
				_id,
				params: { to: string; body: string; subject?: string; priority?: string; reply_to?: string },
				_signal,
				_onUpdate,
				ctx,
			) {
				const args = ["send", "--to", params.to, "--json"];
				const sender = selfPeer(ctx);
				if (sender) args.push("--from", sender);
				if (params.subject) args.push("--subject", params.subject);
				if (params.priority) args.push("--priority", params.priority);
				if (params.reply_to) args.push("--reply-to", params.reply_to);
				args.push("--", params.body);
				return runTool(args, ctx);
			},
		});

		pi.registerTool({
			name: "agent_bus_broadcast",
			label: "Agent Bus Broadcast",
			description: "Broadcast a message to all live sessions (excluding self by default).",
			parameters: makeObjectSchema(pi, {
				body: { type: "string", description: "Broadcast message text" },
				subject: { type: "string", description: "Optional subject line", optional: true },
				priority: { type: "string", enum: ["normal", "urgent"], description: "normal or urgent", optional: true },
				harness: {
					type: "string",
					enum: HARNESSES,
					description: "Optional harness filter",
					optional: true,
				},
				include_self: { type: "boolean", description: "Also deliver to self (default false)", optional: true },
			}),
			async execute(
				_id,
				params: { body: string; subject?: string; priority?: string; harness?: string; include_self?: boolean },
				_signal,
				_onUpdate,
				ctx,
			) {
				const args = ["broadcast", "--json"];
				const sender = selfPeer(ctx);
				if (sender) args.push("--from", sender);
				if (params.subject) args.push("--subject", params.subject);
				if (params.priority) args.push("--priority", params.priority);
				if (params.harness) args.push("--harness", params.harness);
				if (params.include_self) args.push("--include-self");
				args.push("--", params.body);
				return runTool(args, ctx);
			},
		});

		pi.registerTool({
			name: "agent_bus_inbox",
			label: "Agent Bus Inbox",
			description: "Read unread (or all) agent-bus mailbox messages for this session or a named peer.",
			parameters: makeObjectSchema(pi, {
				peer: { type: "string", description: "Peer ID or name (defaults to current session)", optional: true },
				all: { type: "boolean", description: "Include acknowledged messages", optional: true },
				limit: { type: "integer", description: "Maximum number of messages to return", optional: true },
			}),
			async execute(_id, params: { peer?: string; all?: boolean; limit?: number }, _signal, _onUpdate, ctx) {
				const peer = params?.peer || selfPeer(ctx);
				if (!peer) {
					return { content: [{ type: "text" as const, text: "No active omp session peer_id" }], isError: true };
				}
				const args = ["inbox", "--peer", peer, "--json"];
				if (params?.all) args.push("--all");
				if (typeof params?.limit === "number") args.push("--limit", String(params.limit));
				return runTool(args, ctx);
			},
		});

		pi.registerTool({
			name: "agent_bus_ack",
			label: "Agent Bus Ack",
			description: "Acknowledge one or more mailbox message IDs (or all unread messages).",
			parameters: makeObjectSchema(pi, {
				peer: { type: "string", description: "Peer ID or name (defaults to current session)", optional: true },
				msg_ids: { type: "array", itemsType: "string", description: "Message IDs to acknowledge", optional: true },
				all: { type: "boolean", description: "Acknowledge all unread messages", optional: true },
			}),
			async execute(_id, params: { peer?: string; msg_ids?: string[]; all?: boolean }, _signal, _onUpdate, ctx) {
				const args = ["ack", "--json"];
				const peer = params?.peer || selfPeer(ctx);
				if (peer) args.push("--peer", peer);
				if (params?.all) args.push("--all");
				if (Array.isArray(params?.msg_ids)) args.push("--", ...params.msg_ids);
				return runTool(args, ctx);
			},
		});
	}
}
