// Run with: node --test src/agent_bus/integrations/omp/agent-bus.test.ts   (Node 22.18 or newer)
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import agentBusExtension, { deliverIncomingFrame, socketPathForSession } from "./agent-bus.ts";

const SRC_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../..");
const SHUTDOWN_WAIT_MS = 1500;
const SOCKET_WAIT_MS = 3000;

const tempDirs: string[] = [];
const cleanups: (() => Promise<void>)[] = [];
const savedEnv: Record<string, string | undefined> = {};

function setEnv(overrides: Record<string, string | undefined>) {
	for (const [k, v] of Object.entries(overrides)) {
		if (!(k in savedEnv)) savedEnv[k] = process.env[k];
		if (v === undefined) delete process.env[k];
		else process.env[k] = v;
	}
}

function makeTemp(prefix: string): string {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
	tempDirs.push(dir);
	return dir;
}

/** An `agent-bus` executable that runs this checkout, so the test needs no installed package. */
function writeBusWrapper(dir: string): string {
	const wrapper = path.join(dir, "agent-bus");
	fs.writeFileSync(wrapper, `#!/bin/sh\nPYTHONPATH="${SRC_DIR}\${PYTHONPATH:+:$PYTHONPATH}" exec python3 -m agent_bus.cli "$@"\n`, { mode: 0o755 });
	return wrapper;
}

function shutdownDaemon(runtimeDir: string): Promise<void> {
	const spath = path.join(runtimeDir, "bus.sock");
	if (!fs.existsSync(spath)) return Promise.resolve();
	return new Promise(resolve => {
		const sock = net.createConnection(spath);
		sock.once("connect", () => sock.end(`${JSON.stringify({ v: 1, action: "shutdown", params: {} })}\n`));
		sock.once("close", () => resolve());
		sock.once("error", () => resolve());
		setTimeout(() => {
			sock.destroy();
			resolve();
		}, SHUTDOWN_WAIT_MS).unref();
	});
}

function useBus(): { runtimeDir: string; cwd: string; tmp: string } {
	const tmp = makeTemp("ab-ts-");
	const runtimeDir = path.join(tmp, "rt");
	const cwd = path.join(tmp, "proj");
	fs.mkdirSync(cwd, { recursive: true });
	setEnv({
		AGENT_BUS_RUNTIME_DIR: runtimeDir,
		AGENT_BUS_BIN: writeBusWrapper(tmp),
		AGENT_BUS_NAME: undefined,
		AGENT_BUS_PEER_ID: undefined,
		PYTHONPATH: SRC_DIR,
	});
	cleanups.push(() => shutdownDaemon(runtimeDir));
	return { runtimeDir, cwd, tmp };
}

afterEach(async () => {
	for (const fn of cleanups.splice(0).reverse()) await fn();
	for (const [k, v] of Object.entries(savedEnv)) {
		if (v === undefined) delete process.env[k];
		else process.env[k] = v;
		delete savedEnv[k];
	}
	for (const dir of tempDirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true });
});

type Delivered = { message: { content: string; customType?: string; attribution?: string; details?: unknown }; options: unknown };
type ToolResult = { content: { type: string; text: string }[]; isError?: boolean };

function createMockPi(sessionName = "omp-test") {
	const handlers = new Map<string, (...args: unknown[]) => Promise<unknown>>();
	const tools = new Map<string, { execute: (...args: unknown[]) => Promise<ToolResult> }>();
	const delivered: Delivered[] = [];
	const pi = {
		on: (name: string, fn: (...args: unknown[]) => Promise<unknown>) => handlers.set(name, fn),
		registerTool: (def: { name: string; execute: (...args: unknown[]) => Promise<ToolResult> }) => tools.set(def.name, def),
		sendMessage: (message: Delivered["message"], options: unknown) => delivered.push({ message, options }),
		getSessionName: () => sessionName,
	};
	agentBusExtension(pi as never);
	return { handlers, tools, delivered };
}

function runBus(args: string[], cwd: string): Promise<{ code: number; stdout: string; stderr: string }> {
	return new Promise(resolve => {
		execFile(process.env.AGENT_BUS_BIN!, args, { cwd, env: process.env, encoding: "utf8", timeout: 10_000 }, (error, stdout, stderr) => {
			const code = error && typeof (error as { code?: unknown }).code === "number" ? (error as { code: number }).code : error ? 1 : 0;
			resolve({ code, stdout: stdout ?? "", stderr: stderr ?? "" });
		});
	});
}

async function waitForSocket(sockPath: string): Promise<void> {
	const deadline = Date.now() + SOCKET_WAIT_MS;
	while (!fs.existsSync(sockPath) && Date.now() < deadline) await new Promise(r => setTimeout(r, 10));
}

test("extension authenticates the push token, delivers urgent and normal messages, exposes tools and cleans up", async () => {
	const { runtimeDir, cwd } = useBus();
	const { handlers, tools, delivered } = createMockPi("omp-main");
	assert.deepEqual([...tools.keys()].sort(), ["agent_bus_ack", "agent_bus_broadcast", "agent_bus_inbox", "agent_bus_peers", "agent_bus_send"]);

	const sessionId = "omp-session-live-1";
	const ctx = { cwd, sessionManager: { getSessionId: () => sessionId } };
	await handlers.get("session_start")!({}, ctx);
	cleanups.push(async () => {
		await handlers.get("session_shutdown")!({}, ctx);
	});

	const sockPath = socketPathForSession(runtimeDir, sessionId);
	assert.ok(fs.existsSync(sockPath));
	assert.equal(fs.statSync(sockPath).mode & 0o777, 0o600);

	const unauth = await new Promise<string>((resolve, reject) => {
		const client = net.createConnection(sockPath);
		let out = "";
		client.on("data", chunk => (out += chunk.toString("utf8")));
		client.on("end", () => resolve(out.trim()));
		client.on("error", reject);
		client.write(`${JSON.stringify({ type: "deliver", push_token: "wrong-token", formatted: "spoofed" })}\n`);
	});
	assert.deepEqual(JSON.parse(unauth), { ok: false, error: "unauthorized push token" });
	assert.equal(delivered.length, 0);

	const normal = await runBus(["send", "--to", "omp-main", "--subject", "status", "--json", "hello 🚀 日本語"], cwd);
	assert.equal(normal.code, 0, normal.stderr);
	assert.equal(JSON.parse(normal.stdout).status, "delivered_push");
	const urgent = await runBus(["send", "--to", "omp-main", "--priority", "urgent", "--json", "urgent ping"], cwd);
	assert.equal(JSON.parse(urgent.stdout).status, "delivered_push");
	assert.equal(delivered.length, 2);
	assert.match(delivered[0].message.content, /hello 🚀 日本語/);
	assert.deepEqual(delivered[0].options, { deliverAs: "followUp", triggerTurn: true });
	assert.match(delivered[1].message.content, /urgent ping/);
	assert.deepEqual(delivered[1].options, { deliverAs: "steer", triggerTurn: true });

	const peers = await tools.get("agent_bus_peers")!.execute("c1", {}, undefined, undefined, ctx);
	assert.notEqual(peers.isError, true);
	const peersJson = JSON.parse(peers.content[0].text);
	assert.equal(peersJson.count, 1);
	assert.equal(peersJson.peers[0].peer_id, `omp:${sessionId}`);
	const inbox = await tools.get("agent_bus_inbox")!.execute("c2", {}, undefined, undefined, ctx);
	assert.equal(JSON.parse(inbox.content[0].text).count, 2);
	const ack = await tools.get("agent_bus_ack")!.execute("c3", { all: true }, undefined, undefined, ctx);
	assert.equal(JSON.parse(ack.content[0].text).acked, 2);

	const stalled = net.createConnection(sockPath);
	await new Promise<void>(resolve => stalled.once("connect", () => resolve()));
	stalled.write('{"type": "deliver"');
	stalled.on("error", () => {});
	await handlers.get("session_shutdown")!({}, ctx);
	assert.equal(fs.existsSync(sockPath), false);
	const after = await runBus(["peers", "--json"], cwd);
	assert.equal(JSON.parse(after.stdout).count, 0);
});

test("a second process opening the same session leaves the first reachable", async () => {
	const { tmp, cwd } = useBus();
	const { handlers, delivered } = createMockPi();
	const ctx = { cwd, sessionManager: { getSessionId: () => "shared" } };
	await handlers.get("session_start")!({}, ctx);
	cleanups.push(async () => { await handlers.get("session_shutdown")!({}, ctx); });

	const wrapper = path.join(tmp, "omp");
	fs.writeFileSync(wrapper, '#!/bin/sh\n"$@"\n', { mode: 0o755 });
	const child = `
		import extension from ${JSON.stringify(new URL("./agent-bus.ts", import.meta.url).href)};
		const handlers = new Map();
		extension({ on: (name, fn) => handlers.set(name, fn), registerTool() {} });
		const ctx = { cwd: process.cwd(), sessionManager: { getSessionId: () => "shared" } };
		await handlers.get("session_start")({}, ctx);
		await handlers.get("session_shutdown")({}, ctx);
	`;
	await promisify(execFile)(wrapper, [process.execPath, "--input-type=module", "-e", child], { cwd });
	const send = await runBus(["send", "--to", "omp:shared", "--json", "still here"], cwd);
	assert.equal(send.code, 0, send.stderr);
	assert.equal(JSON.parse(send.stdout).status, "delivered_push");
	assert.equal(delivered.length, 1);
});

test("extension reports an overlong socket path before listening", async () => {
	const { runtimeDir, cwd } = useBus();
	setEnv({ AGENT_BUS_RUNTIME_DIR: path.join(runtimeDir, "é".repeat(40)) });
	const { handlers } = createMockPi();
	const errors: string[] = [];
	const ctx = { cwd, sessionManager: { getSessionId: () => "long" }, ui: { notify: (text: string) => errors.push(text) } };
	await handlers.get("session_start")!({}, ctx);
	assert.match(errors.join(" "), /AGENT_BUS_RUNTIME_DIR/);
});

test("extension registers under AGENT_BUS_NAME when it is set", async () => {
	const { cwd } = useBus();
	setEnv({ AGENT_BUS_NAME: "reviewer" });
	const { handlers } = createMockPi("some-session-title");
	const ctx = { cwd, sessionManager: { getSessionId: () => "named-1" } };
	await handlers.get("session_start")!({}, ctx);
	cleanups.push(async () => {
		await handlers.get("session_shutdown")!({}, ctx);
	});
	const peers = JSON.parse((await runBus(["peers", "--json"], cwd)).stdout);
	assert.equal(peers.peers[0].name, "reviewer");
});

test("sub-agent sessions are not registered", async () => {
	const { runtimeDir, cwd } = useBus();
	const { handlers } = createMockPi("omp-sub");
	const ctx = { cwd, agent: { kind: "sub" }, sessionManager: { getSessionId: () => "sub-1" } };
	await handlers.get("session_start")!({}, ctx);
	assert.equal(fs.existsSync(socketPathForSession(runtimeDir, "sub-1")), false);
	assert.equal(fs.existsSync(path.join(runtimeDir, "bus.sock")), false);
});

test("overlapping session_switch and session_shutdown never leave a stale registration", async () => {
	const { runtimeDir, cwd } = useBus();
	const { handlers } = createMockPi("omp-race");
	const ctx1 = { cwd, sessionManager: { getSessionId: () => "race-1" } };
	const ctx2 = { cwd, sessionManager: { getSessionId: () => "race-2" } };
	await Promise.all([
		handlers.get("session_start")!({}, ctx1),
		handlers.get("session_switch")!({}, ctx2),
		handlers.get("session_shutdown")!({}, ctx2),
	]);
	assert.equal(fs.existsSync(socketPathForSession(runtimeDir, "race-1")), false);
	assert.equal(fs.existsSync(socketPathForSession(runtimeDir, "race-2")), false);
	assert.equal(JSON.parse((await runBus(["peers", "--json"], cwd)).stdout).count, 0);
});

test("overlapping same-session transitions keep the newer socket and registration", async () => {
	const { runtimeDir, cwd } = useBus();
	const { handlers, delivered } = createMockPi("omp-same");
	const ctx = { cwd, sessionManager: { getSessionId: () => "same-session-1" } };
	const sockPath = socketPathForSession(runtimeDir, "same-session-1");
	const first = handlers.get("session_start")!({}, ctx);
	await waitForSocket(sockPath);
	const second = handlers.get("session_switch")!({}, ctx);
	await Promise.all([first, second]);
	cleanups.push(async () => {
		await handlers.get("session_shutdown")!({}, ctx);
	});
	assert.ok(fs.existsSync(sockPath));
	const send = await runBus(["send", "--to", "omp-same", "--json", "after same-id overlap"], cwd);
	assert.equal(JSON.parse(send.stdout).status, "delivered_push");
	assert.equal(delivered.length, 1);
});

test("deliverIncomingFrame rejects a wrong token and an empty message, and records the sender in the entry details", () => {
	const sent: { msg: Delivered["message"]; opts: unknown }[] = [];
	const pi = { sendMessage: (msg: Delivered["message"], opts: unknown) => sent.push({ msg, opts }) };
	const token = "b".repeat(64);
	const frame = { type: "deliver", push_token: token, formatted: "[agent-bus from tab-a]\n\nhello", message: { msg_id: "m-9", sender_name: "tab-a", sender_harness: "cli", priority: "normal" } };
	assert.deepEqual(deliverIncomingFrame(pi, { ...frame, push_token: "x".repeat(64) }, token), { ok: false, error: "unauthorized push token" });
	assert.deepEqual(deliverIncomingFrame(pi, { ...frame, formatted: "  ", message: {} }, token), { ok: false, error: "empty message content" });
	assert.deepEqual(deliverIncomingFrame(pi, frame, token), { ok: true, delivery: "followUp" });
	assert.equal(sent.length, 1);
	assert.equal(sent[0].msg.customType, "agent-bus");
	assert.equal(sent[0].msg.attribution, "agent");
	assert.deepEqual(sent[0].msg.details, { agentBus: { senderName: "tab-a", senderHarness: "cli", msgId: "m-9" } });
});
