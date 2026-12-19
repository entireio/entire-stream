// Exercise the installed single-file extension with the bridge's actual NDJSON
// boundary. No CLI, credentials or model provider are involved.
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import { setTimeout as wait } from "node:timers/promises";

const bridge = process.argv[3] === "--bridge";
let child;
const writes = [];
let sid = bridge ? "session-plugin" : "test-session";
let readyID = sid;
let autoReady = true;
const frame = (data) => child.stdout.write(JSON.stringify(data) + "\n");
childProcess.spawn = (name, args, opts) => {
	assert.equal(name, "entire");
	assert.deepEqual(args, ["stream", "attach", "--console", "pi:" + sid]);
	assert.equal(opts.shell, false);
	child = Object.assign(new EventEmitter(), {
		stdin: new PassThrough(),
		stdout: bridge ? process.stdin : new PassThrough(),
		stderr: new PassThrough(),
		exitCode: 0,
		signalCode: null,
	});
	if (bridge) {
		child.stdin.pipe(process.stdout);
		return child;
	}
	child.stdin.on("data", (line) => writes.push(JSON.parse(line)));
	if (autoReady) queueMicrotask(() => frame({ kind: "ready", session_id: readyID, host_id: "host" }));
	return child;
};
syncBuiltinESMExports();
const { default: extension } = await import(pathToFileURL(process.argv[2]));
let command,
	approve = false,
	busy = false,
	aborted = 0,
	selected = [];
const events = {},
	submitted = [],
	notes = [];
const ctx = {
	cwd: process.cwd(),
	hasUI: true,
	sessionManager: { getSessionId: () => sid, getSessionFile: () => process.argv[2] },
	ui: { notify: (msg) => notes.push(msg), setStatus: () => {}, select: async (_, choices) => choices[approve ? 1 : 0] },
	isIdle: () => !busy,
	hasPendingMessages: () => false,
	abort: () => aborted++,
	model: { provider: "a", id: "one" },
	modelRegistry: {
		getAvailable: () => [
			{ provider: "b", id: "other" },
			{ provider: "a", id: "two" },
		],
	},
};
let accept, watch;
const pi = {
	on: (event, cb) => (events[event] = cb),
	registerTool: (tool) => {
		watch = (action, context = ctx) => tool.execute("watch", { action }, undefined, undefined, context);
	},
	registerCommand: (_, c) => (command = (args) => c.handler(args, ctx)),
	setModel: async (m) => {
		selected.push(m.id);
		ctx.model = m;
		return true;
	},
	sendUserMessage: (text) => {
		events.input({ source: text === "foreign" ? "interactive" : "extension", text }, ctx);
		submitted.push(text);
		// Simulate asynchronous input hooks that can intercept or rewrite text.
		const gate = Promise.withResolvers();
		accept = gate.resolve;
		if (bridge) setImmediate(accept);
		gate.promise.then(() => {
			busy = true;
			events.agent_start({}, ctx);
			events.message_start({ message: { role: "user", content: "transformed" } }, ctx);
		});
	},
};
extension(pi);
const prompt = (seq, text, age = 5000) => frame({ kind: "cmd.prompt", seq, turn_id: String(seq).padStart(26, "0"), text, expires_at_ms: Date.now() + age });
const end = () => {
	busy = false;
	events.agent_end({ messages: [{ role: "assistant", stopReason: "stop" }] }, ctx);
};
const off = async () => {
	const old = child;
	await command("console off");
	old.emit("close", 0);
};
if (bridge) {
	// The Go test owns the other end of the pipes. Only Pi itself is fake.
	approve = true;
	ctx.abort = () => {
		aborted++;
		setImmediate(end);
	};
	await command("console");
	await new Promise((resolve) => process.stdin.on("end", resolve));
	assert.deepEqual(submitted, ["from web"]);
	assert.equal(aborted, 1);
	assert.ok(notes.some((note) => note.includes("Console ended")));
} else {
	await command("console");
	assert.equal(child, undefined);
	approve = true;
	ctx.hasUI = false;
	await command("console");
	assert.equal(child, undefined);
	ctx.hasUI = true;
	ctx.sessionManager.getSessionFile = () => undefined;
	await command("console");
	assert.equal(child, undefined);
	assert.match(notes.at(-1), /saved Pi session/);
	ctx.sessionManager.getSessionFile = () => process.argv[2];
	autoReady = false;
	const failed = command("console");
	await wait(0);
	child.stderr.write("unknown flag: --console\n");
	child.emit("close", 1);
	await failed;
	assert.match(notes.at(-1), /unknown flag: --console/);

	// A local turn starts while registration is in flight. Report it on ready.
	const delayed = command("console");
	await wait(0);
	busy = true;
	events.agent_start({}, ctx);
	assert.equal(writes.length, 0);
	frame({ kind: "ready", session_id: sid, host_id: "host" });
	await delayed;
	assert.deepEqual(writes.splice(0).map((m) => m.kind), ["permission.mode", "turn.start"]);
	end();
	writes.length = 0;
	await off();
	autoReady = true;
	// A watch-only tool confirmation must never apply to a newly started Console.
	const confirmation = Promise.withResolvers();
	const stoppingWatch = watch("stop", { ...ctx, ui: { ...ctx.ui, select: () => confirmation.promise } });
	await command("console");
	confirmation.resolve("Yes, stop streaming");
	assert.match((await stoppingWatch).content[0].text, /watch-only/);
	for (const action of ["stop", "status", "start"]) {
		assert.match((await watch(action)).content[0].text, /watch-only/);
	}
	assert.deepEqual(writes.shift(), { kind: "permission.mode", permission_mode: "default", bind_prompt_turns: true });
	await command("console status");
	assert.match(notes.at(-1), /connected/);
	prompt(1, "late", -1);
	prompt(2, "!echo no");
	prompt(3, "/other");
	prompt(4, "/model two\n!no");
	assert.deepEqual(
		writes.splice(0).map((m) => m.kind),
		Array(4).fill("prompt.cancelled"),
	);
	ctx.hasPendingMessages = () => true;
	prompt(5, "/model");
	ctx.hasPendingMessages = () => false;
	prompt(6, "/model other");
	prompt(7, "/model two");
	await wait(0);
	assert.deepEqual(selected, []);
	assert.deepEqual(
		writes.map((m) => m.kind),
		["prompt.sent", "prompt.read", "prompt.cancelled", "prompt.cancelled"],
	);
	assert.deepEqual(
		writes.filter((m) => m.command_result).map((m) => m.command_result),
		[{ kind: "model", model: "one" }],
	);
	writes.length = 0;
	prompt(8, "same\n/usage");
	prompt(8, "same\n/usage");
	prompt(9, "racing input");
	assert.deepEqual(submitted, ["same\n/usage"]);
	assert.equal(writes.at(-1).kind, "prompt.cancelled");
	events.agent_start({}, ctx);
	events.message_start({ message: { role: "user", content: "same\n/usage" } }, ctx);
	assert.equal(
		writes.some((m) => m.kind === "prompt.read"),
		false,
	);
	// A turn without async context while web input is outstanding is ambiguous.
	assert.equal((await events.tool_call({ toolName: "bash", input: {} }, ctx)).block, true);
	const local = writes.at(-1).turn_id;
	frame({ kind: "cmd.stop", turn_id: local });
	assert.equal(aborted, 0);
	end();
	accept();
	await wait(0);
	const read = writes.at(-1);
	assert.equal(read.kind, "prompt.read");
	assert.equal(read.seq, 8);
	assert.equal(read.turn_id, String(8).padStart(26, "0"));
	assert.notEqual(read.turn_id, local);
	assert.equal(read.turn_id, writes.at(-2).turn_id);
	approve = false;
	assert.equal((await events.tool_call({ toolName: "bash", input: { command: "pwd" } }, ctx)).block, true);
	approve = true;
	assert.equal(await events.tool_call({ toolName: "bash", input: { command: "pwd" } }, ctx), undefined);
	frame({ kind: "cmd.stop", turn_id: local });
	assert.equal(aborted, 0);
	const answer = Promise.withResolvers();
	const approval = events.tool_call({ toolName: "bash", input: {} }, {
		...ctx, ui: { ...ctx.ui, select: () => answer.promise },
	});
	frame({ kind: "cmd.stop", turn_id: read.turn_id });
	answer.resolve("Allow once");
	assert.equal((await approval).block, true);
	frame({ kind: "cmd.stop", turn_id: read.turn_id });
	assert.equal(aborted, 1);
	end();
	assert.equal(writes.at(-1).reason, "interrupted");
	await off();
	await command("console");
	prompt(8, "same\n/usage");
	assert.deepEqual(writes.at(-1), { kind: "prompt.forgotten", seq: 8 });
	assert.equal(submitted.length, 1);
	busy = true;
	events.agent_start({}, ctx);
	prompt(10, "withdraw me");
	// Merely holding a web follow-up must not prompt for a local tool.
	assert.equal(await events.tool_call({ toolName: "bash", input: {} }, { ...ctx, hasUI: false }), undefined);
	// Withdraw after agent_end schedules the follow-up, before Pi takes it.
	end();
	frame({ kind: "cmd.withdraw", seq: 10, expires_at_ms: Date.now() + 5000 });
	assert.deepEqual(writes.at(-1), { kind: "prompt.cancelled", seq: 10, why: "stopped" });
	busy = true;
	events.agent_start({}, ctx);
	prompt(11, "next");
	prompt(11, "next");
	assert.equal(submitted.length, 1);
	end();
	await new Promise((resolve) => setImmediate(resolve));
	assert.deepEqual(submitted, ["same\n/usage", "next"]);
	accept();
	await wait(0);
	prompt(12, "do not send after failure");
	busy = false;
	events.agent_end({ messages: [{ role: "assistant", stopReason: "error" }] }, ctx);
	assert.equal(writes.at(-1).kind, "prompt.cancelled");
	assert.equal(writes.at(-1).seq, 12);
	// Local cancellation before any response is not a successful turn.
	busy = true;
	events.agent_start({}, ctx);
	prompt(13, "never after early abort");
	busy = false;
	events.agent_end({ messages: [{ role: "user" }] }, ctx);
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(writes.at(-2).reason, "interrupted");
	assert.deepEqual(writes.at(-1), { kind: "prompt.cancelled", seq: 13, why: "refused" });
	assert.equal(submitted.length, 2);
	prompt(14, "swallowed", 50);
	await wait(100);
	assert.equal(
		writes.some((m) => m.seq === 14),
		false,
	);
	assert.match(notes.at(-1), /unconfirmed/);
	const late = accept;
	await off();
	readyID = "wrong";
	const opening = command("console");
	await wait(0);
	child.emit("close", 0);
	await opening;
	prompt(14, "wrong host");
	assert.equal(submitted.length, 3);
	readyID = sid;
	await command("console");
	// End during a web turn interrupts Pi once and discards the held follow-up.
	prompt(15, "running at End");
	accept();
	await wait(0);
	const webTurn = writes.at(-1).turn_id;
	prompt(16, "never after End");
	frame({ kind: "cmd.finish", turn_id: webTurn });
	frame({ kind: "cmd.finish", turn_id: webTurn });
	assert.equal(aborted, 2);
	end();
	child.emit("close", 0);
	await new Promise((resolve) => setImmediate(resolve));
	assert.equal(submitted.length, 4);
	await command("console");
	// An expired input hook can still resume on the old pipe after reconnect.
	late();
	await wait(0);
	assert.equal((await events.tool_call({ toolName: "bash", input: {} }, ctx)).block, true);
	end();
	// Even an inherited async context cannot grant control over non-extension input.
	prompt(17, "foreign");
	accept();
	await wait(0);
	const unknown = writes.at(-1);
	assert.equal(unknown.kind, "turn.start");
	frame({ kind: "cmd.stop", turn_id: unknown.turn_id });
	assert.equal(aborted, 2);
	approve = true;
	assert.equal((await events.tool_call({ toolName: "bash", input: {} }, ctx)).block, true);
	end();
	sid = "another-session";
	prompt(18, "wrong session");
	child.emit("close", 0);
	assert.equal(submitted.length, 5);
	await events.session_shutdown({}, ctx);
}
