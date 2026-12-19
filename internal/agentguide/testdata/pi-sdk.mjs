// Run in a temporary checkout created by CI. Use Pi's real extension loader,
// input pipeline and cancellation, with an offline model and private pipes.
import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { EventEmitter } from "node:events";
import { syncBuiltinESMExports } from "node:module";
import { PassThrough } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { createAssistantMessageEventStream } from "@earendil-works/pi-ai";
import {
	createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager,
} from "@earendil-works/pi-coding-agent";

test("Pi isolates queued, interrupted and replayed prompts across reconnects", { timeout: 20000 }, async (t) => {
	const cwd = process.cwd();
	const agentDir = process.env.PI_CODING_AGENT_DIR;
	const sessionManager = SessionManager.create(cwd, agentDir + "/sessions");
	const id = sessionManager.getSessionId();
	let child;
	const send = (msg) => child.stdout.write(JSON.stringify(msg) + "\n");
	const prompt = (seq, text) => send({ kind: "cmd.prompt", seq, turn_id: String(seq).padStart(26, "0"), text, expires_at_ms: Date.now() + 10000 });
	t.mock.method(childProcess, "spawn", (bin, args) => {
		assert.equal(bin, "entire");
		assert.deepEqual(args, ["stream", "attach", "--console", "pi:" + id]);
		child = Object.assign(new EventEmitter(), {
			stdin: new PassThrough(), stdout: new PassThrough(), stderr: new PassThrough(), exitCode: 0, frames: [],
		});
		const { frames } = child;
		child.stdin.on("data", (line) => frames.push(JSON.parse(line)));
		queueMicrotask(() => send({ kind: "ready", session_id: id, host_id: "host" }));
		return child;
	});
	syncBuiltinESMExports();
	const { default: extension } = await import("./.pi/extensions/entire-stream.ts");
	const settingsManager = SettingsManager.inMemory({ retry: { enabled: false } });
	const modelRuntime = await ModelRuntime.create({ authPath: agentDir + "/auth.json", modelsPath: null });
	const model = modelRuntime.getModels("anthropic")[0];
	assert.ok(model);
	await modelRuntime.setRuntimeApiKey(model.provider, "offline-test");
	const resume = Promise.withResolvers();
	const inputs = [];
	const delayInput = (pi) => pi.on("input", async (event) => {
		if (event.source !== "extension") return;
		inputs.push(event.text);
		if (event.text === "delayed") await resume.promise;
		return { action: "continue" };
	});
	const resourceLoader = new DefaultResourceLoader({
		cwd, agentDir, settingsManager, noExtensions: true, noSkills: true,
		noPromptTemplates: true, noThemes: true, noContextFiles: true, extensionFactories: [extension, delayInput],
	});
	await resourceLoader.reload();
	const { session } = await createAgentSession({
		cwd, agentDir, modelRuntime, model, sessionManager, settingsManager, resourceLoader, tools: [],
	});
	t.after(() => session.dispose());
	const runs = [];
	session.agent.streamFunction = (_model, _context, { signal }) => {
		const stream = createAssistantMessageEventStream();
		const finish = () => {
			const message = {
				role: "assistant", content: [{ type: "text", text: "ok" }],
				api: model.api, model: model.id, provider: model.provider, timestamp: Date.now(),
				usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2,
					cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
				stopReason: signal.aborted ? "aborted" : "stop",
			};
			stream.push(signal.aborted ? { type: "error", reason: "aborted", error: message }
				: { type: "done", reason: "stop", message });
			stream.end();
		};
		signal.addEventListener("abort", finish, { once: true });
		runs.push({ signal, finish });
		return stream;
	};
	await session.bindExtensions({ uiContext: {
		select: async (_, choices) => choices[1], notify() {}, setStatus() {},
	} });
	async function until(predicate) {
		for (let i = 0; i < 500; i++) {
			if (predicate()) return;
			await delay(10);
		}
		assert.fail("missing Pi event " + predicate + " after " + JSON.stringify(child?.frames));
	}
	const initial = session.prompt("initial");
	await until(() => runs.length === 1);
	runs[0].finish();
	await initial;
	await session.prompt("/entire console");
	const { frames } = child;
	await until(() => frames.some((f) => f.kind === "permission.mode"));
	prompt(1, "same");
	await until(() => runs.length === 2 && frames.some((f) => f.kind === "prompt.read"));
	const read = frames.find((f) => f.kind === "prompt.read");
	assert.equal(read.seq, 1);
	assert.equal(read.turn_id, String(1).padStart(26, "0"));
	prompt(2, "withdrawn");
	send({ kind: "cmd.withdraw", seq: 2, expires_at_ms: Date.now() + 10000 });
	assert.ok(frames.some((f) => f.seq === 2 && f.why === "stopped"));
	prompt(3, "discard on interrupt");
	send({ kind: "cmd.stop", turn_id: read.turn_id });
	await until(() => frames.some((f) => f.kind === "turn.end" && f.turn_id === read.turn_id));
	assert.ok(runs[1].signal.aborted);
	await until(() => !session.isStreaming);
	assert.ok(frames.some((f) => f.seq === 3 && f.kind === "prompt.cancelled"));
	assert.deepEqual(inputs, ["same"]);
	const local = session.prompt("same");
	await until(() => runs.length === 3);
	const localID = frames.findLast((f) => f.kind === "turn.start").turn_id;
	assert.notEqual(localID, read.turn_id);
	send({ kind: "cmd.stop", turn_id: localID });
	send({ kind: "cmd.finish", turn_id: localID });
	await until(() => child.stdin.writableEnded);
	assert.equal(runs[2].signal.aborted, false);
	runs[2].finish();
	await local;
	child.emit("close", 0);
	assert.equal(frames.filter((f) => f.kind === "prompt.read").length, 1);

	// Lose the pipe after Pi has accepted input but before agent_start.
	await session.prompt("/entire console");
	const lost = child;
	prompt(4, "delayed");
	await until(() => inputs.includes("delayed"));
	lost.emit("close", 1);
	await session.prompt("/entire console");
	assert.notEqual(child, lost);
	prompt(4, "delayed");
	assert.ok(child.frames.some((f) => f.seq === 4 && f.kind === "prompt.forgotten"));
	resume.resolve();
	await until(() => runs.length === 4);
	send({ kind: "cmd.stop", turn_id: read.turn_id });
	assert.equal(runs[3].signal.aborted, false);
	runs[3].finish();
	await until(() => !session.isStreaming);
	for (const pipe of [lost, child]) {
		assert.ok(!pipe.frames.some((f) => f.kind === "prompt.read" || f.kind === "turn.start"));
	}

	// A fresh prompt and its follow-up must still run exactly once, in order.
	prompt(5, "fresh");
	await until(() => runs.length === 5);
	prompt(6, "follow-up");
	assert.deepEqual(inputs, ["same", "delayed", "fresh"]);
	runs[4].finish();
	await until(() => runs.length === 6);
	assert.deepEqual(inputs, ["same", "delayed", "fresh", "follow-up"]);
	const receipts = child.frames.filter((f) => f.kind === "prompt.read");
	assert.deepEqual(receipts.map((f) => f.seq), [5, 6]);
	send({ kind: "cmd.finish", turn_id: receipts[1].turn_id });
	await until(() => runs[5].signal.aborted && !session.isStreaming);
	child.emit("close", 0);
});
