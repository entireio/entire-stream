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

test("only the web turn can be interrupted, even with identical local input", { timeout: 20000 }, async (t) => {
	const cwd = process.cwd();
	const agentDir = process.env.PI_CODING_AGENT_DIR;
	const sessionManager = SessionManager.create(cwd, agentDir + "/sessions");
	const id = sessionManager.getSessionId();
	const frames = [];
	const child = Object.assign(new EventEmitter(), {
		stdin: new PassThrough(), stdout: new PassThrough(), stderr: new PassThrough(), exitCode: 0,
	});
	const send = (msg) => child.stdout.write(JSON.stringify(msg) + "\n");
	child.stdin.on("data", (line) => frames.push(JSON.parse(line)));
	t.mock.method(childProcess, "spawn", (bin, args) => {
		assert.equal(bin, "entire");
		assert.deepEqual(args, ["stream", "attach", "--console", "pi:" + id]);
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
	const resourceLoader = new DefaultResourceLoader({
		cwd, agentDir, settingsManager, noExtensions: true, noSkills: true,
		noPromptTemplates: true, noThemes: true, noContextFiles: true, extensionFactories: [extension],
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
		assert.fail("missing Pi event " + predicate + " after " + JSON.stringify(frames));
	}
	const initial = session.prompt("initial");
	await until(() => runs.length === 1);
	runs[0].finish();
	await initial;
	await session.prompt("/entire console");
	await until(() => frames.some((f) => f.kind === "permission.mode"));
	send({ kind: "cmd.prompt", seq: 1, text: "same", expires_at_ms: Date.now() + 10000 });
	await until(() => runs.length === 2 && frames.some((f) => f.kind === "prompt.read"));
	const read = frames.find((f) => f.kind === "prompt.read");
	assert.equal(read.seq, 1);
	assert.ok(read.turn_id);
	send({ kind: "cmd.stop", turn_id: read.turn_id });
	await until(() => frames.some((f) => f.kind === "turn.end" && f.turn_id === read.turn_id));
	assert.ok(runs[1].signal.aborted);
	await until(() => !session.isStreaming);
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
});
