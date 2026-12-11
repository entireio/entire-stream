import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { register } from "./register.js";

const hooksDir = path.dirname(fileURLToPath(import.meta.url));
const pluginRoot = path.resolve(hooksDir, "..");

function createFakeProc(chunks, exitCode = 0) {
  const queue = chunks.map((text) => ({ stream: "stderr", text }));
  let closed = false;
  let waiting = null;

  return {
    get closed() {
      return closed;
    },
    push(text) {
      if (closed) return;
      if (waiting) {
        const resolve = waiting;
        waiting = null;
        resolve({ done: false, value: { stream: "stderr", text } });
      } else {
        queue.push({ stream: "stderr", text });
      }
    },
    finish(code = exitCode) {
      closed = true;
      if (waiting) {
        const resolve = waiting;
        waiting = null;
        resolve({ done: true, value: { code, signal: null } });
      }
    },
    next() {
      if (queue.length > 0) {
        return Promise.resolve({ done: false, value: queue.shift() });
      }
      if (closed) {
        return Promise.resolve({ done: true, value: { code: exitCode, signal: null } });
      }
      return new Promise((resolve) => {
        waiting = resolve;
      });
    },
    return() {
      closed = true;
      if (waiting) {
        const resolve = waiting;
        waiting = null;
        resolve({ done: true, value: { code: 0, signal: "SIGTERM" } });
      }
      return Promise.resolve({ done: true, value: { code: 0, signal: "SIGTERM" } });
    },
  };
}

function setupHarness({ sessionId = "485eb122-4480-4a41-be3d-4106003f5f18", onSpawn }) {
  const hooks = new Map();
  const registeredCommands = [];
  const statuses = [];
  const logs = [];
  const spawned = [];
  let currentSessionId = sessionId;

  const on = (event, matcherOrFn, maybeFn) => {
    const fn = typeof matcherOrFn === "function" ? matcherOrFn : maybeFn;
    hooks.set(event, fn);
  };
  register(on);

  const $ = {
    command: {
      register: async (cmd) => {
        registeredCommands.push(cmd);
      },
    },
    session: {
      id: async () => currentSessionId,
    },
    process: {
      spawn: (req) => {
        spawned.push(req);
        return onSpawn(req);
      },
    },
    ui: {
      status: (text) => {
        statuses.push(text);
      },
      log: (text) => {
        logs.push(text);
      },
    },
  };

  return {
    hooks,
    registeredCommands,
    statuses,
    logs,
    spawned,
    setSessionId: (id) => {
      currentSessionId = id;
    },
    runStart: () => hooks.get("session.start")($, {}, async (e) => e),
    runCommand: (args) => hooks.get("command.run")($, { command: "entire", args }),
    runTurnStart: () => hooks.get("turn.start")($, {}, async (e) => e),
    runEnd: (reason, sid = currentSessionId) =>
      hooks.get("session.end")($, { reason, sessionId: sid }, async (e) => e),
  };
}

test("registers /entire, starts streaming, reports status, and stops cleanly", async () => {
  const proc = createFakeProc([
    "entire stream: live: session 485eb122-4480-4a41-be3d-4106003f5f18 at https://entire.com/gh/entireio/entire-stream/live/485eb122-4480-4a41-be3d-4106003f5f18 (Claude)\n",
  ]);
  const h = setupHarness({ onSpawn: () => proc });

  await h.runStart();
  assert.equal(h.registeredCommands.length, 1);
  assert.equal(h.registeredCommands[0].name, "entire");

  const startRes = await h.runCommand("stream");
  assert.match(startRes.text, /https:\/\/entire\.com\/gh\/entireio\/entire-stream\/live\/485eb122/);
  assert.deepEqual(h.spawned[0].argv, [
    "entire",
    "stream",
    "attach",
    "claude:485eb122-4480-4a41-be3d-4106003f5f18",
  ]);
  assert.equal(h.statuses.at(-1), "● streaming");

  const dupRes = await h.runCommand("stream");
  assert.match(dupRes.text, /Already streaming/);
  assert.equal(h.spawned.length, 1);

  const statusRes = await h.runCommand("stream status");
  assert.match(statusRes.text, /Streaming session 485eb122/);

  const offRes = await h.runCommand("stream off");
  assert.match(offRes.text, /Stopped streaming/);
  assert.equal(proc.closed, true);
  assert.equal(h.statuses.at(-1), undefined);
});

test("prints friendly waiting message when transcript does not exist yet", async () => {
  const proc = createFakeProc([
    "the Claude session to attach: claude: no such Claude session 485eb122 in /tmp/projects\n",
  ], 1);
  proc.finish(1);
  const h = setupHarness({ onSpawn: () => proc });

  const res = await h.runCommand("stream");
  assert.match(res.text, /Waiting for the first message/);
});

test("refuses empty or invalid session ID without spawning", async () => {
  const h = setupHarness({ sessionId: "", onSpawn: () => createFakeProc([]) });
  const emptyRes = await h.runCommand("stream");
  assert.match(emptyRes.text, /Could not determine a valid Claude session ID/);
  assert.equal(h.spawned.length, 0);

  h.setSessionId("../bad id");
  const badRes = await h.runCommand("stream");
  assert.match(badRes.text, /Could not determine a valid Claude session ID/);
  assert.equal(h.spawned.length, 0);
});

test("stops streaming on /clear and does not re-attach on next turn", async () => {
  const proc = createFakeProc([
    "entire stream: live: session s1 at https://entire.com/gh/entireio/entire-stream/live/s1\n",
  ]);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

  await h.runCommand("stream");
  await h.runEnd("clear", "s1");
  assert.equal(proc.closed, true);
  assert.equal(h.statuses.at(-1), undefined);

  h.setSessionId("s2");
  await h.runTurnStart();
  assert.equal(h.spawned.length, 1);
});

test("re-attaches automatically on next turn after /resume", async () => {
  const procs = [
    createFakeProc(["entire stream: live: session s1 at https://entire.com/gh/entireio/entire-stream/live/s1\n"]),
    createFakeProc(["entire stream: live: session s2 at https://entire.com/gh/entireio/entire-stream/live/s2\n"]),
  ];
  let idx = 0;
  const h = setupHarness({ sessionId: "s1", onSpawn: () => procs[idx++] });

  await h.runCommand("stream");
  await h.runEnd("resume", "s1");
  assert.equal(procs[0].closed, true);
  assert.equal(h.statuses.at(-1), "● streaming (resuming)");

  h.setSessionId("s2");
  await h.runTurnStart();
  assert.equal(h.spawned.length, 2);
  assert.deepEqual(h.spawned[1].argv, ["entire", "stream", "attach", "claude:s2"]);
  // Let the background drain loop read the live link and promote status.
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(h.statuses.at(-1), "● streaming");

  await h.runCommand("stream off");
  assert.equal(procs[1].closed, true);
});

test("cancels cleanly if /entire stream off runs while startup is still waiting", async () => {
  const proc = createFakeProc([]);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

  const startPromise = h.runCommand("stream");
  // Wait a microtask so startup has spawned and is awaiting proc.next().
  await Promise.resolve();
  await Promise.resolve();

  const offRes = await h.runCommand("stream off");
  assert.match(offRes.text, /Stopped streaming/);
  assert.equal(proc.closed, true);

  const startRes = await startPromise;
  assert.match(startRes.text, /cancelled/i);
});

test("clears status and state when the attach child exits unexpectedly", async () => {
  const proc = createFakeProc([
    "entire stream: live: session s1 at https://entire.com/gh/entireio/entire-stream/live/s1\n",
  ]);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

  await h.runCommand("stream");
  assert.equal(h.statuses.at(-1), "● streaming");

  proc.finish(1);
  // Let the background drain loop observe EOF and run its finally block.
  await new Promise((r) => setTimeout(r, 10));

  assert.equal(h.statuses.at(-1), undefined);
  const statusRes = await h.runCommand("stream status");
  assert.match(statusRes.text, /Not streaming/);
});

test("clears status and state when resume auto-attach fails", async () => {
  const first = createFakeProc([
    "entire stream: live: session s1 at https://entire.com/gh/entireio/entire-stream/live/s1\n",
  ]);
  const failedResume = createFakeProc(["entire stream: attach failed\n"], 1);
  failedResume.finish(1);

  let idx = 0;
  const procs = [first, failedResume];
  const h = setupHarness({ sessionId: "s1", onSpawn: () => procs[idx++] });

  await h.runCommand("stream");
  await h.runEnd("resume", "s1");

  h.setSessionId("s2");
  await h.runTurnStart();
  assert.equal(h.spawned.length, 2);

  // Let the background drain loop observe the immediate failure exit.
  await new Promise((r) => setTimeout(r, 10));

  assert.equal(h.statuses.at(-1), undefined);
  assert.ok(h.logs.some((m) => m.includes("attach failed")));
  const statusRes = await h.runCommand("stream status");
  assert.match(statusRes.text, /Not streaming/);
});

test("retries resume auto-attach on next turn if transcript does not exist yet", async () => {
  const first = createFakeProc([
    "entire stream: live: session s1 at https://entire.com/gh/entireio/entire-stream/live/s1\n",
  ]);
  const missing = createFakeProc(["claude: no such Claude session s2 in /tmp/projects\n"], 1);
  missing.finish(1);
  const ready = createFakeProc([
    "entire stream: live: session s2 at https://entire.com/gh/entireio/entire-stream/live/s2\n",
  ]);

  let idx = 0;
  const procs = [first, missing, ready];
  const h = setupHarness({ sessionId: "s1", onSpawn: () => procs[idx++] });

  await h.runCommand("stream");
  await h.runEnd("resume", "s1");

  h.setSessionId("s2");
  await h.runTurnStart();
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(h.spawned.length, 2);
  assert.equal(h.statuses.at(-1), "● streaming (resuming)");

  // Next turn retries and succeeds once the transcript exists.
  await h.runTurnStart();
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(h.spawned.length, 3);
  assert.equal(h.statuses.at(-1), "● streaming");

  await h.runCommand("stream off");
  assert.equal(ready.closed, true);
});

test("plugin manifest and hooks.json wire up register.js", async () => {
  const manifest = JSON.parse(
    readFileSync(path.join(pluginRoot, ".claude-plugin", "plugin.json"), "utf8"),
  );
  assert.equal(manifest.name, "entire-stream");
  assert.ok(manifest.version);

  const hooks = JSON.parse(readFileSync(path.join(hooksDir, "hooks.json"), "utf8"));
  assert.ok(Array.isArray(hooks.modules) && hooks.modules.includes("./register.js"));
  for (const rel of hooks.modules) {
    const mod = await import(path.join(hooksDir, rel));
    assert.equal(typeof mod.register, "function");
  }
});
