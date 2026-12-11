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

function liveLine(id) {
  // What `entire stream` prints once a session's stream starts (agentrun's liveLink).
  return `entire stream: live: session ${id} at https://api.example.test/api/v0/repos/r1/stream/sessions/${id}/events\n`;
}

function failingProc(message) {
  return {
    closed: false,
    next() {
      return Promise.reject(new Error(message));
    },
    return() {
      this.closed = true;
      return Promise.resolve({ done: true, value: { code: 0, signal: null } });
    },
  };
}

const tick = () => new Promise((r) => setTimeout(r, 10));

function setupHarness({ sessionId = "485eb122-4480-4a41-be3d-4106003f5f18", onSpawn, options }) {
  const hooks = new Map();
  const registeredCommands = [];
  const statuses = [];
  const logs = [];
  const spawned = [];
  const sleeps = [];
  let currentSessionId = sessionId;

  const on = (event, matcherOrFn, maybeFn) => {
    const fn = typeof matcherOrFn === "function" ? matcherOrFn : maybeFn;
    hooks.set(event, fn);
  };
  register(on, options);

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
    clock: {
      // Never resolves on its own: a test ends the start timeout with fireTimeout.
      sleep: () => new Promise((resolve) => sleeps.push(resolve)),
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
    fireTimeout: () => {
      for (const resolve of sleeps.splice(0)) resolve();
    },
    runStart: () => hooks.get("session.start")($, {}, async (e) => e),
    runCommand: (args) => hooks.get("command.run")($, { command: "entire", args }),
    runEnd: (reason, sid = currentSessionId) =>
      hooks.get("session.end")($, { reason, sessionId: sid }, async (e) => e),
  };
}

test("registers /entire, starts streaming, reports status, and stops cleanly", async () => {
  const id = "485eb122-4480-4a41-be3d-4106003f5f18";
  const proc = createFakeProc([liveLine(id)]);
  const h = setupHarness({ onSpawn: () => proc });

  await h.runStart();
  assert.equal(h.registeredCommands.length, 1);
  assert.equal(h.registeredCommands[0].name, "entire");
  assert.equal(h.registeredCommands[0].immediate, true);

  const startRes = await h.runCommand("stream");
  assert.match(startRes.text, /Streaming this session \(485eb122/);
  assert.match(startRes.text, /conversation so far/);
  // The API's event URL is not a page for people: it is not shown.
  assert.doesNotMatch(startRes.text, /api\/v0/);
  assert.deepEqual(h.spawned[0].argv, ["entire", "stream", "attach", `claude:${id}`]);
  assert.equal(h.statuses.at(-1), "● streaming");

  const dupRes = await h.runCommand("stream");
  assert.match(dupRes.text, /Already streaming/);
  assert.equal(h.spawned.length, 1);

  const statusRes = await h.runCommand("stream status");
  assert.match(statusRes.text, /Streaming this session \(485eb122/);

  const offRes = await h.runCommand("stream off");
  assert.match(offRes.text, /Stopped streaming/);
  assert.equal(proc.closed, true);
  assert.equal(h.statuses.at(-1), undefined);

  const offAgain = await h.runCommand("stream off");
  assert.match(offAgain.text, /not streaming/);
});

test("uses the configured entire binary", async () => {
  const proc = createFakeProc([liveLine("s1")]);
  const h = setupHarness({
    sessionId: "s1",
    options: { entireBinary: " /opt/entire/bin/entire " },
    onSpawn: () => proc,
  });
  await h.runCommand("stream");
  assert.deepEqual(h.spawned[0].argv, ["/opt/entire/bin/entire", "stream", "attach", "claude:s1"]);
});

test("explains a binary that cannot be started", async () => {
  const h = setupHarness({ sessionId: "s1", onSpawn: () => failingProc("ENOENT: entire") });
  const res = await h.runCommand("stream");
  assert.match(res.text, /Could not run `entire`: ENOENT/);
  assert.match(res.text, /\/config/);
  assert.equal(h.statuses.at(-1), undefined);
  assert.match((await h.runCommand("stream status")).text, /Not streaming/);
});

for (const [name, output, want] of [
  ["a session with no transcript yet", "the Claude session to attach: claude: no such Claude session s1 in /tmp/projects\n", /Waiting for the first message/],
  ["a stream plugin without attach", 'unknown command "attach" for "entire stream"\n', /entire plugin upgrade stream/],
  ["a missing stream plugin", "Usage:\n  entire [flags]\n  entire [command]\n", /entire plugin install stream/],
  ["a session another run streams", "entire stream: not streaming: session s1 is already being streamed by pid 42: stop that one first, or stream another session\n", /already being streamed by another run/],
]) {
  test(`explains ${name}`, async () => {
    const proc = createFakeProc([output], 1);
    proc.finish(1);
    const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });
    const res = await h.runCommand("stream");
    assert.match(res.text, want);
    assert.equal(h.statuses.at(-1), undefined);
  });
}

test("shows only the end of other failures", async () => {
  const lines = Array.from({ length: 20 }, (_, i) => `line ${i}`).join("\n");
  const proc = createFakeProc([lines + "\n"], 2);
  proc.finish(2);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });
  const res = await h.runCommand("stream");
  assert.match(res.text, /Could not start streaming:\nline 15\n/);
  assert.doesNotMatch(res.text, /line 14\n/);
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

for (const reason of ["clear", "resume"]) {
  test(`stops on /${reason} and does not stream the next session`, async () => {
    const proc = createFakeProc([liveLine("s1")]);
    const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

    await h.runCommand("stream");
    await h.runEnd(reason, "s1");
    assert.equal(proc.closed, true);
    assert.equal(h.statuses.at(-1), undefined);
    assert.ok(h.logs.some((m) => m.includes("Run `/entire stream` to stream this one")));

    h.setSessionId("s2");
    assert.match((await h.runCommand("stream status")).text, /Not streaming/);
    assert.equal(h.spawned.length, 1);
  });
}

test("ending a session that never streamed says nothing", async () => {
  const h = setupHarness({ sessionId: "s1", onSpawn: () => createFakeProc([]) });
  await h.runEnd("clear", "s1");
  assert.equal(h.logs.length, 0);
  assert.equal(h.statuses.length, 0);
});

test("keeps each session's stream apart", async () => {
  const procs = [createFakeProc([liveLine("s1")]), createFakeProc([liveLine("s2")])];
  let idx = 0;
  const h = setupHarness({ sessionId: "s1", onSpawn: () => procs[idx++] });

  await h.runCommand("stream");
  h.setSessionId("s2");
  assert.match((await h.runCommand("stream status")).text, /Not streaming/);
  await h.runCommand("stream");
  assert.equal(h.spawned.length, 2);

  await h.runCommand("stream off");
  assert.equal(procs[1].closed, true);
  assert.equal(procs[0].closed, false);

  h.setSessionId("s1");
  assert.match((await h.runCommand("stream status")).text, /Streaming this session \(s1\)/);
});

test("cancels cleanly if /entire stream off runs while startup is still waiting", async () => {
  const proc = createFakeProc([]);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

  const startPromise = h.runCommand("stream");
  await tick();
  assert.equal(h.statuses.at(-1), "● streaming (starting)");

  const offRes = await h.runCommand("stream off");
  assert.match(offRes.text, /Stopped streaming/);
  assert.equal(proc.closed, true);

  const startRes = await startPromise;
  assert.match(startRes.text, /cancelled/i);
  assert.equal(h.statuses.at(-1), undefined);
});

test("returns after the start timeout and goes live in the background", async () => {
  const proc = createFakeProc([]);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

  const startPromise = h.runCommand("stream");
  await tick();
  h.fireTimeout();
  const startRes = await startPromise;
  assert.match(startRes.text, /Still starting/);
  assert.match((await h.runCommand("stream status")).text, /Starting to stream/);
  assert.match((await h.runCommand("stream")).text, /Already starting/);
  assert.equal(h.spawned.length, 1);

  proc.push(liveLine("s1"));
  await tick();
  assert.equal(h.statuses.at(-1), "● streaming");
  assert.match((await h.runCommand("stream status")).text, /Streaming this session \(s1\)/);
});

test("clears status and tells the person when the attach child exits unexpectedly", async () => {
  const proc = createFakeProc([liveLine("s1")]);
  const h = setupHarness({ sessionId: "s1", onSpawn: () => proc });

  await h.runCommand("stream");
  assert.equal(h.statuses.at(-1), "● streaming");

  proc.finish(1);
  await tick();

  assert.equal(h.statuses.at(-1), undefined);
  assert.ok(h.logs.some((m) => m.includes("stopped unexpectedly")));
  const statusRes = await h.runCommand("stream status");
  assert.match(statusRes.text, /Not streaming/);
});

test("plugin manifest and hooks.json wire up register.js", async () => {
  const manifest = JSON.parse(
    readFileSync(path.join(pluginRoot, ".claude-plugin", "plugin.json"), "utf8"),
  );
  assert.equal(manifest.name, "entire-stream");
  assert.ok(manifest.version);
  assert.equal(manifest.userConfig?.entireBinary?.type, "string");

  const hooks = JSON.parse(readFileSync(path.join(hooksDir, "hooks.json"), "utf8"));
  assert.ok(Array.isArray(hooks.modules) && hooks.modules.includes("./register.js"));
  for (const rel of hooks.modules) {
    const mod = await import(path.join(hooksDir, rel));
    assert.equal(typeof mod.register, "function");
  }
});
