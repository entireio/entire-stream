// Fake Claude engine. The real plugin talks over pipes to RunStdio in Go.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { register } from "../../../../plugins/claude-code/hooks/register.ts";

const hooks = new Map();
register((name, ...args) => {
  const handler = args.at(-1);
  hooks.set(name, handler);
  return {
    catch(fallback) {
      hooks.set(name, async (...params) => {
        try { return await handler(...params); }
        catch (error) { return fallback(...params, error); }
      });
    },
  };
}, {});
const id = "session-plugin";
const input = process.stdin[Symbol.asyncIterator]();
process.stdin.setEncoding("utf8");
const call = (name, event) => hooks.get(name)(engine, event, async () => ({}));
let stopped = "";
const engine = {
  turn: { abort: async ({ turnId }) => { assert.equal(turnId, "turn-1"); stopped = turnId; } },
  command: { run: async () => assert.fail("web prompts cannot run native commands") },
  session: { id: async () => id, info: async () => ({ state: { status: "idle" } }), model: async () => "claude-sonnet-5-5" },
  state: { get: async ({ plugin, key }) => {
    assert.equal(plugin, "engine");
    assert.equal(key, "mode");
    return { value: "default", version: 1 };
  } },
  ui: { status() {}, log: console.error },
  clock: { now: Date.now, sleep: (ms, options) => sleep(ms, undefined, options) },
  process: {
    open: async () => ({ token: 1 }),
    read: async () => {
      const step = await input.next();
      return step.done ? { exit: { code: 0 } } : { stream: "stdout", text: step.value };
    },
    send: async ({ text }) => { process.stdout.write(text); },
    close: async () => { process.stdin.destroy(); },
  },
  prompt: {
    submit: async ({ text }) => {
      assert.equal(text, "show status");
      const append = (origin) => call("session.append", {
        origin, door: "prompt", uuid: origin.kind,
        message: { type: "user", content: [{ type: "text", text }] },
      });
      await append({ kind: "composer" });
      await call("turn.start", { text, turnId: "local" });
      await call("turn.complete", { turnId: "local", reason: "answer" });
      assert.equal(stopped, "");
      await append({ kind: "plugin", name: "entire-stream" });
      await call("turn.start", { text, turnId: "turn-1" });
      const answer = await call("classic.PermissionRequest", {
        session_id: id, permission_mode: "default", tool_name: "Read",
        tool_input: { file_path: "docs/ACME-123456/" + "x".repeat(1 << 20) },
      });
      assert.equal(answer.decision.behavior, "allow");
      for (let i = 0; !stopped && i < 200; i++) await sleep(10);
      assert.equal(stopped, "turn-1");
      await call("turn.complete", { turnId: "turn-1", reason: "aborted" });
      return { text };
    },
  },
};

await call("command.run", { args: "console" });
