import assert from "node:assert/strict";
import { appendFileSync, chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import Console from "./console.ts";
import { setTimeout as delay } from "node:timers/promises";
import EntireStreamPlugin from "./entire-stream.ts";

function withFakeEntire(t, script) {
  const dir = mkdtempSync(path.join(tmpdir(), "opencode-entire-stream-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const argsFile = path.join(dir, "args.log");
  if (script !== null) {
    const bin = path.join(dir, "entire");
    writeFileSync(bin, `#!/bin/sh\nprintf '%s\\n' "$*" >> "${argsFile}"\n${script}`, "utf8");
    chmodSync(bin, 0o755);
  }
  const prevPath = process.env.PATH || "";
  process.env.PATH = script !== null ? `${dir}${path.delimiter}${prevPath}` : dir;
  t.after(() => {
    process.env.PATH = prevPath;
  });
  return {
    dir,
    readArgs: () => {
      try {
        return readFileSync(argsFile, "utf8");
      } catch {
        return "";
      }
    },
  };
}

const LIVE_SCRIPT = `
echo "entire stream: live: session ses_1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_1/events (OpenCode)"
exec sleep 30
`;

test("registers /entire command, starts streaming, reports status, and stops cleanly", async (t) => {
  const env = withFakeEntire(t, LIVE_SCRIPT);
  const toasts = [];
  const hooks = await EntireStreamPlugin({
    directory: env.dir,
    client: {
      tui: {
        showToast: async ({ body }) => {
          toasts.push(body);
        },
      },
    },
  });

  const cfg = {};
  await hooks.config(cfg);
  assert.ok(cfg.command?.entire?.description);

  const out1 = { parts: [{ type: "text", text: "placeholder" }] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: '"stream"' }, out1);
  assert.match(out1.parts[0].text, /built-in, repository, and user redaction/);
  assert.doesNotMatch(out1.parts[0].text, /\/api\/v0\//);
  assert.equal(toasts.at(-1).variant, "success");

  // Duplicate start does not spawn a second attach process.
  const outDup = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, outDup);
  assert.match(outDup.parts[0].text, /Already streaming/);
  assert.equal(env.readArgs().trim().split("\n").length, 1);

  const outStatus = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream   status" }, outStatus);
  assert.match(outStatus.parts[0].text, /Streaming session ses_1/);

  const outOff = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream  off" }, outOff);
  assert.match(outOff.parts[0].text, /Stopped streaming/);

  const outAfter = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream status" }, outAfter);
  assert.match(outAfter.parts[0].text, /Not streaming/);

  await hooks.dispose();
});

test("keeps streams isolated per session and stops on session.deleted / dispose", async (t) => {
  const env = withFakeEntire(t, LIVE_SCRIPT);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_a", arguments: "stream" }, { parts: [] });
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_b", arguments: "stream" }, { parts: [] });

  await hooks.event({ event: { type: "session.deleted", properties: { info: { id: "ses_a" } } } });

  const statusA = { parts: [] };
  const statusB = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_a", arguments: "stream status" }, statusA);
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_b", arguments: "stream status" }, statusB);
  assert.match(statusA.parts[0].text, /Not streaming/);
  assert.match(statusB.parts[0].text, /Streaming session ses_b/);

  await hooks.dispose();
  const statusBAfter = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_b", arguments: "stream status" }, statusBAfter);
  assert.match(statusBAfter.parts[0].text, /Not streaming/);
});

test("explains missing session and refuses invalid session ID", async (t) => {
  const env = withFakeEntire(t, `echo "the OpenCode session to attach: opencode: no such OpenCode session ses_1" >&2; exit 1\n`);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  const bad = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "../bad id", arguments: "stream" }, bad);
  assert.match(bad.parts[0].text, /valid OpenCode session ID/);
  assert.equal(env.readArgs(), "");

  const missing = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, missing);
  assert.match(missing.parts[0].text, /Waiting for the first message/);
});

test("explains missing stream plugin (usage output) and older CLI without redaction-config", async (t) => {
  const envUsage = withFakeEntire(t, `printf 'Usage:\n  entire [flags]\n  entire [command]\n' >&2; exit 1\n`);
  const hooksUsage = await EntireStreamPlugin({ directory: envUsage.dir });
  const outUsage = { parts: [] };
  await hooksUsage["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, outUsage);
  assert.match(outUsage.parts[0].text, /entire plugin install stream/);
  await hooksUsage.dispose();

  const envOld = withFakeEntire(t, `echo "start the live stream: load redaction config: your entire CLI does not support 'entire redaction-config'; upgrade entire" >&2; exit 1\n`);
  const hooksOld = await EntireStreamPlugin({ directory: envOld.dir });
  const outOld = { parts: [] };
  await hooksOld["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, outOld);
  assert.match(outOld.parts[0].text, /upgrade `entire` to v0\.14\.1/);
  await hooksOld.dispose();
});

test("explains missing entire binary cleanly without a second close toast", async (t) => {
  const env = withFakeEntire(t, null);
  const toasts = [];
  const hooks = await EntireStreamPlugin({
    directory: env.dir,
    client: {
      tui: {
        showToast: async ({ body }) => {
          toasts.push(body);
        },
      },
    },
  });

  const out = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, out);
  assert.match(out.parts[0].text, /Could not find `entire` on PATH/);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(toasts.length, 1);
  assert.match(toasts[0].message, /Could not find `entire` on PATH/);
});

test("returns background-starting message when attach takes longer than startTimeoutMs", async (t) => {
  const env = withFakeEntire(t, "exec sleep 30\n");
  const hooks = await EntireStreamPlugin({ directory: env.dir }, { startTimeoutMs: 50 });

  const out = { parts: [{ type: "text", text: "placeholder" }] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, out);
  assert.match(out.parts[0].text, /Still starting the stream in the background/);

  const statusOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream status" }, statusOut);
  assert.match(statusOut.parts[0].text, /Starting stream for session ses_1/);

  await hooks.dispose();
});

test("notifies and clears state when attach child exits unexpectedly after starting", async (t) => {
  const exitSoon = `
echo "entire stream: live: session ses_1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_1/events (OpenCode)"
sleep 0.05
exit 2
`;
  const env = withFakeEntire(t, exitSoon);
  const toasts = [];
  const hooks = await EntireStreamPlugin({
    directory: env.dir,
    client: {
      tui: {
        showToast: async ({ body }) => {
          toasts.push(body);
        },
      },
    },
  });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, { parts: [] });
  await new Promise((r) => setTimeout(r, 150));

  assert.ok(toasts.some((toast) => toast.variant === "warning" && /stopped unexpectedly/.test(toast.message)));
  const statusOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream status" }, statusOut);
  assert.match(statusOut.parts[0].text, /Not streaming/);
});

test("shows web viewer URL when attach prints one", async (t) => {
  const webScript = `
echo "entire stream: live: session ses_1 at https://entire.com/gh/entireio/entire-stream/live/ses_1 (OpenCode)"
exec sleep 30
`;
  const env = withFakeEntire(t, webScript);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  const out = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, out);
  assert.match(out.parts[0].text, /https:\/\/entire\.com\/gh\/entireio\/entire-stream\/live\/ses_1/);

  await hooks.dispose();
});

test("escalates to SIGKILL on the full process group when dispatcher and worker ignore SIGTERM", async (t) => {
  const pidDir = mkdtempSync(path.join(tmpdir(), "oc-kill-"));
  t.after(() => rmSync(pidDir, { recursive: true, force: true }));
  const dispatcherPidFile = path.join(pidDir, "dispatcher.pid");
  const workerPidFile = path.join(pidDir, "worker.pid");
  // Models `entire` spawning an `entire-stream` child worker that also ignores SIGTERM.
  const stubbornScript = `
trap '' TERM
echo $$ > "${dispatcherPidFile}"
sh -c 'trap "" TERM; echo $$ > "${workerPidFile}"; while true; do sleep 1; done' &
while [ ! -s "${workerPidFile}" ]; do sleep 0.01; done
echo "entire stream: live: session ses_k1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_k1/events (OpenCode)"
wait
`;
  const env = withFakeEntire(t, stubbornScript);
  const hooks = await EntireStreamPlugin({ directory: env.dir }, { stopWaitMs: 80 });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_k1", arguments: "stream" }, { parts: [] });
  const dispatcherPid = Number(readFileSync(dispatcherPidFile, "utf8").trim());
  const workerPid = Number(readFileSync(workerPidFile, "utf8").trim());
  assert.ok(dispatcherPid > 0 && workerPid > 0, "expected both dispatcher and worker PIDs");

  const offOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_k1", arguments: "stream off" }, offOut);
  assert.match(offOut.parts[0].text, /Stopped streaming/);

  // Both dispatcher and child worker must be terminated after SIGKILL escalation.
  assert.throws(() => process.kill(dispatcherPid, 0), { code: "ESRCH" });
  assert.throws(() => process.kill(workerPid, 0), { code: "ESRCH" });
});

test("pending start is cancelled if a stop or dispose arrives while waiting", async (t) => {
  const slowExitScript = `
trap 'sleep 0.08; exit 0' TERM
echo "entire stream: live: session ses_c1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_c1/events (OpenCode)"
while true; do sleep 0.02; done
`;
  const env = withFakeEntire(t, slowExitScript);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_c1", arguments: "stream" }, { parts: [] });

  const off1 = { parts: [] };
  const startPending = { parts: [] };
  const off2 = { parts: [] };
  const p1 = hooks["command.execute.before"]({ command: "entire", sessionID: "ses_c1", arguments: "stream off" }, off1);
  const p2 = hooks["command.execute.before"]({ command: "entire", sessionID: "ses_c1", arguments: "stream" }, startPending);
  const p3 = hooks["command.execute.before"]({ command: "entire", sessionID: "ses_c1", arguments: "stream off" }, off2);
  await Promise.all([p1, p2, p3]);

  assert.match(startPending.parts[0].text, /Streaming cancelled/);
  const statusOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_c1", arguments: "stream status" }, statusOut);
  assert.match(statusOut.parts[0].text, /Not streaming/);

  await hooks.dispose();
});

test("stops all active streams on server.instance.disposed", async (t) => {
  const env = withFakeEntire(t, LIVE_SCRIPT);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_d1", arguments: "stream" }, { parts: [] });
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_d2", arguments: "stream" }, { parts: [] });

  await hooks.event({ event: { type: "server.instance.disposed" } });

  const s1 = { parts: [] };
  const s2 = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_d1", arguments: "stream status" }, s1);
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_d2", arguments: "stream status" }, s2);
  assert.match(s1.parts[0].text, /Not streaming/);
  assert.match(s2.parts[0].text, /Not streaming/);

  await hooks.dispose();
});

test("waits for pending stop before starting again on the same session", async (t) => {
  const slowExitScript = `
trap 'sleep 0.08; exit 0' TERM
echo "entire stream: live: session ses_r1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_r1/events (OpenCode)"
while true; do sleep 0.02; done
`;
  const env = withFakeEntire(t, slowExitScript);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_r1", arguments: "stream" }, { parts: [] });

  const offOut = { parts: [] };
  const restartOut = { parts: [] };
  const stopPromise = hooks["command.execute.before"]({ command: "entire", sessionID: "ses_r1", arguments: "stream off" }, offOut);
  const startPromise = hooks["command.execute.before"]({ command: "entire", sessionID: "ses_r1", arguments: "stream" }, restartOut);
  await Promise.all([stopPromise, startPromise]);

  assert.match(offOut.parts[0].text, /Stopped streaming/);
  assert.match(restartOut.parts[0].text, /Streaming to Entire/);

  const statusOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_r1", arguments: "stream status" }, statusOut);
  assert.match(statusOut.parts[0].text, /Streaming session ses_r1/);

  await hooks.dispose();
});

async function until(check) {
  for (let i = 0; i < 300; i++) {
    if (check()) return;
    await delay(10);
  }
  assert.fail("Timed out waiting for " + check);
}

async function terminal(t, readyID = "ses_1") {
  const env = withFakeEntire(t, `
echo '{"kind":"ready","host_id":"host","session_id":"${readyID}"}'
exec "${process.execPath}" driver.cjs
`);
  const file = (name) => path.join(env.dir, name);
  writeFileSync(file("driver.cjs"), `
    const fs = require("fs");
    let n = fs.statSync("commands").size;
    process.stdin.on("data", b => fs.appendFileSync("receipts", b));
    process.stdin.on("end", () => process.exit(0));
    setInterval(() => {
      const data = fs.readFileSync("commands");
      if (data.length > n) process.stdout.write(data.subarray(n));
      n = data.length;
    }, 5);
  `);
  writeFileSync(file("commands"), "");
  writeFileSync(file("receipts"), "");
  const receipts = () => readFileSync(file("receipts"), "utf8").trim().split("\n").filter(Boolean).map(JSON.parse);
  const emit = (frame) => appendFileSync(file("commands"), JSON.stringify(frame) + "\n");
  let dispose, toggle, onClose;
  const events = {};
  const calls = [];
  const toasts = [];
  const dialog = {
    open: false,
    replace(render, close) { this.open = true; this.props = render(); onClose = close; },
    clear() { this.open = false; onClose?.(); },
  };
  const api = {
    command: { register(fn) { toggle = fn()[0].onSelect; return () => {}; } },
    event: { on(name, fn) { events[name] = fn; return () => delete events[name]; } },
    lifecycle: { signal: new AbortController().signal, onDispose(fn) { dispose = fn; } },
    route: { current: { name: "session", params: { sessionID: "ses_1" } } },
    state: { path: { directory: env.dir }, session: { get: () => ({ directory: env.dir }), status: () => undefined } },
    ui: { dialog, DialogConfirm: props => props, toast: body => toasts.push(body) },
    client: { session: { prompt: async args => {
      calls.push(args);
      return { data: { info: { role: "assistant", sessionID: args.sessionID, parentID: args.messageID } } };
    } } },
  };
  await Console.tui(api);
  t.after(() => dispose());
  await toggle();
  if (readyID === "ses_1") await until(() => receipts().length > 0);
  const prompt = (seq, text = "hello 🌲", expires = Date.now() + 20000) =>
    emit({ kind: "cmd.prompt", seq, turn_id: "turn" + seq, text, expires_at_ms: expires });
  return { ...env, api, receipts, emit, prompt, calls, dialog, toggle, toasts, events };
}

test("Console uses local approval and correlates user and assistant messages, even across reattach", async t => {
  const h = await terminal(t);
  assert.equal(h.readArgs().trim(), "stream attach --console opencode:ses_1");
  assert.equal(h.receipts()[0].bind_prompt_turns, true);
  const response = Promise.withResolvers();
  h.api.client.session.prompt = args => { h.calls.push(args); return response.promise; };
  h.prompt(1);
  h.prompt(1);
  await until(() => h.dialog.open);
  assert.equal(h.calls.length, 0);
  h.dialog.props.onConfirm();
  const [request] = h.calls;
  assert.equal(request.sessionID, "ses_1");
  assert.deepEqual(request.parts, [{ type: "text", text: "hello 🌲" }]);
  const update = sessionID => h.events["message.updated"]({ properties: { info: { sessionID, id: request.messageID, role: "user" } } });
  update("other");
  h.prompt(2);
  await until(() => h.receipts().length === 2);
  assert.equal(h.receipts()[1].kind, "prompt.cancelled");
  update("ses_1");
  await until(() => h.receipts().some(f => f.kind === "prompt.read"));
  response.resolve({ data: { info: { sessionID: "ses_1", role: "assistant", parentID: request.messageID } } });
  await until(() => h.receipts().some(f => f.kind === "turn.end"));
  assert.deepEqual(h.receipts().slice(2), [
    { kind: "turn.start", turn_id: "turn1" },
    { kind: "prompt.read", seq: 1, turn_id: "turn1" },
    { kind: "turn.end", turn_id: "turn1", reason: "completed" },
  ]);
  await h.toggle();
  await h.toggle();
  await until(() => h.receipts().length === 6);
  h.prompt(1);
  await until(() => h.receipts().some(f => f.kind === "prompt.forgotten"));
  assert.equal(h.calls.length, 1);
  assert.equal(h.dialog.open, false);
});

test("Console refuses stale or unsafe prompts, a changed session, denial and late approval after End", async t => {
  const h = await terminal(t);
  h.prompt(1, "/model");
  h.prompt(2, "!echo");
  h.prompt(3, "late", Date.now() - 1);
  h.prompt(4);
  await until(() => h.dialog.open);
  h.api.route.current.params.sessionID = "other";
  h.dialog.props.onConfirm();
  h.api.route.current.params.sessionID = "ses_1";
  h.prompt(5);
  await until(() => h.dialog.open);
  h.dialog.props.onCancel();
  await until(() => h.receipts().length === 6);
  assert.deepEqual(h.receipts().filter(f => f.kind === "prompt.cancelled").map(f => f.seq), [1,2,3,4,5]);
  h.prompt(6);
  await until(() => h.dialog.open);
  h.emit({ kind: "cmd.finish" });
  await until(() => !h.dialog.open);
  h.dialog.props.onConfirm();
  assert.equal(h.calls.length, 0);
});

test("Console rejects a bridge for another session", async t => {
  const h = await terminal(t, "ses_other");
  assert.deepEqual(h.receipts(), []);
  assert.ok(h.toasts.some(t => t.message.includes("unavailable")));
});

test("an unrelated SDK reply disconnects without inventing a receipt", async t => {
  const h = await terminal(t);
  h.api.client.session.prompt = async () => ({
    data: { info: { sessionID: "ses_1", role: "assistant", parentID: "local" } },
  });
  h.prompt(1);
  await until(() => h.dialog.open);
  h.dialog.props.onConfirm();
  await until(() => h.toasts.some(x => x.message.includes("before retrying")));
  assert.deepEqual(h.receipts().map(x => x.kind), ["permission.mode"]);
});

test("a web prompt can expire while awaiting local consent", async t => {
  const h = await terminal(t);
  h.prompt(1, "review", Date.now() + 400);
  await until(() => h.dialog.open);
  await until(() => !h.dialog.open);
  h.dialog.props.onConfirm();
  await until(() => h.receipts().length === 2);
  assert.equal(h.receipts()[1].kind, "prompt.cancelled");
  assert.equal(h.calls.length, 0);
});

// Optional contract check in a temporary copy with the SDK installed. No
// OpenCode process, model provider, network connection or user config.
if (process.env.ENTIRE_TEST_OPENCODE_SDK === "1") {
  test("OpenCode SDK sends only the approved text to the attached session", async t => {
    const { createOpencodeClient } = await import("@opencode-ai/sdk/v2");
    const h = await terminal(t);
    const requests = [];
    h.api.client = createOpencodeClient({
      baseUrl: "http://localhost:1",
      fetch: async request => {
        const body = await request.json();
        requests.push({ url: new URL(request.url), method: request.method, body });
        return Response.json({
          info: { role: "assistant", sessionID: "ses_1", parentID: body.messageID },
          parts: [],
        });
      },
    });
    h.prompt(10, "SDK test");
    await until(() => h.dialog.open);
    h.dialog.props.onConfirm();
    await until(() => h.receipts().some(f => f.kind === "turn.end"));
    assert.equal(requests.length, 1);
    const [{ url, method, body }] = requests;
    assert.equal(url.pathname, "/session/ses_1/message");
    assert.equal(url.searchParams.get("directory"), h.dir);
    assert.equal(method, "POST");
    assert.match(body.messageID, /^msg_/);
    assert.deepEqual(body.parts, [{ type: "text", text: "SDK test" }]);
    assert.deepEqual(Object.keys(body).sort(), ["messageID", "parts"]);
  });
}
