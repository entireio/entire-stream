// Runs the Pi extension against a fake Pi API and a fake receiver.
// Run: node --test internal/claudehooks/pi_extension_test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import net from "node:net";
import { spawn } from "node:child_process";

const TOKEN = "t".repeat(32);

// receiver records each request; status picks the answer (202 by default),
// reply its body.
async function receiver(status = () => 202, reply = () => "") {
  const got = [];
  const server = http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      const g = { auth: req.headers.authorization, body: JSON.parse(body) };
      g.status = status(g.body);
      got.push(g);
      res.statusCode = g.status;
      res.end(reply(g.body));
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  server.unref(); // a failed assertion skips close(): don't hang the run
  const url = `http://127.0.0.1:${server.address().port}/hook`;
  return { got, url, close: () => new Promise((r) => server.close(r)) };
}

function fakePi() {
  const handlers = {};
  return { on: (name, fn) => (handlers[name] = fn), handlers, emit: (name, ev, ctx) => handlers[name] && handlers[name](ev, ctx) };
}

const ctx = (id, file) => ({ cwd: "/repo", sessionManager: { getSessionId: () => id, getSessionFile: () => file } });
// waitFor polls until cond() holds (sends are async; under load they can
// take a while), giving up after 5 s so the assertions that follow report.
async function waitFor(cond) {
  for (const deadline = Date.now() + 5000; !cond() && Date.now() < deadline; ) {
    await new Promise((r) => setTimeout(r, 10));
  }
}

async function load(env) {
  for (const k of ["ENTIRE_STREAM", "ENTIRE_STREAM_PARENT"]) delete process.env[k];
  delete globalThis.__entireStreamParent; // a fresh process
  Object.assign(process.env, env);
  const mod = await import("./pi_extension.ts?" + Math.random());
  const pi = fakePi();
  mod.default(pi);
  return pi;
}

test("does nothing without ENTIRE_STREAM", async () => {
  const pi = await load({});
  assert.deepEqual(Object.keys(pi.handlers), []);
});

test("sends nothing to an endpoint the observer would not use", async () => {
  const r = await receiver();
  const port = new URL(r.url).port;
  for (const value of [
    "http://10.0.0.1:" + port + "/hook#" + TOKEN,
    "https://127.0.0.1:" + port + "/hook#" + TOKEN,
    "http://localhost:" + port + "/hook#" + TOKEN,
    r.url + "#short",
  ]) {
    const pi = await load({ ENTIRE_STREAM: value });
    assert.deepEqual(Object.keys(pi.handlers), [], value);
  }
  assert.equal(r.got.length, 0);
  await r.close();
});

test("shows the live link at a top-level session's start, not a subagent's", async () => {
  const r = await receiver(undefined, (b) => (b.kind === "SessionStart" ? JSON.stringify({ live: "http://web/live/" + b.sessionId }) : ""));
  for (const [env, id, want] of [
    [{}, "s1", ["Streaming live: http://web/live/s1"]],
    [{ ENTIRE_STREAM_PARENT: "s1" }, "c1", []],
  ]) {
    const pi = await load({ ENTIRE_STREAM: r.url + "#" + TOKEN, ...env });
    const shown = [];
    const c = { ...ctx(id, "/f/x_" + id + ".jsonl"), hasUI: true, ui: { notify: (m) => shown.push(m) } };
    await pi.emit("session_start", { reason: "startup" }, c);
    await waitFor(() => shown.length > 0 || r.got.some((g) => g.body.sessionId === id));
    await new Promise((res) => setTimeout(res, 50)); // the body after the answer
    assert.deepEqual(shown, want, id);
  }
  await r.close();
});

test("lifecycle, parent marker and tool_call handler", async () => {
  const r = await receiver();
  const pi = await load({ ENTIRE_STREAM: r.url + "#" + TOKEN });
  await pi.emit("session_start", { reason: "startup" }, ctx("s1", "/f/x_s1.jsonl"));
  await pi.emit("before_agent_start", { prompt: "hello" }, ctx("s1", "/f/x_s1.jsonl"));
  await pi.emit("before_agent_start", { prompt: "see", images: [{ type: "image" }] }, ctx("s1", "/f/x_s1.jsonl"));
  await pi.emit("agent_end", { messages: [{ role: "assistant", stopReason: "error" }] }, ctx("s1", "/f/x_s1.jsonl"));
  await pi.emit("session_tree", { oldLeafId: "a2", newLeafId: null });
  await waitFor(() => r.got.length >= 5);
  assert.equal(process.env.ENTIRE_STREAM_PARENT, "s1");
  assert.ok(pi.handlers.tool_call, "tool_call handler registered");
  const kinds = r.got.map((g) => g.body.kind);
  assert.deepEqual(kinds, ["SessionStart", "TurnStart", "TurnStart", "TurnEnd", "Branch"]);
  assert.equal(r.got[0].auth, "Bearer " + TOKEN);
  assert.deepEqual(r.got[0].body, { agent: "pi", kind: "SessionStart", repo: "/repo", sessionId: "s1", transcript: "/f/x_s1.jsonl", parent: "" });
  assert.equal(r.got[1].body.prompt, "hello");
  assert.equal(r.got[2].body.prompt, undefined, "a prompt with images comes from the file");
  assert.equal(r.got[3].body.failed, true);
  assert.deepEqual(r.got[4].body.leaf, { old: "a2", new: null });
  await r.close();
});

test("previews are throttled; the latest text wins", async () => {
  const r = await receiver();
  const pi = await load({ ENTIRE_STREAM: r.url + "#" + TOKEN });
  await pi.emit("session_start", {}, ctx("s1", "/f/x_s1.jsonl"));
  for (let i = 1; i <= 20; i++) {
    await pi.emit("message_update", { message: { role: "assistant", timestamp: 7, content: [{ type: "text", text: "x".repeat(i) }] } });
  }
  const last = (g) => g.body.kind === "Preview" && g.body.preview.text === "x".repeat(20);
  await waitFor(() => r.got.some(last));
  const previews = r.got.filter((g) => g.body.kind === "Preview");
  assert.ok(previews.length >= 1 && previews.length <= 3, `${previews.length} previews`);
  assert.deepEqual(previews.at(-1).body.preview, { key: "s1:7", kind: "message", text: "x".repeat(20) });
  await r.close();
});

test("a reload (/new, /fork) keeps the process's own parent", async () => {
  const r = await receiver();
  delete globalThis.__entireStreamParent;
  let pi = await load({ ENTIRE_STREAM: r.url + "#" + TOKEN });
  await pi.emit("session_start", {}, ctx("s1", "/f/x_s1.jsonl")); // sets ENTIRE_STREAM_PARENT=s1
  pi = fakePi();
  (await import("./pi_extension.ts?" + Math.random())).default(pi); // Pi re-runs the factory
  await pi.emit("session_start", { reason: "fork" }, ctx("s2", "/f/x_s2.jsonl"));
  await waitFor(() => r.got.some((g) => g.body.sessionId === "s2"));
  const forked = r.got.find((g) => g.body.sessionId === "s2");
  assert.ok(forked, "the forked session was reported");
  assert.equal(forked.body.parent, "", "a forked top-level session is not a subagent");
  await r.close();
});

test("a file-less child sends ordered messages and its last number", async () => {
  const r = await receiver();
  const pi = await load({ ENTIRE_STREAM: r.url + "#" + TOKEN, ENTIRE_STREAM_PARENT: "p1" });
  await pi.emit("session_start", {}, ctx("c1", undefined));
  await pi.emit("message_end", { message: { role: "user", content: "Task: x", timestamp: 1 } });
  await pi.emit("message_end", { message: { role: "assistant", content: [], timestamp: 2 } });
  const started = Date.now();
  await pi.emit("session_shutdown", { reason: "quit" });
  assert.ok(Date.now() - started < 4000, "shutdown waits only for the queue, not its 1 s bound");
  const body = r.got.map((g) => g.body).filter((b) => b.kind !== "SessionStart");
  assert.deepEqual(body.map((b) => [b.kind, b.seq, b.parent]), [["Message", 1, "p1"], ["Message", 2, "p1"], ["SessionEnd", 2, "p1"]]);
  assert.equal(body[2].failed, false);
  assert.equal(process.env.ENTIRE_STREAM_PARENT, "c1", "its own children link to it");
  await r.close();
});

test("a lost child message marks its end failed; later ones still arrive", async () => {
  const r = await receiver((b) => (b.kind === "Message" && b.seq === 1 ? 503 : 202));
  const pi = await load({ ENTIRE_STREAM: r.url + "#" + TOKEN, ENTIRE_STREAM_PARENT: "p1" });
  await pi.emit("session_start", {}, ctx("c1", undefined));
  await pi.emit("message_end", { message: { role: "user", content: "Task: x", timestamp: 1 } });
  await pi.emit("message_end", { message: { role: "assistant", content: [], timestamp: 2 } });
  await pi.emit("session_shutdown", { reason: "quit" });
  const sent = r.got.filter((g) => g.body.kind !== "SessionStart").map((g) => [g.body.kind, g.body.seq, g.status]);
  assert.deepEqual(sent, [["Message", 1, 503], ["Message", 1, 503], ["Message", 2, 202], ["SessionEnd", 2, 202]]);
  assert.equal(r.got.at(-1).body.failed, true);
  await r.close();
});

// runChild runs the extension in a fresh node process, as Pi's process would:
// a session (file-less subagent if parent), `messages` messages, then
// shutdown. It resolves with the child's output and its total run time.
function runChild(receiverURL, { env = {}, parent = "", messages = 0, before = "" } = {}) {
  const code = `
    ${before}
    const mod = await import(${JSON.stringify(new URL("./pi_extension.ts", import.meta.url).href)});
    const h = {};
    mod.default({ on: (n, f) => (h[n] = f) });
    const ctx = { cwd: "/repo", sessionManager: { getSessionId: () => "c1", getSessionFile: () => ${parent ? "undefined" : '"/f/x_c1.jsonl"'} } };
    await h.session_start({}, ctx);
    for (let i = 0; i < ${messages}; i++) await h.message_end({ message: { role: "assistant", content: [], timestamp: i } });
    const s = Date.now();
    await h.session_shutdown({});
    console.log("shutdown", Date.now() - s);`;
  const started = Date.now();
  const child = spawn(process.execPath, ["--input-type=module", "-e", code], {
    env: { ...process.env, ENTIRE_STREAM: receiverURL + "#" + TOKEN, ENTIRE_STREAM_PARENT: parent, ...env },
  });
  let out = "";
  child.stdout.on("data", (c) => (out += c));
  child.stderr.on("data", (c) => (out += c));
  const kill = setTimeout(() => child.kill(), 30000);
  return new Promise((r) =>
    child.on("exit", () => {
      clearTimeout(kill);
      r({ out, ms: Date.now() - started });
    }),
  );
}

test("posts bypass the HTTP proxy Pi installs for fetch", async (t) => {
  const r = await receiver();
  const proxied = [];
  const proxy = http.createServer((req, res) => {
    proxied.push(req.method + " " + req.url);
    res.statusCode = 502;
    res.end();
  });
  proxy.on("connect", (req, sock) => {
    proxied.push("CONNECT " + req.url);
    sock.end("HTTP/1.1 502 Bad Gateway\r\n\r\n");
  });
  await new Promise((done) => proxy.listen(0, "127.0.0.1", done));
  proxy.unref();
  // NODE_USE_ENV_PROXY makes this node's fetch honour HTTP_PROXY, as Pi's
  // EnvHttpProxyAgent does (it ignores NO_PROXY=localhost for 127.0.0.1).
  // A fetch to 127.0.0.2 first checks that the proxy is really in effect.
  const env = { HTTP_PROXY: "http://127.0.0.1:" + proxy.address().port, NO_PROXY: "localhost", NODE_USE_ENV_PROXY: "1" };
  const before = `await fetch("http://127.0.0.2:8080/").catch(() => {});`;
  const { out } = await runChild(r.url, { env, before });
  assert.deepEqual(r.got.map((g) => g.body.kind), ["SessionStart", "SessionEnd"], out);
  await r.close();
  await new Promise((done) => proxy.close(done));
  if (proxied.length === 0) {
    // Node before NODE_USE_ENV_PROXY support never proxies fetch, so the
    // check below would prove nothing here.
    t.skip("this Node's fetch ignores HTTP_PROXY (no NODE_USE_ENV_PROXY support)");
    return;
  }
  assert.ok(proxied.every((p) => p.includes("127.0.0.2")), "the extension's posts went through the proxy: " + proxied.join(", "));
});

test("an observer that never answers holds shutdown and the process up for about 1 s", async () => {
  const sockets = [];
  const hung = net.createServer((s) => sockets.push(s)); // accepts, never answers
  await new Promise((done) => hung.listen(0, "127.0.0.1", done));
  hung.unref();
  const { out, ms } = await runChild(`http://127.0.0.1:${hung.address().port}/hook`, { parent: "p1", messages: 6 });
  const shutdown = Number(/shutdown (\d+)/.exec(out)?.[1]);
  // Lower bounds are the point; upper ones only catch a hang (CI can be slow).
  assert.ok(shutdown >= 900 && shutdown < 3000, out);
  assert.ok(ms < 15000, `the child exited after ${ms} ms: ${out}`);
  for (const s of sockets) s.destroy();
  await new Promise((done) => hung.close(done));
});
