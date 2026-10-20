// entire-stream: streams this Pi session to a local `entire-stream`
// observer. Installed by `entire stream hooks install`, removed by
// `entire stream hooks uninstall`. It does nothing unless ENTIRE_STREAM is
// set to a local observer, and it never blocks or fails Pi: requests have
// short timeouts, errors are ignored, and only session_shutdown waits (at
// most 1 s). At a top-level session's start it shows where the session can
// be watched, when the observer answers with a live link. Plain JavaScript syntax, so it loads without a TypeScript step.
import { request } from "node:http";

export default function (pi) {
  const value = process.env.ENTIRE_STREAM || "";
  const hash = value.indexOf("#");
  if (hash < 0) return;
  const url = value.slice(0, hash);
  const token = value.slice(hash + 1);
  if (!localEndpoint(url, token)) return; // content is unredacted: never send it elsewhere
  // The Pi session that started this process, if any: we are its subagent.
  // Read once per process: Pi re-runs this factory on /new, /fork, /resume
  // and /reload, after our own session_start overwrote the variable.
  globalThis.__entireStreamParent ??= process.env.ENTIRE_STREAM_PARENT || "";
  const parent = globalThis.__entireStreamParent;

  let session = { id: "", file: "", cwd: "" };
  let seq = 0; // Message events sent (file-less subagent only)
  let lost = false; // an event (not a preview) could not be delivered
  let stopped = false; // shutdown is over: queued events are dropped
  const open = new Set(); // requests in flight, destroyed at shutdown
  // Lifecycle events and Messages go out one at a time, in order; Pi never
  // waits for this chain (except, bounded, at shutdown). Previews don't use it.
  let chain = Promise.resolve();
  const throttles = new Map();

  // node:http, not fetch: Pi sends fetch through the user's HTTP proxy
  // (undici's global dispatcher), and this content must stay on loopback.
  // No keep-alive and no redirects; the timeout's timer is unref'd. It
  // never rejects: anything that throws (a body JSON can't encode) is false.
  // onLive, if given, gets the answer's live link (read separately: the
  // result doesn't wait for the body).
  function post(body, ms, onLive) {
    return new Promise((resolve) => {
      let req;
      const done = (ok) => {
        open.delete(req);
        resolve(ok);
      };
      try {
        const data = JSON.stringify(body);
        const headers = { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(data), Authorization: "Bearer " + token };
        req = request(url, { method: "POST", headers, agent: false, signal: AbortSignal.timeout(ms) }, (res) => {
          done(res.statusCode === 202);
          if (!onLive || res.statusCode !== 202) {
            res.resume();
            return;
          }
          let text = "";
          res.setEncoding("utf8");
          res.on("data", (chunk) => {
            if (text.length < 4096) text += chunk;
          });
          res.on("end", () => {
            try {
              const live = JSON.parse(text).live;
              if (typeof live === "string" && live) onLive(live);
            } catch {
              // no link: nothing to show
            }
          });
          res.on("error", () => {});
        });
        req.on("error", () => done(false));
        req.on("close", () => done(false));
        open.add(req);
        req.end(data);
      } catch {
        if (req) req.destroy();
        done(false);
      }
    });
  }
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms).unref());
  function payload(kind, extra) {
    return Object.assign({ agent: "pi", kind, repo: session.cwd, sessionId: session.id, transcript: session.file, parent }, extra || {});
  }
  // send queues a lifecycle event behind everything sent before it.
  function send(kind, extra, onLive) {
    if (!session.id) return;
    const body = payload(kind, extra);
    chain = chain
      .then(async () => {
        if (!stopped && !(await post(body, 500, onLive))) lost = true;
      })
      .catch(() => {
        lost = true;
      });
  }
  function remember(ctx) {
    const sm = ctx.sessionManager;
    session = { id: sm.getSessionId(), file: sm.getSessionFile() || "", cwd: ctx.cwd };
  }
  const fileless = () => parent !== "" && session.file === "";

  // At most one preview per throttle key every 100 ms; the latest wins.
  function preview(throttleKey, body) {
    let t = throttles.get(throttleKey);
    if (!t) {
      t = { pending: null, timer: null };
      throttles.set(throttleKey, t);
    }
    t.pending = body;
    if (t.timer) return;
    const flush = () => {
      if (!t.pending) {
        t.timer = null;
        throttles.delete(throttleKey);
        return;
      }
      if (session.id && !stopped) void post(payload("Preview", { preview: t.pending }), 500);
      t.pending = null;
      t.timer = setTimeout(flush, 100).unref();
    };
    flush();
  }

  pi.on("session_start", async (_event, ctx) => {
    remember(ctx);
    seq = 0;
    lost = false;
    // Any `pi` this session starts (a subagent tool, a bash command) is its child.
    process.env.ENTIRE_STREAM_PARENT = session.id;
    // A subagent's link is shown by its parent's page, not in its own UI.
    const showLive = parent === "" && ctx.hasUI ? (live) => ctx.ui.notify("Streaming live: " + live, "info") : undefined;
    send("SessionStart", undefined, showLive);
  });
  pi.on("before_agent_start", async (event, ctx) => {
    remember(ctx);
    // Pi writes a new session's file only at its first answer: with the
    // prompt the observer shows it first. Text only, and at most 512 Ki
    // characters, so even fully escaped it fits the receiver's 4 MiB body
    // limit (Message events have the same limit); otherwise it comes from the file.
    const prompt = event.prompt;
    const ok = typeof prompt === "string" && prompt.length <= 512 * 1024 && !(event.images && event.images.length);
    send("TurnStart", ok ? { prompt } : undefined);
  });
  pi.on("agent_end", async (event, ctx) => {
    remember(ctx);
    const last = (event.messages || []).filter((m) => m.role === "assistant").pop();
    send("TurnEnd", { failed: !!last && last.stopReason === "error" });
  });
  pi.on("session_tree", async (event) => {
    send("Branch", { leaf: { old: event.oldLeafId ?? null, new: event.newLeafId ?? null } });
  });
  // With a tool_call handler, Pi first waits for its queued agent events,
  // which includes writing the assistant message that made the call to the
  // session file; only then does it run the tool. So a subagent's launch is
  // in the parent's file before the child reports itself.
  pi.on("tool_call", async () => undefined);
  pi.on("message_update", async (event) => {
    const m = event.message;
    if (!m || m.role !== "assistant") return;
    const key = session.id + ":" + m.timestamp;
    const blocks = Array.isArray(m.content) ? m.content : [];
    const text = blocks.filter((b) => b.type === "text").map((b) => b.text).join("");
    const thinking = blocks.filter((b) => b.type === "thinking").map((b) => b.thinking).join("");
    if (thinking) preview(key + "#thinking", { key, kind: "thinking", text: thinking });
    if (text) preview(key, { key, kind: "message", text });
  });
  pi.on("tool_execution_update", async (event) => {
    preview("tool:" + event.toolCallId, { key: event.toolCallId, kind: "tool", partial: event.partialResult });
  });
  // A subagent with no session file: its finished messages exist only here.
  pi.on("message_end", async (event) => {
    if (!fileless() || !event.message) return;
    seq += 1;
    const body = payload("Message", { seq, message: event.message });
    chain = chain
      .then(async () => {
        if (stopped || (await post(body, 2000))) return;
        await sleep(200);
        if (stopped || !(await post(body, 2000))) lost = true;
      })
      .catch(() => {
        lost = true;
      });
  });
  // Pi waits for this handler on quit, /new, /resume, /fork and /reload, and
  // a subagent tool waits for its child's exit: flush what is queued (a
  // healthy observer answers in milliseconds), but never take more than 1 s.
  // Afterwards nothing of ours keeps the process alive: in print mode Pi
  // doesn't call process.exit.
  pi.on("session_shutdown", async () => {
    if (!session.id) return;
    let timer;
    const drained = await Promise.race([
      chain.then(() => true),
      new Promise((r) => {
        timer = setTimeout(() => r(false), 750);
      }),
    ]);
    clearTimeout(timer);
    stopped = true;
    for (const req of open) req.destroy();
    if (!drained) lost = true;
    await post(payload("SessionEnd", { seq, failed: lost }), 250);
  });
}

// localEndpoint mirrors the observer's own check (validateLocalURL in
// transport.go): http to a literal loopback IP, without credentials or
// query, and the observer's long token.
function localEndpoint(raw, token) {
  let u;
  try {
    u = new URL(raw);
  } catch {
    return false;
  }
  const h = u.hostname;
  const loopback = /^127\.\d+\.\d+\.\d+$/.test(h) || h === "[::1]" || /^\[::ffff:7f[0-9a-f]{2}:[0-9a-f]{1,4}\]$/.test(h);
  return u.protocol === "http:" && loopback && !u.username && !u.password && !u.search && token.length >= 32;
}
