import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import EntireStreamPlugin from "./entire-stream.ts";

// withFakeEntire puts a fake `entire` on PATH (or, with null, none at all).
// It logs each run's arguments, one line per run, and runs `attach` for
// `entire stream attach ...` and `stop` for `entire stream stop ...`.
function withFakeEntire(t, scripts) {
  const dir = mkdtempSync(path.join(tmpdir(), "opencode-entire-stream-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const argsFile = path.join(dir, "args.log");
  if (scripts !== null) {
    const { attach = liveAttach(), stop = "exit 0" } = scripts;
    const bin = path.join(dir, "entire");
    writeFileSync(
      bin,
      `#!/bin/sh
printf '%s\\n' "$*" >> "${argsFile}"
case "$1 $2" in
"stream attach")
${attach}
;;
"stream stop")
${stop}
;;
esac
echo "unexpected: $*" >&2
exit 9
`,
      "utf8",
    );
    chmodSync(bin, 0o755);
  }
  const prevPath = process.env.PATH || "";
  process.env.PATH = scripts !== null ? `${dir}${path.delimiter}${prevPath}` : dir;
  t.after(() => {
    process.env.PATH = prevPath;
  });
  return {
    dir,
    readArgs: () => {
      try {
        return readFileSync(argsFile, "utf8").trim().split("\n").filter(Boolean);
      } catch {
        return [];
      }
    },
  };
}

// What `entire stream attach --detach` prints when its worker is streaming.
// The session's id is the last argument.
function liveAttach({ url, delay } = {}) {
  const link = url ?? 'https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/$sid/events';
  return `${delay ? `sleep ${delay}\n` : ""}for a; do ref="$a"; done
sid="\${ref#opencode:}"
echo "entire stream: live: session $sid at ${link} (OpenCode)"
echo "entire stream: streaming in the background (pid 4242); to stop: kill 4242"
exit 0`;
}

function failWith(stderr) {
  return `printf '%b\\n' ${JSON.stringify(stderr)} >&2; exit 1`;
}

function recordToasts() {
  const toasts = [];
  return { toasts, client: { tui: { showToast: async ({ body }) => void toasts.push(body) } } };
}

async function run(hooks, sessionID, args) {
  const out = { parts: [{ type: "text", text: "placeholder" }] };
  await hooks["command.execute.before"]({ command: "entire", sessionID, arguments: args }, out);
  assert.equal(out.parts.length, 1);
  return out.parts[0].text;
}

async function waitFor(check, ms = 5000) {
  const until = Date.now() + ms;
  while (!check()) {
    if (Date.now() > until) throw new Error("timed out");
    await new Promise((r) => setTimeout(r, 10));
  }
}

const ATTACH = (sid) => `stream attach --detach --host-pid ${process.pid} opencode:${sid}`;

test("registers /entire, starts with attach --detach --host-pid, reports status, and off stops", async (t) => {
  const env = withFakeEntire(t, {});
  const { toasts, client } = recordToasts();
  const hooks = await EntireStreamPlugin({ directory: env.dir, client });

  const cfg = {};
  await hooks.config(cfg);
  assert.ok(cfg.command?.entire?.description);

  const started = await run(hooks, "ses_1", '"stream"');
  assert.deepEqual(env.readArgs(), [ATTACH("ses_1")]);
  assert.match(started, /Streaming to Entire/);
  assert.match(started, /built-in, repository, and user redaction/);
  assert.doesNotMatch(started, /\/api\/v0\//);
  assert.equal(toasts.at(-1).variant, "success");

  // A second start does not run attach again.
  assert.match(await run(hooks, "ses_1", "stream"), /Already streaming/);
  assert.equal(env.readArgs().length, 1);

  assert.match(await run(hooks, "ses_1", "stream   status"), /Streaming session ses_1/);

  const off = await run(hooks, "ses_1", "stream  off");
  assert.match(off, /Stopped streaming this session to Entire \(the session remains resumable\)/);
  // Off leaves the stream open, to resume: no --close.
  assert.deepEqual(env.readArgs(), [ATTACH("ses_1"), "stream stop opencode:ses_1"]);

  assert.match(await run(hooks, "ses_1", "stream status"), /Not streaming/);
  assert.match(await run(hooks, "ses_1", "stream off"), /not currently streaming/);

  // Nothing is streaming: dispose runs nothing.
  await hooks.dispose();
  assert.equal(env.readArgs().length, 2);
});

test("session.deleted closes that session's stream only; dispose closes the rest", async (t) => {
  const env = withFakeEntire(t, {});
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  await run(hooks, "ses_a", "stream");
  await run(hooks, "ses_b", "stream");

  await hooks.event({ event: { type: "session.deleted", properties: { info: { id: "ses_a" } } } });
  assert.equal(env.readArgs().at(-1), "stream stop --close opencode:ses_a");

  assert.match(await run(hooks, "ses_a", "stream status"), /Not streaming/);
  assert.match(await run(hooks, "ses_b", "stream status"), /Streaming session ses_b/);

  await hooks.dispose();
  assert.equal(env.readArgs().at(-1), "stream stop --close opencode:ses_b");
  assert.equal(env.readArgs().filter((a) => a.startsWith("stream stop")).length, 2);
  assert.match(await run(hooks, "ses_b", "stream status"), /Not streaming/);
});

test("server.instance.disposed closes every stream", async (t) => {
  const env = withFakeEntire(t, {});
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  await run(hooks, "ses_d1", "stream");
  await run(hooks, "ses_d2", "stream");
  await hooks.event({ event: { type: "server.instance.disposed" } });

  const stops = env.readArgs().filter((a) => a.startsWith("stream stop")).sort();
  assert.deepEqual(stops, ["stream stop --close opencode:ses_d1", "stream stop --close opencode:ses_d2"]);
  assert.match(await run(hooks, "ses_d1", "stream status"), /Not streaming/);
  assert.match(await run(hooks, "ses_d2", "stream status"), /Not streaming/);

  await hooks.dispose();
  assert.equal(env.readArgs().filter((a) => a.startsWith("stream stop")).length, 2);
});

test("explains a missing session and refuses an invalid session ID", async (t) => {
  const env = withFakeEntire(t, {
    attach: failWith("the OpenCode session to attach: opencode: no such OpenCode session ses_1"),
  });
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  assert.match(await run(hooks, "../bad id", "stream"), /valid OpenCode session ID/);
  assert.deepEqual(env.readArgs(), []);

  assert.match(await run(hooks, "ses_1", "stream"), /Waiting for the first message/);
  assert.match(await run(hooks, "ses_1", "stream status"), /Not streaming/);
});

test("explains an already streamed session", async (t) => {
  const env = withFakeEntire(t, {
    attach: failWith("entire stream: opencode:ses_1 is already being streamed (pid 77)"),
  });
  const hooks = await EntireStreamPlugin({ directory: env.dir });
  assert.match(await run(hooks, "ses_1", "stream"), /already being streamed/);
});

for (const [name, stderr, want] of [
  ["a missing stream plugin (usage output)", "Usage:\n  entire [flags]\n  entire [command]", /entire plugin install stream/],
  [
    "an Entire CLI without redaction-config",
    "start the live stream: load redaction config: your entire CLI does not support 'entire redaction-config'; upgrade entire",
    /upgrade `entire` to v0\.14\.1/,
  ],
  ["a stream plugin without attach", 'Error: unknown command "attach" for "entire stream"', /entire plugin upgrade stream/],
  ["a stream plugin without --host-pid", "flag provided but not defined: -host-pid", /entire plugin upgrade stream/],
]) {
  test(`explains ${name}`, async (t) => {
    const env = withFakeEntire(t, { attach: failWith(stderr) });
    const hooks = await EntireStreamPlugin({ directory: env.dir });
    assert.match(await run(hooks, "ses_1", "stream"), want);
    assert.match(await run(hooks, "ses_1", "stream status"), /Not streaming/);
    await hooks.dispose();
    assert.equal(env.readArgs().length, 1, "nothing to stop");
  });
}

test("explains a missing entire binary with one toast", async (t) => {
  const env = withFakeEntire(t, null);
  const { toasts, client } = recordToasts();
  const hooks = await EntireStreamPlugin({ directory: env.dir, client });

  assert.match(await run(hooks, "ses_1", "stream"), /Could not find `entire` on PATH/);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(toasts.length, 1);
  assert.match(toasts[0].message, /Could not find `entire` on PATH/);
});

test("shows the web viewer URL that attach prints", async (t) => {
  const env = withFakeEntire(t, { attach: liveAttach({ url: "https://entire.com/gh/entireio/entire-stream/live/$sid" }) });
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  const link = /https:\/\/entire\.com\/gh\/entireio\/entire-stream\/live\/ses_1/;
  assert.match(await run(hooks, "ses_1", "stream"), link);
  assert.match(await run(hooks, "ses_1", "stream status"), link);
  assert.match(await run(hooks, "ses_1", "stream"), /Already streaming this session: https:\/\/entire\.com/);
});

test("a slow start answers after startTimeoutMs and toasts when it is live", async (t) => {
  const env = withFakeEntire(t, { attach: liveAttach({ delay: 0.3 }) });
  const { toasts, client } = recordToasts();
  const hooks = await EntireStreamPlugin({ directory: env.dir, client }, { startTimeoutMs: 50 });

  assert.match(await run(hooks, "ses_1", "stream"), /Still starting the stream in the background/);
  assert.match(await run(hooks, "ses_1", "stream status"), /Starting stream for session ses_1/);
  assert.match(await run(hooks, "ses_1", "stream"), /Already starting stream/);
  assert.equal(env.readArgs().length, 1);

  await waitFor(() => toasts.some((x) => x.variant === "success" && /Streaming to Entire/.test(x.message)));
  assert.match(await run(hooks, "ses_1", "stream status"), /Streaming session ses_1/);
});

test("a slow start that then fails toasts the error", async (t) => {
  const env = withFakeEntire(t, {
    attach: `sleep 0.3\n${failWith("the OpenCode session to attach: opencode: no such OpenCode session ses_1")}`,
  });
  const { toasts, client } = recordToasts();
  const hooks = await EntireStreamPlugin({ directory: env.dir, client }, { startTimeoutMs: 50 });

  assert.match(await run(hooks, "ses_1", "stream"), /Still starting/);
  await waitFor(() => toasts.some((x) => x.variant === "error" && /Waiting for the first message/.test(x.message)));
  assert.match(await run(hooks, "ses_1", "stream status"), /Not streaming/);
});

test("off during a pending start cancels it and stops the stream it started", async (t) => {
  const env = withFakeEntire(t, { attach: liveAttach({ delay: 0.2 }) });
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  const start = run(hooks, "ses_c1", "stream");
  await waitFor(() => env.readArgs().length === 1);
  const off = await run(hooks, "ses_c1", "stream off");
  assert.match(await start, /Streaming cancelled\./);
  assert.match(off, /Stopped streaming/);
  assert.deepEqual(env.readArgs(), [ATTACH("ses_c1"), "stream stop opencode:ses_c1"]);
  assert.match(await run(hooks, "ses_c1", "stream status"), /Not streaming/);

  // A start after the cancelled one runs attach again.
  assert.match(await run(hooks, "ses_c1", "stream"), /Streaming to Entire/);
  assert.equal(env.readArgs().at(-1), ATTACH("ses_c1"));
});

test("dispose during a pending start cancels it and closes the stream it started", async (t) => {
  const env = withFakeEntire(t, { attach: liveAttach({ delay: 0.2 }) });
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  const start = run(hooks, "ses_c2", "stream");
  await waitFor(() => env.readArgs().length === 1);
  await hooks.dispose();
  assert.match(await start, /Streaming cancelled\./);
  assert.deepEqual(env.readArgs(), [ATTACH("ses_c2"), "stream stop --close opencode:ses_c2"]);

  // After dispose, nothing starts.
  assert.match(await run(hooks, "ses_c2", "stream"), /Streaming cancelled\./);
  assert.equal(env.readArgs().length, 2);
});

test("a failing stream stop is reported", async (t) => {
  const env = withFakeEntire(t, { stop: failWith("entire stream: opencode:ses_1 is not being streamed") });
  const { toasts, client } = recordToasts();
  const hooks = await EntireStreamPlugin({ directory: env.dir, client });

  await run(hooks, "ses_1", "stream");
  const off = await run(hooks, "ses_1", "stream off");
  assert.match(off, /Could not stop streaming: .*is not being streamed/);
  assert.equal(toasts.at(-1).variant, "error");
  assert.match(await run(hooks, "ses_1", "stream status"), /Not streaming/);

  // A failing close (best effort) is toasted.
  await run(hooks, "ses_2", "stream");
  await hooks.event({ event: { type: "session.deleted", properties: { sessionID: "ses_2" } } });
  assert.equal(env.readArgs().at(-1), "stream stop --close opencode:ses_2");
  assert.ok(toasts.some((x) => x.variant === "error" && /Could not close the stream: .*is not being streamed/.test(x.message)));
});
