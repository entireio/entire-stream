import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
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
  assert.match(out1.parts[0].text, /built-in secret redaction/);
  assert.doesNotMatch(out1.parts[0].text, /\/api\/v0\//);
  assert.equal(toasts.at(-1).variant, "success");

  // Duplicate start does not spawn a second attach process.
  const outDup = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, outDup);
  assert.match(outDup.parts[0].text, /Already streaming/);
  assert.equal(env.readArgs().trim().split("\n").length, 1);

  const outStatus = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream status" }, outStatus);
  assert.match(outStatus.parts[0].text, /Streaming session ses_1/);

  const outOff = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream off" }, outOff);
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

test("explains missing entire binary cleanly", async (t) => {
  const env = withFakeEntire(t, null);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  const out = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, out);
  assert.match(out.parts[0].text, /Could not find `entire` on PATH/);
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

test("entire_stream tool requires confirmation and works in-process", async (t) => {
  const env = withFakeEntire(t, LIVE_SCRIPT);
  const hooks = await EntireStreamPlugin({ directory: env.dir });

  // Missing context.ask must refuse rather than starting silently.
  const noAskMsg = await hooks.tool.entire_stream.execute({ action: "start" }, { sessionID: "ses_t1" });
  assert.match(noAskMsg, /without explicit user confirmation/);

  // Rejected confirmation must cancel without starting.
  const deniedMsg = await hooks.tool.entire_stream.execute(
    { action: "start" },
    {
      sessionID: "ses_t1",
      ask: async () => {
        throw new Error("rejected");
      },
    },
  );
  assert.match(deniedMsg, /Cancelled by user/);

  const asked = [];
  const allowAsk = async (req) => {
    asked.push(req);
  };

  const startMsg = await hooks.tool.entire_stream.execute({ action: "start" }, { sessionID: "ses_t1", ask: allowAsk });
  assert.match(startMsg, /Streaming to Entire/);
  assert.equal(asked.length, 1);
  assert.equal(asked[0].permission, "entire_stream");
  assert.deepEqual(asked[0].patterns, ["start"]);
  assert.deepEqual(asked[0].always, []);

  // status does not prompt.
  const statusMsg = await hooks.tool.entire_stream.execute({ action: "status" }, { sessionID: "ses_t1", ask: allowAsk });
  assert.match(statusMsg, /Streaming session ses_t1/);
  assert.equal(asked.length, 1);

  const stopMsg = await hooks.tool.entire_stream.execute({ action: "stop" }, { sessionID: "ses_t1", ask: allowAsk });
  assert.match(stopMsg, /Stopped streaming/);
  assert.equal(asked.length, 2);
  assert.deepEqual(asked[1].patterns, ["stop"]);

  const badMsg = await hooks.tool.entire_stream.execute({ action: "bogus" }, { sessionID: "ses_t1", ask: allowAsk });
  assert.match(badMsg, /Expected action/);
});

test("escalates to SIGKILL when attach child ignores SIGTERM", async (t) => {
  const pidDir = mkdtempSync(path.join(tmpdir(), "oc-kill-"));
  t.after(() => rmSync(pidDir, { recursive: true, force: true }));
  const pidFile = path.join(pidDir, "pid");
  const stubbornScript = `
trap '' TERM
echo $$ > "${pidFile}"
echo "entire stream: live: session ses_k1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_k1/events (OpenCode)"
while true; do sleep 1; done
`;
  const env = withFakeEntire(t, stubbornScript);
  const hooks = await EntireStreamPlugin({ directory: env.dir }, { stopWaitMs: 80 });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_k1", arguments: "stream" }, { parts: [] });
  const pid = Number(readFileSync(pidFile, "utf8").trim());
  assert.ok(pid > 0, "expected child PID to be recorded");

  const offOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_k1", arguments: "stream off" }, offOut);
  assert.match(offOut.parts[0].text, /Stopped streaming/);

  // Child must be terminated after SIGKILL escalation.
  assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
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
