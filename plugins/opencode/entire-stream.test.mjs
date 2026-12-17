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
echo "entire stream: streaming"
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
echo "entire stream: streaming"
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
echo "entire stream: streaming"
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
echo "entire stream: streaming"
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
echo "entire stream: streaming"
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

test("says starting until attach reports that Entire has the session", async (t) => {
  const env = withFakeEntire(t, `
echo "entire stream: starting (streaming follows once Entire has the session)"
echo "entire stream: live: session ses_a1 at https://entire.com/gh/entireio/entire-stream/live/ses_a1 (OpenCode)"
while [ ! -f "$(dirname "$0")/acked" ]; do sleep 0.02; done
echo "entire stream: streaming"
exec sleep 30
`);
  const hooks = await EntireStreamPlugin({ directory: env.dir });
  const status = async () => {
    const out = { parts: [] };
    await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_a1", arguments: "stream status" }, out);
    return out.parts[0].text;
  };

  const startOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_a1", arguments: "stream" }, startOut);
  assert.match(startOut.parts[0].text, /Starting to stream to Entire/);
  assert.match(await status(), /Starting stream for session ses_a1/);
  const againOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_a1", arguments: "stream" }, againOut);
  assert.match(againOut.parts[0].text, /Already starting/);

  writeFileSync(path.join(env.dir, "acked"), "");
  const deadline = Date.now() + 5000;
  while (!/Streaming session ses_a1/.test(await status()) && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 20));
  }
  assert.match(await status(), /Streaming session ses_a1: https:\/\/entire\.com\//);

  await hooks.dispose();
});

test("takes an older entire-stream's live line (no starting marker) as streaming", async (t) => {
  const env = withFakeEntire(t, `
echo "entire stream: live: session ses_o1 at https://entire.com/gh/entireio/entire-stream/live/ses_o1 (OpenCode)"
exec sleep 30
`);
  const hooks = await EntireStreamPlugin({ directory: env.dir });
  const startOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_o1", arguments: "stream" }, startOut);
  assert.match(startOut.parts[0].text, /Streaming to Entire/);
  const statusOut = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_o1", arguments: "stream status" }, statusOut);
  assert.match(statusOut.parts[0].text, /Streaming session ses_o1/);
  await hooks.dispose();
});

test("waits for pending stop before starting again on the same session", async (t) => {
  const slowExitScript = `
trap 'sleep 0.08; exit 0' TERM
echo "entire stream: live: session ses_r1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_r1/events (OpenCode)"
echo "entire stream: streaming"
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
