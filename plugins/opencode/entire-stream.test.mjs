import assert from "node:assert/strict";
import { spawn } from "node:child_process";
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
    /** How the fake attach ended: "eof" (its stdin closed: the session closes) or "term" (SIGTERM: left open). */
    readEnded: () => {
      try {
        return readFileSync(path.join(dir, "ended.log"), "utf8").trim();
      } catch {
        return "";
      }
    },
    readArgs: () => {
      try {
        return readFileSync(argsFile, "utf8");
      } catch {
        return "";
      }
    },
  };
}

// What \`entire stream attach --end-on-stdin-eof\` does: it closes the session
// and exits at its stdin's end, and stops at SIGTERM (the stream left open).
// It records which in ended.log beside it. It prints `line` first.
function untilEOF(line = "") {
  return `
ended="$(dirname "$0")/ended.log"
trap 'echo term >> "$ended"; exit 143' TERM
${line}
exec 3<&0 # dash gives a background job /dev/null for stdin, even with <&0
cat <&3 >/dev/null &
wait $!
echo eof >> "$ended"
`;
}

const LIVE_SCRIPT = untilEOF(
  'echo "entire stream: live: session ses_1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_1/events (OpenCode)"',
);

async function waitFor(check, ms = 5000) {
  const until = Date.now() + ms;
  while (!check()) {
    if (Date.now() > until) throw new Error("timed out");
    await new Promise((r) => setTimeout(r, 10));
  }
}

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
  assert.equal(env.readArgs().trim(), "stream attach --end-on-stdin-eof opencode:ses_1");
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
  // Off leaves the stream open, to resume: SIGTERM, not stdin's end.
  assert.equal(env.readEnded(), "term");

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
  // The session is gone: its stream is closed (stdin's end), not left open.
  assert.equal(env.readEnded(), "eof");

  const statusA = { parts: [] };
  const statusB = { parts: [] };
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_a", arguments: "stream status" }, statusA);
  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_b", arguments: "stream status" }, statusB);
  assert.match(statusA.parts[0].text, /Not streaming/);
  assert.match(statusB.parts[0].text, /Streaming session ses_b/);

  await hooks.dispose();
  assert.equal(env.readEnded(), "eof\neof");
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
  const env = withFakeEntire(t, untilEOF());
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
  const webScript = untilEOF(
    'echo "entire stream: live: session ses_1 at https://entire.com/gh/entireio/entire-stream/live/ses_1 (OpenCode)"',
  );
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
  assert.equal(env.readEnded(), "eof\neof");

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
  const hooks = await EntireStreamPlugin({ directory: env.dir }, { endWaitMs: 100 });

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

test("ends an attach that doesn't close at its stdin's end", async (t) => {
  const env = withFakeEntire(t, `
echo "entire stream: live: session ses_h1 at https://api.entire.io/api/v0/repos/01M4AE0JX7FNE0W68XWAM10F97/stream/sessions/ses_h1/events (OpenCode)"
exec sleep 30
`);
  const hooks = await EntireStreamPlugin({ directory: env.dir }, { endWaitMs: 80 });

  await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_h1", arguments: "stream" }, { parts: [] });
  const started = Date.now();
  await hooks.event({ event: { type: "session.deleted", properties: { sessionID: "ses_h1" } } });
  assert.ok(Date.now() - started < 3000, "the stuck attach is ended after the wait");

  await hooks.dispose();
});

// OpenCode exiting, or dying, closes the attach's stdin: its stream is
// closed, never left open with a SIGTERM.
for (const [name, how] of [
  ["exits", "process.exit(0)"],
  ["is terminated", 'process.kill(process.pid, "SIGTERM")'],
  ["is killed", 'process.kill(process.pid, "SIGKILL")'],
]) {
  test(`closes the session when OpenCode ${name}`, { skip: process.platform === "win32" }, async (t) => {
    const env = withFakeEntire(t, LIVE_SCRIPT);
    const plugin = new URL("./entire-stream.ts", import.meta.url).href;
    const host = spawn(
      process.execPath,
      [
        "--input-type=module",
        "-e",
        `const { default: P } = await import(${JSON.stringify(plugin)});
const hooks = await P({ directory: ${JSON.stringify(env.dir)} });
await hooks["command.execute.before"]({ command: "entire", sessionID: "ses_1", arguments: "stream" }, { parts: [] });
${how};`,
      ],
      { stdio: "ignore", env: process.env },
    );
    await new Promise((resolve) => host.once("exit", resolve));
    await waitFor(() => env.readEnded() !== "");
    assert.equal(env.readEnded(), "eof");
  });
}
