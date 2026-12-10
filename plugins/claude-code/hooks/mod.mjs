// Entire Stream & Console plugin module for Claude Code.
//
// Commands:
//   /entire stream   — passive live streaming of this session to entire.com
//   /entire console  — live streaming + interactive web control (prompts, Allow/Deny, Stop, End)
//   /entire off      — stop streaming / console mode (keeps Claude running)

const PERMISSION_TIMEOUT_MS = 120_000;

let mode = "off"; // "off" | "stream" | "console"
let procToken = null;
let currentTurnId = "";
let currentPermissionMode = "";
let pendingPromptSeq = null;
const pendingPerms = new Map(); // request_id -> { resolve, timer }

function sessionIdFromTranscript(path) {
  if (!path || typeof path !== "string") return "";
  const base = path.split(/[\\/]/).pop() || "";
  return base.endsWith(".jsonl") ? base.slice(0, -6) : base;
}

function summarizeToolInput(tool, input) {
  if (!input || typeof input !== "object") return String(tool || "");
  if (typeof input.command === "string") return input.command;
  if (typeof input.file_path === "string") return input.file_path;
  if (typeof input.path === "string") return input.path;
  try {
    return JSON.stringify(input).slice(0, 500);
  } catch {
    return String(tool || "");
  }
}

async function sendBridge($, obj) {
  if (!procToken) return;
  try {
    await $.process.send({ token: procToken, text: JSON.stringify(obj) + "\n" });
  } catch {
    // Bridge exited; ignore late sends.
  }
}

async function stopBridge($) {
  const tok = procToken;
  procToken = null;
  mode = "off";
  for (const [, p] of pendingPerms) {
    clearTimeout(p.timer);
    p.resolve({ fallback: true, expired: "session_end" });
  }
  pendingPerms.clear();
  if (tok) {
    try {
      await $.process.send({ token: tok, text: JSON.stringify({ kind: "session.end" }) + "\n" });
    } catch {
      // ignore
    }
    try {
      await $.process.close({ token: tok });
    } catch {
      // ignore
    }
  }
}

async function readBridgeLoop($) {
  let buf = "";
  while (procToken) {
    let chunk;
    try {
      chunk = await $.process.read({ token: procToken, as: "text" });
    } catch {
      break;
    }
    const text = typeof chunk === "string" ? chunk : (chunk?.text ?? "");
    if (!text) {
      if (chunk?.eof || chunk?.done) break;
      continue;
    }
    buf += text;
    let idx;
    while ((idx = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, idx).trim();
      buf = buf.slice(idx + 1);
      if (!line) continue;
      let msg;
      try {
        msg = JSON.parse(line);
      } catch {
        continue;
      }
      if (msg.kind === "cmd.prompt" && msg.text) {
        pendingPromptSeq = msg.seq;
        try {
          await $.prompt.submit({ text: msg.text });
        } catch {
          pendingPromptSeq = null;
          await sendBridge($, { kind: "prompt.cancelled", seq: msg.seq, why: "write_failed" });
        }
      } else if (msg.kind === "cmd.stop") {
        const tid = msg.turn_id || currentTurnId;
        if (tid) {
          try {
            await $.turn.abort({ turnId: tid });
          } catch {
            // turn may already have ended
          }
        }
      } else if (msg.kind === "cmd.decision" && msg.request_id) {
        const waiter = pendingPerms.get(msg.request_id);
        if (waiter) {
          pendingPerms.delete(msg.request_id);
          clearTimeout(waiter.timer);
          waiter.resolve(
            msg.decision === "allow"
              ? { decision: "allow" }
              : { decision: "deny", reason: "Denied from entire.com" },
          );
        }
      } else if (msg.kind === "cmd.end") {
        if (currentTurnId) {
          try {
            await $.turn.abort({ turnId: currentTurnId });
          } catch {
            // ignore
          }
        }
        await stopBridge($);
        return;
      }
    }
  }
  if (procToken) {
    await stopBridge($);
  }
}

async function startBridge($, targetMode) {
  if (procToken) {
    await stopBridge($);
  }
  const info = await $.session.info();
  const sessionId = sessionIdFromTranscript(info?.transcriptPath);
  if (!sessionId) {
    return "Could not determine the current Claude session ID yet — send one message first, then try again.";
  }
  if (typeof info?.permissionMode === "string" && info.permissionMode) {
    currentPermissionMode = info.permissionMode;
  }

  const args = ["stream", "claude", "--follow", sessionId];
  if (targetMode === "console") {
    args.push("--console-stdio");
  }

  let opened;
  try {
    opened = await $.process.open({ argv: ["entire", ...args] });
  } catch (err) {
    return `Could not start entire stream bridge: ${err?.message || err}`;
  }
  procToken = opened?.token ?? opened;
  mode = targetMode;

  if (targetMode === "console" && currentPermissionMode) {
    await sendBridge($, { kind: "permission.mode", permission_mode: currentPermissionMode });
  }

  $.session.waitUntil(readBridgeLoop($));

  if (targetMode === "console") {
    return `Console mode enabled for session ${sessionId}. Open the live session page on entire.com to send prompts, approve tools, Stop, or End. Run /entire off to disable.`;
  }
  return `Streaming session ${sessionId} to entire.com (watch-only). Run /entire console for web control, or /entire off to stop.`;
}

export function register(on) {
  on("session.start", async ($, e, next) => {
    if (typeof e?.permissionMode === "string" && e.permissionMode) {
      currentPermissionMode = e.permissionMode;
    }
    await $.command.register({
      name: "entire",
      description: "Stream or control this Claude session on entire.com",
      argumentHint: "stream | console | off",
    });
    return next(e);
  });

  on("command.run", { command: "entire" }, async ($, e) => {
    const sub = String(e?.args ?? "").trim().toLowerCase();
    if (sub === "off" || sub === "stream off" || sub === "console off") {
      await stopBridge($);
      return { text: "Entire streaming/console stopped." };
    }
    if (sub === "console") {
      return { text: await startBridge($, "console") };
    }
    if (sub === "stream" || sub === "") {
      return { text: await startBridge($, "stream") };
    }
    return { text: "Usage: /entire stream | /entire console | /entire off" };
  });

  on("turn.start", async ($, e, next) => {
    currentTurnId = e?.turnId || "";
    if (typeof e?.permissionMode === "string" && e.permissionMode) {
      currentPermissionMode = e.permissionMode;
    }
    if (mode === "console") {
      const msg = { kind: "turn.start", turn_id: currentTurnId };
      if (currentPermissionMode) {
        msg.permission_mode = currentPermissionMode;
      }
      await sendBridge($, msg);
      if (pendingPromptSeq !== null) {
        const seq = pendingPromptSeq;
        pendingPromptSeq = null;
        await sendBridge($, { kind: "prompt.read", seq, turn_id: currentTurnId });
      }
    }
    return next(e);
  });

  on("turn.complete", async ($, e, next) => {
    const tid = e?.turnId || currentTurnId;
    currentTurnId = "";
    for (const [reqId, p] of pendingPerms) {
      clearTimeout(p.timer);
      pendingPerms.delete(reqId);
      p.resolve({ fallback: true, expired: "turn_end" });
    }
    if (mode === "console") {
      await sendBridge($, {
        kind: "turn.end",
        turn_id: tid,
        reason: e?.isAborted ? "aborted" : "completed",
      });
    }
    return next(e);
  });

  on("tool.check", async ($, e, next) => {
    if (typeof e?.permissionMode === "string" && e.permissionMode) {
      const prev = currentPermissionMode;
      currentPermissionMode = e.permissionMode;
      if (mode === "console" && prev !== currentPermissionMode) {
        await sendBridge($, { kind: "permission.mode", permission_mode: currentPermissionMode });
      }
    }
    if (mode !== "console" || !procToken || currentPermissionMode === "bypassPermissions") {
      return next(e);
    }
    const reqId = e?.tool_use_id || `req-${Date.now()}`;
    const summary = summarizeToolInput(e?.tool, e?.input);
    await sendBridge($, {
      kind: "permission.ask",
      request_id: reqId,
      tool: e?.tool || "Tool",
      summary,
    });
    const result = await new Promise((resolve) => {
      const timer = setTimeout(() => {
        pendingPerms.delete(reqId);
        resolve({ fallback: true, expired: "timeout" });
      }, PERMISSION_TIMEOUT_MS);
      pendingPerms.set(reqId, { resolve, timer });
    });
    if (result?.fallback) {
      await sendBridge($, {
        kind: "permission.resolved",
        request_id: reqId,
        expired: result.expired || "turn_end",
      });
      return next(e);
    }
    await sendBridge($, {
      kind: "permission.resolved",
      request_id: reqId,
      state: result.decision === "allow" ? "allowed" : "denied",
      answered_via: "web",
    });
    return result;
  });

  on("session.end", async ($, e, next) => {
    await stopBridge($);
    return next(e);
  });
}
