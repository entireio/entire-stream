// Entire live-streaming and console plugin module for Claude Code.
//
// Commands:
//   /entire stream        — run `entire stream attach claude:<id>` (watch-only)
//   /entire stream off    — stop streaming (the session remains resumable)
//   /entire stream status — say whether this session is streaming
//   /entire console       — run `entire stream attach --console claude:<id>`
//                           (live streaming + prompts, Allow/Deny, Stop, End on entire.com)
//   /entire console off   — stop console mode (keeps Claude running)
//   /entire off           — stop streaming or console mode
//
// Lifecycle:
//   - Streaming and console mode are opt-in per session.
//   - $.process.spawn (stream) and $.process.open (console) tie the child to
//     this module: /entire off, session end, a module reload or exit stops it.
//   - /clear and /resume end the session the person opted in for, so both
//     stop streaming/console; the next session opts in fresh.
//   - In console mode, tool.check delegates to Claude's own permission rules
//     first (`await next(e)`) and only forwards to entire.com when Claude
//     itself asks (`verdict.decision === "ask"`). Timeouts fall back to
//     Claude's native prompt.
//   - State is kept per session id, so a module instance serving more than
//     one session never mixes them.

import type {
  Child,
  CommandRunResult,
  EngineInterface,
  HookStream,
  ProcessSpawnChunk,
  ProcessSpawnResult,
  Register,
} from "claude-code";

const MAX_OUTPUT_CHARS = 64 * 1024;
const START_TIMEOUT_MS = 10_000;
const PERMISSION_TIMEOUT_MS = 120_000;
const SESSION_ID_RE = /^[A-Za-z0-9._-]+$/;
// The line `entire stream` prints once a session's stream has started.
const LIVE_RE = /(^|\n)entire stream: live: /;
const STATUS_STREAMING = "● streaming";
const STATUS_STARTING = "● streaming (starting)";
const STATUS_CONSOLE = "● console";
const STATUS_CONSOLE_STARTING = "● console (starting)";

/** How a child ended before it went live, or that it did. */
type Outcome = { live: true } | { live: false; code?: number | null; error?: string };

type PermDecision =
  | { decision: "allow" }
  | { decision: "deny"; reason: string }
  | { fallback: true; expired: string };

type PendingPerm = {
  resolve: (res: PermDecision) => void;
  abort: AbortController;
};

type StreamEntry = {
  kind: "stream";
  proc: HookStream<ProcessSpawnChunk, ProcessSpawnResult>;
  live: boolean;
  stopped: boolean;
  output: string;
  ready: Promise<Outcome>;
};

type ConsoleEntry = {
  kind: "console";
  token: Child;
  live: boolean;
  stopped: boolean;
  output: string;
  ready: Promise<Outcome>;
  currentTurnId: string;
  pendingPromptSeqs: number[];
  pendingPerms: Map<string, PendingPerm>;
};

type SessionEntry = StreamEntry | ConsoleEntry;

/** The module's own state, passed to the helpers that take `$`. */
type Ctx = {
  bin: string;
  sessions: Map<string, SessionEntry>;
};

type BridgeMsg = {
  kind?: string;
  seq?: number;
  text?: string;
  turn_id?: string;
  request_id?: string;
  decision?: string;
};

function isValidSessionId(id: unknown): id is string {
  return typeof id === "string" && id.length > 0 && id.length <= 128 && SESSION_ID_RE.test(id);
}

function appendBounded(buf: string, chunk: string): string {
  if (!chunk || buf.length >= MAX_OUTPUT_CHARS) return buf;
  return (buf + chunk).slice(0, MAX_OUTPUT_CHARS);
}

function lastLines(text: string, n: number): string {
  return text.trim().split(/\r?\n/).slice(-n).join("\n");
}

function summarizeToolInput(tool: string, input: unknown): string {
  if (!input || typeof input !== "object") return String(tool || "");
  const obj = input as Record<string, unknown>;
  if (typeof obj.command === "string") return obj.command;
  if (typeof obj.file_path === "string") return obj.file_path;
  if (typeof obj.path === "string") return obj.path;
  try {
    return JSON.stringify(input).slice(0, 500);
  } catch {
    return String(tool || "");
  }
}

function formatStartError(output: string, outcome: Outcome, bin: string, mode: "stream" | "console"): string {
  const msg = output.trim();
  const cmd = mode === "console" ? "/entire console" : "/entire stream";
  if (!outcome.live && outcome.error) {
    return `Could not run \`${bin}\`: ${outcome.error}. Set the path to the \`entire\` binary in /config (entire-stream: Entire binary).`;
  }
  if (msg.includes("no such Claude session")) {
    return `Waiting for the first message in this session: send a message first, then run \`${cmd}\` again.`;
  }
  if (msg.includes('unknown command "attach"') || msg.includes("flag provided but not defined: -console")) {
    return `Your Entire stream plugin is too old for \`${cmd}\`: run \`entire plugin upgrade stream\`.`;
  }
  if (/^Usage:\s*\n\s*entire \[flags\]/.test(msg)) {
    return "The Entire stream plugin is not installed: run `entire plugin install stream`.";
  }
  if (msg.includes("is already being streamed")) {
    return "This session is already being streamed by another run (for example `entire stream claude`).";
  }
  const code = outcome.live ? undefined : outcome.code;
  const detail = lastLines(msg, 5) || `exited with code ${code ?? "unknown"}`;
  return mode === "console" ? `Could not start console:\n${detail}` : `Could not start streaming:\n${detail}`;
}

function releasePendingPerms(entry: ConsoleEntry, expired: string): void {
  for (const [, p] of entry.pendingPerms) {
    p.abort.abort();
    p.resolve({ fallback: true, expired });
  }
  entry.pendingPerms.clear();
}

async function sendBridge($: EngineInterface, entry: ConsoleEntry, obj: Record<string, unknown>): Promise<void> {
  if (entry.stopped) return;
  try {
    await $.process.send({ token: entry.token, text: JSON.stringify(obj) + "\n" });
  } catch {
    // Bridge exited; ignore late sends.
  }
}

// The engine follows $ only into top-level functions, so the per-module
// state (the binary and the sessions) is passed in as ctx.
function startStream($: EngineInterface, ctx: Ctx, id: string): StreamEntry {
  const proc = $.process.spawn({ argv: [ctx.bin, "stream", "attach", `claude:${id}`] });
  let settle!: (outcome: Outcome) => void;
  const entry: StreamEntry = {
    kind: "stream",
    proc,
    live: false,
    stopped: false,
    output: "",
    ready: new Promise<Outcome>((resolve) => {
      settle = resolve;
    }),
  };
  ctx.sessions.set(id, entry);

  // One loop reads the child for its whole life: it marks the stream live
  // when `entire stream` says so, and cleans up however the child ends.
  void (async () => {
    let outcome: Outcome = { live: false };
    try {
      while (true) {
        const step = await proc.next();
        if (step.done) {
          outcome = { live: false, code: step.value?.code };
          break;
        }
        if (!entry.live) {
          entry.output = appendBounded(entry.output, step.value.text);
          if (LIVE_RE.test(entry.output)) {
            entry.live = true;
            if (ctx.sessions.get(id) === entry) $.ui.status(STATUS_STREAMING);
            settle({ live: true });
          }
        }
      }
    } catch (err) {
      outcome = { live: false, error: err instanceof Error ? err.message : String(err) };
    } finally {
      if (ctx.sessions.get(id) === entry) {
        ctx.sessions.delete(id);
        $.ui.status(undefined);
        if (entry.live && !entry.stopped) {
          $.ui.log("Entire: streaming this session stopped unexpectedly. Run `/entire stream` to start it again.");
        }
      }
      settle(outcome);
    }
  })();

  return entry;
}

async function stopSession($: EngineInterface, ctx: Ctx, id: string): Promise<SessionEntry["kind"] | null> {
  const entry = ctx.sessions.get(id);
  if (!entry) return null;
  ctx.sessions.delete(id);
  entry.stopped = true;
  if (entry.kind === "stream") {
    try {
      await entry.proc.return(undefined as never);
    } catch {
      // The child may have exited already.
    }
    return "stream";
  }
  releasePendingPerms(entry, "session_end");
  try {
    await $.process.send({ token: entry.token, text: JSON.stringify({ kind: "session.end" }) + "\n" });
  } catch {
    // ignore
  }
  try {
    await $.process.close({ token: entry.token });
  } catch {
    // ignore
  }
  return "console";
}

async function handleBridgeMsg(
  $: EngineInterface,
  ctx: Ctx,
  id: string,
  entry: ConsoleEntry,
  msg: BridgeMsg,
  settle: (o: Outcome) => void,
): Promise<boolean> {
  if (msg.kind === "ready") {
    if (!entry.live) {
      entry.live = true;
      if (ctx.sessions.get(id) === entry) $.ui.status(STATUS_CONSOLE);
      settle({ live: true });
    }
    return false;
  }
  if (msg.kind === "cmd.prompt" && typeof msg.text === "string" && typeof msg.seq === "number") {
    entry.pendingPromptSeqs.push(msg.seq);
    try {
      await $.prompt.submit({ text: msg.text });
    } catch {
      const idx = entry.pendingPromptSeqs.lastIndexOf(msg.seq);
      if (idx >= 0) entry.pendingPromptSeqs.splice(idx, 1);
      await sendBridge($, entry, { kind: "prompt.cancelled", seq: msg.seq, why: "write_failed" });
    }
    return false;
  }
  if (msg.kind === "cmd.stop") {
    const tid = msg.turn_id || entry.currentTurnId;
    if (tid) {
      try {
        await $.turn.abort({ turnId: tid });
      } catch {
        // turn may already have ended
      }
    }
    return false;
  }
  if (msg.kind === "cmd.decision" && typeof msg.request_id === "string") {
    const waiter = entry.pendingPerms.get(msg.request_id);
    if (waiter) {
      entry.pendingPerms.delete(msg.request_id);
      waiter.abort.abort();
      waiter.resolve(
        msg.decision === "allow"
          ? { decision: "allow" }
          : { decision: "deny", reason: "Denied from entire.com" },
      );
    }
    return false;
  }
  if (msg.kind === "cmd.end") {
    if (entry.currentTurnId) {
      try {
        await $.turn.abort({ turnId: entry.currentTurnId });
      } catch {
        // ignore
      }
    }
    await stopSession($, ctx, id);
    $.ui.status(undefined);
    $.ui.log("Entire: console ended from entire.com.");
    return true;
  }
  return false;
}

async function startConsole($: EngineInterface, ctx: Ctx, id: string): Promise<CommandRunResult> {
  const existing = ctx.sessions.get(id);
  if (existing?.kind === "console") {
    return {
      text: existing.live
        ? `Console mode is already active for this session (${id}).`
        : `Console mode is already starting for this session (${id}).`,
    };
  }
  if (existing?.kind === "stream") {
    await stopSession($, ctx, id);
  }

  let opened: { token: Child };
  try {
    opened = await $.process.open({
      argv: [ctx.bin, "stream", "attach", "--console", `claude:${id}`],
    });
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    return { text: formatStartError("", { live: false, error: msg }, ctx.bin, "console") };
  }

  let settle!: (outcome: Outcome) => void;
  const entry: ConsoleEntry = {
    kind: "console",
    token: opened.token,
    live: false,
    stopped: false,
    output: "",
    ready: new Promise<Outcome>((resolve) => {
      settle = resolve;
    }),
    currentTurnId: "",
    pendingPromptSeqs: [],
    pendingPerms: new Map(),
  };
  ctx.sessions.set(id, entry);
  $.ui.status(STATUS_CONSOLE_STARTING);

  void (async () => {
    let outcome: Outcome = { live: false };
    let buf = "";
    try {
      while (!entry.stopped) {
        const piece = await $.process.read({ token: entry.token, as: "text" });
        if ("exit" in piece) {
          outcome = { live: false, code: piece.exit.code };
          break;
        }
        if (!("text" in piece)) continue;
        if (piece.stream === "stderr") {
          if (!entry.live) entry.output = appendBounded(entry.output, piece.text);
          continue;
        }
        buf += piece.text;
        let idx: number;
        while ((idx = buf.indexOf("\n")) >= 0) {
          const line = buf.slice(0, idx).trim();
          buf = buf.slice(idx + 1);
          if (!line) continue;
          let msg: BridgeMsg;
          try {
            msg = JSON.parse(line) as BridgeMsg;
          } catch {
            continue;
          }
          if (await handleBridgeMsg($, ctx, id, entry, msg, settle)) {
            return;
          }
        }
      }
    } catch (err) {
      outcome = { live: false, error: err instanceof Error ? err.message : String(err) };
    } finally {
      releasePendingPerms(entry, "session_end");
      if (ctx.sessions.get(id) === entry) {
        ctx.sessions.delete(id);
        $.ui.status(undefined);
        if (entry.live && !entry.stopped) {
          $.ui.log("Entire: console disconnected unexpectedly. Run `/entire console` to reconnect.");
        }
      }
      settle(outcome);
    }
  })();

  const timer = new AbortController();
  const outcome = await Promise.race<Outcome | { timeout: true }>([
    entry.ready,
    $.clock.sleep(START_TIMEOUT_MS, { signal: timer.signal }).then(
      () => ({ timeout: true as const }),
      () => ({ timeout: true as const }),
    ),
  ]);
  timer.abort();

  if ("timeout" in outcome) {
    return {
      text: "Still starting console mode for this session. Run `/entire status` to check, or `/entire off` to cancel.",
    };
  }
  if (outcome.live) {
    return {
      text:
        `Console mode enabled for this session (${id}). Open the live session page on entire.com ` +
        "to send prompts, approve tools, Stop, or End. Run `/entire off` to disable.",
    };
  }
  if (entry.stopped) {
    return { text: "Console mode cancelled before it finished starting." };
  }
  return { text: formatStartError(entry.output, outcome, ctx.bin, "console") };
}

async function start($: EngineInterface, ctx: Ctx, id: string): Promise<CommandRunResult> {
  const existing = ctx.sessions.get(id);
  if (existing) {
    if (existing.kind === "console") {
      return {
        text: `Console mode is already active for this session (${id}) (includes live streaming). Run \`/entire off\` first to switch to watch-only.`,
      };
    }
    return {
      text: existing.live
        ? `Already streaming this session (${id}) to Entire.`
        : `Already starting to stream this session (${id}).`,
    };
  }

  const entry = startStream($, ctx, id);
  if (!entry.live) $.ui.status(STATUS_STARTING);
  const timer = new AbortController();
  const outcome = await Promise.race<Outcome | { timeout: true }>([
    entry.ready,
    $.clock.sleep(START_TIMEOUT_MS, { signal: timer.signal }).then(
      () => ({ timeout: true as const }),
      () => ({ timeout: true as const }),
    ),
  ]);
  timer.abort();

  if ("timeout" in outcome) {
    return {
      text: "Still starting to stream this session. Run `/entire stream status` to check, or `/entire stream off` to cancel.",
    };
  }
  if (outcome.live) {
    return {
      text:
        `Streaming this session (${id}) to Entire: teammates can follow it live, ` +
        "starting with the conversation so far (built-in secret redaction; " +
        "repo redaction settings are not applied yet). " +
        "Run `/entire stream off` to stop.",
    };
  }
  if (entry.stopped) {
    return { text: "Streaming cancelled before it finished starting." };
  }
  return { text: formatStartError(entry.output, outcome, ctx.bin, "stream") };
}

export const register: Register = (on, options) => {
  const ctx: Ctx = {
    bin: String(options.entireBinary ?? "").trim() || "entire",
    sessions: new Map(),
  };

  on("session.start", async ($, e, next) => {
    await $.command.register({
      name: "entire",
      description: "Stream or control this session on Entire (stream | console | off | status)",
      argumentHint: "stream | console | off | status",
      immediate: true,
    });
    return next(e);
  });

  on("command.run", { command: "entire" }, async ($, e) => {
    const arg = e.args.trim().toLowerCase().replace(/\s+/g, " ");
    const id = await $.session.id();
    if (!isValidSessionId(id)) {
      return { text: "Could not determine a valid Claude session ID." };
    }

    if (arg === "stream off" || arg === "console off" || arg === "off") {
      const stoppedKind = await stopSession($, ctx, id);
      if (!stoppedKind) {
        return { text: "This session is not streaming." };
      }
      $.ui.status(undefined);
      return {
        text:
          stoppedKind === "console"
            ? "Stopped Entire console mode for this session (Claude stays open)."
            : "Stopped streaming this session to Entire (the session remains resumable).",
      };
    }

    if (arg === "stream status" || arg === "console status" || arg === "status") {
      const entry = ctx.sessions.get(id);
      if (!entry) return { text: "Not streaming. Run `/entire stream` or `/entire console` to start." };
      if (entry.kind === "console") {
        return {
          text: entry.live
            ? `Console mode active for this session (${id}) on Entire.`
            : `Starting console mode for this session (${id}).`,
        };
      }
      return {
        text: entry.live
          ? `Streaming this session (${id}) to Entire.`
          : `Starting to stream this session (${id}).`,
      };
    }

    if (arg === "console") {
      return startConsole($, ctx, id);
    }

    if (arg === "" || arg === "stream") {
      return start($, ctx, id);
    }

    return { text: "Usage: `/entire stream`, `/entire console`, `/entire off`, or `/entire status`" };
  });

  on("turn.start", async ($, e, next) => {
    if (e.agentId === undefined) {
      const id = await $.session.id();
      const entry = isValidSessionId(id) ? ctx.sessions.get(id) : undefined;
      if (entry?.kind === "console") {
        entry.currentTurnId = e.turnId;
        await sendBridge($, entry, { kind: "turn.start", turn_id: e.turnId });
        const seq = entry.pendingPromptSeqs.shift();
        if (seq !== undefined) {
          await sendBridge($, entry, { kind: "prompt.read", seq, turn_id: e.turnId });
        }
      }
    }
    return next(e);
  });

  on("turn.complete", async ($, e, next) => {
    if (e.agentId === undefined) {
      const id = await $.session.id();
      const entry = isValidSessionId(id) ? ctx.sessions.get(id) : undefined;
      if (entry?.kind === "console") {
        const tid = e.turnId || entry.currentTurnId;
        entry.currentTurnId = "";
        releasePendingPerms(entry, "turn_end");
        await sendBridge($, entry, {
          kind: "turn.end",
          turn_id: tid,
          reason: e.reason === "aborted" ? "aborted" : "completed",
        });
      }
    }
    return next(e);
  });

  on("tool.check", async ($, e, next) => {
    const verdict = await next(e);
    if (verdict.decision !== "ask" || !e.tool_use_id) {
      return verdict;
    }
    const id = await $.session.id();
    const entry = isValidSessionId(id) ? ctx.sessions.get(id) : undefined;
    if (!entry || entry.kind !== "console" || entry.stopped) {
      return verdict;
    }

    const reqId = e.tool_use_id;
    const summary = summarizeToolInput(e.tool, e.input);
    await sendBridge($, entry, {
      kind: "permission.ask",
      request_id: reqId,
      tool: e.tool,
      summary,
    });

    const abort = new AbortController();
    const res = await new Promise<PermDecision>((resolve) => {
      entry.pendingPerms.set(reqId, { resolve, abort });
      void $.clock.sleep(PERMISSION_TIMEOUT_MS, { signal: abort.signal }).then(
        () => {
          if (entry.pendingPerms.delete(reqId)) {
            resolve({ fallback: true, expired: "timeout" });
          }
        },
        () => {
          // Aborted by decision or turn/session end.
        },
      );
    });

    if ("fallback" in res) {
      await sendBridge($, entry, {
        kind: "permission.resolved",
        request_id: reqId,
        expired: res.expired,
      });
      return verdict;
    }
    await sendBridge($, entry, {
      kind: "permission.resolved",
      request_id: reqId,
      state: res.decision === "allow" ? "allowed" : "denied",
      answered_via: "web",
    });
    return res;
  });

  on("session.end", async ($, e, next) => {
    const stoppedKind = await stopSession($, ctx, e.sessionId);
    if (stoppedKind) {
      $.ui.status(undefined);
      if (e.reason === "clear" || e.reason === "resume") {
        $.ui.log(
          stoppedKind === "console"
            ? "Entire: stopped console mode for the previous session. Run `/entire console` to enable it on this one."
            : "Entire: stopped streaming the previous session. Run `/entire stream` to stream this one.",
        );
      }
    }
    return next(e);
  });
};
