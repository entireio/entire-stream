// Runs under `claude plugin test plugins/claude-code`: the engine loads the
// plugin from this folder, and the hooks a test registers on `on` sit beneath
// it, standing for the engine (the `entire` child, the clock, the status line).

import type { ChildPiece, On, ProcessSpawnChunk, ProcessSpawnResult } from "claude-code";
import type { Engine } from "claude-code/testing";
import { expect, mock, test } from "claude-code/testing";

const SID = "485eb122-4480-4a41-be3d-4106003f5f18";

// What `entire stream` prints once a session's stream starts (agentrun's liveLink).
function liveLine(id: string): string {
  return `entire stream: live: session ${id} at https://api.example.test/api/v0/repos/r1/stream/sessions/${id}/events\n`;
}

type Child = {
  /** Writes a piece to the child's stderr. */
  push: (text: string) => void;
  /** Ends the child on its own, with this exit code. */
  exit: (code: number) => void;
  /** Whether the child is gone: it exited, or the plugin ended it. */
  readonly closed: boolean;
  run: (signal: AbortSignal) => AsyncGenerator<ProcessSpawnChunk, ProcessSpawnResult>;
};

// A child that prints `pieces`, then waits for more until it exits or is ended.
function child(pieces: string[] = [], exitCode?: number): Child {
  const queue: string[] = [...pieces];
  let code: number | undefined = exitCode;
  let closed = false;
  let wake: (() => void) | undefined;
  const poke = () => {
    wake?.();
    wake = undefined;
  };
  return {
    push(text) {
      queue.push(text);
      poke();
    },
    exit(c) {
      code = c;
      poke();
    },
    get closed() {
      return closed;
    },
    async *run(signal) {
      // Ending the stream aborts the dispatch: the child is killed.
      signal.addEventListener("abort", poke);
      try {
        while (true) {
          if (signal.aborted) return { code: null, signal: "SIGTERM" };
          const text = queue.shift();
          if (text !== undefined) {
            yield { stream: "stderr", text };
            continue;
          }
          if (code !== undefined) return { code, signal: null };
          await new Promise<void>((resolve) => {
            wake = resolve;
          });
        }
      } finally {
        closed = true;
      }
    },
  };
}

// A binary that cannot be started: the stream's first pull rejects.
function unstartable(message: string): Child {
  return {
    push() {},
    exit() {},
    closed: true,
    async *run() {
      throw new Error(message);
    },
  };
}

type World = {
  statuses: (string | undefined)[];
  logs: string[];
  spawned: (readonly string[])[];
  registered: { name: string; immediate?: boolean }[];
  registeredTools: { name: string; inputSchema?: unknown }[];
  sessionId: string;
};

// The engine beneath the plugin: each spawn takes the next of `children`.
function world(on: On, children: Child[], sessionId = SID): World {
  const w: World = { statuses: [], logs: [], spawned: [], registered: [], registeredTools: [], sessionId };
  on("session.id", () => ({ value: w.sessionId }));
  on("ui.status", (_, e) => {
    w.statuses.push(e.text);
    return { value: undefined };
  });
  on("ui.log", (_, e) => {
    w.logs.push(e.text);
    return { value: undefined };
  });
  on("command.register", (_, e) => {
    w.registered.push(e);
    return { value: { command: e.name } };
  });
  on("tool.register", (_, e) => {
    w.registeredTools.push(e);
    return { value: { tool: `mcp__entire-stream__${e.name}` } };
  });
  on("session.start", (_, e) => ({ cwd: e.cwd }));
  on("session.end", (_, e) => ({ sessionId: e.sessionId }));
  on("process.spawn", async function* (_, e, next) {
    w.spawned.push(e.argv);
    const c = children.shift();
    if (!c) throw new Error(`unexpected spawn: ${e.argv.join(" ")}`);
    // A stand-in for a call on $ answers { value }: here, how the child ended.
    return { value: yield* c.run(next.signal) };
  });
  return w;
}

function entire($: Engine, args: string) {
  return $.command.run({
    command: "entire",
    args,
    origin: { kind: "composer" },
    presentation: { isFullscreen: false, columns: 100 },
  });
}

function end($: Engine, reason: "clear" | "resume", sessionId: string) {
  return $.session.end({ reason, sessionId, resume: { id: sessionId } });
}

test("registers /entire, starts streaming, reports status, and stops cleanly", async ($, on) => {
  const c = child([liveLine(SID)]);
  const w = world(on, [c]);
  mock.clock(on);

  await $.session.start({ cwd: "/", surface: "terminal", isInteractive: true });
  expect(w.registered.map((r) => [r.name, r.immediate])).toEqual([["entire", true]]);
  expect(w.registeredTools.map((t) => t.name)).toEqual(["stream"]);

  const started = await entire($, "stream");
  expect(started.text).toMatch(/Streaming this session \(485eb122/);
  expect(started.text).toMatch(/conversation so far/);
  // The API's event URL is not a page for people: it is not shown.
  expect(started.text).not.toMatch(/api\/v0/);
  expect(w.spawned).toEqual([["entire", "stream", "attach", `claude:${SID}`]]);
  expect(w.statuses.at(-1)).toBe("● streaming");

  expect((await entire($, "stream")).text).toMatch(/Already streaming/);
  expect(w.spawned.length).toBe(1);
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(485eb122/);

  expect((await entire($, "stream off")).text).toMatch(/Stopped streaming/);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect((await entire($, "stream off")).text).toMatch(/not streaming/);
});

test("uses the configured entire binary", { options: { entireBinary: " /opt/entire/bin/entire " } }, async ($, on) => {
  const w = world(on, [child([liveLine("s1")])], "s1");
  mock.clock(on);

  await entire($, "stream");
  expect(w.spawned).toEqual([["/opt/entire/bin/entire", "stream", "attach", "claude:s1"]]);
});

test("explains a binary that cannot be started", async ($, on) => {
  // The kit skips a stand-in that throws, so the plugin reads the kit's own
  // refusal here, not this text: the point is how a rejected first pull reads.
  const w = world(on, [unstartable("ENOENT: entire")], "s1");
  mock.clock(on);

  const res = await entire($, "stream");
  expect(res.text).toMatch(/^Could not run `entire`: /);
  expect(res.text).toMatch(/\/config/);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
});

const EXPLAINED: [string, string, RegExp][] = [
  ["a session with no transcript yet", "the Claude session to attach: claude: no such Claude session s1 in /tmp/projects\n", /Waiting for the first message/],
  ["a stream plugin without attach", 'unknown command "attach" for "entire stream"\n', /entire plugin upgrade stream/],
  ["a missing stream plugin", "Usage:\n  entire [flags]\n  entire [command]\n", /entire plugin install stream/],
  ["an entire CLI without redaction-config", "start the live stream: load redaction config: your entire CLI does not support 'entire redaction-config'; upgrade entire\n", /upgrade `entire` to v0\.14\.1/],
  ["a session another run streams", "entire stream: not streaming: session s1 is already being streamed by pid 42: stop that one first, or stream another session\n", /already being streamed by another run/],
];

for (const [name, output, want] of EXPLAINED) {
  test(`explains ${name}`, async ($, on) => {
    const w = world(on, [child([output], 1)], "s1");
    mock.clock(on);

    expect((await entire($, "stream")).text).toMatch(want);
    expect(w.statuses.at(-1)).toBeUndefined();
  });
}

test("shows only the end of other failures", async ($, on) => {
  const lines = Array.from({ length: 20 }, (_, i) => `line ${i}`).join("\n");
  world(on, [child([lines + "\n"], 2)], "s1");
  mock.clock(on);

  const res = await entire($, "stream");
  expect(res.text).toMatch(/Could not start streaming:\nline 15\n/);
  expect(res.text).not.toMatch(/line 14\n/);
});

test("refuses an empty or invalid session ID without spawning", async ($, on) => {
  const w = world(on, [], "");
  mock.clock(on);

  expect((await entire($, "stream")).text).toMatch(/Could not determine a valid Claude session ID/);
  w.sessionId = "../bad id";
  expect((await entire($, "stream")).text).toMatch(/Could not determine a valid Claude session ID/);
  expect(w.spawned.length).toBe(0);
});

for (const reason of ["clear", "resume"] as const) {
  test(`stops on /${reason} and does not stream the next session`, async ($, on) => {
    const c = child([liveLine("s1")]);
    const w = world(on, [c], "s1");
    mock.clock(on);

    await entire($, "stream");
    await end($, reason, "s1");
    expect(c.closed).toBe(true);
    expect(w.statuses.at(-1)).toBeUndefined();
    expect(w.logs.some((m) => m.includes("Run `/entire stream` to stream this one"))).toBe(true);

    w.sessionId = "s2";
    expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
    expect(w.spawned.length).toBe(1);
  });
}

test("ending a session that never streamed says nothing", async ($, on) => {
  const w = world(on, [], "s1");

  await end($, "clear", "s1");
  expect(w.logs).toEqual([]);
  expect(w.statuses).toEqual([]);
});

test("keeps each session's stream apart", async ($, on) => {
  const first = child([liveLine("s1")]);
  const second = child([liveLine("s2")]);
  const w = world(on, [first, second], "s1");
  mock.clock(on);

  await entire($, "stream");
  w.sessionId = "s2";
  expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
  await entire($, "stream");
  expect(w.spawned.length).toBe(2);

  await entire($, "stream off");
  expect(second.closed).toBe(true);
  expect(first.closed).toBe(false);

  w.sessionId = "s1";
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(s1\)/);
});

test("cancels cleanly if /entire stream off runs while startup is still waiting", async ($, on) => {
  const c = child();
  const w = world(on, [c], "s1");
  const clock = mock.clock(on);

  const starting = entire($, "stream");
  await clock.settle();
  expect(w.statuses.at(-1)).toBe("● streaming (starting)");

  expect((await entire($, "stream off")).text).toMatch(/Stopped streaming/);
  expect(c.closed).toBe(true);
  expect((await starting).text).toMatch(/cancelled/i);
  expect(w.statuses.at(-1)).toBeUndefined();
});

test("returns after the start timeout and goes live in the background", async ($, on) => {
  const c = child();
  const w = world(on, [c], "s1");
  const clock = mock.clock(on);

  const starting = entire($, "stream");
  await clock.advance(10_000);
  expect((await starting).text).toMatch(/Still starting/);
  expect((await entire($, "stream status")).text).toMatch(/Starting to stream/);
  expect((await entire($, "stream")).text).toMatch(/Already starting/);
  expect(w.spawned.length).toBe(1);

  c.push(liveLine("s1"));
  await clock.settle();
  expect(w.statuses.at(-1)).toBe("● streaming");
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(s1\)/);
});

test("clears the status and says so when the child exits unexpectedly", async ($, on) => {
  const c = child([liveLine("s1")]);
  const w = world(on, [c], "s1");
  const clock = mock.clock(on);

  await entire($, "stream");
  expect(w.statuses.at(-1)).toBe("● streaming");

  c.exit(1);
  await clock.settle();
  expect(w.statuses.at(-1)).toBeUndefined();
  expect(w.logs.some((m) => m.includes("stopped unexpectedly"))).toBe(true);
  expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
});

test("answers unknown arguments with usage", async ($, on) => {
  const w = world(on, [], "s1");

  expect((await entire($, "bogus")).text).toMatch(/^Usage: /);
  expect(w.spawned.length).toBe(0);
});

type ConsoleMock = {
  opened: (readonly string[])[];
  sent: Record<string, unknown>[];
  submitted: string[];
  aborted: string[];
  closed: boolean;
  toolVerdict: "allow" | "deny" | "ask";
  pushStdout: (obj: Record<string, unknown>) => void;
  pushStderr: (text: string) => void;
  exit: (code: number) => void;
};

function consoleWorld(
  on: On,
  w: World,
  initialOut: Record<string, unknown>[] = [],
  opts?: {
    onOpen?: () => Promise<void> | void;
    beforeRead?: () => Promise<void>;
    beforeSend?: (text: string) => void;
    onPromptSubmit?: (text: string) => Promise<void> | void;
  },
): ConsoleMock {
  const queue: ChildPiece[] = initialOut.map((obj) => ({
    stream: "stdout",
    text: JSON.stringify(obj) + "\n",
  }));
  let wake: (() => void) | undefined;
  const poke = () => {
    wake?.();
    wake = undefined;
  };
  const m: ConsoleMock = {
    opened: [],
    sent: [],
    submitted: [],
    aborted: [],
    closed: false,
    toolVerdict: "ask",
    pushStdout(obj) {
      queue.push({ stream: "stdout", text: JSON.stringify(obj) + "\n" });
      poke();
    },
    pushStderr(text) {
      queue.push({ stream: "stderr", text });
      poke();
    },
    exit(code) {
      queue.push({ exit: { code, signal: null } });
      poke();
    },
  };

  on("process.open", async (_, e) => {
    m.opened.push(e.argv);
    if (opts?.onOpen) await opts.onOpen();
    return { value: { pid: 1234 } };
  });
  on("process.send", (_, e) => {
    if ("text" in e && e.text) {
      opts?.beforeSend?.(e.text);
      for (const line of e.text.split("\n")) {
        const trimmed = line.trim();
        if (trimmed) m.sent.push(JSON.parse(trimmed) as Record<string, unknown>);
      }
    }
    return { value: undefined };
  });
  on("process.read", async () => {
    while (queue.length === 0) {
      if (m.closed) return { value: { exit: { code: 0, signal: null } } };
      await new Promise<void>((resolve) => {
        wake = resolve;
      });
    }
    const piece = queue.shift()!;
    await opts?.beforeRead?.();
    return { value: piece };
  });
  on("process.close", () => {
    m.closed = true;
    poke();
    return { value: undefined };
  });
  on("prompt.submit", async (_, e) => {
    if (opts?.onPromptSubmit) await opts.onPromptSubmit(e.text);
    m.submitted.push(e.text);
    return { text: e.text };
  });
  on("turn.abort", (_, e) => {
    m.aborted.push(e.turnId);
    return { value: undefined };
  });
  on("turn.start", (_, e) => ({ text: e.text, turnId: e.turnId }));
  on("turn.complete", () => ({ text: "" }));
  on("classic.SessionStart", () => ({}));
  on("classic.UserPromptSubmit", () => ({}));
  on("classic.PermissionRequest", () => ({}));

  void w;
  return m;
}

test("runs page slash commands through Claude and acknowledges completion without a turn", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  const calls: string[] = [];
  on("session.usage", () => ({ value: {
    startedAt: 0, context: { tokens: 140, window: 200000 },
    rateLimits: [{ kind: "five_hour", percentUsed: 23.5 }],
    cost: { usd: 0.12 }, },
  }));
  on("session.compact", (_, e) => {
    calls.push("compact:" + e.instructions);
    return { skip: "Not enough messages to compact. Private details" };
  });
  on("command.run", (_, e) => {
    calls.push(e.command + ":" + e.args);
    return {};
  });
  on("session.model", () => ({ value: "claude-sonnet-5-5" }));
  await entire($, "console");
  for (const [i, text] of ["/model", "/usage", "/compact keep tests", "/cost", "/clear"].entries()) {
    c.pushStdout({ kind: "cmd.prompt", seq: i + 1, text });
    await clock.settle();
  }
  expect(calls).toEqual(["compact:keep tests"]);
  expect(c.submitted).toEqual([]);
  expect(c.sent).toContainEqual({ kind: "prompt.read", seq: 1, command_result: { kind: "model", model: "claude-sonnet-5-5" } });
  for (const [seq, text, kind] of [[6, "/model --flag", "model_denied"], [7, "/model haiku", "model_denied"]] as const) {
    c.pushStdout({ kind: "cmd.prompt", seq, text });
    await clock.settle();
    expect(c.sent).toContainEqual({ kind: "prompt.read", seq, command_result: { kind } });
  }
  expect(calls).toEqual(["compact:keep tests"]);
  expect(c.sent.filter((m) => m.seq === 2)).toEqual([
    { kind: "prompt.sent", seq: 2 },
    { kind: "prompt.read", seq: 2, command_result: { kind: "usage", tokens: 140, window: 200000, five_hour: 23.5 } },
  ]);
  expect(c.sent).toContainEqual({ kind: "prompt.read", seq: 3, command_result: { kind: "too_short" } });
  expect(c.sent).toContainEqual({ kind: "prompt.read", seq: 4, command_result: { kind: "cost", usd: 0.12 } });
  expect(c.sent).toContainEqual({ kind: "prompt.cancelled", seq: 5, why: "refused" });
  await entire($, "off");
});

test("a multiline page prompt is one literal submission even with command-like lines", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  const commands: string[] = [];
  on("command.run", (_, e) => {
    commands.push(e.command);
    return {};
  });
  await entire($, "console");
  const text = "Review these examples:\n/logout\r\n!echo example\n/compact";
  c.pushStdout({ kind: "cmd.prompt", seq: 1, text });
  await clock.settle();
  expect(c.submitted).toEqual([text]);
  expect(commands).toEqual([]);
  expect(c.sent.filter((m) => m.kind === "prompt.sent")).toEqual([{ kind: "prompt.sent", seq: 1 }]);
  await entire($, "off");
});

test("compaction reports counts without sending summary text", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  on("session.compact", () => ({
    messages: [{ role: "user", text: "private summary", toolUses: [] }],
    tokensBefore: 1200, tokensAfter: 80,
  }));
  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 1, text: "/compact" });
  await clock.settle();
  expect(c.sent).toContainEqual({
    kind: "prompt.read", seq: 1, command_result: { kind: "compacted", before: 1200, after: 80 },
  });
  expect(JSON.stringify(c.sent)).not.toContain("private summary");
  await entire($, "off");
});

test("only the attributed prompt and its exact Claude wrapper acknowledge a web turn", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  mock.session(on);
  await entire($, "console");
  const text = "say pong";
  const wrapped = `The entire-stream plugin sent a message:\n${text}\n\nThis is how Claude Code surfaces a prompt a plugin submits between turns — it starts this turn in the user's place. Address the message above.`;
  const append = (name: string) => $.session.append({
    uuid: SID,
    door: "prompt",
    origin: { kind: "plugin", name },
    message: { type: "user", content: [{ type: "text", text: wrapped }] },
  });
  c.pushStdout({ kind: "cmd.prompt", seq: 7, text });
  await clock.settle();
  await append("another-plugin");
  await $.turn.start({ text: wrapped, turnId: "other" });
  await append("entire-stream");
  await $.turn.start({ text: wrapped + " changed", turnId: "different" });
  await append("entire-stream");
  await $.turn.start({ text: wrapped, turnId: "web" });
  await $.turn.start({ text: wrapped, turnId: "repeat" });
  expect(c.sent.filter((m) => m.seq === 7)).toEqual([
    { kind: "prompt.sent", seq: 7 },
    { kind: "prompt.read", seq: 7, turn_id: "web" },
  ]);
  await entire($, "off");
});

test("console reads the engine mode before any classic hook fires", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }]);
  let readMode = false;
  on("state.get", { plugin: "engine", key: "mode" }, (_, e, next) => {
    readMode = true;
    return next(e);
  });
  await entire($, "console");
  expect(readMode).toBe(true);
  expect(c.sent.some((msg) => msg.kind === "permission.mode")).toBe(false);
  await entire($, "off");
});

test("console mode starts, submits prompts, stops turns, and ends cleanly", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }]);
  const clock = mock.clock(on);

  const started = await entire($, "console");
  expect(started.text).toMatch(/Console mode enabled/);
  expect(c.opened).toEqual([["entire", "stream", "attach", "--console", `claude:${SID}`]]);
  expect(w.statuses.at(-1)).toBe("● console");
  expect((await entire($, "status")).text).toMatch(/Console mode active/);

  // Unstamped turns must not claim pending submissions, even with identical text.
  c.pushStdout({ kind: "cmd.prompt", seq: 7, text: "fix the build" });
  c.pushStdout({ kind: "cmd.prompt", seq: 8, text: "then run tests" });
  await clock.settle();
  expect(c.submitted).toEqual(["fix the build", "then run tests"]);
  expect(c.sent).toContainEqual({ kind: "prompt.sent", seq: 7 });

  await $.turn.start({ text: "native input", turnId: "local" });
  expect(c.sent.some((message) => message.kind === "prompt.read")).toBe(false);
  await $.turn.start({ text: "fix the build", turnId: "t-1" });
  expect(c.sent).toContainEqual({ kind: "turn.start", turn_id: "t-1" });
  expect(c.sent.some((m) => m.kind === "prompt.read")).toBe(false);

  await $.turn.start({ text: "then run tests", turnId: "t-2" });
  expect(c.sent.some((m) => m.kind === "prompt.read")).toBe(false);

  // Even an exact ID cannot authorize interrupting an unstamped turn.
  c.pushStdout({ kind: "cmd.stop", turn_id: "t-2" });
  await clock.settle();
  expect(c.aborted).toEqual([]);

  c.pushStdout({ kind: "cmd.finish", turn_id: "t-2" });
  await clock.settle();
  expect(c.aborted).toEqual([]);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect(w.logs.some((l) => l.includes("console ended from entire.com"))).toBe(true);
  expect((await entire($, "status")).text).toMatch(/Not streaming/);
});

test("console PermissionRequest forwards asks, propagates permission_mode, and falls back on timeout", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }]);
  const clock = mock.clock(on);

  // Record permission_mode before /entire console starts.
  await $.classic.SessionStart({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    source: "startup",
    permission_mode: "auto",
  });

  await entire($, "console");
  expect(c.sent).toContainEqual({ kind: "permission.mode", permission_mode: "auto" });

  // Claude only fires PermissionRequest when a human must decide (after static rules + auto classifier).
  const askPending = $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "auto",
    tool_name: "Bash",
    tool_input: { command: "go test ./..." },
  });
  await clock.settle();
  const askMsg = c.sent.find((m) => m.kind === "permission.ask");
  expect(askMsg).toMatchObject({
    kind: "permission.ask",
    tool: "Bash",
    summary: "go test ./...",
  });
  const reqId = String(askMsg?.request_id);
  expect(reqId).toMatch(/^perm-host-1-/);
  c.pushStdout({ kind: "cmd.decision", request_id: reqId, decision: "allow" });
  expect((await askPending).decision).toEqual({ behavior: "allow" });
  expect(c.sent).toContainEqual({
    kind: "permission.resolved",
    request_id: reqId,
    decision: "allow",
    answered_via: "web",
  });

  for (const field of ["command", "file_path", "path"]) {
    const prefix = "x".repeat(32767);
    const pending = $.classic.PermissionRequest({
      session_id: SID, transcript_path: "/tmp/t.jsonl", cwd: "/tmp/repo",
      permission_mode: "auto", tool_name: "Bash",
      tool_input: { [field]: prefix + "🚀" + "x".repeat(1024) },
    });
    await clock.settle();
    const ask = c.sent.filter((m) => m.kind === "permission.ask").at(-1);
    expect(ask?.summary_truncated).toBe(true);
    expect(ask?.summary).toBe(prefix);
    c.pushStdout({ kind: "cmd.decision", request_id: ask?.request_id, decision: "deny" });
    expect((await pending).decision?.behavior).toBe("deny");
  }

  // No web answer within 30s -> reports turn_end expiry and falls back to Claude's native prompt.
  const timeoutPending = $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "auto",
    tool_name: "Bash",
    tool_input: { command: "echo slow" },
  });
  await clock.settle();
  const timeoutAsk = c.sent.filter((m) => m.kind === "permission.ask").at(-1);
  const timeoutId = String(timeoutAsk?.request_id);
  await clock.advance(30_000);
  expect((await timeoutPending).decision).toBeUndefined();
  expect(c.sent).toContainEqual({
    kind: "permission.resolved",
    request_id: timeoutId,
    expired: "turn_end",
  });

  // /entire off closes bridge cleanly.
  expect((await entire($, "off")).text).toMatch(/Stopped Entire console mode/);
  expect(c.closed).toBe(true);
});

test("failed console open restarts watch after releasing its session lock", async ($, on) => {
  const clock = mock.clock(on);
  const s = child([liveLine(SID)]);
  const resumed = child([liveLine(SID)]);
  const w = world(on, [s, resumed], SID);
  on("process.open", () => { throw new Error("open failed"); });
  await entire($, "stream");
  await entire($, "console");
  expect(s.closed).toBe(true);
  await clock.settle();
  expect(resumed.closed).toBe(false);
  expect(w.statuses.at(-1)).toBe("● streaming");
  await entire($, "off");
});

test("console mode upgrades an active watch-only stream and stops on /clear", async ($, on) => {
  const s = child([liveLine(SID)]);
  const w = world(on, [s], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    onOpen: () => { if (!s.closed) throw new Error("session lock held"); },
  });
  const clock = mock.clock(on);

  await entire($, "stream");
  expect(s.closed).toBe(false);

  const upgraded = await entire($, "console");
  expect(upgraded.text).toMatch(/Console mode enabled/);
  expect(s.closed).toBe(true);
  expect(w.statuses.at(-1)).toBe("● console");

  await end($, "clear", SID);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect(w.logs.some((l) => l.includes("stopped console mode"))).toBe(true);
});

test("console PermissionRequest denies on web deny and releases on turn.complete", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }]);
  const clock = mock.clock(on);

  await entire($, "console");

  // Web deny -> returns deny behavior and reports permission.resolved with decision: "deny".
  const denyPending = $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "default",
    tool_name: "Bash",
    tool_input: { command: "rm -rf /tmp/foo" },
  });
  await clock.settle();
  const denyId = String(c.sent.find((m) => m.kind === "permission.ask")?.request_id);
  c.pushStdout({ kind: "cmd.decision", request_id: denyId, decision: "deny" });
  expect((await denyPending).decision).toEqual({
    behavior: "deny",
    message: "Denied from entire.com",
  });
  expect(c.sent).toContainEqual({
    kind: "permission.resolved",
    request_id: denyId,
    decision: "deny",
    answered_via: "web",
  });

  // turn.complete releases any still-pending permission with expired: "turn_end".
  const turnEndPending = $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "default",
    tool_name: "Bash",
    tool_input: { command: "echo hi" },
  });
  await clock.settle();
  const turnEndId = String(c.sent.filter((m) => m.kind === "permission.ask").at(-1)?.request_id);
  await $.turn.complete({
    turnId: "t-1",
    answer: "",
    durationMs: 100,
    isAborted: false,
    reason: "answer",
  });
  expect((await turnEndPending).decision).toBeUndefined();
  expect(c.sent).toContainEqual({
    kind: "permission.resolved",
    request_id: turnEndId,
    expired: "turn_end",
  });
});

test("console mode handles unexpected bridge exit and failed prompt.submit", async ($, on) => {
  const w = world(on, [], SID);
  let failSubmit = true;
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    onPromptSubmit() {
      if (failSubmit) {
        failSubmit = false;
        throw new Error("queue full");
      }
    },
  });
  const clock = mock.clock(on);

  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 11, text: "rejected prompt" });
  await clock.settle();
  expect(c.sent).toContainEqual({ kind: "prompt.cancelled", seq: 11, why: "write_failed" });

  // Pending permission + unexpected bridge exit -> releases permission, clears status, logs notice.
  const pending = $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "default",
    tool_name: "Bash",
    tool_input: { command: "git status" },
  });
  await clock.settle();
  c.exit(1);
  await clock.settle();
  expect((await pending).decision).toBeUndefined();
  expect(w.statuses.at(-1)).toBeUndefined();
  expect(w.logs.some((l) => l.includes("console disconnected unexpectedly"))).toBe(true);
  expect((await entire($, "status")).text).toMatch(/Not streaming/);
});

test("console mode reports start failure before ready", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w);
  const clock = mock.clock(on);

  c.pushStderr("no session transcript found\n");
  c.exit(1);
  const res = await entire($, "console");
  await clock.settle();
  expect(res.text).toMatch(/Could not start console|no session transcript/i);
  expect(w.statuses.at(-1)).toBeUndefined();
});

test("console mode rejects overlapping /entire console while process.open is in flight", async ($, on) => {
  const w = world(on, [], SID);
  let releaseOpen!: () => void;
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    onOpen: () =>
      new Promise<void>((resolve) => {
        releaseOpen = resolve;
      }),
  });
  const clock = mock.clock(on);

  const first = entire($, "console");
  await clock.settle();
  const second = await entire($, "console");
  expect(second.text).toMatch(/already starting/i);
  expect(c.opened).toHaveLength(1);

  releaseOpen();
  expect((await first).text).toMatch(/Console mode enabled/);
});

test("off cancels a console start even before open returns", async ($, on) => {
  const w = world(on, [], SID);
  let release!: () => void;
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    onOpen: () => new Promise<void>((resolve) => { release = resolve; }),
  });
  const clock = mock.clock(on);
  const start = entire($, "console");
  await clock.settle();
  expect((await entire($, "stream")).text).toMatch(/already starting/i);
  await entire($, "off");
  release();
  expect((await start).text).toMatch(/cancelled/i);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
});

test("stream tool starts, reports status, and stops in-process", async ($, on) => {
  const c = child([liveLine("s1")]);
  const w = world(on, [c], "s1");
  mock.clock(on);

  // Claude Code passes tool arguments directly on the tool.run event (no nested input).
  const startRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_1", action: "start" } as never);
  expect(startRes.result).toMatch(/Streaming this session \(s1\)/);
  expect(startRes.result).toMatch(/action "stop"/);
  expect(w.statuses.at(-1)).toBe("● streaming");

  const statusRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_2", action: "status" } as never);
  expect(statusRes.result).toMatch(/Streaming this session \(s1\)/);

  const stopRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_3", action: "stop" } as never);
  expect(stopRes.result).toMatch(/Stopped streaming/);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();

  const badRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_4", action: "bogus" } as never);
  expect(badRes.isError).toBe(true);

  // Conflicting nested input.action is ignored: tool.run reads only top-level action.
  const conflictRes = await $.tool.run({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tu_conflict",
    action: "status",
    input: { action: "start" },
  } as never);
  expect(conflictRes.result).toMatch(/Not streaming/);
  expect(w.spawned.length).toBe(1);
});

test("stream tool requires user confirmation on start and stop", async ($, on) => {
  world(on, [], "s1");

  const startCheck = await $.tool.check({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tc_1",
    input: { action: "start" },
  });
  expect(startCheck.decision).toBe("ask");
  expect(startCheck.reason).toMatch(/Claude session s1/);
  expect(startCheck.reason).toMatch(/conversation so far/);
  expect(startCheck.reason).toMatch(/built-in, repository, and user redaction/);

  const stopCheck = await $.tool.check({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tc_2",
    input: { action: "stop" },
  });
  expect(stopCheck.decision).toBe("ask");

  const statusCheck = await $.tool.check({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tc_3",
    input: { action: "status" },
  });
  expect(statusCheck.decision).toBe("allow");

  // Whitespace, casing, and malformed inputs never bypass confirmation.
  const paddedStart = await $.tool.check({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tc_4",
    input: { action: " START \n" },
  });
  expect(paddedStart.decision).toBe("ask");

  const malformed = await $.tool.check({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tc_5",
    input: { action: ["start"] },
  });
  expect(malformed.decision).toBe("ask");
});

test("stream tool shares state with /entire slash command", async ($, on) => {
  const c = child([liveLine("s1")]);
  const w = world(on, [c], "s1");
  mock.clock(on);

  await entire($, "stream");
  const statusRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_shared_1", action: "status" } as never);
  expect(statusRes.result).toMatch(/Streaming this session \(s1\)/);

  const stopRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_shared_2", action: "stop" } as never);
  expect(stopRes.result).toMatch(/Stopped streaming/);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
});

test("legacy Stop cannot abort an identical unstamped turn", async ($, on) => {
  const w = world(on, [], SID);
  let release!: () => void;
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    onPromptSubmit: () => new Promise<void>((resolve) => { release = resolve; }),
  });
  const clock = mock.clock(on);
  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 42, text: "run checks" });
  c.pushStdout({ kind: "cmd.stop_prompt", seq: 42 });
  c.pushStdout({ kind: "cmd.withdraw", seq: 42, expires_at_ms: 5000 });
  await clock.settle();
  await $.turn.start({ text: "native", turnId: "local" });
  expect(c.aborted).toEqual([]);
  await $.turn.start({ text: "run checks", turnId: "web" });
  expect(c.aborted).toEqual([]);
  release();
  await clock.settle();
  expect(c.sent.filter((m) => m.seq === 42)).toEqual([
    { kind: "prompt.sent", seq: 42 },
  ]);
  await entire($, "off");
});

test("off discards a prompt returned by an outstanding read", async ($, on) => {
  const w = world(on, [], SID);
  let release!: () => void;
  let blocked = false;
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    beforeRead: async () => {
      if (blocked) await new Promise<void>((resolve) => { release = resolve; });
    },
  });
  const clock = mock.clock(on);
  await entire($, "console");
  blocked = true;
  c.pushStdout({ kind: "cmd.prompt", seq: 11, text: "old session" });
  await clock.settle();
  await entire($, "off");
  release();
  await clock.settle();
  expect(c.submitted).toEqual([]);
});

test("oversized bridge output closes the child", async ($, on) => {
  mock.clock(on);
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "invalid", data: "x".repeat(1024 * 1024) }]);
  const result = await entire($, "console");
  expect(result.text).toMatch(/size limit/);
  expect(result.text).not.toMatch(/Set the path/);
  expect(c.closed).toBe(true);
});

test("an upgrade that exits before ready resumes watch-only streaming", async ($, on) => {
  const clock = mock.clock(on);
  const original = child([liveLine(SID)]);
  const resumed = child([liveLine(SID)]);
  const w = world(on, [original, resumed], SID);
  const c = consoleWorld(on, w);
  await entire($, "stream");
  c.exit(1);
  const result = await entire($, "console");
  await clock.settle();
  expect(result.text).toMatch(/Restarting watch-only/);
  expect(original.closed).toBe(true);
  expect(w.spawned).toHaveLength(2);
  expect(w.statuses.at(-1)).toBe("● streaming");
  await entire($, "off");
  expect(resumed.closed).toBe(true);
});

test("bypass permissions stay native and never send tool input to the page", async ($, on) => {
  mock.clock(on);
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }]);
  await entire($, "console");
  const result = await $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "bypassPermissions",
    tool_name: "Read",
    tool_input: { file_path: "local-only" },
  });
  expect(result.decision).toBeUndefined();
  expect(c.sent.some((m) => m.kind === "permission.ask")).toBe(false);
  await entire($, "off");
});

test("a bridge without a host ID leaves decisions with Claude", async ($, on) => {
  mock.clock(on);
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID }]);
  await entire($, "console");
  const result = await $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "default",
    tool_name: "Read",
    tool_input: { file_path: "local-only" },
  });
  expect(result.decision).toBeUndefined();
  expect(c.sent.some((m) => m.kind === "permission.ask")).toBe(false);
  await entire($, "off");
});

test("a failed permission write falls back without waiting for the web deadline", async ($, on) => {
  mock.clock(on);
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }], {
    beforeSend: (text) => {
      if (text.includes("permission.ask")) throw new Error("pipe closed");
    },
  });
  await entire($, "console");
  const result = await $.classic.PermissionRequest({
    session_id: SID,
    transcript_path: "/tmp/t.jsonl",
    cwd: "/tmp/repo",
    permission_mode: "default",
    tool_name: "Read",
    tool_input: { file_path: "README.md" },
  });
  expect(result.decision).toBeUndefined();
  expect(c.sent.some((m) => m.kind === "permission.ask")).toBe(false);
  await entire($, "off");
});

test("a full prompt queue refuses overflow and frees capacity on expiry", async ($, on) => {
  const clock = mock.clock(on);
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "host-1" }]);
  await entire($, "console");
  for (let seq = 1; seq <= 33; seq++) {
    c.pushStdout({ kind: "cmd.prompt", seq, text: "request " + seq });
  }
  await clock.settle();
  expect(c.submitted).toHaveLength(32);
  expect(c.sent).toContainEqual({ kind: "prompt.cancelled", seq: 33, why: "refused" });
  await clock.advance(300_000);
  c.pushStdout({ kind: "cmd.prompt", seq: 34, text: "next request" });
  await clock.settle();
  expect(c.submitted.at(-1)).toBe("next request");

  // A command can finish without a turn. Its slot must not remain occupied,
  // nor may a later local turn with the same text inherit its queued Stop.
  c.pushStdout({ kind: "cmd.stop_prompt", seq: 34 });
  await clock.settle();
  await clock.advance(300_000);
  await $.turn.start({ text: "next request", turnId: "native" });
  expect(c.aborted).toEqual([]);
  expect(c.sent.filter((msg) => msg.seq === 34)).toEqual([{ kind: "prompt.sent", seq: 34 }, { kind: "prompt.forgotten", seq: 34 }]);
  c.pushStdout({ kind: "cmd.prompt", seq: 35, text: "after expiry" });
  await clock.settle();
  expect(c.submitted.at(-1)).toBe("next request");
  await $.turn.complete({ turnId: "native", answer: "", durationMs: 100, isAborted: false, reason: "answer" });
  await clock.advance(100);
  expect(c.submitted.at(-1)).toBe("after expiry");
  await entire($, "off");
});

test("stream tool handles idle status/stop, invalid session ID, and start failures", async ($, on) => {
  const w = world(on, [child(["the Claude session to attach: claude: no such Claude session s1\n"], 1)], "s1");
  mock.clock(on);

  const idleStatus = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_idle_1", action: "status" } as never);
  expect(idleStatus.result).toMatch(/Not streaming/);
  expect(idleStatus.result).toMatch(/action "start"/);

  const idleStop = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_idle_2", action: "stop" } as never);
  expect(idleStop.result).toMatch(/not streaming/);

  const startErr = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_err_1", action: "start" } as never);
  expect(startErr.isError).toBe(true);
  expect(startErr.result).toMatch(/Waiting for the first message/);
  expect(w.statuses.at(-1)).toBeUndefined();

  w.sessionId = "../bad id";
  const badId = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_bad_1", action: "start" } as never);
  expect(badId.isError).toBe(true);
  expect(badId.result).toMatch(/Could not determine a valid Claude session ID/);
  expect(w.spawned.length).toBe(1);
});

test("tool.check fails closed with ask when session lookup fails", async ($, on) => {
  on("session.id", () => {
    throw new Error("session unavailable");
  });

  const checkFallback = await $.tool.check({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tc_err",
    input: { action: "start" },
  });
  expect(checkFallback.decision).toBe("ask");
  expect(checkFallback.reason).toMatch(/Start streaming this session to Entire/);
});

test("tool.run error fallback returns isError when session lookup fails", async ($, on) => {
  on("session.id", () => {
    throw new Error("session unavailable");
  });

  const runFallback = await $.tool.run({
    tool: "mcp__entire-stream__stream",
    tool_use_id: "tu_catch",
    action: "status",
  } as never);
  expect(runFallback.isError).toBe(true);
  expect(runFallback.result).toMatch(/Could not run entire stream tool:/);
});

test("registration fallback is visible, watch-only and detachable", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "console.unavailable", session_id: SID }]);
  const clock = mock.clock(on);
  expect((await entire($, "console")).text).toMatch(/watch-only/);
  expect(w.statuses.at(-1)).toBe("● streaming");
  expect((await entire($, "status")).text).toMatch(/unavailable/);
  c.pushStdout({ kind: "cmd.prompt", seq: 1, text: "ignore" });
  await clock.settle();
  expect(c.submitted).toEqual([]);
  await entire($, "off");
  expect(c.closed).toBe(true);
  expect(c.sent).toEqual([{ kind: "detach" }]);
});

test("the watch-only tool cannot stop console mode", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  mock.clock(on);
  await entire($, "console");
  const res = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "watch_stop", action: "stop" } as never);
  expect(res.isError).toBe(true);
  expect(c.closed).toBe(false);
  await entire($, "off");
});

test("off cancels a web prompt waiting on a busy turn", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  await entire($, "console");
  await $.turn.start({ text: "local", turnId: "local" });
  c.pushStdout({ kind: "cmd.prompt", seq: 21, text: "queued" });
  await clock.settle();
  await entire($, "off");
  await clock.advance(31_000);
  expect(c.submitted).toEqual([]);
});

test("withdraw only cancels a queued prompt before its deadline", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  await entire($, "console");
  await $.turn.start({ text: "local", turnId: "local" });
  c.pushStdout({ kind: "cmd.prompt", seq: 1, text: "withdraw me" });
  c.pushStdout({ kind: "cmd.prompt", seq: 2, text: "keep me" });
  await clock.advance(100);
  c.pushStdout({ kind: "cmd.withdraw", seq: 2, expires_at_ms: 50 });
  c.pushStdout({ kind: "cmd.withdraw", seq: 1, expires_at_ms: 5000 });
  c.pushStdout({ kind: "cmd.withdraw", seq: 1, expires_at_ms: 5000 });
  await clock.settle();
  await $.turn.complete({ turnId: "local", answer: "", durationMs: 100, isAborted: false, reason: "answer" });
  await clock.advance(200);
  expect(c.submitted).toEqual(["keep me"]);
  expect(c.aborted).toEqual([]);
  expect(c.sent.filter((m) => m.seq === 1)).toEqual([{ kind: "prompt.cancelled", seq: 1, why: "stopped" }]);
  await entire($, "off");
});

test("the bridge deadline expires a busy claim and accepts a fresh idle claim", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  let busy = true;
  on("session.info", () => ({ value: { state: { status: busy ? "busy" : "idle" } } } as never));
  await entire($, "console");
  const deadline = 200; // The mock clock starts at zero.
  c.pushStdout({ kind: "cmd.prompt", seq: 51, text: "stale", expires_at_ms: deadline });
  await clock.settle();
  await clock.advance(300);
  expect(c.sent).toContainEqual({ kind: "prompt.cancelled", seq: 51, why: "refused" });
  busy = false;
  c.pushStdout({ kind: "cmd.prompt", seq: 52, text: "fresh", expires_at_ms: deadline + 5000 });
  await clock.settle();
  expect(c.submitted).toEqual(["fresh"]);
  await entire($, "off");
});

test("model IDs from an older page cannot run a persistent command", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  const calls: string[] = [];
  on("session.model", () => ({ value: "claude-sonnet-5-5" }));
  on("command.run", (_, e) => { calls.push(e.command); return {}; });
  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 40, text: "/model claude-sonnet-5-5" });
  await clock.settle();
  expect(calls).toEqual([]);
  expect(c.sent).toContainEqual({ kind: "prompt.read", seq: 40, command_result: { kind: "model_denied" } });
  await entire($, "off");
});

test("a multi-block message cannot impersonate a submitted page prompt", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  mock.session(on);
  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 70, text: "same" });
  await clock.settle();
  await $.session.append({
    uuid: SID, door: "prompt", origin: { kind: "plugin", name: "entire-stream" },
    message: { type: "user", content: [{ type: "text", text: "same" }, { type: "text", text: "different" }] },
  });
  await $.turn.start({ text: "same", turnId: "different" });
  expect(c.sent.filter((m) => m.seq === 70)).toEqual([{ kind: "prompt.sent", seq: 70 }]);
  await entire($, "off");
});

test("rejects terminal shell mode before invoking the engine", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 79, text: "  !pwd" });
  await clock.settle();
  expect(c.submitted).toEqual([]);
  expect(c.sent).toContainEqual({ kind: "prompt.cancelled", seq: 79, why: "refused" });
  await entire($, "off");
});

for (const sessionId of ["other-session", undefined]) {
  test(`refuses a bridge with a ${sessionId ? "different" : "missing"} session ID`, async ($, on) => {
    const w = world(on, [], SID);
    const c = consoleWorld(on, w, [
      { kind: "ready", host_id: "h", session_id: sessionId },
      { kind: "cmd.prompt", seq: 7, text: "wrong session" },
    ]);
    const clock = mock.clock(on);
    const started = await entire($, "console");
    await clock.settle();
    expect(started.text).not.toMatch(/Console mode enabled/);
    expect(c.submitted).toEqual([]);
    expect(c.closed).toBe(true);
  });
}

test("ignores a page command before the bridge is ready", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [
    { kind: "cmd.prompt", seq: 7, text: "too early" },
    { kind: "cmd.end" },
    { kind: "ready", host_id: "h", session_id: SID },
  ]);
  const clock = mock.clock(on);
  expect((await entire($, "console")).text).toMatch(/Console mode enabled/);
  await clock.settle();
  expect(c.submitted).toEqual([]);
  await entire($, "off");
});

test("End interrupts only the plugin-stamped web turn", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID, host_id: "h" }]);
  const clock = mock.clock(on);
  mock.session(on);
  await entire($, "console");
  c.pushStdout({ kind: "cmd.prompt", seq: 1, text: "from web" });
  await clock.settle();
  await $.session.append({
    uuid: SID, door: "prompt", origin: { kind: "plugin", name: "entire-stream" },
    message: { type: "user", content: [{ type: "text", text: "from web" }] },
  });
  await $.turn.start({ text: "from web", turnId: "web" });
  c.pushStdout({ kind: "cmd.finish", turn_id: "web" });
  await clock.settle();
  expect(c.aborted).toEqual(["web"]);
  expect(c.closed).toBe(true);
});
