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
  sessionId: string;
};

// The engine beneath the plugin: each spawn takes the next of `children`.
function world(on: On, children: Child[], sessionId = SID): World {
  const w: World = { statuses: [], logs: [], spawned: [], registered: [], sessionId };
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

function consoleWorld(on: On, w: World, initialOut: Record<string, unknown>[] = []): ConsoleMock {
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

  on("process.open", (_, e) => {
    m.opened.push(e.argv);
    return { value: { pid: 1234 } };
  });
  on("process.send", (_, e) => {
    if ("text" in e && e.text) {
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
    return { value: queue.shift()! };
  });
  on("process.close", () => {
    m.closed = true;
    poke();
    return { value: undefined };
  });
  on("prompt.submit", (_, e) => {
    m.submitted.push(e.text);
    return { text: e.text };
  });
  on("turn.abort", (_, e) => {
    m.aborted.push(e.turnId);
    return { value: undefined };
  });
  on("turn.start", (_, e) => ({ text: e.text, turnId: e.turnId }));
  on("turn.complete", () => ({ text: "" }));
  on("tool.check", () => ({ decision: m.toolVerdict }));

  void w;
  return m;
}

test("console mode starts, submits prompts, stops turns, and ends cleanly", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID }]);
  const clock = mock.clock(on);

  const started = await entire($, "console");
  expect(started.text).toMatch(/Console mode enabled/);
  expect(c.opened).toEqual([["entire", "stream", "attach", "--console", `claude:${SID}`]]);
  expect(w.statuses.at(-1)).toBe("● console");
  expect((await entire($, "status")).text).toMatch(/Console mode active/);

  // Two queued web prompts before turn.start -> both emit prompt.read in FIFO order.
  c.pushStdout({ kind: "cmd.prompt", seq: 7, text: "fix the build" });
  c.pushStdout({ kind: "cmd.prompt", seq: 8, text: "then run tests" });
  await clock.settle();
  expect(c.submitted).toEqual(["fix the build", "then run tests"]);

  await $.turn.start({ text: "fix the build", turnId: "t-1" });
  expect(c.sent).toContainEqual({ kind: "turn.start", turn_id: "t-1" });
  expect(c.sent).toContainEqual({ kind: "prompt.read", seq: 7, turn_id: "t-1" });

  await $.turn.start({ text: "then run tests", turnId: "t-2" });
  expect(c.sent).toContainEqual({ kind: "prompt.read", seq: 8, turn_id: "t-2" });

  // Web stop -> $.turn.abort.
  c.pushStdout({ kind: "cmd.stop", turn_id: "t-2" });
  await clock.settle();
  expect(c.aborted).toEqual(["t-2"]);

  // Web end -> aborts active turn, closes bridge, clears status, logs notice.
  c.pushStdout({ kind: "cmd.end" });
  await clock.settle();
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect(w.logs.some((l) => l.includes("console ended from entire.com"))).toBe(true);
  expect((await entire($, "status")).text).toMatch(/Not streaming/);
});

test("console tool.check respects Claude allow/deny and only forwards ask with timeout fallback", async ($, on) => {
  const w = world(on, [], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID }]);
  const clock = mock.clock(on);

  await entire($, "console");

  // Already allowed by Claude -> never forwarded to entire.com.
  c.toolVerdict = "allow";
  const allowRes = await $.tool.check({ tool: "Read", input: { file_path: "a.go" }, tool_use_id: "tu-allow" });
  expect(allowRes.decision).toBe("allow");
  expect(c.sent.some((m) => m.request_id === "tu-allow")).toBe(false);

  // Already denied by Claude -> never overridden by entire.com.
  c.toolVerdict = "deny";
  const denyRes = await $.tool.check({ tool: "Bash", input: { command: "rm -rf /" }, tool_use_id: "tu-deny" });
  expect(denyRes.decision).toBe("deny");
  expect(c.sent.some((m) => m.request_id === "tu-deny")).toBe(false);

  // Claude asks -> forwarded to entire.com and answered with allow.
  c.toolVerdict = "ask";
  const askPending = $.tool.check({ tool: "Bash", input: { command: "go test ./..." }, tool_use_id: "tu-ask-1" });
  await clock.settle();
  expect(c.sent).toContainEqual({
    kind: "permission.ask",
    request_id: "tu-ask-1",
    tool: "Bash",
    summary: "go test ./...",
  });
  c.pushStdout({ kind: "cmd.decision", request_id: "tu-ask-1", decision: "allow" });
  expect((await askPending).decision).toBe("allow");
  expect(c.sent).toContainEqual({
    kind: "permission.resolved",
    request_id: "tu-ask-1",
    decision: "allow",
    answered_via: "web",
  });

  // No web answer within 120s -> reports timeout and falls back to Claude's native ask.
  const timeoutPending = $.tool.check({ tool: "Bash", input: { command: "echo slow" }, tool_use_id: "tu-timeout" });
  await clock.advance(120_000);
  expect((await timeoutPending).decision).toBe("ask");
  expect(c.sent).toContainEqual({
    kind: "permission.resolved",
    request_id: "tu-timeout",
    expired: "turn_end",
  });

  // /entire off closes bridge cleanly.
  expect((await entire($, "off")).text).toMatch(/Stopped Entire console mode/);
  expect(c.closed).toBe(true);
});

test("console mode upgrades an active watch-only stream and stops on /clear", async ($, on) => {
  const s = child([liveLine(SID)]);
  const w = world(on, [s], SID);
  const c = consoleWorld(on, w, [{ kind: "ready", session_id: SID }]);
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
