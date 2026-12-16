// Runs under `claude plugin test plugins/claude-code`: the engine loads the
// plugin from this folder, and the hooks a test registers on `on` sit beneath
// it, standing for the engine (the `entire` child, the clock, the status line).

import type { ChildPiece, On, ProcessSpawnResult } from "claude-code";
import type { Engine } from "claude-code/testing";
import { expect, mock, test } from "claude-code/testing";

const SID = "485eb122-4480-4a41-be3d-4106003f5f18";

// What `entire stream` prints once a session's stream starts (agentrun's liveLink).
function liveLine(id: string): string {
  return `entire stream: live: session ${id} at https://api.example.test/api/v0/repos/r1/stream/sessions/${id}/events\n`;
}

// A held child (`$.process.open`) as `entire stream attach
// --end-on-stdin-eof` behaves: it prints pieces; its stdin's end closes the
// session and it exits 0; SIGTERM stops it (the stream left open).
type Child = {
  /** Writes a piece to the child's stderr. */
  push: (text: string) => void;
  /** Ends the child on its own, with this exit code. */
  exit: (code: number) => void;
  /** Whether the child is gone: it exited, or the plugin ended it. */
  readonly closed: boolean;
  /** Whether the plugin closed its stdin ($.process.end). */
  readonly inputEnded: boolean;
  /** The signals the plugin sent it. */
  readonly signals: string[];
  /** Whether the plugin ended its token ($.process.close). */
  readonly killed: boolean;
  /** The plugin's calls, as the stand-ins below take them. */
  open: () => void;
  read: () => Promise<ChildPiece>;
  end: () => void;
  signal: (sig: string) => void;
  close: () => void;
};

// A child that prints `pieces`, then waits for more until it exits or is
// ended. With hangOnEnd, its stdin's end doesn't end it (a stuck close).
function child(pieces: string[] = [], exitCode?: number, hangOnEnd = false): Child {
  const queue: string[] = [...pieces];
  let result: ProcessSpawnResult | undefined = exitCode === undefined ? undefined : { code: exitCode, signal: null };
  let reported = false;
  let wake: (() => void) | undefined;
  const state = { closed: false, inputEnded: false, killed: false, signals: [] as string[] };
  const poke = () => {
    wake?.();
    wake = undefined;
  };
  const finish = (r: ProcessSpawnResult) => {
    result ??= r;
    poke();
  };
  return {
    push(text) {
      queue.push(text);
      poke();
    },
    exit(code) {
      finish({ code, signal: null });
    },
    get closed() {
      return state.closed;
    },
    get inputEnded() {
      return state.inputEnded;
    },
    get signals() {
      return state.signals;
    },
    get killed() {
      return state.killed;
    },
    open() {},
    async read() {
      while (true) {
        const text = queue.shift();
        if (text !== undefined) return { stream: "stderr", text };
        if (result !== undefined) {
          if (reported) throw new Error("the child's token has ended");
          reported = true;
          state.closed = true;
          return { exit: result };
        }
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
      }
    },
    end() {
      state.inputEnded = true;
      if (!hangOnEnd) finish({ code: 0, signal: null });
    },
    signal(sig) {
      state.signals.push(sig);
      finish({ code: null, signal: sig });
    },
    close() {
      state.killed = true;
      finish({ code: null, signal: "SIGKILL" });
    },
  };
}

// A binary that cannot be started: the open rejects.
function unstartable(message: string): Child {
  const c = child();
  c.open = () => {
    throw new Error(message);
  };
  return c;
}

type World = {
  statuses: (string | undefined)[];
  logs: string[];
  spawned: (readonly string[])[];
  registered: { name: string; immediate?: boolean }[];
  registeredTools: { name: string; inputSchema?: unknown }[];
  sessionId: string;
};

// The engine beneath the plugin: each open takes the next of `children`,
// and the calls on its token go to it. The engine mints the plugin's token,
// so a stand-in tells the child by its argv (the latest opened with it).
function world(on: On, children: Child[], sessionId = SID): World {
  const w: World = { statuses: [], logs: [], spawned: [], registered: [], registeredTools: [], sessionId };
  const held = new Map<string, Child>();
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
  on("process.open", (_, e) => {
    w.spawned.push(e.argv);
    const c = children.shift();
    if (!c) throw new Error(`unexpected open: ${e.argv.join(" ")}`);
    c.open();
    held.set(e.argv.join(" "), c);
    return { value: { token: `child-${w.spawned.length}` as never, pid: 100 + w.spawned.length } };
  });
  const of = (e: { subject: { argv: readonly string[] } }): Child => {
    const c = held.get(e.subject.argv.join(" "));
    if (!c) throw new Error("unknown child");
    return c;
  };
  on("process.read", async (_, e) => ({ value: await of(e).read() }));
  on("process.end", (_, e) => {
    of(e).end();
    return { value: undefined };
  });
  on("process.signal", (_, e) => {
    of(e).signal(e.signal);
    return { value: undefined };
  });
  on("process.close", (_, e) => {
    of(e).close();
    return { value: undefined };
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
  expect(w.spawned).toEqual([["entire", "stream", "attach", "--end-on-stdin-eof", `claude:${SID}`]]);
  expect(w.statuses.at(-1)).toBe("● streaming");

  expect((await entire($, "stream")).text).toMatch(/Already streaming/);
  expect(w.spawned.length).toBe(1);
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(485eb122/);

  // Off stops the stream and leaves it open, to resume: SIGTERM, stdin kept.
  expect((await entire($, "stream off")).text).toMatch(/Stopped streaming/);
  expect(c.closed).toBe(true);
  expect(c.signals).toEqual(["SIGTERM"]);
  expect(c.inputEnded).toBe(false);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect((await entire($, "stream off")).text).toMatch(/not streaming/);
});

test("uses the configured entire binary", { options: { entireBinary: " /opt/entire/bin/entire " } }, async ($, on) => {
  const w = world(on, [child([liveLine("s1")])], "s1");
  mock.clock(on);

  await entire($, "stream");
  expect(w.spawned).toEqual([["/opt/entire/bin/entire", "stream", "attach", "--end-on-stdin-eof", "claude:s1"]]);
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
  ["a stream plugin without --end-on-stdin-eof", "parse stream attach flags: flag provided but not defined: -end-on-stdin-eof\n", /entire plugin upgrade stream/],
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
    // The session ended: its stream is closed (stdin's end), not left open.
    expect(c.closed).toBe(true);
    expect(c.inputEnded).toBe(true);
    expect(c.signals).toEqual([]);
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

test("closes the session when Claude Code exits, and ends a child that doesn't stop", async ($, on) => {
  const c = child([liveLine("s1")], undefined, true);
  const w = world(on, [c], "s1");
  const clock = mock.clock(on);

  await entire($, "stream");
  const ending = $.session.end({ reason: "prompt_input_exit", sessionId: "s1" } as never);
  await clock.settle();
  expect(c.inputEnded).toBe(true);
  expect(c.killed).toBe(false);
  // It should close within the settle and the final flush; past the wait,
  // the plugin ends it rather than leave it running.
  await clock.advance(20_000);
  await ending;
  expect(c.killed).toBe(true);
  expect(c.closed).toBe(true);
  expect(w.statuses.at(-1)).toBeUndefined();
});
