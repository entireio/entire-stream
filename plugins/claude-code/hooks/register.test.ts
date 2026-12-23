// Runs under `claude plugin test plugins/claude-code`: the engine loads the
// plugin from this folder, and the hooks a test registers on `on` sit beneath
// it, standing for the engine (the `entire` commands, the clock, the status
// line).

import type { On, ProcessRunResult } from "claude-code";
import type { Engine } from "claude-code/testing";
import { expect, mock, test } from "claude-code/testing";

const SID = "485eb122-4480-4a41-be3d-4106003f5f18";
const HOST_PID = "4242";

// What `entire stream attach --detach` prints once a session's stream has
// started in the background (agentrun.DetachAttach).
function detached(id: string, pid = 777): Attach {
  return {
    exitCode: 0,
    stdout:
      `entire stream: live: session ${id} at https://api.example.test/api/v0/repos/r1/stream/sessions/${id}/events (Claude)\n` +
      `entire stream: streaming in the background (pid ${pid}); to stop: kill ${pid}\n`,
  };
}

// An attach that fails, printing stderr.
function failing(stderr: string, exitCode = 1): Attach {
  return { exitCode, stderr };
}

/** How a `stream attach` run ends: its result, a throw, or later (`hold`). */
type Attach = { exitCode: number; stdout?: string; stderr?: string } | { throws: string } | { hold: Promise<Attach> };

/** One that answers when the test says (`answer`). */
function later(): { attach: Attach; answer: (a: Attach) => void } {
  let answer!: (a: Attach) => void;
  const hold = new Promise<Attach>((resolve) => {
    answer = resolve;
  });
  return { attach: { hold }, answer };
}

type World = {
  statuses: (string | undefined)[];
  logs: string[];
  runs: (readonly string[])[];
  registered: { name: string; immediate?: boolean }[];
  registeredTools: { name: string; inputSchema?: unknown }[];
  sessionId: string;
  /** What each `stream stop` answers, in turn; exit 0 once they run out. */
  stops: Attach[];
  /** What `$.process.hookEnv()` answers. */
  hookEnv: Record<string, string>;
};

const ok = (r: { exitCode: number; stdout?: string; stderr?: string }): ProcessRunResult => ({
  exitCode: r.exitCode,
  stdout: r.stdout ?? "",
  stderr: r.stderr ?? "",
  isStdoutTruncated: false,
  isStderrTruncated: false,
});

// The engine beneath the plugin: each `stream attach` takes the next of
// `attaches`, each `stream stop` the next of `w.stops`.
function world(on: On, attaches: Attach[], sessionId = SID): World {
  const w: World = { statuses: [], logs: [], runs: [], registered: [], registeredTools: [], sessionId, stops: [], hookEnv: { CLAUDE_PID: HOST_PID } };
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
  on("process.hookEnv", () => ({ value: w.hookEnv }));
  on("process.run", async (_, e) => {
    w.runs.push(e.argv);
    let a: Attach | undefined = e.argv.includes("attach") ? attaches.shift() : (w.stops.shift() ?? { exitCode: 0 });
    if (!a) throw new Error(`unexpected run: ${e.argv.join(" ")}`);
    while ("hold" in a) a = await a.hold;
    if ("throws" in a) throw new Error(a.throws);
    return { value: ok(a) };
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

const attachArgv = (bin: string, id: string) => [bin, "stream", "attach", "--detach", "--host-pid", HOST_PID, `claude:${id}`];

test("registers /entire, starts streaming in the background, reports status, and stops it open", async ($, on) => {
  const w = world(on, [detached(SID)]);
  mock.clock(on);

  await $.session.start({ cwd: "/", surface: "terminal", isInteractive: true });
  expect(w.registered.map((r) => [r.name, r.immediate])).toEqual([["entire", true]]);
  expect(w.registeredTools.map((t) => t.name)).toEqual(["stream"]);

  const started = await entire($, "stream");
  expect(started.text).toMatch(/Streaming this session \(485eb122/);
  expect(started.text).toMatch(/conversation so far/);
  // The API's event URL is not a page for people: it is not shown.
  expect(started.text).not.toMatch(/api\/v0/);
  expect(w.runs).toEqual([attachArgv("entire", SID)]);
  expect(w.statuses.at(-1)).toBe("● streaming");

  expect((await entire($, "stream")).text).toMatch(/Already streaming/);
  expect(w.runs.length).toBe(1);
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(485eb122/);

  // Off stops the stream and leaves it open, to resume: `stream stop`, not --close.
  expect((await entire($, "stream off")).text).toMatch(/Stopped streaming/);
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", `claude:${SID}`]);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect((await entire($, "stream off")).text).toMatch(/not streaming/);
  expect(w.runs.length).toBe(2);
});

test("uses the configured entire binary", { options: { entireBinary: " /opt/entire/bin/entire " } }, async ($, on) => {
  const w = world(on, [detached("s1")], "s1");
  mock.clock(on);

  await entire($, "stream");
  expect(w.runs).toEqual([attachArgv("/opt/entire/bin/entire", "s1")]);
});

test("streams without --host-pid when Claude Code names no pid", async ($, on) => {
  // Then only `stream stop --close` at the session's end closes the stream.
  const w = world(on, [detached("s1")], "s1");
  w.hookEnv = {};
  mock.clock(on);

  expect((await entire($, "stream")).text).toMatch(/Streaming this session \(s1\)/);
  expect(w.runs).toEqual([["entire", "stream", "attach", "--detach", "claude:s1"]]);
});

test("explains a binary that cannot be started", async ($, on) => {
  // The kit skips a stand-in that throws, so the plugin reads the kit's own
  // refusal here, not this text: the point is how a rejected run reads.
  const w = world(on, [{ throws: "ENOENT: entire" }], "s1");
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
  ["a stream plugin without --host-pid", "parse stream attach flags: flag provided but not defined: -host-pid\n", /entire plugin upgrade stream/],
  ["a missing stream plugin", "Usage:\n  entire [flags]\n  entire [command]\n", /entire plugin install stream/],
  ["an entire CLI without redaction-config", "start the live stream: load redaction config: your entire CLI does not support 'entire redaction-config'; upgrade entire\n", /upgrade `entire` to v0\.14\.1/],
  ["a session another run streams", "entire stream: not streaming: session s1 is already being streamed by pid 42: stop that one first, or stream another session\n", /already being streamed by another run/],
];

for (const [name, stderr, want] of EXPLAINED) {
  test(`explains ${name}`, async ($, on) => {
    const w = world(on, [failing(stderr)], "s1");
    mock.clock(on);

    expect((await entire($, "stream")).text).toMatch(want);
    expect(w.statuses.at(-1)).toBeUndefined();
  });
}

test("shows only the end of other failures", async ($, on) => {
  const lines = Array.from({ length: 20 }, (_, i) => `line ${i}`).join("\n");
  world(on, [failing(lines + "\n", 2)], "s1");
  mock.clock(on);

  const res = await entire($, "stream");
  expect(res.text).toMatch(/Could not start streaming:\nline 15\n/);
  expect(res.text).not.toMatch(/line 14\n/);
});

test("refuses an empty or invalid session ID without running entire", async ($, on) => {
  const w = world(on, [], "");
  mock.clock(on);

  expect((await entire($, "stream")).text).toMatch(/Could not determine a valid Claude session ID/);
  w.sessionId = "../bad id";
  expect((await entire($, "stream")).text).toMatch(/Could not determine a valid Claude session ID/);
  expect(w.runs.length).toBe(0);
});

for (const reason of ["clear", "resume"] as const) {
  test(`closes the stream on /${reason} and does not stream the next session`, async ($, on) => {
    const w = world(on, [detached("s1")], "s1");
    const clock = mock.clock(on);

    await entire($, "stream");
    await end($, reason, "s1");
    await clock.settle();
    // The session the person opted in for ended: its stream is closed.
    expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "--close", "claude:s1"]);
    expect(w.statuses.at(-1)).toBeUndefined();
    expect(w.logs.some((m) => m.includes("Run `/entire stream` to stream this one"))).toBe(true);

    w.sessionId = "s2";
    expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
    expect(w.runs.filter((r) => r.includes("attach")).length).toBe(1);
  });
}

test("the session's end doesn't wait for the close", async ($, on) => {
  const w = world(on, [detached("s1")], "s1");
  const clock = mock.clock(on);
  const stop = later(); // a close that takes its time
  w.stops.push(stop.attach);

  await entire($, "stream");
  await $.session.end({ reason: "prompt_input_exit", sessionId: "s1" } as never);
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "--close", "claude:s1"]);
  stop.answer({ exitCode: 0 });
  await clock.settle();
});

test("ending a session that never streamed says nothing", async ($, on) => {
  const w = world(on, [], "s1");

  await end($, "clear", "s1");
  expect(w.logs).toEqual([]);
  expect(w.statuses).toEqual([]);
  expect(w.runs).toEqual([]);
});

test("keeps each session's stream apart", async ($, on) => {
  const w = world(on, [detached("s1"), detached("s2")], "s1");
  mock.clock(on);

  await entire($, "stream");
  w.sessionId = "s2";
  expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
  await entire($, "stream");
  expect(w.runs.length).toBe(2);

  await entire($, "stream off");
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "claude:s2"]);

  w.sessionId = "s1";
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(s1\)/);
});

test("cancels cleanly if /entire stream off runs while startup is still waiting", async ($, on) => {
  const start = later();
  const w = world(on, [start.attach], "s1");
  const clock = mock.clock(on);

  const starting = entire($, "stream");
  await clock.settle();
  expect(w.statuses.at(-1)).toBe("● streaming (starting)");

  // Off waits for the start, then stops what it started (left open), and
  // only then says it stopped.
  const off = entire($, "stream off");
  await clock.settle();
  expect(w.runs.length).toBe(1);
  start.answer(detached("s1"));
  expect((await off).text).toMatch(/Stopped streaming/);
  expect((await starting).text).toMatch(/cancelled/i);
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "claude:s1"]);
  expect(w.statuses.at(-1)).toBeUndefined();
  expect((await entire($, "stream status")).text).toMatch(/Not streaming/);
});

test("closes the stream when the session ends while the start still runs", async ($, on) => {
  const start = later();
  const w = world(on, [start.attach], "s1");
  const clock = mock.clock(on);

  const starting = entire($, "stream");
  await clock.settle();
  await end($, "clear", "s1");
  start.answer(detached("s1"));
  expect((await starting).text).toMatch(/cancelled/i);
  await clock.settle();
  // The session ended: what the start started is closed, not left open.
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "--close", "claude:s1"]);
});

test("off reports a stop that fails after a pending start", async ($, on) => {
  const start = later();
  const w = world(on, [start.attach], "s1");
  const clock = mock.clock(on);
  w.stops.push(failing("session claude:s1 is not being streamed in this checkout\n"));

  void entire($, "stream");
  await clock.settle();
  const off = entire($, "stream off");
  start.answer(detached("s1"));
  expect((await off).text).toMatch(/Could not stop streaming this session: .*not being streamed/);
});

test("a start waits for the session's close still running", async ($, on) => {
  const w = world(on, [detached("s1"), detached("s1")], "s1");
  const clock = mock.clock(on);
  const closing = later();
  w.stops.push(closing.attach);

  await entire($, "stream");
  await $.session.end({ reason: "resume", sessionId: "s1", resume: { id: "s1" } });
  // /resume came back to the same session, and it streams again at once:
  // the new attach waits for the old one's close.
  const again = entire($, "stream");
  await clock.settle();
  expect(w.runs.filter((r) => r.includes("attach")).length).toBe(1);
  closing.answer({ exitCode: 0 });
  expect((await again).text).toMatch(/Streaming this session \(s1\)/);
  expect(w.runs.map((r) => r[2])).toEqual(["attach", "stop", "attach"]);
});

test("returns after the start timeout and goes live in the background", async ($, on) => {
  const start = later();
  const w = world(on, [start.attach], "s1");
  const clock = mock.clock(on);

  const starting = entire($, "stream");
  await clock.advance(10_000);
  expect((await starting).text).toMatch(/Still starting/);
  expect((await entire($, "stream status")).text).toMatch(/Starting to stream/);
  expect((await entire($, "stream")).text).toMatch(/Already starting/);
  expect(w.runs.length).toBe(1);

  start.answer(detached("s1"));
  await clock.settle();
  expect(w.statuses.at(-1)).toBe("● streaming");
  expect((await entire($, "stream status")).text).toMatch(/Streaming this session \(s1\)/);
});

test("says so when off cannot stop the stream", async ($, on) => {
  const w = world(on, [detached("s1")], "s1");
  mock.clock(on);
  w.stops.push(failing("session s1 is not being streamed in this checkout\n"));

  await entire($, "stream");
  const res = await entire($, "stream off");
  expect(res.text).toMatch(/not being streamed/);
  expect(w.statuses.at(-1)).toBeUndefined();
});

test("answers unknown arguments with usage", async ($, on) => {
  const w = world(on, [], "s1");

  expect((await entire($, "bogus")).text).toMatch(/^Usage: /);
  expect(w.runs.length).toBe(0);
});

test("stream tool starts, reports status, and stops in-process", async ($, on) => {
  const w = world(on, [detached("s1")], "s1");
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
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "claude:s1"]);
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
  expect(w.runs.filter((r) => r.includes("attach")).length).toBe(1);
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
  const w = world(on, [detached("s1")], "s1");
  mock.clock(on);

  await entire($, "stream");
  const statusRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_shared_1", action: "status" } as never);
  expect(statusRes.result).toMatch(/Streaming this session \(s1\)/);

  const stopRes = await $.tool.run({ tool: "mcp__entire-stream__stream", tool_use_id: "tu_shared_2", action: "stop" } as never);
  expect(stopRes.result).toMatch(/Stopped streaming/);
  expect(w.runs.at(-1)).toEqual(["entire", "stream", "stop", "claude:s1"]);
  expect(w.statuses.at(-1)).toBeUndefined();
});

test("stream tool handles idle status/stop, invalid session ID, and start failures", async ($, on) => {
  const w = world(on, [failing("the Claude session to attach: claude: no such Claude session s1\n")], "s1");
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
  expect(w.runs.length).toBe(1);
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

