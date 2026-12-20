// The actual Go bridge owns this process's pipes. Substitute only its spawn.
import assert from "node:assert/strict";
import childProcess from "node:child_process";
import { EventEmitter, once } from "node:events";
import { syncBuiltinESMExports } from "node:module";
import { PassThrough } from "node:stream";

const id = "session-plugin";
const input = new PassThrough();
input.pipe(process.stdout);
childProcess.spawn = (name, args, options) => {
  assert.equal(name, "entire");
  assert.deepEqual(args, ["stream", "attach", "--console", "opencode:" + id]);
  assert.equal(options.shell, false);
  return Object.assign(new EventEmitter(), {
    stdin: input, stdout: process.stdin, stderr: new PassThrough(), exitCode: null, signalCode: null,
  });
};
syncBuiltinESMExports();
const { fakeTerminal } = await import("../../../../plugins/opencode/fake-terminal.mjs");
const terminal = await fakeTerminal(process.cwd(), id);
terminal.dialog.replace = render => {
  const review = render();
  assert.equal(review.message, JSON.stringify("from web"));
  queueMicrotask(review.onConfirm);
};
const ended = once(input, "finish");
await terminal.toggle();
await ended;
assert.equal(terminal.calls.length, 1);
assert.equal(terminal.calls[0].sessionID, id);
assert.deepEqual(terminal.calls[0].parts, [{ type: "text", text: "from web" }]);
