# Entire Stream — OpenCode Plugin

Adds `/entire stream`, `/entire stream off`, and `/entire stream status` to OpenCode so you can start or stop live streaming mid-session without launching OpenCode through `entire stream opencode`.

## Prerequisites

- OpenCode 1.x (this plugin uses the OpenCode 1.x plugin hook API; OpenCode 2.x's v2 plugin entry point is not yet supported)
- `entire` CLI (`>= v0.14.1`) and the `entire-stream` plugin (`entire stream attach`) on `PATH`

## Install

Copy `entire-stream.ts` into OpenCode's global plugins folder (all repositories) or a repository's `.opencode/plugins/` folder:

```sh
mkdir -p ~/.config/opencode/plugins
cp plugins/opencode/entire-stream.ts ~/.config/opencode/plugins/entire-stream.ts
```

## Usage

Inside an OpenCode session (after at least one message has been saved):

- `/entire stream` — start streaming the current session live to Entire (starting with the conversation so far; with built-in, repository, and user redaction rules applied)
- `/entire stream status` — show whether this session is streaming (and its web link when available); it says starting until the background stream has started (Entire's first acknowledgement can come a moment later, follow-up 173)
- `/entire stream off` — stop streaming (the session remains resumable)

Note: OpenCode 1.x's `command.execute.before` hook cannot end a slash command without running a model turn, so each `/entire` command shows a TUI toast and echoes the status message through one model turn (which also appears in the session transcript).

Streams are tracked per session ID, and every command is a one-shot `entire` run (no long-lived child process is held by the plugin):

- `/entire stream` runs `entire stream attach --detach --host-pid <OpenCode's pid> opencode:<id>`, which starts a background worker, prints the live link and exits. If it takes longer than 10 s, the command answers that the stream is still starting and a toast reports the outcome later.
- `/entire stream off` runs `entire stream stop opencode:<id>`: the stream stops and stays open, to pick up again.
- `session.deleted`, `server.instance.disposed` and `dispose()` start `entire stream stop --close opencode:<id>` and return without waiting for it: the session's stream is closed. A failure is shown as a toast when it comes, except on Windows, where closing another process's stream isn't supported (the stream closes when OpenCode exits instead). A `/entire stream` on a session whose close is still running waits for it.
- OpenCode quitting, crashing or being killed closes the stream by itself: the background worker watches OpenCode's process (`--host-pid`).
- An `entire` run that hangs is killed and reported as a failure: `attach --detach` after 90 s (it waits up to 60 s for its worker), `stream stop` after 30 s.

An off or a disposal while a start is still pending cancels it (and stops the stream if it started anyway).

This needs an `entire-stream` newer than v0.3.0 (for `attach --detach --host-pid` and `stream stop`); with an older one, `/entire stream` says to run `entire plugin upgrade stream`.

## Tests

```sh
node --test plugins/opencode/entire-stream.test.mjs
bun test ./plugins/opencode/entire-stream.test.mjs
```
