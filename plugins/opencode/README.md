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
- `/entire stream status` — show whether this session is streaming (and its web link when available)
- `/entire stream off` — stop streaming (the session remains resumable)

Note: OpenCode 1.x's `command.execute.before` hook cannot end a slash command without running a model turn, so each `/entire` command shows a TUI toast and echoes the status message through one model turn (which also appears in the session transcript).

Streams are tracked per session ID. Each runs `entire stream attach --end-on-stdin-eof opencode:<id>` with its stdin held by the plugin:

- `/entire stream off` stops the stream and leaves it open, to pick up again: on POSIX the detached process group receives `SIGTERM` with a 7 s grace window before `SIGKILL`; on Windows the process tree is terminated via `taskkill /F /T /PID`.
- `session.deleted`, `server.instance.disposed`, `dispose()`, OpenCode exiting, and OpenCode dying (a termination signal, a crash, `SIGKILL`) close attach's stdin: attach closes the session's stream and exits. One still running 15 s after that is killed as above.

This needs an `entire-stream` newer than v0.3.0 (for `--end-on-stdin-eof`); with an older one, `/entire stream` says to run `entire plugin upgrade stream`.

## Tests

```sh
node --test plugins/opencode/entire-stream.test.mjs
```
