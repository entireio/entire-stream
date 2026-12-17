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
- `/entire stream status` — show whether this session is streaming (and its web link when available); it says starting until Entire has received the conversation so far
- `/entire stream off` — stop streaming (the session remains resumable)

Note: OpenCode 1.x's `command.execute.before` hook cannot end a slash command without running a model turn, so each `/entire` command shows a TUI toast and echoes the status message through one model turn (which also appears in the session transcript).

Streams are tracked per session ID and stopped automatically on `/entire stream off`, `session.deleted`, `server.instance.disposed`, `dispose()`, and host termination signals (`SIGTERM`, `SIGHUP`, `SIGINT`): on POSIX, the detached process group receives `SIGTERM` with a 7 s grace window before `SIGKILL`; on Windows, the process tree is terminated via `taskkill /F /T /PID`.

## Tests

```sh
node --test plugins/opencode/entire-stream.test.mjs
```
