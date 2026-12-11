# Entire Stream — OpenCode Plugin

Adds `/entire stream`, `/entire stream off`, and `/entire stream status` to OpenCode so you can start or stop live streaming mid-session without launching OpenCode through `entire stream opencode`.

## Prerequisites

- `entire` CLI and the `entire-stream` plugin (`entire stream attach`) on `PATH`

## Install

Copy `entire-stream.ts` into OpenCode's global plugins folder (all repositories) or a repository's `.opencode/plugins/` folder:

```sh
mkdir -p ~/.config/opencode/plugins
cp plugins/opencode/entire-stream.ts ~/.config/opencode/plugins/entire-stream.ts
```

## Usage

Inside an OpenCode session (after at least one message has been saved):

- `/entire stream` — start streaming the current session live to Entire (starting with the conversation so far; built-in secret redaction, repo redaction settings are not applied yet)
- `/entire stream status` — show whether this session is streaming (and its web link when available)
- `/entire stream off` — stop streaming (the session remains resumable)

Streams are tracked per session ID and stopped automatically (`SIGTERM`) on `/entire stream off`, `session.deleted`, `server.instance.disposed`, and plugin `dispose()`.

## Tests

```sh
node --test plugins/opencode/entire-stream.test.mjs
```
