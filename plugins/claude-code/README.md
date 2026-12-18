# Entire Stream — Claude Code Plugin

Adds `/entire stream`, `/entire stream off`, and `/entire stream status` slash commands to Claude Code so you can start or stop live streaming mid-session without launching Claude through `entire stream claude`.

## Prerequisites

- The `entire` CLI with the stream plugin (`entire plugin install stream`), newer than v0.3.0 (for `entire stream attach --host-pid` and `entire stream stop`)
- Claude Code with plugin module support

## Install

```
/plugin install entire-stream --marketplace entireio/entire-stream
```

Or from a shell:

```sh
claude plugin marketplace add entireio/entire-stream
claude plugin install entire-stream@entire-stream
```

For development, load it from a checkout instead:

```sh
claude --plugin-dir /path/to/entire-stream/plugins/claude-code
```

If Claude Code cannot find `entire` on its `PATH` (common in the desktop app), set the plugin's **Entire binary** option in `/config` to the full path of `entire`.

## Usage

Inside a Claude Code session (after at least one message has been written to the session transcript):

- `/entire stream` — start streaming the current session live to Entire (`● streaming (starting)` appears in the status line, then `● streaming` once the background stream has started; Entire's first acknowledgement can come a moment later, follow-up 173). Teammates see the whole conversation so far, then each new message live (with built-in, repository, and user redaction rules applied).
- `/entire stream status` — show whether this session is streaming
- `/entire stream off` — stop streaming (the session remains resumable)

The plugin also registers a passive, watch-only `stream` tool (`mcp__entire-stream__stream`, actions `start`, `stop`, `status`) so you can ask Claude in natural language (e.g. "stream this session to Entire"). `start` and `stop` always prompt you for explicit confirmation via `tool.check` before running, so untrusted file or tool output cannot start streaming silently.

`/entire stream` also works while Claude is mid-turn. If the stream takes more than a few seconds to start, the command returns and the stream keeps starting in the background; `/entire stream status` shows when it is live.

### Lifecycle

- Streaming is opt-in per session and passive (nothing prompts or controls Claude).
- `/entire stream` runs `entire stream attach --detach --host-pid <Claude Code's pid> claude:<session-id>`: it starts the stream in the background, prints its live link and returns.
- `/entire stream off` (or the tool's `stop`) runs `entire stream stop claude:<session-id>`: the stream stops and stays open, and `/entire stream` picks it up from the last acknowledged event.
- The session's end runs `entire stream stop --close claude:<session-id>`, without waiting for it: the session's stream is closed. `/clear` and `/resume` end the session you opted in for: run `/entire stream` again to stream the new one.
- Claude Code quitting, crashing or being killed closes the stream too: the background attach watches Claude Code's process and closes the session's stream once it is gone (it stops, left open, if the close takes over 15 s). On Windows, `/clear` and `/resume` leave the stream open (there is no way to send a Ctrl-C to another process); Claude Code's exit still closes it.
- The plugin doesn't hear when a background stream stops by itself: `entire stream list` shows its streamer.
- This needs an `entire-stream` newer than v0.3.0 (for `--host-pid` and `entire stream stop`); with an older one, `/entire stream` says to run `entire plugin upgrade stream`.

## Validation & Tests

The module is TypeScript (`hooks/register.ts`), which Claude Code loads as is. Its tests run on Claude Code's own engine, with stand-ins for the `entire` child and the clock beneath the plugin. Neither command needs a login:

```sh
claude plugin validate --strict plugins/claude-code   # manifest, module, and a type check against this Claude Code build
claude plugin test plugins/claude-code                # hooks/*.test.ts
```

Once Claude Code has loaded the plugin from a checkout (`--plugin-dir` in an interactive session), it writes its API types to `.claude-plugin/types/` (git-ignored), and `tsconfig.json` points editors and `tsc -p plugins/claude-code` at them.
