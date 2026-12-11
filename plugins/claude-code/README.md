# Entire Stream — Claude Code Plugin

Adds `/entire stream`, `/entire stream off`, and `/entire stream status` slash commands to Claude Code so you can start or stop live streaming mid-session without launching Claude through `entire stream claude`.

## Prerequisites

- `entire` CLI and the `entire-stream` plugin (`entire stream attach`) on `PATH`
- Claude Code with plugin module support (`claude --plugin-dir`)

## Usage

Load the plugin locally:

```sh
claude --plugin-dir /path/to/entire-stream/plugins/claude-code
```

Inside a Claude Code session (after at least one message has been written to the session transcript):

- `/entire stream` — start streaming the current session live to Entire and print the viewer URL (`● streaming` appears in the status line)
- `/entire stream status` — show the current streaming status and viewer URL
- `/entire stream off` — stop streaming (the session remains resumable)

### Lifecycle

- Streaming is opt-in per session and passive (nothing prompts or controls Claude).
- The plugin spawns `entire stream attach claude:<session-id>` via `$.process.spawn`, so Claude Code owns the child process and stops it automatically on `/entire stream off`, module reload, or exit.
- `/clear` stops streaming.
- `/resume` stops the previous session's stream and automatically attaches to the resumed session on its next turn.

## Validation & Tests

```sh
claude plugin validate plugins/claude-code
node --test plugins/claude-code/hooks/register.test.mjs
```
