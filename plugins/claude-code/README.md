# Entire Stream — Claude Code Plugin

Adds `/entire stream`, `/entire console`, `/entire off`, and `/entire status` slash commands to Claude Code so you can start live streaming or interactive console control mid-session without launching Claude through `entire stream claude`.

## Prerequisites

- The `entire` CLI with the stream plugin (`entire plugin install stream`), new enough to have `entire stream attach`
- Claude Code with plugin module support

## Install

From the `entire-skills` marketplace (alongside `entire@entire-skills`):

```sh
claude plugin marketplace add entireio/skills
claude plugin install entire-stream@entire-skills
```

Or directly from this repository:

```
/plugin install entire-stream --marketplace entireio/entire-stream
```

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

- `/entire stream` — start streaming the current session live to Entire (`● streaming` appears in the status line). Teammates see the whole conversation so far, then each new message live (built-in secret redaction; repo redaction settings are not applied yet).
- `/entire console` — start live streaming plus interactive web control (`● console` appears in the status line) so you can send prompts, approve/deny tool prompts, Stop, or End from `entire.com` while keeping your native Claude TUI open.
- `/entire status` (`/entire stream status`, `/entire console status`) — show whether this session is streaming or in console mode
- `/entire off` (`/entire stream off`, `/entire console off`) — stop streaming or console mode (the session remains open and resumable)

`/entire stream` also works while Claude is mid-turn. If the stream takes more than a few seconds to start, the command returns and the stream keeps starting in the background; `/entire stream status` shows when it is live.

### Lifecycle

- Streaming and console mode are opt-in per session. `/entire stream` is passive (nothing prompts or controls Claude).
- The plugin spawns `entire stream attach claude:<session-id>` via `$.process.spawn` for `/entire stream`, and `entire stream attach --console claude:<session-id>` via `$.process.open` for `/entire console`, so Claude Code owns the child process and stops it on `/entire off`, session end, module reload, or exit.
- In console mode, `tool.check` delegates to Claude's own permission rules first (`await next(e)`) and only forwards to `entire.com` when Claude itself asks (`decision === "ask"`). If no answer arrives within 120 s (or the turn/session ends), it falls back to Claude's native prompt. Page `End` aborts any active turn and stops console mode while keeping your Claude TUI open.
- `/clear` and `/resume` stop streaming/console: each ends the session you opted in for. Run `/entire stream` or `/entire console` again on the new session.

## Validation & Tests

The module is TypeScript (`hooks/register.ts`), which Claude Code loads as is. Its tests run on Claude Code's own engine, with stand-ins for the `entire` child and the clock beneath the plugin. Neither command needs a login:

```sh
claude plugin validate --strict plugins/claude-code   # manifest, module, and a type check against this Claude Code build
claude plugin test plugins/claude-code                # hooks/*.test.ts
```

Once Claude Code has loaded the plugin from a checkout (`--plugin-dir` in an interactive session), it writes its API types to `.claude-plugin/types/` (git-ignored), and `tsconfig.json` points editors and `tsc -p plugins/claude-code` at them.
