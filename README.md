![entire-stream theme](docs/images/gh-repo-cover.png "entire-stream cover image")

# Entire Stream

Coding agents work out of sight. While one rewrites a module in your
teammate's terminal, nobody else can see what it is doing, which files it is
touching, or whether your own agent is about to edit the same ones. You find
out at review time, or at the merge conflict.

Entire Stream is a plugin for the [Entire CLI](https://github.com/entireio/cli)
that streams a coding agent's session to Entire while it runs, so your team
can watch it live on [entire.com](https://entire.com). Experimental: you and
your agents can also ask which live sessions are editing which files before
you start.

It only reads. Nothing prompts or controls the agent, nothing is written to
its settings, and no hooks are installed: you start your agent through
`entire stream` and use it as usual.

## Features

- Live sessions for Claude Code, Codex, OpenCode, Pi, Cursor CLI and Factory
  AI Droid, converted the same way Entire's checkpoints convert them.
- Claude Code subagents streamed as their own sessions, linked to the parent.
- The model in use.
- Experimental: the files the agent edits (Claude Code, Codex, OpenCode and
  Pi), sent as it edits them, and `entire stream list --live --touching`, the
  repository's live sessions, yours and your teammates', that edited the
  files changed in your working tree. Nothing has to be committed or pushed.
- Experimental: an agent guide (`entire stream init-agents`) that has your
  agents check for teammates' live sessions at the start of a task and before
  they edit, and stop to ask you when someone is already on it.
- Redaction on your machine before anything is sent, with Entire's checkpoint
  rules. If redaction fails, the stream stops rather than send the line.
- Interrupted streams resume from the last acknowledged event, with nothing
  lost or duplicated.

## Supported agents

| Agent | Command |
| --- | --- |
| Claude Code | `entire stream claude` |
| Codex | `entire stream codex` |
| OpenCode 1.x and 2.x | `entire stream opencode` |
| Pi | `entire stream pi` |
| Cursor CLI (`cursor-agent`) | `entire stream cursor` |
| Factory AI Droid | `entire stream droid` |

## Setup

### Install

You need Entire CLI 0.13.5 or later, logged in, and Git. The commands below are from the
[Entire CLI installation guide](https://docs.entire.com/installation), which
also covers Homebrew, Windows and other channels.

```sh
curl -fsSL https://entire.com/install.sh | bash
entire login
```

Then install the plugin from the plugin index and confirm its version:

```sh
entire plugin install stream
entire stream version
```

Builds exist for macOS, Linux and Windows on `amd64` and `arm64`.
`entire plugin upgrade stream` updates it, and a released build also starts
that upgrade in the background when it launches an agent, at most once an
hour. `entire plugin remove stream` uninstalls it.

<details>
<summary>Installing a release by hand</summary>

Download the archive for your platform from
[Releases](https://github.com/entireio/entire-stream/releases), check it
against `checksums.txt`, and install the binary as a local plugin. Keep the
folder: the plugin links to the binary there.

```sh
dir=~/.local/share/entire-stream
mkdir -p "$dir"
tar -xzf entire-stream_*_darwin_arm64.tar.gz -C "$dir" entire-stream
entire plugin install "$dir/entire-stream"
```

On Windows the asset is a `.zip` holding `entire-stream.exe`. A plugin
installed this way is updated by installing the next release the same way.

</details>

### Requirements for each repository

The repository must be onboarded to Entire (`entire repo view --json` shows
its `repoId`) and have a GitHub `origin` remote.

## Quick start

In your checkout:

```sh
entire stream claude                 # run Claude Code and stream the session; use it as usual
entire stream list                   # the sessions streamed from this checkout
entire stream list --live            # the repo's live sessions, yours and your teammates'
entire stream init-agents            # have your agents check live sessions before they edit
```

Quitting the agent closes the stream. Everything after `--` goes to the
agent: `entire stream claude -- --model opus`.

## Seeing who is working on what (experimental)

> [!NOTE]
> Sending edited files, `list --live --touching` and `init-agents` are
> experimental: their behaviour and output may change, and `--touching`
> needs the matching entire-api support.

Each successful edit through an agent's edit tools (Claude Code, Codex,
OpenCode and Pi) is sent as the paths it edited, so Entire knows which live
sessions edit which files.

```sh
entire stream list --live --touching             # live sessions that edited a file changed here
entire stream list --live --touching src/a.go    # those that edited src/a.go
```

### Activate it for your agents

Nothing tells you or your agent on its own. To have agents check, run this
once per repository:

```sh
entire stream init-agents
```

It writes:

- `.entire/stream-guide.md`: the guide for agents. Rerunning
  `init-agents` replaces it.
- `entire-stream.ownsession` in this clone's own git config (`.git/config`):
  lets agents stream their own session when you ask ("Streaming a session
  you already started"). Each clone opts in by itself, and only you can:
  run by an agent, `init-agents` doesn't set it. `--remove` takes it back.
- `AGENTS.md` and `CLAUDE.md`: a short block pointing to the guide, which
  Claude Code, Codex, OpenCode, Cursor, Droid and Pi read. Your text outside
  the block is kept.

Review the files and commit them so the guide applies to your team. Agents
then check at the start of a task and before editing a file, and stop to ask
you when a teammate is on the same thing. `--pi` also writes
`.pi/extensions/entire-stream.ts`, which makes Pi ask before it edits a file
a teammate's live session edited. `--remove` takes it all out.

Once the guide is in place, you can ask in plain language:

| Goal | Example prompt |
| --- | --- |
| Check before starting | Is anyone working on the retry policy right now? |
| Check a file | Is a teammate's live session editing `internal/queue/retry.go`? |
| Check your changes | Do any live sessions touch the files I've changed? |

## Commands

| Command | What it does |
| --- | --- |
| `entire stream <agent> [-- agent-args…]` | Runs the agent here and streams its session. |
| `entire stream <agent>:<session-id>` | Resumes a session `list` shows and streams it. |
| `entire stream list` | This checkout's streamed sessions, newest first, with whether each is still streaming and up to date. Needs no login. |
| `entire stream list --unstreamed` | This checkout's agent sessions that were never streamed (the ones you can resume and stream). |
| `entire stream list --live [--touching [paths…]] [--json]` | The repo's live sessions in Entire; with `--touching` (experimental), only those that edited the given files (or, with none given, the files changed in your working tree). |
| `entire stream agent-guide` | Experimental. Prints the guide for coding agents: check teammates' live sessions before editing. |
| `entire stream init-agents [--pi] [--remove]` | Experimental. Puts that guide in this repo's `AGENTS.md` and `CLAUDE.md` (`--pi`: and a Pi extension). |
| `entire stream version` | This build's version and commit. |

`entire stream <command> -h` shows each command's flags, and `entire stream
agent-help` (what `entire agent-help stream` shows) prints the agent guide
followed by every command's help. `--context NAME` (or
`ENTIRE_CONTEXT=NAME`) picks the `entire` login on the agent commands and
`list --live`.

### Resuming a session

```sh
entire stream claude:<id>                 # the same as: entire stream claude -- --resume <id>
entire stream codex:<id>                  # entire stream codex -- resume <id>
entire stream opencode:<id>               # entire stream opencode -- --session <id>
entire stream pi:<id>                     # entire stream pi -- --session <id>
entire stream cursor:<id>                 # entire stream cursor -- --resume <id>
entire stream droid:<id>                  # entire stream droid -- --resume <id>
```

To resume the most recent session instead, pass the agent's own option after
`--`: `--continue` for Claude Code, OpenCode, Pi and Cursor, `resume --last`
for Codex, `--resume --last` for Droid (`entire stream claude -- --continue`).

Session pickers and options that move the agent's session files are refused
before the agent starts. Each agent's details are in
[the spec](docs/specs/claude-stream.md#the-other-agents-commands).

### Streaming a session you already started

Started your agent without `entire stream`? In a clone where you've run
`entire stream init-agents` (that opts it in, in its own git config, which
no commit or clone carries), ask your agent to stream this session to Entire.
The agent runs `entire stream <agent>` and returns a five-minute approval link.
Open it in your signed-in browser to review the session and destination.
Approval shares the existing history and future messages. Declining or letting
the link expire sends no transcript. The stream closes when you quit the agent.
Local redaction applies as described below.

| Agent | How the session is found | Closed when |
| --- | --- | --- |
| Claude Code | The interactive terminal or local Claude Desktop Code worker on macOS must have a window record matching `CLAUDE_CODE_SESSION_ID` | the worker for that session exits |
| Codex | `CODEX_THREAD_ID`; terminal Codex or Codex Desktop on macOS (approve running outside the sandbox for network access) | the terminal window exits, or the desktop app releases the thread’s writer file |
| OpenCode 2 | `OPENCODE_SESSION_ID`; only a window you type into (not `opencode run`) | the OpenCode window exits |

In Claude Desktop, choose **This computer** and open the opted-in checkout. Ask to share the conversation at any point. If the approval link expires, ask again from that same session. Cloud sessions and unattended Claude runs do not provide the local interactive worker this command requires.

Codex Desktop identifies each open thread by its writer file, so two
conversations can share a checkout. Terminal Codex and OpenCode use the
window’s working directory. If two windows of the same agent share that
directory, quit one or resume the session explicitly. OpenCode 1
doesn't say which session runs a command (update OpenCode, or quit and
resume); Pi, Cursor, Droid and Windows aren't supported yet. A session
streamed this way can't receive messages from Entire later (stream doesn't
hold its terminal).

## What is sent and who sees it

- **The session's transcript**, redacted before it leaves your machine with
  Entire's built-in checkpoint rules (token shapes, high-entropy strings, URL
  passwords, connection strings, credential key=value). Your repository's own
  redaction settings in `.entire/settings.json` aren't applied yet. If
  redaction fails, the stream stops rather than send the line.
- **The model in use and, experimentally, the files edited** (above).
- **Who sees it**: people with write access to the repository see its live
  sessions; with read access you see only your own.

Nothing is sent for an agent you start without `entire stream`, unless you
ask it to stream its session (above).

## Troubleshooting

`entire stream` prints nothing while it streams. When the agent exits it
prints one line per session, then any problems and the log's path:

```
streamed claude:<id>: 120 events delivered in 5m12s; the stream is closed
```

- **Logs**: `.entire/tmp/logs/<agent>-<session-id>.log` in the checkout:
  the target, the live link, retries and refusals. Each run's part starts
  with the version that wrote it; include it when you report a problem.
- **Status**: `entire stream list` shows each session's `STREAMER`
  (`running (pid N)` or `stopped`), events sent and acknowledged, and
  whether the server lacks part of the transcript (`1.2 MiB out of date`).
- **Interrupted streams**: a crash, a SIGTERM or SIGHUP, or a second
  Ctrl-C after the agent quit leaves the stream open; resuming the session
  under `entire stream` picks up from the last acknowledged event. One
  Ctrl-C after the agent quit ends the session instead (for Codex, without
  the rest of a turn it still runs in the background; resuming the session
  streams it).
- **Environment**: Entire passes plugins only some variables. Agent homes and
  API keys set in your shell (`CODEX_HOME`, `CLAUDE_CONFIG_DIR`,
  `OPENAI_API_KEY`, …) need forwarding, for example
  `ENTIRE_PLUGIN_ENV='CODEX_*,OPENAI_API_KEY'`.
- **State**: everything is in `.entire/tmp/` (kept out of Git): `streams/`
  (each session's stream state), `logs/`, and redacted session logs for
  Codex and OpenCode.

## Limits

- Edits are seen only through the agents' edit tools. Shell commands
  (`sed -i`, `mv`, formatters) aren't, and Cursor and Droid sessions send
  no edited files yet.
- Switching sessions inside a running agent (`/clear`, `/resume`, `/new`,
  `/fork`) starts a session that isn't followed; quit and resume it under
  `entire stream`.
- Subagents are followed for Claude Code only.
- Codex streams each step once Codex saves it: no word-by-word text or live
  command output.
- The server caps a session at 32 MiB; past it the stream stops, and the
  checkpoint keeps the full record.

The full list is in [the spec](docs/specs/claude-stream.md#limits).

## Feedback

Please report problems in [GitHub Issues](https://github.com/entireio/entire-stream/issues).

## License

Entire Stream is distributed under the [MIT License](LICENSE).
