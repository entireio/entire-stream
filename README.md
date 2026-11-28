# entire-stream

`entire stream` streams a coding agent's session to Entire while it runs, so
your teammates can watch it live on entire.io. It only reads: nothing
prompts or controls the agent, nothing is written to its settings, and no
hooks are installed.

Supported agents:

| Agent | Command |
|---|---|
| Claude Code (subagents as linked child sessions) | `entire stream claude` |
| Codex | `entire stream codex` |
| OpenCode 1.x and 2.x | `entire stream opencode` |
| Pi | `entire stream pi` |
| Cursor CLI (`cursor-agent`) | `entire stream cursor` |
| Factory AI Droid | `entire stream droid` |

The live view is the agent's own transcript, converted as Entire's
checkpoints convert it, plus the model in use and, for Claude, Codex,
OpenCode and Pi, the files the agent edits.

## Install

You need the `entire` CLI, logged in (`entire login`), and the repository
onboarded to Entire (`entire repo view --json` shows its `repoId`). Only a
GitHub `origin` remote is resolved.

The repository is internal, so `entire plugin install stream` doesn't work
yet ([follow-up 20](docs/stream-followups.md)). Download a release with `gh`
(logged in with access to this repository) and install it as a local
plugin:

```sh
dir=~/.local/share/entire-stream   # keep it: the plugin links to the binary here
mkdir -p "$dir"
gh release download -R entireio/entire-stream -p 'entire-stream_*_darwin_arm64.tar.gz' -O - |
  tar -xz -C "$dir" entire-stream
entire plugin install "$dir/entire-stream"
entire stream version
```

Builds exist for `darwin_arm64`, `darwin_amd64`, `linux_arm64`,
`linux_amd64`, `windows_amd64` and `windows_arm64` (on Windows the asset is
a `.zip` holding `entire-stream.exe`). To update, run the `gh release
download … | tar …` line again; `entire plugin upgrade stream` doesn't work
for this kind of install. `entire plugin remove stream` uninstalls it.

## Quick start

In your checkout:

```sh
entire stream claude                 # run Claude and stream the session; use Claude as usual
entire stream list                   # the sessions streamed from this checkout
entire stream list --live            # the repo's live sessions, yours and your teammates'
entire stream init-agents            # have your agents check live sessions before they edit
```

Quitting the agent closes the stream.

## Commands

| Command | What it does |
|---|---|
| `entire stream <agent> [-- agent-args…]` | Runs the agent here and streams its session. Everything after `--` goes to the agent. |
| `entire stream <agent>:<session-id>` | Resumes a session `list` shows and streams it. |
| `entire stream list` | This checkout's streamed sessions, newest first, with whether each is still streaming and up to date. Needs no login. |
| `entire stream list --unstreamed` | This checkout's agent sessions that were never streamed (the ones you can resume and stream). |
| `entire stream list --live [--touching [paths…]] [--json]` | The repo's live sessions in Entire; with `--touching`, only those that edited the given files (or, with none given, the files changed in your working tree). |
| `entire stream agent-guide` | Prints the guide for coding agents: check teammates' live sessions before editing. |
| `entire stream init-agents [--pi] [--remove]` | Puts that guide in this repo's `AGENTS.md` and `CLAUDE.md` (`--pi`: and a Pi extension). |
| `entire stream version` | This build's version and commit. |

`entire stream <command> -h` shows each command's flags, and `entire
stream agent-help` (what `entire agent-help stream` shows) prints the agent
guide followed by every command's help. `--context NAME`
(or `ENTIRE_CONTEXT=NAME`) picks the `entire` login on the agent commands
and `list --live`.

Resuming, for each agent:

```sh
entire stream claude -- --resume <id>     # or --continue (claude:<id> is the same)
entire stream codex -- resume <id>        # or resume --last (codex:<id>)
entire stream opencode -- --session <id>  # or --continue (opencode:<id>)
entire stream pi -- --session <id>        # or --continue (pi:<id>)
entire stream cursor -- --resume <id>     # or --continue (cursor:<id>)
entire stream droid -- --resume <id>      # or --resume --last (droid:<id>)
```

The session pickers and options that move the agent's session files are
refused before the agent starts. A session started
without `entire stream` isn't streamed: quit it and resume it under
`entire stream`. Each agent's details are in
[the spec](docs/specs/claude-stream.md#the-other-agents-commands).

## Seeing who is working on what

Each successful edit through an agent's edit tools (Claude, Codex,
OpenCode and Pi) is sent as the paths it edited, so Entire knows which live
sessions edit which files. Nothing has to be committed or pushed.

```sh
entire stream list --live --touching             # live sessions that edited a file changed here
entire stream list --live --touching src/a.go    # those that edited src/a.go
```

Nothing tells you or your agent on its own. To have agents check, run
`entire stream init-agents` and commit the files it writes:
`.entire/stream-guide.md`, and a short block pointing to it in `AGENTS.md`
and `CLAUDE.md`, which Claude Code, Codex, OpenCode, Cursor, Droid and Pi
read. Agents then check at the start of a task and before editing a file,
and stop to ask you when a teammate is on the same thing. `--pi` also
writes `.pi/extensions/entire-stream.ts`, which makes Pi ask before it
edits a file a teammate's live session edited. `--remove` takes it all out.
Shell commands (`sed -i`, `mv`, formatters) aren't seen.

## What is sent and who sees it

- The session's transcript, redacted before it leaves your machine with
  Entire's built-in checkpoint rules (token shapes, high-entropy strings,
  URL passwords, connection strings, credential key=value). Your repo's own
  redaction settings in `.entire/settings.json` aren't applied yet
  ([follow-up 1](docs/stream-followups.md)). If redaction fails, the
  stream stops rather than send the line.
- The model in use and the files edited (above).
- Who sees it: people with write access to the repo see its live sessions;
  with read access you see only your own.

## Troubleshooting

`entire stream` prints nothing while it streams. When the agent exits it
prints one line per session, then any problems and the log's path:

```
streamed claude:<id>: 120 events delivered in 5m12s; the stream is closed
```

- **Logs**: `.entire/tmp/logs/<agent>-<session-id>.log` in the checkout:
  the target, the live link, retries and refusals. Each run's part starts
  with the version that wrote it; include it with feedback.
- **Status**: `entire stream list` shows each session's `STREAMER`
  (`running (pid N)` or `stopped`), events sent and acked, and whether
  the server lacks part of the transcript (`1.2 MiB out of date`).
- **Interrupted streams**: a crash or signal leaves the stream open;
  resuming the session under `entire stream` picks up from the last acked
  event, with nothing lost or duplicated.
- **Environment**: Entire passes plugins only some variables. Agent
  homes and API keys set in your shell (`CODEX_HOME`, `CLAUDE_CONFIG_DIR`,
  `OPENAI_API_KEY`, …) need forwarding, for example
  `ENTIRE_PLUGIN_ENV='CODEX_*,OPENAI_API_KEY'`.
- **State**: everything is in `.entire/tmp/` (kept out of git): `streams/`
  (each session's stream state), `logs/`, and redacted session logs for
  Codex and OpenCode.

Known limits (switching sessions inside a running agent, size caps,
subagents not yet followed for every agent, …) are listed in
[the spec](docs/specs/claude-stream.md#limits).

## Development

Tooling is pinned in `mise.toml`; `mise install` sets it up.

```sh
mise run build          # entire-stream and the tools into bin/
mise run test           # unit tests
mise run check          # gofmt, lint, go mod tidy, shellcheck, tests with -race (before every commit)
mise run test:agents    # agent contract tests against the real agents
mise run release:check  # a snapshot release into dist/, nothing published
```

To try a local build: `go build -o ./bin/entire-stream ./cmd/entire-stream
&& entire plugin install ./bin/entire-stream`. Set `ENTIRE_PLUGIN_DIR` to a
scratch folder first (and keep it set) to leave the installed one alone.
golangci-lint reports only issues since the merge base with `origin/main`;
run `git fetch origin main` if it complains the ref is missing.

Releasing: push a `v*` tag; `.github/workflows/release.yml` runs the tests
and goreleaser, which publishes the archives and `checksums.txt`.

More:

- [AGENTS.md](AGENTS.md): the packages and working rules.
- [The spec](docs/specs/claude-stream.md): what is built, including each
  agent's command, the environment, local runs against entire-api
  (`tools/stream-replay`, `tools/live-session-fake`) and the limits.
- [The architecture](docs/stream-architecture.md): the layers and each
  package's contract.
- [The follow-ups](docs/stream-followups.md): what is left.
- [Agent contract tests](docs/agent-contract-tests.md).
