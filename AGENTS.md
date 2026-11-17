# Live stream implementation guidance

This repository streams live agent sessions to entire-api. It is production
code: the Claude, Pi, Factory AI Droid, Cursor and Codex live streams.

- `cmd/entire-stream`: the `entire stream` external command (`entire stream
  claude`, `entire stream pi`, `entire stream droid`, `entire stream cursor`,
  `entire stream codex`, `entire stream attach
  claude:<id>|pi:<id>|droid:<id>|cursor:<id>|codex:<id>`, `entire stream
  list [--live]`, `entire stream agent-help`). It installs no hooks
  (nothing is written to an agent's settings); `entire stream claude`
  passes Claude one heads-up hook for that run only, on its command line
  (below).
- `tools/stream-replay`: developer tool, not shipped. It replays a
  transcript to entire-api and checks the server's snapshot (`--check`).
- `tools/live-session-fake`: developer tool, not shipped. It plays scripted
  sessions (turn events, drops, subagents) to entire-api for the viewer,
  through `livestream`.
- `internal/stream` (the command: the cobra root, `attach` and `list`, which
  route a session to its agent's command), `internal/stream/claude`,
  `internal/stream/pi`, `internal/stream/droid`, `internal/stream/cursor`
  and `internal/stream/codex` (one agent's command each: its flags, the reading of its arguments, its
  run, attach and list), `internal/stream/agentrun` (what the agent commands
  share: checkout, state folder, launch, attach, status and logs; it knows no
  agent), `internal/claude` (agent: finds and follows
  one session's transcript), `internal/pi` (agent: finds and follows a Pi
  session file), `internal/droid` (agent: finds and follows a Droid session
  file), `internal/cursor` (agent: finds and follows a Cursor CLI session's
  transcript), `internal/codex` (agent: finds and follows a Codex
  session's saved rollout files), `internal/sessionsource`
  (transcript), `internal/trigger` (when to look again: debounced file
  notifications and the end settle, for every agent package),
  `internal/livestream` (protocol), `internal/entireapi` (credentials),
  `internal/selfupdate` (temporary, for testers: a released build starts
  `entire plugin upgrade stream` in the background, at most hourly).
- `internal/localfs`: rooted file helpers, with no live stream behaviour.
- `internal/stream/streamtest`: test support for `internal/stream`'s
  packages (fake agents and `entire` on `PATH`, an `httptest` ingest, log
  checks); only tests import it.
- `internal/agentcontract`: helpers for the agent contract tests (build tag
  `agentcontract`, `mise run test:agents`, nightly in CI), which check that
  the real agents still write their sessions where the agent packages look
  ([docs](docs/agent-contract-tests.md)). No live stream behaviour.

Follow [the spec](docs/specs/claude-stream.md),
[the architecture](docs/stream-architecture.md) and
[the follow-ups](docs/stream-followups.md). Automatic resume, persisted
stream state and the tests the spec lists are in scope.

## Boundaries

- Dependencies point down only, each layer imports only what its row in the
  architecture's table allows, and agent-specific code stays in its agent
  package. `internal/archtest` enforces the table and that every package of
  the module is classified (add a new one to its lists and here).
- A new agent (OpenCode) is a new agent package next to `internal/claude`,
  `internal/pi`, `internal/droid`, `internal/cursor` and `internal/codex`,
  and its command package, `internal/stream/<agent>`, next to the other
  agents' commands (on `agentrun`, never importing another agent's), added
  to the root's commands, `attach` and `list`; `sessionsource` and
  `livestream` don't change (an agent fills `sessionsource`'s generic hooks,
  `Transcript.Subagents` and `Transcript.Edits`; `Edits` and
  `sessionsource/6` were the one change for `files.edited`, and
  `EditNaming.ToolPaths` the one for Codex's file changes). The earlier ACP
  prototype is in git history (up to `ef1e35c`) to
  copy from, never to restore as a dependency.

## Working rules

- Prefer a few concrete functions and files over frameworks, generic
  registries, or abstractions for hypothetical requirements. Add dependencies
  only when they simplify required work.
- Preserve the essential behaviour: passive observation (nothing prompts or
  controls the agent, nothing is written to its settings), session isolation,
  no lost or duplicated events, and honest delivery status.
- The one exception to passive observation: on Linux and macOS (where the
  hook's socket can check its caller), `entire stream claude` passes
  Claude, for that run only and on its command line (`--settings`), a
  `UserPromptSubmit` and a `PostToolUse` hook whose note (another live
  session also edited a file this one edited) is added to the agent's
  context as information only. It never prompts, blocks or controls the
  agent, nothing is written to Claude's settings (an owner's `--settings`
  file is merged into a private copy for the run, removed at exit), the
  note is served on a per-session unix socket private to this user
  (`internal/stream/agentrun`'s `notesock.go`), and `--no-heads-up` turns
  it off.
- Test the uncertain behaviour and the real integration boundaries (fake
  `claude`, `pi`, `droid`, `cursor-agent`, `codex` and `entire` on `PATH`,
  an `httptest` model of entire-api, and runs against a local entire-api
  checked with `stream-replay --check`). Tests never run the real Codex.
  Avoid tests that only mirror the implementation.
- Keep the spec in step with what is built, and file what is left as a
  follow-up with what, why and where.
- `mise run check` (gofmt, golangci-lint, `go mod tidy`, shellcheck, unit
  tests with `-race`) passes before every commit.

For each change, report what works, how it was verified, and what remains.
