# Live stream implementation guidance

This repository streams live agent sessions to entire-api. It is production
code: the Claude, Pi, Factory AI Droid, Cursor, Codex and OpenCode live
streams.

- `cmd/entire-stream`: the `entire stream` external command (`entire stream
  claude`, `entire stream pi`, `entire stream droid`, `entire stream cursor`,
  `entire stream codex`, `entire stream opencode`, `entire stream
  <agent>:<id>` (a shortcut for the agent's resume), `entire stream list
  [--live]`, `entire stream agent-help`, `entire stream agent-guide`,
  `entire stream init-agents [--pi]`). It installs no hooks; the one agent
  extension, Pi's, is written only on `init-agents --pi`.
- `tools/stream-replay`: developer tool, not shipped. It replays a
  transcript to entire-api and checks the server's snapshot (`--check`).
- `tools/live-session-fake`: developer tool, not shipped. It plays scripted
  sessions (turn events, drops, subagents) to entire-api for the viewer,
  through `livestream`.
- `internal/stream` (the command: the cobra root and `list`, which gathers
  every agent's sessions), `internal/stream/claude`,
  `internal/stream/pi`, `internal/stream/droid`, `internal/stream/cursor`,
  `internal/stream/codex` and `internal/stream/opencode` (one agent's
  command each: its flags, the reading of its arguments, its run and
  list), `internal/stream/agentrun` (what the agent commands
  share: checkout, state folder, launch, status and logs; it knows no
  agent), `internal/stream/console` (`--console`: the agent headless
  under a session host, driven through the `Driver` its agent's command
  implements; it knows no agent), `internal/claude` (agent: finds and
  follows one session's transcript, and runs Claude headless for the
  console), `internal/pi` (agent: finds and follows a Pi
  session file), `internal/droid` (agent: finds and follows a Droid session
  file), `internal/cursor` (agent: finds and follows a Cursor CLI session's
  transcript), `internal/codex` (agent: finds and follows a Codex
  session's saved rollout files), `internal/opencode` (agent: finds an
  OpenCode session and follows it through `opencode`'s exports into a
  redacted session log), `internal/sessionsource`
  (transcript), `internal/trigger` (when to look again: debounced file
  notifications and the end settle, for every agent package),
  `internal/livestream` (protocol), `internal/entireapi` (credentials),
  `internal/selfupdate` (temporary, for testers: a released build starts
  `entire plugin upgrade stream` in the background, at most hourly).
- `internal/agentguide`: the guide for coding agents (check live sessions
  before editing) and `init-agents`' writing of it: `.entire/stream-guide.md`
  and its own block in the repo's `AGENTS.md` and `CLAUDE.md`, and with
  `--pi` a Pi extension (`.pi/extensions/entire-stream.ts`) that runs the
  check before Pi's edits, on the user's command only. It is entire stream's own, apart from brain's and
  graph's guide.
- `internal/localfs`: rooted file helpers, with no live stream behaviour.
- `internal/stream/streamtest`: test support for `internal/stream`'s
  packages (fake agents and `entire` on `PATH`, an `httptest` ingest, log
  checks, the console's `httptest` model of entire-api replaying entire-api's
  wire fixtures, and Go fakes of `claude` and `entire`); only tests import it.
- `internal/stream/e2e`: end-to-end tests that build `entire stream` and run
  it as a person would, with the fakes on `PATH` and the model of
  entire-api (Linux and macOS CI; Windows with the console's Windows
  support). No code of its own.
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
- `internal/stream/console` is not an agent's command: it is the console
  (`--console`), which knows no agent and which an agent's command may
  build on by implementing its `Driver`. Today only Claude's command
  (`internal/stream/claude`) imports it, for `--console`; that import is in
  the architecture's table (the agent commands' row) and `internal/archtest`
  enforces it. An agent's command still never imports another agent's.
- A new agent is a new agent package next to `internal/claude`,
  `internal/pi`, `internal/droid`, `internal/cursor`, `internal/codex` and
  `internal/opencode`, and its command package, `internal/stream/<agent>`,
  next to the other
  agents' commands (on `agentrun`, never importing another agent's), added
  to the root's commands and `list`; `sessionsource` and
  `livestream` don't change (an agent fills `sessionsource`'s generic hooks,
  `Transcript.Subagents` and `Transcript.Edits`; `Edits` and
  `sessionsource/6` were the one change for `files.edited`, and
  `EditNaming.ToolPaths` the one for Codex's file changes; OpenCode's
  `files.edited` needed none). The earlier ACP
  prototype is in git history (up to `ef1e35c`) to
  copy from, never to restore as a dependency.

## Working rules

- Prefer a few concrete functions and files over frameworks, generic
  registries, or abstractions for hypothetical requirements. Add dependencies
  only when they simplify required work.
- Preserve the essential behaviour: passive observation (nothing prompts or
  controls the agent but the console, below; nothing is written to its
  settings; the one exception to that is `entire stream init-agents`,
  which, run by the user, writes the agents' guide to the repo's
  instruction files, `AGENTS.md` and `CLAUDE.md`, never
  to an agent's settings, and with `--pi`, the user's explicit opt-in, Pi's
  project extension `.pi/extensions/entire-stream.ts`, which asks the user
  before Pi edits a file a teammate's live session edited), session isolation,
  no lost or duplicated events, and honest delivery status.
- The console (`entire stream claude --console`, `internal/stream/console`)
  is the one exception to passive observation: run by the user, it runs the
  agent headless under a session host and drives it through the `Driver`
  its agent's command implements (prompts, permission answers,
  interrupts) and takes the session page's commands through entire-api
  (web control): Stop and Allow/Deny while the agent runs in a mode that
  asks, End in watch-only too. It writes nothing to the agent's settings
  and never adds a permission rule ("always allow"); the agent's own
  permission mode decides what it asks. Everything else stays passive.
- Test the uncertain behaviour and the real integration boundaries (fake
  `claude`, `pi`, `droid`, `cursor-agent`, `codex`, `opencode` and `entire`
  on `PATH`, an `httptest` model of entire-api, and runs against a local
  entire-api checked with `stream-replay --check`). Tests never run the
  real Codex or OpenCode.
  Avoid tests that only mirror the implementation.
- Keep the spec in step with what is built, and file what is left as a
  follow-up with what, why and where.
- `mise run check` (gofmt, golangci-lint, `go mod tidy`, shellcheck, unit
  tests with `-race`) passes before every commit.

For each change, report what works, how it was verified, and what remains.
