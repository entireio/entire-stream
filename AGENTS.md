# Live stream implementation guidance

This repository streams live agent sessions to entire-api. It is production
code: the Claude, Pi, Factory AI Droid, Cursor, Codex and OpenCode live
streams.

- `cmd/entire-stream`: the `entire stream` external command (`entire stream
  claude`, `entire stream pi`, `entire stream droid`, `entire stream cursor`,
  `entire stream codex`, `entire stream opencode`, `entire stream
  <agent>:<id>` (a shortcut for the agent's resume), `entire stream list
  [--live]`, `entire stream agent-help`, `entire stream agent-guide`,
  `entire stream init-agents [--pi] [--claude] [--codex] [--opencode]`, and
  the hidden `entire stream check-edit`). It installs no hooks of its own
  accord: Pi's extension, Claude Code's `PreToolUse` and `PostToolUse`
  and Codex's `PreToolUse` hooks
  (project files) and OpenCode's plugin, which run the per-edit check, are
  written only on the user's `init-agents` flags.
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
  agent), `internal/claude` (agent: finds and follows
  one session's transcript), `internal/pi` (agent: finds and follows a Pi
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
  check before Pi's edits, and with `--claude`, `--codex`, `--opencode` the
  hooks and plugin that run `check-edit` before those agents' edits (and
  `check-edit`'s reading of the hook's input and its answer), on the
  user's command only. It is entire stream's own, apart from brain's and
  graph's guide.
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
  controls the agent, nothing is written to its settings; the one exception
  is `entire stream init-agents`, which, run by the user, writes the agents'
  guide to the repo's instruction files, `AGENTS.md` and `CLAUDE.md`, never
  to an agent's settings, and with `--pi`, the user's explicit opt-in, Pi's
  project extension `.pi/extensions/entire-stream.ts`, which asks the user
  before Pi edits a file a teammate's live session edited, and with
  `--claude`, `--codex` and `--opencode` the project's hooks and plugin
  that pause such an edit (`check-edit`: Claude Code in its terminal asks
  until an edit of the file ran; Codex, OpenCode and headless Claude Code
  pause once per file and session, then let the retry through); never the
  user's own settings, and never a hard block), session isolation,
  no lost or duplicated events, and honest delivery status.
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
