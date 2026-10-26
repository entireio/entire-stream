# Live stream implementation guidance

This repository streams live agent sessions to entire-api. It is production
code: the Claude, Pi and Codex live streams.

- `cmd/entire-stream`: the `entire stream` external command (`entire stream
  claude`, `entire stream pi`, `entire stream codex`, `entire stream attach
  claude:<id>|pi:<id>|codex:<id>`, `entire stream list`, `entire stream
  agent-help`). It installs no hooks.
- `tools/stream-replay`: developer tool, not shipped. It replays a
  transcript to entire-api and checks the server's snapshot (`--check`).
- `tools/codex-capture` (dev: records the Codex daemon's messages beside a
  real Codex session, for the Codex stream's design and fixtures).
- `tools/live-session-fake`: developer tool, not shipped. It plays scripted
  sessions (turn events, drops, subagents) to entire-api for the viewer,
  through `livestream`.
- `internal/streamcmd` (command), `internal/claude` (agent: finds and follows
  one session's transcript), `internal/pi` (agent: finds and follows a Pi
  session file; holds the temporary Pi adapter and a copy of the Pi JSONL
  types), `internal/codex` (agent: follows a Codex thread through Codex's
  app-server daemon and logs it as the stream's transcript;
  `internal/codex/codextest` is its fake daemon for tests),
  `internal/sessionsource` (transcript), `internal/livestream` (protocol),
  `internal/entireapi` (credentials).
- `internal/localfs`: rooted file helpers, with no live stream behaviour.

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
  `internal/pi` and `internal/codex`, and a `streamcmd` subcommand;
  `sessionsource` and `livestream` don't change. The earlier ACP prototype
  is in git history (up to `ef1e35c`) to copy from, never to restore as a
  dependency.

## Working rules

- Prefer a few concrete functions and files over frameworks, generic
  registries, or abstractions for hypothetical requirements. Add dependencies
  only when they simplify required work.
- Preserve the essential behaviour: passive observation (nothing prompts or
  controls the agent, nothing is written to its settings), session isolation,
  no lost or duplicated events, and honest delivery status.
- Test the uncertain behaviour and the real integration boundaries (fake
  `claude`, `pi`, `codex` and `entire` on `PATH`, `codextest`'s fake Codex
  daemon, an `httptest` model of entire-api, and runs against a local
  entire-api checked with `stream-replay --check`). Tests never run the
  real Codex or its daemon. Avoid tests that only mirror the implementation.
- Keep the spec in step with what is built, and file what is left as a
  follow-up with what, why and where.
- `mise run check` (gofmt, golangci-lint, `go mod tidy`, shellcheck, unit
  tests with `-race`) passes before every commit.

For each change, report what works, how it was verified, and what remains.
