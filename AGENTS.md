# Live stream implementation guidance

This repository streams live agent sessions to entire-api. It is production
code: the Claude, Pi, Factory AI Droid, Cursor, Codex and OpenCode live
streams.

- `cmd/entire-stream`: the `entire stream` external command (`entire stream
  claude`, `entire stream pi`, `entire stream droid`, `entire stream cursor`,
  `entire stream codex`, `entire stream opencode`, `entire stream claude
  --console` (Claude driven headless under a session host, a process of
  its own: `/detach` or Ctrl-D leaves it running, `entire stream
  claude:<id>` reattaches),
  `entire stream <agent>:<id>` (a shortcut for the agent's resume),
  `entire stream list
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
  share: checkout, state folder, launch, status and logs, and the console
  host, the console framework every agent's console runs on: the `Driver`
  interface, the session host and its process (the handshake, the
  per-user socket folder and its owner checks, the host registry for
  reattach, the watcher that stops the agent if the host dies, keep-awake
  while a turn runs), the host-client protocol, the terminal client and
  the failure catalogue; it knows no agent),
  `internal/claude` (agent: finds and follows
  one session's transcript, and the headless Claude driver for `--console`:
  stream-JSON on stdin and stdout), `internal/pi` (agent: finds and follows a Pi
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
  `files.edited` needed none). An agent's console is a driver on
  `agentrun`'s console host: its agent package starts the agent headless
  and reads its events, its command adapts that to `agentrun.Driver` and
  fills the agent's `ConsoleConfig` hooks; the host doesn't change. The earlier ACP
  prototype is in git history (up to `ef1e35c`) to
  copy from, never to restore as a dependency.

## Working rules

- Prefer a few concrete functions and files over frameworks, generic
  registries, or abstractions for hypothetical requirements. Add dependencies
  only when they simplify required work. The one framework is deliberate:
  `agentrun`'s console host, shared by every agent's console (Claude's
  now; Codex's, OpenCode's and Pi's are next, follow-ups 118, 132 and
  133). An agent supplies only its driver: the `Driver` interface (start
  the agent headless, report its events, write prompts, interrupts and
  permission answers, end it) and its `ConsoleConfig` hooks (`Follow`,
  `Failures`, `Refuse`, `SkipsPermissions`, `MinVersion`; `Historian`
  if it can tell a resumed session's conversation). Everything else (the
  host channel, permissions, the control log, the terminal, retries, the
  end, and detach: the host's own process, its socket and owner checks,
  the registry and reattach, the watcher, keep-awake) is the host's,
  written once; the agent's command only calls it (`IsHost`,
  `StartHost`, `FindHost`, `AttachHost`, `RunConsole`, `StartAgent`).
- Preserve the essential behaviour: passive observation (nothing prompts or
  controls the agent, nothing is written to its settings), session
  isolation, no lost or duplicated events, and honest delivery status.
  There are two exceptions to passive observation, both chosen by the
  user and neither touching an agent's settings:
  - `entire stream <agent> --console` (Claude's today) runs the agent
    headless under a session host and drives it: it writes prompts,
    permission answers and interrupts (Stop) to the agent, taken from the
    user's terminal and, owner-only, from the session's page. The host is
    a background process of the user's: it keeps running when the
    terminal detaches, until `/exit`, the page's end or SIGTERM, and stops
    the agent if it dies.
  - `entire stream init-agents` writes the agents' guide to the repo's
    instruction files, `AGENTS.md` and `CLAUDE.md`, and with `--pi`, the
    user's explicit opt-in, Pi's project extension
    `.pi/extensions/entire-stream.ts`, which asks the user before Pi edits
    a file a teammate's live session edited.
- Test the uncertain behaviour and the real integration boundaries (fake
  `claude` (the passive script, and the stream-JSON fake of
  `streamtest.ConsoleClaude`), `pi`, `droid`, `cursor-agent`, `codex`, `opencode` and `entire`
  on `PATH`, an `httptest` model of entire-api (`streamtest.NewIngest`, and
  `streamtest.NewConsole` for the console's host routes), and runs against a local
  entire-api checked with `stream-replay --check`). Tests never run the
  real Codex or OpenCode.
  Avoid tests that only mirror the implementation.
- Keep the spec in step with what is built, and file what is left as a
  follow-up with what, why and where.
- `mise run check` (gofmt, golangci-lint, `go mod tidy`, shellcheck, unit
  tests with `-race`) passes before every commit.

For each change, report what works, how it was verified, and what remains.

The console's session host is meant to outlive its terminal: `/exit`, the
page's **End session**, or SIGTERM to the host ends it. Tests stop every
host they start (`streamtest.LiveEnv`).
