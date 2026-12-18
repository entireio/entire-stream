# Live stream implementation guidance

This repository streams live agent sessions to entire-api. It is production
code: the Claude, Pi, Factory AI Droid, Cursor, Codex and OpenCode live
streams.

- `cmd/entire-stream`: the `entire stream` external command (`entire stream
  claude`, `entire stream pi`, `entire stream droid`, `entire stream cursor`,
  `entire stream codex`, `entire stream opencode`, `entire stream
  <agent>:<id>` (a shortcut for the agent's resume), `entire stream attach
  [--detach | --console] [<agent>:<id>]` (follow an already-running session
  in this checkout without launching the agent, and with `--console` bridge
  `entire-api`'s `/api/v1` console host routes over stdin/stdout NDJSON for
  an external agent plugin), `entire stream list [--live]`, `entire stream
  agent-help`, `entire stream agent-guide`, `entire stream init-agents
  [--pi]`). It installs no hooks; the one agent extension, Pi's, is written
  only on `init-agents --pi`.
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
  agent), `internal/stream/console` (the private-pipe host bridge, ordered
  call queue and permission redaction described in
  [the bridge contract](docs/specs/console-bridge.md)),
  `internal/claude` (agent: finds and follows
  one session's transcript), `internal/pi` (agent: finds and follows a Pi
  session file), `internal/droid` (agent: finds and follows a Droid session
  file), `internal/cursor` (agent: finds and follows a Cursor CLI session's
  transcript), `internal/codex` (agent: finds and follows a Codex
  session's saved rollout files, and its subagents' rollouts as child
  sessions, through the CLI's response_item adapter), `internal/opencode` (agent: finds an
  OpenCode session and follows it through `opencode`'s exports into a
  redacted session log), `internal/sessionsource`
  (transcript), `internal/trigger` (when to look again: debounced file
  notifications and the end settle, for every agent package),
  `internal/livestream` (protocol), `internal/entireapi` (credentials),
  `internal/selfupdate` (temporary, for testers: a released build starts
  `entire plugin upgrade stream` in the background, at most hourly).
- `internal/agentguide`: the guide for coding agents (check live sessions
  before editing, and run `entire stream attach --detach` when asked by the
  user in chat) and `init-agents`' writing of it: `.entire/stream-guide.md`
  and its own block in the repo's `AGENTS.md` and `CLAUDE.md`, and with
  `--pi` a Pi extension (`.pi/extensions/entire-stream.ts`) that adds
  `/entire stream` / `off` / `status`, a confirmation-gated `entire_stream`
  tool (interactive `ctx.ui.select`, No first, fails closed without UI),
  locally confirmed `/entire console` with a read-only `/model` and local
  approval for web tool calls, and
  the pre-edit overlap check, on the user's command only. It is entire stream's own, apart from brain's and
  graph's guide.
- `internal/localfs`: rooted file helpers, with no live stream behaviour.
- `internal/stream/streamtest`: test support for `internal/stream`'s
  packages (fake agents and `entire` on `PATH`, an `httptest` ingest, log
  checks); only tests import it.
- `internal/agentcontract`: helpers for the agent contract tests (build tag
  `agentcontract`, `mise run test:agents`, nightly in CI), which check that
  the real agents still write their sessions where the agent packages look
  ([docs](docs/agent-contract-tests.md)). No live stream behaviour.
- `plugins/claude-code`: optional Claude Code plugin module (installed from `.claude-plugin/marketplace.json`, or `claude --plugin-dir plugins/claude-code`) adding `/entire console`, `/entire off`, `/entire status`, `/entire stream`, `/entire stream off`, `/entire stream status`, and a watch-only `stream` tool (`mcp__entire-stream__stream`, which always asks the user to confirm before starting or stopping) on top of `entire stream attach`. It does nothing until a command runs or the user confirms the tool prompt, and writes nothing to Claude's settings; the streaming pipeline stays in Go.
- `plugins/opencode`: optional OpenCode 1.x plugin (copied to `~/.config/opencode/plugins/entire-stream.ts` or `.opencode/plugins/entire-stream.ts`) adding `/entire stream`, `/entire stream off`, and `/entire stream status` on top of `entire stream attach opencode:<id>`. It does nothing until invoked and leaves the streaming pipeline in Go.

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
  `EditNaming.ToolPaths` the one for Codex's file changes, and
  `SubagentNaming.OnePerChild` the one for Codex's subagents; OpenCode's
  `files.edited` needed none). The earlier ACP
  prototype is in git history (up to `ef1e35c`) to
  copy from, never to restore as a dependency.

## Working rules

- Prefer a few concrete functions and files over frameworks, generic
  registries, or abstractions for hypothetical requirements. Add dependencies
  only when they simplify required work.
- Console is explicit opt-in for Claude and Pi through the shared
  `internal/stream/console` bridge. Keep agent settings untouched. Test
  disconnect, cancellation and final delivery for both adapters.
- Preserve the essential behaviour: passive observation (nothing prompts or
  controls the agent, nothing is written to its settings; the one exception
  is `entire stream init-agents`, which, run by the user, writes the agents'
  guide to the repo's instruction files, `AGENTS.md` and `CLAUDE.md`, never
  to an agent's settings, and with `--pi`, the user's explicit opt-in, Pi's
  project extension `.pi/extensions/entire-stream.ts`, which asks the user
  before Pi edits a file a teammate's live session edited and adds `/entire
  stream` / `off` / `status` plus the confirmation-gated `entire_stream`
  tool), session isolation,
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
