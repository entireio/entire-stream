# Session streaming implementation guidance

## Claude live stream to entire-api

The new path that streams Claude sessions to entire-api's live-session ingest
(`internal/livestream`, `internal/sessionsource`, `internal/claude`,
`internal/entireapi`) is **not** a PoC. Follow
[its spec](docs/specs/claude-live-stream.md): automatic resume, persisted stream
state and the tests it lists are in scope, and the PoC limits below (no durable
state, no automatic recovery, stop on a failed POST) do not apply to it. Keep its
package boundaries: dependencies point down only, agent-specific code stays in
the agent package, and nothing in it depends on the ACP prototype
(`internal/streamobserver`, `internal/acpdebug`).

## ACP prototype

The rest of these instructions apply to the session streaming PoC. This repository is a
monorepo; preserve unrelated projects and existing conventions.

## Goal

**Validate the feature idea with the smallest working end-to-end implementation.**
Success is an existing Claude/Codex session producing new content in the remote
ACP server's chat viewer, with understandable status and working stop controls.
Production readiness is not the goal.

Start with the [tasks](docs/specs/session-streaming-tasks.md),
[spec](docs/specs/session-streaming.md), and
[exploration findings](docs/specs/streaming-exploration-review.md).

## Keep it simple

- Reuse the existing server, viewer, Go module, and explored capture mechanics.
  Prefer a few concrete functions and files over frameworks, generic provider
  registries, or abstractions for hypothetical future requirements.
- Complete one provider-to-viewer path before polishing the TUI. Implement only
  what the current task and end-to-end demo need; park other ideas as follow-ups.
- Keep one foreground process per selected session, Claude transcript batches,
  Codex native events, server-side parsing, and a small status TUI.
- Use bounded memory and visible errors with manual restart. Do not add workers,
  services, durable queues, automatic recovery, receipt protocols, or live Claude
  previews. Keep local hook/stop plumbing narrow.
- Avoid unrelated refactors, new module layouts, production deployment systems,
  and release automation. Add dependencies only when they simplify required work.
- Preserve the essential behavior: new-only capture, session isolation, passive
  observation, prompt stop, and honest delivery status. Simplicity does not mean
  silently losing data or interfering with the original agent.
- Test the uncertain behavior and actual integration boundaries. Reuse fixtures
  and existing checks; avoid exhaustive matrices, speculative edge-case suites,
  and tests that merely mirror implementation.
- When a missing provider capability blocks the demo, report the evidence and
  propose the smallest adjustment. Do not hide it behind additional architecture.

For each task, report what works, how it was verified, and remaining limitations.
Stop when its PoC acceptance criteria are met; leave hardening for later.
