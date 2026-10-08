# entire-stream

Monorepo for Entire session streaming projects over Agent Client Protocol.

The existing code on `origin/main` includes an ACP debug server, browser chat
viewer, and `acp-chat` harness. See their
[usage and tests](https://github.com/entireio/entire-stream/blob/301add415edfe7e8b8d48cdd8dbe3b522b58f317/README.md).
This design worktree starts from the earlier scaffold; the specifications
account for the code now merged into main.

The proposed PoC adds an installable `entire-stream` plugin under
`cmd/entire-stream`, with implementation under `internal/stream` in the existing
Go module. Its public interface is `entire session stream`.

The goal is to prove the full path: select an existing Claude Code or Codex
session, capture new content, send native records to a remote ACP server, and
render the parsed conversation. The proposed command stays running in the
foreground. Delivery is best effort and interruptions are visible.

- [PoC specification](docs/specs/session-streaming.md): scope, CLI/TUI, repository fit, alternatives, and demo criteria.
- [PoC ingestion agreement](docs/specs/acp-session-ingestion.md): the small payload agreement needed for server-side parsing.
- [Implementation tasks](docs/specs/session-streaming-tasks.md): ordered work, dependencies, and acceptance criteria for the PoC.
- [Exploration review](docs/specs/streaming-exploration-review.md): prototype evidence, reuse decisions, and remaining validation gaps.

These are draft specifications. The streaming plugin and native-record parsers
are not implemented yet.
