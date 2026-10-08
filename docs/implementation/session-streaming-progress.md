# Session streaming PoC — progress

Tracks [the tasks](../specs/session-streaming-tasks.md). Branch
`cli-plugin-stream-session`; `origin/main` (`301add4`) merged in `42a2d04`.
Baseline before changes: `go test ./...` passed (all four packages).

| Task | Status | Commits |
| --- | --- | --- |
| T1 Codex observation gaps | done | T1/T2 commit |
| T2 Claude capture gaps | done | T1/T2 commit |
| T3 Foreground command + ACP path | not started | |
| T4 Codex → rendered chat | not started | |
| T5 Claude → rendered chat | not started | |
| T6 Stop controls + failures | not started | |
| T7 Picker + status TUI | not started | |
| T8 Local install + core CLI bridge | not started | |
| T9 Remote demo + runbook | not started | |

## T1 — Codex observation gaps: done

Versions: Codex CLI `codex-cli 0.160.1` (TUI), shared daemon app-server
`0.161.0` (managed package), socket `~/.codex/app-server-control/app-server-control.sock`.

Evidence: a real Codex TUI in a disposable git repo (tmux, private socket) was
the original client; `entire-stream probe-codex <thread>` (adapted from
streamlab scenario 07, `internal/stream/codexrpc.go`) was the second client.
Sanitized native captures: `testdata/stream/codex-attached.jsonl` (attached
idle: tool error, approved write, denied delete, text deltas, turn ends) and
`testdata/stream/codex-midturn.jsonl` (attached during a running command).

- **History excluded:** `thread/resume {threadId, excludeTurns: true}` with no
  overrides returns `thread.turns: []` and `thread.status` (`idle` or
  `active`). The TUI was unaffected.
- **In-progress turn:** attaching mid-turn returns `status.type: active`; the
  running turn's late `item/completed` and `turn/completed` still arrive. Only
  turns whose `turn/started` is seen after attachment are eligible; this drops
  them.
- **Coverage:** `turn/started`, `item/started|completed` (`userMessage`,
  `agentMessage` with `phase` commentary/final_answer, `commandExecution`
  with `status`/`exitCode`/`aggregatedOutput`), `item/agentMessage/delta`
  (per `itemId`), `thread/status/changed` (`activeFlags: waitingOnApproval`),
  `serverRequest/resolved`, `turn/completed` (`status` completed/interrupted).
- **Approvals stay with the original client:** `item/commandExecution/requestApproval`
  is broadcast to the observer as a server request (`id`, `itemId`, `command`,
  `reason`). The observer never answers; the TUI approved one and denied one.
  Denial → item `status: declined`, `turn/completed status: interrupted`.
- **Isolation:** the same connection receives other threads'
  `thread/status/changed` and unscoped `account/*`, `remoteControl/*`
  notifications. Requests and notifications must be filtered by `threadId`.
- **Detach:** `thread/unsubscribe` → `{"status":"unsubscribed"}` both mid-turn
  and idle; the TUI finished its turn and continued.
- **New thread:** `/new` loads a thread immediately, but `thread/resume` fails
  with `no rollout found for thread id … (code -32600)` until its first turn is
  saved; a bounded retry of that error then waits for the next turn.

Deviation/limitation: the TUI 0.160.1 refused to join daemon 0.161.0 ("requires
`api_key_model_discovery` disabled") and offered to restart the shared daemon
or run without it (unobservable). The daemon hosted the user's other live
sessions, so it was not restarted; the TUI was started with
`--enable api_key_model_discovery` to match. Source disconnection was not
forced live for the same reason; T4 covers it with a fake socket.

## T2 — Claude capture gaps: done

Version: Claude Code `2.1.294`. Hooks in a disposable project's
`.claude/settings.local.json`, capturing each payload with the transcript size
at hook time; Claude ran in tmux with a clean environment, manual permission
mode. Fixtures: `testdata/stream/claude-hooks.jsonl` (39 hook payloads) and
`testdata/stream/claude-transcript.jsonl` (52 user/assistant/system records).

- **Discovery:** every hook carries `session_id`, `transcript_path`, `cwd`.
  `SessionStart` fires before the transcript file exists.
- **Hook loading:** a hook added to settings mid-session fired on the next tool
  call; running sessions pick up setup without resume (2.1.294).
- **Turn identity:** `UserPromptSubmit` fires before its user record is
  written; both carry `prompt_id`/`promptId`. Assistant/tool records do not.
  Boundary: start at the transcript size at attach (skip a partial last line);
  open at the first `UserPromptSubmit`; forward from the user record with that
  `promptId`. A `Stop` with an older `prompt_id` is ignored.
- **Timing:** `Stop` fired before the final assistant record was complete;
  `PostToolBatch` (one per batch, `tool_calls` listed) fired before its tool
  records were written. The delayed read (300 ms) and settle (400 ms quiet, ≤3 s)
  at terminal hooks are required.
- **Denial/interrupt:** a manual "No", Esc at an approval prompt, and Esc during
  a tool fire **no** `PermissionDenied`, `PostToolUseFailure` or `Stop`. The
  transcript gets the rejected `tool_result`, `[Request interrupted by user for
  tool use]` and `system/turn_duration`. A `Notification` (`idle_prompt`) fires
  ~60 s later. Adjustment: add `Notification` as a read trigger.
- **Approvals:** `PermissionRequest` (tool name/input) and `Notification`
  (`permission_prompt`) fire; hooks return immediately and decide nothing.
- **Compaction:** appended to the same file; `SessionStart(source=compact)` +
  `PostCompact`, no `UserPromptSubmit`; `system/compact_boundary`,
  `isCompactSummary`, `isMeta` and `<command-…>` wrapper records.
- **Exit:** `SessionEnd(reason=prompt_input_exit)` after the final write.
- **Volume:** `attachment` records include prompt snapshots up to 122 KB. The
  plugin forwards only `user`, `assistant` and `system` records (not unrelated
  records, per the ingestion agreement).

Display previews (`MessageDisplay`) remain out of scope; text arrives per
tool batch or at turn end.
