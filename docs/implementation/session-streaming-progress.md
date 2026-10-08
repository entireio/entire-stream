# Session streaming PoC — progress

Tracks [the tasks](../specs/session-streaming-tasks.md). Branch
`cli-plugin-stream-session`; `origin/main` (`301add4`) merged in `42a2d04`.
Baseline before changes: `go test ./...` passed (all four packages).

| Task | Status | Commits |
| --- | --- | --- |
| T1 Codex observation gaps | done | T1/T2 commit |
| T2 Claude capture gaps | done | T1/T2 commit |
| T3 Foreground command + ACP path | done | T3 commit |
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

## T3 — Foreground command and ACP path: done

`cmd/entire-stream` runs one stream in the foreground (`<provider>:<id>`,
`--server`, `ENTIRE_STREAM_SERVER`; flag wins). `internal/stream/acp.go`:
initialize (h2c, HTTP/1.1 fallback, like the acp-chat mirror), required
`agentCapabilities._meta.entire.nativeStreamVersion: 1`, connection SSE,
`session/new` with `_meta.entire.stream` (result correlated on the
connection stream, independent of HTTP 202), session SSE, ordered record
POSTs from a bounded queue (4096 records / 64 MiB), bounded close
(`session/close` + DELETE, 2 s). No relay capability is advertised.

Server (`internal/acpdebug/native*.go`, small hooks in `server.go`,
`tracker.go`, `view.html`): capability, observation metadata in
`/debug/sessions` (`stream`), envelope validation before acceptance (404
unknown session, 400 not an observation session / bad version / kind not
valid for the provider / non-object payload / seq, 403 another connection,
413 over 4 MiB), provider parser dispatch, projected updates through the
existing tracker and viewer, read-only sessions (prompt/cancel/mode/config
requests refused before anything is recorded; viewer composer disabled with
the source ID shown), `/debug/transcript?session=` Entire-shaped sample.

Evidence:
- `go test -race ./...` passes. `internal/stream/acp_test.go`: handshake →
  observation session → native record parsed into `/debug/transcript`;
  wrong kind 400 and oversized record surface as errors; close leaves the
  session closed; missing capability and refused `session/new` are errors.
- `internal/acpdebug/native_test.go`: capability, the 403/400/404/413
  guards, read-only prompt refusal with nothing recorded.
- `scripts/with-server.sh scripts/smoke.sh`: new step 6b (capability,
  parse, 400/403, read-only) — PASS. `mise run test:interop` — PASS.

Deviations: kind `codex.serverRequest` added (approval requests are server
requests, not notifications; needed to show approval waits). `golangci-lint`
(adopted from entireio/cli, new-code-only) still reports ~190 stylistic
findings in the new code (blank-assigned `json.Unmarshal` errors, repeated
protocol strings, unwrapped stdlib errors, CLI `fmt.Print`); substantive ones
(error wrapping, capitalized errors, nil-error return) were fixed.
`mise run lint` therefore fails; left for hardening.
