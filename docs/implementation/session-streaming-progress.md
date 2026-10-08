# Session streaming PoC — progress

Tracks [the tasks](../specs/session-streaming-tasks.md). Branch
`cli-plugin-stream-session`; `origin/main` (`301add4`) merged in `42a2d04`.
Baseline before changes: `go test ./...` passed (all four packages).

| Task | Status | Commits |
| --- | --- | --- |
| T1 Codex observation gaps | done | T1/T2 commit |
| T2 Claude capture gaps | done | T1/T2 commit |
| T3 Foreground command + ACP path | done | T3 commit |
| T4 Codex → rendered chat | done (local server; remote in T9) | T4/T5 commit, T8 commit |
| T5 Claude → rendered chat | done | T4/T5 commit |
| T6 Stop controls + failures | done (Codex offline stop via fake daemon only) | T6 commit |
| T7 Picker + status TUI | done | T7 commit |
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

## T4 — Codex → rendered chat: done

Live run (local debug server on 127.0.0.1:18787; remote run is T9): real
Codex TUI on a brand-new thread, `entire-stream codex:<thread> --plain`.
Observed in order: attach wait (`no rollout found`) → the thread's first turn
started → attached mid-turn, shown as excluded → next turns streamed.

Rendered evidence (headless Chrome over CDP, viewer's own JS; DOM text and
`docs/implementation/evidence/t4-codex-local-viewer.png`): the excluded first
prompt is absent; prompt, commentary and final answer each once; `go test`
✗ failed, approved write ✓ completed, denied `rm` ✗ failed; turn ends
`end_turn` and `cancelled`; header names the source thread (read-only);
composer disabled. The TUI approved and denied with the observer attached.
`/debug/transcript` returned the matching Entire-shaped sample. Cross-terminal
`stop` took 0.26 s: `detached (unsubscribed)`, 86 records sent, 0 failed.

Fixes found live: approval lines stayed "waiting…" because
`serverRequest/resolved` has no `turnId` and the client filter dropped it; it
is now forwarded once streaming started (covered by
`TestCodexFilterSessionIsolation`).

Tests: `TestCodexFixtureProjection` (server: 6 prompts, answers once, tools
correlated, turn ends, approvals pending→resolved), `TestCodexFilter*`
(mid-turn fixture: running turn's late records excluded; other threads and
unscoped notifications dropped), fake-daemon tests for visible disconnect,
cancelable attach wait, unsubscribe on stop, no response ever sent.

**Was blocked, resolved:** at 15:18 the daemon's hourly updater re-selected its package and
the shared daemon (pid since 2026-10-07) began answering every client's
`turn/start` and `thread/resume` with `Server is draining; retry after
reconnecting` — the original TUI included, so not caused by the observer. It
appears to wait for the user's other sessions (three waiting for approval)
to go idle. Restarting it would interrupt them, and was left alone. It restarted itself at 15:49
(new PID).

Re-check after the fix (through `entire session stream`, status screen):
the screen showed `waiting for approval` from the native flag while the TUI
asked; after approving in the TUI the viewer rendered `? permission: run
curl … → resolved by the Codex client`, both native command items (sandboxed
attempt, escalated rerun), the answer once and `end_turn`
(`docs/implementation/evidence/t4-codex-approval-recheck.png`). `[s]` →
`detached (unsubscribed)`; the TUI then answered a new prompt normally.
Note: after the daemon restart the TUI resumed the thread without the
`-s read-only` flag, so the approval was triggered with a network command.

## T5 — Claude → rendered chat: done

`entire-stream setup claude [--settings PATH] [--remove]` merges ten hook
entries (`<installed exe> hook claude`) into the settings file, idempotently,
keeping other settings/hooks (backup `<file>.entire-stream.bak`). The hook
command records the session for discovery
(`/tmp/entire-stream-<uid>/claude/<id>.json`, removed at `SessionEnd`) and
hands the JSON to the stream's socket with a 500 ms bound; it never prints or
does network I/O. The stream reads complete new transcript lines from an
in-memory offset (300 ms delayed read; 400 ms/≤3 s settle before terminal
hooks), forwards `user`/`assistant`/`system` records from the next prompt's
record and lifecycle hooks after it; `--transcript` with identity check for
pre-setup sessions.

Live run: resumed the T2 session (non-empty transcript, history before
attach), hooks installed in its project settings. Rendered evidence
(`docs/implementation/evidence/t5-claude-local-viewer.png`): earlier history
absent; prompt; approvals shown and resolved; `go test` ✗ failed; write ✓
completed; answer once; `waiting for input (end_turn)`; a manually denied
`rm` ✗ failed with "interrupted by the user" and `waiting for input
(cancelled)`. As T2 predicted, the denial's records arrived with the
`idle_prompt` notification ~65 s later (no hook fires on denial).

Tests: `TestTranscriptNextTurnBoundary` (partial line at attach, late writes
of the running turn, interleaved old records, partial line kept),
truncation/replacement errors, hook promptness with a stale socket (<600 ms)
and discovery cleanup, hook routing/duplicate refusal/stop isolation, setup
twice + removal keeps others, `TestClaudeFixtureProjection` (no history,
compact summary or command wrappers rendered; answers once; tool results;
interrupt/compaction/session-end notices).

Limitations: Claude text appears per tool batch / turn end (agreed); a
denied or interrupted turn completes in the viewer only at `idle_prompt`
(~60 s) or the next prompt; a permission line appears before its tool call
(the hook precedes the transcript record); setup rewrites the settings file
with sorted keys.

## T6 — Stop controls and failure behavior: done

Per-stream Unix socket in `/tmp/entire-stream-<uid>/` (0700, owner checked)
named after the session reference; it is the registry entry. A live socket
refuses a duplicate stream; a dead one is stale and replaced or removed.
`stop <ref>` asks that socket only. Ctrl-C, `stop`, source errors, ACP stream
loss, upload failure and queue overflow share one shutdown: capture stops
first, unsent records are discarded and counted, the remote close is
best-effort within one 2 s bound, and Codex unsubscribes within 2 s.

Live (Claude stream, local server):
- Server killed mid-stream → `ACP connection stream ended: unexpected EOF`,
  `ERROR / INCOMPLETE`, exit 1; Claude answered the next prompt normally.
- Server hung (SIGSTOP) → Claude unaffected; `stop` exited in 2.1 s (4.1 s
  before closing used one shared bound); the in-flight upload was reported
  `UNKNOWN … delivery unknown`, 5 queued records `DROPPED … discarded at stop`.
- SIGKILLed stream → `stop` reports `no running stream` and removes the
  stale socket; a restart gets a new remote ID and a new next-turn boundary.
- Codex: cross-terminal stop 0.26 s with unsubscribe (T4).

Tests: `TestQueueOverflowFailsTheStream` (bounded, fails, no growth after),
`TestAmbiguousUploadIsDeliveryUnknownAndNotRetried` (one POST, UNKNOWN, no
retry), `TestHookReachesTheStreamAndStopIsIsolated` (duplicate refusal, stop
of one session leaves another), Codex fake-daemon stop/attach tests.

Limitation: stopping a Codex stream while the daemon is unreachable was only
exercised against the fake daemon (the shared daemon was not taken down).

## T7 — Picker and status screen: done

`entire-stream` without a session lists Codex threads loaded in the daemon
and Claude sessions seen by the hooks (provider, full ID, observed state,
age, title, cwd; one choice per run). Direct selection opens the same
screen. The screen (x/term raw mode, ANSI redraw every 500 ms, no framework)
shows provider and version, full source and remote IDs (remote `pending`
until assigned), stream state with elapsed time or stop reason, source state
and last event, ACP state and endpoint, observed session state and its age,
records sent/pending/failed, last send and bytes, viewer URL, latest error,
and the last 10 events. `[s]` stops and keeps the final state; `[q]`/Ctrl-C
stops and exits, then prints source ID, remote ID, viewer URL and counts to
the normal screen. Redirected output or `--plain` prints identity, status
changes and event lines without redraws (used throughout T4–T6).

Manual checks (tmux): picker listing both providers → Claude stream at 110
columns with a tool turn; `s` → `STOPPED … stopped by the operator`; `q` →
identity summary; 60 columns → IDs/URLs wrapped, not cut; Ctrl-C; plain
output in T4–T6 logs. Fixed: two-column rows ran together for long values.

Limitations: the screen was exercised live with Claude only; the Codex
states it shows (attach wait, waiting for approval, idle) were exercised with
`--plain` in T4 and the fake daemon. Session state for Claude comes from
hooks only (no `Stop` on denial, so it stays "waiting for approval" until
`idle_prompt`).
