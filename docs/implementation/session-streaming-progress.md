# Session streaming PoC — progress

Tracks [the tasks](../specs/session-streaming-tasks.md). Branch
`cli-plugin-stream-session`; `origin/main` (`301add4`) merged in `42a2d04`.
Baseline before changes: `go test ./...` passed (all four packages).

| Task | Status | Commits |
| --- | --- | --- |
| T1 Codex observation gaps | done | `d72c3f6` |
| T2 Claude capture gaps | done; revisited by SS-002/004/006 (v1–v3) | `d72c3f6`, `d99f19d`, `d05dee5`, `ba3ee87` |
| T3 Foreground command + ACP path | done | `0496f96`, lint `58bd440` |
| T4 Codex → rendered chat | done (local server) | `ec77980`, `b850795` |
| T5 Claude → rendered chat | done; revisited by SS-001/002/004/006 (v1–v3) | `ec77980`, `d99f19d`, `01cb832`, `d05dee5`, `ba3ee87` |
| T6 Stop controls + failures | done; revisited by SS-001/003/005 | `9d1e7f6`, `ae5dc16`, `92d7c99`, `01cb832` |
| T7 Picker + status TUI | done; revisited by SS-005/006 | `c025f51`, `92d7c99` |
| T8 Local install + core CLI bridge | done; command changed to `entire stream` (bridge no longer needed) | `b850795`, `0140a32`; entireio/cli `cli-plugin-stream-session` @ `59efd85ea` |
| T9 Remote demo + runbook | done locally (remote waived by the user); demo repeated after review v1 | `c1e82ea`, `bbd97fb`, `2508571` |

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
requests, not notifications; needed to show approval waits). The lint
findings this note originally deferred were resolved under SS-007.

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

## T8 — Local install and `entire session stream`: done

Core CLI change (separate repository, untouched `main` checkout):
`~/wks/entire/cli/cli`, new worktree `~/.herdr/worktrees/cli/cli-plugin-stream-session`,
branch `cli-plugin-stream-session` from `main` @ `da477b38b`, commit
`59efd85ea`. `cmd/entire/cli/session_stream.go` registers an experimental
`session stream` child (`DisableFlagParsing`) that resolves `entire-stream`
with the dispatcher's own `resolvePlugin` (managed plugin dir prepended, as
agent-help's delegation does) and runs it with `runPlugin` (filtered plugin
environment, stdio, SIGINT on cancellation, exit code/signal via
`PluginExitError`). The `session` group's git-repository precheck skips
`stream`; agent-help classifies it user-owned, unlisted (safe default, to be
revisited by a human). Tests: argv/exit-code delegation and the
not-installed error. `mise run check` in the core CLI: PASS (lint 0 issues,
unit + integration + canary).

This repo: no install metadata is needed for a local install
(`entire plugin install ./bin/entire-stream` links it into the managed bin
dir). Hook setup now records the path the plugin runs as (the managed bin
entry) instead of the symlink target.

Evidence (bridged CLI built to a scratch path, `ENTIRE_PLUGIN_DIR` scratch):
`entire session stream --help` outside a git repo; `list`; picker → status
screen; direct selection for both providers; Ctrl-C (exit 0);
`entire session stream stop <ref>` from another terminal; plugin exit code 1
passed through; setup wrote `<plugin dir>/bin/entire-stream hook claude` and
Claude hooks fired through it; `entire session list` and `session --help`
unchanged; with no plugin installed the command explains how to install it.

## T9 — Demo and runbook: done locally (remote run waived)

The user decided not to run the remote-machine scenario ("if it is working
on local, it is good enough"). Everything below used a loopback debug server;
the SSH-tunnel path is documented in the runbook but not exercised.

Final run, both providers concurrently through the installed plugin and
`entire session stream` against a fresh server (127.0.0.1:18788):
- Codex `01a11b74-…` → remote `sess_b6d215294d097d28`; Claude `a150ab68-…`
  → remote `sess_3bf145aa7acb8c5b`. Each rendered the new prompt, a failing
  tool (`ls no-such-dir` ✗), a succeeding tool (`ls` ✓), the answer once and
  `waiting for input (end_turn)`; all earlier turns of both sessions were
  absent (`evidence/t9-*-installed-viewer.png`).
- Entire-shaped samples from `/debug/transcript`:
  `evidence/t9-codex-transcript-sample.json`, `evidence/t9-claude-transcript-sample.json`
  (`id`, `role`, `content`, `timestamp`, `toolCalls[{id,name,input,timestamp,result{type,output|error}}]`).
- Server killed → both streams `ERROR / INCOMPLETE`, exit 1 through the
  bridge; restart → new remote IDs (`sess_06756150818e8635`,
  `sess_b1e071dbb015dc6a`) waiting for the next turn; stopped from another
  terminal (exit 0).
- Approvals stayed with the original clients throughout (T4/T5); both TUIs
  ran further turns after every stop.

Checks run at the end: `go test -race ./...`, smoke (with native step),
interop — all PASS.

## Remaining gaps and changed decisions

- Command: `entire stream <session-id>` replaces `entire session stream`
  (`0140a32`, see below).

- Remote/tunnelled server not exercised (waived). Unauthenticated debug
  server must stay on loopback.
- Lint: resolved under SS-007 (`mise run lint` passes).
- Added envelope kind `codex.serverRequest`; Claude forwards only
  `user`/`assistant`/`system` transcript records; `Notification` added to the
  Claude hooks (denials/interrupts fire no other hook).
- Codex TUI 0.160.1 needed `--enable api_key_model_discovery` to join daemon
  0.161.0; the daemon later drained and restarted on its own (not caused by
  the observer). Codex source-disconnect and offline stop were tested against
  a fake daemon only.
- Claude: text per tool batch / turn end; denied or interrupted turns finish
  at `idle_prompt` (~60 s); permission lines precede their tool call; setup
  rewrites the settings file with sorted keys.
- No rendering of images/skills/usage beyond placeholders; no durable
  delivery, retry, or background mode (by design).

## Follow-up: automated end-to-end test

`cmd/entire-stream/e2e_test.go` (`mise run test:stream-e2e`; also runs in
`go test ./...`, skipped with `-short`) builds `entire-stream` and
`acp-debug-server`, runs them as processes, and checks the server's parsed
`/debug/transcript` and `/debug/sessions`. No real agent or API call:

- Codex: a fake daemon on a Unix socket (found through a `codex` stand-in on
  PATH) replays the recorded native traffic after `thread/resume`.
  - attached recording: 6 prompts, the final answer once, tool results
    (error/approved/declined), turn ends `end_turn…cancelled…`; then the
    server is killed → `ERROR / INCOMPLETE`, exit 1.
  - mid-turn recording: attach reports the excluded running turn, its late
    answer never appears, the next prompt does; `entire-stream stop` from
    another process → exit 0, `thread/unsubscribe` sent, no daemon request
    ever answered.
- Claude: the recorded transcript is written as Claude did, and the real
  `entire-stream hook claude` command is run for each hook (must return
  within 2 s with no output). History and a running turn (last line half
  written) precede attach; that turn's last records land after the next
  prompt's hook; `Stop` fires 150 ms before the final answer is written.
  Only the new prompt, its tool result and answer stream, with one
  `end_turn`; a duplicate stream is refused; `stop` exits 0; hooks still
  return promptly with no stream.

Mutation check (each change temporarily applied, test must fail): Claude
"start at the prompt's record" rule, partial-line skip, terminal settle
wait; Codex next-turn filter, delta/completed reconciliation, unsubscribe on
stop — all caught. Not covered: the browser's rendering (needs a browser).

## Implementation review v1 — findings SS-001 to SS-007

Review: `docs/reviews/session-streaming-review-v1.md` (against `bbd97fb`),
committed unchanged with its reproducers in `cd71a65`. Statuses below are the
implementer's as of `7851722`; review v2 (next section) reopened SS-002 and
SS-004. This section is kept as the record of the v1 round.

Before any fix, the review reproducers were run on the reviewed code: all
five Go regressions failed as described, and `tui_sigterm.py` reported
"FAIL: SIGTERM does not exit the finished status screen". Each new
regression test below was also run against the pre-fix file and fails there.

| ID | Status | Fix commit | Regression tests |
| --- | --- | --- | --- |
| SS-001 | fixed | `01cb832` | `TestNaturalEndDeliversQueuedFinalRecords`, `TestNaturalEndReportsUndeliveredFinalRecords` (refused, deadline), `TestOperatorStopStillDiscardsQueuedRecords`, e2e `TestE2ECodexSourceClosedDeliversQueuedRecords` |
| SS-002 | fixed | `d99f19d` | `TestQueuedPreBoundaryPromptDoesNotBlockNextTurn`, `TestUnmatchedPromptDoesNotBlockLaterTurns`, `TestPromptDuringACPSetupIsExcludedConsistently` |
| SS-003 | fixed | `ae5dc16` | `TestConcurrentStartsHaveExactlyOneOwner` (200 rounds × 4 starters), `TestStaleEntryRecoveryKeepsLiveOwners` |
| SS-004 | fixed | `d99f19d` | `TestFinalTranscriptRecordAtSessionEnd` (quiet interval, completed within bound, deadline) |
| SS-005 | fixed | `92d7c99` | e2e `TestE2EStatusScreenExitsOnSIGTERM` (during capture, after error, after [s]) via `scripts/pty_signal.py` |
| SS-006 | fixed | `d99f19d` | `TestStaleTerminalHooksAreIgnored` |
| SS-007 | fixed | `58bd440` | `mise run lint` exit 0 ("0 issues"); `TestSetupClaudeRefusesMalformedHooks` |

### SS-001 — final records on natural completion

Natural completion (Claude `SessionEnd`, Codex `thread/closed`) now stops
capture but keeps sending, with its own context, until the queue is empty and
nothing is in flight, bounded by `finishTimeout` (15 s; one stalled upload
already fails at the 10 s send timeout). Upload failure, server loss, the
deadline, or an operator stop during the wait end as `ERROR / INCOMPLETE`;
nothing is retried. Explicit stop still discards at once. A failed upload
keeps the in-flight mark so the wait cannot mistake it for delivery.

- Pre-fix: the e2e Codex closure through a slowed proxy forwarded **0**
  records ("1 failed"); after: all records, exit 0.
- Review reproducer `TestReviewV1NaturalEndDiscardsFinalChat`: PASS.
- Live (Claude, 1.5 s per upload): `/exit` with 8 records still queued → all
  11 delivered, `STOPPED`, exit 0, 12.4 s after exit; viewer shows the final
  answer and "Claude session ended" (`evidence/v2-claude-natural-end-queued.png`,
  `evidence/v2-logs/claude-natural2.log`).

Limitation: quitting the Codex TUI does not close the thread in the shared
daemon (it stayed loaded and idle for >60 s with the observer subscribed), so
the live Codex natural end could not be produced; it is covered by the e2e
replay of a `thread/closed` notification. The operator stops such a stream.

### SS-002 — one attachment boundary for hooks and transcript

Hooks queued on the control socket while the stream was being set up are
discarded at the moment the transcript offset is taken (logged as "N hook(s)
from before attachment ignored"); their turn is excluded like the bytes
behind the offset. Until its record is found, the forwarding gate follows the
newest prompt, so a prompt whose record is unreachable cannot block later
turns.

- Review reproducer `TestReviewV1QueuedClaudePromptLosesNextTurn`: fails at
  its intermediate `reviewWait(... StreamStreaming)` right after the queued
  pre-boundary hook. That wait encodes the old behaviour (admitting the old
  hook); the fix keeps the stream `WAITING FOR NEXT TURN` instead, which the
  acceptance asks for ("that turn is consistently excluded"). With only that
  wait changed to `StreamWaiting`, the reproducer's final assertion (2
  transcript records) passes. Not changed in `docs/reviews/`; offered for the
  reviewer to assess.
- Live (both providers, handshake stalled ~6 s by a demo proxy): a prompt run
  during setup was excluded (Claude: "2 hook(s) from before attachment
  ignored"; Codex: completed before subscribing); the next turn, with a
  failing tool, rendered exactly once (`evidence/v2-*-attach-during-setup.png`).
  With a ~14 s stall the 10 s handshake bound failed both streams visibly
  (`delivery unknown`, exit 1) — `evidence/v2-logs/*-a.log`.

### SS-003 — atomic ownership

`listenControl` takes a non-blocking `flock` on `<socket>.lock` first; only
the holder removes a leftover socket, listens, and on close removes the
socket before releasing the lock (`SetUnlinkOnClose(false)`). `stop` deletes
a socket only if it can take the free lock (confirmed stale); an unresponsive
live owner is reported, not removed. The kernel releases the lock when an
owner dies, so stale recovery stays automatic.

- Review reproducer: PASS 20 runs × 30 attempts. Own test: PASS 10 runs × 200
  rounds with `-race`; the pre-fix code fails it on the first rounds.
- Live: two streams started simultaneously per provider → one owner, the
  other refused at once ("already being streamed by process …", exit 1).

Limitation: leaves `<socket>.lock` files in the private run directory
(empty, reused by the next stream).

### SS-004 — incomplete final record

Terminal settling waits (≤ 3 s) until the file is quiet **and** ends with a
newline. After `SessionEnd`, bytes still not forming a complete line fail the
stream ("the final transcript record was still incomplete … stream
incomplete"). Partial lines during capture, and after `Stop`, are retained as
before (later writes complete them).

- Review reproducer `TestReviewV1IncompleteFinalLineMustError`: PASS.
- Live (installed binary, real hook command, synthetic transcript): completed
  0.3 s after `SessionEnd` → delivered, exit 0 in 0.8 s; still partial → exit
  1 after 3.2 s (`evidence/v2-logs/partial-*.log`). A real Claude session
  cannot be made to leave a half-written final record on demand.

### SS-005 — cancellation of a finished status screen

Cancellation after the run finished now exits; consumed channels
(cancellation, closed stdin) are disabled so they cannot spin the loop; the
terminal restore is deferred for every exit path.

- `docs/reviews/repro-v1/tui_sigterm.py`: PASS. The new PTY test failed on the
  pre-fix code in exactly the two finished cases.
- While converting it, the first driver version reported false failures:
  macOS drops unread pty output when the last slave descriptor closes, and a
  driver that stops reading lets redraws fill the pty buffer so the program
  blocks in `write`. The driver now holds the slave open and keeps draining;
  these were harness artefacts, not product defects.
- Live (real Codex, status screen via `entire session stream`): `[s]` →
  `STOPPED … detached (unsubscribed)`, `[q] Exit` shown; SIGTERM → exit 0
  with the identity summary on the restored screen.

### SS-006 — stale terminal hooks

The Claude source tracks the current prompt separately from the boundary.
`Stop`, `StopFailure` and `idle_prompt` notifications for another prompt are
ignored (not treated as terminal, state unchanged, not forwarded, logged as
"from an earlier turn: ignored"); matching ones still settle, read and end
the turn.

- Review reproducer `TestReviewV1StaleStopMustNotOverwriteCurrentState`: PASS.

### SS-007 — lint

`mise run lint` passes (`0 issues`, gofmt, go.mod, shellcheck) without
changing `.golangci.yaml`. Findings were resolved with explicit lenient
decode/encode helpers, typed ACP update structs, protocol constants, wrapped
errors, context-aware dials/subprocesses and closed bodies. 39 narrow
`//nolint` directives remain, each with the reason `nolintlint` requires
(reading the user's transcript/settings paths, short `/tmp` socket dirs in
tests, best-effort hook delivery, lenient decoding helper). Real fixes found
along the way: a stream response body leaked when opening was abandoned;
`setup claude` silently rewrote a malformed hooks section (now refused, new
test); `Stop`, `SetupClaude` and `List` write to a caller-supplied writer.

### Verification after the fixes (all run on `58bd440`)

| Command | Result |
| --- | --- |
| `go test -race -count=1 ./...` | PASS (all packages) |
| `scripts/with-server.sh scripts/smoke.sh` | PASS (incl. native-stream step) |
| `mise run test:interop` | PASS |
| `mise run lint` | PASS, exit 0, `0 issues` |
| review Go reproducers (overlay) | 4 PASS; SS-002 as described above |
| review `tui_sigterm.py` | PASS |

Local demo (disposable sessions: Claude Code 2.1.294 `1f76052d-…`, Codex
thread `01a11c17-6e6d-…` on daemon 0.161.0; loopback server; logs in
`evidence/v2-logs/`): concurrent starts, attach during ACP setup, next-turn
rendering with failing tools, cross-terminal stop (0.08 s) with both agents
answering afterwards, status-screen `[s]` + SIGTERM, Claude natural end with
queued records, synthetic incomplete final write.

## Implementation review v2 — SS-002 and SS-004 reopened

Review: `docs/reviews/session-streaming-review-v2.md` (against `7851722`),
with its reproducers in `docs/reviews/repro-v2/`; both are kept unchanged and
are not part of the fix commit. v2 closed SS-001, SS-003, SS-005, SS-006 and
SS-007 and found SS-002 and SS-004 partially fixed. Statuses below are the
implementer's as of `69264d1`; review v3 (next section) reopened SS-004.
This section is kept as the record of the v2 round.

Before the fix, the v2 overlay command (`-race -count=3`) failed both
reproducers on every run, exactly as the review describes:

```text
review_v2_test.go:22: eligible transcript lost: got [second eligible prompt second eligible answer], want both prompts and both answers
review_v2_test.go:43: clean Stop forwarded with unfinished answer: transcript=[eligible prompt] state=idle
```

| ID | Status | Fix commit | Regression tests |
| --- | --- | --- | --- |
| SS-002 | fixed (implementer) | `d05dee5` | new `TestEarlierEligibleTurnSurvivesALaterPrompt`; kept `TestQueuedPreBoundaryPromptDoesNotBlockNextTurn`, `TestUnmatchedPromptDoesNotBlockLaterTurns`, `TestPromptDuringACPSetupIsExcludedConsistently`, `TestTranscriptNextTurnBoundary` |
| SS-004 | fixed (implementer) | `d05dee5` | `TestFinalTranscriptRecordAtTerminalHook` (replaces `…AtSessionEnd`; Stop and SessionEnd × quiet interval, completed within the bound, completed late in the bound, still partial at the deadline), new `TestPreAttachmentPartialLineIsNotIncompleteDelivery` |

Run against the pre-fix `claude.go` (and its unit test), the new tests fail
in exactly the two finding cases — `TestEarlierEligibleTurnSurvivesALaterPrompt`
("second prompt|second answer") and `…AtTerminalHook/Stop/still_incomplete_at_the_deadline`
("unfinished final record accepted: <nil>") — and pass everywhere else, as
expected: in-bound completion already worked, and the pre-attachment case
guards against the fix over-reporting.

### SS-002 — every eligible prompt opens the boundary

v1 made the gate follow the newest prompt until its record was found, so an
unmatched prompt could not block forwarding. That also dropped an earlier
eligible prompt when a second one arrived before the 300 ms batch read (an
interrupted first turn emits no Stop, so nothing forces a read in between).
Now, until forwarding starts, the source keeps the set of prompt IDs
submitted since attaching, and the reader starts at the first user record of
any of them; the set is dropped once forwarding starts. Every member was
submitted after the attachment boundary (hooks queued during setup are
still drained), so any match is eligible, and a prompt whose record never
appears no longer matters once another one's record is found.

- v2 reproducer `TestReviewV2FirstEligibleInterruptedTurnIsPreserved`: PASS
  (3/3); both turns delivered once, in order.
- Unchanged behaviour: queued pre-attachment hook (stays `WAITING`),
  unmatched prompt, prompt during the ACP handshake, and late writes of a
  turn running at attach (unit test) all pass; the boundary tests passed
  10 consecutive `-race` runs.

### SS-004 — no clean terminal hook over an unfinished record

The incomplete-record check now applies to every terminal hook (Stop,
StopFailure, `idle_prompt` notification, SessionEnd), not only SessionEnd.
After the existing bounded settle (quiet 400 ms and a trailing newline,
≤ 3 s) and the final read, if forwarding has started and bytes after the
offset still do not form a complete line, the source returns "the final
transcript record was still incomplete (N bytes, no newline) 3s after Stop;
stream incomplete" **before** forwarding the hook. The server therefore
never receives the turn-closing hook, and the stream ends `ERROR /
INCOMPLETE` (exit 1) under the existing manual-restart policy. Records
completed within the bound are read and sent before the hook.

Bytes before the first eligible record (forwarding not yet started) are not
counted: they belong to a turn running at attach, which is excluded.
Partial lines during ordinary (nonterminal) reads are retained for the next
read as before (`TestTranscriptNextTurnBoundary`).

- v2 reproducer `TestReviewV2StopWithUnfinishedRecord`: PASS (3/3); the
  source fails after ~3.05 s with no Stop forwarded.
- Completed within the bound (0.3 s and ~2 s after the hook): delivered,
  then the hook last; Stop leaves the source running, SessionEnd ends it.

### Verification (all run on `d05dee5`)

| Command | Result |
| --- | --- |
| v2 overlay: `go test -race -overlay /tmp/entire-stream-review-v2-overlay.json ./internal/stream -run TestReviewV2 -count=3 -timeout=30s` | PASS, both, 3/3 (failed 3/3 before the fix) |
| `go test -race -count=1 ./internal/stream -run 'TestFinalTranscriptRecordAtTerminalHook\|TestPreAttachment\|TestEarlierEligible\|TestQueuedPreBoundary\|TestUnmatchedPrompt\|TestStaleTerminal\|TestPromptDuringACPSetup\|TestTranscript\|TestNaturalEnd\|TestOperatorStop'` | PASS |
| same boundary/stale-hook subset `-count=10` | PASS |
| `go test -race -count=1 ./...` | PASS (all packages, incl. built-binary e2e: SIGTERM PTY, Codex closure, concurrent starts) |
| `scripts/with-server.sh scripts/smoke.sh` | PASS |
| `mise run test:interop` | PASS |
| `mise run lint` | PASS, exit 0, `0 issues` |

### Remaining limitations

- Evidence for both fixes is synthetic: unit and source-level tests over a
  temporary transcript with scripted hooks. No live Claude session was run
  for this round; the live evidence in the v1 section (natural end with
  queued records, attach during setup, stops, SIGTERM) predates this change.
  A real Claude session cannot be made to interrupt a turn and submit
  another within 300 ms, or to leave a half-written final record, on demand.
- A turn whose final record stays unfinished past 3 s now ends the stream
  with an error even though Claude might complete the line later; the
  operator restarts. This follows the agreed manual-restart policy.
- Until forwarding starts the eligible set holds one entry per prompt
  submitted since attaching (tiny, and dropped at the first match).
- Unchanged from v1: Codex natural end only via e2e replay; lock files left
  in the run directory; ~60 s delay for denied/interrupted Claude turns;
  remote demo waived.

## Implementation review v3 — SS-004 first-record boundary

Review: `docs/reviews/session-streaming-review-v3.md` (against `69264d1`),
with its reproducer in `docs/reviews/repro-v3/`; kept unchanged and not part
of the fix commit. v3 closed SS-002 and found SS-004 partially fixed: the v2
guard (`r.started && unfinished`) treated every tail before the first
complete eligible record as history, so an unfinished **first** eligible
user record was dropped and SessionEnd/Stop forwarded over it. The v2
section's statement that "bytes before the first eligible record are not
counted" was that mistake. Statuses below are the implementer's; there is no
v4 review.

Before the fix, the v3 overlay command (`-race -count=3`) failed on every
run, as the review describes:

```text
review_v3_test.go:22: first eligible record silently lost: err=the source session ended transcript=[] hooks=2
```

| ID | Status | Fix commit | Regression tests |
| --- | --- | --- | --- |
| SS-004 | fixed (implementer) | `ba3ee87` | new `TestFirstEligibleRecordAtTerminalHook` (Stop and SessionEnd × completed within the bound, still partial at the deadline; each after an old line that was partial at attach and then completed); kept `TestFinalTranscriptRecordAtTerminalHook`, `TestPreAttachmentPartialLineIsNotIncompleteDelivery` |

Against the pre-fix `claude.go`, the new test fails in exactly its two
"still incomplete" cases (SessionEnd: "unfinished first record accepted: the
source session ended"; Stop: not reported within the bound) and passes in
the in-bound cases; the pre-attachment test passes on both.

### Fix

The only excluded tail is the line that was already partial at attach. The
reader marks it with `r.skip` from `start` until a read finds its newline and
drops it, so after the terminal read `r.skip` still set means every byte
after the offset is that old line. The guard is now: a prompt was submitted
since attaching (`r.started` or a non-empty eligible set), `!r.skip`, and
bytes after the offset do not form a complete line → fail "the final
transcript record was still incomplete … stream incomplete" before
forwarding the terminal hook. Completed within the bound, the record is
read and sent before the hook, as before. With no prompt since attaching
(e.g. SessionEnd right after attach) nothing eligible exists and no check
applies.

### Verification (all run on `ba3ee87`)

| Command | Result |
| --- | --- |
| v3 overlay: `go test -race -overlay /tmp/entire-stream-review-v3-overlay.json ./internal/stream -run TestReviewV3 -count=3 -timeout=20s` | PASS 3/3 (failed 3/3 before the fix) |
| v1 + v2 + v3 reproducers in one overlay, `-run TestReviewV -count=3 -race` | all 8 PASS on all 3 runs; v1 queued-hook readiness wait changed `StreamStreaming` → `StreamWaiting` in a scratch copy only, as in the v2/v3 reviews; v2 and v3 unchanged |
| `docs/reviews/repro-v1/tui_sigterm.py` against a fresh binary | PASS |
| `go test -race -count=1 ./internal/stream -run 'TestFirstEligibleRecordAtTerminalHook\|TestPreAttachment\|TestFinalTranscriptRecordAtTerminalHook\|TestTranscript'` | PASS |
| boundary/stale-hook subset (`TestEarlierEligible`, `TestQueuedPreBoundary`, `TestUnmatchedPrompt`, `TestStaleTerminal`, `TestPromptDuringACPSetup`, `TestTranscript`) `-race -count=10` | PASS |
| `go test -race -count=1 ./...` | PASS (all packages, incl. built-binary e2e) |
| `scripts/with-server.sh scripts/smoke.sh` | PASS |
| `mise run test:interop` | PASS |
| `mise run lint` | PASS, `0 issues` |

### Remaining limitations

- Synthetic evidence only (scripted hooks over a temporary transcript); no
  live Claude session for this round, and a live half-written first record
  cannot be produced on demand.
- If the line partial at attach completes and a turn already running at
  attach then leaves another unfinished line at the terminal hook of a newer
  prompt, that tail is counted as eligible and the stream fails. Claude runs
  one turn at a time, so this needs the old turn to keep writing after a new
  prompt was submitted; a false failure there is visible and restartable,
  unlike silent loss.
- Unchanged: Codex natural end only via e2e replay; lock files left in the
  run directory; ~60 s delay for denied/interrupted Claude turns; remote demo
  waived.

## Changed decision: `entire stream <session-id>`

Requested by the user after review v3. Entire's dispatcher runs a plugin
only as a top-level command: `resolvePlugin` (core CLI
`cmd/entire/cli/plugin.go`) maps the first word to `entire-<word>`, and
built-in commands always win, so `entire session stream` reaches the
built-in `session` group and never a plugin. That is why T8 needed the
`session stream` bridge in the core CLI. With an installed plugin, any
plugin-capable `entire` (checked with 0.11.5-nightly) runs `entire stream`
directly, so the PoC now presents itself that way and the bridge (commit
`59efd85ea`, unmerged, left as is in the core CLI worktree) is not needed.

What changed (`0140a32`):

- Usage, status screen/plain header, error hints and docs say `entire
  stream`.
- A bare session id is accepted: resolved as a running stream (its socket in
  the run directory), then a Claude session seen by the hooks, then a thread
  loaded in the Codex daemon. Claude is checked first so a Claude id never
  queries the daemon; with `--transcript` a bare id is Claude's. `stop`
  resolves only running streams. `claude:<id>` / `codex:<id>` still work.
  An unknown id fails with what was searched and the explicit form.

Verification on `0140a32`: e2e tests start and stop Codex and Claude by bare
id (the Claude one checks it resolved to `claude:`), keep a prefixed
duplicate-start check, and refuse an unknown id; `go test -race -count=1
./...`, `scripts/with-server.sh scripts/smoke.sh`, `mise run test:interop`
and `mise run lint` (0 issues) PASS. Through the user's installed `entire`:
`entire stream --help` shows the plugin usage; `entire stream stop
0000-no-such-session` → "no running stream for 0000-no-such-session", exit 1.
Not repeated live with a real Claude/Codex session after the rename.

Limitation: if the same bare id had a running stream under both providers
(not possible with UUID ids in practice), it is not resolved and the
explicit form is needed.

