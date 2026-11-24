# Claude stream: implementation plan

> Note: `entire stream attach` has since been removed: `entire stream`
> streams only sessions whose agent it launches, so the terminal it passes
> down can later carry messages to the agent. Its mentions below are
> history.

Status: **complete** (phases 0-8; one commit per phase on the feature branch,
phase 8 pending its commit).
Left: Victor's review, the phase 5 and phase 7 items that are unticked below
(each says why), and [the follow-ups](../stream-followups.md).

History after phase 8: the live stream got its own entry point, separate
from the ACP prototype's `entire stream`; [the command shape
spec](stream-command.md) then removed its hooks (the `hook` subcommand, the
opt-in variable, the loopback receiver, `--no-launch`, `--install-hooks`, the
flags other than `--context`), its Phase D deleted the ACP prototype
(`cmd/entire-stream`, `streamcmd`, `claudehooks`, `streamobserver`, …; in git
history up to `ef1e35c`), and its Phase E gave the live stream's command the
freed name: `entire stream` (`cmd/entire-stream`, `internal/streamcmd`). The
phases below are historical: they name what was built then (hooks, the
opt-in variable, and in phases 7 and 8 the ACP prototype's `entire stream
claude`, which the live stream first ran under). The runbooks use today's
commands.

Implements [the spec](claude-stream.md). Phases build bottom-up along the
dependency graph, so every phase is tested against real code below it and fakes
above it. The real server is hit early (phase 4), before any Claude-specific
code exists. A phase starts only when the previous one is done.

```text
0 groundwork ─▶ 1 sessionsource ─┐
             └▶ 2 livestream ────┼─▶ 4 real-server contract ─▶ 6 claude ─▶ 7 command + e2e ─▶ 8 finish
                 3 state/resume ─┘   5 entireapi ───────────────────────────┘
```

Phases 1 and 2 are independent and can run in parallel; 3 builds on 2; 5 can
run any time before 7.

## Definition of done (every phase)

- [x] `mise run check` passes (gofmt, golangci-lint, `go mod tidy`, shellcheck,
      unit tests with `-race`).
- [x] The dependency test passes: no package imports outside its row in the
      spec's table.
- [x] Every exported identifier has a doc comment; package comments state what
      the package owns and must not know.
- [x] New behaviour has tests at its boundary; no test only mirrors the
      implementation.
- [x] No TODOs left without a matching item in the spec's deferred list or open
      items.
- [x] The spec matches what was built (updated in the same change if a decision
      moved).
- [x] Committed on the feature branch, with what works, how it was verified and
      the remaining limits written in the commit message.
- [ ] Reviewed by Victor. (Pending: the phases are committed for review.)

Each phase below adds its own items.

## Phase 0: groundwork (complete)

Work:

- Branch from `main`. `require github.com/entireio/cli` with the local
  `replace`; Go 1.27.3 in `go.mod` and `mise.toml`.
- Packages `livestream`, `sessionsource`, `claude`, `entireapi` with the
  spec's exported types and interfaces (no behaviour).
- A dependency test (via `go list -deps`) that enforces the spec's import table.

Done when:

- [x] `go build ./...` and `mise run check` pass on Go 1.27.3.
- [x] The four packages exist with the spec's exported types, and compile.
- [x] Adding a forbidden import (e.g. `net/http` in `sessionsource`, `livestream`
      in `claude`) makes the dependency test fail; removing it makes it pass.
- [x] `go list -deps ./internal/livestream` shows only the standard library.

## Phase 1: `sessionsource` (offline, no HTTP) (complete)

Work: transcript → event sequence. Complete lines only, `Feed` per line, one
`records` event per producing line, `session.open` first, `Ended` → last
`session.close`, `ResetTo`, size caps, shrunk-transcript detection, `Ready`
signalling on `Changed`.

Done when:

- [x] On every Claude fixture (`testdata/` and the CLI's `transcript/testdata`),
      folding the streamed records with `transcript.Folder` equals
      `transcript.Convert` byte for byte.
- [x] `ResetTo(n)` then reading to the end equals reading straight through, for
      every `n` of every fixture.
- [x] Appending a fixture in random chunks (partial lines included) yields the
      same events as reading it whole; a partial last line is never emitted.
- [x] Lines producing no records take no seq; `session.open` is always seq 1 and
      byte-identical across runs.
- [x] An oversized tool output gives the same capped event on every run, with a
      visible marker; no record exceeds 1 MiB and no event 2 MiB.
- [x] A truncated or replaced transcript makes `ResetTo` return the shrink error.
- [x] `Changed` signals `Ready`; `Ended` makes `session.close` the last event and
      nothing follows it.
- [x] The events of one fixture are reviewed by hand against the server's
      expected shapes.

## Phase 2: `livestream` sending (fake server) (complete)

Work: client, stream, send buffer, numbering, flush triggers (250 ms, ~1 MiB),
splitting (500 events / 3 MiB), one POST in flight, the full response table,
backoff, `Stop`, `Status`. No state file yet (in-memory `lastSeq`/`lastAck`).

Done when, against an `httptest` server that models entire-api's ingest
(contiguous ack, duplicates dropped, gaps refused) and a fake `Source`:

- [x] Every row of the spec's response table has a test that passes: 200,
      network error, 5xx, 429, 401 (refresh, then fatal), `wrong_cell`,
      `seq_gap` (including `ack: 0`), `session_closed`, `stream_superseded`,
      `session_too_large`, other 4xx.
- [x] In every fault scenario the fake server ends with every event exactly
      once, in order, with no gap.
- [x] A lower ack mid-stream triggers `ResetTo(ack+1)` and a resend.
- [x] Both flush triggers work (timer and byte threshold); no POST exceeds 500
      events or 3 MiB; at most one POST is in flight per stream.
- [x] Several streams on one client progress independently (one stuck in backoff
      doesn't block another).
- [x] `Stop` returns promptly and leaves no goroutines (checked in tests).
- [x] `Status` reports sent, acked, pending and the last error correctly.

## Phase 3: `livestream` state and resume (complete)

Work: `.entire/tmp/streaming.json` (atomic write after each ack, lock file),
resume, format version (event rules plus the CLI library version),
new-stream rules (`ErrSourceChanged`). Keeping the file out of git is not
`livestream`'s job; the `info/exclude` rule moved to phase 7.

Done when:

- [x] A new client with the same state file resumes on the same `streamId` from
      `lastAck+1`.
- [x] State ack behind the server's (crash before the write): the resend is
      accepted as duplicates and the state ack is corrected.
- [x] No state, format mismatch, shrunk transcript, and resume after
      `session.close` each start a new stream that sends from seq 1.
- [x] A corrupt or unreadable state file starts a new stream with a reported
      warning, never a crash.
- [x] A second client on the same checkout fails with the lock message.
- [x] Killing the process at any point never leaves a half-written state file
      (atomic rename).

## Phase 4: real-server contract check (complete)

Work: a small internal test command (or an env-gated integration test) that
streams a fixture transcript through `sessionsource` + `livestream` to a local
entire-api, appending lines over time to imitate a live session. No Claude, no
hooks; token and repo ID passed by hand.

Done when, against local entire-api (`LIVE_SESSIONS_ENABLED=true`) and the v2
viewer (`go run ./cmd/live-viewer` in `web-viewer-v2`):

- [x] The session shows live, and the snapshot's folded messages match
      `transcript.Convert` of the fixture.
- [x] Killing the command mid-stream and starting it again resumes with no
      duplicates or gaps in the viewer.
- [x] Stopping entire-api for a while (or, on a shared server, cutting the
      network with the outage proxy) and starting it again: the stream catches
      up with no manual action.
- [x] A subagent fixture shows as a child session with `parentSessionId`.
- [x] No server refusal was seen that the response table doesn't cover; any
      mismatch with the server is resolved (with its owners if needed) and the
      spec updated.
- [x] How to run the check is written down (it is reused in phase 7).

### Phase 4 runbook

`tools/stream-replay` replays a Claude transcript into a working file line
by line (`--interval`, default 200 ms) and streams that file; after the last
line it sends `session.close` and waits for the acks. `--check` replays
nothing: it joins the session's viewer stream and compares the snapshot with
the transcript by [the spec's rules](claude-stream.md#when-a-snapshot-matches-a-transcript),
printing `MATCH` or the differences (exit 1). Every run prints the session's
stream state (`streamId`, `lastSeq`, `lastAck`, `closed`) once a second, and
the client's retry and refusal messages as they happen.

Setup (local entire-api with `LIVE_SESSIONS_ENABLED=true` on :8082, a login
for its core, a repo that login can push to; the v2 viewer at
`http://127.0.0.1:8788/` lists the repo's open sessions):

```sh
go build -o /tmp/replay ./tools/stream-replay
F=internal/sessionsource/testdata
R=(--context localhost:8180 --repo-id 01M5CMNQ3J4T730J7VG190KSD0)  # bash or zsh
W=$(mktemp -d)
```

Use a new session ID for every run (the server keeps sessions for days).
In zsh, write `${S}:agent:…`, not `$S:agent:…` (`:a` is a modifier).

1. Live stream and match:

   ```sh
   S=p4-full2-$(date +%H%M%S)
   /tmp/replay "${R[@]}" --transcript $F/claude_full2.jsonl --work $W/$S.jsonl --session $S
   /tmp/replay "${R[@]}" --check --session $S --transcript $F/claude_full2.jsonl
   ```

   Watch it grow in the viewer while it runs (`claude_full.jsonl` too).

2. Resume: stop part way, kill a second run, finish with a third; the
   `streamId` stays the same in every run's state lines and in the check.

   ```sh
   S=p4-resume-$(date +%H%M%S); A=("${R[@]}" --transcript $F/claude_full2.jsonl --work $W/$S.jsonl --session $S)
   /tmp/replay "${A[@]}" --stop-after 120            # exits without session.close
   /tmp/replay "${A[@]}" --resume & sleep 4; kill -9 $!
   /tmp/replay "${A[@]}" --resume
   /tmp/replay "${R[@]}" --check --session $S --transcript $F/claude_full2.jsonl
   ```

3. Outage: the hidden `--outage-proxy ADDR` mode forwards to `--api`;
   `SIGUSR1` drops every connection and refuses new ones, `SIGUSR2` ends it.

   ```sh
   /tmp/replay --outage-proxy 127.0.0.1:18082 --api http://localhost:8082 & P=$!
   S=p4-outage-$(date +%H%M%S)
   /tmp/replay "${R[@]}" --api http://127.0.0.1:18082 --transcript $F/claude_full2.jsonl --work $W/$S.jsonl --session $S --interval 100ms & Q=$!
   sleep 8; kill -USR1 $P; sleep 6; kill -USR2 $P; wait $Q; kill $P
   /tmp/replay "${R[@]}" --check --session $S --transcript $F/claude_full2.jsonl
   ```

   The replay prints `connection refused; retrying` during the outage and
   `delivering again` after it, then catches up on its own.

4. Subagent: stream any `subagents/agent-<id>.jsonl` from a Claude project as
   `<parent>:agent:<id>` with `--parent`; while both are open the session
   listing (`GET /api/v0/repos/{repo}/stream/sessions`) shows the child's
   `open.parentSessionId`, and the viewer nests it under the parent.

   ```sh
   PS=p4-parent-$(date +%H%M%S); C="${PS}:agent:<id>"
   /tmp/replay "${R[@]}" --transcript $F/claude_full.jsonl --work $W/$PS.jsonl --session $PS --stop-after 12
   /tmp/replay "${R[@]}" --transcript <agent-id.jsonl> --work $W/child.jsonl --session "$C" --parent $PS
   /tmp/replay "${R[@]}" --transcript $F/claude_full.jsonl --work $W/$PS.jsonl --session $PS --resume
   /tmp/replay "${R[@]}" --check --session "$C" --transcript <agent-id.jsonl>
   ```

5. Refusals (optional; each one is in the spec's response table): `401` with
   `--entire` pointing at a script that prints a bogus token;
   `stream_superseded` by running the same `--session` twice at once with
   different `--state` files; `seq_gap` by raising `lastAck` in the state file
   of a stopped run before `--resume`; `session_closed` by clearing `closed`
   and lowering `lastAck` of a finished run and resuming it with one more line.

Phase 7 reuses steps 1-3 with `entire stream claude` instead of the replay
(its `--api` pointed at the outage proxy for step 3) and `--check` on the
final Claude transcript.

## Phase 5: `entireapi` (complete)

Work: `entire auth token` and `entire repo view --json` through `os/exec`,
caching, refresh, "repo not onboarded" error, `--api` override.

Done when:

- [x] With a fake `entire` on `PATH`: the token and target are returned and
      cached (one call each until refreshed).
- [x] `RefreshToken` and `RefreshTarget` call `entire` again and replace the
      cache.
- [x] No login (non-zero exit) and missing `repoId`/`apiUrl` give clear,
      distinct errors.
- [x] `--context` is passed through; `--api` overrides `apiUrl`.
- [x] The token never appears in logs or errors.
- [ ] A manual run against the real `entire` with the local login returns the
      seeded repo's `repoId` and `apiUrl`. Not possible: the local core's
      `repo view` can't resolve the checkout, so phase 5 ran the real `entire`
      with `--api` and `--repo-id` (its token was accepted by local
      entire-api); `repo view` parsing is covered with a fake `entire`, and
      phase 8 saw the real "no repo matching" error.

## Phase 6: `claude` agent package (complete)

Work: hook receiver, fsnotify directory watch, safe transcript paths, opt-in
(an environment variable: `ENTIRE_STREAM`, shared with the ACP prototype,
until the two paths got separate variables; removed with the hooks), subagent discovery, building `NewClaudeAdapter`, mapping
hooks and file events to `Start` / `Changed` / `Ended` / `Stop`. Copy the
needed code from `internal/streamobserver`; don't import it.

Done when, with fake hook POSTs and files in a temp Claude home and a recording
`Starter`:

- [x] `SessionStart` or a new transcript starts exactly one session; writes call
      `Changed`; `SessionEnd` calls `Ended`.
- [x] Stopping the package calls `Stop` on every session and never `Ended`.
- [x] A subagent file starts a child session with ID
      `<parent>:agent:<agentId>` and the right parent.
- [x] Sessions without opt-in, other checkouts, symlinks and invalid IDs are
      refused and reported once.
- [x] A resumed Claude session (`SessionStart` after `SessionEnd`) starts again.
- [x] The dependency test confirms `claude` imports neither `livestream` nor any
      entire-api/remote HTTP client; `net/http` only for the loopback hook
      receiver and the hook command's post to it.
- [x] `internal/streamobserver` is unchanged.

## Phase 7: `entire stream claude` (ACP prototype's command) and end to end (complete)

Work: wiring in `streamcmd`, the live link, running `claude` with
the opt-in variable in the same terminal, bounded final flush on exit (`claude.Run`
flushes the sessions Claude ended within `Config.FinalFlush` once its context
ends; the command cancels it after `claude` exits and its `SessionEnd` hook
arrived), status
output, the state path (`<checkout>/.entire/tmp/streaming.json`) and the
`info/exclude` rule (`/.entire/tmp/`) when `.entire/tmp/` isn't ignored,
`Client.Close` on exit.

Done when, with a real Claude session against local entire-api watched in the
v2 viewer:

- [x] A multi-turn session with tool calls streams live; after exit the snapshot
      matches `transcript.Convert` of the final transcript.
- [x] A subagent (Explore) appears as a child session.
- [x] Killing the observer mid-session and restarting it while Claude keeps
      working: no duplicates or gaps.
- [x] Stopping entire-api during a turn, then starting it: the stream catches up
      (on the shared local server, by cutting the network with the outage proxy).
- [x] Ctrl-C on the observer leaves the stream open; `/resume` on the Claude
      session later continues it (checked with `claude -p --resume`).
- [x] A large tool output is capped, not refused (Claude never writes one over
      256 KiB to its transcript: it keeps 150 000 bytes of stdout and persists
      the rest to a file; the cap was shown on a synthetic transcript).
- [ ] Claude's own terminal UI, permissions and exit code are unchanged by
      running under `entire stream claude`. Exit code, arguments and stdio
      checked, and no status byte reaches the terminal while `claude` runs
      (status goes to `.entire/tmp/stream.log`); the interactive TUI and
      permission prompts need a human check.
- [x] The session sizes seen are noted against the 32 MiB server cap (spec,
      open items).
- [x] `git status` stays clean in a checkout with the CLI's `.entire/.gitignore`
      and in one without it (exclude rule added).

Design addition (phase 7): a restarted observer gets a new port and token, so
a running Claude's opt-in variable would be stale and its `SessionEnd`
refused. `claude.Config.HookState` (`.entire/tmp/claude-hooks.json`) keeps
the endpoint and the opted-in sessions not ended yet; see the spec's Claude
agent package section.

### Phase 7 runbook

Rewritten for the hook-free commands ([the command shape
spec](stream-command.md)); the runs that phase 7 ticked used hooks and
`--no-launch`. Phase C of that spec reran steps 1, 2, 3 and 5 in this form.

Setup: local entire-api on :8082 (`LIVE_SESSIONS_ENABLED=true`), a login for
its core (`localhost:8180`), the seeded repo. `entire stream` runs the
`entire-stream` that `entire` finds first, and its managed plugin directory
comes before `PATH`: point `ENTIRE_PLUGIN_DIR` at a directory whose
`bin/entire-stream` is this build (never the installed plugin's), else an
older build runs.

```sh
mkdir -p "$W/bin" "$W/plugins/bin"                    # W: a scratch directory
go build -o "$W/plugins/bin/entire-stream" ./cmd/entire-stream
go build -o "$W/bin/replay" ./tools/stream-replay
export ENTIRE_PLUGIN_DIR=$W/plugins PATH=$W/bin:$PATH
R=(--api http://localhost:8082 --repo-id 01M5CMNQ3J4T730J7VG190KSD0 --context localhost:8180)    # replay's flags
export ENTIRE_STREAM_API=http://localhost:8082 ENTIRE_STREAM_REPO_ID=01M5CMNQ3J4T730J7VG190KSD0  # entire stream's target
L=(--context localhost:8180)                                                                     # entire stream's only flag
P=$W/repo   # a git checkout (git init, a couple of files, one commit); use its real path (pwd -P)
PROJ=$HOME/.claude/projects/$(echo "$P" | sed 's/[^a-zA-Z0-9]/-/g')
cd "$P"
```

Launched runs keep Claude's terminal free of status lines: stderr shows the
target and the log path before `claude` starts and a summary after it exits
(`session <id>: closed, N events acked`, one line per session, children
included); everything in between, `Streaming Claude session <id>` and the
live link included, is in `.entire/tmp/stream.log`. `attach` prints status
to stderr. `ID` below is the session ID (from the summary, or `entire stream
list`). The check after each step is

```sh
replay "${R[@]}" --check --session "$ID" --transcript "$PROJ/$ID.jsonl"   # MATCH (add --expect-open after an attach)
jq -c . ".entire/tmp/streams/$ID.json"                                    # streamId, lastSeq, lastAck, closed
```

1. Multi-turn with tool calls; the resume after a close starts a new stream
   that resends from line 1:

   ```sh
   entire stream claude "${L[@]}" -- -p "Read README.md and pkg/greet/greet.go, then run 'go run ./cmd/hello' with the Bash tool and tell me its output in one line." --allowedTools "Read,Bash(go run:*)" </dev/null
   entire stream claude "${L[@]}" -- -p --resume "$ID" "Grep for 'func ' across the repo and list the functions." --allowedTools "Read,Grep" </dev/null
   ```

2. Subagent: the parent's `subagent.spawned` names the child stream
   (`childSessionId` `$ID:agent:<agentId>`, `toolCallId` the `Agent`
   tool_use's id) and both streams close. Check the child too, `--session
   "${ID}:agent:<agentId>" --transcript
   "$PROJ/$ID/subagents/agent-<agentId>.jsonl"` (its `open` has
   `parentSessionId`).

   ```sh
   entire stream claude "${L[@]}" -- -p "Use the Agent tool to launch one general-purpose subagent (run_in_background true) that lists the files in this repo, then summarize its answer." --allowedTools "Agent,Read,Glob" </dev/null
   ```

3. Attach mid-session, kill the observer, attach again while Claude works:
   history then live, the `streamId` stays, no duplicates or gaps. The
   stream stays open (`--expect-open`).

   ```sh
   ID=$(uuidgen | tr A-Z a-z)
   claude --session-id "$ID" -p "Run these as three separate Bash tool calls, one at a time: 'sleep 4; echo one', then 'sleep 4; echo two', then 'sleep 4; echo three'. Then reply with the three outputs on one line." --allowedTools "Bash(sleep:*)" </dev/null & C=$!
   sleep 5; entire stream attach "claude:$ID" "${L[@]}" 2>a1.err & O=$!
   sleep 4; kill -9 $O; sleep 2
   entire stream attach "claude:$ID" "${L[@]}" 2>a2.err & O2=$!
   wait $C; sleep 3; kill -INT $O2
   ```

4. Outage (the replay's hidden proxy; `SIGUSR1` cuts, `SIGUSR2` restores):

   ```sh
   replay --outage-proxy 127.0.0.1:18082 --api http://localhost:8082 & X=$!
   ENTIRE_STREAM_API=http://127.0.0.1:18082 entire stream claude "${L[@]}" -- -p "Run these as four separate Bash tool calls, one at a time: 'sleep 3; echo a', 'sleep 3; echo b', 'sleep 3; echo c', 'sleep 3; echo d'. Then reply with the outputs on one line." --allowedTools "Bash(sleep:*)" </dev/null & C=$!
   sleep 6; kill -USR1 $X; sleep 8; kill -USR2 $X; wait $C; kill $X
   ```

   `.entire/tmp/stream.log` shows `connection refused; retrying`, then
   `delivering again`.

5. Ctrl-C on `attach` leaves the stream open (`closed: false`); a later
   launched resume continues the same `streamId` and closes it:

   ```sh
   entire stream attach "claude:$ID" "${L[@]}" & O=$!; sleep 5; kill -INT $O
   entire stream claude "${L[@]}" -- -p --resume "$ID" "Now run 'echo third' with Bash and reply with its output." --allowedTools "Bash(echo:*)" </dev/null
   ```

6. Large tool output: `cat` of a 432 000-byte file outside the checkout
   (`--add-dir`, `BASH_MAX_OUTPUT_LENGTH=1000000`) still gives a transcript
   whose tool result is a 2 KiB preview plus `toolUseResult.stdout` of
   150 000 bytes (MATCH, nothing capped). For the cap, put the whole file
   into both the `tool_result` content and `toolUseResult.stdout` of that
   transcript and replay it; `--check` then reports the capped result as
   different (expected), the stream is `closed` with `lastAck == lastSeq`,
   and the snapshot (fetched with `Accept: text/event-stream`) carries
   `[entire-stream: truncated 169856 of 432000 bytes]`.

7. Exit code and stdio: a fake `claude` script first on `PATH` that exits 3
   gives 3; SIGINT to `entire-stream` alone is ignored (claude finishes, 3);
   SIGTERM is forwarded (the script's trap exits 42, so does the command);
   `entire stream claude -- --version` prints the same bytes as `claude
   --version`; `-- --no-such-flag` exits 1 like `claude`.

8. `git status --porcelain --untracked-files=all` is empty after these runs,
   in this checkout (rule `/.entire/tmp/` added to `info/exclude`) and in one
   whose `.entire/.gitignore` has `tmp/` (no rule added).

## Phase 8: finish (complete; `entire stream` here is the ACP prototype's command)

Work: README section, `entire stream agent-help`, status messages reviewed,
spec updated to what was built, follow-ups filed (redaction, lifecycle markers,
heartbeat, images, CLI pin).

Done when:

- [x] A fresh checkout reaches a working stream by following the README alone
      (a copy of the working tree in a scratch directory, the plugin
      installed with `ENTIRE_PLUGIN_DIR` set, a new git checkout, `entire
      stream claude` with the local overrides and a real `claude -p`, then
      `--resume` of the ended session: both runs `closed`, the second on a new
      stream, `stream-replay --check` MATCH, `git status` clean).
- [x] `entire stream agent-help` documents `entire stream claude` and its flags
      (and `entire stream claude -h`; `TestClaudeHelpNamesEveryFlag` checks
      both, and `--json`, against the flag set).
- [x] Every user-visible error says what happened and what to do (reviewed:
      login and onboarding errors name the command to run, the lock error
      says to stop the other observer or share one `--no-launch`,
      `stream_superseded` no longer repeats the server's text,
      `session_too_large` says the checkpoint keeps the full record, refused
      hooks say which value to start Claude with and to reinstall an older
      plugin).
- [x] The spec describes what was built; the plan is marked complete.
- [x] The follow-ups are filed: redaction, lifecycle markers, heartbeat,
      images, CLI pin to a v0.11.7 nightly, and more, in
      [docs/stream-followups.md](../stream-followups.md). Agreeing
      them is part of Victor's review.
