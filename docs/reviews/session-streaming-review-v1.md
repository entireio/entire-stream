# Session streaming PoC — implementation review v1

Review version: **1**. Date: **2026-10-08**.
Reviewed branch: `cli-plugin-stream-session`.
Reviewed commit: **`bbd97fbf2987298f413e8b612b96d3a0a3040595`**.
Specification baseline: `39856d6`; agreed Claude delivery: transcript batches.
Core CLI bridge inspected: `59efd85ea` in the separate CLI worktree.

## Verdict

**Changes required before calling the PoC complete.** The basic local flow is
implemented and the existing tests/demo evidence support it. Focused review
reproductions nevertheless expose data loss, duplicate ownership, and shutdown/
status errors in essential agreed behavior. These need small correctness fixes,
not production infrastructure or a redesign.

The review began at `c1e82ea`. During it, `bbd97fb` added automated end-to-end
tests and documentation without changing runtime code. This report includes
that commit and a passing rerun of its complete test suite.

## Verification and scope

| Check | Result |
| --- | --- |
| `go test -race -count=1 ./...` at reviewed revision | PASS, including new binary-level end-to-end tests |
| `scripts/with-server.sh scripts/smoke.sh` | PASS, including native ingestion/read-only checks |
| `mise run test:interop` | PASS |
| `mise run lint` | FAIL: 245 reported issues on this revision |
| Five targeted Go review regressions | All reproduced the failures described below |
| Built binary in a disposable terminal, SIGTERM after capture failure | Reproduced non-exit |
| Saved local demo artifacts | Inspected Claude viewer screenshot and both Entire-shaped transcript samples; samples contain user/assistant text and failed/successful tools |
| Core CLI bridge | Source and referenced commit inspected; its full checks were not rerun in this review |
| Real agent sessions / another-machine demo | Not rerun; historical live evidence is the implementer's record, not independent verification here |

All targeted reproductions used synthetic transcripts, disposable local servers,
or isolated sockets. No live Claude/Codex sessions were attached or interrupted.
Production source and the implementer's tracker were not changed during review.

The tracker records a user waiver for the remote-machine demo. This review
accepts that recorded scope adjustment; missing remote execution is not listed
as a required fix. The SSH/tunnel path remains unverified.

## Required fixes

P1: essential capture/control correctness; blocks PoC completion.
P2: fix before sign-off, without adding infrastructure.
All findings below are **open** in v1.

| ID | Priority | Finding | Tasks to revisit |
| --- | --- | --- | --- |
| SS-001 | P1 | Normal source exit discards final chat while reporting success | T5, T6, T9 |
| SS-002 | P1 | A prompt queued during ACP setup can prevent all later Claude transcript capture | T2, T5 |
| SS-003 | P1 | Concurrent starts can both claim the same source session | T6 |
| SS-004 | P2 | An incomplete final JSONL record is accepted as normal completion | T2, T5 |
| SS-005 | P2 | SIGTERM cannot exit an already-finished status screen | T6, T7 |
| SS-006 | P2 | A stale Claude Stop overwrites the active turn's displayed state | T5, T7 |
| SS-007 | P2 | Required lint gate fails; it is not optional production hardening | Affected implementation tasks / final checks |

### SS-001 — Preserve final records on natural source completion

**Location:** [run.go](../../internal/stream/run.go), lines 158–181;
[claude.go](../../internal/stream/claude.go), lines 196–219.

Claude's SessionEnd path reads and enqueues final records, then returns
`errSourceEnded`. The run loop treats that as success, immediately cancels the
shared capture/sender context and discards the queue. An in-flight failure
after that cancellation does not change the successful result. Final records
can therefore be lost precisely when the source exits normally.

**Reproduced:** with a healthy test server delaying each update by 1.2 seconds,
submit a new prompt and final answer, then SessionEnd. The stream returned nil
and `STOPPED`, with **0 records sent**, three queued records discarded, and an
in-flight upload marked UNKNOWN. This is a normal source exit, not the user's
explicit request to stop sharing. The existing end-to-end tests stop only after
checking already delivered content, so they do not exercise this case.

**Smallest fix:** distinguish natural completion from operator unstream. Stop
capture on natural completion and allow a bounded send of already queued final
records; if it cannot complete, return `ERROR / INCOMPLETE`. Keep immediate
discard for explicit unstream and keep the no-retry policy. A bounded in-memory
finish needs no durable queue or receipt protocol.

**Acceptance:** a slow accepting server still gets the final text and lifecycle
record on normal SessionEnd. A stalled/refusing server ends within a defined
bound and reports incomplete. Test the common path for Codex source closure too.

### SS-002 — Make hook admission and the transcript boundary consistent

**Location:** [run.go](../../internal/stream/run.go), lines 98–148;
[claude.go](../../internal/stream/claude.go), lines 119–172 and 323–329.

The control socket accepts hooks before ACP setup completes. The transcript
offset is established later when `claudeSource.run` starts. A queued
UserPromptSubmit can refer to a user record already behind that offset. It sets
the one-time `gate` to the old prompt; later prompts never update it. The reader
then waits indefinitely for an already skipped user record, even as the status
says STREAMING and lifecycle hooks continue to be uploaded.

**Reproduced:** write prompt A before capture starts and queue its hook, then
start capture and submit prompt B plus its answer. Expected two transcript
records; actual **zero**, with three hooks forwarded. The forwarded old prompt
hook also carries content from before the chosen transcript boundary.

**Smallest fix:** establish one consistent attachment boundary for hook events
and transcript offset. Ignore pre-boundary hooks without permanently choosing
an unreachable gate, or initialize both sides together. Keep the next-turn
rule; do not solve this by uploading history.

**Acceptance:** inject a prompt during a deliberately delayed ACP handshake.
That turn is consistently excluded according to readiness; the next eligible
turn arrives exactly once. No old prompt payload is uploaded, and the observer
does not stay STREAMING while permanently excluding all content.

### SS-003 — Claim the local socket atomically

**Location:** [control.go](../../internal/stream/control.go), lines 78–94;
also review stale removal in `Stop` and `control.close`.

The startup sequence is ping, unconditional remove on any ping error, then
listen. Two callers can both fail the ping, and one can unlink the socket the
other just created. Both calls then return a live listener. Hooks and stop
commands reach only the socket that remains named; the other observer can keep
running, and its cleanup can remove the replacement owner's path.

**Reproduced:** two simultaneous `listenControl` calls for the same session
both succeeded (attempt 12 in the final run; attempt 13 in the earlier run).
The existing duplicate test starts the second observer after the first is
already listening, which misses this race.

**Smallest fix:** make ownership acquisition atomic and reclaim only a confirmed
stale socket without deleting a new owner's entry. A ping timeout alone is not
proof of staleness. Ensure shutdown removes only the entry owned by that stream.

**Acceptance:** simultaneous starts leave exactly one owner; its socket remains
reachable after the loser exits. Stopping that session reaches the surviving
owner. Preserve genuine stale-socket recovery and isolation between sessions.

### SS-004 — Report a known incomplete final transcript

**Location:** [claude.go](../../internal/stream/claude.go), lines 196–219,
290–294, and `waitStable`.

The reader correctly retains partial lines during ongoing capture. At terminal
hooks, however, a partial line after the settle window still returns nil. At
SessionEnd the source then exits normally, so that known incomplete record can
never be delivered. `waitStable` also provides no result distinguishing quiet,
cancellation, or reaching the maximum wait.

**Reproduced:** append an eligible prompt followed by an unfinished assistant
JSON object and send SessionEnd. The source returns `errSourceEnded`, not an
incomplete-transcript error.

**Smallest fix:** retain the normal partial-line behavior while running, but
make terminal settling/read completion explicit. If bytes remain incomplete at
the end of the bounded wait, report incomplete; do not emit a misleading clean
completion. No indefinite polling is required.

**Acceptance:** a partial final line that completes within the bound is sent;
one that remains incomplete produces a visible error and nonzero exit. Cover
the settle deadline as well as the short quiet interval.

### SS-005 — Exit the finished TUI on cancellation

**Location:** [tui.go](../../internal/stream/tui.go), lines 123–138.

If the run already finished and its `done` value was consumed, the
`ctx.Done()` branch only sets `quitting`. It never checks `finished` or exits.
The closed context channel remains immediately selectable, causing a busy loop;
terminal restoration is never reached until another key happens to exit it.

**Reproduced:** run the actual binary in a PTY with a nonexistent Claude session,
wait for ERROR / INCOMPLETE, then send SIGTERM. The process remains alive. This
also applies to cancellation while the UI is retaining a stopped result.

**Smallest fix:** exit when cancellation and finished are both true, stop
selecting a consumed cancellation channel, and ensure terminal restoration is
deferred for every exit path.

**Acceptance:** SIGTERM exits promptly and restores the terminal both during
capture and after a stopped/error result. Retain the intentional `[s]` behavior
of keeping the result visible until the user exits.

### SS-006 — Filter stale lifecycle hooks before changing local state

**Location:** [claude.go](../../internal/stream/claude.go), lines 165–194.
Compare the existing server-side stale check in
[native_claude.go](../../internal/acpdebug/native_claude.go), around line 203.

The capture loop updates Session to idle/failed immediately on Stop/StopFailure,
without checking their prompt ID. The server parser has a stale-prompt check,
but the local screen does not. The capture loop remembers only the initial
boundary prompt, not the current one.

**Reproduced:** submit the current prompt, then deliver Stop with the previous
prompt ID. The status becomes **idle**, even though the current turn is active.
The progress notes' claim that older Stop events are ignored therefore does not
hold for the user-facing session status.

**Smallest fix:** track current turn identity separately from the initial
capture boundary, and reject stale terminal signals before updating local
state. Preserve valid terminal transcript settling for the matching turn.

**Acceptance:** old Stop/StopFailure events cannot overwrite current activity;
matching events still update both status and remote lifecycle correctly.

### SS-007 — Complete the repository's required lint checks

**Location:** [.github/workflows/lint.yml](../../.github/workflows/lint.yml),
lines 25–48; [.golangci.yaml](../../.golangci.yaml), line 12;
[progress notes](../implementation/session-streaming-progress.md), lines 332–337.

`mise run lint` fails with **245 issues** on the reviewed revision (the tracker
says approximately 190). The configured check reports issues since the merge
base with origin/main, and CI explicitly runs the same linter. The output
includes unchecked errors and response-body ownership findings as well as style
rules. Calling all of this deferred production hardening does not satisfy the
existing repository completion checks.

**Smallest fix:** resolve the changed-code findings or use narrow, justified
suppressions where a rule conflicts with intentional PoC behavior. Do not
disable the lint gate or perform unrelated repository-wide cleanup.

**Acceptance:** `mise run lint` passes under the configured toolchain, and
focused/runtime checks continue to pass. Update the tracker with exact commands,
results, and real commit IDs rather than placeholders such as “T3 commit.”

## Reproduction artifacts

The [Go regressions](repro-v1/stream_regressions_test.go.txt) are stored as text
so this review does not insert deliberately failing tests into the regular
suite. Run them through Go's overlay from the repository root:

```sh
python3 - <<'PY'
import json
from pathlib import Path
root = Path.cwd()
overlay = {"Replace": {
    str(root / "internal/stream/review_v1_test.go"):
    str(root / "docs/reviews/repro-v1/stream_regressions_test.go.txt")
}}
Path("/tmp/entire-stream-review-v1-overlay.json").write_text(json.dumps(overlay))
PY
go test -overlay /tmp/entire-stream-review-v1-overlay.json ./internal/stream \
  -run TestReviewV1 -count=1 -timeout=30s
```

On the reviewed revision, all five checks failed as described. The duplicate
start reproducer retries the race up to 30 times; a passing run of that one
check alone does not establish that the race is fixed. The other four failures
are deterministic for their simulated input sequences.

For the actual terminal/signal case, use the
[PTY reproducer](repro-v1/tui_sigterm.py):

```sh
go build -o /tmp/entire-stream-review-v1 ./cmd/entire-stream
python3 docs/reviews/repro-v1/tui_sigterm.py
```

These commands need permission to create local sockets/processes. They do not
need real provider credentials or a running daemon. Convert the regressions
into normal tests alongside their fixes; avoid introducing another test framework.

## Scope decisions and next iteration

- Keep the foreground design, batch delivery, native envelope, server-side
  parsing, and minimal TUI. None of these findings requires a worker or outbox.
- The disclosed Claude denial/interruption delay until a later hook (about
  60 seconds in the demo), richer-media placeholders, and untested remote tunnel
  remain limitations. Do not silently claim immediate interruption detection or
  full Entire UI coverage; they are not newly added implementation requirements.
- Revisit T2/T5/T6/T7 completion and rerun the T9 local demo after the fixes.
  Existing happy-path tests and screenshots remain useful evidence, but do not
  close these regressions.
- Preserve this report as v1. Write `session-streaming-review-v2.md` against the
  next concrete commit and carry forward IDs SS-001–SS-007 with fixed/open/
  accepted-deviation status and fresh evidence. Do not close findings solely
  because the implementer says a change was made.
