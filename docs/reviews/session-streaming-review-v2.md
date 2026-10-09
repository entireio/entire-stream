# Session streaming PoC — implementation review v2

Review version: **2**. Date: **2026-10-08**.
Reviewed branch: `cli-plugin-stream-session`.
Reviewed commit: **`78517227415d35e5b39aaccc10108b5a2e6fefe0`**.
Previous review: [v1](session-streaming-review-v1.md), preserved unchanged.

## Verdict

**Changes still required: five findings closed, two partially fixed.** The
implementation is substantially improved, and all regular checks now pass.
Two focused Claude reproductions still violate the agreed capture/completion
behavior. Both need small local fixes; neither needs new architecture.

## Findings carried forward

| ID | Priority | v2 status | Evidence / remaining work |
| --- | --- | --- | --- |
| SS-001 | P1 | **Fixed** | Original slow-server reproduction passes. New tests cover accepting/refusing/stalled delivery, operator discard, and Codex closure through the built binary. Natural completion has a bounded send phase. |
| SS-002 | P1 | **Partially fixed; open** | Pre-attachment hooks are excluded and the old unreachable gate no longer blocks forever. Replacing the gate with the newest prompt can now discard an earlier eligible turn before its first batch read. See below. |
| SS-003 | P1 | **Fixed** | Ownership uses an atomic file lock; socket cleanup happens while holding it. Original reproduction and the suite's 200 rounds of four simultaneous starters pass, including surviving-owner reachability and stale recovery. |
| SS-004 | P2 | **Partially fixed; open** | Incomplete records at SessionEnd correctly error; within-bound completion succeeds. Normal Stop still forwards clean turn completion after the settle deadline with an unfinished answer. See below. |
| SS-005 | P2 | **Fixed** | Original built-binary PTY reproduction passes. Suite covers SIGTERM during capture, after error, and after the stop key; restoration and consumed cancellation handling are present. |
| SS-006 | P2 | **Fixed** | Original stale Stop reproduction and added stale Stop/StopFailure/idle_prompt tests pass. Current prompt tracking precedes local status changes. |
| SS-007 | P2 | **Fixed** | `mise run lint` passes with zero issues; lint configuration is unchanged. Tracker now records concrete commits and verification. |

### SS-002 — Preserve the first eligible turn when another prompt arrives before the batch read

**Location:** [claude.go](../../internal/stream/claude.go), lines 191–198;
`transcriptReader.read`, lines 363–371.

Until the reader finds its first eligible user record, every UserPromptSubmit
replaces `gate`. If two eligible prompts arrive before the delayed read, the
reader searches only for the second. It permanently advances past the first
prompt and its answer, even though both were written after readiness.

**Reproduced three times with the race detector:** start an empty transcript,
wait for readiness, submit prompt P1, append P1 and an assistant record, then
submit P2 and append its records before the 300 ms read. Send Stop for P2.
All three hooks are emitted, but the transcript contains only:

```text
[second eligible prompt second eligible answer]
```

Expected all four transcript records. This sequence models a quickly interrupted
first turn followed by another prompt. The exploration already established
that user interruption does not emit Stop; there is no guaranteed terminal
read between these prompts. This was a synthetic timing reproduction, not a
new live-agent experiment.

The server treats UserPromptSubmit as a read trigger, not as transcript chat
content, so forwarding the first hook does not recover the missing messages.

**Smallest fix:** do not replace an eligible boundary without checking/preserving
the records belonging to it. Keep the ability to advance past a genuinely
unmatched old prompt, and keep pre-readiness content excluded. A local change
to gate/read ordering or boundary tracking should suffice.

**Acceptance:** the attached first-turn reproduction delivers both turns once;
the existing queued-old-hook, unmatched-prompt, and delayed-handshake tests
remain passing. No history replay, live previews, or retry mechanism.

### SS-004 — Do not complete a turn while its final record is known to be unfinished

**Location:** [claude.go](../../internal/stream/claude.go), lines 222–248;
[native_claude.go](../../internal/acpdebug/native_claude.go), Stop handling.

The new incomplete-tail guard is restricted to SessionEnd. For a normal Stop,
the source ignores the false result from `waitSettled`, retains the unfinished
bytes, and forwards Stop anyway. That hook makes the server close the turn
with `end_turn` despite the missing answer. The local session says idle and
the stream has no incomplete-delivery diagnostic.

**Reproduced three times with the race detector:** append a complete eligible
user record and an unfinished assistant JSON object, then UserPromptSubmit and
Stop. After approximately 3.05 seconds, the source emits Stop with just the user
record delivered:

```text
clean Stop forwarded with unfinished answer: transcript=[eligible prompt] state=idle
```

A later hook may recover the bytes if they eventually complete. That does not
justify reporting clean completion now; the source also schedules no further
read after this terminal path. Stop preceding completion of the final assistant
record is an observed provider behavior in the exploration. The synthetic
reproduction forces it past the existing three-second bound.

The implementer's tracker explicitly retains partial lines after Stop. Retaining
them during ordinary capture is correct; emitting a clean terminal event while
the final batch is known incomplete does not meet v1's terminal-completion
acceptance. SessionEnd itself is now correctly handled.

**Smallest fix:** after terminal settling, report a visible incomplete-stream
error when the eligible final record remains unfinished, before forwarding a
clean terminal hook. Use the existing bounded wait and manual-restart policy;
no background polling/recovery system is required. Avoid treating excluded
pre-attachment content as missing eligible content.

**Acceptance:** normal Stop with a partial answer completed inside the bound
delivers the answer before completion; a still-partial answer fails visibly
within the bound without clean completion. Preserve nonterminal partial reads,
SessionEnd coverage, stale-hook filtering, and prompt operator stop.

## Independent verification

| Check at reviewed commit | Result |
| --- | --- |
| `go test -race -count=1 ./...` | PASS, all packages including binary end-to-end tests |
| `scripts/with-server.sh scripts/smoke.sh` | PASS |
| `mise run test:interop` | PASS |
| `mise run lint` | PASS, zero issues |
| Five original Go review regressions with the readiness correction below | PASS |
| Original PTY SIGTERM reproduction against a fresh binary | PASS |
| Two v2 Go regressions, `-race -count=3` | Both FAIL on every run, as described above |
| Saved live-demo evidence | Inspected natural-end Claude log/screenshot and Codex attachment log; consistent with the reported successful paths |

The original SS-002 test waited for STREAMING immediately after a queued old
hook. The correct fixed behavior is WAITING FOR NEXT TURN. For this rerun,
only that first wait was changed in a temporary copy; its final two-record
assertion was retained. The original v1 artifact remains unchanged. This is
a valid correction to the test's synchronization, not an unresolved instance
of the original pre-attachment-hook failure.

Local server checks needed sandbox permission to bind sockets. No live source
session was attached or changed in this review. Live demo artifacts are the
implementer's evidence, not independently repeated live experiments. The
separate core CLI bridge was not re-reviewed or retested this iteration.

## Reproduction artifacts

The [v2 regressions](repro-v2/stream_regressions_test.go.txt) reuse the existing
test helpers. They are text files so the review does not add failing tests to
the regular suite. From this repository root:

```sh
python3 - <<'PY'
import json
from pathlib import Path
root = Path.cwd()
overlay = {"Replace": {
    str(root / "internal/stream/review_v2_test.go"):
    str(root / "docs/reviews/repro-v2/stream_regressions_test.go.txt")
}}
Path("/tmp/entire-stream-review-v2-overlay.json").write_text(json.dumps(overlay))
PY
go test -race -overlay /tmp/entire-stream-review-v2-overlay.json \
  ./internal/stream -run TestReviewV2 -count=3 -timeout=30s
```

## Scope and next iteration

Fix only these two remaining correctness cases and add their focused tests.
Update the implementation tracker with the actual fix commits and results.
Keep the foreground process, batch delivery, bounded memory, and manual restart.
The user waiver for the remote-machine demo remains accepted. The disclosed
Claude interruption-detection delay, richer-media limitations, and inability to
produce live Codex thread closure by quitting its TUI remain limitations, not
new requirements for this iteration.

Preserve v1 and v2. The next independent review should be v3 against a concrete
commit, carrying forward these same IDs and checking that the fixes do not
regress history exclusion or the already-closed findings.
