# Session streaming PoC — implementation review v3

Review version: **3**. Date: **2026-10-09**.
Reviewed branch: `cli-plugin-stream-session`.
Reviewed commit: **`69264d1aaccbcdbf204793041097320457b2b2ce`**.
Runtime fix inspected: `d05dee5`.
Previous review: [v2](session-streaming-review-v2.md).

## Verdict

**One remaining correction: SS-004 is partially fixed.** Six findings are
closed. Both exact v2 reproductions now pass, as do the regular repository
checks. The incomplete-record guard still incorrectly excludes an unfinished
first eligible record and reports normal source completion without its content.

The changes remain appropriately small for the PoC: one production file plus
tests and the tracker. No redesign or production infrastructure is needed.

## Findings carried forward

| ID | Priority | v3 status | Evidence |
| --- | --- | --- | --- |
| SS-001 | P1 | **Fixed** | Original slow-server reproduction passes; natural-end delivery, refusal/deadline, operator stop, and Codex closure tests pass in the full suite. |
| SS-002 | P1 | **Fixed** | Eligible prompt IDs are retained until the first matching record opens capture. Original setup-boundary and v2 interrupted-first-turn reproductions pass three times each. Existing unmatched-prompt, pre-boundary, and handshake tests also pass. |
| SS-003 | P1 | **Fixed** | Atomic ownership code unchanged; original concurrency reproduction and suite ownership/stale-recovery tests pass. |
| SS-004 | P2 | **Partially fixed; open** | Stop now errors on an unfinished answer after capture has started; both v1 and v2 reproductions pass. An unfinished first eligible user record bypasses the guard, as detailed below. |
| SS-005 | P2 | **Fixed** | Original PTY SIGTERM reproduction passes against a newly built binary; full suite includes capture, stopped, and error-screen cases. |
| SS-006 | P2 | **Fixed** | Original stale Stop reproduction and suite stale-terminal tests pass. |
| SS-007 | P2 | **Fixed** | `mise run lint` passes with zero issues. |

## Required correction

### SS-004 — Distinguish excluded history from an unfinished first eligible record

**Location:** [claude.go](../../internal/stream/claude.go), lines 240–260,
particularly `if r.started && r.unfinished() > 0`.

`r.started` means that the reader has consumed a **complete** eligible user
record. It does not establish whether an unfinished record belongs to history.
The new guard assumes every tail before `r.started` becomes true is excluded.
Consequently, an eligible first user record that remains incomplete at the
terminal deadline is silently discarded too.

**Reproduced three times with `-race`:**

1. Start with an empty transcript and wait for readiness. There is no history
   or pre-attachment partial line.
2. Deliver UserPromptSubmit for `p1` and wait for its admission.
3. Append an unfinished user record explicitly identifying session `s1` and
   prompt `p1`.
4. Deliver SessionEnd and leave the record unfinished beyond the settle bound.

After approximately 3.04 seconds, the source returns `errSourceEnded`, emits
both hooks, and delivers **zero transcript records**:

```text
first eligible record silently lost: err=the source session ended transcript=[] hooks=2
```

The run loop treats `errSourceEnded` as natural completion and can return
success after those hooks are accepted. The first user record can never be
delivered after the source has exited. This is synthetic evidence of the
terminal guard's behavior; a live Claude disk-write failure was not induced.

The exact v2 case (complete user record followed by an unfinished assistant
record at Stop) is fixed. This remaining case concerns the same promised
incomplete-delivery behavior at its first-record boundary, not a request for
recovery or stronger delivery guarantees.

**Smallest fix:** distinguish a tail belonging to excluded pre-attachment
content from an unfinished first eligible record. Do not equate
`!r.started` with proof that the bytes are history. Retain the existing
bounded wait and fail visibly before forwarding clean completion when an
eligible record remains unfinished. Keep genuinely excluded old tails from
causing false failures.

**Acceptance:**

- The attached reproduction reports incomplete within the existing bound and
  does not forward SessionEnd over the missing eligible record.
- Completing that first record within the bound delivers it before completion.
- An old partial line present at attachment remains excluded; the existing
  pre-attachment, in-bound answer completion, Stop, and SessionEnd tests pass.
- The v1/v2 regressions and repository checks remain passing.

## Independent verification

| Check at reviewed commit | Result |
| --- | --- |
| `go test -race -count=1 ./...` | PASS, all packages including binary end-to-end tests |
| `scripts/with-server.sh scripts/smoke.sh` | PASS |
| `mise run test:interop` | PASS |
| `mise run lint` | PASS, zero issues |
| Combined v1/v2 review overlay, `-race -count=3 -timeout=60s` | All seven tests PASS on all three runs |
| Original `tui_sigterm.py` against a fresh binary | PASS |
| v3 first-record reproduction, `-race -count=3 -timeout=20s` | FAIL on all three runs |

As in v2, the v1 queued-hook reproduction's first readiness wait was changed
only in a temporary copy from STREAMING to WAITING FOR NEXT TURN. All final
assertions were retained. The v2 tests were run unchanged. The current normal
suite also covers the additional within-bound completion and pre-attachment
checks added by the implementer.

No production code or implementation tracker was changed during review.
Earlier review artifacts were preserved; v2 files were already untracked when
this review began. No live provider sessions were attached, and the separate
core CLI bridge was not retested. Socket/toolchain checks ran with the required
sandbox permissions; the initial toolchain sandbox errors were not counted as
product failures.

## Reproduction

The [v3 regression](repro-v3/stream_regressions_test.go.txt) reuses the existing
test helpers and is stored as text to keep the regular suite unchanged.
Run from the repository root:

```sh
python3 - <<'PY'
import json
from pathlib import Path
root = Path.cwd()
overlay = {"Replace": {
    str(root / "internal/stream/review_v3_test.go"):
    str(root / "docs/reviews/repro-v3/stream_regressions_test.go.txt")
}}
Path("/tmp/entire-stream-review-v3-overlay.json").write_text(json.dumps(overlay))
PY
go test -race -overlay /tmp/entire-stream-review-v3-overlay.json \
  ./internal/stream -run TestReviewV3 -count=3 -timeout=20s
```

## Scope for the next iteration

Close the one remaining terminal-boundary case with a local fix and focused
tests. Update the tracker with actual commit IDs and results. Preserve reviews
v1–v3; the next independent assessment is v4.

The remote demo waiver and previously disclosed provider/media limitations
remain accepted. No additional live demo, service, durable queue, automatic
recovery, or broad refactor is requested by this review.
