# Session streaming PoC — implementation review v4

Review version: **4**. Date: **2026-10-09**.
Reviewed branch: `cli-plugin-stream-session`.
Reviewed commit: **`ca19fe43ed41242400766e502dde9756385edd59`**.
Runtime fix inspected: `ba3ee87`.
Previous review: [v3](session-streaming-review-v3.md).

## Verdict

**Accepted for the agreed PoC scope. All seven review findings are closed.**
The last incomplete-first-record case now fails visibly before forwarding
terminal completion. All eight accumulated review reproductions pass across
three race-enabled runs, and the repository checks pass. No additional
required fixes were identified in this iteration.

This closes the correctness findings from reviews v1–v3. The assessment retains
the recorded remote-demo waiver and the provider limitations below; it does
not establish production readiness or independently repeat the live demos.

## Findings carried forward

| ID | v4 status | Verification |
| --- | --- | --- |
| SS-001 — final delivery on natural completion | **Fixed** | Original slow-server reproduction passes; full suite covers bounded natural-end delivery, failed delivery, operator discard, and Codex closure. |
| SS-002 — Claude attachment and first eligible turn | **Fixed** | Original attachment-boundary and v2 interrupted-first-turn reproductions pass. Existing unmatched-prompt, delayed-handshake, and history-exclusion tests pass. |
| SS-003 — atomic session ownership | **Fixed** | Original simultaneous-start reproduction and the suite's ownership/stale-recovery checks pass. |
| SS-004 — incomplete terminal transcript | **Fixed** | Original assistant-tail, v2 Stop, and v3 first-user-record reproductions pass. New tests cover first-record completion within the bound and deadline failure at both Stop and SessionEnd. |
| SS-005 — cancellation of finished TUI | **Fixed** | Original PTY reproduction passes against a fresh binary; suite also covers capture, stopped, and error-screen cancellation. |
| SS-006 — stale lifecycle status | **Fixed** | Original stale Stop reproduction and suite stale-terminal tests pass. |
| SS-007 — required lint gate | **Fixed** | `mise run lint` passes with zero issues. |

## Assessment of the last fix

The production change is a small guard adjustment in
[claude.go](../../internal/stream/claude.go), around line 244. Terminal settling
now checks unfinished bytes once an eligible prompt has been admitted, even
when its first complete user record has not yet been read. It excludes the
line already partial at attachment using the existing `r.skip` flag.

The flag's lifetime matches that purpose: attachment sets it when the old
file ends mid-line, and reading that line's eventual newline clears it while
discarding the old record. An unfinished eligible record following that line
therefore receives the incomplete-delivery check. No new capture mechanism,
retry policy, or infrastructure was introduced.

The added `TestFirstEligibleRecordAtTerminalHook` exercises both Stop and
SessionEnd after an old partial line completes: a new first record completed
within the bound is delivered before the terminal hook; one remaining partial
fails within the existing bound without that hook. The unchanged v3 reproducer
also verifies the empty-transcript case. Existing pre-attachment partial-line
coverage continues to pass.

## Independent verification

All checks below ran against the reviewed commit, rather than relying on the
implementer's tracker.

| Check | Result |
| --- | --- |
| `go test -race -count=1 ./...` | PASS, all packages including binary end-to-end tests |
| Combined v1/v2/v3 overlay: `go test -race -overlay /tmp/entire-stream-review-v4-overlay.json ./internal/stream -run TestReviewV -count=3 -timeout=75s` | PASS, all eight tests on all three runs |
| `scripts/with-server.sh scripts/smoke.sh` | PASS |
| `mise run test:interop` | PASS |
| `mise run lint` | PASS, zero issues |
| Fresh `go build -o /tmp/entire-stream-review-v1 ./cmd/entire-stream`, then `python3 docs/reviews/repro-v1/tui_sigterm.py` | PASS |
| `git diff --check` | PASS |

The combined overlay reused the preserved review artifacts. As documented in
v2/v3, only the v1 queued-hook test's initial readiness wait was corrected in
a temporary copy from STREAMING to WAITING FOR NEXT TURN. Its final assertions
were retained; v2 and v3 tests were unchanged. No additional failing-test
artifact is needed for v4.

## Accepted limitations and scope

- This iteration used synthetic transcripts, disposable servers/sockets, and
  the built binary. No live Claude/Codex session was attached or interrupted.
  Earlier live demo evidence remains the implementer's evidence.
- The guard is conservative: after an eligible prompt, a new unfinished tail
  outside the original pre-attachment partial line causes a visible failure.
  If it actually belongs to a late write from an excluded old turn, a manual
  restart may be needed. This disclosed tradeoff is acceptable for the PoC;
  the review does not require parsing arbitrary partial JSON to prove ownership.
- A final record completing after the settle bound still requires manual
  restart. There is no durable replay or automatic recovery.
- The remote-machine demo waiver remains accepted. The separate core CLI
  bridge and remote tunnel were not retested this iteration.
- Previously disclosed limitations remain: delayed Claude interruption/denial
  detection, richer-media rendering limits, and Codex natural closure tested
  through replay rather than induced by quitting the live TUI.

No production files or implementation tracker were modified during review.
Reviews v1–v3 and their reproductions were preserved; v2/v3 files were already
untracked at the start. This document records review sign-off at the commit
above. Further work should be driven by PoC feedback rather than another
correctness-fix iteration for these findings.
