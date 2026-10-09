# Subagent streaming: known issues and follow-ups

Review notes for PR #10 (stream read-only Claude subagent conversations). The
feature is complete and covered by `go test -race ./...` and
`scripts/observer-smoke.py`; the items below are known gaps to address after
merge. Issues 1–3 and 5 were reproduced with tests; 6–9 were found by reading
the code. Not yet verified: an end-to-end run with a real Claude session that
spawns a background `Agent`.

## Open questions

### 1. Subagent limit stops the observer

`internal/streamobserver/subagents.go` (`child`, `listAgents`)

Reaching 256 subagents across all roots, or 1024 entries in one `subagents/`
directory, returns an error and `Run` exits for every observed session. This
is documented in `observer.md` and matches the 64-root limit, but:

- Children are never evicted, so the cap counts every child seen since start,
  including finished ones.
- A resumed session with more than 256 historical `agent-*.jsonl` files exits on
  every start, so "restart entire stream" does not help.
- The cap bounds transcripts read and forwarded, not watched files: the whole
  `subagents/` directory is watched regardless (on macOS, one fd per file).

Real sessions are well below the cap (busiest observed locally: 26), so this is
rare. Proposed: skip children over the cap with one warning per transcript, as
the debug server already does for its 256-link cap, and do the same for the
1024-entry check.

### 2. Historical children never reach a final state

`internal/streamobserver/subagents.go` (`discover`)

Children discovered on disk after their `SubagentStop` already happened (resume,
observer restart) are announced and replayed but never get a terminal state, so
the debug server shows them as active forever. This is the documented "final
lifecycle state is unknown" behaviour; completion is deliberately not guessed
from EOF. Since resuming is common, users will see stale "active" children.

Proposed: send a non-running `unknown` state for children found at attach time.
A later write or `SubagentStart` already flips a child back to `running`.

## Bugs

### 3. Stale stop can complete a restarted child

`internal/streamobserver/subagents.go` (`hook`, `SubagentStart` and `TurnStart`)

If `SubagentStart` arrives while a previous stop is still pending and the
transcript ends in a partial record, the flush cannot reach EOF. The old stop
stays pending with `endAfter` cleared and later emits `turnEnd` + `completed`
against the new run; the next write flips it back to `running`. Requires a
restart inside the 250 ms quiet window, so it is rare. Fix: clear `pendingEnd`
on restart rather than relying on the flush, and share one helper between the
two paths (see 7).

### 5. Renames log a duplicate spawn

`internal/acpdebug/tracker.go` (`subagent_spawned` / `subagent_update`)

`name != "" && ch.Name != name` logs "subagent … spawned by" on every rename. A
child discovered on disk (named by agent ID) and then given its type by
`SubagentStart` logs two spawns. Cosmetic: log "renamed" when a name was
already set.

## Not a bug

### 4. Non-terminal state revives a closed child

`tracker.go` sets a child to `active` on any non-terminal state, even if closed.
The observer never closes children, and reviving one after an observer restart
is the desired behaviour.

## Performance and cleanup

- **6.** `watch.refresh()` runs on every hook and directory event and
  re-resolves every target (up to 64 roots + 64 child stores). Only targets whose
  ancestor chain contains the event path need it.
- **7.** The pending-end flush is duplicated in the `TurnStart` and
  `SubagentStart` paths of `hook`; extract one helper.
- **8.** After a watcher overflow, `watch.recover` and
  `reconcile(allChanges)` both wake every session; drop the wake in `recover`.
- **9.** `hasReplayHistory` JSON-decodes every retained history entry on each
  replay start under the tracker lock; track a flag when recording instead.
