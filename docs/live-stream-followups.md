# Live stream follow-ups

What is left after [the Claude live stream](specs/claude-live-stream.md)
([plan](specs/claude-live-stream-plan.md)). Each item says what, why, and
where it goes, following [the architecture](live-stream-architecture.md).

1. **Redaction.** Required before any non-local environment. What: redact each
   complete transcript line (`redact.JSONLBytes`) before the adapter sees it;
   later a CLI helper that applies the repo's settings. Why: content is sent
   unredacted today, so secrets in prompts or tool output reach the server.
   Where: `sessionsource`, before `Feed`; bump `sessionsource.Format` (streams
   restart once).

2. **Lifecycle markers from the CLI adapter.** What: `turn.start`, `turn.end`
   and `subagent.spawned` events, with `subagent.spawned.toolCallId` linking a
   child session to the `tool_use` that launched it (the key checkpoints use).
   Why: the viewer shows no turn or subagent cards, and live subagents can't
   be matched to stored ones. Where: the CLI's `transcript` adapter returns
   markers next to records; `sessionsource` turns them into events; format
   bump; agent packages unchanged.

3. **Heartbeat.** What: a seq-less liveness signal for open sessions. Why:
   open sessions silent for more than 1 h drop out of the session list (still
   reachable by ID). Where: entire-api first (the server side's empty-batch
   proposal), then `livestream`, outside the seq space.

4. **Images.** What: stream image content. Why: inline base64 would bloat
   records and hit the size caps, so images are not streamed. Where: follow
   the CLI's image externalization in its adapter; `sessionsource` only if the
   records change shape.

5. **Pin the CLI to a v0.11.7 nightly.** What: `go.mod` pins the pushed,
   unmerged CLI branch `victor/export-jsonl-adapter` by its pseudo-version
   (commit `2c19bfcc7`); once it merges, pin the first v0.11.7 nightly built
   from the merge. Why: the branch commit can be rewritten or deleted before
   the merge. Where: `go.mod` (the format string changes, so streams restart
   once).

6. **`Retry-After` and jitter.** What: honour `Retry-After` on 429/503 and add
   jitter to the backoff. Why: the backoff (250 ms doubling to 10 s) ignores the
   server's hint, and many clients after an outage retry in lockstep. Where:
   `livestream` (`Stream.retry`, `Client.backoff`).

7. **A refused stream is resumed on every run.** What: remember a terminal
   refusal (`stream_superseded`, `session_too_large`, other 4xx) in the stream
   state, and decide per code whether a later run skips the session or starts
   a new stream. Why: the state entry stays open, so every restart resumes the
   refused stream and is refused again, with the same message. Where:
   `livestream` (state entry and `begin`).

8. **`begin` rereads the transcript under the client mutex.** What: position
   the source (`ResetTo(lastAck+1)`, which rereads from line 1) outside
   `Client.mu`. Why: resuming a large session blocks every other `Open` until
   the reread ends. Where: `livestream.Client.Open`/`begin`.

9. **Viewer deep link.** What: print each session's entire.io viewer URL.
   Why: the live link is the API's event stream URL, or `--viewer URL` plus
   the session ID, since the viewer has no per-session URL yet. Where:
   `livecmd` (`liveLink`), once the viewer has one.

10. **Delete the ACP prototype path.** What: `cmd/entire-stream` (`entire
    stream`), `internal/streamcmd`, `internal/claudehooks`,
    `internal/streamobserver`, `internal/stream`, `acp-debug-server`,
    `acp-chat`, and the README's ACP sections; `internal/archtest`'s
    prototype list and its installer and opt-in coexistence tests go with
    them. Why: two paths stay to maintain. They no longer interfere: each has
    its own opt-in variable (`ENTIRE_LIVE` for `entire live`,
    `ENTIRE_STREAM` for `entire stream`), so with both hook sets installed in
    `.claude/settings.local.json` every Claude hook runs both commands, but
    each posts only to its own observer. Where: once this path replaces it;
    Pi and Codex still stream only through it, so they need agent packages
    here first.

11. **Large snapshots stall without `Accept: text/event-stream`** (for
    entire-api's owners). What: the viewer stream's `snapshot` frame of a
    large session (phase 7's large-output check, a 432 000-byte tool output)
    didn't arrive when the request had no `Accept: text/event-stream`; with
    it, it did. Why: a client that leaves the header out hangs without an
    error. Where: entire-api's viewer stream handler.

12. **Human check of the interactive TUI.** What: run `entire live claude`
    interactively and check Claude's TUI, permission prompts, Ctrl-C and
    `/resume` behave exactly as without it. Why: the end-to-end runs used
    `claude -p` (exit code, arguments and stdio checked); a TUI can only be
    judged by a person. Where: the plan's phase 7 item; fix in `livecmd`
    (`launch`) if anything differs.

13. **An unknown `--context` is retried, not refused.** What: treat `entire`
    failing because the context isn't saved like a missing login (fail before
    Claude starts). Why: today it is reported as transient ("retrying while
    streaming"), with the CLI's own hint (`entire auth contexts`), and the
    observer keeps retrying. Where: `entireapi` (`fetchToken`).

14. **Restore an ended session's subagents.** What: when an ended root is
    restored from the hook state (its `session.close` wasn't acked before the
    observer stopped), also restore the subagents that had reported their
    stop and end them. Why: only the root's tail and close are resent; an
    ended subagent whose final flush failed stays open on the server. Where:
    `claude` (hook state, `restore`).
