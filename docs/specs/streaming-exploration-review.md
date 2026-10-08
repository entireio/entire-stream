# Streaming exploration review

Reviewed 2026-10-08: `/Users/gtrrz-victor/test/streaming-session`.
Read the scenario descriptions, implementation, hook configuration, and all
three saved `.stream/*.jsonl` files. No live agent session was started or
attached during this review, and no exploratory files were changed.

## Evidence and limits

| Evidence | What it establishes | What remains unverified |
| --- | --- | --- |
| `streamlab/codexwatch.go`, scenario 07, saved 8-record stream | Direct daemon connection implementation; saved user/text previews/final answer, turn state, and unsubscribe marker | No saved native wire trace, tools, approval wait, or original-TUI interaction proof |
| `streamlab/hook.go`, `stream.go`, scenario 02, saved 28-record stream | One prompt, 21 display preview records, one transcript assistant record, stop after flush | No tools, permissions, interrupted turn, or late-attachment boundary in this run |
| Second scenario 02 stream, 30 records | Two preview groups whose text matches two transcript answers | Transcript batch appears roughly 19 hours later; not a usable normal-latency measurement |
| Scenarios 01/03/04/05/06 and their source | Implemented comparison harnesses and proposed exercises | No saved runs for these scenarios were present |

The 28-record Claude run's transcript delivery timestamps are about 0.32–0.60
seconds after its source timestamps. This small sample is not a latency SLA or
proof of token-level transcript delivery. The prototype assigns Codex `src_ts`
at receipt, so its near-zero lag is not a daemon latency measurement. None of
the three saved streams contains a tool event or approval-wait state.

## Implementation decisions

1. **Use the direct Codex daemon attachment as the PoC starting point.** Discover
   `socketPath` via `codex app-server daemon version`; speak JSON-RPC over
   WebSocket on that Unix socket (`ws://localhost/rpc` handshake). Reuse the
   initialize/list/resume/unsubscribe sequence. `app-server proxy` remains an
   alternative, not a second transport to implement immediately. The direct
   approach reuses explored code but couples us to this daemon transport; pin
   and record the tested version. This local WebSocket does not change remote
   ACP HTTP/SSE.
2. **Keep observation passive.** The watcher deliberately leaves daemon requests
   unanswered; the separate driver can answer them. Do not copy the driver's
   auto-approval or assume every server request is an approval. Prefer explicit
   native thread status flags for waiting states. Confirm request broadcasting
   and original-client approval behavior in T1; saved traces do not prove it.
3. **Use Claude hooks as transcript-read triggers and state signals.** Start
   from scenario 01's batch/turn approach inside our foreground process. Use
   `PostToolBatch` when supported, with a tested per-tool-hook fallback. Preserve
   prompt, permission, failure, compaction, and session lifecycle signals.
4. **Keep bounded settling and coalescing, discard detached-flusher machinery.**
   The prototype delays ordinary reads 300 ms and waits for 400 ms of file quiet
   up to 3 seconds at stop/end. Use these as initial experimental values, not
   guarantees. A single in-process reader can coalesce hook bursts and finish
   the final read before forwarding terminal lifecycle state. A known incomplete
   read must produce a diagnostic. No file locks, dirty files, or spawned
   flusher per hook are necessary in the foreground plugin.
5. **Defer Claude `MessageDisplay` previews.** In all three saved Claude message
   groups, joined preview text matches the final text, but display IDs do not
   match transcript message IDs. The prototype viewer merely prints a
   “replaces” annotation; it does not implement identity-based replacement.
   Baseline Claude delivery is therefore batch/turn-level; a long text-only
   answer may appear when the turn finishes. Preview mode remains an optional
   follow-up if that latency undermines the demo.
6. **Move normalization to the server.** The harness writes local normalized
   events, caps text/tool output, and uses toy redaction. These output files are
   behavioral examples, not native ingestion fixtures or an upload contract.
   Preserve native data in the plugin; use parser mapping ideas on the server.
   Collect sanitized native fixtures for the missing cases.
7. **Keep the next-turn boundary as additional work.** The Claude reader starts
   at offset zero when no saved cursor exists. The Codex watcher excludes resume
   history but does not gate events to a newly started turn. Neither establishes
   the spec's strict new-only behavior. Add an in-memory attachment boundary and
   explicit session/turn filtering, including late completions from old turns.

Claude's current [hook reference](https://code.claude.com/docs/en/hooks#messagedisplay)
also documents different display/transcript IDs and that display delivery waits
for the hook. [PostToolBatch](https://code.claude.com/docs/en/hooks#posttoolbatch)
runs after the batch resolves. `PermissionDenied` describes auto-mode denials,
not every manual rejection, and `Stop` does not cover user interrupts; validate
those cases separately. The current display schema uses `turn_id` while this
prototype records `prompt_id`, another reason to pin versions and keep raw data.

## Reuse boundaries and remaining checks

- Adapt daemon discovery/attachment and complete-line transcript reading. Add
  cancellation/deadlines to initialization, pending RPCs, and unsubscribe; the
  prototype's RPC calls wait without deadlines and its watcher waits for a
  signal even after the read loop exits.
- Handle a brand-new daemon thread's `no rollout found` response with a short,
  cancelable attach wait or actionable error. This does not authorize upload
  retries. After attachment, still wait for the next complete turn boundary.
- Do not assume the last loaded thread is the newest; keep explicit selection.
  Filter requests as well as notifications by known session identity. Never
  attribute an unscoped/unknown event to the selected session by default.
- Reuse the scenario prompts for tools, long-running commands, denied approval,
  compaction, and exit. Add mid-turn attachment, interrupted turns, early Ctrl-C,
  transport loss, and delayed final transcript writes.
- Scenario 06 owns an agent's input and permissions and cancels/kills that agent
  on exit. It is a comparison harness, not an observer implementation. Scenario
  04's detached poller is likewise an alternative, not a required component.

T1 and T2 should now confirm these gaps and capture native fixtures rather than
recreate the exploration. Remote ingestion, server parsing, installation, and
the unified status TUI remain unimplemented in the inspected harness.
