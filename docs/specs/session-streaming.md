# Session streaming PoC

Status: proposed PoC design, updated 2026-10-08. Specifications only.

Prove the complete path from an existing Claude Code or Codex session to chat
rendered by a remote Agent Client Protocol server. Use a small installable
Entire plugin, one unified CLI/TUI, and the server/viewer already in this repo.

Confirmed requirements: monorepo organization, Codex daemon subscriptions,
Claude hooks, server-side parsing, **only new content by default**, and the
public namespace **`entire session stream`**. Foreground execution and best-effort
delivery are recommended PoC choices, not existing capabilities.

Confirmed capture choice: **Claude uses transcript batch delivery for the PoC**.
Read and forward new records at tool-batch/turn boundaries; live text previews
are deferred. This does not change Codex's incremental event capture or require
a new ACP batch-upload API.

The [exploration review](streaming-exploration-review.md) records which capture
mechanics already have prototype evidence and which checks remain. Reuse that
work rather than repeat the initial investigation.

## Scope and success

1. Install the locally built plugin and select an existing session from either provider.
2. Capture a new prompt, assistant response, and tool call/result.
3. Send native records to the ACP debug server on another machine.
4. Parse them on the server and update its existing browser chat viewer.
5. Stop streaming while the original agent session continues normally.

One selected session per foreground process is sufficient; two terminals can
demonstrate both providers concurrently. Start with macOS/Linux and record the
provider versions used in the demo. Use a trusted test environment and an
existing SSH tunnel to reach the remote debug server if needed. Its diagnostic
identity handling is not verified authentication; public deployment and account
integration are separate work.

## Fit with the repository

Baseline: `origin/main` at
[`301add4`](https://github.com/entireio/entire-stream/tree/301add415edfe7e8b8d48cdd8dbe3b522b58f317).
This worktree starts from the earlier scaffold; implementation should be based
on the updated main before adding the plugin.

| Existing code | PoC use or addition |
| --- | --- |
| `cmd/acp-debug-server`, `internal/acpdebug` | Keep HTTP/SSE, session lifecycle, tracking, and browser viewer. Add native-record parsing and read-only observation sessions. |
| `cmd/acp-chat`, `internal/acpchat` | Use as a working ACP/viewer reference. It launches/controls agents, so it does not implement observation of existing sessions. |
| `internal/acpchat/mirror.go` | Reuse small transport mechanics where practical; its remote prompt/permission relay is outside observer behavior. |
| `internal/acpclient` | Inspect for reusable JSON-RPC plumbing; daemon observation still needs provider-specific calls. |
| Existing Go module, fixtures, smoke/interop scripts | Extend with focused PoC checks using current build conventions. |
| New `cmd/entire-stream` | Plugin executable entry point. |
| New `internal/stream` | CLI/TUI, capture adapters, local hook handoff, and sender. Start with a few files. |

The viewer and chat harness are now merged into main. No new viewer project,
module split, shared background service, or standalone ingestion service is
required.

The inspected Entire CLI resolves top-level plugin executables, while
`entire session` is already a built-in command. The requested nested interface
needs a small core CLI bridge delegating `entire session stream ...` to the
installed `entire-stream` executable. Keep capture implementation here. Validate
local plugin installation and that bridge in the demo; release automation and
remote distribution can follow.

## CLI and process lifetime

Proposed interface:

```sh
# Unified provider/session picker, then live status
entire session stream --server http://127.0.0.1:8787/acp

# Direct selection; these commands stay running
entire session stream codex:<thread-id> --server http://127.0.0.1:8787/acp
entire session stream claude:<session-id> --server http://127.0.0.1:8787/acp

# Stop an observer from another terminal
entire session stream stop codex:<thread-id>
entire session stream stop claude:<session-id>
```

The URL can be the local end of a tunnel. Allow `ENTIRE_STREAM_SERVER` as the
endpoint default; profiles and a configuration wizard are deferred.

**The command remains running.** It owns the Codex subscription or Claude hook
receiver and the HTTP sender. Closing the terminal stops capture. No Entire
background worker exists or is introduced here. The existing Codex daemon is
the source of events; the foreground plugin forwards them.

After the provider/session picker, show a compact live status screen for the
selected stream. Direct selection opens the same screen. Its unstream action
or Ctrl-C stops the observer; quitting closes it. No multi-session dashboard is
required.

```text
entire session stream   codex:abc123   ~/work/project

Provider     Codex
Source ID    <full native thread/session ID>
Remote ID    <full ACP observation session ID>
Stream       STREAMING                 Running 02:14
Source       Daemon attached            Last event 1s ago
ACP server   Connected                  https://demo.example/acp
Session      Turn active                Updated 1s ago
Forwarding   142 records sent · 3 pending · 0 failed
Last send    1s ago                      86 KB sent
Viewer       <session viewer URL>

12:04:10  SENT    user input             "Fix the failing test…"
12:04:11  SENT    assistant text delta   "I'll check…"
12:04:12  SENT    tool event             command started
12:04:13  ERROR   upload failed          connection closed

[s] Stop streaming   [q / Ctrl-C] Stop and exit
```

The rows illustrate the layout; after an upload failure the actual screen
changes to `ERROR / INCOMPLETE` and capture stops, following the PoC failure
policy. Keep the latest error visible.

- **Session identity:** keep the provider, full source session ID, and full
  remote ACP session ID visible and selectable for copying. Wrap long IDs
  instead of truncating them. The source ID is the native Codex thread ID or
  Claude session ID used in stream/stop commands. The remote ID identifies this
  observation run and changes after a restart; show `pending` until the server
  assigns it. Include both IDs in non-TTY startup output alongside the viewer
  URL when available.
- **Stream:** connecting, waiting for next turn, streaming, error/incomplete,
  or stopped. Streaming means capture is enabled, even when the agent is idle.
- **Source:** Codex daemon attachment, or Claude hook receiver ready with last
  hook time. A ready receiver does not prove that Claude is running or that
  hooks are installed correctly; silence alone is not a disconnection.
- **ACP server:** connecting, connected, or disconnected based on transport
  observations, with endpoint and last error. No separate monitoring service.
- **Session:** unknown, idle, turn active, waiting for approval, waiting for user
  input, failed, or ended, based on explicit provider
  lifecycle events. Show when the state was last observed. Do not infer idle or
  ended solely from a lack of events.
- **Forwarding:** native records sent, pending, and failed; bytes sent and time
  since the last successful send. Count sent only after HTTP acceptance. An
  ambiguous failure is labelled delivery unknown, not confirmed lost.
- **Recent activity:** a bounded tail of about 10 events with time, send status,
  native event kind, and an optional short text/tool preview when available
  directly in the payload. Do not reconstruct a second chat UI in the plugin.

Label counters as **records**, not chat messages: multiple text deltas can
belong to one message. `Sent` means accepted by the HTTP endpoint, not parsed,
rendered, or durably stored. The viewer link is where the operator verifies the
rendered chat. These indicators use information already available in the
capture/sender loops; they do not require new server receipt APIs. When output
is not a TTY, print status changes and event lines without screen redraws.

Use one small local Unix socket per active stream for hook handoff and
cross-terminal stop. An ephemeral, current-user-only registry maps session
references to sockets; it contains no transcript queue. Refuse duplicate active
streams and handle stale entries. This is plumbing owned by the foreground
command, not a service or general-purpose worker protocol.

Stopping ends capture and discards unsent memory buffers. It cannot recall
in-flight or accepted content. Detach only the observing connection; never
cancel a turn, answer an approval, or terminate the agent/daemon.

## Capture adapters

### Codex

Start from the explored direct daemon connection: discover `socketPath` using
`codex app-server daemon version`, then connect JSON-RPC over WebSocket through
that Unix socket (`ws://localhost/rpc` handshake). Use `thread/loaded/list` and
`thread/list` for discovery without assuming their ordering identifies the newest
session. The earlier inspected CLI was 0.160.1; record the actual version used
to validate the adopted connection. `codex app-server proxy` remains an
alternative if it provides a better supported boundary; do not implement both
paths for this PoC. Remote delivery still uses ACP HTTP/SSE.

Subscribe using `thread/resume` with the native thread ID, no configuration
overrides, and `excludeTurns` where supported. `thread/read` is not a
subscription; no `thread/subscribe` method was established. Preserve native
notification methods, parameters, thread/turn/item IDs, deltas, completions,
and timestamps. The CLI reference uses the thread ID, not its root session ID.

On stop use `thread/unsubscribe` for the observing connection and close that
connection. Sessions outside the shared daemon are unsupported in the PoC; launching
a private app-server does not establish access to them.

Use bounded, cancelable initialization and RPC waits. A newly loaded thread can
return `no rollout found` before its first turn is saved: show an attach-wait
state with a bounded retry of that specific failure, then wait for the next
turn after successful attachment. This is not upload retry or history replay.
Surface source disconnection rather than leaving the process waiting for Ctrl-C.
Never answer daemon approval requests; the source client remains responsible.
Use native status flags for approval/user-input states, and correlate events to
the selected thread/turn instead of treating all requests as approvals.

**Remaining feasibility check:** build on scenario 07's code and saved text run.
Attach two clients to a disposable daemon session.
Confirm new user/assistant/tool events reach the observer without taking
approval ownership, changing configuration, or interfering with the original
client. Establish this before building more UI or process management.

### Claude Code

Use `SessionStart` for local discovery of session ID, cwd, and transcript path.
Start from the explored transcript-trigger approach: `UserPromptSubmit`,
`PostToolBatch`, `PermissionRequest`, `PermissionDenied`, `Stop`, `StopFailure`,
`PostCompact`, and `SessionEnd`. Pin support; if `PostToolBatch` is unavailable,
use tested `PostToolUse`/`PostToolUseFailure` triggers. Permission/failure hooks
are observation signals only: return promptly without approval decisions or
blocking output. Do not equate auto-mode `PermissionDenied` with all manual
rejections, or assume `Stop` fires on user interruption.

An internal plugin hook command forwards hook JSON over the local socket and
returns promptly if no stream is active. Remote HTTP runs in the foreground
sender so network delays do not hold up hooks. Setup merges these hook entries
with existing settings; removal affects only the plugin's entries.

Hooks alone are not the full conversation. The foreground process reads complete
newly appended JSONL objects from `transcript_path`, tracking a byte offset in
memory. Coalesce hook bursts in one reader; use the prototype's 300 ms delayed
read and terminal settle window (400 ms quiet, up to 3 s) as initial values to
validate. Keep partial lines until complete. Read final records before forwarding
the corresponding stop/end state; do not let a delayed stop overwrite a newer
turn's state. File replacement/truncation or a known incomplete read becomes a
visible error. Keep this in the foreground process; do not copy detached
flushers, persisted cursors, or filesystem locks from the comparison harness.

Claude content is batch/turn-level by agreement: a long text-only answer
may appear at turn end. `MessageDisplay` gives earlier previews, but its display
IDs differ from transcript IDs and its handler sits on the display path. Defer
it and `PreToolUse` running-tool previews until their immediacy justifies the
extra reconciliation. The status screen can show observed activity meanwhile.

Discover sessions registered after hook setup. For an existing session that
predates setup, allow `--transcript <path>` as a PoC fallback and verify its
session identity. Validate that the running Claude session has the required
hooks loaded; if it does not, explain that setup/resume is needed. Forward
native records and lifecycle hooks. Child sessions require separate selection.

### Only new content

Use a simple **next-turn boundary**: once attachment is ready, capture starts
with the next user turn. If a turn is already in progress, show
`waiting for next turn` and omit that turn entirely. This trades mid-turn
attachment for a clear, testable boundary.

For Claude, establish the transcript offset and begin at the next prompt hook
and corresponding new user record. For Codex, discard resume history and wait
for the next turn start. Restrict subsequent records, including completed items,
to eligible turns; old snapshots must not leak into the stream. Validate source
ordering on the pinned versions. No history/backfill flag is required. A manual
restart establishes a new boundary and remote observation session.

## Delivery and rendering

The [ingestion agreement](acp-session-ingestion.md) defines the minimal native
envelope over existing ACP HTTP/SSE. The server parses provider data into its
viewer. Captured user text is data; never submit it as `session/prompt`.

Use a bounded memory queue and ordered sends. On disconnect, overflow, or
ambiguous send failure, mark the stream incomplete, stop capture, and require a
manual restart. Do not automatically retry uncertain uploads. There is no disk
outbox, replay negotiation, or durable receipt RPC. HTTP 202 means transport
acceptance; rendered content is evidence of successful parsing.

Add a small server capability flag for native ingestion so a logging-only
endpoint cannot appear to support the PoC. Mark observed sessions read-only and
disable their viewer prompt/approval controls. The plugin does not advertise
`_meta.entire.relay: true`.

The examined Entire UI source needs the following data:

| Chat content | Native data needed by the server |
| --- | --- |
| User/assistant text | Message/item identity, role, text/deltas, available timestamps |
| Tool calls/results | Call ID, name, input, output/error, completion status, order |
| Stable timeline | Session/thread and turn identity, ordering, message/tool correlation |
| Richer content, deferred | Images, skills, model/usage, checkpoints, file summaries |

Demonstrate text and tools, including an error result. Preserve native payloads;
render unsupported blocks as placeholders. Use receive time only if source time
is absent and label the approximation. Reconcile deltas with completed items
instead of displaying the same response twice.

Produce a small server-side sample matching the Entire UI's `TranscriptMessage`
text/tool fields: `id`, `role`, `content`, `timestamp`, and optional `toolCalls`.
The debug viewer is sufficient for live validation. Integrating the deployed
entire.io page and its refresh behavior is separate work. The linked example
page was inaccessible during research; these findings come from source code.

## Alternatives and when to revisit

Effort is relative to the shared capture/parser work, not a calendar estimate.

| Decision | PoC choice and benefit | Alternative: benefit and cost | Revisit when |
| --- | --- | --- | --- |
| Runtime | Foreground: low effort, direct logs | Per-session detached process allows terminal closure, with medium launch/cleanup cost. Shared worker or OS service supports centralized/unattended operation at higher coordination and supervision cost. | Background execution is required. |
| Delivery | Memory buffer: low effort, visible failure | Disk outbox plus deduplication tolerates outages at medium cost; durable receipts require persistent server storage and recovery work. | Record loss becomes unacceptable. |
| Ingestion | Native metadata: small change to existing relay, server owns parsing | Dedicated extension RPC offers explicit ingestion semantics with more contract work. Client normalization reaches ordinary viewers sooner but moves provider parsing into the plugin. | Ingestion becomes a supported API or parsing ownership changes. |
| Claude handoff | Local socket keeps HTTP out of hooks and shares the sender | Direct hook HTTP removes the receiver but couples hooks to network latency/failure. | Avoiding a running Claude collector becomes a priority. |
| Claude immediacy | Transcript batches keep one authoritative content source | `MessageDisplay`/tool previews show activity earlier but require provisional/final reconciliation and fast hooks. | Batch/turn latency undermines the demo. |
| Transport/layout | Existing HTTP/SSE and Go module minimize integration work | WebSocket or separate modules add compatibility/release independence and extra integration work. | A concrete consumer or dependency requires them. |

A foreground capture loop can later run inside a detached process. Keep capture
and sending separate enough for that change without implementing a service
abstraction now.

## Implementation order and demo acceptance

See the [implementation tasks](session-streaming-tasks.md) for the actionable
breakdown, dependencies, and completion criteria.

1. Reuse the explored capture paths; validate remaining approval, tool, timing,
   and new-only gaps on disposable sessions. Capture native fixtures.
2. Build one foreground path through native ingestion to the existing viewer;
   add the second provider using the same envelope.
3. Add the small picker/status UI, stop, hook setup, and local plugin install/
   core CLI delegation.
4. Demonstrate both providers against a server on another machine.

Success requires a new prompt, assistant response, tool input/result, error,
and turn completion from each provider in the viewer. Existing history and an
in-progress turn are excluded. The parsed sample matches the Entire text/tool
model. Start/stop leaves the source session and approval handling usable. A
forced network failure is visible; restart begins a fresh stream.

Use fixtures for parser reconciliation and focused checks for new-only filtering
and stop isolation. Reuse existing smoke/interop checks for transport changes.
Record versions, demo steps, and gaps. Benchmarks, unattended recovery, release
pipelines, and elaborate TUI features are outside PoC acceptance.

## Sources

- [Server, viewer, and harness](https://github.com/entireio/entire-stream/tree/301add415edfe7e8b8d48cdd8dbe3b522b58f317).
- [Entire plugin dispatch](https://github.com/entireio/cli/blob/627d691cc58c1375354ddf8f6deb601f109d1016/cmd/entire/cli/plugin.go).
- [Entire transcript types](https://github.com/entirehq/entire.io/blob/7c80307d197d32ed844c1c7a094aa4a0e335726a/frontend/src/data/sessions/sessionTranscript.ts) and [timeline adapter](https://github.com/entirehq/entire.io/blob/7c80307d197d32ed844c1c7a094aa4a0e335726a/frontend/src/components/sessions/timeline/sessionTimelineAdapter.ts).
- [Codex app-server](https://learn.chatgpt.com/docs/app-server); daemon behavior also inspected in installed CLI 0.160.1 and its generated schema.
- [Claude hooks](https://code.claude.com/docs/en/hooks).
