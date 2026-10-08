# Session streaming PoC — implementation tasks

Status: implementation pending; T1/T2 have existing exploratory evidence and
are scoped to the remaining validation gaps.

Based on the [PoC specification](session-streaming.md) and
[ingestion agreement](acp-session-ingestion.md). Deliver the whole path from an
existing agent session to rendered remote chat before investing in UI polish.
These are implementation tasks, not a proposal for background infrastructure.

Use the [exploration review](streaming-exploration-review.md) as the starting
point. The local `streamlab` harness contains reusable daemon attachment and
transcript-read mechanics. Its saved streams demonstrate text behavior, but
are normalized output rather than native fixtures; tools, approvals, and the
strict next-turn boundary still need confirmation.

Agreed scope: implement Claude transcript batches; leave `MessageDisplay` live
previews out of the PoC. Codex continues to forward incremental native events.

## Guidance for implementation agents

**This is a PoC to validate the feature idea. Keep it simple.** Follow the
[agent guidance](../../AGENTS.md): reuse existing code, finish the end-to-end
path before polish, and implement only what the demo and current task require.
The detailed acceptance criteria define observable behavior; they are not a
request for a framework or production infrastructure. Preserve new-only capture,
passive observation, stop controls, and visible failures. Record limitations and
defer hardening once the task's PoC criteria pass.

## Starting point

Before coding, bring the implementation branch onto main with the existing
server, viewer, and chat harness, preserving the specification work.
The researched baseline is `301add415edfe7e8b8d48cdd8dbe3b522b58f317`.
Run the existing checks once to establish a baseline. Keep the existing Go
module and build conventions; do not reorganize the monorepo.

## Task map

| Task | Deliverable | Depends on | Location |
| --- | --- | --- | --- |
| T1 | Confirm remaining Codex observation gaps | Baseline and existing scenario 07 | Adapted probe/native fixtures in this repo |
| T2 | Confirm remaining Claude capture gaps | Baseline and existing scenarios 01–05 | Adapted probe/native fixtures in this repo |
| T3 | Foreground command and ACP ingestion connection | T1, T2 | `cmd/entire-stream`, `internal/stream`, `internal/acpdebug` |
| T4 | Codex session to rendered chat | T3 | `internal/stream`, `internal/acpdebug` |
| T5 | Claude session to rendered chat | T3 | `internal/stream`, `internal/acpdebug` |
| T6 | Stop controls and visible failure behavior | T4, T5 | `internal/stream` |
| T7 | Unified picker and streaming status TUI | T6 | `internal/stream` |
| T8 | Local plugin installation and Entire CLI bridge | T3; final check after T7 | This repo and the core Entire CLI repo |
| T9 | Remote end-to-end demo and runbook | T1–T8 | Existing test scripts and documentation |

Recommended sequence: validate both sources, connect the transport, finish
Codex end to end, add Claude, then finish controls, TUI, installation, and the
remote demo. T1/T2 can proceed independently, as can T4/T5 after T3. T8's bridge
can be developed once argument handling is stable. These are dependency options,
not a requirement to staff parallel work.

## T1 — Confirm remaining Codex observation gaps

**Work:** adapt `streamlab/codexwatch.go` from scenario 07 rather than writing a
new probe. Use its daemon socket discovery and direct WebSocket attachment with
a disposable source session and second client. Check discovery, `thread/resume`,
history exclusion, notification coverage, and `thread/unsubscribe`. Record the
working Codex version and invocation. Save small sanitized native fixtures for a
prompt, assistant text/deltas/completion, tool input/result/error, and turn end.

**Done when:** the second client receives the next turn, while the original
client continues to control prompts and approvals. Detaching affects only the
observer. The experiment identifies how to omit history and a turn already in
progress, including any late completion records from that turn.

Specifically cover the missing tool/approval traces, manual approval denial,
source disconnection, early Ctrl-C, and a new thread with no saved rollout.
Verify bounded cancelable attach/unsubscribe and request/notification session
filtering. Keep the driver's auto-approval code out of the observer; do not
assume all incoming daemon requests are permission requests.

**Gate:** if safe observation or required event coverage fails, document the
specific limitation and adjust the spec before building around that assumption.
Do not substitute a private app-server that cannot observe the original session.

## T2 — Confirm remaining Claude capture gaps

**Work:** reuse the existing hook/transcript harness and scenario prompts. Start
with transcript triggers, including `PostToolBatch` and permission/failure/
compaction events; test a per-tool fallback only if required by the pinned
version. Record native hook payloads and transcript timing for tools, long-running
commands, denied approval, user interruption, compaction, and session exit.
Determine when running sessions load hook changes. Save sanitized native
transcript/hook fixtures; the existing display-mode logs do not supply them.

**Done when:** the next prompt and its complete response/tool records can be
identified without uploading earlier history. The experiment establishes how
to handle partial lines and delayed writes with a bounded reread, how to discover
the session, and when setup/resume is needed for an existing session. Hooks do
not alter the original session's prompts, tools, or approvals.

Validate the explored delayed-read/settle values rather than promising fixed
latency. Exercise concurrent hook bursts and final writes after stop. Record
that baseline text delivery can wait until turn end; display previews are not
required. Verify next-turn filtering from an existing nonempty transcript;
the prototype's initial zero offset does not satisfy it.

**Gate:** explicitly record any missing coverage or timing assumption. A hook
notification without the corresponding complete transcript is not sufficient.

## T3 — Build the foreground command and ACP path

**Work:** add `cmd/entire-stream` and a small `internal/stream` implementation.
Accept a provider-qualified session reference, `--server`, and
`ENTIRE_STREAM_SERVER` (the flag takes precedence). Run one stream in the
foreground. Implement initialize, connection/session SSE, `session/new`, ordered
record POSTs, and bounded best-effort shutdown using existing transport code
where practical. Keep native records in the agreed metadata envelope.

On the server, add capability/version handling, observation-session metadata,
envelope validation, and provider parser dispatch. Preserve the full source ID
and returned remote ID. Mark observation sessions read-only, suppress their
viewer controls, and reject actionable remote requests for them. Keep existing
interactive `acp-chat` sessions working.

**Done when:** a fixture sender completes the handshake, creates an observation
session, and reaches the server's native ingestion entry point. Missing capability,
invalid association/version/kind, and oversized records have visible errors.
SSE RPC correlation works independently of HTTP 202. Ctrl-C closes only this
command's resources. This task proves transport; rendered chat is T4/T5.

**Checks:** extend existing interop/smoke coverage for the added contract and
read-only behavior. Do not create another transport implementation or receipt API.

## T4 — Complete Codex to rendered chat

**Work:** turn the T1 probe into the Codex capture adapter. Support direct
selection and expose discovered daemon sessions for the later picker. Attach,
wait for the next turn, and forward only eligible native notifications through
T3. Detach cleanly on Ctrl-C. Add the server's Codex parser and feed its output
into the existing tracker/viewer.

Preserve native waiting-state flags without answering daemon requests. Replace
the prototype's unbounded RPC waits and signal-only lifetime with cancelable
waits and source-disconnection handling.

**Done when:** a live selected Codex session produces a new prompt, assistant
response, tool input/result/error, and turn completion in the browser. History
and the in-progress turn are absent. Deltas and completed items produce one
answer, with stable identities and correlated tools. The original client's
approval handling remains intact after attachment and stop.

**Checks:** use T1 fixtures for filtering and parser reconciliation; include a
server-produced sample matching the Entire text/tool transcript fields. This
is the first complete vertical slice; demonstrate it before polishing the TUI.

## T5 — Complete Claude to rendered chat

**Work:** add hook setup/removal that preserves other settings, local discovery,
the short-lived internal hook command, and a current-user-only local socket
owned by the foreground stream. Hooks return promptly when no stream is active;
they never perform remote HTTP. Read complete new transcript records with an
in-memory offset and the next-turn boundary validated in T2. Support the
`--transcript` fallback with identity validation and actionable missing-hook
guidance. Add the server's Claude parser.

Coalesce reads inside this foreground process, without detached flushers or
persisted offsets. Final transcript records precede terminal lifecycle state
after bounded settling; guard against a late stop from an earlier turn. Retain
native payloads, moving normalization to the server rather than copying the
harness's text caps and toy redaction. Keep display/tool previews deferred.

**Done when:** a selected Claude session shows the same chat/tool cases as Codex
in the existing viewer. Earlier history and unrelated sessions are absent.
Partial/delayed writes work within the validated bound; truncation/replacement
produces a visible error. Repeated setup creates no duplicate hooks; removal
preserves other hooks. Ctrl-C stops this observer without changing Claude.

**Checks:** use T2 fixtures for ordering, hook/transcript correlation, and
filtering. Produce the same Entire-compatible text/tool sample as T4. Verify
that an inactive receiver or unreachable remote server does not stall Claude.

## T6 — Finish stop controls and failure behavior

**Work:** use the local socket and ephemeral registry for
`stream stop <provider>:<id>` across terminals, with duplicate-start prevention
and stale-entry cleanup. Reuse the receiver approach from T5 for Codex control.
Unify shutdown from explicit stop, Ctrl-C, source errors, network loss, and queue
overflow. Stop capture and discard unsent records; bound remote cleanup time.
Expose simple in-memory counters and state for the TUI.

**Done when:** both providers stop promptly even while offline; the original
agents remain usable. No queue grows indefinitely. Failures mark the stream
incomplete, uncertain POST outcomes say delivery unknown, and no automatic
retry/replay occurs. Manual restart creates a new remote ID and next-turn
boundary. Stale state cannot stop an unrelated process/session.

**Checks:** focused stop-isolation, duplicate-start, network interruption, and
overflow checks. This task completes shared controls; earlier slices already
need safe Ctrl-C and bounded resources to be usable.

## T7 — Add the unified picker and status screen

**Work:** implement the agreed one-session picker and live status view for both
providers. Direct selection opens the same status view. Show provider, cwd,
full copyable source/remote IDs, source attachment or last hook, ACP connection,
observed session activity, stream state, elapsed time, record/byte counters,
pending/failed records, last send, viewer URL, and a bounded recent-event tail.
Wire stop/quit keys to T6. For non-TTY output, print startup identity, status
changes, and event lines without terminal redraws.

**Done when:** the operator can select either provider, see what is forwarding,
identify both sessions, open the viewer, and stop capture. IDs wrap rather than
truncate; remote ID starts as pending. Errors remain visible. Counts say
records, not chat messages, and sent means HTTP acceptance. A ready Claude
receiver does not imply an active agent; inactivity alone does not imply idle,
ended, or disconnected.

Include waiting for approval/user input and source failure when explicitly
observed. Use the source's lifecycle semantics rather than copying the
prototype's blanket classification of every daemon request as an approval.

**Checks:** manually exercise the small screen in both providers, a narrow
terminal, and redirected output. Reuse sender/capture state; add no monitoring
service, chat reconstruction, or elaborate dashboard.

## T8 — Install locally and expose the requested CLI

**Work in this repo:** document/build the plugin executable using existing Go
conventions and validate the core CLI's local plugin installation path. Include
the minimum installation metadata actually required by that path.

**Work in the core Entire CLI repo:** add a thin `entire session stream`
delegation bridge to the installed `entire-stream` executable, preserving
arguments, terminal input/output, cancellation, and exit status. Keep capture
logic in this plugin. Provide a useful error if it is not installed.

**Done when:** from a local installation, the user can run the exact namespace
from the spec for direct selection, the picker, and cross-terminal stop. Hook
setup uses the installed executable. Existing `entire session` commands still
work. Record the core CLI change/version needed to run the PoC.

**Dependency note:** this cannot be completed solely in the current repository.
Running `entire-stream` directly is useful during development but does not
satisfy the requested public interface. Release publishing is deferred.

## T9 — Run the remote demo and document reproduction

**Work:** extend the existing smoke/interop approach and write a short runbook:
build/install, hook setup, provider versions, debug server startup on another
machine, SSH tunnel, endpoint selection, viewer URL, start/stop, and cleanup.
Record observations and unsupported payloads. Run relevant existing checks for
the code changed; no benchmark suite is needed.

**Done when:** both installed-plugin flows render a new user prompt, assistant
response, tool input/result/error, and turn end on the remote server's viewer.
Verify source/remote IDs, excluded history/in-progress turn, parser samples,
stop isolation, original approval handling, visible interruption, and manual
restart with a fresh remote ID. The runbook reproduces the result without
exposing the unauthenticated server publicly.

Raw records in logs are not sufficient evidence. Save a concise demo result
with versions, commands, observed rendering, and known gaps. The PoC is complete
when the full checklist passes, not when its individual adapters compile.

## Deferred work

Background workers/services, durable queues and receipts, automatic recovery,
backfill, public authentication/hosting, remote control, multiple sessions per
TUI, richer media, deployed entire.io integration, and release automation remain
outside these tasks. Revisit the spec's alternatives only after the end-to-end
experiment identifies a need.
