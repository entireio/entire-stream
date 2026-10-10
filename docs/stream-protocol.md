# Stream protocol: CLI ⇄ backend (draft)

Status: draft for discussion. Nothing here is implemented yet; the POC in this repository mirrors ACP over HTTP instead (see [Mapping from the POC](#mapping-from-the-poc)).

## Summary

- **Content is the checkpoint transcript, growing.** The CLI streams the same redacted, compacted `transcript.jsonl` lines it already writes into checkpoints. The backend parses them with the parser entire-api already uses for stored sessions, so a live session and its stored transcript render identically and the live view hands over to the stored one without reconciliation.
- **ACP is the control vocabulary, not the transport.** Locally the CLI drives agents over ACP. Prompts, cancellation, permission questions and answers, and session settings travel between CLI and backend as ACP-shaped payloads inside Entire envelopes.
- **Two sequenced, resumable streams.** Events go up from the CLI, commands come down from the backend. Both are numbered and acknowledged, so a flaky network never duplicates or silently drops anything.

```text
             local                        network                       network
agent ◀──ACP stdio──▶ CLI ──events: transcript lines, turns, …──▶ backend ──SSE──▶ viewers
  │                   ▲  ◀──commands: prompt, cancel, …──────────          ◀─POST──
  └──transcript file──┘
```

## Why not ACP end to end

ACP's roles are *client* (editor, initiates) and *agent* (answers). Between the CLI and the backend those roles are inverted: the CLI sits on the agent's side but is the one dialing out, so it ends up POSTing `session/update` notifications that ACP defines as agent→client, the server stub-answers `session/prompt` with `end_turn`, and everything ACP has no word for (read-only sessions, turn ends without a prompt request, replay, relayed prompts, who said what) lives in `_meta.entire.*`. ACP also assumes a live stdio pipe: it has no sequence numbers, acknowledgements or idempotency, which an internet link needs. Its Streamable HTTP transport is still an RFD.

ACP's control operations are a good fit, though: `session/prompt`, `session/cancel`, `session/request_permission` and `session/set_config_option` are exactly what v2 remote control needs, and many agents speak ACP natively.

## Why transcript lines, not ACP updates, for content

entire.io renders sessions from entire-api's `TranscriptMessage` documents. For stored sessions the pipeline is already: the CLI redacts the agent's transcript and compacts it into a normalized `transcript.jsonl` (`cli/cmd/entire/cli/transcript/compact`, one compactor per agent format); entire-api parses that with `UnifiedTranscriptParser` (`entire-api/internal/transcript/unified.go`); entire.io renders the result.

Streaming those same lines means:

- one translation per agent (the CLI's compactors), shared by live and stored sessions, instead of a second set (transcript → ACP) plus a third (ACP → `TranscriptMessage`);
- live and stored views that match line for line, which makes the handover trivial;
- redaction for free: compaction already runs on redacted bytes;
- nothing new to parse on the backend.

Streaming ACP `session/update`s instead would give token-level chunks, but the CLI has those only for agents it drives over ACP, not for sessions it observes, and they would never match the stored transcript.

## Goals and scope

- **v1, observe:** stream live sessions to entire.io, read-only. Covers sessions the CLI launches and sessions it observes from transcripts (Claude Code started in a terminal).
- **v2, control:** viewers send prompts, cancel turns, answer permission requests and change session settings, for sessions the CLI owns.
- The v1 envelope already carries identity, capabilities and downstream sequencing so v2 adds command kinds, not a new protocol.

Out of scope here: the CLI's local UI when it owns the agent, persistence and retention policy (see [Open questions](#open-questions)).

## Parties

| Party | Role |
| --- | --- |
| Agent | Claude Code, Codex, OpenCode, … Writes a transcript; may also speak ACP over stdio (natively or through an adapter such as `claude-agent-acp`). |
| CLI | The bridge. One process may carry several sessions. Follows transcripts, compacts them, owns the agent's ACP connection when it launched the agent, keeps the outbox, queues prompts and arbitrates permission answers. |
| Backend | Authenticates, authorizes, assigns downstream sequence numbers, parses transcript lines, persists, fans out. Holds no agent state beyond what the events say. |
| Viewer | entire.io (through the BFF) or another client. Reads a session's events over SSE, sends commands over POST. |

## Sessions

A stream session is identified by `sessionId`, the agent's own session ID: the same ID the CLI writes into checkpoints, so a live session and its stored transcript join up.

A session is carried by one **stream** at a time: `streamId` is a ULID the CLI creates when it starts carrying a session. If the CLI loses its outbox (crash before persisting, different machine), it starts a new `streamId` for the same `sessionId`; since the transcript is replaced by line index (below), the new stream simply resends it from line 0. Upstream sequence numbers are scoped to `(sessionId, streamId)`.

Each session declares **capabilities**, which the backend enforces and viewers use to decide what to show:

```json
{
  "mode": "observe",
  "prompt": false,
  "cancel": false,
  "permissions": false,
  "config": false
}
```

- `mode: "observe"`: the CLI cannot drive the agent (it follows a transcript the agent writes on its own). All control flags are false. This replaces `_meta.entire.observer.readOnly`.
- `mode: "control"`: the CLI owns the agent's ACP connection. Individual flags say which command kinds it accepts *from remote*, which is the intersection of what the agent supports and what the local user allowed (see [Security](#security)).

Capabilities can change during a session (the local user revokes remote control); a `session.capabilities` event announces it.

## Transcript lines

The transcript is a list of compact lines, exactly the format the CLI writes to a checkpoint's `transcript.jsonl` (`v`, `agent`, `cli_version`, `type`, `ts`, optional `id` and token counts, `content`; tool results inlined into their `tool_use` blocks). The CLI compacts the whole transcript (`StartLine` 0), not a checkpoint slice.

Compaction is not append-only. It merges streamed assistant fragments that share a message ID into one line, inlines a tool's result into the earlier assistant line once the result arrives, and for single-document formats (OpenCode, Gemini) the agent rewrites the whole file. Lines also don't all carry an `id` (user lines never do; Codex assistant lines don't). So lines are addressed **by index**, and the only update is "replace the tail":

```json
{ "kind": "transcript", "body": { "from": 41, "lines": [ { … }, { … } ] } }
```

Applying it truncates the transcript to `from` lines and appends `lines`. `from` must be ≤ the current length.

How the CLI produces it, for any compactor and without changing them:

1. On a transcript change (hook or filesystem notification, as the observer does today), read the redacted transcript and compact it.
2. Compare with the lines last sent: `from` is the first index where they differ (or the old length, if the new output only adds).
3. Send `from` and the new lines from there. Nothing is sent if nothing changed.

In practice `from` is the last line or two (a merged assistant fragment, an inlined tool result). Recompacting the whole transcript on each change is O(size); an incremental compactor that keeps state between reads is an optimization, not a protocol change.

entire-api's `UnifiedTranscriptParser` maps each line to at most one message (empty user lines and unknown types produce none), so the backend can turn a tail replacement into a message tail replacement by parsing only `lines`, given two small changes to the parser:

- **Incremental entry point.** Parsing has one piece of state, whether a user message was already emitted (the first user message is treated specially). The backend keeps that state per line index and passes it in when parsing from `from`.
- **Stable message IDs.** Lines without an `id` currently get a random `newID()`, so re-parsing a line would change its message's ID. Derive it instead from the session and line index (for example `{sessionId}:L{index}`), which is stable across re-parses, across live and stored views, and across CLI restarts.

Each message is tagged with its source line index, so viewers apply `from` without knowing the transcript format.

Images: compact lines carry user images verbatim (base64). Lines above a size cap (see [Open questions](#open-questions)) are sent with the image replaced by a placeholder.

## Upstream: events (CLI → backend)

### Envelope

```json
{
  "seq": 42,
  "ts": "2026-10-10T12:00:00.123Z",
  "kind": "transcript",
  "turn": 3,
  "body": { }
}
```

- `seq`: per `(sessionId, streamId)`, starts at 1, gapless, assigned by the CLI.
- `ts`: when the CLI observed the event (not when it was sent).
- `kind`: see below.
- `turn`: the turn this event belongs to, when there is one. Turns are numbered by the CLI.
- `body`: kind-specific.

Events are POSTed in batches:

```http
POST /v1/stream/sessions/{sessionId}/streams/{streamId}/events
Authorization: Bearer <entire-core access token>

{ "events": [ … ], "ackCommands": 17 }
```

The response acknowledges the highest **contiguous** `seq` stored:

```json
{ "ack": 42 }
```

- Duplicates (`seq` ≤ stored) are ignored, so retrying a batch is always safe.
- A gap (first `seq` > stored + 1) is rejected with `409` and the current `ack`; the CLI resends from there.
- `ackCommands` piggybacks the downstream acknowledgement (see below).

The CLI keeps events in a persistent outbox until acknowledged and retries with backoff. Consecutive unsent `transcript` events for the same session can be coalesced into one (the later `from` is either ≥ the earlier one's, or replaces it), so an outage costs one catch-up event, not a backlog. A failed POST never stops the session; it is reported locally and retried. (The POC stops instead, because without sequence numbers it cannot retry safely.)

### Kinds

| `kind` | `body` | Notes |
| --- | --- | --- |
| `session.open` | `{agent, agentInfo?, model, cwd, repo, branch, cliVersion, capabilities, startedBy, parentSessionId?}` | First event of every stream. `agentInfo` is ACP's `initialize` result when the CLI drives the agent over ACP. `repo` identifies the Entire repo so the backend can authorize viewers. `parentSessionId` is set for subagent sessions (see [Subagents](#subagents)). |
| `session.capabilities` | `{capabilities}` | Capabilities changed. |
| `session.close` | `{reason: "ended" \| "agentExit" \| "detached", error?, stderrTail?}` | Last event. `detached`: the CLI stopped carrying the session, but the agent may still run. |
| `transcript` | `{from, lines}` | Tail replacement of the compact transcript (see [Transcript lines](#transcript-lines)). The only content-carrying event. |
| `turn.start` | `{by, command?}` | `by`: who prompted (the local user, a remote principal, or `agent` for turns with no prompt). `command`: the downstream `seq` of the `prompt` command that started it, if any. The prompt text itself arrives as a transcript line. Replaces `_meta.entire.from`. |
| `turn.end` | `{stopReason, error?}` | From the ACP `session/prompt` response in control mode, or from lifecycle hooks (Stop, StopFailure) in observe mode. Replaces `_meta.entire.turnEnd`. Token usage is on the transcript lines. |
| `permission.request` | `{id, toolCall, options}` | Control mode: the agent asked `session/request_permission`. `id` is chosen by the CLI, unique within the stream; `toolCall` and `options` are ACP's, verbatim. Transcripts don't record pending questions, so observe mode never sends this. |
| `permission.resolved` | `{id, outcome, by}` | Final decision, whoever made it. `outcome` is ACP's `RequestPermissionOutcome`. `by`: `local`, `auto`, a remote principal, or `cancel`. Viewers withdraw the question on this event. |
| `command.result` | `{command, ok, result?, error?}` | Outcome of a downstream command (`command` = its downstream `seq`). `error.code`: `expired`, `refused`, `unsupported`, `agent` (the agent returned a JSON-RPC error, included as `error.data`). |
| `config` | `{configOptions?, modes?, models?}` | Control mode: the session's current settings, from ACP session results and `session/set_config_option` responses, so viewers can offer `config.set`. |
| `subagent.spawned` | `{childSessionId, toolCallId?, name, task?}` | On the parent's stream: a subagent the CLI streams as its own session. `toolCallId` links it to the launching `tool_use` block in the parent's transcript. Replaces the POC's non-standard `subagent_spawned` session update. |
| `notice` | `{level, text}` | Human-readable diagnostics from the CLI (adapter warnings, a transcript the CLI could not compact). Not agent content. |

There is no replay marker: a viewer that opens a session gets the whole transcript, and a stream that starts mid-session sends lines from 0, so "history" is simply the lines that existed before the viewer arrived.

## Downstream: commands (backend → CLI)

v1 CLIs open the downstream stream too, so the backend can see who is connected and v2 needs no new connection logic; in v1 the backend sends no commands.

### Stream

```http
GET /v1/stream/sessions/{sessionId}/commands
Authorization: Bearer <entire-core access token>
Last-Event-ID: 17
Accept: text/event-stream
```

Only the principal that owns the session's current stream may open it. One SSE event per command:

```text
id: 18
event: command
data: {"seq":18,"ts":"…","from":{…},"expires":"…","kind":"prompt","body":{…}}
```

- `seq`: per `sessionId`, assigned by the backend, gapless.
- `from`: the authenticated principal who sent it, **set by the backend**; never taken from the sender's request.
- `expires`: commands are not executed after this time (default 60 s for prompts). A laptop waking up must not run a prompt sent an hour ago.
- The stream may close at any time (the BFF caps SSE at 5 minutes); the CLI reconnects with `Last-Event-ID`.

### Delivery: at most once

Executing a prompt twice is worse than losing one: a lost prompt is visible (no `command.result`) and the sender can retry. So the CLI:

1. Persists "applied up to `seq` N" **before** forwarding command N to the agent.
2. Skips commands with `seq` ≤ N on reconnect, and any that have expired.
3. Reports every command it received, applied or not, with `command.result`.
4. Acknowledges with `ackCommands` on its next upstream POST; the backend may then drop them from its replay buffer.

### Kinds

Bodies are ACP request params minus `sessionId`, so the CLI forwards them to the agent unchanged.

| `kind` | `body` | CLI does |
| --- | --- | --- |
| `prompt` | `{prompt: ContentBlock[]}` | Queues it. When no turn is running, sends ACP `session/prompt` and emits `turn.start` with `by: from`; the prompt and reply then arrive as transcript lines; on the response, `turn.end` and `command.result`. |
| `cancel` | `{}` | Sends ACP `session/cancel` for the running turn. A queued prompt from the same sender is dropped instead. |
| `permission.answer` | `{id, outcome}` | If permission request `id` is still open, answers it with `outcome` and emits `permission.resolved` with `by: from`. Otherwise `command.result` with `refused`. |
| `config.set` | `{configId, value}` | ACP `session/set_config_option` (or `session/set_mode` / `session/set_model` for agents without config options), then `config` and `command.result`. |

JSON-RPC IDs never cross the network. The CLI allocates its own IDs on the ACP connection and correlates by command `seq` and permission `id`. (The POC's `relay-N` and `perm-N` request IDs go away.)

## Where content comes from in control mode

Control needs an ACP connection, but content still comes from the transcript:

- **Agents that write a transcript while driven over ACP** (Claude Code through `claude-agent-acp` writes its usual session JSONL; Codex writes its rollout files): the CLI follows that file exactly as in observe mode. ACP carries only control.
- **Agents that don't** (to be checked per agent): the CLI builds compact lines from the agent's ACP `session/update`s. That is one ACP → compact mapper in the CLI, used only for these agents, and its output goes through the same redaction as transcripts.

Either way the backend and viewers see the same `transcript` events.

## Arbitration

The CLI owns the agent, so it is the single arbiter. The backend does not serialize anything.

- **Prompts** are queued FIFO in arrival order across local and remote senders; one turn at a time. A prompt arriving mid-turn waits; viewers see it as pending until its `turn.start` (or its `command.result`, if refused or expired).
- **Permission requests** are offered to the local user and, if the `permissions` capability is on, to remote viewers. The first answer wins; later ones get `command.result` `refused`. A cancelled turn resolves open requests with `cancelled`.

## Subagents

A subagent the CLI can follow (a Claude subagent transcript, a Codex child thread) is its own session with its own stream and transcript, `parentSessionId` set in its `session.open`. The parent's stream announces it with `subagent.spawned`, so a viewer of the parent can link the launching tool call to the child and subscribe to it. Authorization follows the root session. Commands address a subagent session only if its own capabilities allow it; usually they do not, since the root agent owns its subagents.

A subagent the CLI cannot follow stays a tool call in the parent's transcript, as in stored sessions.

## Viewer API (backend ↔ entire.io)

```http
GET  /v1/stream/sessions/{sessionId}/events     (SSE, Last-Event-ID = "{streamId}:{seq}")
POST /v1/stream/sessions/{sessionId}/commands   {kind, body} → {seq}
GET  /v1/stream/sessions?repo=…                 live sessions a viewer may see
```

The events SSE starts with a snapshot (session metadata, capabilities, the full message list, open permission requests), then streams live events in upstream order. `transcript` events reach viewers already parsed: `{fromLine, messages}`, where each `TranscriptMessage` from entire-api's unified parser carries its source `line`, and the viewer drops its messages with `line` ≥ `fromLine` before appending, so entire.io renders live sessions with the same timeline components and types as stored ones. Command results reach the sender as `command.result` events on the same stream. This matches the resume pattern entire.io's BFF already proxies (`api/src/lib/sse-stream.ts`).

## Handover to stored sessions

When a checkpoint for the session lands (entire-api sees it on `repo_refs_v1`), its `transcript.jsonl` is a prefix of, or equal to, the live transcript, compacted by the same code from the same redacted bytes. The live view needs no switch: it already shows the same messages. The backend can mark the live session as checkpointed and, once the session closes, viewers can be pointed at the stored session page. Small differences are possible if the checkpoint was written by a different CLI version than the one streaming; the stored transcript wins after close.

## Security

Remote control is remote code execution on a developer's machine. The protocol makes these decisions explicit:

- **Authentication.** CLI and viewers use entire-core access tokens, verified as entire-api does (issuer JWKS, `aud`). The principal is recorded on every stream and every command.
- **Local consent is the ceiling.** `control` capabilities exist only when the local user started the session with remote control enabled (a flag or setting on the CLI command that launches the agent), and can be revoked locally at any time. No server-side setting can turn them on.
- **Authorization** happens in the backend, per command kind. Viewing follows repository read access plus session visibility. Prompting, cancelling and settings default to the session owner only; granting them to others is an explicit per-session action. Answering permission requests remotely is a separate grant, off by default even for the owner, because it bypasses the local approval the agent relies on.
- **The CLI re-checks.** It refuses command kinds whose capability is off, regardless of what the backend sent.
- **Audit.** Commands and their results are persisted events, so the session's stream is the audit log of who made the agent do what.
- **Content.** Transcript lines pass through the CLI's checkpoint redaction before entering the outbox. `permission.request` tool inputs and `config` values come from ACP, not the transcript, and need the same redaction.

## Mapping from the POC

| POC (`acp-debug-server`, `acp-chat`, `entire stream`) | This protocol |
| --- | --- |
| ACP `initialize` / `session/new` POSTed to the server, `Acp-Connection-Id` | `session.open` event; streams are addressed by URL, no connection handshake |
| Transcript records translated to ACP `session/update` (`internal/streamobserver/transcript.go`, `internal/stream/codexmap.go`) | Redacted, compacted `transcript` lines from the CLI's existing compactors |
| `session/update` from an ACP-driven agent (`acp-chat`) | Control only; content from the agent's transcript, or the ACP → compact mapper |
| `_meta.entire.agent` | `session.open` (`agentInfo`, `cwd`, …) and `config` |
| `_meta.entire.replay` start/end | Not needed: transcripts are sent from line 0 |
| `_meta.entire.turnEnd` | `turn.end` |
| `_meta.entire.observer.readOnly` | `capabilities.mode = "observe"` |
| `_meta.entire.permission` (pending, selected, cancelled) | `permission.request` / `permission.resolved` |
| `_meta.entire.cancel` | `cancel` command (remote) or `turn.end` with `stopReason: "cancelled"` |
| `_meta.entire.agentExit`, `_entire/agent_error` | `session.close` with `reason: "agentExit"`, or `notice` |
| `_meta.entire.clientRequest` | `config` (settings) or dropped (`session/list` is local only) |
| `_entire/agent_message` | Dropped, or `notice` |
| `subagent_spawned` session update (child session announcement) | `subagent.spawned` event on the parent, `parentSessionId` on the child's `session.open` |
| `clientCapabilities._meta.entire.relay` | `session.open.capabilities` |
| Relayed `session/prompt` (`relay-N`), `_meta.entire.from`, `_meta.entire.queued` | `prompt` command with backend-set `from`; queueing visible via `turn.start` / `command.result` |
| Offered `session/request_permission` (`perm-N`) | `permission.request` event + `permission.answer` command |
| Unverified JWT claims as display identity | Verified principal, set by the backend |
| Failed POST stops the observer | Outbox + `seq` + `ack`; retries are idempotent; transcript events coalesce |

A low-risk path: teach `acp-debug-server` this protocol alongside the current one, have `entire stream` emit compact lines (importing the CLI's `transcript/compact` package or a copy of it), and render them in `/debug/view` with a port of the unified parser. That exercises the whole design, including v2 commands through `acp-chat`, before any CLI or backend work.

## Open questions

1. **Session ID join.** Confirm that observed and ACP-launched session IDs equal the IDs the CLI writes into checkpoints, for every agent. ACP adapters may mint their own session IDs.
2. **Liveness between lines.** Agents write a transcript record per message or content block, not per token, so a long answer appears in steps. Is that enough, or should control mode add optional, non-persisted `activity` events carrying ACP message chunks for a typing effect, superseded by the next `transcript` event?
3. **Compaction cost.** Recompacting the whole transcript on every change is fine for typical sessions; long ones (tens of MiB) need an incremental compactor or recompaction of an unsettled tail only.
4. **Retention.** How long the backend keeps live events once a checkpoint exists; whether they are discarded or the backend's copy becomes a source of truth.
5. **Subagent IDs.** Do checkpoints record subagent sessions under the same IDs the stream uses (Claude `agentId`, Codex thread ID), so a live child session joins its stored subagent transcript?
6. **Large lines.** Tool outputs and images can be large; cap per line and per event, and decide whether to upload blobs separately and reference them.
7. **Agents without transcripts under ACP.** Which agents need the ACP → compact mapper, and does its output match what their checkpoint compactor produces later?
8. **Local UI in control mode.** When the CLI owns the agent, the user's terminal shows the CLI's rendering rather than the agent's own TUI. Is that acceptable, or does v2 need agent-specific injection (for agents that offer one) to keep native UIs?
9. **Transport.** POST + SSE matches existing entire.io infrastructure and resumes simply. A single WebSocket per CLI process (multiplexing sessions) would reduce connections; the envelope is the same either way.
