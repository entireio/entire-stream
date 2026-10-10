# Stream protocol: CLI ⇄ backend (draft)

Status: draft for discussion. Nothing here is implemented yet; the POC in this repository uses ACP-over-HTTP conventions instead (see [Mapping from the POC](#mapping-from-the-poc)).

## Why not ACP end to end

ACP's roles are *client* (editor, initiates) and *agent* (answers). Between the CLI and the backend those roles are inverted: the CLI sits on the agent's side but is the one dialing out, so it ends up POSTing `session/update` notifications that ACP defines as agent→client, the server stub-answers `session/prompt` with `end_turn`, and everything ACP has no word for (read-only sessions, turn ends without a prompt request, replay, relayed prompts, who said what) lives in `_meta.entire.*`. ACP also assumes a live stdio pipe: it has no sequence numbers, acknowledgements or idempotency, which an internet link needs. Its Streamable HTTP transport is still an RFD.

ACP's *vocabulary* is a good fit, though: `session/update` is an agent-neutral description of what an agent does, several agents speak it natively, and `session/prompt`, `session/cancel` and `session/request_permission` are exactly the control operations v2 needs.

So:

- **Locally**, the CLI is a real ACP client to the agent (stdio), or, for sessions it only observes, a translator from the agent's transcript into ACP updates.
- **Between CLI and backend**, a small Entire protocol: two sequenced, resumable streams of envelopes. Envelopes carry ACP payloads unchanged wherever ACP has a word for the thing; Entire-specific facts get explicit, typed fields instead of `_meta`.
- **The backend** never speaks ACP transport. It stores, authorizes and fans out envelopes. Viewers render the ACP payloads.

```text
             local                      network                    network
agent ◀──ACP stdio──▶ CLI ──events (upstream, seq'd)──▶ backend ──SSE──▶ viewers
  (or transcript ─▶)      ◀─commands (downstream, seq'd)─        ◀─POST──
```

## Goals and scope

- **v1, observe:** stream live sessions to entire.io, read-only. Covers sessions the CLI launches over ACP and sessions it observes from transcripts (Claude Code started in a terminal).
- **v2, control:** viewers send prompts, cancel turns, answer permission requests and change session settings, for sessions the CLI owns.
- The v1 envelope already carries identity, capabilities and downstream sequencing so v2 adds command kinds, not a new protocol.

Out of scope here: the CLI's local UI when it owns the agent, persistence/retention policy, redaction policy, and how live sessions hand over to stored checkpoints (see [Open questions](#open-questions)).

## Parties

| Party | Role |
| --- | --- |
| Agent | Claude Code, Codex, OpenCode, … Speaks ACP over stdio (natively or through an adapter such as `claude-agent-acp`), or only writes a transcript. |
| CLI | The bridge. One process may carry several sessions. Owns the agent's ACP connection, the outbox, prompt queueing and permission arbitration. |
| Backend | Authenticates, authorizes, assigns downstream sequence numbers, persists, fans out. Holds no agent state beyond what the events say. |
| Viewer | entire.io (through the BFF) or another client. Reads a session's events over SSE, sends commands over POST. |

## Sessions

A stream session is identified by `sessionId`, the agent's own session ID (the ACP `sessionId`, or Claude's `session_id` for observed sessions). It should be the same ID the CLI writes into checkpoints, so a live session and its stored transcript join up.

A session is carried by one **stream** at a time: `streamId` is a ULID the CLI creates when it starts carrying a session. If the CLI loses its outbox (crash before persisting, different machine), it starts a new `streamId` for the same `sessionId`; the backend treats it as a new segment and viewers may show a gap marker. Upstream sequence numbers are scoped to `(sessionId, streamId)`.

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

- `mode: "observe"`: the CLI cannot drive the agent (it tails a transcript). All control flags are false. This replaces `_meta.entire.observer.readOnly`.
- `mode: "control"`: the CLI owns the agent's ACP connection. Individual flags say which command kinds it accepts *from remote*, which is the intersection of what the agent supports and what the local user allowed (see [Security](#security)).

Capabilities can change during a session (the local user revokes remote control); a `session.capabilities` event announces it.

## Upstream: events (CLI → backend)

### Envelope

```json
{
  "seq": 42,
  "ts": "2026-10-10T12:00:00.123Z",
  "kind": "acp",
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

The CLI keeps events in a persistent outbox until acknowledged and retries with backoff. A failed POST never stops the session; it is reported locally and retried. (The POC stops instead, because without sequence numbers it cannot retry safely.)

### Kinds

| `kind` | `body` | Notes |
| --- | --- | --- |
| `session.open` | `{agent, agentInfo, model, cwd, repo, branch, capabilities, startedBy, parentSessionId?}` | First event of every stream. `agentInfo` is ACP's `initialize` result `agentInfo`/capabilities when there is one. `repo` identifies the Entire repo so the backend can authorize viewers. `parentSessionId` is set for subagent sessions (see [Subagents](#subagents)). |
| `session.capabilities` | `{capabilities}` | Capabilities changed. |
| `session.close` | `{reason: "ended" \| "agentExit" \| "detached", error?, stderrTail?}` | Last event. `detached`: the CLI stopped carrying the session, but the agent may still run. |
| `acp` | `{msg}` | An ACP JSON-RPC **notification** from the agent, verbatim. In practice `session/update` (message/thought chunks, `tool_call`, `tool_call_update`, `plan`, `usage_update`, `available_commands_update`, `current_mode_update`, …). Viewers render these. |
| `turn.start` | `{by, prompt}` | `by`: identity of whoever prompted (local user, a remote principal, or `agent` for turns with no prompt). `prompt`: ACP `ContentBlock[]`. Replaces the user-message echo and `_meta.entire.from`. |
| `turn.end` | `{stopReason, usage?, error?}` | From the ACP `session/prompt` response (or, when observing, from lifecycle hooks). Replaces `_meta.entire.turnEnd`. |
| `replay.start` / `replay.end` | `{}` | Bracket history the CLI is sending for the first time but that happened earlier: ACP `session/load` replay, or transcript backlog when observation starts. Viewers render it without "live" affordances; the backend does not count it as new turns. |
| `permission.request` | `{id, toolCall, options}` | The agent asked `session/request_permission`. `id` is chosen by the CLI and unique within the stream; `toolCall` and `options` are ACP's, verbatim. Sent only when the session's `permissions` capability is on, or for display in observe mode. |
| `permission.resolved` | `{id, outcome, by}` | Final decision, whoever made it. `outcome` is ACP's `RequestPermissionOutcome`. `by`: `local`, `auto`, a remote principal, or `cancel`. Viewers withdraw the question on this event. |
| `command.result` | `{command, ok, result?, error?}` | Outcome of a downstream command (`command` = its downstream `seq`). `error.code`: `expired`, `refused`, `unsupported`, `agent` (the agent returned a JSON-RPC error, included as `error.data`). |
| `config` | `{configOptions?, modes?, models?}` | The session's current settings, from ACP session results and `session/set_config_option` responses. Replaces `_meta.entire.clientRequest` for this purpose. |
| `subagent.spawned` | `{childSessionId, toolCallId?, name, task?}` | On the parent's stream: a subagent the CLI streams as its own session. `toolCallId` links it to the launching tool call. Replaces the POC's non-standard `subagent_spawned` session update. |
| `notice` | `{level, text}` | Human-readable diagnostics from the CLI (adapter warnings, lost backlog). Not agent content. |

Agent → client ACP *requests* other than `session/request_permission` (`fs/*`, `terminal/*`) are answered locally by the CLI and are not forwarded; their effects show up through the agent's `tool_call` updates. Agent notifications the CLI does not understand are forwarded as `acp` events anyway, so viewers can add support without a CLI release.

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

| `kind` | `body` | CLI does |
| --- | --- | --- |
| `prompt` | `{prompt: ContentBlock[]}` | Queues it. When no turn is running, sends ACP `session/prompt`, emits `turn.start` with `by: from`, then `turn.end` and `command.result` when the response arrives. |
| `cancel` | `{}` | Sends ACP `session/cancel` for the running turn. A queued prompt from the same sender is dropped instead. |
| `permission.answer` | `{id, outcome}` | If permission request `id` is still open, answers it with `outcome` and emits `permission.resolved` with `by: from`. Otherwise `command.result` with `refused`. |
| `config.set` | `{configId, value}` | ACP `session/set_config_option` (or `session/set_mode` / `session/set_model` for agents without config options), then `config` and `command.result`. |

JSON-RPC IDs never cross the network. The CLI allocates its own IDs on the ACP connection and correlates by command `seq` and permission `id`. (The POC's `relay-N` and `perm-N` request IDs go away.)

## Arbitration

The CLI owns the agent, so it is the single arbiter. The backend does not serialize anything.

- **Prompts** are queued FIFO in arrival order across local and remote senders; one turn at a time. A prompt arriving mid-turn waits; viewers see it as `command.result` pending until its `turn.start`.
- **Permission requests** are offered to the local user and, if the `permissions` capability is on, to remote viewers. The first answer wins; later ones get `command.result` `refused`. A cancelled turn resolves open requests with `cancelled`.

## Subagents

A subagent the CLI can follow (a Claude subagent transcript, a Codex child thread) is its own session with its own stream, `parentSessionId` set in its `session.open`. The parent's stream announces it with `subagent.spawned`, so a viewer of the parent can link the launching tool call to the child and subscribe to it. Authorization follows the root session. Commands address a subagent session only if its own capabilities allow it; usually they do not, since the root agent owns its subagents.

A subagent the CLI cannot follow (an ACP agent that only reports launch and result) stays a tool call on the parent, as today.

## Viewer API (backend ↔ entire.io)

```http
GET  /v1/stream/sessions/{sessionId}/events     (SSE, Last-Event-ID = "{streamId}:{seq}")
POST /v1/stream/sessions/{sessionId}/commands   {kind, body} → {seq}
GET  /v1/stream/sessions?repo=…                 live sessions a viewer may see
```

The events SSE replays the session's history, then streams live, in upstream order. Command results reach the sender as `command.result` events on the same stream. This matches the resume pattern entire.io's BFF already proxies (`api/src/lib/sse-stream.ts`).

## Security

Remote control is remote code execution on a developer's machine. The protocol makes these decisions explicit:

- **Authentication.** CLI and viewers use entire-core access tokens, verified as entire-api does (issuer JWKS, `aud`). The principal is recorded on every stream and every command.
- **Local consent is the ceiling.** `control` capabilities exist only when the local user started the session with remote control enabled (a flag or setting on the CLI command that launches the agent), and can be revoked locally at any time. No server-side setting can turn them on.
- **Authorization** happens in the backend, per command kind. Viewing follows repository read access plus session visibility. Prompting, cancelling and settings default to the session owner only; granting them to others is an explicit per-session action. Answering permission requests remotely is a separate grant, off by default even for the owner, because it bypasses the local approval the agent relies on.
- **The CLI re-checks.** It refuses command kinds whose capability is off, regardless of what the backend sent.
- **Audit.** Commands and their results are persisted events, so the session's stream is the audit log of who made the agent do what.
- **Content.** Events carry unredacted agent output (thinking, tool inputs and outputs). Redaction is required before this leaves a developer's machine in production; where it happens (CLI before upload, like checkpoints) is an open question.

## Observe-mode sessions

Sessions the CLI does not own (Claude Code started in a terminal) use the same events with `mode: "observe"`:

- Discovery and turn boundaries come from agent hooks; content comes from tailing the transcript and translating records into `acp` `session/update` events (today: `internal/streamobserver/transcript.go`).
- Backlog at discovery is wrapped in `replay.start` / `replay.end`.
- `turn.start` carries the prompt from the transcript's user record; `by` is the local user.
- `permission.request` and `permission.resolved` may be emitted for display if the transcript reveals them; never answerable.
- The transcript offset is the natural outbox cursor: the CLI persists `(offset, seq)` pairs, so a restart resumes the same `streamId` without re-reading or duplicating.

## Mapping from the POC

| POC (`acp-debug-server`, `acp-chat`, observer) | This protocol |
| --- | --- |
| ACP `initialize` / `session/new` POSTed to the server, `Acp-Connection-Id` | `session.open` event; streams are addressed by URL, no connection handshake |
| `session/update` POSTed as JSON-RPC | `acp` event |
| `_meta.entire.agent` | `session.open` (`agentInfo`, `cwd`, …) and `config` |
| `_meta.entire.replay` start/end | `replay.start` / `replay.end` |
| `_meta.entire.turnEnd` | `turn.end` |
| `_meta.entire.observer.readOnly` | `capabilities.mode = "observe"` |
| `_meta.entire.permission` (pending, selected, cancelled) | `permission.request` / `permission.resolved` |
| `_meta.entire.cancel` | `cancel` command (remote) or `turn.end` with `stopReason: "cancelled"` |
| `_meta.entire.agentExit`, `_entire/agent_error` | `session.close` with `reason: "agentExit"`, or `notice` |
| `_meta.entire.clientRequest` | `config` (settings) or dropped (`session/list` is local only) |
| `_entire/agent_message` | `acp` event (unknown notifications forwarded verbatim) |
| `subagent_spawned` session update (child session announcement) | `subagent.spawned` event on the parent, `parentSessionId` on the child's `session.open` |
| `clientCapabilities._meta.entire.relay` | `session.open.capabilities` |
| Relayed `session/prompt` (`relay-N`), `_meta.entire.from`, `_meta.entire.queued` | `prompt` command with backend-set `from`; queueing visible via `command.result` / `turn.start` |
| Offered `session/request_permission` (`perm-N`) | `permission.request` event + `permission.answer` command |
| Unverified JWT claims as display identity | Verified principal, set by the backend |
| Failed POST stops the observer | Outbox + `seq` + `ack`; retries are idempotent |

A low-risk path: teach `acp-debug-server` this protocol alongside the current one, move `acp-chat` and the observer onto it, and keep `/debug/view` as the viewer. That exercises the whole design, including v2 commands, before any CLI or backend work.

## Open questions

1. **Session ID join.** Confirm that the observed and ACP-launched session IDs equal the IDs the CLI writes into checkpoints, for every agent. ACP adapters may mint their own session IDs.
2. **Handover to stored transcripts.** When a checkpoint for the session lands (entire-api sees it on `repo_refs_v1`), should the live view switch to the stored transcript, keep both, or merge? Live `acp` events and the parsed `TranscriptMessage` documents will not match exactly.
3. **Redaction.** Reuse the checkpoint redaction in the CLI before events enter the outbox?
4. **Retention.** How long the backend keeps live events once a checkpoint exists; whether they are discarded or become the source of truth.
5. **Subagent IDs.** Do checkpoints record subagent sessions under the same IDs the stream uses (Claude `agentId`, Codex thread ID), so a live child session joins its stored subagent transcript?
6. **Large payloads.** Tool outputs and images can be large; cap per event and upload blobs separately, referenced from the `acp` event?
7. **Local UI in control mode.** When the CLI owns the agent, the user's terminal shows the CLI's rendering rather than the agent's own TUI. Is that acceptable, or does v2 need agent-specific injection (for agents that offer one) to keep native UIs?
8. **Transport.** POST + SSE matches existing entire.io infrastructure and resumes simply. A single WebSocket per CLI process (multiplexing sessions) would reduce connections; the envelope is the same either way.
