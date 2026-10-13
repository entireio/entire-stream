# Stream protocol: CLI ⇄ backend (draft)

Status: draft for discussion. Nothing here is implemented yet; the POC in this repository mirrors ACP over HTTP instead (see [Mapping from the POC](#mapping-from-the-poc)).

## Summary

- **Content travels as append-only transcript records.** The CLI turns the agent's redacted transcript into small records (a new message, blocks appended to a message, a tool result, token usage) and only ever appends them. The backend stores them as they arrive and folds them into messages.
- **One fold, shared by the CLI and the backend.** The same Go package folds records into the compact transcript format the CLI already writes into checkpoints (`transcript.jsonl`). The CLI uses it to write checkpoints, the backend to show live sessions, so both views come from the same code. The records format exists only on the wire; nothing stored changes.
- **ACP is the control vocabulary, not the transport.** Locally the CLI drives agents over ACP. Prompts, cancellation, permission questions and answers, and session settings travel between CLI and backend as ACP-shaped payloads inside Entire envelopes.
- **Two sequenced, resumable streams.** Events go up from the CLI, commands come down from the backend. Both are numbered and acknowledged, so a flaky network never duplicates or silently drops anything.
- **Live data is short-lived.** The backend keeps a session's events in Postgres while the session runs and deletes them once a checkpoint covers the session. Checkpoints stay the permanent record.

```text
             local                        network                          network
agent ◀──ACP stdio──▶ CLI ──events: records, turns, …──▶ backend (fold) ──SSE──▶ viewers
  │                   ▲  ◀──commands: prompt, cancel, …─────────           ◀─POST──
  └──transcript file──┘
```

## Why not ACP end to end

ACP's roles are *client* (editor, initiates) and *agent* (answers). Between the CLI and the backend those roles are inverted: the CLI sits on the agent's side but is the one dialing out, so it ends up POSTing `session/update` notifications that ACP defines as agent→client, the server stub-answers `session/prompt` with `end_turn`, and everything ACP has no word for (read-only sessions, turn ends without a prompt request, replay, relayed prompts, who said what) lives in `_meta.entire.*`. ACP also assumes a live stdio pipe: it has no sequence numbers, acknowledgements or idempotency, which an internet link needs. Its Streamable HTTP transport is still an RFD.

ACP's control operations are a good fit, though: `session/prompt`, `session/cancel`, `session/request_permission` and `session/set_config_option` are exactly what v2 remote control needs, and many agents speak ACP natively.

## Why records, not compact lines or ACP updates

The CLI already normalizes every agent's transcript into one format: it redacts the raw transcript and compacts it into `transcript.jsonl` (`cli/cmd/entire/cli/transcript/compact`, one compactor per agent format). That is the format the API should receive, not each agent's own.

Compact lines can't be streamed as they are, because compaction rewrites lines it has already produced. It merges streamed assistant fragments that share a message ID into one line, inlines a tool's result into the earlier assistant line once the result arrives, and for single-document formats (OpenCode, Gemini) the agent rewrites the whole file. Streaming compact lines would mean replacing the tail of the transcript on every change. That rules out storing what arrives as plain appends, and it is the same rewriting that makes checkpoint boundaries overlap today (`compact_transcript_start` "rounds toward inclusion").

So the compactor is split in two:

- **Adapters** (one per agent format) read the redacted transcript incrementally and emit records. They never revise a record; a later change is a new record.
- **The fold** (agent-agnostic) applies records in order and produces compact lines.

Today's `Compact` becomes "adapter over the whole file, then fold", and must produce byte-identical output; the existing golden tests in `transcript/compact/testdata` are the conformance suite. The CLI streams the records; the backend folds them with the same package.

Streaming ACP `session/update`s instead would give token-level chunks, but the CLI has those only for agents it drives over ACP, not for sessions it observes, and they would never match the stored transcript.

## Goals and scope

- **v1, observe:** stream live sessions to entire.io, read-only. Covers sessions the CLI launches and sessions it observes from transcripts (Claude Code started in a terminal).
- **v2, control:** viewers send prompts, cancel turns, answer permission requests and change session settings, for sessions the CLI owns.
- The v1 envelope already carries identity, capabilities and downstream sequencing so v2 adds command kinds, not a new protocol.

Out of scope here: the CLI's local UI when it owns the agent.

## Parties

| Party | Role |
| --- | --- |
| Agent | Claude Code, Codex, OpenCode, … Writes a transcript; may also speak ACP over stdio (natively or through an adapter such as `claude-agent-acp`). |
| CLI | The bridge. One process may carry several sessions. Follows transcripts, turns them into records, owns the agent's ACP connection when it launched the agent, keeps the outbox, queues prompts and arbitrates permission answers. |
| Backend | Authenticates, authorizes, assigns downstream sequence numbers, stores events, folds records into messages, fans out. Holds no agent state beyond what the events say. |
| Viewer | entire.io (through the BFF) or another client. Reads a session's events over SSE, sends commands over POST. |

## Sessions

A stream session is identified by `sessionId`, the agent's own session ID: the same ID the CLI writes into checkpoints, so a live session and its stored transcript join up.

A session is carried by one **stream** at a time: `streamId` is a ULID the CLI creates when it starts carrying a session. If the CLI loses its outbox (crash before persisting, different machine), it starts a new `streamId` for the same `sessionId` and sends the session's records again from the start; the backend replaces the old stream's records with the new stream's. Upstream sequence numbers are scoped to `(sessionId, streamId)`.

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

## Transcript records

### Format

Each record targets one message by `id`. Content blocks use the compact transcript's block shapes (`text`, `thinking`, `tool_use`, `image`, …); a tool result has the compact `result` shape (`output`, `status`, optional `file`, `matchCount`).

```json
{"op":"message","id":"msg_01A","role":"assistant","ts":"…","content":[{"type":"text","text":"Let me check."}]}
{"op":"append","id":"msg_01A","ts":"…","content":[{"type":"tool_use","id":"toolu_1","name":"Bash","input":{"command":"ls"}}],"outputTokens":40}
{"op":"result","id":"msg_01A","toolUseId":"toolu_1","result":{"output":"README.md\n","status":"success"}}
{"op":"usage","id":"msg_01A","inputTokens":1200,"outputTokens":52}
{"op":"drop","id":"msg_009"}
```

| `op` | Fold does |
| --- | --- |
| `message` | New `id`: appends a message (`role` is `user` or `assistant`). Known `id`: replaces its role, timestamp and content in place, and restores it if it was dropped. |
| `append` | Appends blocks to the message's content; the record's `ts` becomes the message's timestamp (later fragments win, as compaction does today). |
| `result` | Sets `result` on the `tool_use` block `toolUseId` within message `id`. No such block: ignored, as compaction does today. |
| `usage` | Sets token counts. `inputTokens` and `outputTokens` may also ride on `message` and `append`; a non-zero value replaces the previous one (agents report cumulative usage). |
| `drop` | Hides the message. |

The fold emits messages in creation order, skipping dropped messages and assistant messages whose content is still empty. Each becomes one compact line, with `v`, `agent` and `cli_version` taken from the session (`session.open`) rather than repeated on every record.

### Message IDs

IDs are assigned by the adapter and must be **stable**: the same transcript produces the same IDs on every run, so a restarted CLI or a new stream produces the same messages, and the backend can update messages by ID. The adapter uses the agent's own ID where there is one (Claude message IDs, pi entry IDs), and otherwise derives one from the message's position in the source (a line number, a Codex response-item index, a message index in a single-document transcript). Never random.

Compact lines today carry `id` only where the agent provided one, so derived IDs are marked `"synthetic": true` and left out of compact output. That keeps checkpoints byte-identical to today's.

### What each adapter emits

Today's compactors look ahead only a bounded distance, so each maps onto records:

| Agent format | Compaction today | Records |
| --- | --- | --- |
| Claude Code, Cursor, Droid (JSONL) | Merges *consecutive* assistant entries with the same message ID; inlines tool results from the *immediately following* user entry; that entry's text or images become a separate user line. | `message` for a new message ID, `append` for further fragments, `result` for each tool result, `message` for user text. The adjacency rules stay in the adapter: it decides which `id` a record targets. |
| Codex | An assistant message absorbs the function calls, their outputs and `token_count` lines that follow it. | `message`, then `append` per tool call, `result` per output, `usage` per token count, all on the message's derived ID. |
| Copilot | A pending assistant line collects tool results as they arrive. | `message`, `result`. |
| OpenCode, Gemini (single JSON document, rewritten by the agent) | Compacts the whole document. | The adapter keeps the last document it saw and diffs it per message: `message` for new or changed messages, `drop` for removed ones. |
| pi | Collects tool results across the whole file; keeps only entries on the active branch, which can change later. | `result` whenever a result appears; `drop` for entries that leave the active branch, `message` when they return. |

### How the CLI produces records

1. On a transcript change (hook or filesystem notification, as the observer does today), read the new part of the transcript, redact it, and feed it to the adapter. Single-document formats are re-read whole.
2. The adapter emits the records the new input implies and keeps whatever state it needs (the open assistant message, tool calls waiting for results).
3. Records go into the outbox as a `records` event.

The adapter consumes the transcript incrementally, so the cost per change is proportional to what changed (except for single-document formats, which are diffed whole).

Checkpoint writing keeps working as now: the commit hook compacts `full.jsonl` (adapter over the whole file, then fold), and `FullWithBoundary` keeps its boundary rule. The records are not stored in checkpoints.

Images and oversized blocks: the CLI already externalizes images out of checkpoints into `assets/`. Records follow the same order (sanitize, externalize images, redact) and reference large blobs instead of inlining them; the blobs are uploaded separately (see [Storage](#storage)).

## Upstream: events (CLI → backend)

### Envelope

```json
{
  "seq": 42,
  "ts": "2026-10-10T12:00:00.123Z",
  "kind": "records",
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

The CLI keeps events in a persistent outbox until acknowledged and retries with backoff. Consecutive unsent `records` events for the same session are merged by concatenating their records, so an outage costs one larger catch-up event, not a backlog. A failed POST never stops the session; it is reported locally and retried. (The POC stops instead, because without sequence numbers it cannot retry safely.)

### Pacing

The goal is to show messages quickly, so events are small and frequent:

- The CLI waits about 250 ms after a transcript change, so a burst of records goes out together, then sends. When nothing is in flight it sends right away; it batches more only when it falls behind (slow network, outage).
- A typical POST carries one `records` event with one to a few records, a few hundred bytes to a few KB.
- One CLI process keeps a single HTTP/2 connection for all its sessions.
- At roughly one POST every 1–2 s per active session, 1,000 active sessions are about 500 requests/s per cell. Each is cheap: a token check, a cached repo authorization, one insert.

From the agent writing a record to a viewer seeing it: about 1–2 s with the backend polling for new events, a few hundred ms with a doorbell (see [Storage](#storage)). The floor is the agent itself, which writes a record per message or content block, not per token.

### Kinds

| `kind` | `body` | Notes |
| --- | --- | --- |
| `session.open` | `{agent, agentInfo?, model, cwd, repo, branch, cliVersion, capabilities, startedBy, parentSessionId?}` | First event of every stream. `agentInfo` is ACP's `initialize` result when the CLI drives the agent over ACP. `repo` identifies the Entire repo so the backend can authorize viewers and pick the cell. `parentSessionId` is set for subagent sessions (see [Subagents](#subagents)). |
| `session.capabilities` | `{capabilities}` | Capabilities changed. |
| `session.close` | `{reason: "ended" \| "agentExit" \| "detached", error?, stderrTail?}` | Last event. `detached`: the CLI stopped carrying the session, but the agent may still run. |
| `records` | `{records}` | Transcript records (see [Transcript records](#transcript-records)). The only content-carrying event. |
| `turn.start` | `{by, command?}` | `by`: who prompted (the local user, a remote principal, or `agent` for turns with no prompt). `command`: the downstream `seq` of the `prompt` command that started it, if any. The prompt text itself arrives as a record. Replaces `_meta.entire.from`. |
| `turn.end` | `{stopReason, error?}` | From the ACP `session/prompt` response in control mode, or from lifecycle hooks (Stop, StopFailure) in observe mode. Replaces `_meta.entire.turnEnd`. Token usage is in the records. |
| `permission.request` | `{id, toolCall, options}` | Control mode: the agent asked `session/request_permission`. `id` is chosen by the CLI, unique within the stream; `toolCall` and `options` are ACP's, verbatim. Transcripts don't record pending questions, so observe mode never sends this. |
| `permission.resolved` | `{id, outcome, by}` | Final decision, whoever made it. `outcome` is ACP's `RequestPermissionOutcome`. `by`: `local`, `auto`, a remote principal, or `cancel`. Viewers withdraw the question on this event. |
| `command.result` | `{command, ok, result?, error?}` | Outcome of a downstream command (`command` = its downstream `seq`). `error.code`: `expired`, `refused`, `unsupported`, `agent` (the agent returned a JSON-RPC error, included as `error.data`). |
| `config` | `{configOptions?, modes?, models?}` | Control mode: the session's current settings, from ACP session results and `session/set_config_option` responses, so viewers can offer `config.set`. |
| `subagent.spawned` | `{childSessionId, toolCallId?, name, task?}` | On the parent's stream: a subagent the CLI streams as its own session. `toolCallId` links it to the launching `tool_use` block in the parent's transcript. Replaces the POC's non-standard `subagent_spawned` session update. |
| `notice` | `{level, text}` | Human-readable diagnostics from the CLI (adapter warnings, a transcript the CLI could not read). Not agent content. |

There is no replay marker: a viewer that opens a session gets every message so far, and a stream that starts mid-session sends records from the beginning of the transcript, so "history" is simply the records that existed before the viewer arrived.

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
| `prompt` | `{prompt: ContentBlock[]}` | Queues it. When no turn is running, sends ACP `session/prompt` and emits `turn.start` with `by: from`; the prompt and reply then arrive as records; on the response, `turn.end` and `command.result`. |
| `cancel` | `{}` | Sends ACP `session/cancel` for the running turn. A queued prompt from the same sender is dropped instead. |
| `permission.answer` | `{id, outcome}` | If permission request `id` is still open, answers it with `outcome` and emits `permission.resolved` with `by: from`. Otherwise `command.result` with `refused`. |
| `config.set` | `{configId, value}` | ACP `session/set_config_option` (or `session/set_mode` / `session/set_model` for agents without config options), then `config` and `command.result`. |

JSON-RPC IDs never cross the network. The CLI allocates its own IDs on the ACP connection and correlates by command `seq` and permission `id`. (The POC's `relay-N` and `perm-N` request IDs go away.)

## Where content comes from in control mode

Control needs an ACP connection, but content still comes from the transcript:

- **Agents that write a transcript while driven over ACP** (Claude Code through `claude-agent-acp` writes its usual session JSONL; Codex writes its rollout files): the CLI follows that file exactly as in observe mode. ACP carries only control.
- **Agents that don't** (to be checked per agent): the CLI builds records from the agent's ACP `session/update`s. ACP updates are already incremental (message chunks, tool call updates), so this is one more adapter, used only for these agents, and its output goes through the same redaction as transcripts.

Either way the backend and viewers see the same `records` events.

## Arbitration

The CLI owns the agent, so it is the single arbiter. The backend does not serialize anything.

- **Prompts** are queued FIFO in arrival order across local and remote senders; one turn at a time. A prompt arriving mid-turn waits; viewers see it as pending until its `turn.start` (or its `command.result`, if refused or expired).
- **Permission requests** are offered to the local user and, if the `permissions` capability is on, to remote viewers. The first answer wins; later ones get `command.result` `refused`. A cancelled turn resolves open requests with `cancelled`.

## Subagents

A subagent the CLI can follow (a Claude subagent transcript, a Codex child thread) is its own session with its own stream and records, `parentSessionId` set in its `session.open`. The parent's stream announces it with `subagent.spawned`, so a viewer of the parent can link the launching tool call to the child and subscribe to it. Authorization follows the root session. Commands address a subagent session only if its own capabilities allow it; usually they do not, since the root agent owns its subagents.

A subagent the CLI cannot follow stays a tool call in the parent's transcript, as in stored sessions.

## Storage

The backend is entire-api, in the repo's cell: live content stays in the same region as the repo's checkpoints, and CLIs reach it through the same client-driven cell routing (`409 wrong_cell`) as other repo-scoped requests.

### Postgres, one row per event

Every accepted event is one row; nothing is rewritten while the session runs.

```text
stream_sessions  (repo_id, session_id)                      stream_id, owner, capabilities, state,
                                                            last_seq, opened_at, closed_at, expires_at
stream_events    (repo_id, session_id, stream_id, seq)      kind, ts, body
stream_commands  (repo_id, session_id, seq)                 from, kind, body, expires_at, result
```

- **Writes.** A POST locks the `stream_sessions` row, checks `seq` contiguity against `last_seq`, inserts the new events, and advances `last_seq`, in one transaction. Duplicates hit the primary key and are skipped.
- **Command sequence numbers** use the existing gapless scoped counter (`allocateScopedEventID`).
- **Reads.** A viewer snapshot is one primary-key range scan over the session's `stream_events`, folded in order. A viewer catching up reads only rows after its cursor. A long, busy session has a few thousand rows.
- **Merging rows.** If sessions get long enough for row count to matter, the backend can merge runs of `records` rows into one row (for example at turn ends). Readers see the same records.
- **Large blobs** (images, oversized tool output) go to object storage in the cell and are referenced from records, like the CLI's checkpoint `assets/`. Postgres rows stay small.
- **Signaling viewers.** Start by polling for new rows every second, as entire-api's existing SSE hubs do. If that is too slow, add a NATS doorbell per session (as `refstream` does) so hubs read right away. Avoid `LISTEN/NOTIFY`.

### Retention

Rows live only while the session runs, plus a grace period:

- A session's rows are deleted once it has closed **and** a checkpoint for the session that was created after the close has reached entiredb (entire-api sees checkpoints arrive on `repo_refs_v1`). Each checkpoint snapshots the whole session so far, so such a checkpoint contains everything that was streamed.
- Checkpoints are usually written at the next commit and pushed later, often after the session ended, so deleting at close would lose content. The grace period covers that gap.
- A TTL deletes rows regardless after a fixed time (for example 7 days after close), for sessions that are never committed or never pushed.
- Repo purges delete live rows too (`repoPurgeTables`).

Deleting rows doesn't remove them from database backups and point-in-time recovery, which keep them for the backup retention window. That needs a privacy review, like any repo content in Postgres.

### Alternatives considered

- **Git (entiredb), a force-pushed ref per live session.** Reuses checkpoint authorization and residency, but `refs/entire/*` is reserved and would need a new refpolicy carve-out (push, visibility, no RSL recording, no mirroring); every update fires a ref event at `repo_refs_v1` consumers; per-push and GC cost in entiredb are unknown; latency is seconds; and commands would still need the API.
- **Object storage as the primary store.** Appends become whole-object writes at roughly $5 per million requests, about $6k/month at 1,000 sessions writing every 2 s, and sequencing and commands would still need Postgres. Used only for large blobs.

## Viewer API (backend ↔ entire.io)

```http
GET  /v1/stream/sessions/{sessionId}/events     (SSE, Last-Event-ID = "{streamId}:{seq}")
POST /v1/stream/sessions/{sessionId}/commands   {kind, body} → {seq}
GET  /v1/stream/sessions?repo=…                 live sessions a viewer may see
```

The events SSE starts with a snapshot (session metadata, capabilities, the folded message list, open permission requests), then streams live events in upstream order. Records reach viewers already folded and converted to entire-api's `TranscriptMessage`, as `{upsert, remove}`: the new state of every message a `records` event touched, and the IDs of dropped messages. Viewers replace messages by ID and append new ones, so entire.io renders live sessions with the same timeline components and types as stored ones. The conversion is the unified parser's per-line mapping, applied per message, with its one piece of state (whether a user message was already emitted) kept per session. Command results reach the sender as `command.result` events on the same stream. A viewer reconnecting with `Last-Event-ID` gets the events after it while they are still stored, and a fresh snapshot otherwise. This matches the resume pattern entire.io's BFF already proxies (`api/src/lib/sse-stream.ts`).

## Handover to stored sessions

When a checkpoint for the session lands, its `transcript.jsonl` was produced by the same fold from the same redacted transcript, so it shows the same messages as the live view up to that point. The backend marks the live session as checkpointed and, once the session closes, viewers can be pointed at the stored session page. Small differences are possible if the checkpoint was written by a different CLI version than the one streaming; the stored transcript wins after close.

Today entire-api renders stored sessions from `full.jsonl` with its per-agent parsers, not from `transcript.jsonl` (see [Open questions](#open-questions)). Until that changes, stored and live views match in content but not necessarily in message IDs or exact shape, so the handover is a page switch, not a seamless continuation.

## Security

Remote control is remote code execution on a developer's machine. The protocol makes these decisions explicit:

- **Authentication.** CLI and viewers use entire-core access tokens, verified as entire-api does (issuer JWKS, `aud`). The principal is recorded on every stream and every command.
- **Local consent is the ceiling.** `control` capabilities exist only when the local user started the session with remote control enabled (a flag or setting on the CLI command that launches the agent), and can be revoked locally at any time. No server-side setting can turn them on.
- **Authorization** happens in the backend, per command kind. Viewing follows repository read access plus session visibility. Prompting, cancelling and settings default to the session owner only; granting them to others is an explicit per-session action. Answering permission requests remotely is a separate grant, off by default even for the owner, because it bypasses the local approval the agent relies on.
- **The CLI re-checks.** It refuses command kinds whose capability is off, regardless of what the backend sent.
- **Audit.** Commands and their results are persisted, so a session's commands are the audit log of who made the agent do what. Their retention is decided separately from live content (see [Open questions](#open-questions)).
- **Content.** Transcripts are redacted before the adapter sees them, with the same scanners and ordering as checkpoints. `permission.request` tool inputs and `config` values come from ACP, not the transcript, and need the same redaction.

## Mapping from the POC

| POC (`acp-debug-server`, `acp-chat`, `entire stream`) | This protocol |
| --- | --- |
| ACP `initialize` / `session/new` POSTed to the server, `Acp-Connection-Id` | `session.open` event; streams are addressed by URL, no connection handshake |
| Transcript records translated to ACP `session/update` (`internal/streamobserver/transcript.go`, `internal/stream/codexmap.go`) | Append-only `records` from the CLI's per-agent adapters, folded by the shared fold |
| `session/update` from an ACP-driven agent (`acp-chat`) | Control only; content from the agent's transcript, or the ACP adapter |
| `_meta.entire.agent` | `session.open` (`agentInfo`, `cwd`, …) and `config` |
| `_meta.entire.replay` start/end | Not needed: streams send records from the start of the transcript |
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
| Failed POST stops the observer | Outbox + `seq` + `ack`; retries are idempotent; `records` events merge |
| In-memory server state | Postgres rows in the repo's cell, deleted once a checkpoint covers the session |

A low-risk path: split the Claude Code compactor into adapter and fold first, behind the existing golden tests, then teach `acp-debug-server` this protocol alongside the current one, have `entire stream` emit records with that adapter, and render the folded messages in `/debug/view`. That exercises the whole design, including v2 commands through `acp-chat`, before any backend work.

## Open questions

1. **Where the fold lives.** The CLI and entire-api both need it. Options: a small shared Go module, entire-api importing the CLI's package, or two implementations held together by a shared conformance suite (records in, compact lines out). Two implementations will drift without that suite.
2. **Stored rendering.** entire-api renders stored sessions from `full.jsonl` with per-agent parsers and only uses the unified parser when content is already in the compact format. Rendering stored sessions from `transcript.jsonl` (falling back to `full.jsonl` where it is missing, for example above the CLI's 50 MB cap) would make live and stored views identical. That also needs stable IDs on every compact line: writing the fold's IDs into user lines and synthetic IDs is an additive change to the format.
3. **Session ID join.** Confirm that observed and ACP-launched session IDs equal the IDs the CLI writes into checkpoints, for every agent. ACP adapters may mint their own session IDs.
4. **Liveness between records.** Agents write a transcript record per message or content block, not per token, so a long answer appears in steps. Is that enough, or should control mode add optional, non-persisted `activity` events carrying ACP message chunks for a typing effect, superseded by the next `records` event?
5. **Retention values.** The grace period after close, and how long command history is kept for audit after live content is deleted.
6. **Subagent IDs.** Do checkpoints record subagent sessions under the same IDs the stream uses (Claude `agentId`, Codex thread ID), so a live child session joins its stored subagent transcript?
7. **Size caps.** Per record and per event, and the threshold for moving a block into object storage.
8. **Agents without transcripts under ACP.** Which agents need the ACP adapter, and does its output fold into what their checkpoint compactor produces later?
9. **Local UI in control mode.** When the CLI owns the agent, the user's terminal shows the CLI's rendering rather than the agent's own TUI. Is that acceptable, or does v2 need agent-specific injection (for agents that offer one) to keep native UIs?
10. **Transport.** POST + SSE matches existing entire.io infrastructure and resumes simply. A single WebSocket per CLI process (multiplexing sessions) would reduce connections; the envelope is the same either way.
