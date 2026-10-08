# PoC ACP ingestion agreement

Status: proposed minimal agreement, updated 2026-10-08.

This document specifies **what the plugin sends so the server can render the
session**. It accompanies the [PoC specification](session-streaming.md). It
separates capture from server-side parsing without introducing a new service
or a production delivery protocol.

## Reuse existing transport

Use `internal/acpdebug` at
[`301add4`](https://github.com/entireio/entire-stream/tree/301add415edfe7e8b8d48cdd8dbe3b522b58f317)
and HTTP/SSE mechanics from `internal/acpchat/mirror.go`:

1. POST `initialize` to `/acp`; read the inline result and `Acp-Connection-Id`.
2. Require proposed capability
   `agentCapabilities._meta.entire.nativeStreamVersion: 1`. Otherwise fail with
   a message that this server cannot parse native PoC streams.
3. Open connection SSE with `Acp-Connection-Id`, complete initialization, and
   send `session/new` with `cwd`, empty `mcpServers`, and metadata below.
   Correlate its RPC result on connection SSE; HTTP 202 is not the result.
4. Use the returned remote `sessionId` and `Acp-Session-Id` for session traffic.
   Open session SSE for replies/lifecycle; POST `session/update` in source order.
5. On stop, close the remote observation session and plugin connection on a
   best-effort basis. Local capture stops immediately even if the server is down.

This is the repo's agent-side mirror/relay behavior, not a promise that any ACP
endpoint accepts native uploads. Capability handling and the native parser are
new PoC work. Do not advertise `_meta.entire.relay: true`; observation sessions
are read-only, with prompt/permission controls disabled in the viewer.

## Session identity

Add to `session/new` params under `_meta`:

```json
{
  "entire": {
    "stream": {
      "version": 1,
      "provider": "codex",
      "sourceSessionId": "native-thread-id",
      "boundary": "next-turn",
      "readOnly": true
    }
  }
}
```

Provider is `codex` or `claude`. The native ID identifies the selected source;
the server-issued ACP ID identifies this observation run. Every manual restart
creates a new observation session. The server retains this metadata for parsing
and viewer behavior; that handling must be added.

## Native record envelope

Send each record in `session_info_update._meta.entire.stream`:

```json
{
  "jsonrpc": "2.0",
  "method": "session/update",
  "params": {
    "sessionId": "remote-observation-id",
    "update": {
      "sessionUpdate": "session_info_update",
      "_meta": {
        "entire": {
          "stream": {
            "version": 1,
            "seq": 1,
            "observedAt": "2026-10-08T10:00:00Z",
            "kind": "codex.notification",
            "payload": {
              "method": "item/agentMessage/delta",
              "params": {
                "threadId": "native-thread-id",
                "turnId": "native-turn-id",
                "itemId": "native-item-id",
                "delta": "Hello"
              }
            }
          }
        }
      }
    }
  }
}
```

The example illustrates the envelope; actual provider payloads come from pinned
fixtures. Sequence starts at 1 per observation and increases in send order. It
helps diagnose gaps; it is not a durable receipt.

| Kind | Payload |
| --- | --- |
| `codex.notification` | Native notification method and params |
| `claude.transcript` | One complete native transcript JSONL object |
| `claude.hook` | Hook name and original hook JSON needed for lifecycle |

Use native Codex status notifications and Claude permission/failure hooks to
project observed waiting/error states without enabling remote approval handling.
For Claude terminal hooks, the capture loop sends final available transcript
records before the corresponding terminal state, after a bounded settle/read.
`MessageDisplay` previews are outside the baseline. The exploration's capped,
normalized stream files are not valid native payload fixtures; collect original
provider records and retain their identifiers for server parsing.

Keep native IDs and timestamps. `observedAt` is plugin receive time. No client
chat model, batch API, history import, or binary attachment transport is needed.
Do not upload unrelated records or old snapshots. Oversized records produce a
visible incomplete-stream error rather than silent truncation.

## Server projection and proof

Validate version, session association, kind, and payload. Dispatch to a small
provider parser and feed ordinary chat/tool updates into the existing tracker
and viewer. Do not recursively ingest projected updates.

- Reconstruct text and correlate tool calls/results/errors with stable identities.
- Reconcile deltas/completed items without duplicate responses.
- Track native turn start/end using the existing tracker representations where suitable.
- Show unsupported blocks as placeholders and expose parser errors in debug/viewer diagnostics.
- Produce an Entire-compatible sample with `id`, `role`, `content`, `timestamp`, and `toolCalls`.

Raw debug logs establish transport only. Parsed chat and tools in the viewer
establish the end-to-end PoC. Check one fixture per provider, new-only filtering,
read-only behavior, missing capability, invalid/oversized records, and visible
network interruption. Reuse existing HTTP/SSE smoke and interop checks.

## Delivery limits

Delivery uses bounded client memory and existing bounded server memory. HTTP
202 does not establish parsing or persistence. On transport failure or queue
overflow, stop capture and show the stream as incomplete. Do not automatically
retry an ambiguous POST. Manual restart starts at the next turn in a new
observation session. Unstream discards unsent records; it cannot retract content.

No receipt/checkpoint RPC, disk outbox, replay negotiation, deduplication store,
or durable close protocol is required. Revisit these only if the experiment
justifies dependable background streaming.

Use a trusted endpoint or existing SSH tunnel to the loopback-bound debug server
for the remote demo. Diagnostic identity decoding is not authentication; do not
expose this unauthenticated debug service publicly.

Metadata follows [ACP extensibility](https://agentclientprotocol.com/protocol/v1/extensibility).
Transport scope is the repo's HTTP/SSE profile; see the
[remote transport RFD](https://agentclientprotocol.com/rfds/streamable-http-websocket-transport).
Additional transports are outside the PoC.
