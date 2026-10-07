# entire-stream

Tooling for streaming live agent sessions in Entire over the
[Agent Client Protocol](https://agentclientprotocol.com) (ACP).

## acp-debug-server

A local ACP [Streamable HTTP](https://agentclientprotocol.com/rfds/streamable-http-websocket-transport)
endpoint that logs everything a client sends: every message, who sent it
(Entire JWT claims, decoded without verification), session lifecycle (turns,
waiting for input, resume, end), failures, tool calls, skills and subagents.
It answers just enough for spec-following clients to create, prompt, list,
load, resume and close sessions, and forwards live updates between everyone
in a session.

```sh
go run ./cmd/acp-debug-server                 # http://127.0.0.1:8787/acp
go run ./cmd/acp-debug-server --compact       # summaries and events only
go run ./cmd/acp-debug-server --full          # never abbreviate message bodies
go run ./cmd/acp-debug-server --jsonl out.jsonl --addr 127.0.0.1:0
```

Point an ACP client (e.g. `entire stream`) at `http://127.0.0.1:8787/acp`.
It serves HTTP/1.1 and unencrypted HTTP/2 (h2c) on the same port.

Debug endpoints:

- `GET /debug/sessions`: tracked state of every session (JSON)
- `GET /debug/messages/{seq}`: the exact original bytes of log entry `#seq`

Log markers: `●` info, `◆` waiting for input, `↻` resume/replay/forward,
`✗` failure, `⚠` warning, `■` session ended (followed by a summary).

The server never rejects a request: spec violations are logged as `spec:`
notes. Identity is shown and ownership changes are flagged, never enforced.
State is in memory only.

### Testing

```sh
go test -race ./...                           # unit tests
go run ./cmd/acp-debug-server &               # then:
scripts/smoke.sh                              # curl replay + state checks
pip install "agent-client-protocol[http]==0.12.1"
python scripts/interop/client.py              # official ACP Python SDK interop
```

Design: `docs/superpowers/specs/2026-10-06-acp-debug-server-design.md`.
