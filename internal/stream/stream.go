// Package stream implements `entire session stream`: it observes an existing
// Claude Code or Codex session and forwards its new native records to an ACP
// debug server, which parses and renders them.
package stream

import (
	"encoding/json"
	"io"
)

// Version is the plugin version reported to the daemon and the server.
const Version = "0.1.0-poc"

// Names shared across the package.
const (
	providerCodex  = "codex"
	providerClaude = "claude"
	clientName     = "entire-stream"
	fieldVersion   = "version"
	fieldMessage   = "message"
	jsonrpcVersion = "2.0"

	hookNotification = "Notification"
	hookSessionEnd   = "SessionEnd"
	hookStop         = "Stop"
	hookStopFailure  = "StopFailure"

	fieldThreadID      = "threadId"
	methodThreadClosed = "thread/closed"

	sessionIdle     = "idle"
	sessionFailed   = "failed"
	acpDisconnected = "disconnected"
)

// decodeLenient fills v from b as far as it can. Provider messages are read
// field by field: a missing or malformed optional field stays zero, and
// callers check the fields they cannot do without.
func decodeLenient(b []byte, v any) {
	_ = json.Unmarshal(b, v) //nolint:errcheck // lenient by design: see the comment above
}

// encodeJSON marshals values built here from plain or JSON-decoded data,
// which always encode; a failure would yield "null", never a panic.
func encodeJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("null")
	}
	return b
}

// closeQuietly closes c when nothing useful can be done about a failure
// (response bodies already read, connections being abandoned).
func closeQuietly(c io.Closer) {
	_ = c.Close()
}

// rpcMessage is a JSON-RPC 2.0 request (id set) or notification (id nil).
func rpcMessage(id any, method string, params any) map[string]any {
	m := map[string]any{"jsonrpc": jsonrpcVersion, "method": method}
	if id != nil {
		m["id"] = id
	}
	if params != nil {
		m["params"] = params
	}
	return m
}
