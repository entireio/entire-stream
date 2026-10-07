// Package acpchat is a terminal chat client for an ACP agent that can mirror
// the live session to an acpdebug server.
package acpchat

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	headerConnectionID = "Acp-Connection-Id"
	headerSessionID    = "Acp-Session-Id"
)

// mirror posts the agent-side view of a session to a debug server. The first
// failure is reported once through warn and disables the mirror.
type mirror struct {
	url    string
	token  string
	client *http.Client
	warn   func(string)

	mu       sync.Mutex // serializes requests so order is preserved
	connID   string
	ready    bool
	disabled bool
	turn     int
}

func newMirror(url, handle string, warn func(string)) *mirror {
	return &mirror{
		url:    url,
		token:  demoToken(handle),
		client: &http.Client{Timeout: 5 * time.Second},
		warn:   warn,
	}
}

// demoToken builds an unsigned JWT (alg none, empty signature) naming handle.
func demoToken(handle string) string {
	enc := base64.RawURLEncoding
	payload, _ := json.Marshal(map[string]any{
		"iss":    "acp-chat",
		"sub":    "acp-chat-" + handle,
		"handle": handle,
		"exp":    time.Now().Add(time.Hour).Unix(),
	})
	return enc.EncodeToString([]byte(`{"alg":"none"}`)) + "." + enc.EncodeToString(payload) + "."
}

// do sends one request; the caller holds m.mu.
func (m *mirror) do(ctx context.Context, method, sessionID string, body any) (http.Header, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, m.url, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+m.token)
	if m.connID != "" {
		req.Header.Set(headerConnectionID, m.connID)
	}
	if sessionID != "" {
		req.Header.Set(headerSessionID, sessionID)
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%s %s: %s", method, m.url, resp.Status)
	}
	return resp.Header, nil
}

// fail warns once and disables the mirror; the caller holds m.mu.
func (m *mirror) fail(err error) {
	if m.disabled {
		return
	}
	m.disabled = true
	m.warn(fmt.Sprintf("[mirror] %v (mirroring disabled)", err))
}

// init performs the mirror's initialize handshake.
func (m *mirror) init(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, err := m.do(ctx, http.MethodPost, "", map[string]any{
		"jsonrpc": "2.0", "id": 0, "method": "initialize",
		"params": map[string]any{
			"protocolVersion": 1,
			"clientInfo":      map[string]any{"name": "acp-chat", "version": "0"},
		},
	})
	if err == nil && h.Get(headerConnectionID) == "" {
		err = fmt.Errorf("initialize: no %s header", headerConnectionID)
	}
	if err != nil {
		m.fail(err)
		return
	}
	m.connID = h.Get(headerConnectionID)
	m.ready = true
}

// post sends a session-scoped JSON-RPC message.
func (m *mirror) post(sessionID string, body any) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ready || m.disabled {
		return
	}
	if _, err := m.do(context.Background(), http.MethodPost, sessionID, body); err != nil {
		m.fail(err)
	}
}

// update mirrors a session/update with params exactly as received.
func (m *mirror) update(sessionID string, params json.RawMessage) {
	m.post(sessionID, map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": params})
}

// userMessage mirrors the user's prompt as a user_message_chunk.
func (m *mirror) userMessage(sessionID, text string) {
	m.update(sessionID, mustJSON(map[string]any{
		"sessionId": sessionID,
		"update": map[string]any{
			"sessionUpdate": "user_message_chunk",
			"content":       map[string]any{"type": "text", "text": text},
		},
	}))
}

// event mirrors something the agent's update stream does not carry (a turn
// end, a permission decision, the agent's own info) as a session_info_update
// with _meta.entire.<name>. Only session/update messages reach viewers, and
// unknown sessionUpdate kinds break v1 SDKs, so this is the v1-safe channel.
func (m *mirror) event(sessionID, name string, v any) {
	m.update(sessionID, mustJSON(map[string]any{
		"sessionId": sessionID,
		"update": map[string]any{
			"sessionUpdate": "session_info_update",
			"_meta":         map[string]any{"entire": map[string]any{name: v}},
		},
	}))
}

// turnEnd mirrors the end of a prompt turn as a JSON-RPC response followed by a
// turnEnd event. end holds stopReason and, when the prompt failed, error.
func (m *mirror) turnEnd(sessionID string, end map[string]any) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.turn++
	id := fmt.Sprintf("turn-%d", m.turn)
	m.mu.Unlock()
	m.post(sessionID, map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": end["stopReason"]}})
	// Viewers don't see responses, so also announce the turn end as an event.
	m.event(sessionID, "turnEnd", end)
}

// close ends the mirror connection; a no-op when it never started or failed.
func (m *mirror) close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ready || m.disabled {
		return nil
	}
	m.ready = false
	_, err := m.do(ctx, http.MethodDelete, "", nil)
	return err
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
