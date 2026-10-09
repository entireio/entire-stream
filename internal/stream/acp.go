package stream

// The ACP side of a Codex stream, with main's observer conventions
// (internal/streamobserver): POST initialize for a connection, then
// session/update messages keyed by the native thread ID, marked read-only
// with _meta.entire events. HTTP 2xx means the server accepted an update,
// not that it rendered or stored it.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	headerConnectionID = "Acp-Connection-Id"
	headerSessionID    = "Acp-Session-Id"
	// maxRecordBytes bounds one update: a larger one fails the stream
	// visibly instead of being cut.
	maxRecordBytes = 4 << 20
	// sendTimeout bounds one POST.
	sendTimeout = 10 * time.Second
)

// errDeliveryUnknown marks a send whose outcome the server never confirmed.
var errDeliveryUnknown = errors.New("delivery unknown")

// remote is the ACP connection updates are posted on.
type remote struct {
	url    string
	connID string
	client *http.Client
}

// validateEndpoint accepts main's local endpoint shape: http on a literal
// loopback IP, no credentials, query or fragment. A server on another
// machine is reached through a tunnel to a local port.
func validateEndpoint(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("parse server URL: %w", err)
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "http" || ip == nil || !ip.IsLoopback() || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("server %q: must be http://<literal-loopback-IP>:<port>/<path> (tunnel to a remote server); content is unredacted", raw)
	}
	return nil
}

// dialRemote initializes an ACP connection on the server.
func dialRemote(ctx context.Context, endpoint string) (*remote, error) {
	if err := validateEndpoint(endpoint); err != nil {
		return nil, err
	}
	r := &remote{url: endpoint, client: &http.Client{
		Timeout:       sendTimeout,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	init := encodeJSON(rpcMessage(1, "initialize", map[string]any{
		"protocolVersion": 1, "clientInfo": map[string]any{fieldName: clientName, fieldVersion: Version}, "clientCapabilities": map[string]any{},
	}))
	h, err := r.post(ctx, "", init)
	if err != nil {
		return nil, fmt.Errorf("initialize: %w", err)
	}
	r.connID = h.Get(headerConnectionID)
	if r.connID == "" {
		return nil, fmt.Errorf("initialize: the server sent no %s header (not an ACP debug server?)", headerConnectionID)
	}
	return r, nil
}

// viewerURL is the debug viewer page of a session.
func (r *remote) viewerURL(session string) string {
	base := strings.TrimSuffix(strings.TrimSuffix(r.url, "/"), "/acp")
	return base + "/debug/view#" + url.PathEscape(session)
}

// send posts one update; it returns the bytes sent.
func (r *remote) send(ctx context.Context, rec Record) (int, error) {
	if len(rec.Payload) > maxRecordBytes {
		return 0, fmt.Errorf("update of %d bytes exceeds the %d byte limit; stream incomplete", len(rec.Payload), maxRecordBytes)
	}
	if _, err := r.post(ctx, rec.Session, rec.Payload); err != nil {
		return 0, err
	}
	return len(rec.Payload), nil
}

// post sends one JSON-RPC message. A failure after the request may have
// reached the server is errDeliveryUnknown; an HTTP error status is a
// refusal.
func (r *remote) post(ctx context.Context, session string, body []byte) (http.Header, error) {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if r.connID != "" {
		req.Header.Set(headerConnectionID, r.connID)
	}
	if session != "" {
		req.Header.Set(headerSessionID, session)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errDeliveryUnknown, err)
	}
	defer resp.Body.Close()
	msg, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("%w: reading the response: %w", errDeliveryUnknown, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("server refused the update: HTTP %d %s", resp.StatusCode, oneLine(string(msg), 200))
	}
	return resp.Header, nil
}

// update is a session/update message for session.
func update(session string, u map[string]any) json.RawMessage {
	return encodeJSON(rpcMessage(nil, "session/update", map[string]any{"sessionId": session, "update": u}))
}

// infoEvent is main's _meta.entire session_info_update event.
func infoEvent(name string, value any) map[string]any {
	return map[string]any{"sessionUpdate": "session_info_update", "_meta": map[string]any{"entire": map[string]any{name: value}}}
}
