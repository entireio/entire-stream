package stream

// The ACP side of a stream: the agent-side HTTP/SSE profile the debug server
// speaks (as internal/acpchat/mirror.go does), plus the native stream
// envelope from docs/specs/acp-session-ingestion.md. HTTP 202 means the
// server accepted a record, not that it parsed, rendered or stored it.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const (
	headerConnectionID = "Acp-Connection-Id"
	headerSessionID    = "Acp-Session-Id"
	// maxRecordBytes matches the server's per-record limit: a larger record
	// fails the stream visibly instead of being cut.
	maxRecordBytes = 4 << 20
	// sendTimeout bounds one record POST.
	sendTimeout = 10 * time.Second
	// nativeVersion is the ingestion agreement version this plugin speaks.
	nativeVersion = 1
)

// streamMeta is session/new params._meta.entire.stream.
type streamMeta struct {
	Version         int    `json:"version"`
	Provider        string `json:"provider"`
	SourceSessionID string `json:"sourceSessionId"`
	SourceVersion   string `json:"sourceVersion,omitempty"`
	Boundary        string `json:"boundary"`
	ReadOnly        bool   `json:"readOnly"`
}

// remote is one observation session on an ACP debug server.
type remote struct {
	url    string
	token  string
	client *http.Client // bounded POSTs
	stream *http.Client // long-lived SSE

	connID, sessID string
	seq            int64

	mu      sync.Mutex
	pending map[string]chan sseMessage // requests awaiting a reply on the connection stream

	stopStreams context.CancelFunc
	lost        chan error // receives once if a stream breaks while open
	closing     chan struct{}
	lostOnce    sync.Once
}

type sseMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

// errDeliveryUnknown marks a send whose outcome the server never confirmed.
var errDeliveryUnknown = errors.New("delivery unknown")

// dialRemote connects to the server, checks it parses native streams,
// creates the observation session and opens its streams.
func dialRemote(ctx context.Context, endpoint string, meta streamMeta, cwd string) (*remote, error) {
	if _, err := url.ParseRequestURI(endpoint); err != nil {
		return nil, fmt.Errorf("invalid server URL %q: %w", endpoint, err)
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("cookie jar: %w", err)
	}
	r := &remote{url: endpoint, token: demoToken(), pending: map[string]chan sseMessage{},
		lost: make(chan error, 1), closing: make(chan struct{})}
	r.client, r.stream = httpClients(true, jar)

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	init := rpcMessage(0, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientInfo":      map[string]any{"name": clientName, fieldVersion: Version},
		// No _meta.entire.relay: an observer never runs prompts for others.
		"clientCapabilities": map[string]any{},
	})
	body, h, err := r.post(ctx, "", init)
	if err != nil { // no h2c there? retry over HTTP/1.1 once
		r.client, r.stream = httpClients(false, jar)
		body, h, err = r.post(ctx, "", init)
	}
	if err != nil {
		return nil, fmt.Errorf("initialize: %w", err)
	}
	r.connID = h.Get(headerConnectionID)
	if r.connID == "" {
		return nil, fmt.Errorf("initialize: the server sent no %s header (not an ACP Streamable HTTP endpoint?)", headerConnectionID)
	}
	var res struct {
		Result struct {
			AgentCapabilities struct {
				Meta struct {
					Entire struct {
						NativeStreamVersion int `json:"nativeStreamVersion"`
					} `json:"entire"`
				} `json:"_meta"`
			} `json:"agentCapabilities"`
		} `json:"result"`
	}
	decodeLenient(body, &res) // a missing capability is reported below
	if v := res.Result.AgentCapabilities.Meta.Entire.NativeStreamVersion; v != nativeVersion {
		r.closeConn(context.Background())
		return nil, fmt.Errorf("the server at %s cannot parse native session streams (nativeStreamVersion %d, need %d); use an acp-debug-server with native ingestion", endpoint, v, nativeVersion)
	}

	sctx, stop := context.WithCancel(context.Background())
	r.stopStreams = stop
	if err := r.openStream(ctx, sctx, ""); err != nil {
		r.close(context.Background())
		return nil, fmt.Errorf("connection stream: %w", err)
	}
	reply := r.expect("new")
	_, _, err = r.post(ctx, "", rpcMessage("new", "session/new", map[string]any{
		"cwd": cwd, "mcpServers": []any{}, "_meta": map[string]any{"entire": map[string]any{"stream": meta}},
	}))
	if err != nil {
		r.close(context.Background())
		return nil, fmt.Errorf("session/new: %w", err)
	}
	select {
	case m := <-reply:
		if m.Error != nil {
			r.close(context.Background())
			return nil, fmt.Errorf("session/new: %w", m.Error)
		}
		var s struct {
			SessionID string `json:"sessionId"`
		}
		decodeLenient(m.Result, &s) // a missing id is reported below
		r.sessID = s.SessionID
	case <-ctx.Done():
		r.close(context.Background())
		return nil, fmt.Errorf("session/new: no reply on the connection stream: %w", ctx.Err())
	}
	if r.sessID == "" {
		r.close(context.Background())
		return nil, errors.New("session/new: the reply had no sessionId")
	}
	if err := r.openStream(ctx, sctx, r.sessID); err != nil {
		r.close(context.Background())
		return nil, fmt.Errorf("session stream: %w", err)
	}
	return r, nil
}

// viewerURL is the debug viewer page for the observation session.
func (r *remote) viewerURL() string {
	u, err := url.Parse(r.url)
	if err != nil {
		return ""
	}
	u.Path = strings.TrimSuffix(u.Path, "/acp") + "/debug/view"
	u.RawQuery = ""
	u.Fragment = r.sessID
	return u.String()
}

// send posts one native record. It returns the record's size.
func (r *remote) send(ctx context.Context, rec Record) (int, error) {
	if len(rec.Payload) > maxRecordBytes {
		return 0, fmt.Errorf("%s record of %d bytes exceeds the %d byte limit", rec.Kind, len(rec.Payload), maxRecordBytes)
	}
	r.seq++
	msg := rpcMessage(nil, "session/update", map[string]any{
		"sessionId": r.sessID,
		"update": map[string]any{"sessionUpdate": "session_info_update", "_meta": map[string]any{"entire": map[string]any{
			"stream": map[string]any{fieldVersion: nativeVersion, "seq": r.seq, "observedAt": rec.ObservedAt.UTC().Format(time.RFC3339Nano),
				"kind": rec.Kind, "payload": rec.Payload},
		}}},
	})
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	if _, _, err := r.post(ctx, r.sessID, msg); err != nil {
		return 0, err
	}
	return len(rec.Payload), nil
}

// close ends the observation session and connection, best effort and
// bounded by ctx. Capture has already stopped; nothing is retried.
func (r *remote) close(ctx context.Context) {
	select {
	case <-r.closing:
		return
	default:
		close(r.closing)
	}
	if r.sessID != "" {
		// Best effort: capture has already stopped and nothing is retried.
		_, _, _ = r.post(ctx, r.sessID, rpcMessage("close", "session/close", map[string]any{"sessionId": r.sessID})) //nolint:errcheck // see above
	}
	r.closeConn(ctx)
	if r.stopStreams != nil {
		r.stopStreams()
	}
}

func (r *remote) closeConn(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, r.url, nil)
	if err != nil {
		return
	}
	r.headers(req, "")
	if resp, err := r.client.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}

func (r *remote) headers(req *http.Request, sessionID string) {
	req.Header.Set("Authorization", "Bearer "+r.token)
	if r.connID != "" {
		req.Header.Set(headerConnectionID, r.connID)
	}
	if sessionID != "" {
		req.Header.Set(headerSessionID, sessionID)
	}
}

// post sends one JSON-RPC message. A transport failure after the request
// may have reached the server is errDeliveryUnknown; an HTTP error status
// is a refusal with the server's reason.
func (r *remote) post(ctx context.Context, sessionID string, body any) ([]byte, http.Header, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return nil, nil, fmt.Errorf("encode the request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.url, bytes.NewReader(b))
	if err != nil {
		return nil, nil, fmt.Errorf("build the request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	r.headers(req, sessionID)
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", errDeliveryUnknown, err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil && resp.StatusCode < 300 {
		return nil, nil, fmt.Errorf("%w: reading the response: %w", errDeliveryUnknown, err)
	}
	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		why := strings.TrimSpace(string(out))
		if json.Unmarshal(out, &e) == nil && e.Error != "" {
			why = e.Error
		}
		return nil, nil, fmt.Errorf("server refused (%s): %s", resp.Status, why)
	}
	return out, resp.Header, nil
}

// expect registers a request id whose reply arrives on the connection stream.
func (r *remote) expect(id string) <-chan sseMessage {
	ch := make(chan sseMessage, 1)
	r.mu.Lock()
	r.pending[`"`+id+`"`] = ch
	r.mu.Unlock()
	return ch
}

// openStream opens the connection stream (sessionID "") or a session
// stream and reads it until sctx ends. Opening is bounded by ctx; a stream
// that breaks while the remote is open is reported once on r.lost.
func (r *remote) openStream(ctx, sctx context.Context, sessionID string) error {
	req, err := http.NewRequestWithContext(sctx, http.MethodGet, r.url, nil)
	if err != nil {
		return fmt.Errorf("build the stream request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	r.headers(req, sessionID)
	type opened struct {
		resp *http.Response
		err  error
	}
	ch := make(chan opened, 1)
	go func() {
		resp, err := r.stream.Do(req) //nolint:bodyclose // closed by the reader below, or when opening is abandoned
		ch <- opened{resp, err}
	}()
	var o opened
	select {
	case o = <-ch:
	case <-ctx.Done():
		go func() { // the request may still succeed: do not leak its body
			if late := <-ch; late.err == nil {
				closeQuietly(late.resp.Body)
			}
		}()
		return fmt.Errorf("open the stream: %w", ctx.Err())
	}
	if o.err != nil {
		return o.err
	}
	if o.resp.StatusCode != http.StatusOK {
		closeQuietly(o.resp.Body)
		return fmt.Errorf("GET %s: %s", r.url, o.resp.Status)
	}
	go func() {
		defer closeQuietly(o.resp.Body)
		sc := bufio.NewScanner(o.resp.Body)
		sc.Buffer(nil, 16<<20)
		for sc.Scan() {
			data, ok := strings.CutPrefix(sc.Text(), "data: ")
			if !ok {
				continue
			}
			var m sseMessage
			if json.Unmarshal([]byte(data), &m) != nil || len(m.ID) == 0 || m.Method != "" {
				continue
			}
			r.mu.Lock()
			reply, ok := r.pending[string(m.ID)]
			delete(r.pending, string(m.ID))
			r.mu.Unlock()
			if ok {
				reply <- m
			}
		}
		select {
		case <-r.closing:
			return
		case <-sctx.Done():
			return
		default:
		}
		why := "closed by the server"
		if err := sc.Err(); err != nil {
			why = err.Error()
		}
		scope := "connection"
		if sessionID != "" {
			scope = "session"
		}
		r.lostOnce.Do(func() { r.lost <- fmt.Errorf("ACP %s stream ended: %s", scope, why) })
	}()
	return nil
}

// httpClients returns HTTP/2 (h2c over plain http, as the Streamable HTTP
// RFD requires) or HTTP/1.1 clients sharing the server's cookies.
func httpClients(h2 bool, jar http.CookieJar) (client, stream *http.Client) {
	p := new(http.Protocols)
	p.SetHTTP2(true)
	if h2 {
		p.SetUnencryptedHTTP2(true)
	} else {
		p.SetHTTP1(true)
	}
	tr := &http.Transport{Protocols: p}
	return &http.Client{Timeout: sendTimeout, Transport: tr, Jar: jar}, &http.Client{Transport: tr, Jar: jar}
}

// demoToken is an unsigned JWT naming the local user, which the debug
// server shows as the poster's identity (display only, not authentication).
func demoToken() string {
	handle := os.Getenv("USER")
	if handle == "" {
		handle = clientName
	}
	enc := base64.RawURLEncoding
	payload := encodeJSON(map[string]any{"iss": clientName, "sub": clientName + "-" + handle, "handle": handle,
		"exp": time.Now().Add(24 * time.Hour).Unix()})
	return enc.EncodeToString([]byte(`{"alg":"none"}`)) + "." + enc.EncodeToString(payload) + "."
}
