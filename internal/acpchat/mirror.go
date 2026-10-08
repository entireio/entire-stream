// Package acpchat is a terminal chat client for an ACP agent that can mirror
// the live session to an acpdebug server.
package acpchat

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
	"strings"
	"sync"
	"time"

	"github.com/entireio/entire-stream/internal/acpclient"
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
	jar    http.CookieJar
	client *http.Client // bounded: POSTs run on the agent read loop
	stream *http.Client // unbounded: the session stream stays open
	warn   func(string)

	mu         sync.Mutex // serializes requests so order is preserved
	connID     string
	ready      bool
	disabled   bool
	turn       int
	stopListen context.CancelFunc
	agentInfo  map[string]any             // the last agent event per session, for rehandshake
	config     map[string]json.RawMessage // the session's settings as last reported, for rehandshake
	streamGen  int                        // counts listen calls, so an old stream can't touch streamOpen
	streamOpen bool                       // the current session stream is open and being read

	amu     sync.Mutex                      // guards answers and permN
	answers map[string]chan json.RawMessage // offered permission requests awaiting an answer, by id
	permN   int
}

// remotePrompt is a session/prompt the debug server relayed from another
// participant (e.g. the browser view) for this chat to run on the agent.
type remotePrompt struct {
	ID        json.RawMessage
	Params    json.RawMessage
	SessionID string // the session whose stream relayed it
}

func newMirror(url, handle string, warn func(string)) *mirror {
	m := &mirror{url: url, token: demoToken(handle), warn: warn}
	m.jar, _ = cookiejar.New(nil)
	m.client, m.stream = httpClients(true, m.jar)
	return m
}

// httpClients returns the mirror's HTTP clients: HTTP/2, also over plain
// http (h2c with prior knowledge), as the Streamable HTTP RFD requires, or
// HTTP/1.1 for servers without it. Both keep the server's cookies, which
// the RFD says clients must return. client is bounded (POSTs run on the
// agent read loop); stream is not (the session stream stays open).
func httpClients(h2 bool, jar http.CookieJar) (client, stream *http.Client) {
	p := new(http.Protocols)
	p.SetHTTP2(true) // https: negotiated
	if h2 {
		p.SetUnencryptedHTTP2(true)
	} else {
		p.SetHTTP1(true)
	}
	tr := &http.Transport{Protocols: p}
	return &http.Client{Timeout: 5 * time.Second, Transport: tr, Jar: jar}, &http.Client{Transport: tr, Jar: jar}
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
	return send(ctx, m.client, m.url, m.token, m.connID, method, sessionID, body)
}

// send sends one request to the debug server and returns the response
// headers, or an error for a failed request or a non-2xx status.
func send(ctx context.Context, client *http.Client, url, token, connID, method, sessionID string, body any) (http.Header, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	if connID != "" {
		req.Header.Set(headerConnectionID, connID)
	}
	if sessionID != "" {
		req.Header.Set(headerSessionID, sessionID)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%s %s: %s", method, url, resp.Status)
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
// initializeBody is the mirror's initialize request.
func initializeBody() map[string]any {
	return map[string]any{
		"jsonrpc": "2.0", "id": 0, "method": "initialize",
		"params": map[string]any{
			"protocolVersion": 1,
			"clientInfo":      map[string]any{"name": "acp-chat", "version": "0"},
			// This chat runs prompts, and takes permission answers, that other
			// participants send to the session.
			"clientCapabilities": map[string]any{"_meta": map[string]any{"entire": map[string]any{"relay": true}}},
		},
	}
}

// errMirrorClosed: the mirror was closed (the chat is ending).
var errMirrorClosed = errors.New("mirror closed")

// rehandshake starts a fresh connection (initialize) and re-sends the
// session's agent info with its current settings: the server restarted
// (its stream answered 404) and knows neither this client (that it takes
// relayed prompts) nor the session. Mirroring that a failed post switched
// off during the outage resumes.
func (m *mirror) rehandshake(ctx context.Context, sessionID string) error {
	m.mu.Lock()
	if !m.ready {
		m.mu.Unlock()
		return errMirrorClosed
	}
	client, url, token := m.client, m.url, m.token
	m.mu.Unlock()
	// Without m.mu: a slow server must not hold up every mirrored update
	// (and Close) while the handshake waits.
	h, err := send(ctx, client, url, token, "", http.MethodPost, "", initializeBody())
	if err == nil && h.Get(headerConnectionID) == "" {
		err = fmt.Errorf("initialize: no %s header", headerConnectionID)
	}
	if err != nil {
		return err // the old connection id stays until a new one exists
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ready {
		return errMirrorClosed
	}
	if err := ctx.Err(); err != nil {
		// The stream was left meanwhile (a session switch, or close): its
		// listener must not take over the connection the new one uses.
		return fmt.Errorf("rehandshake: %w", err)
	}
	m.connID = h.Get(headerConnectionID)
	m.resumeLocked()
	// Re-sent under the same lock that stores it (event), so a newer agent
	// event for the session cannot be overtaken by this one.
	if agent, ok := m.agentInfo[sessionID]; ok {
		m.postLocked(sessionID, eventBody(sessionID, "agent", withConfig(agent, m.config[sessionID])))
	}
	return nil
}

// resumeLocked turns mirroring back on after a failed post switched it off
// (the server was down): the stream is back. The caller holds m.mu.
func (m *mirror) resumeLocked() {
	if m.disabled {
		m.disabled = false
		m.warn("[mirror] mirroring resumed; what happened while it was off is missing from the debug server")
	}
}

// noteConfig keeps the session's settings as the agent last reported them,
// so a re-sent agent event shows them, not those at session start.
func (m *mirror) noteConfig(sessionID string, configOptions json.RawMessage) {
	if m == nil || sessionID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.config == nil {
		m.config = map[string]json.RawMessage{}
	}
	m.config[sessionID] = configOptions
}

// withConfig returns a copy of an agent event whose session result carries
// configOptions instead of the ones it had (unchanged when there are none).
func withConfig(agent any, configOptions json.RawMessage) any {
	ev, ok := agent.(map[string]any)
	if !ok || len(configOptions) == 0 {
		return agent
	}
	var session map[string]json.RawMessage
	if b, err := json.Marshal(ev["session"]); err != nil || json.Unmarshal(b, &session) != nil || session == nil {
		return agent
	}
	session["configOptions"] = configOptions
	out := make(map[string]any, len(ev))
	for k, v := range ev {
		out[k] = v
	}
	out["session"] = session
	return out
}

func (m *mirror) init(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body := initializeBody()
	h, err := m.do(ctx, http.MethodPost, "", body)
	if err != nil {
		// No HTTP/2 there? Try HTTP/1.1 before giving up, and say so.
		m.client, m.stream = httpClients(false, m.jar)
		if h1, err1 := m.do(ctx, http.MethodPost, "", body); err1 == nil {
			h, err = h1, nil
			m.warn("[mirror] the server does not speak HTTP/2; using HTTP/1.1 (the Streamable HTTP RFD requires HTTP/2)")
		}
	}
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
	m.postLocked(sessionID, body)
}

// postLocked is post for a caller that holds m.mu.
func (m *mirror) postLocked(sessionID string, body any) {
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
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if name == "agent" { // kept to tell a restarted server again (rehandshake)
		if m.agentInfo == nil {
			m.agentInfo = map[string]any{}
		}
		m.agentInfo[sessionID] = v
	}
	m.postLocked(sessionID, eventBody(sessionID, name, v))
}

// eventBody is the session_info_update that carries _meta.entire.<name>.
func eventBody(sessionID, name string, v any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": mustJSON(map[string]any{
		"sessionId": sessionID,
		"update": map[string]any{
			"sessionUpdate": "session_info_update",
			"_meta":         map[string]any{"entire": map[string]any{name: v}},
		},
	})}
}

// agentError reports a failed handshake step (initialize, session/new, ...):
// there is no session yet, so it is a connection-level _entire/agent_error
// notification, with the end of the agent's stderr.
func (m *mirror) agentError(stage string, err error, stderr string) {
	e := map[string]any{"message": err.Error()}
	var rpcErr *acpclient.RPCError
	if errors.As(err, &rpcErr) {
		e = map[string]any{"code": rpcErr.Code, "message": rpcErr.Message}
	}
	m.post("", map[string]any{"jsonrpc": "2.0", "method": "_entire/agent_error",
		"params": map[string]any{"stage": stage, "error": e, "stderr": stderr}})
}

// agentMessage forwards an agent message the debug server has no other
// channel for (an extension notification, an fs/ or terminal/ request), as
// an _entire/agent_message notification; reply is acp-chat's error answer
// to a request, if any.
func (m *mirror) agentMessage(method string, params json.RawMessage, reply *acpclient.RPCError) {
	var p struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(params, &p)
	body := map[string]any{"sessionId": p.SessionID, "message": map[string]any{"method": method, "params": params}}
	if reply != nil {
		body["reply"] = map[string]any{"error": reply}
	}
	m.post(p.SessionID, map[string]any{"jsonrpc": "2.0", "method": "_entire/agent_message", "params": body})
}

// turnEnd mirrors the end of a prompt turn as a JSON-RPC response followed by a
// turnEnd event. end holds stopReason and, when the prompt failed, error.
// replyID answers a relayed prompt; nil means a turn typed here ("turn-N").
func (m *mirror) turnEnd(sessionID string, replyID json.RawMessage, end map[string]any) {
	if m == nil {
		return
	}
	var id any = replyID
	if replyID == nil {
		m.mu.Lock()
		m.turn++
		id = fmt.Sprintf("turn-%d", m.turn)
		m.mu.Unlock()
	}
	m.post(sessionID, map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": end["stopReason"]}})
	// Viewers don't see responses, so also announce the turn end as an event.
	m.event(sessionID, "turnEnd", end)
}

// refusePrompt answers a relayed prompt with a JSON-RPC error, in the
// session it was relayed for.
func (m *mirror) refusePrompt(sessionID string, id json.RawMessage, code int, msg string) {
	m.post(sessionID, map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
}

// offerPermission sends the agent's permission request to the debug server,
// which offers it to the session's other participants. The first answer
// (the whole JSON-RPC response) arrives on the returned channel; call done
// when the question is settled. It returns a nil channel when the mirror
// cannot receive answers (disabled, or no session stream).
func (m *mirror) offerPermission(sessionID string, params json.RawMessage) (<-chan json.RawMessage, func()) {
	if m == nil {
		return nil, func() {}
	}
	m.mu.Lock()
	listening := m.ready && !m.disabled && m.streamOpen
	m.mu.Unlock()
	if !listening {
		return nil, func() {}
	}
	m.amu.Lock()
	m.permN++
	id := fmt.Sprintf("perm-%d", m.permN)
	ch := make(chan json.RawMessage, 1)
	if m.answers == nil {
		m.answers = map[string]chan json.RawMessage{}
	}
	m.answers[id] = ch
	m.amu.Unlock()
	done := func() {
		m.amu.Lock()
		delete(m.answers, id)
		m.amu.Unlock()
	}
	m.post(sessionID, map[string]any{"jsonrpc": "2.0", "id": id, "method": "session/request_permission", "params": params})
	return ch, done
}

// deliverAnswer hands a response from the session stream to the offered
// permission request it answers, if one is waiting.
func (m *mirror) deliverAnswer(id string, msg json.RawMessage) {
	m.amu.Lock()
	ch, ok := m.answers[id]
	delete(m.answers, id)
	m.amu.Unlock()
	if ok {
		ch <- msg
	}
}

// listen opens the session stream so the debug server can relay prompts
// from other participants to this chat; each relayed session/prompt request
// goes to out. It returns once the stream is open (or failed to open), so
// relays work as soon as it returns. The stream ends at close.
func (m *mirror) listen(sessionID string, out chan<- remotePrompt) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if !m.ready || m.disabled {
		m.mu.Unlock()
		return
	}
	if m.stopListen != nil { // switching sessions: leave the old stream
		m.stopListen()
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.stopListen = cancel
	m.streamGen++
	m.streamOpen = false
	gen := m.streamGen
	// setOpen records whether this stream is open, unless a newer one
	// replaced it.
	setOpen := func(open bool) {
		m.mu.Lock()
		if m.streamGen == gen {
			m.streamOpen = open
		}
		m.mu.Unlock()
	}
	token, client := m.token, m.stream
	m.mu.Unlock()
	newReq := func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.url, nil)
		if err != nil {
			return nil, err
		}
		m.mu.Lock()
		connID := m.connID // a reconnect's handshake may have replaced it
		m.mu.Unlock()
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set(headerConnectionID, connID)
		req.Header.Set(headerSessionID, sessionID)
		return req, nil
	}

	// Read once here: tests change them, and the loop outlives the test.
	retryMin, retryMax := streamRetryMin, streamRetryMax
	opened := make(chan error, 1)
	go func() {
		// Relayed prompts wait in an unbounded queue, so a full out (a
		// long turn) never holds up the answers read from the stream.
		queue := forwardPrompts(ctx, out)
		backoff := retryMin
		retry := func() bool {
			ok := sleepCtx(ctx, backoff)
			backoff = min(backoff*2, retryMax)
			return ok
		}
		reported, handshake, was404 := false, false, false
		report := func(err error) {
			if !reported {
				reported = true
				opened <- err
			}
		}
		for first := true; ; {
			if handshake {
				if err := m.rehandshake(ctx, sessionID); err != nil {
					if errors.Is(err, errMirrorClosed) || !retry() {
						return
					}
					continue
				}
				handshake = false
			}
			req, err := newReq()
			var resp *http.Response
			if err == nil {
				resp, err = client.Do(req)
			}
			if err == nil && resp.StatusCode == http.StatusNotFound {
				// The server does not know this connection: it restarted
				// (or dropped us). Initialize again, then reconnect. A
				// stream that merely broke keeps its connection, so the
				// relays and permission offers made to it still arrive.
				_ = resp.Body.Close() // nothing to read: the status says it all
				if was404 {
					// Still unknown right after a fresh initialize: this
					// server will not serve our stream, and retrying would
					// only open connection after connection.
					err := fmt.Errorf("GET %s: 404 even after a fresh initialize", m.url)
					if reported {
						m.warn(fmt.Sprintf("[mirror] session stream: %v; giving up (prompts from other participants won't reach this chat)", err))
					}
					report(err)
					return
				}
				handshake, was404 = true, true
				continue // still the first open, if it was: a 404 is not its failure
			}
			was404 = false
			if err == nil && resp.StatusCode != http.StatusOK {
				resp.Body.Close()
				err = fmt.Errorf("GET %s: %s", m.url, resp.Status)
			}
			if err != nil {
				if first {
					report(err) // listen reports a first failure
					return
				}
				if !retry() {
					return
				}
				continue
			}
			first = false
			if reported {
				m.warn("[mirror] session stream reconnected")
				m.mu.Lock()
				m.resumeLocked()
				m.mu.Unlock()
			}
			report(nil)
			backoff = retryMin
			setOpen(true)
			why := m.readStream(resp.Body, sessionID, queue)
			resp.Body.Close()
			setOpen(false)
			if ctx.Err() != nil {
				return // left on purpose: session switch or close
			}
			// It broke: say so (prompts and permission answers from others
			// stop meanwhile) and reconnect until it is back.
			m.warn(fmt.Sprintf("[mirror] session stream to the debug server ended (%s); reconnecting", why))
			if !retry() {
				return
			}
		}
	}()
	select {
	case err := <-opened:
		if err != nil && ctx.Err() == nil {
			m.warn(fmt.Sprintf("[mirror] session stream: %v (prompts from other participants won't reach this chat)", err))
		}
	case <-time.After(5 * time.Second):
		m.warn("[mirror] session stream did not open within 5s (prompts from other participants may not reach this chat)")
	}
}

// forwardPrompts starts a goroutine that hands prompts to out in the order
// they were queued, until ctx ends, and returns the function that queues
// one without blocking.
func forwardPrompts(ctx context.Context, out chan<- remotePrompt) func(remotePrompt) {
	var (
		mu    sync.Mutex
		queue []remotePrompt
		wake  = make(chan struct{}, 1)
	)
	go func() {
		for {
			mu.Lock()
			if len(queue) == 0 {
				mu.Unlock()
				select {
				case <-wake:
					continue
				case <-ctx.Done():
					return
				}
			}
			rp := queue[0]
			queue = queue[1:]
			mu.Unlock()
			select {
			case out <- rp:
			case <-ctx.Done():
				return
			}
		}
	}()
	return func(rp remotePrompt) {
		mu.Lock()
		queue = append(queue, rp)
		mu.Unlock()
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

// close ends the mirror connection; a no-op when it never started or failed.
func (m *mirror) close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopListen != nil {
		m.stopListen()
	}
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

// Reconnect backoff for a broken session stream. Variables so tests can
// shorten them.
var (
	streamRetryMin = time.Second
	streamRetryMax = 10 * time.Second
)

// sleepCtx waits d, reporting false if ctx ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// readStream reads one session stream until it ends: answers to offered
// permission questions are delivered, relayed prompts queued. It returns
// why the stream ended.
func (m *mirror) readStream(body io.Reader, sessionID string, queue func(remotePrompt)) string {
	sc := bufio.NewScanner(body)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var msg struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal([]byte(data), &msg) != nil || len(msg.ID) == 0 {
			continue
		}
		// Answers to permission questions this chat offered.
		var sid string
		if msg.Method == "" && json.Unmarshal(msg.ID, &sid) == nil {
			m.deliverAnswer(sid, json.RawMessage(data))
			continue
		}
		// Otherwise only relayed prompts matter: the agent, not the
		// stream, is this chat's source of updates.
		if msg.Method != "session/prompt" {
			continue
		}
		queue(remotePrompt{ID: msg.ID, Params: msg.Params, SessionID: sessionID})
	}
	if err := sc.Err(); err != nil {
		return err.Error()
	}
	return "closed by the server"
}
