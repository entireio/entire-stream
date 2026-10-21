package streamobserver

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Env is set only in terminals explicitly opting into observation.
const Env = "ENTIRE_STREAM"
const rpcVersion = "2.0"
const maxHookBytes = 16 << 10

// Event is what the receiver accepts from Claude's hook command and from
// the Pi extension. Content comes from the session file, except a
// file-less Pi subagent's finished messages (Message), live previews
// (never stored) and a new Pi session's first prompt (TurnStart, sent
// before Pi writes its file). Repo is checked against the observed checkout,
// except for Claude child hooks (see validEvent).
type Event struct {
	Repo            string          `json:"repo"`
	SessionID       string          `json:"sessionId"`
	Transcript      string          `json:"transcript"`
	Kind            string          `json:"kind"`
	Failed          bool            `json:"failed,omitempty"`
	Agent           string          `json:"agent,omitempty"`           // "claude" (also when empty) or "pi"
	Parent          string          `json:"parent,omitempty"`          // Pi subagent: the parent's session id
	Seq             int             `json:"seq,omitempty"`             // Pi subagent: Message number; on SessionEnd, the last one
	Preview         *Preview        `json:"preview,omitempty"`         // Preview
	Message         json.RawMessage `json:"message,omitempty"`         // Message: a Pi message (message_end)
	Leaf            *Leaf           `json:"leaf,omitempty"`            // Branch: Pi's session_tree leaf ids
	Prompt          string          `json:"prompt,omitempty"`          // Pi TurnStart: the prompt (a new session's first is sent at once)
	AgentID         string          `json:"agentId,omitempty"`         // Claude subagent hooks
	AgentType       string          `json:"agentType,omitempty"`       // Claude subagent hooks
	AgentTranscript string          `json:"agentTranscript,omitempty"` // Claude subagent hooks
}

// Preview is a message still being written, or a tool's partial output.
type Preview struct {
	Key     string          `json:"key"`  // message: session:timestamp; tool: toolCallId
	Kind    string          `json:"kind"` // message, thinking, tool
	Text    string          `json:"text,omitempty"`
	Partial json.RawMessage `json:"partial,omitempty"`
}

// Leaf is a tree move: null new means before the first entry.
type Leaf struct {
	Old *string `json:"old"`
	New *string `json:"new"`
}

const (
	eventPreview = "Preview"
	eventBranch  = "Branch"
	eventMessage = "Message"
)

// maxEventBytes bounds every receiver body (the observer's line limit);
// only Pi Preview, Message and prompt-carrying TurnStart bodies may exceed
// maxHookBytes (mayBeLarge).
const maxEventBytes = maxLineBytes

// previewBox keeps the latest preview per session and key: previews are
// best effort, so the receiver never refuses one and the loop sends only
// the newest text.
type previewBox struct {
	mu     sync.Mutex
	latest map[string]Event
	bytes  int // sum of preview text and partial sizes held
	ready  chan struct{}
}

const maxPreviewBytes = 16 << 20

func previewSize(e Event) int { return len(e.Preview.Text) + len(e.Preview.Partial) }

func newPreviewBox() *previewBox {
	return &previewBox{latest: map[string]Event{}, ready: make(chan struct{}, 1)}
}

func (b *previewBox) put(e Event) {
	key := e.SessionID + "\x00" + e.Preview.Kind + "\x00" + e.Preview.Key
	b.mu.Lock()
	old, ok := b.latest[key]
	held := b.bytes
	if ok {
		held -= previewSize(old)
	}
	// A replacement that would overflow the budget is dropped and the older
	// preview kept: the final message still arrives from the file.
	if (ok || len(b.latest) < 256) && held+previewSize(e) <= maxPreviewBytes {
		b.latest[key] = e
		b.bytes = held + previewSize(e)
	}
	b.mu.Unlock()
	select {
	case b.ready <- struct{}{}:
	default:
	}
}

func (b *previewBox) take() []Event {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Event, 0, len(b.latest))
	for _, e := range b.latest {
		out = append(out, e)
	}
	clear(b.latest)
	b.bytes = 0
	return out
}

// refusedReport is reported once when the receiver refuses an event: the
// agent's side never shows delivery errors.
const refusedReport = "Refused a hook event (stale token, another directory, or a browser page?): re-export ENTIRE_STREAM from this observer's output and start the agent from the checkout root."

const (
	agentClaude = "claude"
	agentPi     = "pi"
)

func agentOf(a string) string {
	if a == "" {
		return agentClaude
	}
	return a
}

func sessionKey(agent, id string) string { return agentOf(agent) + ":" + id }

// validateLocalURL accepts literal loopback IPs only: no DNS, proxies, remote
// upload or redirects. Production authentication/redaction is not implemented.
func validateLocalURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("parse local endpoint: %w", err)
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "http" || ip == nil || !ip.IsLoopback() || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("stream endpoint must be http://<literal-loopback-IP>:<port>/<path>, without credentials, query or fragment")
	}
	return nil
}

func localClient(timeout time.Duration) (*http.Client, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("create stream cookie jar: %w", err)
	}
	return &http.Client{
		Timeout: timeout, Jar: jar,
		Transport:     &http.Transport{Proxy: nil},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// forwardTimeout bounds one hook delivery so the agent's hook never waits
// long. Tests raise it: a loaded machine can miss 150 ms.
var forwardTimeout = 150 * time.Millisecond

// Forward is bounded local delivery, never a connection to the ACP server.
// The caller treats failure as diagnostic only, preserving normal hook behavior.
func Forward(ctx context.Context, endpoint string, event Event) error {
	raw, token, ok := strings.Cut(endpoint, "#")
	if !ok || len(token) < 32 {
		return errors.New("invalid ENTIRE_STREAM; copy the value printed by entire stream")
	}
	if err := validateLocalURL(raw); err != nil {
		return err
	}
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode hook discovery: %w", err)
	}
	if len(data) > maxHookBytes && !mayBeLarge(event) || len(data) > maxEventBytes {
		return errors.New("stream hook metadata exceeds limit")
	}
	ctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, raw, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create hook delivery: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	client, err := localClient(forwardTimeout)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("deliver stream hook: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("stream hook rejected: HTTP %d", resp.StatusCode)
	}
	return nil
}

func hookHandler(token, repo string, events chan<- Event, previews *previewBox, refused chan<- struct{}) http.Handler {
	refuse := func(w http.ResponseWriter, status int) {
		select {
		case refused <- struct{}{}:
		default:
		}
		w.WriteHeader(status)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != "/hook" || r.Header.Get("Origin") != "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			refuse(w, http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxEventBytes))
		var e Event
		if err != nil || json.Unmarshal(body, &e) != nil || !validEvent(e, repo, len(body)) {
			refuse(w, http.StatusBadRequest)
			return
		}
		if e.Kind == eventPreview {
			previews.put(e)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		select {
		case events <- e:
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
}

// mayBeLarge: lifecycle bodies stay small; only Pi previews, messages and
// turn starts with a prompt may exceed maxHookBytes (up to maxEventBytes).
func mayBeLarge(e Event) bool {
	return agentOf(e.Agent) == agentPi && (e.Kind == eventPreview || e.Kind == eventMessage || e.Kind == eventTurnStart && e.Prompt != "")
}

// validEvent: see mayBeLarge for sizes. A Pi subagent with no session file
// names its parent instead; a Pi session with neither (pi --no-session) is
// accepted only so the observer can report it.
func validEvent(e Event, repo string, size int) bool {
	if e.Repo == "" || e.SessionID == "" {
		return false
	}
	pi := agentOf(e.Agent) == agentPi
	// Claude child hooks may have a worktree cwd. Their cwd is not a storage
	// authority: the event loop still requires the exact parent transcript
	// derived from this observer's checkout.
	claudeChild := !pi && (e.Kind == eventSubagentStart || e.Kind == eventSubagentStop) && e.AgentID != ""
	if filepath.Clean(e.Repo) != filepath.Clean(repo) && !claudeChild {
		return false
	}
	if size > maxHookBytes && !mayBeLarge(e) {
		return false
	}
	if e.Kind == eventPreview && e.Preview == nil || (e.Kind == eventPreview || e.Kind == eventMessage || e.Kind == eventBranch) && !pi {
		return false
	}
	switch agentOf(e.Agent) {
	case agentClaude:
		return e.Transcript != ""
	case agentPi:
		// A file-less child's id is never checked against a file name, so
		// check every Pi id here: it becomes a session key and is printed.
		return sessionIDPattern.MatchString(e.SessionID) && (e.Parent == "" || sessionIDPattern.MatchString(e.Parent))
	}
	return false
}

type sink struct {
	url    string
	conn   string
	client *http.Client
}

func (s *sink) post(ctx context.Context, session string, message object) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("encode ACP message: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create ACP request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Acp-Connection-Id", s.conn)
	if session != "" {
		req.Header.Set("Acp-Session-Id", session)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("post ACP update: %w", err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20)); err != nil {
		return fmt.Errorf("read ACP response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("ACP endpoint: HTTP %d", resp.StatusCode)
	}
	if s.conn == "" {
		s.conn = resp.Header.Get("Acp-Connection-Id")
		if s.conn == "" {
			return errors.New("ACP initialize returned no connection ID")
		}
	}
	return nil
}

func (s *sink) close(ctx context.Context, session string) error {
	return s.post(ctx, session, object{fieldJSONRPC: rpcVersion, fieldMethod: "session/close", fieldParams: object{fieldSessionID: session}})
}

func (s *sink) update(ctx context.Context, session string, update object) error {
	return s.post(ctx, session, object{fieldJSONRPC: rpcVersion, fieldMethod: "session/update", fieldParams: object{fieldSessionID: session, "update": update}})
}
