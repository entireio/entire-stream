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
	"time"
)

// Env is set only in terminals explicitly opting into observation.
const Env = "ENTIRE_STREAM"
const rpcVersion = "2.0"
const maxHookBytes = 16 << 10

// Event carries discovery/lifecycle metadata only. Prompts and tool contents
// come from the transcript, so hook and transcript observations cannot duplicate
// a message. Repo is checked against the bridge's explicitly selected checkout.
type Event struct {
	Repo       string `json:"repo"`
	SessionID  string `json:"sessionId"`
	Transcript string `json:"transcript"`
	Kind       string `json:"kind"`
	Failed     bool   `json:"failed,omitempty"`
}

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
	if len(data) > maxHookBytes {
		return errors.New("stream hook metadata exceeds limit")
	}
	ctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, raw, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create hook delivery: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	client, err := localClient(150 * time.Millisecond)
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

// refusedReport is reported once when the receiver refuses an event: the
// agent's side never shows delivery errors.
const refusedReport = "Refused a hook event (stale token, another directory, or a browser page?): re-export ENTIRE_STREAM from this observer's output and start the agent from the checkout root."

func hookHandler(token, repo string, events chan<- Event, refused chan<- struct{}) http.Handler {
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
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHookBytes))
		var e Event
		if err != nil || json.Unmarshal(body, &e) != nil || e.Repo == "" || filepath.Clean(e.Repo) != filepath.Clean(repo) || e.SessionID == "" || e.Transcript == "" {
			refuse(w, http.StatusBadRequest)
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

func (s *sink) update(ctx context.Context, session string, update object) error {
	return s.post(ctx, session, object{fieldJSONRPC: rpcVersion, fieldMethod: "session/update", fieldParams: object{fieldSessionID: session, "update": update}})
}
