package claude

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
	"net/url"
	"strings"
	"time"
)

// Env names the variable that opts a Claude process in: only processes that
// inherit it are streamed. Its value is what Config.Ready receives,
// http://127.0.0.1:PORT/live-hook#TOKEN. It is not the ACP prototype's
// ENTIRE_STREAM, so with both paths' hooks installed in one checkout each
// hook command posts only to its own observer. Entire's external-command
// dispatcher forwards it (it forwards ENTIRE_*).
const Env = "ENTIRE_LIVE"

// HookPath is the receiver's URL path in Env's value. It differs from the
// ACP prototype observer's (/hook), so `entire live hook` also ignores a
// value meant for that observer.
const HookPath = "/live-hook"

// Claude's hook event names (hook_event_name).
const (
	hookSessionStart     = "SessionStart"
	hookSessionEnd       = "SessionEnd"
	hookUserPromptSubmit = "UserPromptSubmit"
	hookStop             = "Stop"
	hookStopFailure      = "StopFailure"
	hookSubagentStart    = "SubagentStart"
	hookSubagentStop     = "SubagentStop"
)

// maxHookBytes bounds a receiver body: hook events carry identity only, never
// content (prompts and messages are read from the transcript).
const maxHookBytes = 16 << 10

// hookEvent is what HandleHook sends and the receiver accepts: which session
// a Claude hook is about, never its content. Kind is Claude's event name; a
// subagent's StopFailure is sent as SubagentStop.
type hookEvent struct {
	Repo            string `json:"repo"`
	SessionID       string `json:"sessionId"`
	Transcript      string `json:"transcript"`
	Kind            string `json:"kind"`
	AgentID         string `json:"agentId,omitempty"`
	AgentTranscript string `json:"agentTranscript,omitempty"`
}

func (e hookEvent) subagent() bool { return e.Kind == hookSubagentStart || e.Kind == hookSubagentStop }

// forwardTimeout bounds one hook delivery so Claude's hook never waits long.
// Tests raise it: a loaded machine can miss 150 ms.
var forwardTimeout = 150 * time.Millisecond

// HandleHook is the `entire live hook` callback: it reads Claude's hook
// payload from in and forwards the session's identity to the receiver named
// by endpoint (the value of Env). With an empty endpoint (not opted in) it
// returns at once, without reading in. It sends only to a literal loopback
// address. Callers ignore its error: observing must never change Claude's
// hook decisions or output.
func HandleHook(ctx context.Context, in io.Reader, endpoint string) error {
	if endpoint == "" {
		return nil
	}
	const maxInput = 4 << 20
	data, err := io.ReadAll(io.LimitReader(in, maxInput+1))
	if err != nil {
		return fmt.Errorf("claude: read hook payload: %w", err)
	}
	if len(data) > maxInput {
		return errors.New("claude: hook payload exceeds 4 MiB")
	}
	var raw struct {
		SessionID       string `json:"session_id"`
		Transcript      string `json:"transcript_path"`
		Cwd             string `json:"cwd"`
		Name            string `json:"hook_event_name"`
		AgentID         string `json:"agent_id"`
		AgentTranscript string `json:"agent_transcript_path"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("claude: decode hook payload: %w", err)
	}
	e := hookEvent{Repo: raw.Cwd, SessionID: raw.SessionID, Transcript: raw.Transcript, Kind: raw.Name}
	switch raw.Name {
	case hookSessionStart, hookSessionEnd, hookUserPromptSubmit, hookStop, hookSubagentStart, hookSubagentStop:
	case hookStopFailure:
		if raw.AgentID != "" {
			e.Kind = hookSubagentStop
		}
	default:
		return nil
	}
	switch {
	case e.subagent():
		if raw.AgentID == "" {
			return errors.New("claude: subagent hook without agent_id")
		}
		e.AgentID, e.AgentTranscript = raw.AgentID, raw.AgentTranscript
	case raw.AgentID != "":
		// A subagent's own lifecycle hook: never let it end or reopen the
		// parent session.
		return nil
	}
	if e.Repo == "" || e.SessionID == "" || e.Transcript == "" {
		return errors.New("claude: incomplete hook metadata")
	}
	return forward(ctx, endpoint, e)
}

// forward posts e to the receiver, bounded by forwardTimeout.
func forward(ctx context.Context, endpoint string, e hookEvent) error {
	raw, token, ok := strings.Cut(endpoint, "#")
	if !ok || len(token) < 32 {
		return fmt.Errorf("claude: invalid %s; copy the value entire live printed", Env)
	}
	if err := validateLocalURL(raw); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("claude: encode hook event: %w", err)
	}
	if len(data) > maxHookBytes {
		return errors.New("claude: hook metadata exceeds 16 KiB")
	}
	ctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, raw, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("claude: create hook delivery: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	// Loopback only: no proxy, no redirects, no cookies.
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Timeout:       forwardTimeout,
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("claude: deliver hook event: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("claude: hook event refused: HTTP %d", resp.StatusCode)
	}
	return nil
}

// validateLocalURL accepts literal loopback IPs only: no DNS, proxies or
// remote hosts.
func validateLocalURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("claude: parse %s: %w", Env, err)
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "http" || ip == nil || !ip.IsLoopback() || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("claude: %s must be http://<literal-loopback-IP>:<port>%s#<token>", Env, HookPath)
	}
	return nil
}

// hookHandler is the loopback receiver. It refuses requests without the
// token, from a browser page (an Origin header), or about a Claude launched
// outside the checkout, and signals each refusal's report on refused
// (dropped when it is full). Accepted events go to events; a full queue
// answers 503 rather than blocking Claude's hook.
func hookHandler(token string, repo checkout, events chan<- hookEvent, refused chan<- string) http.Handler {
	refuse := func(w http.ResponseWriter, status int, report string) {
		select {
		case refused <- report:
		default:
		}
		w.WriteHeader(status)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.URL.Path != HookPath || r.Header.Get("Origin") != "" ||
			subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			refuse(w, http.StatusForbidden, refusedReport)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHookBytes))
		var e hookEvent
		if err != nil || json.Unmarshal(body, &e) != nil {
			refuse(w, http.StatusBadRequest, refusedReport)
			return
		}
		if report := refusal(e, repo); report != "" {
			refuse(w, http.StatusBadRequest, report)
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

// refusedReport is reported once when the receiver refuses a request for
// a reason it can't tell apart: Claude's side never shows delivery errors.
const refusedReport = "Refused a hook event (a stale " + Env + " token, a browser page, or an older entire-live plugin running the hooks): start Claude inside the checkout with this observer's " + Env + " value ('entire live claude' sets it, --no-launch prints it); if the plugin is older, reinstall it with 'entire plugin install'."

// refusal checks an event's shape and checkout, returning what to report
// when it is refused (empty: accepted). A root session's hook must come
// from the checkout root or a directory inside it. A subagent hook may
// carry a worktree cwd: its cwd is no storage authority, since the loop
// still requires the exact parent transcript of an opted-in root's store.
func refusal(e hookEvent, repo checkout) string {
	if e.SessionID == "" || e.Transcript == "" || e.Repo == "" {
		return refusedReport
	}
	switch e.Kind {
	case hookSessionStart, hookSessionEnd, hookUserPromptSubmit, hookStop, hookStopFailure:
		if e.AgentID != "" {
			return refusedReport
		}
	case hookSubagentStart, hookSubagentStop:
		if e.AgentID == "" {
			return refusedReport
		}
		return ""
	default:
		return refusedReport
	}
	if !repo.contains(e.Repo) {
		return fmt.Sprintf("Refused a hook from %q: outside the checkout %q this observer streams; start Claude inside the checkout.", e.Repo, repo.roots[0])
	}
	return ""
}
