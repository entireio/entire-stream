package livestream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// The console's host calls beside the ingest (wire shapes: the entire-api
// console plan's Appendix A): the host acknowledges web prompts, opens and
// resolves permission requests, reports its state and appends its
// control events. They use the client's credentials, HTTP client and
// redirect rule, and stop nothing: a failure is the caller's to retry.

const (
	codeHostConnected = "host_connected"
	codeUndelivered   = "undelivered"
	codeNoPrompt      = "no_prompt"
	codeNoLiveSession = "no_live_session"
	codeInvalidEvent  = "invalid_event"
	maxConsoleBytes   = 64 << 10
)

var (
	// ErrConsoleUnsupported is a 404 without a code on the host channel:
	// an entire-api from before the console.
	ErrConsoleUnsupported = errors.New("this Entire server doesn't support web control yet")
	// ErrUndelivered is a prompt that became undelivered (or cancelled, or
	// is unknown) before its ack; it must not be written.
	ErrUndelivered = errors.New("the prompt was not delivered in time")
	// ErrInvalidEvent is a batch of control events entire-api refused (400
	// invalid_event); retrying sends the same refusal.
	ErrInvalidEvent = errors.New("the server refused the control events")
)

// HostConnectedError is a 409 host_connected: another host runs the
// session, on Machine (the refusal's detail).
type HostConnectedError struct{ Machine string }

func (e *HostConnectedError) Error() string { return "another host runs this session, on " + e.Machine }

func refusal(err error) (*ReadError, bool) { return errors.AsType[*ReadError](err) }

func hostPath(id, call string) string {
	return "/stream/sessions/" + url.PathEscape(id) + "/host/" + call
}

// Ack marks web prompt seq of session id delivered, before the host
// writes it; ErrUndelivered when the server gave up on it or doesn't know
// it (the prompt is dropped).
func (c *Client) Ack(ctx context.Context, id string, seq int64) error {
	err := c.call(ctx, http.MethodPost, hostPath(id, "ack"), nil, map[string]int64{"seq": seq}, maxConsoleBytes, nil)
	if re, ok := refusal(err); ok && (re.Code == codeUndelivered || re.Code == codeNoPrompt) {
		return fmt.Errorf("ack prompt %d (%s): %w", seq, re.Code, ErrUndelivered)
	}
	return wrapCall(fmt.Sprintf("ack prompt %d", seq), err)
}

// Subagent names the subagent a permission request comes from.
type Subagent struct {
	ID          string `json:"id"`
	Description string `json:"description"`
}

// PermissionOpen opens a request (its summary redacted and cut by the
// caller).
type PermissionOpen struct {
	Tool             string    `json:"tool"`
	Summary          string    `json:"summary"`
	SummaryTruncated bool      `json:"summaryTruncated"`
	SummaryRedacted  bool      `json:"summaryRedacted"`
	Subagent         *Subagent `json:"subagent,omitempty"`
}

// PermissionResolve is the host's final decision: Decision, Via and
// Reason, or Expired ("turn_end", "session_end").
type PermissionResolve struct {
	Decision string `json:"decision,omitempty"` // allow, deny
	Via      string `json:"via,omitempty"`      // terminal, web
	Reason   string `json:"reason,omitempty"`
	Expired  string `json:"expired,omitempty"`
}

// WebAnswer is the web's proposal for a request.
type WebAnswer struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
}

// PermissionState is the server's answer: the stored state, and the web's
// proposal if any.
type PermissionState struct {
	RequestID   string     `json:"requestId"`
	State       string     `json:"state"` // pending, allowed, denied, expired
	WebProposal *WebAnswer `json:"webProposal,omitempty"`
}

// OpenPermission opens request requestID of session id; opening it again
// changes nothing.
func (c *Client) OpenPermission(ctx context.Context, id, requestID string, open PermissionOpen) (PermissionState, error) {
	var st PermissionState
	body := struct {
		RequestID string         `json:"requestId"`
		Open      PermissionOpen `json:"open"`
	}{requestID, open}
	err := c.call(ctx, http.MethodPost, hostPath(id, "permissions"), nil, body, maxConsoleBytes, &st)
	return st, wrapCall("open permission "+requestID, err)
}

// ResolvePermission resolves request requestID of session id; the first
// resolve wins, and the answer is the stored state.
func (c *Client) ResolvePermission(ctx context.Context, id, requestID string, res PermissionResolve) (PermissionState, error) {
	var st PermissionState
	body := struct {
		RequestID string            `json:"requestId"`
		Resolve   PermissionResolve `json:"resolve"`
	}{requestID, res}
	err := c.call(ctx, http.MethodPost, hostPath(id, "permissions"), nil, body, maxConsoleBytes, &st)
	return st, wrapCall("resolve permission "+requestID, err)
}

// BackgroundTask is a background task the agent runs.
type BackgroundTask struct {
	ID      string `json:"id"`
	Command string `json:"command"`
}

// HostCommand is one entry of the autocomplete list; Available is false
// for a command that needs the agent's own UI.
type HostCommand struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Available   bool   `json:"available"`
}

// HostFailure is the last failure: a catalogue key and its values.
type HostFailure struct {
	Kind   string            `json:"kind"`
	Values map[string]string `json:"values"`
}

// HostState is the heartbeat (every 15 s and on every change).
type HostState struct {
	HostID            string            `json:"hostId"`
	Machine           string            `json:"machine"`
	Phase             string            `json:"phase"`      // active, idle, ended
	TurnID            *string           `json:"turnId"`     // null when idle
	WebControl        bool              `json:"webControl"` // false with --no-web
	TerminalsAttached int               `json:"terminalsAttached"`
	BackgroundTasks   []BackgroundTask  `json:"backgroundTasks"`
	SubagentsRunning  int               `json:"subagentsRunning"`
	Commands          []HostCommand     `json:"commands"`
	LastError         *HostFailure      `json:"lastError"` // null clears it
	Subagents         []RunningSubagent `json:"subagents"` // the agent's running subagents ([] for none)
	// PermissionMode is the agent's mode, verbatim ("default", "auto", …);
	// "" keeps the stored one.
	PermissionMode string     `json:"permissionMode,omitempty"`
	Agent          *AgentInfo `json:"agent,omitempty"` // nil keeps the stored one
	After          string     `json:"after,omitempty"` // restart, wake, reconnect: why the host comes online
}

// RunningSubagent is a subagent the agent runs now.
type RunningSubagent struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	Type        string `json:"type,omitempty"`
	ToolUseID   string `json:"toolUseId,omitempty"` // the Agent/Task call that started it
}

// AgentInfo is the agent the host runs: its name, version and model, as
// its last turn reported them.
type AgentInfo struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
	Model   string `json:"model,omitempty"`
}

// PostHostState sends s; a *HostConnectedError when another host runs the
// session.
func (c *Client) PostHostState(ctx context.Context, id string, s HostState) error {
	if s.BackgroundTasks == nil {
		s.BackgroundTasks = []BackgroundTask{}
	}
	if s.Commands == nil {
		s.Commands = []HostCommand{}
	}
	if s.Subagents == nil {
		s.Subagents = []RunningSubagent{}
	}
	err := c.call(ctx, http.MethodPost, hostPath(id, "state"), nil, s, maxConsoleBytes, nil)
	if re, ok := refusal(err); ok && re.StatusCode == http.StatusConflict && re.Code == codeHostConnected {
		return &HostConnectedError{Machine: re.Detail}
	}
	return wrapCall("host state", err)
}

// ControlEvent is one host event of the session's control log; Key makes
// a retry add it once.
type ControlEvent struct {
	Key  string
	Kind string
	At   time.Time
	Body json.RawMessage
}

// MarshalJSON writes e as the server expects it, At in milliseconds.
func (e ControlEvent) MarshalJSON() ([]byte, error) {
	data, err := json.Marshal(struct {
		Key  string          `json:"key"`
		Kind string          `json:"kind"`
		Body json.RawMessage `json:"body"`
		At   string          `json:"at"`
	}{e.Key, e.Kind, e.Body, e.At.UTC().Format(tsLayout)})
	if err != nil {
		return nil, fmt.Errorf("control event %s: %w", e.Kind, err)
	}
	return data, nil
}

// MaxControlEvents is the most events one PostControlEvents may carry.
const MaxControlEvents = 100

// PostControlEvents appends evs (at most MaxControlEvents) and returns
// their ids.
func (c *Client) PostControlEvents(ctx context.Context, id string, evs []ControlEvent) ([]int64, error) {
	if len(evs) > MaxControlEvents {
		return nil, fmt.Errorf("control events: %d, at most %d", len(evs), MaxControlEvents)
	}
	var answer struct {
		IDs []int64 `json:"ids"`
	}
	body := struct {
		Events []ControlEvent `json:"events"`
	}{evs}
	err := c.call(ctx, http.MethodPost, hostPath(id, "events"), nil, body, maxConsoleBytes, &answer)
	if re, ok := refusal(err); ok && re.Code == codeInvalidEvent {
		return nil, fmt.Errorf("control events: %s (%s): %w", re.Message, re.Detail, ErrInvalidEvent)
	}
	return answer.IDs, wrapCall("control events", err)
}

func wrapCall(what string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}
