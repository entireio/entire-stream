package livestream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// The console's host calls, beside the ingest (wire contract: Appendix A of
// entire-api's console trail A plan; entire-api's docs/live-sessions.md):
// a session's host registers, heartbeats, reports its state and appends
// control events and permission requests. They use the client's
// credentials, HTTP client and redirect rule (never followed), refresh the
// token after a 401 and the target after a 409 wrong_cell or a 404 "not
// in this region" once each, and stop nothing: a failure is the caller's
// to retry (Retryable) or act on.
// The ingest doesn't use them.

// The host routes' error codes the console acts on.
const (
	CodeAlreadyRunning    = "already_running"
	CodeHostSuperseded    = "host_superseded"
	CodeHostNotRegistered = "host_not_registered"
	CodeNoLiveSession     = "no_live_session"
	CodeNotOwner          = "not_owner"
	CodeNoPermission      = "no_permission"
	// CodeTooManyPermissions refuses a new permission request while the
	// session has 256 pending: final for that request.
	CodeTooManyPermissions = "too_many_permissions"
	// CodeControlLogFull refuses a control event or a new permission
	// request: the session's control log is at its caps (50,000 events,
	// 32 MiB), for good. Heartbeats and state still go.
	CodeControlLogFull = "control_log_full"
	// CodeInvalidCursor refuses a poll's after (below the stored cursor, or
	// beyond what was sent to this host): poll again without it.
	CodeInvalidCursor = "invalid_cursor"
)

// The host calls' bounds.
const (
	// MaxHostEvents is the most control events one PostHostEvents carries.
	MaxHostEvents  = 100
	maxHostAnswer  = 64 << 10
	hostCallBudget = 15 * time.Second
	// maxCommandsAnswer bounds host/commands' answer: 100 commands.
	maxCommandsAnswer = 1 << 20
)

// hostIDField names the host's id in a heartbeat's body and a poll's query.
const hostIDField = "host_id"

// ErrConsoleUnsupported is a host route the server doesn't have (404
// without a code, or 405): an entire-api from before the console.
var ErrConsoleUnsupported = errors.New("this Entire server doesn't support the console yet")

// ErrRepoElsewhere is a host route's 404 saying the server's cell doesn't
// hold the repo ("repo not in this region", no code), still so after the
// target was refreshed: the route exists, the repo is served elsewhere.
var ErrRepoElsewhere = errors.New("this Entire server doesn't hold the repo (not in this region)")

// errAnswerTooLarge is an answer over the call's limit (maxHostAnswer,
// maxCommandsAnswer): sending again won't shrink it.
var errAnswerTooLarge = errors.New("an answer too large to read")

// ErrTokenRefused is ProbeToken's answer to a 401.
var ErrTokenRefused = errors.New("the server refused the token (401)")

// HostError is a host call the server refused.
type HostError struct {
	StatusCode int
	Code       string        // the server's error code; may be empty
	Message    string        // the server's message, cut
	Machine    string        // already_running: the machine the session runs on
	RetryAfter time.Duration // a 429's or 503's Retry-After; 0 without one
}

func (e *HostError) Error() string {
	what := fmt.Sprintf("server answered %d %s", e.StatusCode, http.StatusText(e.StatusCode))
	if e.Code != "" {
		what += " (" + e.Code + ")"
	}
	if e.Message != "" {
		what += ": " + e.Message
	}
	return what
}

// Retryable reports whether a host call's failure may go away by itself:
// the network, a timeout, a 401 (the login wait proves the next token), a
// 408, a 409 wrong_cell, a 429 or a 5xx. A refusal retrying sends again
// (any other 4xx), ErrConsoleUnsupported, ErrRepoElsewhere (a 404 "not in
// this region" still standing after the call's target refresh), and a
// cancelled context are not.
func Retryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrConsoleUnsupported) || errors.Is(err, errAnswerTooLarge) {
		return false
	}
	he, ok := errors.AsType[*HostError](err)
	if !ok {
		return true // the network, a token or target lookup, a call's own timeout
	}
	switch {
	case he.StatusCode == http.StatusUnauthorized, he.StatusCode == http.StatusRequestTimeout,
		he.StatusCode == http.StatusTooManyRequests, he.StatusCode >= http.StatusInternalServerError:
		return true
	case he.StatusCode == http.StatusConflict && he.Code == codeWrongCell:
		return true
	}
	return false
}

// RetryAfterOf is a failure's Retry-After, 0 when it has none.
func RetryAfterOf(err error) time.Duration {
	if he, ok := errors.AsType[*HostError](err); ok {
		return he.RetryAfter
	}
	return 0
}

// RetryDelay is the delay before retry n (1-based) after a failure whose
// Retry-After is after (0: none): the stream's own jittered backoff, so the
// console's retries spread as the stream's do.
func (c *Client) RetryDelay(n int, after time.Duration) time.Duration { return c.retryDelay(n, after) }

// NewID is a new ULID of this process, sorting after every earlier one: a
// console host's host_id and its turns' IDs.
func NewID() (string, error) { return ulids.next(time.Now()) }

// HostAgent is the agent a host runs.
type HostAgent struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
	Model   string `json:"model,omitempty"`
}

// HostRegister is host/register's body.
type HostRegister struct {
	HostID  string       `json:"host_id"`
	Machine string       `json:"machine"`
	Agent   *HostAgent   `json:"agent,omitempty"`
	Control *HostControl `json:"control,omitempty"`
}

// HostRegistration is host/register's answer.
type HostRegistration struct {
	HostID string `json:"host_id"`
	Web    bool   `json:"web"`
}

// HostControl is whether the session's page may control the session (Stop,
// Allow/Deny, End and, from trail B2, prompts): On, or why not. Sent on
// host/register and host/state (entire-api's Appendix B1); an older server
// ignores it.
type HostControl struct {
	On     bool   `json:"on"`
	Reason string `json:"reason,omitempty"` // a Control* reason; "" when On
}

// Why the page may not control the session.
const (
	ControlBypass         = "bypass"           // the agent runs without asking
	ControlWaitingForMode = "waiting_for_mode" // no turn has reported a mode yet
	ControlUnknownMode    = "unknown_mode"     // a mode the page doesn't act in
	ControlNotSupported   = "not_supported"    // the host can't take the page's commands (yet)
)

// HostSubagent is a running subagent in host/state.
type HostSubagent struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	Type        string `json:"type"`
	ToolUseID   string `json:"tool_use_id,omitempty"`
}

// HostTask is a background task in host/state.
type HostTask struct {
	ID      string `json:"id"`
	Command string `json:"command"`
}

// HostFailure is a failure of the catalogue: host/state's last_error and a
// failure event's body.
type HostFailure struct {
	Kind   string            `json:"kind"`
	Values map[string]string `json:"values,omitempty"`
}

// HostState is host/state's body: the whole state, sent on every change.
// TurnID nil is no turn (null); PermissionMode "" keeps the stored one;
// LastError nil clears it (null); Agent nil keeps the stored one; Control
// nil keeps the stored one (a trail-B host always sends it).
type HostState struct {
	HostID            string         `json:"host_id"`
	Phase             string         `json:"phase"` // active, idle, ended
	TurnID            *string        `json:"turn_id"`
	PermissionMode    string         `json:"permission_mode,omitempty"`
	TerminalsAttached int            `json:"terminals_attached"`
	Subagents         []HostSubagent `json:"subagents"`
	BackgroundTasks   []HostTask     `json:"background_tasks"`
	LastError         *HostFailure   `json:"last_error"`
	Agent             *HostAgent     `json:"agent,omitempty"`
	Control           *HostControl   `json:"control,omitempty"`
}

// HostEvent is one control event a host appends; Key makes a retry add it
// once.
type HostEvent struct {
	Key  string
	Kind string // turn.start, turn.end, terminal.attached, terminal.detached, failure
	Body json.RawMessage
	At   time.Time
}

// MarshalJSON writes e as the server reads it, At in milliseconds.
func (e HostEvent) MarshalJSON() ([]byte, error) {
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

// PermissionSubagent names the subagent asking.
type PermissionSubagent struct {
	ID          string `json:"id"`
	Description string `json:"description"`
}

// PermissionOpen opens a permission request (its summary redacted and cut
// by the caller).
type PermissionOpen struct {
	Tool             string              `json:"tool"`
	Summary          string              `json:"summary"`
	SummaryTruncated bool                `json:"summary_truncated"`
	SummaryRedacted  bool                `json:"summary_redacted"`
	Subagent         *PermissionSubagent `json:"subagent,omitempty"`
}

// PermissionResolve is a request's end: Decision ("allow", "deny") with
// Via ("terminal") and Reason, or Expired ("turn_end", "session_end").
type PermissionResolve struct {
	Decision string `json:"decision,omitempty"`
	Via      string `json:"via,omitempty"`
	Reason   string `json:"reason,omitempty"`
	Expired  string `json:"expired,omitempty"`
}

// A page command's kind (host/commands).
const (
	CommandDecision = "decision" // {request_id, decision}
	CommandStop     = "stop"     // {turn_id}
	CommandEnd      = "end"      // {}
)

// HostCommand is one command the session's page sent. AgeMS is how long
// ago the server took it (milliseconds, by the server's clock): a host
// doesn't apply a Stop or Allow/Deny that waited too long, and reports it
// (EventCommandExpired).
type HostCommand struct {
	Seq   int64           `json:"seq"`
	Kind  string          `json:"kind"`
	Body  json.RawMessage `json:"body"`
	AgeMS int64           `json:"age_ms"`
}

// EventCommandExpired is the host's report (a host/events kind) of a page
// command it won't apply, {seq, why}: CommandLate, it waited too long.
const (
	EventCommandExpired = "command.expired"
	CommandLate         = "late"
)

// HostCommands is host/commands' answer: the waiting commands after the
// poll's after (each repeated until the cursor passes it), and Cursor, the
// next poll's after.
type HostCommands struct {
	Cursor   int64         `json:"cursor"`
	Commands []HostCommand `json:"commands"`
}

// RegisterHost makes r.HostID session sessionID's host. A server without
// the console routes is ErrConsoleUnsupported; one whose cell doesn't hold
// the repo, after a target refresh, ErrRepoElsewhere; another host online
// is a *HostError with CodeAlreadyRunning and its Machine.
func (c *Client) RegisterHost(ctx context.Context, sessionID string, r HostRegister) (HostRegistration, error) {
	var out HostRegistration
	err := c.hostPost(ctx, sessionID, "register", r, &out)
	if he, ok := errors.AsType[*HostError](err); ok && !errors.Is(err, ErrRepoElsewhere) &&
		((he.StatusCode == http.StatusNotFound && he.Code == "") || he.StatusCode == http.StatusMethodNotAllowed) {
		return out, fmt.Errorf("register the console's host: %w (%w)", ErrConsoleUnsupported, err)
	}
	return out, wrapHost("register the console's host", err)
}

// Heartbeat tells the server host hostID still runs session sessionID.
func (c *Client) Heartbeat(ctx context.Context, sessionID, hostID string) error {
	return wrapHost("heartbeat", c.hostPost(ctx, sessionID, "heartbeat", map[string]string{hostIDField: hostID}, nil))
}

// PostHostState sends the host's whole state.
func (c *Client) PostHostState(ctx context.Context, sessionID string, s HostState) error {
	if s.Subagents == nil {
		s.Subagents = []HostSubagent{}
	}
	if s.BackgroundTasks == nil {
		s.BackgroundTasks = []HostTask{}
	}
	return wrapHost("host state", c.hostPost(ctx, sessionID, "state", s, nil))
}

// PostHostEvents appends evs (1 to MaxHostEvents) and returns their ids.
func (c *Client) PostHostEvents(ctx context.Context, sessionID, hostID string, evs []HostEvent) ([]int64, error) {
	if len(evs) == 0 || len(evs) > MaxHostEvents {
		return nil, fmt.Errorf("control events: %d, want 1 to %d", len(evs), MaxHostEvents)
	}
	var out struct {
		IDs []int64 `json:"ids"`
	}
	body := struct {
		HostID string      `json:"host_id"`
		Events []HostEvent `json:"events"`
	}{hostID, evs}
	err := c.hostPost(ctx, sessionID, "events", body, &out)
	return out.IDs, wrapHost("control events", err)
}

// OpenPermission opens request requestID; opening it again changes
// nothing. It returns the request's state.
func (c *Client) OpenPermission(ctx context.Context, sessionID, hostID, requestID string, o PermissionOpen) (string, error) {
	body := struct {
		HostID    string         `json:"host_id"`
		RequestID string         `json:"request_id"`
		Open      PermissionOpen `json:"open"`
	}{hostID, requestID, o}
	return c.permission(ctx, sessionID, requestID, "open", body)
}

// ResolvePermission resolves request requestID; the first resolve wins and
// the answer is the stored state.
func (c *Client) ResolvePermission(ctx context.Context, sessionID, hostID, requestID string, r PermissionResolve) (string, error) {
	body := struct {
		HostID    string            `json:"host_id"`
		RequestID string            `json:"request_id"`
		Resolve   PermissionResolve `json:"resolve"`
	}{hostID, requestID, r}
	return c.permission(ctx, sessionID, requestID, "resolve", body)
}

// PollCommands long-polls session sessionID's page commands for host
// hostID: after the last answer's Cursor (hasAfter false on the host's
// first poll: the server starts at its stored cursor), waiting up to wait
// (whole seconds, at most 20). Its budget is wait plus the host calls'
// own. A server without host/commands (404 without a code, or 405) is
// ErrConsoleUnsupported; a cell that doesn't hold the repo, after the
// target's refresh, ErrRepoElsewhere, which is not that.
func (c *Client) PollCommands(ctx context.Context, sessionID, hostID string, after int64, hasAfter bool, wait time.Duration) (HostCommands, error) {
	q := url.Values{hostIDField: {hostID}, "wait": {strconv.Itoa(int(wait / time.Second))}}
	if hasAfter {
		q.Set("after", strconv.FormatInt(after, 10))
	}
	var out HostCommands
	err := c.hostGet(ctx, sessionID, "commands?"+q.Encode(), wait+hostCallBudget, maxCommandsAnswer, &out)
	if he, ok := errors.AsType[*HostError](err); ok && !errors.Is(err, ErrRepoElsewhere) &&
		((he.StatusCode == http.StatusNotFound && he.Code == "") || he.StatusCode == http.StatusMethodNotAllowed) {
		return out, fmt.Errorf("poll the console's commands: %w (%w)", ErrConsoleUnsupported, err)
	}
	return out, wrapHost("poll the console's commands", err)
}

func (c *Client) permission(ctx context.Context, sessionID, requestID, what string, body any) (string, error) {
	var out struct {
		State string `json:"state"`
	}
	err := c.hostPost(ctx, sessionID, "permissions", body, &out)
	return out.State, wrapHost(what+" permission "+requestID, err)
}

// ProbeToken sends one heartbeat of hostID with token, as given (no
// refresh), to learn whether the server takes it: nil for any answer but a
// 401 (ErrTokenRefused), a 429 or a 5xx (a *HostError), or no answer.
func (c *Client) ProbeToken(ctx context.Context, sessionID, hostID, token string) error {
	apiURL, repoID, err := c.cfg.Credentials.Target(ctx)
	if err != nil {
		return fmt.Errorf("get repo target: %w", err)
	}
	payload, err := json.Marshal(map[string]string{hostIDField: hostID})
	if err != nil {
		return fmt.Errorf("encode the probe: %w", err)
	}
	status, data, after, err := c.hostDo(ctx, apiURL, repoID, token, sessionID,
		hostCallSpec{http.MethodPost, "heartbeat", payload, hostCallBudget, maxHostAnswer})
	switch {
	case err != nil:
		return err
	case status == http.StatusUnauthorized:
		return ErrTokenRefused
	case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
		return hostError(status, data, after)
	}
	return nil
}

// hostCallSpec is one host call's request: its method and route (the
// route may carry a query), its body (nil: none), its time budget and the
// most answer it reads.
type hostCallSpec struct {
	method, route string
	payload       []byte
	budget        time.Duration
	limit         int
}

// hostPost POSTs body to the host route of session sessionID and decodes a
// 2xx answer into out (nil ignores it).
func (c *Client) hostPost(ctx context.Context, sessionID, route string, body, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	return c.hostSend(ctx, sessionID, hostCallSpec{http.MethodPost, route, payload, hostCallBudget, maxHostAnswer}, out)
}

// hostGet GETs the host route of session sessionID (route with its query)
// within budget, reading at most limit bytes, and decodes a 2xx answer into
// out: the same refreshes and refusals as hostPost.
func (c *Client) hostGet(ctx context.Context, sessionID, route string, budget time.Duration, limit int, out any) error {
	return c.hostSend(ctx, sessionID, hostCallSpec{http.MethodGet, route, nil, budget, limit}, out)
}

// hostSend sends one host call and decodes a 2xx answer into out (nil
// ignores it). A 401 refreshes the token, a 409 wrong_cell or a 404 "not in
// this region" the target, once each; a second "not in this region" is
// ErrRepoElsewhere.
func (c *Client) hostSend(ctx context.Context, sessionID string, spec hostCallSpec, out any) error {
	creds := c.cfg.Credentials
	if creds == nil {
		return errors.New("no credentials")
	}
	refreshedToken, refreshedTarget := false, false
	for {
		token, err := creds.Token(ctx)
		if err != nil {
			return fmt.Errorf("get token: %w", err)
		}
		apiURL, repoID, err := creds.Target(ctx)
		if err != nil {
			return fmt.Errorf("get repo target: %w", err)
		}
		status, data, after, err := c.hostDo(ctx, apiURL, repoID, token, sessionID, spec)
		if err != nil {
			return err
		}
		switch {
		case status >= 200 && status < 300:
			if out == nil || len(bytes.TrimSpace(data)) == 0 {
				return nil
			}
			if err := json.Unmarshal(data, out); err != nil {
				return fmt.Errorf("an unreadable answer: %w", err)
			}
			return nil
		case status == http.StatusUnauthorized && !refreshedToken:
			refreshedToken = true
			if err := creds.RefreshToken(ctx); err != nil {
				return fmt.Errorf("refresh token after 401: %w", err)
			}
		case status == http.StatusConflict && parseResponse(status, data).code == codeWrongCell && !refreshedTarget:
			refreshedTarget = true
			if err := creds.RefreshTarget(ctx); err != nil {
				return fmt.Errorf("refresh target after wrong_cell: %w", err)
			}
		case notInRegion(status, data) && !refreshedTarget:
			// The target's cell doesn't hold the repo: like wrong_cell, the
			// repo's cell may have changed since the target was cached.
			refreshedTarget = true
			if err := creds.RefreshTarget(ctx); err != nil {
				return fmt.Errorf("refresh target after a 404 not in this region: %w", err)
			}
		case notInRegion(status, data):
			return fmt.Errorf("%w: %w", ErrRepoElsewhere, hostError(status, data, after))
		default:
			return hostError(status, data, after)
		}
	}
}

// hostDo sends one host call and returns its status, body (at most
// spec.limit bytes) and Retry-After.
func (c *Client) hostDo(ctx context.Context, apiURL, repoID, token, sessionID string, spec hostCallSpec) (int, []byte, time.Duration, error) {
	u := strings.TrimRight(apiURL, "/") + "/api/v0/repos/" + url.PathEscape(repoID) +
		"/stream/sessions/" + url.PathEscape(sessionID) + "/host/" + spec.route
	ctx, cancel := context.WithTimeout(ctx, spec.budget)
	defer cancel()
	var body io.Reader
	if spec.payload != nil {
		body = bytes.NewReader(spec.payload)
	}
	req, err := http.NewRequestWithContext(ctx, spec.method, u, body)
	if err != nil {
		return 0, nil, 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if spec.payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return 0, nil, 0, fmt.Errorf("send request: %w", err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, int64(spec.limit)+1))
	if err != nil {
		return 0, nil, 0, fmt.Errorf("read answer (%d): %w", res.StatusCode, err)
	}
	if len(data) > spec.limit {
		return 0, nil, 0, fmt.Errorf("%w (%d): over %d bytes", errAnswerTooLarge, res.StatusCode, spec.limit)
	}
	var after time.Duration
	if res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusServiceUnavailable {
		after = parseRetryAfter(res.Header.Get("Retry-After"), time.Now())
	}
	return res.StatusCode, data, after, nil
}

// notInRegion reports whether a host route's answer is entire-api's 404
// for a repo its cell doesn't hold: {"error":"repo not in this region
// (...)"}, without a code: its message is what tells it (any case). A
// coded 404 is another refusal, and a missing route's 404 doesn't say it.
func notInRegion(status int, data []byte) bool {
	r := parseResponse(status, data)
	return status == http.StatusNotFound && r.code == "" && strings.Contains(strings.ToLower(r.message), "not in this region")
}

// hostError is a refusal's *HostError: its code, message and machine.
func hostError(status int, data []byte, after time.Duration) *HostError {
	r := parseResponse(status, data)
	var v struct {
		Machine string `json:"machine"`
	}
	_ = json.Unmarshal(data, &v) //nolint:errcheck // an unreadable body names no machine
	return &HostError{StatusCode: status, Code: r.code, Message: r.message, Machine: cutText(v.Machine, 256), RetryAfter: after}
}

func wrapHost(what string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}
