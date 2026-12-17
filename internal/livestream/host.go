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
//
// The console's routes are addressed by the repo's public id, its repo_
// group id (/api/v1/repos/repo_<group ULID>/stream/sessions/…): entire-api
// refuses anything else with 400 repo_group_id_required. The target names
// the repo's placement (`entire repo view --json`'s repoId), which the
// ingest keeps using; the group comes from the repo's metadata, read once
// per client with the same token (GET /api/v1/repos/<placement>, the one
// route entire-api serves it on, its v1 repoMeta: its id when that is
// already the repo_ form, else its repo_group_id).

// The host routes' error codes the console acts on. entire-api answers
// their refusals as application/problem+json ({type, title, status,
// detail, code, request_id}, plus machine or reason): the code is what a
// caller branches on, detail is prose (kept as HostError.Message). The
// compact {error, code} of an older entire-api reads the same.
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
	// CodeRepoGroupIDRequired refuses a console route addressed by anything
	// but the repo's repo_ group id (ErrRepoGroupIDRequired).
	CodeRepoGroupIDRequired = "repo_group_id_required"

	// codeNotFound is problem+json's code for a 404 without a more
	// specific one: to the console, a 404 without a code.
	codeNotFound = "not_found"
)

// The host calls' bounds.
const (
	// MaxHostEvents is the most control events one PostHostEvents carries.
	MaxHostEvents  = 100
	maxHostAnswer  = 64 << 10
	hostCallBudget = 15 * time.Second
	// maxCommandsAnswer bounds host/commands/claim's answer: 100 commands.
	maxCommandsAnswer = 1 << 20
)

// hostIDField names the host's id in a heartbeat's body.
const hostIDField = "host_id"

// routeHeartbeat is the heartbeat's host route.
const routeHeartbeat = "heartbeat/send"

// ErrConsoleUnsupported is a host route the server doesn't have (404
// without a code, or 405): an entire-api from before the console.
var ErrConsoleUnsupported = errors.New("this Entire server doesn't support the console yet")

// ErrRepoElsewhere is a host route's 404 saying the server's cell doesn't
// hold the repo ("repo not in this region", no code), still so after the
// target was refreshed: the route exists, the repo is served elsewhere.
var ErrRepoElsewhere = errors.New("this Entire server doesn't hold the repo (not in this region)")

// ErrRepoGroupIDRequired is a console route refused for its repo id (400
// repo_group_id_required): the server wants the repo's repo_ group id and
// took the one sent for something else. Sending it again won't change it.
var ErrRepoGroupIDRequired = errors.New("this Entire server refused the repo id the console sent (it addresses the console by the repo's repo_ group id)")

// errGroupLookup is a failed read of the repo's group id; its cause (a
// *HostError, the network) says whether retrying may help.
var errGroupLookup = errors.New("read the repo's group id")

// errNoRepoGroup is repo metadata that names no group: an answer retrying
// won't change.
var errNoRepoGroup = errors.New("the server's repo metadata names no repo group (no repo_ id)")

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
	Machine    string        // already_running, host_offline: the machine the session runs on
	Reason     string        // web_off: why web control is off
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
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrConsoleUnsupported) || errors.Is(err, errAnswerTooLarge) ||
		errors.Is(err, errNoRepoGroup) {
		return false
	}
	he, ok := errors.AsType[*HostError](err)
	if !ok {
		return true // the network, a token or target lookup, a call's own timeout
	}
	return retryableStatus(he.StatusCode) || (he.StatusCode == http.StatusConflict && he.Code == codeWrongCell)
}

func retryableStatus(status int) bool {
	return status == http.StatusUnauthorized || status == http.StatusRequestTimeout ||
		status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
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

// HostCapabilities limits the actions the page can request, independently of the current mode.
type HostCapabilities struct {
	Prompt   bool     `json:"prompt,omitempty"`
	Stop     bool     `json:"stop,omitempty"`
	Decision bool     `json:"decision,omitempty"`
	End      bool     `json:"end,omitempty"`
	Commands []string `json:"commands,omitempty"`
}

// HostAgent is the agent a host runs.
type HostAgent struct {
	Name         string            `json:"name"`
	Version      string            `json:"version,omitempty"`
	Model        string            `json:"model,omitempty"`
	Capabilities *HostCapabilities `json:"capabilities,omitempty"`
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
// host/register and host/state/report (entire-api's Appendix B1); an older
// server ignores it.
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

// HostSubagent is a running subagent in host/state/report.
type HostSubagent struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	Type        string `json:"type"`
	ToolUseID   string `json:"tool_use_id,omitempty"`
}

// HostTask is a background task in host/state/report.
type HostTask struct {
	ID      string `json:"id"`
	Command string `json:"command"`
}

// HostFailure is a failure of the catalogue: host/state/report's
// last_error and a failure event's body.
type HostFailure struct {
	Kind   string            `json:"kind"`
	Values map[string]string `json:"values,omitempty"`
}

// HostState is host/state/report's body: the whole state, sent on every
// change. TurnID nil is no turn (null); PermissionMode "" keeps the stored
// one; LastError nil clears it (null); Agent nil keeps the stored one;
// Control nil keeps the stored one (a trail-B host always sends it).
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

// A page command's kind (host/commands/claim).
const (
	CommandDecision = "decision" // {request_id, decision}
	CommandStop     = "stop"     // {turn_id} or {prompt_seq} (StopBody)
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

// HostCommands is host/commands/claim's answer: the waiting commands after the
// poll's after (each repeated until the cursor passes it), and Cursor, the
// next poll's after.
type HostCommands struct {
	Cursor int64 `json:"cursor"`
	// Claimed are the page's prompts this host claimed and hasn't reported
	// (trail B2): listed on every answer until a prompt.* report of the
	// seq; the host writes each once.
	Claimed  []HostPrompt  `json:"claimed"`
	Commands []HostCommand `json:"commands"`
}

// HostPrompt is a page prompt the host claimed.
type HostPrompt struct {
	AgeMS int64  `json:"age_ms"`
	Seq   int64  `json:"seq"`
	Text  string `json:"text"`
}

// StopBody is a stop command's body: the running turn's id (B1), or a page
// prompt's seq (B2: the turn that took it in), exactly one.
type StopBody struct {
	TurnID    string `json:"turn_id,omitempty"`
	PromptSeq int64  `json:"prompt_seq,omitempty"`
}

// The host's prompt reports (host/events kinds) and why a prompt it
// claimed was cancelled.
const (
	EventPromptSent      = "prompt.sent"      // {seq}
	EventPromptRead      = "prompt.read"      // {seq, turn_id}
	EventPromptCancelled = "prompt.cancelled" // {seq, why}

	PromptWriteFailed = "write_failed"
	PromptRefused     = "refused"
	PromptWebOff      = "web_off"
	PromptBypass      = "bypass"
	PromptExit        = "exit"
	PromptStopped     = "stopped" // the page's Stop of a prompt not written yet
)

// RegisterHost makes r.HostID session sessionID's host. A server without
// the console routes is ErrConsoleUnsupported; one whose cell doesn't hold
// the repo, after a target refresh, ErrRepoElsewhere; another host online
// is a *HostError with CodeAlreadyRunning and its Machine. A failed read of
// the repo's group id is none of these.
func (c *Client) RegisterHost(ctx context.Context, sessionID string, r HostRegister) (HostRegistration, error) {
	var out HostRegistration
	err := c.hostPost(ctx, sessionID, "register", r, &out)
	if unsupportedHostRoute(err) {
		return out, fmt.Errorf("register the console's host: %w (%w)", ErrConsoleUnsupported, err)
	}
	return out, wrapHost("register the console's host", err)
}

// Heartbeat tells the server host hostID still runs session sessionID.
func (c *Client) Heartbeat(ctx context.Context, sessionID, hostID string) error {
	return wrapHost("heartbeat", c.hostPost(ctx, sessionID, routeHeartbeat, map[string]string{hostIDField: hostID}, nil))
}

// PostHostState sends the host's whole state.
func (c *Client) PostHostState(ctx context.Context, sessionID string, s HostState) error {
	if s.Subagents == nil {
		s.Subagents = []HostSubagent{}
	}
	if s.BackgroundTasks == nil {
		s.BackgroundTasks = []HostTask{}
	}
	return wrapHost("host state", c.hostPost(ctx, sessionID, "state/report", s, nil))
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

// OpenPermission opens request requestID (entire-api takes letters,
// digits and "_.:-", at most 256); opening it again changes nothing. It
// returns the request's state.
func (c *Client) OpenPermission(ctx context.Context, sessionID, hostID, requestID string, o PermissionOpen) (string, error) {
	body := struct {
		HostID    string         `json:"host_id"`
		RequestID string         `json:"request_id"`
		Open      PermissionOpen `json:"open"`
	}{hostID, requestID, o}
	return c.permission(ctx, sessionID, "permissions", "open permission "+requestID, body)
}

// ResolvePermission resolves request requestID at its own route (the ID
// one escaped path segment); the first resolve wins and the answer is the
// stored state. An unknown request is a *HostError with CodeNoPermission.
func (c *Client) ResolvePermission(ctx context.Context, sessionID, hostID, requestID string, r PermissionResolve) (string, error) {
	body := struct {
		HostID   string `json:"host_id"`
		Decision string `json:"decision,omitempty"`
		Via      string `json:"via,omitempty"`
		Reason   string `json:"reason,omitempty"`
		Expired  string `json:"expired,omitempty"`
	}{hostID, r.Decision, r.Via, r.Reason, r.Expired}
	return c.permission(ctx, sessionID, "permissions/"+url.PathEscape(requestID)+"/resolve", "resolve permission "+requestID, body)
}

// PollCommands long-polls session sessionID's page commands for host
// hostID (POST host/commands/claim): after the last answer's Cursor
// (hasAfter false on the host's first poll: the server starts at its
// stored cursor), waiting up to wait (whole seconds, at most 20). Its
// budget is wait plus the host calls' own. A server without
// host/commands/claim (404 without a console code, or 405) is
// ErrConsoleUnsupported; a cell that doesn't hold the repo, after the
// target's refresh, ErrRepoElsewhere, which is not that.
func (c *Client) PollCommands(ctx context.Context, sessionID, hostID string, after int64, hasAfter bool, wait time.Duration) (HostCommands, error) {
	body := struct {
		HostID string `json:"host_id"`
		After  *int64 `json:"after,omitempty"`
		Wait   int    `json:"wait"`
	}{HostID: hostID, Wait: int(wait / time.Second)}
	if hasAfter {
		body.After = &after
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return HostCommands{}, fmt.Errorf("encode the poll: %w", err)
	}
	var out HostCommands
	err = c.hostSend(ctx, sessionID, hostCallSpec{http.MethodPost, "commands/claim", payload, wait + hostCallBudget, maxCommandsAnswer}, &out)
	if unsupportedHostRoute(err) {
		return out, fmt.Errorf("poll the console's commands: %w (%w)", ErrConsoleUnsupported, err)
	}
	return out, wrapHost("poll the console's commands", err)
}

func (c *Client) permission(ctx context.Context, sessionID, route, what string, body any) (string, error) {
	var out struct {
		State string `json:"state"`
	}
	err := c.hostPost(ctx, sessionID, route, body, &out)
	return out.State, wrapHost(what, err)
}

// ProbeToken sends one heartbeat of hostID with token, as given (no
// refresh), to learn whether the server takes it: nil for any answer but a
// 401 (ErrTokenRefused), a 429 or a 5xx (a *HostError), or no answer. When
// the repo's group id isn't known yet, the read of it, with token, is the
// probe's first call, its answer read the same way.
func (c *Client) ProbeToken(ctx context.Context, sessionID, hostID, token string) error {
	apiURL, repoID, err := c.cfg.Credentials.Target(ctx)
	if err != nil {
		return fmt.Errorf("get repo target: %w", err)
	}
	group := c.knownGroup()
	if group == "" {
		status, data, after, err := c.metaDo(ctx, apiURL, repoID, token)
		switch {
		case err != nil:
			return err
		case status == http.StatusUnauthorized:
			return ErrTokenRefused
		case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
			return hostError(status, data, after)
		case status < 200 || status >= 300:
			return nil // the token is taken; the host's own calls meet the refusal
		}
		if group, err = c.keepGroup(data); err != nil {
			return err
		}
	}
	payload, err := json.Marshal(map[string]string{hostIDField: hostID})
	if err != nil {
		return fmt.Errorf("encode the probe: %w", err)
	}
	status, data, after, err := c.hostDo(ctx, apiURL, group, token, sessionID,
		hostCallSpec{http.MethodPost, routeHeartbeat, payload, hostCallBudget, maxHostAnswer})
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

// hostCallSpec is one host call's request: its method and route, its body (nil: none), its time budget and the
// most answer it reads.
type hostCallSpec struct {
	method, route string
	payload       []byte
	budget        time.Duration
	limit         int
}

// hostPost POSTs body to the host route of session sessionID, under the
// repo's group id, and decodes a 2xx answer into out (nil ignores it).
func (c *Client) hostPost(ctx context.Context, sessionID, route string, body, out any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode request: %w", err)
	}
	return c.hostSend(ctx, sessionID, hostCallSpec{http.MethodPost, route, payload, hostCallBudget, maxHostAnswer}, out)
}

// hostSend sends one host call, under the repo's group id, and decodes a
// 2xx answer into out (nil ignores it), with hostCall's rules.
func (c *Client) hostSend(ctx context.Context, sessionID string, spec hostCallSpec, out any) error {
	group, err := c.repoGroup(ctx)
	if err != nil {
		return err
	}
	data, err := c.hostCall(ctx, func(apiURL, _, token string) (int, []byte, time.Duration, error) {
		return c.hostDo(ctx, apiURL, group, token, sessionID, spec)
	})
	if err != nil || out == nil || len(bytes.TrimSpace(data)) == 0 {
		return err
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("an unreadable answer: %w", err)
	}
	return nil
}

// repoGroup is the repo's group id (repo_<ULID>), read from its metadata
// at the first call and kept: a group is the repo's for good, whichever
// cell serves it. A failed read isn't kept.
func (c *Client) repoGroup(ctx context.Context) (string, error) {
	if g := c.knownGroup(); g != "" {
		return g, nil
	}
	data, err := c.hostCall(ctx, func(apiURL, repoID, token string) (int, []byte, time.Duration, error) {
		return c.metaDo(ctx, apiURL, repoID, token)
	})
	if err != nil {
		return "", fmt.Errorf("%w: %w", errGroupLookup, err)
	}
	g, err := c.keepGroup(data)
	if err != nil {
		return "", fmt.Errorf("%w: %w", errGroupLookup, err)
	}
	return g, nil
}

func (c *Client) knownGroup() string {
	c.groupMu.Lock()
	defer c.groupMu.Unlock()
	return c.group
}

// keepGroup reads the group id from repo metadata and keeps it: its id
// when that is already the repo_ form, else repo_ and its repo_group_id.
func (c *Client) keepGroup(data []byte) (string, error) {
	var meta struct {
		ID      string `json:"id"`
		GroupID string `json:"repo_group_id"`
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return "", fmt.Errorf("unreadable repo metadata: %w", err)
	}
	group, public := strings.CutPrefix(meta.ID, repoGroupPrefix)
	if !public {
		group = meta.GroupID
	}
	group = strings.ToUpper(group)
	if _, ok := ulidTime(group); !ok {
		return "", errNoRepoGroup
	}
	c.groupMu.Lock()
	defer c.groupMu.Unlock()
	c.group = repoGroupPrefix + group
	return c.group, nil
}

// repoGroupPrefix starts a repo's public id: repo_ and its group's ULID.
const repoGroupPrefix = "repo_"

// metaDo reads the metadata of repo repoID (a placement) with token, from
// entire-api's v1 surface: the repo's metadata isn't on v0 with the
// stream's routes.
func (c *Client) metaDo(ctx context.Context, apiURL, repoID, token string) (int, []byte, time.Duration, error) {
	return c.doRequest(ctx, strings.TrimRight(apiURL, "/")+"/api/v1/repos/"+url.PathEscape(repoID), token,
		hostCallSpec{method: http.MethodGet, budget: hostCallBudget, limit: maxHostAnswer})
}

// hostCall sends one call with send, given the target and a token, and
// returns a 2xx answer's body. A 401 refreshes the token, a 409 wrong_cell
// or a 404 "not in this region" the target, once each; a second "not in
// this region" is ErrRepoElsewhere, a 400 repo_group_id_required
// ErrRepoGroupIDRequired, any other refusal a *HostError.
func (c *Client) hostCall(ctx context.Context, send func(apiURL, repoID, token string) (int, []byte, time.Duration, error)) ([]byte, error) {
	creds := c.cfg.Credentials
	if creds == nil {
		return nil, errors.New("no credentials")
	}
	refreshedToken, refreshedTarget := false, false
	for {
		token, err := creds.Token(ctx)
		if err != nil {
			return nil, fmt.Errorf("get token: %w", err)
		}
		apiURL, repoID, err := creds.Target(ctx)
		if err != nil {
			return nil, fmt.Errorf("get repo target: %w", err)
		}
		status, data, after, err := send(apiURL, repoID, token)
		if err != nil {
			return nil, err
		}
		switch {
		case status >= 200 && status < 300:
			return data, nil
		case status == http.StatusUnauthorized && !refreshedToken:
			refreshedToken = true
			if err := creds.RefreshToken(ctx); err != nil {
				return nil, fmt.Errorf("refresh token after 401: %w", err)
			}
		case status == http.StatusConflict && parseResponse(status, data).code == codeWrongCell && !refreshedTarget:
			refreshedTarget = true
			if err := creds.RefreshTarget(ctx); err != nil {
				return nil, fmt.Errorf("refresh target after wrong_cell: %w", err)
			}
		case notInRegion(status, data) && !refreshedTarget:
			// The target's cell doesn't hold the repo: like wrong_cell, the
			// repo's cell may have changed since the target was cached.
			refreshedTarget = true
			if err := creds.RefreshTarget(ctx); err != nil {
				return nil, fmt.Errorf("refresh target after a 404 not in this region: %w", err)
			}
		case notInRegion(status, data):
			return nil, fmt.Errorf("%w: %w", ErrRepoElsewhere, hostError(status, data, after))
		case status == http.StatusBadRequest && parseResponse(status, data).code == CodeRepoGroupIDRequired:
			return nil, fmt.Errorf("%w: %w", ErrRepoGroupIDRequired, hostError(status, data, after))
		default:
			return nil, hostError(status, data, after)
		}
	}
}

// hostDo sends one host call of session sessionID, the repo being group
// (its repo_ group id); spec.route is its path under host/, any ID in it
// already escaped.
func (c *Client) hostDo(ctx context.Context, apiURL, group, token, sessionID string, spec hostCallSpec) (int, []byte, time.Duration, error) {
	u := strings.TrimRight(apiURL, "/") + "/api/v1/repos/" + url.PathEscape(group) +
		"/stream/sessions/" + url.PathEscape(sessionID) + "/host/" + spec.route
	return c.doRequest(ctx, u, token, spec)
}

// doRequest sends spec's request to u (spec.route unused) and returns its
// status, body (at most spec.limit bytes) and Retry-After.
func (c *Client) doRequest(ctx context.Context, u, token string, spec hostCallSpec) (int, []byte, time.Duration, error) {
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
		// Never parse a truncated body. A status alone can require a token
		// refresh or backoff, but cannot establish wrong_cell or a missing route.
		if !retryableStatus(res.StatusCode) {
			return 0, nil, 0, fmt.Errorf("%w (%d): over %d bytes", errAnswerTooLarge, res.StatusCode, spec.limit)
		}
		data = nil
	}
	var after time.Duration
	if res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusServiceUnavailable {
		after = parseRetryAfter(res.Header.Get("Retry-After"), time.Now())
	}
	return res.StatusCode, data, after, nil
}

// A failed metadata lookup tells us nothing about host route availability.
func unsupportedHostRoute(err error) bool {
	he, ok := errors.AsType[*HostError](err)
	return ok && !errors.Is(err, ErrRepoElsewhere) && !errors.Is(err, errGroupLookup) &&
		(codeless404(he.StatusCode, response{code: he.Code}) || he.StatusCode == http.StatusMethodNotAllowed)
}

// codeless404 reports whether a host route's answer is a 404 without a
// console code: none (an entire-api from before the console, a gateway) or
// the status's own, not_found (problem+json gives every refusal a code).
func codeless404(status int, r response) bool {
	return status == http.StatusNotFound && (r.code == "" || r.code == codeNotFound)
}

// notInRegion reports whether a host route's answer is entire-api's 404
// for a repo its cell doesn't hold: detail (error, before problem+json)
// "repo not in this region (...)", without a console code: its message is
// what tells it (any case). A console-coded 404 is another refusal, and a
// missing route's 404 doesn't say it.
func notInRegion(status int, data []byte) bool {
	r := parseResponse(status, data)
	return codeless404(status, r) && strings.Contains(strings.ToLower(r.message), "not in this region")
}

// hostError is a refusal's *HostError: its code, message (problem+json's
// detail), machine and reason.
func hostError(status int, data []byte, after time.Duration) *HostError {
	r := parseResponse(status, data)
	var v struct {
		Machine string `json:"machine"`
		Reason  string `json:"reason"`
	}
	_ = json.Unmarshal(data, &v) //nolint:errcheck // an unreadable body names no machine
	return &HostError{StatusCode: status, Code: r.code, Message: r.message, Machine: cutText(v.Machine, 256),
		Reason: cutText(v.Reason, 256), RetryAfter: after}
}

func wrapHost(what string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return nil
}
