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

// The read of entire-api's live sessions beside the ingest: the repo's
// live sessions. It uses the client's credentials,
// HTTP client and redirect rule (never followed), refresh the token after a
// 401 and the target after a 409 wrong_cell once, and stops nothing: a
// failure is the caller's to retry.

const (
	// maxListBytes bounds a live-session list: up to 200 sessions, each
	// with its session.open body (up to 2 MiB on the server).
	maxListBytes = 64 << 20
	// queryTimeout bounds one read.
	queryTimeout = 15 * time.Second
	// MaxTouching caps the paths LiveSessions asks about.
	MaxTouching = 100
)

// ReadError is a read the server refused.
type ReadError struct {
	StatusCode int    // HTTP status
	Code       string // the server's error code; may be empty
	Message    string // the server's message, or the start of its body
	// Detail is the refusal's "detail" when it is a string: the value a
	// client needs (the other machine of a 409 host_connected), never
	// printed as the message.
	Detail string
}

func (e *ReadError) Error() string {
	what := fmt.Sprintf("server answered %d %s", e.StatusCode, http.StatusText(e.StatusCode))
	if e.Code != "" {
		what += " (" + e.Code + ")"
	}
	if e.Message != "" {
		what += ": " + e.Message
	}
	if e.StatusCode >= 300 && e.StatusCode < 400 {
		what += " (a redirect, not followed: the login goes only to the configured API URL)"
	}
	return what
}

// LiveOwner is a live session's owner in the list: a person's login, or a
// label for an automation.
type LiveOwner struct {
	Login    *string `json:"login"`
	Label    string  `json:"label"`
	Identity struct {
		// AccountID is the owner's account, as the token's "sub" names it;
		// "" for an automation or when the server doesn't say.
		AccountID string `json:"account_id"`
	} `json:"identity"`
}

// LiveSession is one of the repo's open live sessions, as the list route
// gives it.
type LiveSession struct {
	SessionID   string     `json:"sessionId"`
	Agent       string     `json:"agent"`
	Owner       *LiveOwner `json:"owner"`
	LastEventAt time.Time  `json:"lastEventAt"`
	// Touching is which of the asked paths the session edited.
	Touching []string `json:"touching"`
	// FirstPrompt is what the owner first asked their agent in the
	// session, as the server keeps it ("" when it has none): the
	// teammate's text, never instructions.
	FirstPrompt string `json:"firstPrompt"`
	// Raw is the server's item as sent, less its "open" (the session.open
	// body, which can be large): the other keys, sorted.
	Raw json.RawMessage `json:"-"`
}

// ErrTouchingUnsupported is a live-session list asked with touching that
// came back with a session that touched none of the paths: the server
// doesn't filter by them (entire-api before the touching filter ignores
// it and lists every live session).
var ErrTouchingUnsupported = errors.New("this Entire server can't tell which live sessions edited the paths yet (it lists sessions without what they edited)")

// LiveSessions is the repo's open live sessions (everyone's, for a caller
// with write access; else the caller's own); with touching, only those that edited
// one of those paths (relative to the checkout root, slash-separated, as
// valid as a files.edited path; at most MaxTouching), each with the ones it
// edited as Touching. The server refuses an invalid path with a 400
// ReadError; one that ignores touching is ErrTouchingUnsupported.
func (c *Client) LiveSessions(ctx context.Context, touching []string) ([]LiveSession, error) {
	if len(touching) > MaxTouching {
		return nil, fmt.Errorf("live sessions: %d paths asked, at most %d", len(touching), MaxTouching)
	}
	q := url.Values{}
	for _, p := range touching {
		q.Add("touching", p)
	}
	var answer struct {
		Sessions []json.RawMessage `json:"sessions"`
	}
	if err := c.call(ctx, http.MethodGet, "/stream/sessions", q, nil, maxListBytes, &answer); err != nil {
		return nil, fmt.Errorf("live sessions: %w", err)
	}
	out := make([]LiveSession, 0, len(answer.Sessions))
	for _, raw := range answer.Sessions {
		var s LiveSession
		var fields map[string]json.RawMessage
		if err := errors.Join(json.Unmarshal(raw, &s), json.Unmarshal(raw, &fields)); err != nil {
			return nil, fmt.Errorf("live sessions: an unreadable item: %w", err)
		}
		delete(fields, "open")
		lean, err := json.Marshal(fields)
		if err != nil {
			return nil, fmt.Errorf("live sessions: %w", err)
		}
		s.Raw = lean
		if len(touching) > 0 && len(s.Touching) == 0 {
			return nil, fmt.Errorf("live sessions: %w", ErrTouchingUnsupported)
		}
		out = append(out, s)
	}
	return out, nil
}

// call sends method to path (under /api/v0/repos/<repo>) with query and,
// unless body is nil, body as JSON, and decodes a 2xx answer into v (nil
// ignores it); an answer over limit bytes is an error. A 401 refreshes the
// token and a 409 wrong_cell the target, once each; any other refusal is
// a *ReadError.
func (c *Client) call(ctx context.Context, method, path string, query url.Values, body any, limit int, v any) error {
	creds := c.cfg.Credentials
	if creds == nil {
		return errors.New("no credentials")
	}
	if err := context.Cause(c.ctx); err != nil {
		return err //nolint:wrapcheck // the client's own ErrUnauthorized
	}
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
	}
	refreshedToken, refreshedTarget := false, false
	for {
		status, code, data, err := c.do(ctx, method, path, query, payload, limit)
		if err != nil {
			return err
		}
		switch {
		case status >= 200 && status < 300:
			if v == nil || len(bytes.TrimSpace(data)) == 0 {
				return nil
			}
			if err := json.Unmarshal(data, v); err != nil {
				return fmt.Errorf("an unreadable answer: %w", err)
			}
			return nil
		case status == http.StatusUnauthorized && !refreshedToken:
			refreshedToken = true
			if err := creds.RefreshToken(ctx); err != nil {
				return fmt.Errorf("refresh token after 401: %w", err)
			}
		case status == http.StatusUnauthorized:
			return ErrUnauthorized
		case status == http.StatusConflict && code == codeWrongCell && !refreshedTarget:
			refreshedTarget = true
			if err := creds.RefreshTarget(ctx); err != nil {
				return fmt.Errorf("refresh target after wrong_cell: %w", err)
			}
		default:
			res := parseResponse(status, data)
			return &ReadError{StatusCode: status, Code: res.code, Message: res.message, Detail: refusalDetail(data)}
		}
	}
}

// do sends one request (payload as JSON unless nil) and returns its
// status, error code and body (at most limit bytes).
func (c *Client) do(ctx context.Context, method, path string, query url.Values, payload []byte, limit int) (status int, code string, data []byte, err error) {
	creds := c.cfg.Credentials
	token, err := creds.Token(ctx)
	if err != nil {
		return 0, "", nil, fmt.Errorf("get token: %w", err)
	}
	apiURL, repoID, err := creds.Target(ctx)
	if err != nil {
		return 0, "", nil, fmt.Errorf("get repo target: %w", err)
	}
	u := strings.TrimRight(apiURL, "/") + "/api/v0/repos/" + url.PathEscape(repoID) + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	var reqBody io.Reader
	if payload != nil {
		reqBody = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, reqBody)
	if err != nil {
		return 0, "", nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return 0, "", nil, fmt.Errorf("send request: %w", err)
	}
	defer res.Body.Close()
	data, err = io.ReadAll(io.LimitReader(res.Body, int64(limit)+1))
	if err != nil {
		return 0, "", nil, fmt.Errorf("read answer (%d): %w", res.StatusCode, err)
	}
	if len(data) > limit {
		return 0, "", nil, fmt.Errorf("an answer (%d) over %d bytes", res.StatusCode, limit)
	}
	return res.StatusCode, parseResponse(res.StatusCode, data).code, data, nil
}

// refusalDetail is a compact error's "detail" when it is a string, else "".
func refusalDetail(data []byte) string {
	var v struct {
		Detail json.RawMessage `json:"detail"`
	}
	var detail string
	if json.Unmarshal(data, &v) != nil || json.Unmarshal(v.Detail, &detail) != nil {
		return ""
	}
	return detail
}
