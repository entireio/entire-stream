package livestream

import (
	"bufio"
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

// maxChannelEvent bounds one event of the host channel: a snapshot
// carries the pending prompts' text.
const maxChannelEvent = 8 << 20

// ErrChannelForbidden is the server ending the channel with forbidden
// (access revoked).
var ErrChannelForbidden = errors.New("the server revoked this host's access to the session")

// ConsoleCommand is one event of the host channel.
type ConsoleCommand struct {
	Kind      string           `json:"-"` // snapshot, prompt, permission.answer, interrupt, restart, end
	EventID   int64            `json:"-"` // a command frame's id: the control event's (interrupt, restart, end); the snapshot has none
	Seq       int64            `json:"seq,omitempty"`
	Text      string           `json:"text,omitempty"`
	TurnID    string           `json:"turnId,omitempty"`
	Via       string           `json:"via,omitempty"`
	RequestID string           `json:"requestId,omitempty"`
	Decision  string           `json:"decision,omitempty"` // allow, deny: a proposal, the host decides
	Reason    string           `json:"reason,omitempty"`
	Snapshot  *ConsoleSnapshot `json:"-"`
}

// SnapshotPermission is an open permission in a snapshot, with the web's
// proposal if any.
type SnapshotPermission struct {
	RequestID string     `json:"requestId"`
	WebAnswer *WebAnswer `json:"webAnswer,omitempty"`
}

// SnapshotTurn is the turn the server knows of; TurnID is "" when none
// runs.
type SnapshotTurn struct {
	TurnID string `json:"turnId"`
	Phase  string `json:"phase"`
}

// ConsoleSnapshot is what the server holds for the host at each connect.
type ConsoleSnapshot struct {
	Inbox       []ConsoleCommand     `json:"inbox"` // pending prompts only: Seq and Text
	Permissions []SnapshotPermission `json:"permissions"`
	Turn        *SnapshotTurn        `json:"turn,omitempty"`
	LastEventID int64                `json:"lastEventId"`
}

// reconnectDelay is the wait before following the server's reconnect.
const reconnectDelay = 50 * time.Millisecond

// errUnavailable is the server's unavailable event (a transient failure,
// an auth check that failed for now): reconnect after the backoff, as
// after a drop, but quietly.
var errUnavailable = errors.New("the server is unavailable for now")

// errReconnect is the server's reconnect event: reconnect at once.
var errReconnect = errors.New("the server asked for a reconnect")

// HostChannel follows session id's host channel as host hostID until ctx
// ends (nil) or the server refuses it for good: ErrConsoleUnsupported,
// a *HostConnectedError, ErrUnauthorized (the client's transcript streams
// are left alone), ErrChannelForbidden or another 4xx *ReadError (a 403,
// a 400 or 422). handle gets each command in
// order, from this goroutine, a snapshot first on every connection.
// connected is called with nil on each connection and with why on each
// drop (never for the server's reconnect event, which is routine, nor
// while the session is not open yet). A session not open yet (404
// no_live_session) and drops are retried with the client's backoff; a
// connection silent for ChannelIdle is a drop. Unknown event kinds are
// handed over as they are.
func (c *Client) HostChannel(ctx context.Context, id, hostID string, handle func(ConsoleCommand), connected func(error)) error {
	var lastEventID int64 // sent as Last-Event-ID from the second connection on
	first := true
	for failures := 0; ; {
		err := c.channelOnce(ctx, id, hostID, lastEventID, first, handle, &lastEventID, func() {
			failures = 0
			first = false
			connected(nil)
		})
		if ctx.Err() != nil {
			return nil //nolint:nilerr // the caller ended the channel: whatever the connection said is moot
		}
		if errors.Is(err, errReconnect) {
			select { // at once, but never a tight loop
			case <-ctx.Done():
				return nil
			case <-time.After(reconnectDelay):
			}
			continue
		}
		if _, ok := errors.AsType[*HostConnectedError](err); ok ||
			errors.Is(err, ErrConsoleUnsupported) || errors.Is(err, ErrUnauthorized) || errors.Is(err, ErrChannelForbidden) {
			return err
		}
		if errors.Is(err, errUnavailable) {
			failures++
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(c.retryDelay(failures, 0)):
			}
			continue
		}
		re, refused := refusal(err)
		if refused && re.Code != codeNoLiveSession && re.StatusCode >= 400 && re.StatusCode < 500 &&
			re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests {
			return err // a 403 (no access), a 400 or 422 (a bad request): retrying gets the same answer
		}
		if !refused || re.Code != codeNoLiveSession {
			connected(err)
		}
		failures++
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(c.retryDelay(failures, 0)):
		}
	}
}

// channelOnce opens the channel once (refreshing the token after a 401
// and the target after a 409 wrong_cell, once each) and reads it until it
// ends.
func (c *Client) channelOnce(ctx context.Context, id, hostID string, since int64, first bool, handle func(ConsoleCommand), last *int64, up func()) error {
	creds := c.cfg.Credentials
	if creds == nil {
		return errors.New("no credentials")
	}
	refreshedToken, refreshedTarget := false, false
	for {
		res, err := c.openChannel(ctx, id, hostID, since, first)
		if err != nil {
			return err
		}
		if res.StatusCode == http.StatusOK {
			up()
			replays := !first && since > 0 // opened with Last-Event-ID
			err := c.readChannel(ctx, res.Body, handle, last, replays)
			_ = res.Body.Close()
			return err
		}
		data, readErr := io.ReadAll(io.LimitReader(res.Body, maxConsoleBytes))
		_ = res.Body.Close()
		if readErr != nil {
			return fmt.Errorf("read the host channel's refusal (%d): %w", res.StatusCode, readErr)
		}
		r := parseResponse(res.StatusCode, data)
		switch {
		case res.StatusCode == http.StatusUnauthorized && !refreshedToken:
			refreshedToken = true
			if err := creds.RefreshToken(ctx); err != nil {
				return fmt.Errorf("refresh token after 401: %w", err)
			}
		case res.StatusCode == http.StatusUnauthorized:
			return ErrUnauthorized
		case res.StatusCode == http.StatusConflict && r.code == codeWrongCell && !refreshedTarget:
			refreshedTarget = true
			if err := creds.RefreshTarget(ctx); err != nil {
				return fmt.Errorf("refresh target after wrong_cell: %w", err)
			}
		case res.StatusCode == http.StatusConflict && r.code == codeHostConnected:
			return &HostConnectedError{Machine: refusalDetail(data)}
		case res.StatusCode == http.StatusNotFound && r.code == "":
			return ErrConsoleUnsupported // an entire-api from before the console
		default:
			return &ReadError{StatusCode: res.StatusCode, Code: r.code, Message: r.message, Detail: refusalDetail(data)}
		}
	}
}

func (c *Client) openChannel(ctx context.Context, id, hostID string, since int64, first bool) (*http.Response, error) {
	creds := c.cfg.Credentials
	token, err := creds.Token(ctx)
	if err != nil {
		return nil, fmt.Errorf("get token: %w", err)
	}
	apiURL, repoID, err := creds.Target(ctx)
	if err != nil {
		return nil, fmt.Errorf("get repo target: %w", err)
	}
	u := strings.TrimRight(apiURL, "/") + "/api/v0/repos/" + url.PathEscape(repoID) + hostPath(id, "channel") +
		"?host_id=" + url.QueryEscape(hostID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "text/event-stream")
	if !first && since > 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatInt(since, 10))
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("open the host channel: %w", err)
	}
	return res, nil
}

// readChannel reads events until the body ends, fails, stays silent for
// ChannelIdle, or the server says reconnect or forbidden.
func (c *Client) readChannel(ctx context.Context, body io.ReadCloser, handle func(ConsoleCommand), last *int64, replays bool) error {
	idle := time.AfterFunc(c.cfg.ChannelIdle, func() { _ = body.Close() })
	defer idle.Stop()
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64<<10), maxChannelEvent)
	var event, id string
	var data []byte
	for sc.Scan() {
		idle.Reset(c.cfg.ChannelIdle)
		line := sc.Text()
		switch {
		case line == "":
			if event != "" {
				if err := dispatch(event, id, data, handle, last, replays); err != nil {
					return err
				}
			}
			event, id, data = "", "", nil
		case strings.HasPrefix(line, ":"): // ping
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "id:"):
			id = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
		case strings.HasPrefix(line, "data:"):
			if data != nil {
				data = append(data, '\n')
			}
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " ")...)
		}
	}
	if err := ctx.Err(); err != nil {
		return err //nolint:wrapcheck // the caller's own
	}
	if err := sc.Err(); err != nil {
		return fmt.Errorf("the host channel dropped: %w", err)
	}
	return errors.New("the host channel dropped")
}

// dispatch handles one complete event: the channel's own (reconnect,
// forbidden, error) end the connection, the others go to handle.
func dispatch(event, id string, data []byte, handle func(ConsoleCommand), last *int64, replays bool) error {
	switch event {
	case "reconnect":
		return errReconnect
	case "unavailable":
		return errUnavailable
	case "forbidden":
		return ErrChannelForbidden
	case "error":
		return fmt.Errorf("the host channel: %s", cutText(string(data), maxMessageBytes))
	}
	cmd, err := decodeCommand(event, id, data)
	if err != nil {
		return err
	}
	// The cursor (the next Last-Event-ID) is the last command frame's id
	// (interrupt, restart, end). A connection opened without Last-Event-ID
	// replays nothing before its snapshot, so that snapshot's lastEventId
	// is a safe start; one that replays keeps to command ids.
	if cmd.Snapshot != nil && !replays {
		*last = max(*last, cmd.Snapshot.LastEventID)
	}
	*last = max(*last, cmd.EventID)
	handle(cmd)
	return nil
}

func decodeCommand(event, id string, data []byte) (ConsoleCommand, error) {
	cmd := ConsoleCommand{Kind: event}
	if id != "" {
		n, err := strconv.ParseInt(id, 10, 64)
		if err != nil {
			return cmd, fmt.Errorf("a %s event with id %q: %w", event, id, err)
		}
		cmd.EventID = n
	}
	var err error
	if event == "snapshot" {
		cmd.Snapshot = &ConsoleSnapshot{}
		if len(data) > 0 {
			err = json.Unmarshal(data, cmd.Snapshot)
		}
	} else if len(data) > 0 {
		err = json.Unmarshal(data, &cmd)
	}
	if err != nil {
		return cmd, fmt.Errorf("an unreadable %s event: %w", event, err)
	}
	return cmd, nil
}
