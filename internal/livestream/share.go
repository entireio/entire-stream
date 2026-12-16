package livestream

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// A live session's public share: entire-api's owner routes beside the
// ingest, POST (create, or the one there is) and DELETE (revoke)
// .../stream/sessions/<id>/share. The share's ID is the whole capability:
// anyone with its link watches the session, signed out.

// maxShareBytes bounds a share's answer.
const maxShareBytes = 64 << 10

// CodePublicSharingDisabled is the server's 409 code for a repo where
// public sharing isn't allowed (a private repo without it turned on).
const CodePublicSharingDisabled = "public_sharing_disabled"

// Share is a live session's public share, as the server gives it.
type Share struct {
	ShareID string `json:"shareId"`
	// Cell is the cell the share's link names: /live/<cell>/<shareId>.
	Cell string `json:"cell"`
	// SharePath is the link's path in the web app, "/live/<cell>/<shareId>";
	// it may be empty (Path builds it then).
	SharePath string `json:"sharePath"`
}

// Path is the share's path in the web app: the server's SharePath when it
// is a plain /live/... path (letters, digits, "-", "_", "." and "/", no
// ".."), else /live/<cell>/<shareId>; "" when neither is known.
func (s Share) Path() string {
	if p := s.SharePath; strings.HasPrefix(p, "/live/") && !strings.Contains(p, "..") && strings.Trim(p, safePathChars) == "" {
		return p
	}
	if s.Cell == "" || s.ShareID == "" {
		return ""
	}
	return "/live/" + url.PathEscape(s.Cell) + "/" + url.PathEscape(s.ShareID)
}

// AwaitOpen waits until the server has acked session sessionID's
// session.open: an ack of this client's stream of it, or the stream state
// of an earlier run's, resumed. It fails when the session's stream ended
// first (its error, or ErrStopped), when the client never opened it, or
// when ctx ends.
func (c *Client) AwaitOpen(ctx context.Context, sessionID string) error {
	c.mu.Lock()
	s := c.last[sessionID]
	c.mu.Unlock()
	if s == nil {
		return fmt.Errorf("live stream %s: not opened", sessionID)
	}
	select {
	case <-s.opened:
		return nil
	case <-s.done:
		select {
		case <-s.opened:
			return nil
		default:
		}
		if s.lastErr != nil {
			return s.lastErr
		}
		return ErrStopped
	case <-ctx.Done():
		return fmt.Errorf("live stream %s: %w", sessionID, context.Cause(ctx))
	}
}

// Share creates session sessionID's public share, or returns the one it
// has (the server's POST is idempotent). The server refuses with a
// *ReadError: 409 CodePublicSharingDisabled where the repo doesn't allow
// public sharing, 404 for a session it has no live session of, or not the
// caller's.
func (c *Client) Share(ctx context.Context, sessionID string) (Share, error) {
	if sessionID == "" {
		return Share{}, errors.New("share live session: empty session id")
	}
	var sh Share
	if err := c.call(ctx, http.MethodPost, apiV1, sharePath(sessionID), nil, maxShareBytes, &sh); err != nil {
		return Share{}, fmt.Errorf("share live session %s: %w", sessionID, err)
	}
	if sh.ShareID == "" || sh.Path() == "" {
		return Share{}, fmt.Errorf("share live session %s: the server's answer has no share ID or cell", sessionID)
	}
	return sh, nil
}

// Unshare revokes session sessionID's public share; revoking one it
// doesn't have succeeds (the server's DELETE is idempotent).
func (c *Client) Unshare(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return errors.New("revoke live session share: empty session id")
	}
	if err := c.call(ctx, http.MethodDelete, apiV1, sharePath(sessionID), nil, maxShareBytes, nil); err != nil {
		return fmt.Errorf("revoke the public share of live session %s: %w", sessionID, err)
	}
	return nil
}

// safePathChars are the characters of a SharePath used as given.
const safePathChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_./"

// sharePath is session id's share route, under /api/v1/repos/<repo>.
func sharePath(id string) string { return "/stream/sessions/" + url.PathEscape(id) + "/share" }
