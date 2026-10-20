// TEMPORARY STOPGAP, with acp-debug-server's --forward-api
// (internal/acpdebug/forward.go): show where a session can be watched in
// entire.io, in this observer's output and, at a Claude session's start, in
// Claude itself. Delete with forward.go once the CLI sends sessions itself.

package streamobserver

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
)

// headerForwardStatus is acpdebug.HeaderForwardStatus: "live: <link>" or
// "failed: <reason>", on the responses to a forwarded session's POSTs.
const headerForwardStatus = "Entire-Forward-Status"

// headerForwardList is acpdebug.HeaderForwardList: the repo's live list in
// entire.io, on the initialize response when the server forwards.
const headerForwardList = "Entire-Forward-List"

// noteForwardStatus reports a session's forward status once per change.
func (s *sink) noteForwardStatus(session string, h http.Header) {
	if l := h.Get(headerForwardList); l != "" {
		s.liveList = l
	}
	status := h.Get(headerForwardStatus)
	if status == "" || session == "" || s.report == nil || s.forwardStatus[session] == status {
		return
	}
	if s.forwardStatus == nil {
		s.forwardStatus = map[string]string{}
	}
	s.forwardStatus[session] = status
	if link, ok := strings.CutPrefix(status, "live: "); ok {
		s.report("Live (entire.io): " + link)
	} else {
		s.report("Live view unavailable: " + strings.TrimPrefix(status, "failed: "))
	}
}

// forwardableID is the forwarder's bound on a session ID (entire-api's):
// other sessions are not forwarded, so they get no link.
var forwardableID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// acceptHook answers an accepted hook event: 202, with {"live": link} for a
// Claude or (top-level) Pi SessionStart when the ACP server forwards. The link is the
// forwarder's (<live list>/<session ID>); the session appears there once it
// has content.
func acceptHook(w http.ResponseWriter, liveList string, e Event) {
	if liveList == "" || e.Kind != eventSessionStart || e.Parent != "" || !forwardableID.MatchString(e.SessionID) {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"live": liveList + "/" + e.SessionID}) //nolint:errcheck,errchkjson // best effort: the hook prints nothing without it
}

// liveLinkOf reads the link acceptHook sent, or "".
func liveLinkOf(body io.Reader) string {
	var r struct {
		Live string `json:"live"`
	}
	if json.NewDecoder(io.LimitReader(body, 4<<10)).Decode(&r) != nil {
		return ""
	}
	return r.Live
}

// writeLiveMessage prints the Claude hook output that shows the user the
// link: systemMessage is shown to the user, not added to the model's
// context (plain SessionStart stdout would be).
func writeLiveMessage(out io.Writer, link string) error {
	if err := json.NewEncoder(out).Encode(map[string]string{"systemMessage": "Streaming live: " + link}); err != nil {
		return fmt.Errorf("write hook output: %w", err)
	}
	return nil
}
