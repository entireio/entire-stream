// TEMPORARY STOPGAP, with acp-debug-server's --forward-api
// (internal/acpdebug/forward.go): print where a session can be watched in
// entire.io. Delete with forward.go once the CLI sends sessions itself.

package streamobserver

import (
	"net/http"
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
