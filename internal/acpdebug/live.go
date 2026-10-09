package acpdebug

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// handleLive serves GET /debug/live?session=ID: an SSE stream for a browser,
// whose EventSource cannot send Acp-Connection-Id. It replays the session's
// history, then streams live updates (including its subagents'). The viewer
// is a throwaway connection that is removed when the stream ends, without
// ending the watched session. The replay covers the watched session's own
// history plus its subagents' (all descendants), in arrival order.
func (s *Server) handleLive(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("session")
	if id == "" {
		http.Error(w, "missing session query parameter", http.StatusBadRequest)
		return
	}
	if !s.trk.known(id) {
		http.Error(w, "unknown session", http.StatusNotFound)
		return
	}
	select {
	case <-s.done:
		http.Error(w, "server closed", http.StatusServiceUnavailable)
		return
	default:
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		s.log.log(entry{Time: time.Now(), Dir: dirIn, HTTP: "GET", Session: s.trk.label(id), Note: "live view unavailable: streaming unsupported"})
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	c := s.reg.create()
	select {
	case <-c.closed: // Close ran after the check above; the conn is born closed
		http.Error(w, "server closed", http.StatusServiceUnavailable)
		return
	default:
	}
	c.liveView.Store(true)
	reason := "client went away"
	// Registered first so it runs after release: the viewer connection goes
	// away, but the watched session (owned by another connection) does not.
	defer func() {
		s.reg.remove(c.id)
		s.log.events(c.id, s.trk.viewerGone(c.id))
		s.log.log(entry{Time: time.Now(), Dir: dirIn, HTTP: "GET", Conn: c.id, Session: s.trk.label(id), Note: "live view of " + s.trk.label(id) + " ended: " + reason})
	}()
	st := s.reg.stream(c, id)
	kicked, _ := st.attach()
	defer st.release(kicked)

	// Registering the viewer and reading history happen under the tracker
	// lock, so every update arrives in the replay or live, never both.
	history, ev, snap := s.trk.attachViewer(id, call{Conn: c.id, Who: identity{Key: "debug-view", Label: "browser viewer"}, Proto: r.Proto}, true, true)
	s.log.events(c.id, ev)
	s.log.log(entry{Time: time.Now(), Dir: dirIn, HTTP: "GET", Conn: c.id, Session: s.trk.label(id), Note: "open live view of " + s.trk.label(id)})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	// A named event, which the page's onmessage ignores: the connection id,
	// so the page can POST its own prompts on this (viewer) connection.
	hello, _ := json.Marshal(map[string]string{"conn": c.id})
	if _, err := fmt.Fprintf(w, "event: hello\ndata: %s\n\n", hello); err != nil {
		reason = "write failed: " + err.Error()
		return
	}
	flusher.Flush()
	// History goes straight to the response: the stream's queue is bounded
	// and would drop a long replay.
	for _, msg := range history {
		if _, err := w.Write(sseData(msg)); err != nil {
			reason = "write failed: " + err.Error()
			return
		}
	}
	for _, f := range snap { // the session's tasks, after its history
		if _, err := w.Write(f); err != nil {
			reason = "write failed: " + err.Error()
			return
		}
	}
	// Permission requests still waiting for an answer, so a page opened
	// mid-question can answer it.
	// A question offered between registering this viewer and reading the
	// pending ones arrives both here and on the queue: send it once.
	sent := map[string]bool{}
	if liveSetupHook != nil {
		liveSetupHook()
	}
	for _, msg := range s.pendingPermissions(id) {
		sent[requestID(msg)] = true
		if _, err := w.Write(sseData(msg)); err != nil {
			reason = "write failed: " + err.Error()
			return
		}
	}
	flusher.Flush()

	ping := time.NewTicker(s.keepalive)
	defer ping.Stop()
	for {
		select {
		case <-kicked:
			reason = "replaced by a newer reader"
			return
		case <-c.closed:
			reason = "connection closed"
			return
		case <-s.done:
			reason = "server closed"
			return
		default:
		}
		select {
		case <-ping.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				reason = "write failed: " + err.Error()
				return
			}
			flusher.Flush()
		case msg := <-st.queue:
			st.taken(msg)
			if len(sent) > 0 && bytes.HasPrefix(msg, []byte("data: ")) { // not a task frame
				if rid := requestID(bytes.TrimSuffix(bytes.TrimPrefix(msg, []byte("data: ")), []byte("\n\n"))); sent[rid] {
					delete(sent, rid)
					continue
				}
			}
			// Queue items are already SSE-framed.
			if _, err := w.Write(msg); err != nil {
				reason = fmt.Sprintf("write failed: %v", err)
				return
			}
			flusher.Flush()
		case <-kicked:
			reason = "replaced by a newer reader"
			return
		case <-c.closed:
			reason = "connection closed"
			return
		case <-s.done:
			reason = "server closed"
			return
		case <-r.Context().Done():
			return
		}
	}
}

// liveSetupHook, if set (tests only), runs after a live viewer registered
// and before it reads the pending permission questions.
var liveSetupHook func()

// requestID returns a JSON-RPC request's string id ("" for anything else).
func requestID(msg []byte) string {
	var m struct {
		ID     string `json:"id"`
		Method string `json:"method"`
	}
	if json.Unmarshal(msg, &m) != nil || m.Method == "" {
		return ""
	}
	return m.ID
}
