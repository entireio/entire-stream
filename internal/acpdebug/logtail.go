package acpdebug

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// logLine is one pretty-log entry as GET /debug/log sends it: the same text
// the terminal shows, with the message body apart so a viewer can hide it.
type logLine struct {
	Seq     int    `json:"seq,omitempty"`     // #seq; the exact bytes are at /debug/messages/{seq}
	Session string `json:"session,omitempty"` // session label, as in sess= (subagents name their parents)
	Text    string `json:"text"`              // header, summary, notes and events (the --compact form)
	Body    string `json:"body,omitempty"`    // indented message body, as the full log prints it
}

// Bounds on the log lines kept for replay when a log view opens, and on how
// far a log view may fall behind. Variables so tests can lower them.
var (
	tailLines     = 5000
	tailBytes     = 32 << 20
	tailSubBuffer = 1024
)

// tail keeps the most recent log lines and fans new ones out to open log
// views. Adding never blocks: a view that falls behind loses lines and is
// told how many.
type tail struct {
	mu    sync.Mutex
	lines []logLine // oldest first
	bytes int
	subs  map[*tailSub]struct{}
}

type tailSub struct {
	ch      chan logLine
	dropped int // guarded by tail.mu
}

func newTail() *tail { return &tail{subs: map[*tailSub]struct{}{}} }

func lineSize(l logLine) int { return len(l.Text) + len(l.Body) + len(l.Session) }

func (t *tail) add(l logLine) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = append(t.lines, l)
	t.bytes += lineSize(l)
	for len(t.lines) > 0 && (len(t.lines) > tailLines || t.bytes > tailBytes) {
		t.bytes -= lineSize(t.lines[0])
		t.lines[0] = logLine{}
		t.lines = t.lines[1:]
	}
	for s := range t.subs {
		select {
		case s.ch <- l:
		default:
			s.dropped++
		}
	}
}

// subscribe returns the kept lines and a subscription for later ones. Both
// happen under one lock, so every line arrives exactly once.
func (t *tail) subscribe() ([]logLine, *tailSub) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := &tailSub{ch: make(chan logLine, tailSubBuffer)}
	t.subs[s] = struct{}{}
	return append([]logLine(nil), t.lines...), s
}

func (t *tail) unsubscribe(s *tailSub) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.subs, s)
}

// takeDropped returns how many lines s lost since the last call.
func (t *tail) takeDropped(s *tailSub) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := s.dropped
	s.dropped = 0
	return n
}

// handleLog serves GET /debug/log: the pretty log as SSE, one JSON logLine
// per event. It replays the kept lines, then streams new ones.
func (s *Server) handleLog(w http.ResponseWriter, r *http.Request) {
	select {
	case <-s.done:
		http.Error(w, "server closed", http.StatusServiceUnavailable)
		return
	default:
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	replay, sub := s.log.tail.subscribe()
	defer s.log.tail.unsubscribe(sub)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	send := func(l logLine) bool {
		b, _ := json.Marshal(l)
		_, err := w.Write(sseData(b))
		return err == nil
	}
	for _, l := range replay {
		if !send(l) {
			return
		}
	}
	flusher.Flush()

	ping := time.NewTicker(s.keepalive)
	defer ping.Stop()
	for {
		select {
		case <-ping.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
		case l := <-sub.ch:
			if n := s.log.tail.takeDropped(sub); n > 0 {
				if !send(logLine{Text: fmt.Sprintf("%s %d log line(s) dropped: this log view fell behind\n", markWarn, n)}) {
					return
				}
			}
			if !send(l) {
				return
			}
		case <-s.done:
			return
		case <-r.Context().Done():
			return
		}
		flusher.Flush()
	}
}
