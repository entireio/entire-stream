package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/entireio/cli/transcript"
)

// Fake secrets the CLI's built-in rules find: an AWS access key ID and a
// database URL with a password. Split so that scanners of this source don't.
var (
	fakeAWSKey   = "AKIA" + "Q3XZ7MTW5RVKJ2PN"
	fakeDBSecret = "Tr0ub4dor" + "-x9q"
	fakeDBURL    = "postgres://stream:" + fakeDBSecret + "@db.internal:5432/app"
)

const testRepoID = "01M5CMNQ3J4T730J7VG190KSD0"

// server models entire-api for one session: the ingest stores and acks
// events, folds their records as the server does, and the viewer stream's
// snapshot shows the folded lines as messages. Like entire-api, whose pinned
// CLI knows no anchor op, it folds no anchor record, nor a record that
// targets an id only an anchor introduced until a message record takes it.
type server struct {
	mu      sync.Mutex
	seq     int
	folder  *transcript.Folder
	order   []string // message IDs in creation order
	seen    map[string]bool
	skipped map[string]bool // ids only an anchor introduced
	closed  bool
	bodies  [][]byte
}

func newServer(t *testing.T, label string) (*server, string) {
	t.Helper()
	s := &server{folder: transcript.NewFolder(transcript.Options{Agent: label}), seen: map[string]bool{}, skipped: map[string]bool{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v0/repos/{repo}/stream/sessions/{session}/streams/{stream}/events", s.ingest)
	mux.HandleFunc("GET /api/v0/repos/{repo}/stream/sessions/{session}/events", s.snapshot)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return s, srv.URL
}

func (s *server) ingest(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []struct {
			Seq  int             `json:"seq"`
			Kind string          `json:"kind"`
			Body json.RawMessage `json:"body"`
		} `json:"events"`
	}
	body, err := io.ReadAll(r.Body)
	if err != nil || json.Unmarshal(body, &req) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bodies = append(s.bodies, body)
	for _, e := range req.Events {
		if e.Seq != s.seq+1 {
			continue
		}
		s.seq++
		switch e.Kind {
		case "records":
			var rb struct {
				Records []transcript.Record `json:"records"`
			}
			if json.Unmarshal(e.Body, &rb) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			// Fold no anchor, nor a record that targets an id only an
			// anchor introduced; a message record takes such an id back.
			var foldable []transcript.Record
			for _, r := range rb.Records {
				switch {
				case r.Op == transcript.OpAnchor:
					if !s.seen[r.ID] {
						s.skipped[r.ID] = true
					}
					continue
				case r.Op == transcript.OpMessage:
					delete(s.skipped, r.ID)
				case s.skipped[r.ID]:
					continue
				}
				foldable = append(foldable, r)
			}
			touched, err := s.folder.Apply(foldable)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			for _, id := range touched {
				if !s.seen[id] {
					s.seen[id] = true
					s.order = append(s.order, id)
				}
			}
		case "session.close":
			s.closed = true
		}
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"ack":%d}`, s.seq)
}

func (s *server) snapshot(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var snap snapshot
	snap.Session.State, snap.Session.MessageCount = "open", len(s.order)
	if s.closed {
		snap.Session.State, snap.Session.CloseReason = "closed", "ended"
	}
	snap.Session.Open = json.RawMessage(`{}`)
	for pos, id := range s.order {
		line, ok := s.folder.Line(id)
		if !ok {
			continue
		}
		decoded, err := transcript.Decode(append(line, '\n'))
		if err != nil || len(decoded) != 1 {
			continue
		}
		l := decoded[0]
		m := snapMessage{ID: id, Role: l.Type, Content: lineText(l), Position: pos}
		for _, b := range l.Blocks {
			if b.Type != transcript.BlockToolUse {
				continue
			}
			tc := snapTool{ID: b.ID, Name: b.Name, Input: b.Input}
			if b.Result != nil {
				tc.Result = &struct {
					Type   string `json:"type"`
					Output string `json:"output"`
					Error  string `json:"error"`
				}{Type: "text", Output: b.Result.Output}
			}
			m.ToolCalls = append(m.ToolCalls, tc)
		}
		snap.Messages = append(snap.Messages, m)
	}
	data, err := json.Marshal(snap)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "event: snapshot\ndata: %s\n\n", data)
}
