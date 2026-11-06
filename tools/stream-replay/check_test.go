package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/entireio/cli/redact"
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
// snapshot shows the folded lines as messages.
type server struct {
	mu     sync.Mutex
	seq    int
	folder *transcript.Folder
	order  []string // message IDs in creation order
	seen   map[string]bool
	closed bool
	bodies [][]byte
}

func newServer(t *testing.T, label string) (*server, string) {
	t.Helper()
	s := &server{folder: transcript.NewFolder(transcript.Options{Agent: label}), seen: map[string]bool{}}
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
			touched, err := s.folder.Apply(rb.Records)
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

// A transcript with secrets replayed to the server, whose snapshot then
// shows them redacted, matches --check: the check compares with the
// transcript redacted as the stream redacts it. No request carries the
// secrets.
func TestCheckMatchesARedactedReplay(t *testing.T) {
	srv, api := newServer(t, "claude-code")
	dir := t.TempDir()
	file := filepath.Join(dir, "secrets.jsonl")
	data := strings.Join([]string{
		`{"parentUuid":null,"isSidechain":false,"type":"user","message":{"role":"user","content":"deploy with ` + fakeAWSKey + ` please"},"uuid":"00000000-0000-4000-8000-000000000001","timestamp":"2026-03-18T00:03:14.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000001","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_01","type":"message","role":"assistant","content":[{"type":"tool_use","id":"toolu_01","name":"Bash","input":{"command":"psql ` + fakeDBURL + `"}}]},"uuid":"00000000-0000-4000-8000-000000000002","timestamp":"2026-03-18T00:03:15.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000002","isSidechain":false,"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_01","type":"tool_result","content":"connected to ` + fakeDBURL + ` as ` + fakeAWSKey + `"}]},"uuid":"00000000-0000-4000-8000-000000000003","timestamp":"2026-03-18T00:03:16.992Z","cwd":"/repo","sessionId":"s1"}`,
		`{"parentUuid":"00000000-0000-4000-8000-000000000003","isSidechain":false,"type":"assistant","message":{"model":"claude-opus-5-5","id":"msg_02","type":"message","role":"assistant","content":[{"type":"text","text":"Connected."}]},"uuid":"00000000-0000-4000-8000-000000000004","timestamp":"2026-03-18T00:03:17.992Z","cwd":"/repo","sessionId":"s1"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		t.Skip("fake entire is a shell script")
	}
	entire := filepath.Join(dir, "entire")
	if err := os.WriteFile(entire, []byte("#!/bin/sh\necho tok-123\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	common := []string{"--transcript", file, "--session", "s1", "--api", api, "--repo-id", testRepoID, "--entire", entire}

	var out bytes.Buffer
	replayArgs := append([]string{"--work", filepath.Join(dir, "work.jsonl"), "--interval", "1ms", "--flush-timeout", "10s"}, common...)
	if err := run(t.Context(), replayArgs, &out, &out); err != nil {
		t.Fatalf("replay: %v\n%s", err, out.String())
	}
	srv.mu.Lock()
	sent := bytes.Join(srv.bodies, []byte("\n"))
	srv.mu.Unlock()
	for _, secret := range []string{fakeAWSKey, fakeDBSecret} {
		if bytes.Contains(sent, []byte(secret)) {
			t.Errorf("a request carried the secret %q", secret)
		}
	}
	if !bytes.Contains(sent, []byte(redact.RedactedPlaceholder)) {
		t.Error("no request carries the placeholder")
	}

	out.Reset()
	if err := run(t.Context(), append([]string{"--check"}, common...), &out, &out); err != nil {
		t.Fatalf("check: %v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), "MATCH") {
		t.Fatalf("check did not match:\n%s", out.String())
	}
}
