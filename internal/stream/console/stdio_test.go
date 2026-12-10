package console

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

type staticCreds struct {
	apiURL string
	repoID string
	token  string
}

func (c staticCreds) Target(context.Context) (string, string, error) { return c.apiURL, c.repoID, nil }
func (c staticCreds) RefreshTarget(context.Context) error            { return nil }
func (c staticCreds) Token(context.Context) (string, error)          { return c.token, nil }
func (c staticCreds) RefreshToken(context.Context) error             { return nil }

type fakeConsoleAPI struct {
	mu          sync.Mutex
	registered  bool
	phases      []string
	events      []livestream.HostEvent
	permissions map[string]string
	resolved    map[string]string
	claimed     []livestream.HostPrompt
	commands    []livestream.HostCommand
	nextSeq     int64
}

func writeTestJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode json: %v", err)
	}
}

func decodeTestJSON(t *testing.T, r *http.Request, dst any) {
	t.Helper()
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		t.Errorf("decode json: %v", err)
	}
}

func newFakeConsoleAPI(t *testing.T) (*fakeConsoleAPI, *httptest.Server) {
	t.Helper()
	f := &fakeConsoleAPI{
		permissions: make(map[string]string),
		resolved:    make(map[string]string),
	}

	const groupULID = "01JTESTGR00000000000000000"
	const repoGroup = "repo_" + groupULID

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/repos/{repo}", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]string{"id": repoGroup, "repo_group_id": groupULID})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/register", func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		f.registered = true
		f.mu.Unlock()
		writeTestJSON(t, w, map[string]any{"web": true})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/heartbeat/send", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{"ok": true})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/state/report", func(w http.ResponseWriter, r *http.Request) {
		var body livestream.HostState
		decodeTestJSON(t, r, &body)
		f.mu.Lock()
		f.phases = append(f.phases, body.Phase)
		f.mu.Unlock()
		writeTestJSON(t, w, map[string]any{"ok": true})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/events", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Events []livestream.HostEvent `json:"events"`
		}
		decodeTestJSON(t, r, &body)
		f.mu.Lock()
		f.events = append(f.events, body.Events...)
		done := make(map[int64]bool)
		for _, ev := range body.Events {
			if ev.Kind == livestream.EventPromptSent || ev.Kind == livestream.EventPromptCancelled {
				var b struct {
					Seq int64 `json:"seq"`
				}
				if json.Unmarshal(ev.Body, &b) == nil && b.Seq > 0 {
					done[b.Seq] = true
				}
			}
		}
		if len(done) > 0 {
			kept := f.claimed[:0]
			for _, p := range f.claimed {
				if !done[p.Seq] {
					kept = append(kept, p)
				}
			}
			f.claimed = kept
		}
		f.mu.Unlock()
		writeTestJSON(t, w, map[string]any{"ids": []int64{1}})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/permissions", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			RequestID string                    `json:"request_id"`
			Open      livestream.PermissionOpen `json:"open"`
		}
		decodeTestJSON(t, r, &body)
		f.mu.Lock()
		f.permissions[body.RequestID] = body.Open.Summary
		f.mu.Unlock()
		writeTestJSON(t, w, struct {
			State string `json:"state"`
		}{State: "pending"})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/permissions/{req}/resolve", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Decision string `json:"decision"`
		}
		decodeTestJSON(t, r, &body)
		reqID := r.PathValue("req")
		f.mu.Lock()
		f.resolved[reqID] = body.Decision
		f.mu.Unlock()
		writeTestJSON(t, w, struct {
			State string `json:"state"`
		}{State: body.Decision})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/commands/claim", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			After int64 `json:"after"`
		}
		decodeTestJSON(t, r, &body)
		deadline := time.Now().Add(200 * time.Millisecond)
		f.mu.Lock()
		defer f.mu.Unlock()
		for {
			var cmds []livestream.HostCommand
			cursor := body.After
			for _, c := range f.commands {
				if c.Seq > body.After {
					cmds = append(cmds, c)
					if c.Seq > cursor {
						cursor = c.Seq
					}
				}
			}
			if len(cmds) > 0 || len(f.claimed) > 0 || time.Now().After(deadline) || r.Context().Err() != nil {
				writeTestJSON(t, w, livestream.HostCommands{
					Cursor:   cursor,
					Claimed:  append([]livestream.HostPrompt(nil), f.claimed...),
					Commands: cmds,
				})
				return
			}
			f.mu.Unlock()
			time.Sleep(15 * time.Millisecond)
			f.mu.Lock()
		}
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeConsoleAPI) queuePrompt(text string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSeq++
	seq := f.nextSeq
	f.claimed = append(f.claimed, livestream.HostPrompt{Seq: seq, Text: text})
	return seq
}

func (f *fakeConsoleAPI) queueCommand(t *testing.T, kind string, body any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSeq++
	f.commands = append(f.commands, livestream.HostCommand{Seq: f.nextSeq, Kind: kind, Body: raw})
}

func (f *fakeConsoleAPI) waitFor(t *testing.T, desc string, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		ok := pred()
		f.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestIsAllowedPageText(t *testing.T) {
	t.Parallel()
	cases := []struct {
		text string
		want bool
	}{
		{"fix the build", true},
		{"/cost", true},
		{"/compact", true},
		{"/model haiku", true},
		{"/exit", true},
		{"/clear", false},
		{"/login", false},
		{"/permissions", false},
		{"  /resume abc", false},
	}
	for _, tc := range cases {
		if got := isAllowedPageText(tc.text); got != tc.want {
			t.Errorf("isAllowedPageText(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestRunStdioEndToEnd(t *testing.T) {
	t.Parallel()
	api, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: "01JTESTGR00000000000000000", token: "tok"},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	defer inW.Close()

	done := make(chan error, 1)
	go func() {
		done <- RunStdio(t.Context(), StdioConfig{
			Client:       client,
			SessionID:    "sess-stdio-1",
			AgentName:    claudeNames.Product,
			AgentVersion: "2.1.345",
			Machine:      "testbox",
		}, inR, outW)
		_ = outW.Close()
	}()

	outLines := make(chan stdioOutMsg, 16)
	go func() {
		sc := bufio.NewScanner(outR)
		for sc.Scan() {
			var m stdioOutMsg
			if json.Unmarshal(sc.Bytes(), &m) == nil {
				outLines <- m
			}
		}
		close(outLines)
	}()

	nextOut := func(t *testing.T) stdioOutMsg {
		t.Helper()
		select {
		case m, ok := <-outLines:
			if !ok {
				t.Fatal("stdout closed unexpectedly")
			}
			return m
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for stdout message")
			return stdioOutMsg{}
		}
	}

	ready := nextOut(t)
	if ready.Kind != "ready" || ready.SessionID != "sess-stdio-1" || !ready.Web {
		t.Fatalf("unexpected ready: %+v", ready)
	}

	badSeq := api.queuePrompt("/clear")
	wantSeq := `"seq":` + strconv.FormatInt(badSeq, 10)
	api.waitFor(t, "refused /clear", func() bool {
		for _, ev := range api.events {
			if ev.Kind == livestream.EventPromptCancelled &&
				strings.Contains(string(ev.Body), `"why":"refused"`) &&
				strings.Contains(string(ev.Body), wantSeq) {
				return true
			}
		}
		return false
	})

	goodSeq := api.queuePrompt("hello from web")
	gotPrompt := nextOut(t)
	if gotPrompt.Kind != "cmd.prompt" || gotPrompt.Seq != goodSeq || gotPrompt.Text != "hello from web" {
		t.Fatalf("unexpected prompt cmd: %+v", gotPrompt)
	}

	sendIn := func(msg stdioInMsg) {
		b, err := json.Marshal(msg)
		if err != nil {
			t.Fatalf("marshal in: %v", err)
		}
		if _, err := inW.Write(append(b, '\n')); err != nil {
			t.Fatalf("write in: %v", err)
		}
	}

	sendIn(stdioInMsg{Kind: "turn.start", TurnID: "t1", PermissionMode: "default"})
	api.waitFor(t, "active phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "active"
	})

	const testReqID = "req-1"
	sendIn(stdioInMsg{Kind: "permission.ask", RequestID: testReqID, Tool: "Shell", Summary: "echo hi"})
	api.waitFor(t, "permission opened", func() bool {
		return api.permissions[testReqID] == "echo hi"
	})

	api.queueCommand(t, livestream.CommandDecision, map[string]string{"request_id": testReqID, "decision": "allow"})
	gotDec := nextOut(t)
	if gotDec.Kind != "cmd.decision" || gotDec.RequestID != testReqID || gotDec.Decision != "allow" {
		t.Fatalf("unexpected decision cmd: %+v", gotDec)
	}

	const permAllowed = "allowed"
	sendIn(stdioInMsg{Kind: "permission.resolved", RequestID: testReqID, State: permAllowed, AnsweredVia: "web"})
	api.waitFor(t, "permission resolved", func() bool {
		return api.resolved[testReqID] == permAllowed
	})

	sendIn(stdioInMsg{Kind: "turn.end", TurnID: "t1", Reason: "completed"})
	api.waitFor(t, "idle phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "idle"
	})

	api.queueCommand(t, livestream.CommandEnd, map[string]any{})
	gotEnd := nextOut(t)
	if gotEnd.Kind != "cmd.end" {
		t.Fatalf("expected cmd.end, got %+v", gotEnd)
	}
	_ = inW.Close()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunStdio returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunStdio did not exit after cmd.end")
	}

	api.waitFor(t, "ended phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "ended"
	})
}

func TestRunStdioExitsCleanlyOnStdinEOF(t *testing.T) {
	t.Parallel()
	api, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: "01JTESTGR00000000000000000", token: "tok"},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	var out bytes.Buffer
	err := RunStdio(t.Context(), StdioConfig{
		Client:    client,
		SessionID: "sess-eof",
		AgentName: claudeNames.Product,
		Machine:   "testbox",
	}, strings.NewReader(""), &out)
	if err != nil {
		t.Fatalf("RunStdio on empty stdin: %v", err)
	}
	if !strings.Contains(out.String(), `"kind":"ready"`) {
		t.Fatalf("expected ready on stdout, got %q", out.String())
	}
	api.waitFor(t, "ended phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "ended"
	})
}
