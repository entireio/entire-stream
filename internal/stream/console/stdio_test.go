package console

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

const (
	testPermissionMode = "permission.mode"
	testTurnStart      = "turn.start"
	testTurnEnd        = "turn.end"
	testDefaultMode    = "default"
	testGroupULID      = "01JTESTGR00000000000000000"
	testMachine        = "testbox"
	testCmdPrompt      = "cmd.prompt"
	testDecAllow       = "allow"
	testToken          = "tok"
	testAgentName      = "Claude"
	testSlashCmd       = "/compact"
	testCostCmd        = "/cost"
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
	mu                sync.Mutex
	registered        bool
	failRegisterUntil int
	registerCalls     int
	registeredAgent   *livestream.HostAgent
	reportedAgent     *livestream.HostAgent
	phases            []string
	lastControl       *livestream.HostControl
	events            []livestream.HostEvent
	permissions       map[string]string
	shortened         bool
	resolved          map[string]string
	claimed           []livestream.HostPrompt
	commands          []livestream.HostCommand
	acknowledged      int64
	nextSeq           int64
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

	const repoGroup = "repo_" + testGroupULID

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/repos/{repo}", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]string{"id": repoGroup, "repo_group_id": testGroupULID})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/register", func(w http.ResponseWriter, r *http.Request) {
		var reg livestream.HostRegister
		decodeTestJSON(t, r, &reg)
		f.mu.Lock()
		f.registerCalls++
		if f.registerCalls <= f.failRegisterUntil {
			f.mu.Unlock()
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusNotFound)
			writeTestJSON(t, w, map[string]any{"code": livestream.CodeNoLiveSession, "detail": "not yet"})
			return
		}
		f.registeredAgent = reg.Agent
		f.registered = true
		f.mu.Unlock()
		writeTestJSON(t, w, map[string]any{"web": reg.Control != nil && reg.Control.On})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/heartbeat/send", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(t, w, map[string]any{"ok": true})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/state/report", func(w http.ResponseWriter, r *http.Request) {
		var body livestream.HostState
		decodeTestJSON(t, r, &body)
		f.mu.Lock()
		f.phases = append(f.phases, body.Phase)
		f.lastControl = body.Control
		f.reportedAgent = body.Agent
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
		f.shortened = body.Open.SummaryTruncated
		f.mu.Unlock()
		writeTestJSON(t, w, struct {
			State string `json:"state"`
		}{State: "pending"})
	})
	mux.HandleFunc("POST /api/v1/repos/{repo}/stream/sessions/{session}/host/permissions/{req}/resolve", func(w http.ResponseWriter, r *http.Request) {
		var body livestream.PermissionResolve
		decodeTestJSON(t, r, &body)
		reqID := r.PathValue("req")
		f.mu.Lock()
		f.resolved[reqID] += body.Decision + body.Expired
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
		f.acknowledged = body.After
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
	f.queueCommandWithAge(t, kind, body, 0)
}

func (f *fakeConsoleAPI) queueCommandWithAge(t *testing.T, kind string, body any, ageMS int64) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal command: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSeq++
	f.commands = append(f.commands, livestream.HostCommand{Seq: f.nextSeq, Kind: kind, Body: raw, AgeMS: ageMS})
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

func TestPageCommand(t *testing.T) {
	t.Parallel()
	allowed := []string{testSlashCmd, testCostCmd, testModelCmd}
	cases := []struct {
		text string
		want bool
	}{
		{"fix the build", true},
		{"!pwd", false},
		{" \t\n!echo test", false},
		{"explain !pwd", true},
		{testCostCmd, true},
		{testSlashCmd, true},
		{"/model haiku", true},
		{"/exit", false},
		{"/clear", false},
		{"/login", false},
		{"/permissions", false},
		{"  /resume abc", false},
	}
	for _, tc := range cases {
		if _, got := pageCommand(tc.text, allowed); got != tc.want {
			t.Errorf("pageCommand(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
	if _, ok := pageCommand(testSlashCmd, nil); ok {
		t.Errorf("nil allowlist must refuse slash commands")
	}
}

func TestRunStdioEndToEnd(t *testing.T) {
	t.Parallel()
	api, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	defer inW.Close()

	api.failRegisterUntil = 1
	done := make(chan error, 1)
	go func() {
		done <- RunStdio(t.Context(), StdioConfig{
			Client:         client,
			SessionID:      "sess-stdio-1",
			PermissionMode: "auto",
			AgentName:      testAgentName,
			AgentVersion:   "2.1.345",
			Machine:        testMachine,
			Controls:       Controls{RemoteDecisions: true, AllowedSlashCommands: []string{testSlashCmd, testCostCmd, testModelCmd}},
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

	api.checkCapabilities(t, false)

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
	if gotPrompt.Kind != testCmdPrompt || gotPrompt.Seq != goodSeq || gotPrompt.Text != "hello from web" {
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

	sendIn(stdioInMsg{Kind: testTurnStart, TurnID: "t1", PermissionMode: testDefaultMode})
	api.waitFor(t, "active phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "active"
	})
	api.checkCapabilities(t, true)

	const testReqID = "req-1"
	sendIn(stdioInMsg{Kind: permissionAsk, RequestID: testReqID, Tool: "Shell", Summary: "echo hi", SummaryTruncated: true})
	api.waitFor(t, "permission opened", func() bool {
		return api.permissions[testReqID] == "echo hi" && api.shortened
	})

	// Decisions for unknown request_ids or invalid decision values must be ignored
	// without consuming the open permission request.
	type decisionBody struct {
		RequestID string `json:"request_id"`
		Decision  string `json:"decision"`
	}
	api.queueCommand(t, livestream.CommandDecision, decisionBody{RequestID: "unknown-req", Decision: testDecAllow})
	api.queueCommand(t, livestream.CommandDecision, decisionBody{RequestID: testReqID, Decision: "maybe"})
	api.queueCommand(t, livestream.CommandDecision, decisionBody{RequestID: testReqID, Decision: testDecAllow})
	gotDec := nextOut(t)
	if gotDec.Kind != "cmd.decision" || gotDec.RequestID != testReqID || gotDec.Decision != testDecAllow {
		t.Fatalf("unexpected decision cmd: %+v", gotDec)
	}

	sendIn(stdioInMsg{Kind: permissionResolved, RequestID: testReqID, State: "unknown"})
	sendIn(stdioInMsg{Kind: permissionResolved, RequestID: testReqID, State: "allowed", AnsweredVia: "web"})
	api.waitFor(t, "permission resolved", func() bool {
		return api.resolved[testReqID] == testDecAllow
	})

	const dangling = "req-at-turn-end"
	ask := stdioInMsg{Kind: permissionAsk, RequestID: dangling, Tool: "Read", Summary: "README.md"}
	sendIn(ask)
	sendIn(stdioInMsg{Kind: testTurnEnd, TurnID: "t1", Reason: "completed"})
	api.waitFor(t, "turn end expires pending permission", func() bool { return api.resolved[dangling] == expiredTurnEnd })
	sendIn(stdioInMsg{Kind: permissionResolved, RequestID: dangling, Expired: expiredTurnEnd})
	api.waitFor(t, "idle phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "idle"
	})

	const pending = "req-at-session-end"
	ask.RequestID = pending
	sendIn(ask)
	api.waitFor(t, "pending at shutdown", func() bool { return api.permissions[pending] != "" })
	api.queueCommand(t, livestream.CommandEnd, map[string]any{})
	gotEnd := nextOut(t)
	if gotEnd.Kind != testEndMessage {
		t.Fatalf("expected cmd.finish, got %+v", gotEnd)
	}
	// Do not close inW yet: RunStdio must exit promptly on End without blocking in stdin.
	t.Cleanup(func() { _ = inW.Close() })

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunStdio returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunStdio did not exit after cmd.finish")
	}

	api.mu.Lock()
	if expiry := api.resolved[pending]; expiry != "session_end" {
		t.Errorf("pending permission at shutdown resolved as %q", expiry)
	}
	got := api.resolved[dangling]
	api.mu.Unlock()
	if got != expiredTurnEnd {
		t.Fatalf("late resolution repeated expiry: %q", got)
	}
	api.waitFor(t, "ended phase", func() bool {
		return len(api.phases) > 0 && api.phases[len(api.phases)-1] == "ended"
	})
}

func TestRunStdioCommandExpiryAndStop(t *testing.T) {
	t.Parallel()
	api, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = outR.Close()
	})

	done := make(chan error, 1)
	go func() {
		done <- RunStdio(t.Context(), StdioConfig{
			Client:    client,
			SessionID: "sess-stop",
			AgentName: testAgentName,
			Machine:   testMachine,
		}, inR, outW)
	}()

	scanner := bufio.NewScanner(outR)
	nextOut := func(t *testing.T) stdioOutMsg {
		t.Helper()
		if !scanner.Scan() {
			t.Fatalf("stdout closed unexpectedly: %v", scanner.Err())
		}
		var m stdioOutMsg
		if err := json.Unmarshal(scanner.Bytes(), &m); err != nil {
			t.Fatalf("decode out %q: %v", scanner.Text(), err)
		}
		return m
	}
	sendIn := func(m stdioInMsg) {
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshal in: %v", err)
		}
		if _, err := inW.Write(append(b, '\n')); err != nil {
			t.Fatalf("write in: %v", err)
		}
	}

	if ready := nextOut(t); ready.Kind != "ready" || ready.Web {
		t.Fatalf("expected ready, got %+v", ready)
	}

	api.waitFor(t, "waiting for mode", func() bool {
		return api.lastControl != nil && !api.lastControl.On && api.lastControl.Reason == livestream.ControlWaitingForMode
	})
	sendIn(stdioInMsg{Kind: testPermissionMode, PermissionMode: "future-mode"})
	api.waitFor(t, "unknown mode", func() bool { return !api.lastControl.On && api.lastControl.Reason == livestream.ControlUnknownMode })
	sendIn(stdioInMsg{Kind: testPermissionMode, PermissionMode: testDefaultMode})
	api.waitFor(t, "enabled after registration", func() bool { return api.lastControl.On })

	// Late decision and late stop must be expired, not forwarded.
	api.queueCommandWithAge(t, livestream.CommandDecision, map[string]string{"request_id": "late-req", "decision": testDecAllow}, maxCommandAgeMS+5000)
	api.queueCommandWithAge(t, livestream.CommandStop, livestream.StopBody{TurnID: "t1"}, maxCommandAgeMS+5000)
	api.waitFor(t, "2 command.expired events", func() bool {
		n := 0
		for _, ev := range api.events {
			if ev.Kind == livestream.EventCommandExpired && strings.Contains(string(ev.Body), livestream.CommandLate) {
				n++
			}
		}
		return n >= 2
	})

	// An uncorrelated Stop expires without interrupting any other turn.
	api.queuePrompt("pending prompt")
	p1 := nextOut(t)
	if p1.Kind != testCmdPrompt {
		t.Fatalf("expected prompt: %+v", p1)
	}
	api.queueCommandWithAge(t, livestream.CommandStop, livestream.StopBody{PromptSeq: p1.Seq}, maxCommandAgeMS-50)
	if msg := nextOut(t); msg.Kind != testWithdraw || msg.Seq != p1.Seq {
		t.Fatalf("withdrawal: %+v", msg)
	}
	api.waitFor(t, "unmatched Stop expired", func() bool {
		n := 0
		for _, ev := range api.events {
			if ev.Kind == livestream.EventCommandExpired {
				n++
			}
		}
		return n == 3
	})
	sendIn(stdioInMsg{Kind: "prompt.sent", Seq: p1.Seq})
	api.waitFor(t, "accepted prompt", func() bool {
		sent := false
		for _, ev := range api.events {
			if ev.Kind == livestream.EventPromptCancelled {
				t.Error("bridge reported unconfirmed cancellation")
			}
			if ev.Kind == livestream.EventPromptSent {
				sent = true
			}
		}
		return sent
	})

	// Active prompt read into turn t2, then stopped by prompt_seq -> forwards cmd.stop for t2.
	api.queuePrompt("active prompt")
	p2 := nextOut(t)
	if p2.Kind != testCmdPrompt {
		t.Fatalf("expected cmd.prompt, got %+v", p2)
	}
	api.queueCommand(t, livestream.CommandStop, livestream.StopBody{PromptSeq: p2.Seq})
	if msg := nextOut(t); msg.Kind != testWithdraw || msg.Seq != p2.Seq {
		t.Fatalf("withdrawal: %+v", msg)
	}
	sendIn(stdioInMsg{Kind: testTurnStart, TurnID: "t2"})
	sendIn(stdioInMsg{Kind: livestream.EventPromptRead, Seq: p2.Seq, TurnID: "t2"})
	api.waitFor(t, "prompt.read recorded", func() bool {
		for _, ev := range api.events {
			if ev.Kind == livestream.EventPromptRead {
				return true
			}
		}
		return false
	})
	if stop := nextOut(t); stop.Kind != "cmd.stop" || stop.TurnID != "t2" {
		t.Fatalf("queued stop: %+v", stop)
	}
	// Stale turn_id stop must be ignored; prompt_seq stop for t2 must be forwarded.
	api.queueCommand(t, livestream.CommandStop, livestream.StopBody{TurnID: "stale-turn"})
	api.queueCommand(t, livestream.CommandStop, livestream.StopBody{PromptSeq: p2.Seq})
	gotStop := nextOut(t)
	if gotStop.Kind != "cmd.stop" || gotStop.TurnID != "t2" {
		t.Fatalf("expected cmd.stop for t2, got %+v", gotStop)
	}

	api.queueCommand(t, livestream.CommandEnd, map[string]any{})
	if gotEnd := nextOut(t); gotEnd.Kind != testEndMessage || gotEnd.TurnID != "t2" {
		t.Fatalf("expected cmd.finish, got %+v", gotEnd)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunStdio returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunStdio did not exit after cmd.finish")
	}
}

func TestRunStdioBlockedOutput(t *testing.T) {
	t.Parallel()
	_, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = outR.Close()
	})

	done := make(chan error, 1)
	go func() {
		done <- RunStdio(t.Context(), StdioConfig{
			Client:         client,
			SessionID:      "sess-bypass",
			AgentName:      testAgentName,
			Machine:        testMachine,
			PermissionMode: permModeBypass,
		}, inR, outW)
	}()

	_ = inW.Close()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "did not drain") {
			t.Fatalf("blocked output: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("blocked writer prevented shutdown")
	}
}

func TestRunStdioBypassGate(t *testing.T) {
	t.Parallel()
	api, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = outR.Close()
	})

	done := make(chan error, 1)
	go func() {
		done <- RunStdio(t.Context(), StdioConfig{
			Client:         client,
			SessionID:      "sess-bypass",
			AgentName:      testAgentName,
			Machine:        testMachine,
			PermissionMode: permModeBypass,
		}, inR, outW)
	}()

	scanner := bufio.NewScanner(outR)
	if !scanner.Scan() {
		t.Fatalf("stdout closed unexpectedly: %v", scanner.Err())
	}

	api.waitFor(t, "bypass control off", func() bool {
		return api.lastControl != nil && !api.lastControl.On && api.lastControl.Reason == livestream.ControlBypass
	})

	// Page prompt under bypass must be cancelled with PromptBypass, not forwarded.
	api.queuePrompt("should be cancelled")
	api.waitFor(t, "prompt cancelled with bypass", func() bool {
		for _, ev := range api.events {
			if ev.Kind == livestream.EventPromptCancelled && strings.Contains(string(ev.Body), livestream.PromptBypass) {
				return true
			}
		}
		return false
	})

	// End still works under bypass.
	api.queueCommand(t, livestream.CommandEnd, map[string]any{})
	if !scanner.Scan() {
		t.Fatalf("expected cmd.finish on stdout")
	}
	if !strings.Contains(scanner.Text(), `"kind":"cmd.finish"`) {
		t.Fatalf("expected cmd.finish, got %s", scanner.Text())
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunStdio returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunStdio did not exit after cmd.finish")
	}
}

func TestRunStdioExitsCleanlyOnStdinEOF(t *testing.T) {
	t.Parallel()
	api, srv := newFakeConsoleAPI(t)

	client := livestream.NewClient(livestream.Config{
		Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken},
		StateDir:    t.TempDir(),
	})
	t.Cleanup(client.Close)

	var out bytes.Buffer
	err := RunStdio(t.Context(), StdioConfig{
		Client:    client,
		SessionID: "sess-eof",
		AgentName: testAgentName,
		Machine:   testMachine,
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

// A stale cursor resets once immediately. A second rejection must back off,
// then a replacement host must stop this bridge even with stdin still open.
func TestRunStdioInvalidCursorBackoffAndSupersession(t *testing.T) {
	t.Parallel()
	_, api := newFakeConsoleAPI(t)
	var mu sync.Mutex
	var polls []time.Time
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/commands/claim") {
			api.Config.Handler.ServeHTTP(w, r)
			return
		}
		var req struct {
			After *int64 `json:"after"`
		}
		decodeTestJSON(t, r, &req)
		mu.Lock()
		defer mu.Unlock()
		polls = append(polls, time.Now())
		switch len(polls) {
		case 1:
			writeTestJSON(t, w, livestream.HostCommands{Cursor: 7})
			return
		case 2:
			if req.After == nil || *req.After != 7 {
				t.Error("missing returned cursor")
			}
		default:
			if req.After != nil {
				t.Error("invalid cursor not cleared")
			}
		}
		code, status := livestream.CodeInvalidCursor, http.StatusBadRequest
		if len(polls) >= 4 {
			code, status = livestream.CodeHostSuperseded, http.StatusConflict
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		writeTestJSON(t, w, map[string]any{"code": code, "status": status})
	}))
	t.Cleanup(srv.Close)
	client := livestream.NewClient(livestream.Config{Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken}, StateDir: t.TempDir()})
	t.Cleanup(client.Close)
	in, writer := io.Pipe()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := RunStdio(ctx, StdioConfig{Client: client, SessionID: "sess-replaced", Machine: testMachine, AgentName: testAgentName}, in, io.Discard); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if ctx.Err() != nil || len(polls) != 4 || polls[3].Sub(polls[2]) < 2*time.Second {
		t.Fatalf("unexpected poll times or shutdown: %v, %v", polls, ctx.Err())
	}
}

func TestPermissionGateAndCapacity(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := &stdioBridge{cfg: StdioConfig{Controls: Controls{RemoteDecisions: true}}, openPerms: make(map[string]bool), cancel: cancel, report: func(s string) { t.Log(s) }, queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil)}
	ask := stdioInMsg{Kind: permissionAsk, RequestID: "blocked", Tool: "Read"}
	for _, mode := range []string{"", permModeBypass, "future-mode"} {
		b.permMode = mode
		b.handleInMsg(ask)
		b.handleInMsg(stdioInMsg{Kind: permissionResolved, RequestID: ask.RequestID, Decision: decisionAllow})
	}
	if len(b.openPerms) != 0 || len(b.queue.calls) != 0 {
		t.Fatal("disabled request reached API queue")
	}
	b.permMode = testDefaultMode
	for i := range maxOpenPermissions {
		ask.RequestID = strconv.Itoa(i)
		b.handleInMsg(ask)
	}
	b.handleInMsg(ask)
	if ctx.Err() != nil || len(b.queue.calls) != maxOpenPermissions {
		t.Fatal("duplicate ask consumed capacity")
	}
	ask.RequestID = "overflow"
	b.handleInMsg(ask)
	if ctx.Err() != nil || len(b.openPerms) != maxOpenPermissions || len(b.queue.calls) != maxOpenPermissions {
		t.Fatal("overflow must keep the bridge running without publishing the request")
	}
}

func TestOversizeInputDoesNotHideNextPermission(t *testing.T) {
	t.Parallel()
	b := &stdioBridge{cfg: StdioConfig{Controls: Controls{RemoteDecisions: true}}, permMode: testDefaultMode, openPerms: make(map[string]bool), report: func(s string) { t.Log(s) }, queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil)}
	readStdin(t.Context(), strings.NewReader(strings.Repeat("x", 2<<20)+"\n"+`{"kind":"permission.ask","request_id":"bad id"}
{"kind":"permission.ask","request_id":"good"}
`), b.report, b.handleInMsg)
	if len(b.openPerms) != 1 || !b.openPerms["good"] {
		t.Fatalf("permissions: %v", b.openPerms)
	}
}

func TestOldClaimNeverReachesPlugin(t *testing.T) {
	t.Parallel()
	b := &stdioBridge{permMode: testDefaultMode, queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil), pendingPrompts: map[int64]submission{}, out: make(chan []byte, 1)}
	b.handleClaimed([]livestream.HostPrompt{{Seq: 1, Text: "stale", AgeMS: maxCommandAgeMS}})
	if len(b.queue.calls) != 1 || len(b.pendingPrompts) != 0 || len(b.out) != 0 {
		t.Fatal("stale claim must only queue a cancellation")
	}
}

func TestStopDeadlineRacesPromptAndDecision(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		turn := "turn"
		b := &stdioBridge{cfg: StdioConfig{Controls: Controls{RemoteDecisions: true}}, turnID: &turn, permMode: testDefaultMode, out: make(chan []byte, 4), queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil), pendingPrompts: map[int64]submission{1: {}}, openPerms: map[string]bool{"req": true}, waitingStops: map[int64]pendingStop{}}
		stop := livestream.HostCommand{Kind: livestream.CommandStop, Seq: 2, Body: json.RawMessage(`{"prompt_seq":1}`), AgeMS: maxCommandAgeMS - 10}
		b.handleCommands([]livestream.HostCommand{stop, stop})
		var withdrawal stdioOutMsg
		if len(b.out) != 1 || json.Unmarshal(<-b.out, &withdrawal) != nil || withdrawal.Kind != testWithdraw {
			t.Fatal("missing withdrawal")
		}
		decision := livestream.HostCommand{Kind: livestream.CommandDecision, Seq: 3, Body: json.RawMessage(`{"request_id":"req","decision":"allow"}`)}
		go func() { time.Sleep(10 * time.Millisecond); b.handleCommands([]livestream.HostCommand{decision}) }()
		go func() {
			time.Sleep(10 * time.Millisecond)
			b.handleInMsg(stdioInMsg{Kind: livestream.EventPromptRead, Seq: 1, TurnID: turn})
		}()
		go func() {
			time.Sleep(10 * time.Millisecond)
			b.handleInMsg(stdioInMsg{Kind: permissionResolved, RequestID: "req", Decision: decisionAllow, AnsweredVia: "terminal"})
		}()
		time.Sleep(11 * time.Millisecond)
		synctest.Wait()
		if len(b.waitingStops)+len(b.openPerms)+len(b.pendingPrompts) != 0 {
			t.Fatal("expired command left a pending entry")
		}
		expired, decisions := 0, 0
		for _, call := range b.queue.calls {
			if call.what == "event "+livestream.EventCommandExpired {
				expired++
			}
		}
		for len(b.out) > 0 {
			var msg stdioOutMsg
			if err := json.Unmarshal(<-b.out, &msg); err != nil || msg.Kind != "cmd.decision" {
				t.Fatalf("late Stop or invalid output: %+v %v", msg, err)
			}
			decisions++
		}
		if decisions > 1 || expired+decisions != 2 {
			t.Fatalf("want one stop expiry and exactly one decision result, got %d expiries, %d decisions", expired, decisions)
		}
	})
}

func TestPendingStopsBounded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := &stdioBridge{queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil), waitingStops: map[int64]pendingStop{}}
		b.stateMu.Lock()
		for seq := range maxWaitingStops + 1 {
			b.waitForTurn(1, livestream.HostCommand{Seq: int64(seq + 1)})
		}
		if len(b.waitingStops) != maxWaitingStops || len(b.queue.calls) != 1 {
			t.Fatal("overflow must expire instead of creating another timer")
		}
		b.stateMu.Unlock()
		time.Sleep(31 * time.Second)
		synctest.Wait()
		if len(b.waitingStops) != 0 || len(b.queue.calls) != maxWaitingStops+1 {
			t.Fatal("pending Stops did not expire exactly once")
		}
	})
}

const testEndMessage = "cmd.finish"
const testWithdraw = "cmd.withdraw"

func TestPageEndQueuedBeforeFollowerCanCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	out := make(chan []byte, 1)
	finished := false
	b := stdioBridge{out: out, done: ctx.Done(), cancel: cancel}
	b.cfg.Finish = func() {
		// Simulate the follower returning immediately from the final flush.
		cancel()
		finished = true
		select {
		case data := <-out:
			var m stdioOutMsg
			if err := json.Unmarshal(data, &m); err != nil || m.Kind != testEndMessage {
				t.Fatalf("unexpected final message %q", data)
			}
		default:
			t.Fatal("follower could cancel before the plugin End was queued")
		}
	}
	if !b.handleCommands([]livestream.HostCommand{{Kind: livestream.CommandEnd}}) || !finished {
		t.Fatal("End did not finish the transcript")
	}
	b.handleInMsg(stdioInMsg{Kind: "session.end"})
}

func TestRunStdioPermanentPollRefusal(t *testing.T) {
	t.Parallel()
	_, api := newFakeConsoleAPI(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/commands/claim") {
			api.Config.Handler.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(http.StatusForbidden)
		writeTestJSON(t, w, struct {
			Code string `json:"code"`
		}{"not_owner"})
	}))
	t.Cleanup(srv.Close)
	client := livestream.NewClient(livestream.Config{Credentials: staticCreds{apiURL: srv.URL, repoID: testGroupULID, token: testToken}, StateDir: t.TempDir()})
	t.Cleanup(client.Close)
	in, writer := io.Pipe()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := RunStdio(ctx, StdioConfig{Client: client, SessionID: "sess-refused", Machine: testMachine, AgentName: testAgentName}, in, io.Discard)
	if ctx.Err() != nil || err == nil || !strings.Contains(err.Error(), "not_owner") {
		t.Fatalf("expected permanent owner refusal before timeout, got %v (%v)", err, ctx.Err())
	}
}

func TestMalformedPermissionDecisionsReported(t *testing.T) {
	t.Parallel()
	var reports []string
	b := stdioBridge{cfg: StdioConfig{Controls: Controls{RemoteDecisions: true}}, report: func(s string) { reports = append(reports, s) }}
	for _, body := range []string{`[]`, `{"decision":"deny"}`, `{"request_id":"private","decision":"maybe"}`} {
		b.handleCommands([]livestream.HostCommand{{Kind: livestream.CommandDecision, Body: json.RawMessage(body)}})
	}
	if len(reports) != 3 || strings.Contains(strings.Join(reports, " "), "private") {
		t.Fatalf("expected one diagnostic per rejection without command contents, got %q", reports)
	}
}

func (f *fakeConsoleAPI) checkCapabilities(t *testing.T, report bool) {
	t.Helper()
	f.mu.Lock()
	agent := f.registeredAgent
	if report {
		agent = f.reportedAgent
	}
	f.mu.Unlock()
	if agent == nil || agent.Capabilities == nil {
		t.Fatal("missing Console capabilities")
	}
	caps := agent.Capabilities
	if !caps.Prompt || !caps.Stop || !caps.Decision || !caps.End || !slices.Equal(caps.Commands, []string{"/compact", "/cost", testModelCmd}) {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}
}

func TestWithdrawBeforeSubmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := &stdioBridge{
			permMode: testDefaultMode,
			out:      make(chan []byte, 2), queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil),
			pendingPrompts: map[int64]submission{1: {}}, waitingStops: map[int64]pendingStop{},
		}
		stop := livestream.HostCommand{Kind: livestream.CommandStop, Seq: 2, Body: json.RawMessage(`{"prompt_seq":1}`)}
		b.handleCommands([]livestream.HostCommand{stop, stop})
		if len(b.out) != 1 {
			t.Fatalf("got %d withdrawal frames, want 1", len(b.out))
		}
		var msg stdioOutMsg
		if err := json.Unmarshal(<-b.out, &msg); err != nil || msg.Kind != testWithdraw || msg.Seq != 1 || msg.ExpiresAtMS <= time.Now().UnixMilli() {
			t.Fatalf("bad withdrawal: %+v (%v)", msg, err)
		}
		b.handleInMsg(stdioInMsg{Kind: "prompt.cancelled", Seq: 1, Why: livestream.PromptStopped})
		// Neither a late receipt nor the old Stop deadline can affect another turn.
		b.handleInMsg(stdioInMsg{Kind: livestream.EventPromptRead, Seq: 1, TurnID: "unrelated"})
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(b.out) != 0 || len(b.pendingPrompts) != 0 || len(b.waitingStops) != 0 || len(b.queue.calls) != 1 || b.queue.calls[0].what != "event "+livestream.EventPromptCancelled {
			t.Fatal("withdrawal must settle the stop without expiring it or submitting the prompt")
		}
	})
}

func TestLocalDecisionsNeverReachPlugin(t *testing.T) {
	t.Parallel()
	b := &stdioBridge{
		cfg: StdioConfig{}, permMode: testDefaultMode,
		openPerms: map[string]bool{"request": true},
		out:       make(chan []byte, 1), queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil),
	}
	b.handleInMsg(stdioInMsg{Kind: permissionAsk, RequestID: "local", Tool: "Edit"})
	if len(b.queue.calls) != 0 || b.openPerms["local"] {
		t.Fatal("local permission escaped to the page")
	}
	// Even a current decision matching an open request cannot replace local consent.
	b.handleCommands([]livestream.HostCommand{{
		Kind: livestream.CommandDecision, Seq: 1,
		Body: json.RawMessage(`{"request_id":"request","decision":"allow"}`),
	}})
	if len(b.out) != 0 || !b.openPerms["request"] || len(b.queue.calls) != 1 ||
		b.queue.calls[0].what != "event "+livestream.EventCommandExpired {
		t.Fatal("remote decision must expire without answering the local request")
	}
}

func TestConsoleStopRacesSubmission(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		replaced, late bool
	}{
		{name: "withdraw"},
		{name: "withdraw/new turn", replaced: true},
		{name: "withdraw/expired", late: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				active := "submitted"
				b := &stdioBridge{
					permMode: testDefaultMode,
					turnID:   &active, out: make(chan []byte, 4),
					queue:          newCallQueue(wallClock{}, nil, nil, nil, nil, nil),
					pendingPrompts: map[int64]submission{1: {}}, waitingStops: map[int64]pendingStop{},
				}
				stop := livestream.HostCommand{Kind: livestream.CommandStop, Seq: 2, Body: json.RawMessage(`{"prompt_seq":1}`)}
				b.handleCommands([]livestream.HostCommand{stop, stop})
				var withdraw stdioOutMsg
				if len(b.out) != 1 || json.Unmarshal(<-b.out, &withdraw) != nil || withdraw.Kind != testWithdraw || withdraw.Seq != 1 {
					t.Fatal("expected one withdrawal for the pending prompt")
				}
				if tc.replaced {
					active = "unrelated"
				}
				if tc.late {
					time.Sleep(time.Minute)
					synctest.Wait()
				}
				// The adapter already submitted before the withdrawal arrived.
				read := stdioInMsg{Kind: livestream.EventPromptRead, Seq: 1, TurnID: "submitted"}
				b.handleInMsg(read)
				b.handleInMsg(read)
				time.Sleep(time.Minute)
				synctest.Wait()
				if tc.replaced || tc.late {
					if len(b.out) != 0 || len(b.queue.calls) != 2 || b.queue.calls[0].what != "event "+livestream.EventCommandExpired {
						t.Fatal("stale Stop must expire exactly once without affecting the current turn")
					}
					return
				}
				var msg stdioOutMsg
				if len(b.out) != 1 || json.Unmarshal(<-b.out, &msg) != nil || msg.Kind != stopMessage || msg.TurnID != read.TurnID || len(b.queue.calls) != 1 {
					t.Fatal("Stop must target only the accepted turn once and never expire later")
				}
			})
		})
	}
}

func TestLocalTurnCannotBeInterrupted(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := stdioBridge{permMode: testDefaultMode, out: make(chan []byte, 4), done: ctx.Done(), cancel: cancel, queue: newCallQueue(wallClock{}, nil, nil, nil, nil, nil), pendingPrompts: map[int64]submission{1: {}, 2: {command: testModelCmd}}}
	b.handleInMsg(stdioInMsg{Kind: testTurnStart, TurnID: "submitted-turn"})
	b.handleInMsg(stdioInMsg{Kind: livestream.EventPromptRead, Seq: 1, TurnID: "submitted-turn"})
	b.handleInMsg(stdioInMsg{Kind: testTurnStart, TurnID: "native-turn"})
	// Neither an unknown receipt nor a read-only query establishes origin.
	for _, seq := range []int64{99, 2} {
		b.handleInMsg(stdioInMsg{Kind: livestream.EventPromptRead, Seq: seq, TurnID: "native-turn"})
	}
	b.handleCommands([]livestream.HostCommand{
		{Kind: livestream.CommandStop, Seq: 3, Body: json.RawMessage(`{"turn_id":"native-turn"}`)},
		{Kind: livestream.CommandStop, Seq: 4, Body: json.RawMessage(`{"prompt_seq":1}`)},
		{Kind: livestream.CommandEnd, Seq: 5},
	})
	var end stdioOutMsg
	if len(b.out) != 1 || json.Unmarshal(<-b.out, &end) != nil || end.Kind != testEndMessage || end.TurnID != "" {
		t.Fatal("local turn must survive Stop and End")
	}
}

func TestBoundReceiptCannotClaimLocalTurn(t *testing.T) {
	t.Parallel()
	b := stdioBridge{
		permMode: testDefaultMode, out: make(chan []byte, 4),
		queue:          newCallQueue(wallClock{}, nil, nil, nil, nil, nil),
		pendingPrompts: map[int64]submission{},
	}
	b.handleInMsg(stdioInMsg{Kind: testPermissionMode, PermissionMode: testDefaultMode, BindPromptTurns: true})
	claims := []livestream.HostPrompt{{Seq: 1, Text: "same"}}
	b.handleClaimed(claims)
	var prompt stdioOutMsg
	if len(b.out) != 1 || json.Unmarshal(<-b.out, &prompt) != nil || prompt.TurnID == "" {
		t.Fatal("expected a reserved turn ID")
	}
	b.handleClaimed(nil)
	b.handleClaimed(claims)
	if len(b.out) != 0 {
		t.Fatal("reissued a pending delivery")
	}
	b.handleInMsg(stdioInMsg{Kind: testTurnStart, TurnID: "local-run"})
	for _, id := range []string{"local-run", prompt.TurnID} {
		b.handleInMsg(stdioInMsg{Kind: livestream.EventPromptRead, Seq: 1, TurnID: id})
		if b.webTurn() != "" || len(b.pendingPrompts) != 1 {
			t.Fatal("mismatched receipt consumed the claim or authorized local control")
		}
	}
	b.handleInMsg(stdioInMsg{Kind: testTurnStart, TurnID: prompt.TurnID})
	b.handleInMsg(stdioInMsg{Kind: livestream.EventPromptRead, Seq: 1, TurnID: prompt.TurnID})
	if b.webTurn() != prompt.TurnID || len(b.pendingPrompts) != 0 {
		t.Fatal("matching receipt did not establish web ownership")
	}
}

func TestReservationUsesCurrentPermission(t *testing.T) {
	t.Parallel()
	b := stdioBridge{pendingPrompts: map[int64]submission{}, bindPromptTurns: true}
	claim := livestream.HostPrompt{Seq: 1, Text: "hello"}
	for mode, want := range map[string]string{permModeBypass: livestream.PromptBypass, "": livestream.PromptWebOff} {
		b.permMode = mode
		if frame, why := b.reservePrompt(claim); why != want || frame.Kind != "" || len(b.pendingPrompts) != 0 {
			t.Fatalf("mode %q produced %q, %q", mode, frame.Kind, why)
		}
	}
	b.permMode = testDefaultMode
	frame, why := b.reservePrompt(claim)
	if why != "" || frame.TurnID == "" || b.pendingPrompts[claim.Seq].turnID != frame.TurnID {
		t.Fatal("enabled prompt missing its reservation")
	}
}
