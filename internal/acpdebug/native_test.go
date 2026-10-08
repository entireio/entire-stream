package acpdebug

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

const observeParams = `{"cwd":"/work","mcpServers":[],"_meta":{"entire":{"stream":{"version":1,"provider":"codex","sourceSessionId":"thread-1","boundary":"next-turn","readOnly":true}}}}`

func nativeUpdate(sess string, seq int, kind, payload string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":%q,"update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"stream":{"version":1,"seq":%d,"observedAt":"2026-10-08T10:00:00Z","kind":%q,"payload":%s}}}}}}`,
		sess, seq, kind, payload)
}

func TestInitializeAdvertisesNativeStreams(t *testing.T) {
	h := newHarness(t)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.url, strings.NewReader(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r struct {
		Result struct {
			AgentCapabilities struct {
				Meta map[string]map[string]int `json:"_meta"`
			} `json:"agentCapabilities"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		t.Fatal(err)
	}
	if r.Result.AgentCapabilities.Meta["entire"]["nativeStreamVersion"] != 1 {
		t.Fatalf("capability missing: %+v", r)
	}
}

func TestNativeIngestionGuards(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := h.initialize()
	cs := h.openStream(ctx, a, "")
	postStatus(h, map[string]string{headerConnectionID: a}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":`+observeParams+`}`)
	obs := newSessionID(t, next(t, cs))
	plain := h.newSession(a, cs, "/work")
	b := h.initialize()

	ok := `{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"t1"}}}`
	cases := []struct {
		name, conn, sess, body string
		want                   int
	}{
		{"accepted", a, obs, nativeUpdate(obs, 1, "codex.notification", ok), http.StatusAccepted},
		{"other connection", b, obs, nativeUpdate(obs, 2, "codex.notification", ok), http.StatusForbidden},
		{"not an observation session", a, plain, nativeUpdate(plain, 2, "codex.notification", ok), http.StatusBadRequest},
		{"unknown session", a, "sess_nope", nativeUpdate("sess_nope", 2, "codex.notification", ok), http.StatusNotFound},
		{"wrong kind", a, obs, nativeUpdate(obs, 2, "claude.hook", ok), http.StatusBadRequest},
		{"bad version", a, obs, strings.Replace(nativeUpdate(obs, 2, "codex.notification", ok), `"version":1`, `"version":2`, 1), http.StatusBadRequest},
		{"not an object", a, obs, nativeUpdate(obs, 2, "codex.notification", `[1]`), http.StatusBadRequest},
		{"oversized", a, obs, nativeUpdate(obs, 2, "codex.notification", `{"x":"`+strings.Repeat("a", maxNativeRecord)+`"}`), http.StatusRequestEntityTooLarge},
	}
	for _, c := range cases {
		if code := postStatus(h, map[string]string{headerConnectionID: c.conn, headerSessionID: c.sess}, c.body); code != c.want {
			t.Errorf("%s: status %d, want %d", c.name, code, c.want)
		}
	}
	waitLog(t, h, "native record refused: only the connection that created")
}

func TestObservationSessionIsReadOnly(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := h.initialize()
	cs := h.openStream(ctx, a, "")
	postStatus(h, map[string]string{headerConnectionID: a}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":`+observeParams+`}`)
	obs := newSessionID(t, next(t, cs))

	viewer := h.initialize()
	vs := h.openStream(ctx, viewer, obs)
	postStatus(h, map[string]string{headerConnectionID: viewer, headerSessionID: obs},
		`{"jsonrpc":"2.0","id":"view-1","method":"session/prompt","params":{"sessionId":"`+obs+`","prompt":[{"type":"text","text":"do something"}]}}`)
	reply := next(t, vs)
	if reply["error"] == nil {
		t.Fatalf("prompt to an observation session was not refused: %v", reply)
	}
	// Nothing was recorded: no turn, no user message for later viewers.
	if snap := string(h.srv.trk.snapshot()); strings.Contains(snap, "do something") || strings.Contains(snap, `"by":`) {
		t.Fatalf("refused prompt was recorded: %s", snap)
	}
}

// fixtureRecords turns a probe capture into the records an observer sends:
// messages of the observed thread after attachment (the client-side filter
// is tested in internal/stream; this exercises the parser).
func fixtureRecords(t *testing.T, path, thread string) []nativeRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []nativeRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		var line struct {
			Dir string          `json:"dir"`
			Msg json.RawMessage `json:"msg"`
		}
		if json.Unmarshal(sc.Bytes(), &line) != nil || line.Dir != "in" {
			continue
		}
		var m struct {
			ID     json.RawMessage `json:"id"`
			Params struct {
				ThreadID string `json:"threadId"`
			} `json:"params"`
		}
		if err := json.Unmarshal(line.Msg, &m); err != nil {
			t.Fatal(err)
		}
		if m.Params.ThreadID != thread {
			continue
		}
		kind := "codex.notification"
		if len(m.ID) > 0 {
			kind = "codex.serverRequest"
		}
		out = append(out, nativeRecord{Version: 1, Seq: int64(len(out) + 1), Kind: kind, Payload: line.Msg, ObservedAt: "2026-10-08T12:00:00Z"})
	}
	return out
}

// projected is the part of a projected update these tests look at.
type projected struct {
	Params struct {
		Update struct {
			Kind string `json:"sessionUpdate"`
			Meta struct {
				Entire struct {
					TurnEnd *struct {
						StopReason string `json:"stopReason"`
					} `json:"turnEnd"`
					Permission *struct {
						State string `json:"state"`
					} `json:"permission"`
					StreamNotice *struct {
						Level string `json:"level"`
						Text  string `json:"text"`
					} `json:"streamNotice"`
				} `json:"entire"`
			} `json:"_meta"`
		} `json:"update"`
	} `json:"params"`
}

// parseAll runs records through a fresh parser and returns its state and
// every projected update (a prompt result decodes as an empty update).
func parseAll(t *testing.T, provider, source string, recs []nativeRecord) (*nativeState, []projected) {
	t.Helper()
	st := newNativeState(streamMeta{Version: 1, Provider: provider, SourceSessionID: source})
	var ups []projected
	for _, rec := range recs {
		e := &emitter{sessID: "sess_test", st: st, seq: rec.Seq, observedAt: rec.ObservedAt}
		st.parse(e, rec)
		for _, b := range e.out {
			var m projected
			if err := json.Unmarshal(b, &m); err != nil {
				t.Fatal(err)
			}
			ups = append(ups, m)
		}
	}
	return st, ups
}

// toolCommand is a recorded tool call's command input.
func toolCommand(t *testing.T, tc *sampleTool) string {
	t.Helper()
	in, ok := tc.Input.(map[string]any)
	if !ok {
		t.Fatalf("tool input %T", tc.Input)
	}
	cmd, ok := in["command"].(string)
	if !ok {
		t.Fatalf("tool input without a command: %v", in)
	}
	return cmd
}

// newSessionID reads the session id from a session/new result.
func newSessionID(t *testing.T, m map[string]any) string {
	t.Helper()
	res, ok := m["result"].(map[string]any)
	if !ok {
		t.Fatalf("not a session/new result: %v", m)
	}
	id, ok := res["sessionId"].(string)
	if !ok {
		t.Fatalf("no sessionId: %v", m)
	}
	return id
}

// postStatus posts and returns only the HTTP status.
func postStatus(h *harness, headers map[string]string, body string) int {
	resp := h.postJSON(headers, body)
	defer resp.Body.Close()
	return resp.StatusCode
}

func TestCodexFixtureProjection(t *testing.T) {
	const thread = "01a11b6f-7629-72d3-a1ed-e736aa8fe0fc"
	st, ups := parseAll(t, "codex", thread, fixtureRecords(t, "../../testdata/stream/codex-attached.jsonl", thread))

	var users, assistants []string
	tools := map[string]*sampleTool{}
	for _, m := range st.sample {
		switch m.Role {
		case roleUser:
			users = append(users, m.Content)
		case roleAssistant:
			assistants = append(assistants, m.Content)
		}
		for _, tc := range m.ToolCalls {
			tools[toolCommand(t, tc)] = tc
		}
		if m.Timestamp == "" || m.TimestampApproximate {
			t.Errorf("message %s has no source timestamp", m.ID)
		}
	}
	if len(users) != 6 || !strings.HasPrefix(users[0], "Run `go test ./...`") || !strings.HasPrefix(users[4], "NEXT-TURN-MARKER") {
		t.Fatalf("user prompts: %q", users)
	}
	// Deltas and completed items give each answer once.
	all := strings.Join(assistants, "\n")
	for _, want := range []string{"`go test ./...` fails before running any tests because mise has no Go version configured for this folder.", "Created `NOTES.txt` containing the single line `approved-write`."} {
		if n := strings.Count(all, want); n != 1 {
			t.Errorf("answer %q appears %d times", want, n)
		}
	}
	check := func(cmd, typ string) {
		t.Helper()
		tc := tools[cmd]
		if tc == nil || tc.Result == nil || tc.Result.Type != typ || tc.Name != "shell" {
			t.Errorf("tool %q: %+v", cmd, tc)
		}
	}
	check("/bin/zsh -lc 'go test ./...'", fieldError)                           // exit 1
	check(`/bin/zsh -lc "printf '%s\\n' 'approved-write' > NOTES.txt"`, "text") // approved
	check("/bin/zsh -lc 'rm NOTES.txt'", fieldError)                            // declined
	if tc := tools["/bin/zsh -lc 'rm NOTES.txt'"]; tc != nil && tc.Result != nil && tc.Result.Error != "declined by the user" {
		t.Errorf("declined output: %q", tc.Result.Error)
	}

	var ends, perms []string
	for _, u := range ups {
		ent := u.Params.Update.Meta.Entire
		if te := ent.TurnEnd; te != nil {
			ends = append(ends, te.StopReason)
		}
		if p := ent.Permission; p != nil {
			perms = append(perms, p.State)
		}
		if n := ent.StreamNotice; n != nil && n.Level != levelInfo {
			t.Errorf("unexpected notice: %+v", n)
		}
	}
	if strings.Join(ends, ",") != "end_turn,end_turn,cancelled,end_turn,end_turn,end_turn" {
		t.Errorf("turn ends: %v", ends)
	}
	if strings.Join(perms, ",") != "pending,resolved,pending,resolved" {
		t.Errorf("permissions: %v", perms)
	}
}

func TestNativeTranscriptEndpoint(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := h.initialize()
	cs := h.openStream(ctx, a, "")
	postStatus(h, map[string]string{headerConnectionID: a}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":`+observeParams+`}`)
	obs := newSessionID(t, next(t, cs))
	user := `{"method":"item/completed","params":{"threadId":"thread-1","turnId":"t1","item":{"type":"userMessage","id":"u1","content":[{"type":"text","text":"hi"}]}},"emittedAtMs":1791461721494}`
	postStatus(h, map[string]string{headerConnectionID: a, headerSessionID: obs}, nativeUpdate(obs, 1, "codex.notification", user))
	deadline := time.Now().Add(2 * time.Second)
	for {
		st := h.srv.native(obs)
		st.mu.Lock()
		n := len(st.sample)
		st.mu.Unlock()
		if n == 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	rec := httptest.NewRecorder()
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/debug/transcript?session="+obs, nil))
	var tr struct {
		Messages []sampleMessage `json:"messages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &tr); err != nil || len(tr.Messages) != 1 || tr.Messages[0].Role != roleUser || tr.Messages[0].Content != "hi" {
		t.Fatalf("transcript: %v %s", err, rec.Body.String())
	}
}

func TestClaudeFixtureProjection(t *testing.T) {
	const session = "a150ab68-0884-4cdc-86b0-22a87daff520"
	f, err := os.Open("../../testdata/stream/claude-transcript.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// What the observer forwards after attaching before the second prompt.
	var recs []nativeRecord
	started := false
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		if !started && strings.Contains(sc.Text(), "509173f3-2b39-40e7-868e-6533e39a7694") {
			started = true
		}
		if started {
			recs = append(recs, nativeRecord{Version: 1, Seq: int64(len(recs) + 1), Kind: "claude.transcript", Payload: json.RawMessage(sc.Text())})
		}
	}
	recs = append(recs, nativeRecord{Version: 1, Seq: int64(len(recs) + 1), Kind: "claude.hook",
		Payload: json.RawMessage(`{"hook_event_name":"SessionEnd","session_id":"` + session + `","reason":"prompt_input_exit"}`)})
	st, ups := parseAll(t, "claude", session, recs)

	var users []string
	answers := map[string]int{}
	results := map[string]string{}
	for _, m := range st.sample {
		if m.Role == roleUser {
			users = append(users, m.Content)
		} else if m.Content != "" {
			answers[m.Content]++
		}
		for _, tc := range m.ToolCalls {
			if tc.Result != nil {
				results[toolCommand(t, tc)] = tc.Result.Type
			}
		}
	}
	if len(users) == 0 || !strings.HasPrefix(users[0], "Use the Bash tool to run `go test ./...`") {
		t.Fatalf("users %q", users)
	}
	for _, u := range users {
		if strings.Contains(u, "HISTORY-MARKER") || strings.Contains(u, "being continued from a previous conversation") || strings.HasPrefix(u, "<") {
			t.Errorf("non-chat or earlier user content rendered: %q", u)
		}
	}
	for a, n := range answers {
		if n != 1 {
			t.Errorf("answer shown %d times: %q", n, a)
		}
	}
	if results["go test ./..."] != fieldError || results[`printf "approved-write\n" > NOTES.txt`] != fieldError || results["echo alpha"] != "text" {
		t.Errorf("tool results %v", results)
	}
	var notices, ends []string
	for _, u := range ups {
		ent := u.Params.Update.Meta.Entire
		if n := ent.StreamNotice; n != nil {
			notices = append(notices, n.Text)
		}
		if te := ent.TurnEnd; te != nil {
			ends = append(ends, te.StopReason)
		}
	}
	joined := strings.Join(notices, "|")
	for _, want := range []string{"interrupted by the user", "context compacted", "Claude session ended (prompt_input_exit)"} {
		if !strings.Contains(joined, want) {
			t.Errorf("notices %q lack %q", notices, want)
		}
	}
	if len(ends) < 5 || ends[0] != "cancelled" {
		t.Errorf("turn ends %v", ends)
	}
}
