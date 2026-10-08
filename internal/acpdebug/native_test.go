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
	resp, err := h.client.Post(h.url, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`))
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
	_ = json.NewDecoder(resp.Body).Decode(&r)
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
	h.postJSON(map[string]string{headerConnectionID: a}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":`+observeParams+`}`)
	obs := next(t, cs)["result"].(map[string]any)["sessionId"].(string)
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
		resp := h.postJSON(map[string]string{headerConnectionID: c.conn, headerSessionID: c.sess}, c.body)
		if resp.StatusCode != c.want {
			t.Errorf("%s: status %d, want %d", c.name, resp.StatusCode, c.want)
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
	h.postJSON(map[string]string{headerConnectionID: a}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":`+observeParams+`}`)
	obs := next(t, cs)["result"].(map[string]any)["sessionId"].(string)

	viewer := h.initialize()
	vs := h.openStream(ctx, viewer, obs)
	h.postJSON(map[string]string{headerConnectionID: viewer, headerSessionID: obs},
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
		_ = json.Unmarshal(line.Msg, &m)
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

// parseAll runs records through a fresh parser and returns its state and
// every projected update.
func parseAll(provider, source string, recs []nativeRecord) (*nativeState, []map[string]any) {
	st := newNativeState(streamMeta{Version: 1, Provider: provider, SourceSessionID: source})
	var ups []map[string]any
	for _, rec := range recs {
		e := &emitter{sessID: "sess_test", st: st, seq: rec.Seq, observedAt: rec.ObservedAt}
		st.parse(e, rec)
		for _, b := range e.out {
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			ups = append(ups, m)
		}
	}
	return st, ups
}

func updateKind(m map[string]any) string {
	p, _ := m["params"].(map[string]any)
	u, _ := p["update"].(map[string]any)
	k, _ := u["sessionUpdate"].(string)
	return k
}

func TestCodexFixtureProjection(t *testing.T) {
	const thread = "01a11b6f-7629-72d3-a1ed-e736aa8fe0fc"
	st, ups := parseAll("codex", thread, fixtureRecords(t, "../../testdata/stream/codex-attached.jsonl", thread))

	var users, assistants []string
	tools := map[string]*sampleTool{}
	for _, m := range st.sample {
		switch m.Role {
		case "user":
			users = append(users, m.Content)
		case "assistant":
			assistants = append(assistants, m.Content)
		}
		for _, tc := range m.ToolCalls {
			tools[tc.Input.(map[string]any)["command"].(string)] = tc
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
	check("/bin/zsh -lc 'go test ./...'", "error")                              // exit 1
	check(`/bin/zsh -lc "printf '%s\\n' 'approved-write' > NOTES.txt"`, "text") // approved
	check("/bin/zsh -lc 'rm NOTES.txt'", "error")                               // declined
	if tc := tools["/bin/zsh -lc 'rm NOTES.txt'"]; tc != nil && tc.Result != nil && tc.Result.Error != "declined by the user" {
		t.Errorf("declined output: %q", tc.Result.Error)
	}

	var ends, perms []string
	for _, u := range ups {
		if updateKind(u) != "session_info_update" {
			continue
		}
		ent := u["params"].(map[string]any)["update"].(map[string]any)["_meta"].(map[string]any)["entire"].(map[string]any)
		if te, ok := ent["turnEnd"].(map[string]any); ok {
			ends = append(ends, te["stopReason"].(string))
		}
		if p, ok := ent["permission"].(map[string]any); ok {
			perms = append(perms, p["state"].(string))
		}
		if n, ok := ent["streamNotice"].(map[string]any); ok && n["level"] != "info" {
			t.Errorf("unexpected notice: %v", n)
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
	h.postJSON(map[string]string{headerConnectionID: a}, `{"jsonrpc":"2.0","id":1,"method":"session/new","params":`+observeParams+`}`)
	obs := next(t, cs)["result"].(map[string]any)["sessionId"].(string)
	user := `{"method":"item/completed","params":{"threadId":"thread-1","turnId":"t1","item":{"type":"userMessage","id":"u1","content":[{"type":"text","text":"hi"}]}},"emittedAtMs":1791461721494}`
	h.postJSON(map[string]string{headerConnectionID: a, headerSessionID: obs}, nativeUpdate(obs, 1, "codex.notification", user))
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
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/debug/transcript?session="+obs, nil))
	var tr struct {
		Messages []sampleMessage `json:"messages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &tr); err != nil || len(tr.Messages) != 1 || tr.Messages[0].Role != "user" || tr.Messages[0].Content != "hi" {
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
	st, ups := parseAll("claude", session, recs)

	var users []string
	answers := map[string]int{}
	results := map[string]string{}
	for _, m := range st.sample {
		if m.Role == "user" {
			users = append(users, m.Content)
		} else if m.Content != "" {
			answers[m.Content]++
		}
		for _, tc := range m.ToolCalls {
			if tc.Result != nil {
				results[tc.Input.(map[string]any)["command"].(string)] = tc.Result.Type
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
	if results["go test ./..."] != "error" || results[`printf "approved-write\n" > NOTES.txt`] != "error" || results["echo alpha"] != "text" {
		t.Errorf("tool results %v", results)
	}
	var notices, ends []string
	for _, u := range ups {
		if updateKind(u) != "session_info_update" {
			continue
		}
		ent := u["params"].(map[string]any)["update"].(map[string]any)["_meta"].(map[string]any)["entire"].(map[string]any)
		if n, ok := ent["streamNotice"].(map[string]any); ok {
			notices = append(notices, n["text"].(string))
		}
		if te, ok := ent["turnEnd"].(map[string]any); ok {
			ends = append(ends, te["stopReason"].(string))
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
