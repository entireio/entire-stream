package acpchat

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/acpclient"
	"github.com/entireio/entire-stream/internal/acpdebug"
)

const waitLimit = 10 * time.Second // failure timeout only

// safeBuf is a goroutine-safe io.Writer that can signal when a substring
// has been written.
type safeBuf struct {
	mu      sync.Mutex
	b       strings.Builder
	waiters []waiter
}

type waiter struct {
	sub string
	ch  chan struct{}
}

func (s *safeBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b.Write(p)
	keep := s.waiters[:0]
	for _, w := range s.waiters {
		if strings.Contains(s.b.String(), w.sub) {
			close(w.ch)
		} else {
			keep = append(keep, w)
		}
	}
	s.waiters = keep
	return len(p), nil
}

func (s *safeBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// waitFor returns a channel closed once sub has been written.
func (s *safeBuf) waitFor(sub string) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch := make(chan struct{})
	if strings.Contains(s.b.String(), sub) {
		close(ch)
		return ch
	}
	s.waiters = append(s.waiters, waiter{sub, ch})
	return ch
}

// agentCall is one request a fake agent received.
type agentCall struct {
	Method string
	Params json.RawMessage
}

// fakeConfig is the fake agent's config options with effort set to e.
func fakeConfig(effort string) []any {
	return []any{
		map[string]any{"id": "mode", "name": "Mode", "type": "select", "currentValue": "default",
			"options": []any{map[string]any{"value": "default", "name": "Manual"}, map[string]any{"value": "plan", "name": "Plan"}}},
		map[string]any{"id": "effort", "name": "Effort", "type": "select", "currentValue": effort,
			"options": []any{map[string]any{"value": "low", "name": "Low"}, map[string]any{"value": "high", "name": "High"}}},
	}
}

// fakeAgent is a scripted ACP agent on the far end of a pipe pair.
type fakeAgent struct {
	t           *testing.T
	w           io.Writer
	wmu         sync.Mutex
	chunks      []string
	toolMeta    bool // name tool via _meta.claudeCode.toolName instead of name
	permission  bool
	permCount   int           // concurrent permission requests per prompt (default 1)
	permFrom    int           // first prompt (1-based) that asks permission (default 1)
	noReject    bool          // omit reject options
	promptErr   bool          // answer session/prompt with an RPC error
	hold        chan struct{} // if set, the first prompt waits for it to close
	fsRead      bool
	extNotify   bool             // send an extension notification during the prompt
	newErr      bool             // fail session/new
	dieOnPrompt bool             // exit (close stdout) in the middle of a prompt
	noConfig    bool             // no configOptions in session results (older agents)
	calls       chan agentCall   // every request the agent received, if set
	realShapes  bool             // tool calls shaped like claude-agent-acp's (content/locations arrays)
	extra       []map[string]any // extra updates sent before the reply
	listTitle   string           // title of the session session/list returns (default "Old chat")
	configOpts  []any            // config options in every session result, instead of fakeConfig
	authMethods []any            // initialize's authMethods
	needAuth    bool             // session/new fails with auth_required until authenticate succeeds
	noInfo      bool             // no agentInfo in the initialize result
	// session/load fails with auth_required until authenticate is called
	// again after the first session/load.
	loadNeedsAuth bool
	authed        atomic.Bool
	loadAuthed    atomic.Bool

	nprompt atomic.Int32
	texts   chan string // first text block of each session/prompt, if set
	mu      sync.Mutex
	byID    map[string]json.RawMessage // permission/fs responses by request id

	resp   chan map[string]json.RawMessage // responses to agent requests
	got    chan json.RawMessage            // permission/fs response payloads seen
	cancel chan struct{}                   // closed on session/cancel
	once   sync.Once
}

// startAgent wires a chat to a fake agent and returns the Conn.
func startAgent(t *testing.T, a *fakeAgent, h acpclient.Handler) *acpclient.Conn {
	t.Helper()
	cr, aw := io.Pipe() // agent -> client
	ar, cw := io.Pipe() // client -> agent
	a.w = aw
	a.resp = make(chan map[string]json.RawMessage, 8)
	a.got = make(chan json.RawMessage, 16)
	a.cancel = make(chan struct{})
	if a.chunks == nil {
		a.chunks = []string{"Hi", " there"}
	}
	go a.serve(ar)
	conn := acpclient.New(cr, cw, h)
	t.Cleanup(func() { conn.Close(); aw.Close(); ar.Close() })
	return conn
}

func (a *fakeAgent) send(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		a.t.Errorf("marshal: %v", err)
		return
	}
	a.wmu.Lock()
	defer a.wmu.Unlock()
	_, _ = a.w.Write(append(b, '\n'))
}

const jsonrpcVersion = "2.0"

// fail answers request id with a JSON-RPC error.
func (a *fakeAgent) fail(id json.RawMessage, code int, msg string) {
	a.send(struct {
		JSONRPC string              `json:"jsonrpc"`
		ID      json.RawMessage     `json:"id"`
		Error   *acpclient.RPCError `json:"error"`
	}{jsonrpcVersion, id, &acpclient.RPCError{Code: code, Message: msg}})
}

func (a *fakeAgent) reply(id json.RawMessage, result any) {
	a.send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (a *fakeAgent) update(u map[string]any) {
	a.send(map[string]any{"jsonrpc": "2.0", "method": "session/update",
		"params": map[string]any{"sessionId": "s1", "update": u}})
}

func (a *fakeAgent) serve(r io.Reader) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		var m map[string]json.RawMessage
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		var method string
		_ = json.Unmarshal(m["method"], &method)
		if a.calls != nil && method != "" && len(m["id"]) > 0 {
			a.calls <- agentCall{method, m["params"]}
		}
		switch method {
		case "initialize":
			res := map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"loadSession": true},
				"agentInfo": map[string]any{"name": "fake-agent", "version": "1.2"}}
			if a.noInfo {
				delete(res, "agentInfo")
			}
			if a.authMethods != nil {
				res["authMethods"] = a.authMethods
			}
			a.reply(m["id"], res)
		case methodAuthenticate:
			var p struct {
				MethodID string `json:"methodId"`
			}
			if err := json.Unmarshal(m["params"], &p); err != nil {
				a.t.Errorf("authenticate params: %v", err)
			}
			if p.MethodID != fakeKeyMethod && p.MethodID != fakeLoginMethod {
				a.fail(m["id"], -32602, "unknown auth method")
				continue
			}
			a.authed.Store(true)
			// Agents may answer with credentials in _meta; they must not be mirrored.
			a.reply(m["id"], map[string]any{"_meta": map[string]any{"token": "SECRET-AUTH-TOKEN"}})
		case "session/new":
			if a.newErr || (a.needAuth && !a.authed.Load()) {
				a.fail(m["id"], codeAuthRequired, "Authentication required")
				continue
			}
			res := map[string]any{"sessionId": "s1",
				"modes": map[string]any{"currentModeId": "default", "availableModes": []any{map[string]any{"id": "default", "name": "Default"}}}}
			switch {
			case a.configOpts != nil:
				res["configOptions"] = a.configOpts
			case !a.noConfig:
				res["configOptions"] = fakeConfig("high")
			}
			a.reply(m["id"], res)
		case "session/list":
			title := a.listTitle
			if title == "" {
				title = "Old chat"
			}
			a.reply(m["id"], map[string]any{"sessions": []any{
				map[string]any{"sessionId": "old1", "cwd": "/work/old", "title": title, "updatedAt": "2026-10-06T10:00:00Z"}}})
		case "session/load":
			if a.loadNeedsAuth && !a.loadAuthed.Load() {
				a.authed.Store(false)
				a.loadAuthed.Store(true) // the next authenticate is for it
				a.fail(m["id"], codeAuthRequired, "Authentication required")
				continue
			}
			if a.loadNeedsAuth && !a.authed.Load() {
				a.t.Error("session/load retried without authenticating")
			}
			// History first, then the answer, as ACP's session/load says.
			var p struct {
				SessionID string `json:"sessionId"`
			}
			_ = json.Unmarshal(m["params"], &p)
			for _, u := range []map[string]any{
				{"sessionUpdate": "user_message_chunk", "content": map[string]any{"type": "text", "text": "earlier question"}},
				{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "earlier answer"}},
			} {
				a.send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": p.SessionID, "update": u}})
			}
			a.reply(m["id"], map[string]any{"configOptions": fakeConfig("high")})
		case "session/resume":
			a.reply(m["id"], map[string]any{"configOptions": fakeConfig("high")})
		case "session/set_config_option":
			if a.configOpts != nil {
				a.reply(m["id"], map[string]any{"configOptions": a.configOpts})
				continue
			}
			var p struct {
				ConfigID string `json:"configId"`
				Value    string `json:"value"`
			}
			_ = json.Unmarshal(m["params"], &p)
			if p.ConfigID == "mode" { // like Claude's adapter: confirm with an update first
				a.update(map[string]any{"sessionUpdate": "current_mode_update", "currentModeId": p.Value})
			}
			a.reply(m["id"], map[string]any{"configOptions": fakeConfig(p.Value)})
		case "session/set_mode", "session/set_model":
			a.reply(m["id"], map[string]any{})
		case "session/prompt":
			if a.texts != nil {
				var p struct {
					Prompt []struct {
						Text string `json:"text"`
					} `json:"prompt"`
				}
				_ = json.Unmarshal(m["params"], &p)
				if len(p.Prompt) > 0 {
					a.texts <- p.Prompt[0].Text
				}
			}
			go a.prompt(m["id"])
		case "session/cancel":
			a.once.Do(func() { close(a.cancel) })
		case "":
			a.resp <- m
		}
	}
}

// awaitAny waits for one client response to an agent request, records it by
// id, and returns its result (or error) payload.
func (a *fakeAgent) awaitAny() json.RawMessage {
	select {
	case m := <-a.resp:
		var id string
		_ = json.Unmarshal(m["id"], &id)
		payload, ok := m["error"]
		if !ok {
			payload = m["result"]
		}
		a.mu.Lock()
		if a.byID == nil {
			a.byID = map[string]json.RawMessage{}
		}
		a.byID[id] = payload
		a.mu.Unlock()
		a.got <- payload
		return payload
	case <-time.After(waitLimit):
		a.t.Error("fake agent: timed out waiting for client response")
		return nil
	}
}

func (a *fakeAgent) prompt(id json.RawMessage) {
	if a.dieOnPrompt {
		a.update(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "about to crash"}})
		a.w.(io.Closer).Close()
		return
	}
	if a.extNotify {
		a.send(map[string]any{"jsonrpc": "2.0", "method": "_claude/thinking_budget", "params": map[string]any{"sessionId": "s1", "budget": 42}})
	}
	for _, c := range a.chunks {
		a.update(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": c}})
	}
	tool := map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Read file", "status": "pending"}
	if a.realShapes {
		tool["content"] = []any{}
		tool["locations"] = []any{}
		tool["rawInput"] = map[string]any{}
		tool["kind"] = "edit"
	}
	if a.toolMeta {
		tool["_meta"] = map[string]any{"claudeCode": map[string]any{"toolName": "Read"}}
	} else {
		tool["name"] = "read_file"
	}
	a.update(tool)
	done := map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "t1", "status": "completed"}
	if a.realShapes {
		done["content"] = []any{map[string]any{"type": "diff", "path": "/x", "oldText": nil, "newText": "hi"}}
	}
	a.update(done)
	for _, u := range a.extra {
		a.update(u)
	}
	stop := "end_turn"
	n := int(a.nprompt.Add(1))
	if n == 1 && a.hold != nil {
		select {
		case <-a.hold:
		case <-time.After(waitLimit):
			a.t.Error("fake agent: hold timed out")
		}
	}
	if a.promptErr {
		a.fail(id, -32000, "boom")
		return
	}
	from := a.permFrom
	if from == 0 {
		from = 1
	}
	if a.permission && n >= from {
		count := a.permCount
		if count == 0 {
			count = 1
		}
		opts := []map[string]any{
			{"optionId": "rej", "name": "Reject", "kind": "reject_once"},
			{"optionId": "always", "name": "Always", "kind": "allow_always"},
			{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
		}
		if a.noReject {
			opts = opts[1:]
		}
		for i := 0; i < count; i++ {
			a.send(map[string]any{"jsonrpc": "2.0", "id": fmt.Sprintf("perm%d", i+1), "method": "session/request_permission",
				"params": map[string]any{
					"sessionId": "s1",
					"toolCall":  map[string]any{"toolCallId": fmt.Sprintf("t%d", i+2), "title": "Run " + string(rune('A'+i))},
					"options":   opts,
				}})
		}
		for i := 0; i < count; i++ {
			if strings.Contains(string(a.awaitAny()), `"cancelled"`) {
				stop = "cancelled"
			}
		}
	}
	if a.fsRead {
		a.send(map[string]any{"jsonrpc": "2.0", "id": "fs1", "method": "fs/read_text_file",
			"params": map[string]any{"sessionId": "s1", "path": "/x"}})
		a.awaitAny()
	}
	a.reply(id, map[string]any{"stopReason": stop})
}

// run drives a chat against a fake agent with the given input.
func run(t *testing.T, a *fakeAgent, o Options) (*Chat, *safeBuf, error) {
	t.Helper()
	a.t = t
	out := &safeBuf{}
	o.Out = out
	if o.Handle == "" {
		o.Handle = "tester"
	}
	chat := New(o)
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	err := chat.Run(ctx, conn)
	return chat, out, err
}

func newDebug(t *testing.T) (*acpdebug.Server, *httptest.Server) {
	t.Helper()
	srv, ts, _ := newDebugLog(t)
	return srv, ts
}

// newDebugLog is newDebug that also returns the server's pretty log.
func newDebugLog(t *testing.T) (*acpdebug.Server, *httptest.Server, *safeBuf) {
	t.Helper()
	log := &safeBuf{}
	srv := acpdebug.New(acpdebug.Options{Out: log})
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())
	// Like acp-debug-server: HTTP/1.1 and HTTP/2 over plain http (h2c).
	ts := httptest.NewUnstartedServer(mux)
	ts.Config.Protocols = new(http.Protocols)
	ts.Config.Protocols.SetHTTP1(true)
	ts.Config.Protocols.SetUnencryptedHTTP2(true)
	ts.Start()
	t.Cleanup(func() { srv.Close(); ts.Close() })
	return srv, ts, log
}

type debugSession struct {
	SessionID string `json:"sessionId"`
	Status    string `json:"status"`
	Owner     struct {
		Label string `json:"label"`
	} `json:"owner"`
	Updates map[string]int `json:"updates"`
	Turns   []struct {
		StopReason string `json:"stopReason"`
	} `json:"turns"`
	ToolNames map[string]int `json:"toolNames"`
}

func sessions(t *testing.T, ts *httptest.Server) []debugSession {
	t.Helper()
	resp, err := http.Get(ts.URL + "/debug/sessions")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var ss []debugSession
	if err := json.NewDecoder(resp.Body).Decode(&ss); err != nil {
		t.Fatal(err)
	}
	return ss
}

func TestChatRendersStreamedReply(t *testing.T) {
	_, out, err := run(t, &fakeAgent{}, Options{In: strings.NewReader("hello\n/quit\n")})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	s := out.String()
	for _, want := range []string{"you: ", "agent: Hi there", "⚙ Read file completed", "◆ end_turn — waiting for input"} {
		if !strings.Contains(s, want) {
			t.Errorf("output missing %q:\n%s", want, s)
		}
	}
	if !strings.Contains(s, "agent: Hi there\n  ⚙ Read file [pending]\n") {
		t.Errorf("tool line should start on a fresh line:\n%s", s)
	}
}

func TestChatMirrorsToDebugServer(t *testing.T) {
	_, ts := newDebug(t)
	chat, _, err := run(t, &fakeAgent{toolMeta: true}, Options{In: strings.NewReader("hello\n/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	ss := sessions(t, ts)
	if len(ss) != 1 || ss[0].SessionID != "s1" {
		t.Fatalf("sessions = %+v", ss)
	}
	s := ss[0]
	if s.Owner.Label != "@tester (iss=acp-chat)" {
		t.Errorf("owner label = %q", s.Owner.Label)
	}
	if s.Updates["user_message_chunk"] != 1 || s.Updates["agent_message_chunk"] != 2 {
		t.Errorf("updates = %v", s.Updates)
	}
	if len(s.Turns) != 1 || s.Turns[0].StopReason != "end_turn" {
		t.Errorf("turns = %+v", s.Turns)
	}
	if s.ToolNames["Read"] != 1 {
		t.Errorf("toolNames = %v", s.ToolNames)
	}
	if s.Status != "idle" {
		t.Errorf("status = %q, want idle", s.Status)
	}
	if err := chat.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := sessions(t, ts)[0].Status; got != "ended" {
		t.Errorf("status after Close = %q, want ended", got)
	}
}

func TestMirrorKeepsUpdateOrder(t *testing.T) {
	_, ts := newDebug(t)
	var chunks []string
	for i := 0; i < 50; i++ {
		chunks = append(chunks, fmt.Sprintf("<%02d>", i))
	}
	if _, _, err := run(t, &fakeAgent{chunks: chunks}, Options{In: strings.NewReader("go\n/quit\n"), Server: ts.URL + "/acp"}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	post := func(connID, body string) *http.Response {
		req, _ := http.NewRequest("POST", ts.URL+"/acp", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if connID != "" {
			req.Header.Set("Acp-Connection-Id", connID)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	r := post("", `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`)
	connID := r.Header.Get("Acp-Connection-Id")
	r.Body.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/acp", nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Acp-Connection-Id", connID)
	sse, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer sse.Body.Close()
	post(connID, `{"jsonrpc":"2.0","id":1,"method":"session/load","params":{"sessionId":"s1","cwd":"/","mcpServers":[]}}`).Body.Close()

	var seen []string
	sc := bufio.NewScanner(sse.Body)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var m struct {
			ID     *int `json:"id"`
			Params struct {
				Update struct {
					Kind    string `json:"sessionUpdate"`
					Content struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"update"`
			} `json:"params"`
		}
		if json.Unmarshal([]byte(data), &m) != nil {
			continue
		}
		if m.ID != nil && *m.ID == 1 {
			break
		}
		if m.Params.Update.Kind == "agent_message_chunk" {
			seen = append(seen, m.Params.Update.Content.Text)
		}
	}
	if strings.Join(seen, "") != strings.Join(chunks, "") {
		t.Errorf("replayed chunks out of order or missing: %v", seen)
	}
}

func TestPermissionAutoApprove(t *testing.T) {
	a := &fakeAgent{permission: true}
	_, out, err := run(t, a, Options{In: strings.NewReader("go\n/quit\n")})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(<-a.got); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("response = %s", got)
	}
	if !strings.Contains(out.String(), `? permission for "Run A" → auto-approved (Allow)`) {
		t.Errorf("output:\n%s", out.String())
	}
}

func TestPermissionAsk(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"y", `{"outcome":{"optionId":"allow","outcome":"selected"}}`},
		{"n", `{"outcome":{"optionId":"rej","outcome":"selected"}}`},
	} {
		t.Run(tc.in, func(t *testing.T) {
			a := &fakeAgent{permission: true}
			if _, err := askRun(t, a, Options{}, tc.in); err != nil {
				t.Fatal(err)
			}
			if got := string(<-a.got); got != tc.want {
				t.Errorf("response = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestCancelAnswersPendingPermission(t *testing.T) {
	a := &fakeAgent{permission: true}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Ask: true})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()

	if _, err := io.WriteString(inW, "go\n"); err != nil {
		t.Fatal(err)
	}
	waitCh(t, out.waitFor("allow? [y/n]"))
	chat.Cancel()
	waitCh(t, a.cancel)
	select {
	case got := <-a.got:
		if string(got) != `{"outcome":{"outcome":"cancelled"}}` {
			t.Errorf("response = %s", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("no permission response")
	}
	waitCh(t, out.waitFor("◆ cancelled"))
	inW.Close()
	if err := <-done; err != nil {
		t.Errorf("Run: %v", err)
	}
}

func waitCh[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(waitLimit):
		t.Fatal("timed out")
	}
}

func TestMirrorDownDoesNotStopChat(t *testing.T) {
	ts := httptest.NewServer(http.NotFoundHandler())
	url := ts.URL + "/acp"
	ts.Close() // port now refuses connections
	chat, out, err := run(t, &fakeAgent{}, Options{In: strings.NewReader("hello\n/quit\n"), Server: url})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := strings.Count(out.String(), "[mirror]"); n != 1 {
		t.Errorf("mirror warnings = %d, want 1:\n%s", n, out.String())
	}
	if !strings.Contains(out.String(), "agent: Hi there") {
		t.Errorf("chat did not render reply:\n%s", out.String())
	}
	if err := chat.Close(context.Background()); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestUnsupportedAgentRequest(t *testing.T) {
	a := &fakeAgent{fsRead: true}
	if _, _, err := run(t, a, Options{In: strings.NewReader("go\n/quit\n")}); err != nil {
		t.Fatal(err)
	}
	got := string(<-a.got)
	if !strings.Contains(got, "-32601") || !strings.Contains(got, "not supported by acp-chat") {
		t.Errorf("error = %s", got)
	}
}

func TestRunFailsOnAgentHandshakeError(t *testing.T) {
	out := &safeBuf{}
	chat := New(Options{In: strings.NewReader(""), Out: out})
	cr, aw := io.Pipe()
	ar, cw := io.Pipe()
	conn := acpclient.New(cr, cw, chat)
	defer conn.Close()
	aw.Close() // agent dies immediately
	ar.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	if err := chat.Run(ctx, conn); err == nil {
		t.Error("Run succeeded against a dead agent")
	}
}

// failedPromptChat runs two prompts that the agent rejects with an RPC error.
func TestFailedPromptClosesMirroredTurn(t *testing.T) {
	_, ts := newDebug(t)
	_, out, err := run(t, &fakeAgent{promptErr: true}, Options{In: strings.NewReader("a\nb\n/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	ss := sessions(t, ts)
	if len(ss) != 1 || len(ss[0].Turns) != 2 {
		t.Fatalf("sessions = %+v", ss)
	}
	for _, turn := range ss[0].Turns {
		if turn.StopReason != "error" {
			t.Errorf("stopReason = %q, want error", turn.StopReason)
		}
	}
	if ss[0].Status != "idle" {
		t.Errorf("status = %q, want idle", ss[0].Status)
	}
	if !strings.Contains(out.String(), "◆ error — waiting for input") {
		t.Errorf("output:\n%s", out.String())
	}
}

func TestConcurrentAskPermissionsAreSerialized(t *testing.T) {
	a := &fakeAgent{permission: true, permCount: 2}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Ask: true})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()

	io.WriteString(inW, "go\n")
	waitCh(t, out.waitFor("allow? [y/n]"))
	s := out.String()
	first, firstTitle, second, secondTitle := "perm1", "Run A", "perm2", "Run B"
	if strings.Contains(s, `permission for "Run B"`) && !strings.Contains(s, `permission for "Run A"`) {
		first, firstTitle, second, secondTitle = second, secondTitle, first, firstTitle
	}
	if strings.Contains(s, secondTitle) {
		t.Fatalf("second prompt shown before the first was answered:\n%s", s)
	}
	io.WriteString(inW, "y\n")
	waitCh(t, out.waitFor(secondTitle))
	io.WriteString(inW, "n\n")
	waitCh(t, out.waitFor("◆ end_turn"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_ = firstTitle
	a.mu.Lock()
	defer a.mu.Unlock()
	if got := string(a.byID[first]); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("first (%s) = %s", first, got)
	}
	if got := string(a.byID[second]); got != `{"outcome":{"optionId":"rej","outcome":"selected"}}` {
		t.Errorf("second (%s) = %s", second, got)
	}
}

func TestAskInvalidAnswerKeepsWaiting(t *testing.T) {
	a := &fakeAgent{permission: true}
	out, err := askRun(t, a, Options{}, "maybe", "y")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `  answer y or n (got "maybe")`) {
		t.Errorf("no hint:\n%s", out.String())
	}
	if got := string(<-a.got); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("response = %s", got)
	}
}

func TestAskNoRejectOptionCancels(t *testing.T) {
	a := &fakeAgent{permission: true, noReject: true}
	if _, err := askRun(t, a, Options{}, "n"); err != nil {
		t.Fatal(err)
	}
	if got := string(<-a.got); got != `{"outcome":{"outcome":"cancelled"}}` {
		t.Errorf("response = %s", got)
	}
}

func TestCancelDoesNotAffectNextTurn(t *testing.T) {
	hold := make(chan struct{})
	a := &fakeAgent{permission: true, permFrom: 2, hold: hold}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Ask: true})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()

	io.WriteString(inW, "one\n")
	waitCh(t, out.waitFor("⚙ Read file completed"))
	chat.Cancel()
	waitCh(t, a.cancel)
	close(hold)
	waitCh(t, out.waitFor("◆ end_turn"))
	io.WriteString(inW, "two\n")
	waitCh(t, out.waitFor("allow? [y/n]"))
	io.WriteString(inW, "y\n")
	select {
	case got := <-a.got:
		if string(got) != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
			t.Errorf("turn-2 permission = %s", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("no permission response")
	}
	inW.Close()
	if err := <-done; err != nil {
		t.Errorf("Run: %v", err)
	}
}

func TestContextCancelMidTurnMirrorsCancelledTurn(t *testing.T) {
	_, ts := newDebug(t)
	hold := make(chan struct{})
	a := &fakeAgent{hold: hold}
	a.t = t
	out := &safeBuf{}
	chat := New(Options{In: strings.NewReader("go\n"), Out: out, Handle: "tester", Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("⚙ Read file completed"))
	cancel()
	if err := <-done; err == nil {
		t.Error("Run returned nil after ctx cancel")
	}
	waitCh(t, a.cancel)
	close(hold)
	ss := sessions(t, ts)
	if len(ss) != 1 || len(ss[0].Turns) != 1 || ss[0].Turns[0].StopReason != "cancelled" {
		t.Errorf("sessions = %+v", ss)
	}
}

// claude-agent-acp sends tool calls whose content is an array (and other
// shapes the renderer doesn't model). They must still render, and every
// update must reach the debug server even if the renderer can't parse it.
func TestRealToolCallShapesRenderAndMirror(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{chunks: []string{"ok"}, realShapes: true,
		extra: []map[string]any{{"sessionUpdate": "agent_message_chunk", "content": 5}}}
	chat, out, err := run(t, a, Options{In: strings.NewReader("go\n/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"⚙ Read file [pending]", "⚙ Read file completed"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("output missing %q:\n%s", want, out.String())
		}
	}
	ss := sessions(t, ts)
	if len(ss) != 1 || ss[0].Updates["tool_call"] != 1 || ss[0].Updates["tool_call_update"] != 1 || ss[0].Updates["agent_message_chunk"] != 2 {
		t.Fatalf("mirrored updates = %+v", ss)
	}
	_ = chat.Close(context.Background())
}

// replayUpdates loads sid on a fresh debug connection and returns the
// replayed session updates in order.
func replayUpdates(t *testing.T, ts *httptest.Server, sid string) []json.RawMessage {
	t.Helper()
	post := func(connID, body string) *http.Response {
		req, _ := http.NewRequest("POST", ts.URL+"/acp", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if connID != "" {
			req.Header.Set("Acp-Connection-Id", connID)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	r := post("", `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`)
	connID := r.Header.Get("Acp-Connection-Id")
	r.Body.Close()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/acp", nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Acp-Connection-Id", connID)
	sse, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer sse.Body.Close()
	post(connID, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"session/load","params":{"sessionId":%q,"cwd":"/","mcpServers":[]}}`, sid)).Body.Close()

	var got []json.RawMessage
	sc := bufio.NewScanner(sse.Body)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var m struct {
			ID     *int `json:"id"`
			Params struct {
				Update json.RawMessage `json:"update"`
			} `json:"params"`
		}
		if json.Unmarshal([]byte(data), &m) != nil {
			continue
		}
		if m.ID != nil && *m.ID == 1 {
			break
		}
		if m.Params.Update != nil {
			got = append(got, m.Params.Update)
		}
	}
	return got
}

// replayKinds is replayUpdates as kinds, with ":turnEnd=<stopReason>" added
// to turn-end events.
func replayKinds(t *testing.T, ts *httptest.Server, sid string) []string {
	t.Helper()
	var got []string
	for _, raw := range replayUpdates(t, ts, sid) {
		var u struct {
			Kind string `json:"sessionUpdate"`
			Meta struct {
				Entire struct {
					TurnEnd *struct {
						StopReason string `json:"stopReason"`
					} `json:"turnEnd"`
				} `json:"entire"`
			} `json:"_meta"`
		}
		_ = json.Unmarshal(raw, &u)
		k := u.Kind
		if te := u.Meta.Entire.TurnEnd; te != nil {
			k += ":turnEnd=" + te.StopReason
		}
		if k != "" {
			got = append(got, k)
		}
	}
	return got
}

// entireEvents returns the replayed _meta.entire events named name, in order.
func entireEvents(t *testing.T, ts *httptest.Server, sid, name string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, raw := range replayUpdates(t, ts, sid) {
		var u struct {
			Kind string `json:"sessionUpdate"`
			Meta struct {
				Entire map[string]map[string]any `json:"entire"`
			} `json:"_meta"`
		}
		_ = json.Unmarshal(raw, &u)
		if ev, ok := u.Meta.Entire[name]; ok && u.Kind == "session_info_update" {
			out = append(out, ev)
		}
	}
	return out
}

// field walks nested JSON objects by key.
func field(v any, keys ...string) any {
	for _, k := range keys {
		m, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = m[k]
	}
	return v
}

func TestTurnEndUpdateMirrored(t *testing.T) {
	_, ts := newDebug(t)
	if _, _, err := run(t, &fakeAgent{chunks: []string{"a", "b"}}, Options{In: strings.NewReader("go\n/quit\n"), Server: ts.URL + "/acp"}); err != nil {
		t.Fatal(err)
	}
	ss := sessions(t, ts)
	if len(ss) != 1 || len(ss[0].Turns) != 1 || ss[0].Turns[0].StopReason != "end_turn" {
		t.Fatalf("sessions = %+v", ss)
	}
	got := replayKinds(t, ts, ss[0].SessionID)
	n := len(got)
	if n == 0 || got[n-1] != "session_info_update:turnEnd=end_turn" {
		t.Fatalf("replay = %v, want trailing turnEnd=end_turn", got)
	}
	seenChunk := false
	for _, k := range got[:n-1] {
		if k == "agent_message_chunk" {
			seenChunk = true
		}
	}
	if !seenChunk {
		t.Errorf("no agent chunk before turnEnd: %v", got)
	}
}

func TestFailedPromptMirrorsErrorTurnEndUpdate(t *testing.T) {
	_, ts := newDebug(t)
	if _, _, err := run(t, &fakeAgent{promptErr: true}, Options{In: strings.NewReader("a\nb\n/quit\n"), Server: ts.URL + "/acp"}); err != nil {
		t.Fatal(err)
	}
	ss := sessions(t, ts)
	if len(ss) != 1 || len(ss[0].Turns) != 2 {
		t.Fatalf("sessions = %+v", ss)
	}
	var ends int
	for _, k := range replayKinds(t, ts, ss[0].SessionID) {
		if k == "session_info_update:turnEnd=error" {
			ends++
		}
	}
	if ends != 2 {
		t.Errorf("turnEnd=error updates = %d, want 2", ends)
	}
}

func TestFailedPromptMirrorsErrorDetails(t *testing.T) {
	_, ts := newDebug(t)
	if _, _, err := run(t, &fakeAgent{promptErr: true}, Options{In: strings.NewReader("a\n/quit\n"), Server: ts.URL + "/acp"}); err != nil {
		t.Fatal(err)
	}
	ends := entireEvents(t, ts, "s1", "turnEnd")
	if len(ends) != 1 {
		t.Fatalf("turnEnd events = %v", ends)
	}
	if field(ends[0], "error", "message") != "boom" || field(ends[0], "error", "code") != float64(-32000) {
		t.Errorf("turnEnd = %v, want error boom/-32000", ends[0])
	}
}

func TestAgentInfoMirrored(t *testing.T) {
	_, ts := newDebug(t)
	_, out, err := run(t, &fakeAgent{}, Options{In: strings.NewReader("go\n/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "agent fake-agent 1.2") {
		t.Errorf("banner missing agent name:\n%s", out.String())
	}
	kinds := replayKinds(t, ts, "s1")
	if len(kinds) == 0 || kinds[0] != "session_info_update" {
		t.Fatalf("agent info should be the first update, got %v", kinds)
	}
	evs := entireEvents(t, ts, "s1", "agent")
	if len(evs) != 1 {
		t.Fatalf("agent events = %v", evs)
	}
	if field(evs[0], "initialize", "agentInfo", "name") != "fake-agent" {
		t.Errorf("initialize not mirrored: %v", evs[0])
	}
	if field(evs[0], "sessionMethod") != "session/new" || field(evs[0], "sessionParams", "cwd") == nil || field(evs[0], "sessionParams", "cwd") == "" {
		t.Errorf("session/new request not mirrored: %v", evs[0])
	}
	if field(evs[0], "session", "modes", "currentModeId") != "default" {
		t.Errorf("session/new result not mirrored: %v", evs[0])
	}
}

func TestPermissionMirrored(t *testing.T) {
	for _, tc := range []struct {
		name, in, option, by string
		ask                  bool
	}{
		{"auto", "", "allow", "auto", false},
		{"ask-yes", "y", "allow", "user", true},
		{"ask-no", "n", "rej", "user", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, ts := newDebug(t)
			a := &fakeAgent{permission: true}
			o := Options{Server: ts.URL + "/acp"}
			var err error
			if tc.ask {
				_, err = askRun(t, a, o, tc.in)
			} else {
				o.In = strings.NewReader("go\n/quit\n")
				_, _, err = run(t, a, o)
			}
			if err != nil {
				t.Fatal(err)
			}
			evs := entireEvents(t, ts, "s1", "permission")
			if len(evs) != 2 {
				t.Fatalf("permission events = %v", evs)
			}
			req, res := evs[0], evs[1]
			if req["state"] != "pending" || field(req, "toolCall", "title") != "Run A" || field(req, "toolCall", "toolCallId") != "t2" {
				t.Errorf("request event = %v", req)
			}
			if opts, _ := req["options"].([]any); len(opts) != 3 {
				t.Errorf("request options = %v", req["options"])
			}
			if res["state"] != "selected" || res["optionId"] != tc.option || res["by"] != tc.by || res["toolCallId"] != "t2" {
				t.Errorf("decision event = %v, want option %s by %s", res, tc.option, tc.by)
			}
		})
	}
}

func TestCancelMirrorsPermissionAndCancelEvents(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{permission: true}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Ask: true, Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	if _, err := io.WriteString(inW, "go\n"); err != nil {
		t.Fatal(err)
	}
	waitCh(t, out.waitFor("allow? [y/n]"))
	chat.Cancel()
	waitCh(t, out.waitFor("◆ cancelled"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if evs := entireEvents(t, ts, "s1", "cancel"); len(evs) != 1 {
		t.Errorf("cancel events = %v", evs)
	}
	evs := entireEvents(t, ts, "s1", "permission")
	if len(evs) != 2 || evs[1]["state"] != "cancelled" || evs[1]["by"] != "cancel" {
		t.Errorf("permission events = %v", evs)
	}
}

// A prompt another participant sends to the session (as the browser view
// does) is relayed by the debug server to acp-chat, run on the agent, and
// answered back to that participant.
func TestRelayedPromptRunsOnAgent(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{texts: make(chan string, 4)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))

	// Alice: a second participant on her own connection.
	post := func(connID, sess, body string) *http.Response {
		req, _ := http.NewRequest("POST", ts.URL+"/acp", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+demoToken("alice"))
		if connID != "" {
			req.Header.Set("Acp-Connection-Id", connID)
		}
		if sess != "" {
			req.Header.Set("Acp-Session-Id", sess)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	alice := post("", "", `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`).Header.Get("Acp-Connection-Id")
	sreq, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/acp", nil)
	sreq.Header.Set("Accept", "text/event-stream")
	sreq.Header.Set("Acp-Connection-Id", alice)
	sreq.Header.Set("Acp-Session-Id", "s1")
	sse, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatal(err)
	}
	defer sse.Body.Close()
	post(alice, "", `{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/","mcpServers":[]}}`)
	post(alice, "s1", `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"from alice"}]}}`)

	select {
	case got := <-a.texts:
		if got != "from alice" {
			t.Fatalf("agent got prompt %q", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("relayed prompt never reached the agent")
	}
	waitCh(t, out.waitFor("@alice (iss=acp-chat): from alice"))

	// Alice gets the agent's answer under her own id.
	sc := bufio.NewScanner(sse.Body)
	sc.Buffer(nil, 1<<20)
	answered := false
	for !answered && sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var m struct {
			ID     *int `json:"id"`
			Result struct {
				StopReason string `json:"stopReason"`
			} `json:"result"`
		}
		if json.Unmarshal([]byte(data), &m) == nil && m.ID != nil && *m.ID == 9 {
			if m.Result.StopReason != "end_turn" {
				t.Fatalf("alice's answer = %s", data)
			}
			answered = true
		}
	}
	if !answered {
		t.Fatal("alice never got an answer")
	}
	waitCh(t, out.waitFor("◆ end_turn"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	// The relayed prompt is in history once, from the server, not mirrored
	// again by acp-chat.
	n := 0
	for _, raw := range replayUpdates(t, ts, "s1") {
		if strings.Contains(string(raw), "from alice") {
			n++
		}
	}
	if n != 1 {
		t.Errorf("relayed prompt appears %d times in history, want 1", n)
	}
}

// With --ask, the agent's permission question is also offered to the
// session's other participants (the browser view); the first answer wins.
func TestPermissionAnsweredByAnotherParticipant(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{permission: true}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Ask: true, Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))

	post := func(connID, sess, body string) *http.Response {
		req, _ := http.NewRequest("POST", ts.URL+"/acp", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+demoToken("alice"))
		if connID != "" {
			req.Header.Set("Acp-Connection-Id", connID)
		}
		if sess != "" {
			req.Header.Set("Acp-Session-Id", sess)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp
	}
	alice := post("", "", `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`).Header.Get("Acp-Connection-Id")
	sreq, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/acp", nil)
	sreq.Header.Set("Accept", "text/event-stream")
	sreq.Header.Set("Acp-Connection-Id", alice)
	sreq.Header.Set("Acp-Session-Id", "s1")
	sse, err := http.DefaultClient.Do(sreq)
	if err != nil {
		t.Fatal(err)
	}
	defer sse.Body.Close()
	post(alice, "", `{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/","mcpServers":[]}}`)

	if _, err := io.WriteString(inW, "go\n"); err != nil {
		t.Fatal(err)
	}
	// Alice is offered the question and rejects it.
	sc := bufio.NewScanner(sse.Body)
	sc.Buffer(nil, 1<<20)
	var rid string
	for rid == "" && sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var m struct {
			ID     string `json:"id"`
			Method string `json:"method"`
			Params struct {
				ToolCall struct {
					Title string `json:"title"`
				} `json:"toolCall"`
			} `json:"params"`
		}
		if json.Unmarshal([]byte(data), &m) == nil && m.Method == "session/request_permission" {
			if m.Params.ToolCall.Title != "Run A" {
				t.Fatalf("offered %s", data)
			}
			rid = m.ID
		}
	}
	if rid == "" {
		t.Fatal("alice was never offered the permission request")
	}
	post(alice, "s1", fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":{"outcome":{"outcome":"selected","optionId":"rej"}}}`, rid))

	select {
	case got := <-a.got:
		if string(got) != `{"outcome":{"optionId":"rej","outcome":"selected"}}` {
			t.Errorf("agent got %s", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("agent never got the answer")
	}
	waitCh(t, out.waitFor("answered by @alice (iss=acp-chat): Reject"))
	waitCh(t, out.waitFor("◆ end_turn"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	evs := entireEvents(t, ts, "s1", "permission")
	if len(evs) != 2 || evs[1]["by"] != "@alice (iss=acp-chat)" || evs[1]["optionId"] != "rej" {
		t.Errorf("permission events = %v", evs)
	}
}

// The debug server learns the session's working directory from the
// mirrored session/new request.
func TestSessionCwdMirrored(t *testing.T) {
	_, ts := newDebug(t)
	dir := t.TempDir()
	if _, _, err := run(t, &fakeAgent{}, Options{In: strings.NewReader("/quit\n"), Server: ts.URL + "/acp", Cwd: dir}); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get(ts.URL + "/debug/sessions")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var ss []struct {
		Cwd string `json:"cwd"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&ss)
	if len(ss) != 1 || ss[0].Cwd != dir {
		t.Errorf("sessions = %+v, want cwd %s", ss, dir)
	}
}

// A failed handshake reaches the debug server (there is no session yet),
// with the agent's recent stderr.
func TestStartupFailureMirrored(t *testing.T) {
	_, ts, log := newDebugLog(t)
	stderr := &StderrTail{}
	fmt.Fprintln(stderr, "noise")
	fmt.Fprintln(stderr, "Error: not logged in")
	_, _, err := run(t, &fakeAgent{newErr: true}, Options{In: strings.NewReader(""), Server: ts.URL + "/acp", Stderr: stderr.String})
	if err == nil || !strings.Contains(err.Error(), "Authentication required") {
		t.Fatalf("Run err = %v", err)
	}
	mustLog(t, log, "agent failed at session/new: -32000 Authentication required", "Error: not logged in")
}

// An agent that dies mid-turn ends the turn with an error and reports the
// exit, so the debug server does not show the turn as still running.
func TestAgentExitMidTurnMirrored(t *testing.T) {
	_, ts, log := newDebugLog(t)
	_, _, err := run(t, &fakeAgent{dieOnPrompt: true}, Options{In: strings.NewReader("go\n"), Server: ts.URL + "/acp"})
	if err == nil {
		t.Fatal("Run should fail when the agent exits")
	}
	ends := entireEvents(t, ts, "s1", "turnEnd")
	if len(ends) != 1 || ends[0]["stopReason"] != "error" || field(ends[0], "error", "message") == nil {
		t.Errorf("turnEnd events = %v", ends)
	}
	if len(entireEvents(t, ts, "s1", "agentExit")) != 1 {
		t.Error("no agentExit event")
	}
	mustLog(t, log, "agent exited:")
}

// Agent messages other than session/update and permission requests are
// forwarded too, with acp-chat's answer to agent requests.
func TestOtherAgentMessagesMirrored(t *testing.T) {
	_, ts, log := newDebugLog(t)
	if _, _, err := run(t, &fakeAgent{extNotify: true, fsRead: true}, Options{In: strings.NewReader("go\n/quit\n"), Server: ts.URL + "/acp"}); err != nil {
		t.Fatal(err)
	}
	mustLog(t, log, "who=agent fake-agent 1.2", "agent sent _claude/thinking_budget", "agent sent fs/read_text_file, answered -32601 not supported by acp-chat")
}

func TestStderrTailKeepsTheEnd(t *testing.T) {
	var tl StderrTail
	for i := 0; i < 2000; i++ {
		fmt.Fprintf(&tl, "line %d\n", i)
	}
	got := tl.String()
	if len(got) > stderrTailSize || !strings.HasSuffix(got, "line 1999\n") || strings.Contains(got, "line 1\n") {
		t.Errorf("tail = %d bytes, ends %q", len(got), got[len(got)-20:])
	}
}

// Output that fits exactly was not cut, so its first line is kept.
func TestStderrTailExactSizeKeepsFirstLine(t *testing.T) {
	var tl StderrTail
	first := "first line\n"
	fmt.Fprint(&tl, first+strings.Repeat("x", stderrTailSize-len(first)-1)+"\n")
	if got := tl.String(); !strings.HasPrefix(got, first) || len(got) != stderrTailSize {
		t.Errorf("tail = %d bytes starting %q", len(got), got[:min(len(got), 20)])
	}
	fmt.Fprint(&tl, "more\n") // now cut: the partial first line goes
	if got := tl.String(); !strings.HasPrefix(got, "xxx") || !strings.HasSuffix(got, "x\nmore\n") {
		t.Errorf("cut tail = %d bytes starting %q", len(got), got[:min(len(got), 20)])
	}
}

// mustLog waits for the debug server's log to contain every string.
func mustLog(t *testing.T, log *safeBuf, want ...string) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		missing := ""
		for _, w := range want {
			if !strings.Contains(log.String(), w) {
				missing = w
				break
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("debug log missing %q:\n%s", missing, log.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// collect drains the calls a fake agent received so far.
func collect(ch chan agentCall) []agentCall {
	var out []agentCall
	for {
		select {
		case c := <-ch:
			out = append(out, c)
		default:
			return out
		}
	}
}

func callFor(t *testing.T, calls []agentCall, method string) agentCall {
	t.Helper()
	for _, c := range calls {
		if c.Method == method {
			return c
		}
	}
	t.Fatalf("agent never got %s; got %v", method, calls)
	return agentCall{}
}

// --load replays the session's history through the agent; the replay is
// marked, so the debug server does not count it as new turns.
func TestLoadReplaysHistory(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{calls: make(chan agentCall, 64)}
	_, out, err := run(t, a, Options{In: strings.NewReader("/quit\n"), Server: ts.URL + "/acp", Load: "old1"})
	if err != nil {
		t.Fatal(err)
	}
	c := callFor(t, collect(a.calls), "session/load")
	if !strings.Contains(string(c.Params), `"sessionId":"old1"`) {
		t.Errorf("load params = %s", c.Params)
	}
	for _, w := range []string{"loading session old1", "agent: earlier answer", "end of history"} {
		if !strings.Contains(out.String(), w) {
			t.Errorf("output missing %q:\n%s", w, out.String())
		}
	}
	kinds := replayKinds(t, ts, "old1")
	if strings.Join(kinds, ",") != "session_info_update,user_message_chunk,agent_message_chunk,session_info_update,session_info_update" {
		t.Errorf("history = %v (want replay start, the two messages, replay end, agent info)", kinds)
	}
	if evs := entireEvents(t, ts, "old1", "replay"); len(evs) != 2 || evs[0]["state"] != "start" || evs[1]["state"] != "end" {
		t.Errorf("replay events = %v", evs)
	}
	for _, s := range sessions(t, ts) {
		if s.SessionID == "old1" && len(s.Turns) != 0 {
			t.Errorf("replayed history counted as turns: %+v", s.Turns)
		}
	}
}

// --resume reattaches to the session without replay; prompts go to it.
func TestResumeFlag(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64)}
	_, out, err := run(t, a, Options{In: strings.NewReader("hi\n/quit\n"), Resume: "old1"})
	if err != nil {
		t.Fatal(err)
	}
	calls := collect(a.calls)
	callFor(t, calls, "session/resume")
	if p := callFor(t, calls, "session/prompt"); !strings.Contains(string(p.Params), `"sessionId":"old1"`) {
		t.Errorf("prompt went to %s", p.Params)
	}
	if !strings.Contains(out.String(), "resumed session old1") {
		t.Errorf("output:\n%s", out.String())
	}
}

// /sessions lists the agent's sessions; /resume switches to one mid-chat.
func TestSessionsCommandAndSwitch(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{calls: make(chan agentCall, 64)}
	_, out, err := run(t, a, Options{In: strings.NewReader("/sessions\n/resume old1\nhi\n/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "old1") || !strings.Contains(out.String(), "Old chat") {
		t.Errorf("session list missing:\n%s", out.String())
	}
	calls := collect(a.calls)
	callFor(t, calls, "session/list")
	if p := callFor(t, calls, "session/prompt"); !strings.Contains(string(p.Params), `"sessionId":"old1"`) {
		t.Errorf("prompt after /resume went to %s", p.Params)
	}
	// The resume used the listed session's cwd, and the debug server saw
	// the list request.
	if r := callFor(t, calls, "session/resume"); !strings.Contains(string(r.Params), `"cwd":"/work/old"`) {
		t.Errorf("resume params = %s", r.Params)
	}
	if evs := entireEvents(t, ts, "s1", "clientRequest"); len(evs) == 0 || evs[0]["method"] != "session/list" {
		t.Errorf("clientRequest events = %v", evs)
	}
}

// /config shows settings; /effort and friends change them through the
// agent, checking values against its choices.
func TestConfigCommands(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{calls: make(chan agentCall, 64)}
	_, out, err := run(t, a, Options{In: strings.NewReader("/config\n/effort low\n/effort bogus\n/config\n/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	o := out.String()
	for _, w := range []string{"effort = high (low, high)", "effort → low", `unknown effort "bogus" (choices: low, high)`, "effort = low (low, high)"} {
		if !strings.Contains(o, w) {
			t.Errorf("output missing %q:\n%s", w, o)
		}
	}
	sets := 0
	for _, c := range collect(a.calls) {
		if c.Method == "session/set_config_option" {
			sets++
			if !strings.Contains(string(c.Params), `"configId":"effort"`) || !strings.Contains(string(c.Params), `"value":"low"`) {
				t.Errorf("set params = %s", c.Params)
			}
		}
	}
	if sets != 1 {
		t.Errorf("set_config_option calls = %d, want 1 (bogus is rejected locally)", sets)
	}
	evs := entireEvents(t, ts, "s1", "clientRequest")
	if len(evs) != 1 || evs[0]["method"] != "session/set_config_option" {
		t.Errorf("clientRequest events = %v", evs)
	}
}

// Select options may come in groups; boolean options are set with a
// boolean value, as ACP's SetSessionConfigOptionRequest says.
func TestGroupedAndBooleanConfigOptions(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64), configOpts: []any{
		map[string]any{"id": "model", "name": "Model", "type": "select", "currentValue": "opus", "options": []any{
			map[string]any{"group": "anthropic", "name": "Anthropic", "options": []any{
				map[string]any{"value": "opus", "name": "Opus"}, map[string]any{"value": "sonnet", "name": "Sonnet"}}},
			map[string]any{"group": "other", "name": "Other", "options": []any{map[string]any{"value": "local", "name": "Local"}}},
		}},
		map[string]any{"id": "fast", "name": "Fast", "type": "boolean", "currentValue": false},
	}}
	_, out, err := run(t, a, Options{In: strings.NewReader("/config\n/model local\n/model bogus\n/fast on\n/fast maybe\n/set fast false\n/quit\n")})
	if err != nil {
		t.Fatal(err)
	}
	o := out.String()
	for _, w := range []string{"model = opus (opus, sonnet, local)", "fast = false (on, off)", "model → local", `unknown model "bogus"`, "fast → on", `fast is on or off (got "maybe")`, "fast → false"} {
		if !strings.Contains(o, w) {
			t.Errorf("output missing %q:\n%s", w, o)
		}
	}
	var sets []string
	for _, c := range collect(a.calls) {
		if c.Method == "session/set_config_option" {
			sets = append(sets, string(c.Params))
		}
	}
	want := []string{
		`{"configId":"model","sessionId":"s1","value":"local"}`,
		`{"configId":"fast","sessionId":"s1","type":"boolean","value":true}`,
		`{"configId":"fast","sessionId":"s1","type":"boolean","value":false}`,
	}
	if strings.Join(sets, "\n") != strings.Join(want, "\n") {
		t.Errorf("set_config_option params:\n%s\nwant:\n%s", strings.Join(sets, "\n"), strings.Join(want, "\n"))
	}
}

// Without config options, /mode falls back to session/set_mode.
func TestModeFallsBackToSetMode(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64), noConfig: true}
	_, out, err := run(t, a, Options{In: strings.NewReader("/mode plan\n/quit\n")})
	if err != nil {
		t.Fatal(err)
	}
	if c := callFor(t, collect(a.calls), "session/set_mode"); !strings.Contains(string(c.Params), `"modeId":"plan"`) {
		t.Errorf("set_mode params = %s", c.Params)
	}
	if !strings.Contains(out.String(), "mode → plan") {
		t.Errorf("output:\n%s", out.String())
	}
}

// acp-chat talks HTTP/2 to the debug server, as the RFD requires; an
// HTTP/1.1-only server still works, with a warning.
func TestMirrorUsesHTTP2AndFallsBack(t *testing.T) {
	protocols := func(ts *httptest.Server) map[string]int {
		resp, err := http.Get(ts.URL + "/debug/sessions")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var ss []struct {
			Protocols map[string]int `json:"protocols"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&ss)
		if len(ss) != 1 {
			t.Fatalf("sessions = %+v", ss)
		}
		return ss[0].Protocols
	}
	_, h2 := newDebug(t)
	_, out, err := run(t, &fakeAgent{}, Options{In: strings.NewReader("hi\n/quit\n"), Server: h2.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	if p := protocols(h2); p["HTTP/2.0"] == 0 || p["HTTP/1.1"] != 0 {
		t.Errorf("protocols = %v, want HTTP/2 only", p)
	}
	if strings.Contains(out.String(), "[mirror]") {
		t.Errorf("unexpected warning:\n%s", out.String())
	}

	srv := acpdebug.New(acpdebug.Options{Out: io.Discard})
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())
	h1 := httptest.NewServer(mux) // HTTP/1.1 only
	t.Cleanup(func() { srv.Close(); h1.Close() })
	_, out, err = run(t, &fakeAgent{}, Options{In: strings.NewReader("hi\n/quit\n"), Server: h1.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "does not speak HTTP/2; using HTTP/1.1") {
		t.Errorf("no fallback warning:\n%s", out.String())
	}
	if p := protocols(h1); p["HTTP/1.1"] == 0 {
		t.Errorf("protocols = %v, want HTTP/1.1", p)
	}
}

// The agent confirming a mode the user just chose is not reported as the
// agent's own change.
func TestModeConfirmationIsNotTheAgents(t *testing.T) {
	_, out, err := run(t, &fakeAgent{}, Options{In: strings.NewReader("/mode plan\n/quit\n")})
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(out.String(), "mode → plan"); n != 1 || strings.Contains(out.String(), "by the agent") {
		t.Errorf("output (%d mode lines):\n%s", n, out.String())
	}
}

// The fake agent's auth methods: a browser login and an env_var one.
const (
	fakeLoginMethod = "login"
	fakeKeyMethod   = "key"
)

// typeIn writes s to the chat's input, failing the test if it cannot.
func typeIn(t *testing.T, w io.Writer, s string) {
	t.Helper()
	if _, err := io.WriteString(w, s); err != nil {
		t.Fatal(err)
	}
}

// fakeAuthMethods are the fake agent's auth methods, shaped like real
// agents' (Droid's plain ones, Codex's env_var one).
func fakeAuthMethods() []any {
	return []any{
		map[string]any{"id": fakeLoginMethod, "name": "Login", "description": "Log in in your browser."},
		map[string]any{"id": fakeKeyMethod, "name": "API key", "description": "Use FAKE_KEY.", "type": "env_var",
			"vars": []any{map[string]any{"name": "ACP_CHAT_TEST_UNSET_KEY"}}},
	}
}

// An agent that answers session/new with auth_required gets a login: at a
// terminal acp-chat lists its auth methods, the user picks one, and the
// session opens on the retry. A line typed while the agent started is not
// the answer but a prompt for later. The debug server learns the method,
// never the agent's answer.
func TestAuthRequiredAsksAndRetries(t *testing.T) {
	_, ts, log := newDebugLog(t)
	a := &fakeAgent{t: t, calls: make(chan agentCall, 64), authMethods: fakeAuthMethods(), needAuth: true, texts: make(chan string, 4)}
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Server: ts.URL + "/acp", Interactive: true})
	typeIn(t, inW, "early\n") // typed before acp-chat asks anything
	waitRead(t, chat, 1)
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("log in with [1-2"))
	typeIn(t, inW, "x\n2\n")
	waitCh(t, out.waitFor("◆ end_turn"))
	typeIn(t, inW, "/quit\n")
	if err := <-done; err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	o := out.String()
	for _, w := range []string{"the agent needs a login", "1. Login (login)", "2. API key (key)",
		"needs ACP_CHAT_TEST_UNSET_KEY set", `pick a number from 1 to 2 or a method id (got "x")`, "logged in", "agent: Hi there"} {
		if !strings.Contains(o, w) {
			t.Errorf("output missing %q:\n%s", w, o)
		}
	}
	if got := <-a.texts; got != "early" {
		t.Errorf("first prompt = %q, want the typed-ahead line", got)
	}
	var methods []string
	for _, c := range collect(a.calls) {
		methods = append(methods, c.Method)
		if c.Method == methodAuthenticate && !strings.Contains(string(c.Params), `"methodId":"key"`) {
			t.Errorf("authenticate params = %s", c.Params)
		}
	}
	if got := strings.Join(methods, " "); !strings.HasPrefix(got, "initialize session/new authenticate session/new session/prompt") {
		t.Errorf("agent calls = %s", got)
	}
	evs := entireEvents(t, ts, "s1", "agent")
	if len(evs) != 1 || field(evs[0], methodAuthenticate, "params", "methodId") != fakeKeyMethod {
		t.Errorf("agent events = %v", evs)
	}
	mustLog(t, log, "logged in with key")
	for _, u := range replayUpdates(t, ts, "s1") {
		if strings.Contains(string(u), "SECRET-AUTH-TOKEN") {
			t.Errorf("the agent's authenticate answer was mirrored: %s", u)
		}
	}
	if strings.Contains(log.String(), "SECRET-AUTH-TOKEN") {
		t.Error("the agent's authenticate answer reached the debug log")
	}
}

// A login needed for /load is done inside the replay markers: they wrap
// the history once, and no failure is mirrored for the recovered request.
func TestAuthRequiredOnLoadMidChat(t *testing.T) {
	_, ts, log := newDebugLog(t)
	a := &fakeAgent{calls: make(chan agentCall, 64), authMethods: fakeAuthMethods(), loadNeedsAuth: true}
	_, out, err := run(t, a, Options{In: strings.NewReader("/load old1\n/quit\n"), Server: ts.URL + "/acp", Auth: fakeLoginMethod})
	if err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	o := out.String()
	if strings.Count(o, "loading session old1") != 1 || strings.Count(o, "end of history") != 1 || !strings.Contains(o, "earlier answer") {
		t.Errorf("output:\n%s", o)
	}
	if evs := entireEvents(t, ts, "old1", "replay"); len(evs) != 2 {
		t.Errorf("replay events = %v, want one start and one end", evs)
	}
	if strings.Contains(log.String(), "agent failed at session/load") {
		t.Errorf("recovered session/load mirrored as a failure:\n%s", log.String())
	}
}

// --auth logs in before the first session request.
func TestAuthFlag(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64), authMethods: fakeAuthMethods(), needAuth: true}
	_, out, err := run(t, a, Options{In: strings.NewReader("/quit\n"), Auth: fakeLoginMethod})
	if err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	var methods []string
	for _, c := range collect(a.calls) {
		methods = append(methods, c.Method)
	}
	if got := strings.Join(methods, " "); got != "initialize authenticate session/new" {
		t.Errorf("agent calls = %s", got)
	}
	if strings.Contains(out.String(), "needs a login") {
		t.Errorf("asked although --auth was given:\n%s", out.String())
	}
}

// A failed login is an error (mirrored like other startup failures).
func TestAuthFlagUnknownMethod(t *testing.T) {
	_, ts, log := newDebugLog(t)
	a := &fakeAgent{authMethods: fakeAuthMethods(), needAuth: true}
	_, out, err := run(t, a, Options{In: strings.NewReader(""), Server: ts.URL + "/acp", Auth: "bogus"})
	if err == nil || !strings.Contains(err.Error(), "authenticate (bogus)") {
		t.Fatalf("Run err = %v", err)
	}
	if !strings.Contains(out.String(), `"bogus" is not one of the agent's auth methods`) {
		t.Errorf("output:\n%s", out.String())
	}
	mustLog(t, log, "agent failed at authenticate")
}

// With piped input there is no one to ask: acp-chat lists the methods,
// says to use --auth, and fails with the agent's error.
func TestAuthRequiredPipedListsMethods(t *testing.T) {
	a := &fakeAgent{authMethods: fakeAuthMethods(), needAuth: true}
	_, out, err := run(t, a, Options{In: strings.NewReader("1\nhi\n")})
	if !authRequired(err) {
		t.Fatalf("Run err = %v, want auth_required", err)
	}
	if o := out.String(); !strings.Contains(o, "1. Login (login)") || !strings.Contains(o, "pass --auth ID") {
		t.Errorf("output:\n%s", o)
	}
}

// Declining (Enter) at the question ends acp-chat with the agent's error.
func TestAuthRequiredDeclined(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64), authMethods: fakeAuthMethods(), needAuth: true}
	_, _, err := run(t, a, Options{In: strings.NewReader("\n"), Interactive: true})
	if !authRequired(err) {
		t.Fatalf("Run err = %v, want auth_required", err)
	}
	for _, c := range collect(a.calls) {
		if c.Method == methodAuthenticate {
			t.Error("authenticated although the user declined")
		}
	}
}

// Settings given at startup (--model, --set) are applied once the session
// is open; one the agent does not offer is an error.
func TestStartupSettings(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64)}
	_, out, err := run(t, a, Options{In: strings.NewReader("/config\n/quit\n"), Settings: []Setting{{"effort", "low"}, {"mode", "plan"}}})
	if err != nil {
		t.Fatal(err)
	}
	var sets []string
	for _, c := range collect(a.calls) {
		if c.Method == "session/set_config_option" {
			sets = append(sets, string(c.Params))
		}
	}
	if len(sets) != 2 || !strings.Contains(sets[0], `"configId":"effort"`) || !strings.Contains(sets[1], `"configId":"mode"`) {
		t.Errorf("set_config_option calls = %v", sets)
	}
	if !strings.Contains(out.String(), "effort → low") {
		t.Errorf("output:\n%s", out.String())
	}

	_, _, err = run(t, &fakeAgent{}, Options{In: strings.NewReader("/quit\n"), Settings: []Setting{{"model", "gpt-9"}}})
	if err == nil || !strings.Contains(err.Error(), `setting model: the agent has no "model" setting`) {
		t.Errorf("Run err = %v", err)
	}
}

// An agent without agentInfo is named by its program, in acp-chat and on
// the debug server.
func TestAgentWithoutInfoNamedByCommand(t *testing.T) {
	_, ts, log := newDebugLog(t)
	_, out, err := run(t, &fakeAgent{noInfo: true}, Options{In: strings.NewReader("hi\n/quit\n"), Server: ts.URL + "/acp", AgentCommand: "cursor-agent"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "agent cursor-agent (it sent no agentInfo)") {
		t.Errorf("output:\n%s", out.String())
	}
	mustLog(t, log, "agent (cursor-agent, no agentInfo)", "who=agent (cursor-agent)")
}

// Agents without config options change the model with session/set_model,
// as they change the mode with session/set_mode.
func TestModelFallsBackToSetModel(t *testing.T) {
	a := &fakeAgent{calls: make(chan agentCall, 64), noConfig: true}
	_, out, err := run(t, a, Options{In: strings.NewReader("/quit\n"), Settings: []Setting{{"model", "opus"}}})
	if err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	if p := callFor(t, collect(a.calls), "session/set_model"); !strings.Contains(string(p.Params), `"modelId":"opus"`) {
		t.Errorf("set_model params = %s", p.Params)
	}
	if !strings.Contains(out.String(), "model → opus") {
		t.Errorf("output:\n%s", out.String())
	}
}
