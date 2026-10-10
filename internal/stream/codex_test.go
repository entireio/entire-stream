package stream

// The Codex tree capture against a scripted daemon speaking the 0.162.0
// shapes recorded live in docs/implementation/evidence/codex-r3-0.162.0,
// and a recording ACP endpoint.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/entireio/entire-stream/internal/acpdebug"
)

const (
	statusActive = "active"
	nickAda      = "Ada"
	fakeData     = "data"
	tRoot        = "root-1"
	tChild       = "child-a"
	tNest        = "grandchild-g"
	tOther       = "unrelated-u" // loaded, same directory, another tree
)

type fakeThread struct {
	parent, nick, status string
	turns                []string // JSON turns, oldest first
}

// fakeCodex is a scripted shared daemon: thread metadata and history come
// from threads; push sends notifications to the observer's connection.
type fakeCodex struct {
	threads map[string]fakeThread
	// beforeResume is sent to the client just before answering its
	// thread/resume of that thread (an event the subscription must not own).
	beforeResume map[string]string
	failHistory  string // thread whose history read fails
	failRead     string // thread whose thread/read fails
	// unsaved counts the reads and resumes of a just-spawned thread answered
	// as Codex does before it saves the thread's rollout.
	unsaved map[string]int

	mu          sync.Mutex
	conn        *websocket.Conn
	subscribed  map[string]bool
	unsub       []string
	clientNoMtd int // client messages without a method (responses): must stay 0
}

// set changes a thread while the observer runs (Codex loading it again).
func (f *fakeCodex) set(id string, ft fakeThread) {
	f.mu.Lock()
	f.threads[id] = ft
	f.mu.Unlock()
}

func (f *fakeCodex) push(t *testing.T, msg string) {
	t.Helper()
	f.mu.Lock()
	c := f.conn
	f.mu.Unlock()
	if err := c.Write(context.Background(), websocket.MessageText, []byte(msg)); err != nil {
		t.Fatal(err)
	}
}

func (f *fakeCodex) serve(t *testing.T) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "es-c-") //nolint:usetesting // a short path for a Unix socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock) //nolint:noctx // test listener
	if err != nil {
		t.Fatal(err)
	}
	f.subscribed = map[string]bool{}
	hs := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		ctx := context.Background()
		for {
			_, b, err := c.Read(ctx)
			if err != nil {
				return
			}
			var m struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params struct {
					ThreadID string `json:"threadId"`
					Cursor   string `json:"cursor"`
					Ancestor string `json:"ancestorThreadId"`
				} `json:"params"`
			}
			if json.Unmarshal(b, &m) != nil {
				return
			}
			if m.Method == "" {
				f.mu.Lock()
				f.clientNoMtd++
				f.mu.Unlock()
				continue
			}
			if len(m.ID) == 0 {
				continue
			}
			result := `{}`
			f.mu.Lock()
			threads := make(map[string]fakeThread, len(f.threads))
			for id, ft := range f.threads {
				threads[id] = ft
			}
			f.mu.Unlock()
			th := threads[m.Params.ThreadID]
			switch m.Method {
			case "thread/loaded/list":
				var ids []string
				for id, ft := range threads {
					if ft.status != codexNotLoaded {
						ids = append(ids, id)
					}
				}
				result = string(encodeJSON(map[string]any{fakeData: ids}))
			case "thread/read":
				result = string(encodeJSON(map[string]any{"thread": map[string]any{"id": m.Params.ThreadID, "cwd": "/work/demo",
					"parentThreadId": nullable(th.parent), "agentNickname": nullable(th.nick), "status": map[string]any{"type": th.status}}}))
			case "thread/list": // ancestor index: every descendant of the root
				var data []map[string]any
				for id, ft := range threads {
					if id != tOther && ft.parent != "" && m.Params.Ancestor == tRoot {
						data = append(data, map[string]any{"id": id, "parentThreadId": ft.parent, "agentNickname": ft.nick})
					}
				}
				result = string(encodeJSON(map[string]any{fakeData: data, "nextCursor": nil}))
			case "thread/resume":
				f.mu.Lock()
				f.conn = c
				f.subscribed[m.Params.ThreadID] = true
				f.mu.Unlock()
				if pre := f.beforeResume[m.Params.ThreadID]; pre != "" {
					_ = c.Write(ctx, websocket.MessageText, []byte(pre)) //nolint:errcheck // a failed write ends the test's read loop next
				}
			case "thread/turns/list": // one turn per page
				i := 0
				fmt.Sscan(strings.TrimPrefix(m.Params.Cursor, "c"), &i) //nolint:errcheck // "" is page 0
				page := map[string]any{fakeData: []json.RawMessage{}, "nextCursor": nil}
				if i < len(th.turns) {
					page[fakeData] = []json.RawMessage{json.RawMessage(th.turns[i])}
				}
				if i+1 < len(th.turns) {
					page["nextCursor"] = fmt.Sprintf("c%d", i+1)
				}
				result = string(encodeJSON(page))
			case "thread/unsubscribe":
				f.mu.Lock()
				f.unsub = append(f.unsub, m.Params.ThreadID)
				f.mu.Unlock()
			}
			reply := `{"id":` + string(m.ID) + `,"result":` + result + `}`
			f.mu.Lock()
			if (m.Method == "thread/read" || m.Method == "thread/resume") && f.unsaved[m.Params.ThreadID] > 0 {
				f.unsaved[m.Params.ThreadID]--
				delete(f.subscribed, m.Params.ThreadID)
				reply = `{"id":` + string(m.ID) + `,"error":{"code":-32603,"message":"failed to load rollout at /x/rollout-` + m.Params.ThreadID + `.jsonl: rollout at /x/rollout-` + m.Params.ThreadID + `.jsonl is empty"}}`
			}
			f.mu.Unlock()
			if (m.Method == "thread/turns/list" && m.Params.ThreadID == f.failHistory) || (m.Method == "thread/read" && m.Params.ThreadID == f.failRead) {
				reply = `{"id":` + string(m.ID) + `,"error":{"code":-32603,"message":"rollout unreadable"}}`
			}
			if c.Write(ctx, websocket.MessageText, []byte(reply)) != nil {
				return
			}
		}
	})}
	go func() { _ = hs.Serve(ln) }() //nolint:errcheck // ends at cleanup
	t.Cleanup(func() { hs.Close() })
	bin := t.TempDir()
	script := fmt.Sprintf("#!/bin/sh\necho '{\"status\":\"running\",\"socketPath\":%q,\"appServerVersion\":\"0.162.0\"}'\n", sock)
	if err := os.WriteFile(filepath.Join(bin, "codex"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// acpRecorder is an ACP endpoint recording accepted session/update messages.
type acpRecorder struct {
	mu  sync.Mutex
	got map[string][]map[string]any
}

func (a *acpRecorder) serve(t *testing.T) string {
	t.Helper()
	a.got = map[string][]map[string]any{}
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body) //nolint:errcheck // a test body
		var m struct {
			Method string `json:"method"`
			Params struct {
				SessionID string         `json:"sessionId"`
				Update    map[string]any `json:"update"`
			} `json:"params"`
		}
		_ = json.Unmarshal(b, &m) //nolint:errcheck // checked by the method below
		if m.Method == "initialize" {
			w.Header().Set(headerConnectionID, "conn-1")
		}
		if m.Method == "session/update" {
			a.mu.Lock()
			a.got[m.Params.SessionID] = append(a.got[m.Params.SessionID], m.Params.Update)
			a.mu.Unlock()
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(hs.Close)
	return hs.URL + "/acp"
}

// Missing child content and refused delivery end the stream as incomplete;
// neither is skipped silently.
func TestCodexIncompleteIsVisible(t *testing.T) {
	tree := func() map[string]fakeThread {
		return map[string]fakeThread{
			tRoot:  {status: sessionIdle, turns: []string{turnJSON("r-t1", "completed", item("agentMessage", "r-m", `,"text":"hi"`))}},
			tChild: {parent: tRoot, status: sessionIdle, turns: []string{turnJSON("a-t1", "completed", item("agentMessage", "a-m", `,"text":"child"`))}},
		}
	}
	t.Run("child history unreadable", func(t *testing.T) {
		f := &fakeCodex{threads: tree(), failHistory: tChild}
		f.serve(t)
		acp := &acpRecorder{}
		err := Run(t.Context(), Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: acp.serve(t)}, nil)
		if err == nil || !strings.Contains(err.Error(), "incomplete") || !strings.Contains(err.Error(), tChild) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("root unreadable", func(t *testing.T) {
		f := &fakeCodex{threads: tree(), failRead: tRoot}
		f.serve(t)
		acp := &acpRecorder{}
		err := Run(t.Context(), Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: acp.serve(t)}, nil)
		if err == nil || !strings.Contains(err.Error(), "read thread "+tRoot) {
			t.Fatalf("err = %v", err)
		}
		if n := len(acp.texts(tRoot)); n != 0 {
			t.Fatalf("%d updates sent for an unreadable root", n)
		}
	})
	t.Run("server refuses updates", func(t *testing.T) {
		f := &fakeCodex{threads: tree()}
		f.serve(t)
		hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body) //nolint:errcheck // a test body
			if strings.Contains(string(b), `"initialize"`) {
				w.Header().Set(headerConnectionID, "conn-1")
				return
			}
			http.Error(w, "no", http.StatusForbidden)
		}))
		defer hs.Close()
		var st *Status
		err := Run(t.Context(), Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: hs.URL + "/acp"}, func(s *Status) { st = s })
		if err == nil || !strings.Contains(err.Error(), "upload failed") || st.Snapshot().Stream != StreamError || st.Snapshot().Failed != 1 {
			t.Fatalf("err = %v, view %+v", err, st.Snapshot())
		}
	})
}

// texts lists a session's updates as "kind:text-or-title".
func (a *acpRecorder) texts(session string) []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out []string
	for _, u := range a.got[session] {
		k, _ := u[fieldSessUpd].(string) //nolint:errcheck // test summary
		if k == "session_info_update" {
			out = append(out, "info:"+string(encodeJSON(u["_meta"])))
			continue
		}
		out = append(out, k+":"+preview(u))
	}
	return out
}

func item(typ, id string, extra string) string {
	return fmt.Sprintf(`{"type":%q,"id":%q%s}`, typ, id, extra)
}

func turnJSON(id, status string, items ...string) string {
	return fmt.Sprintf(`{"id":%q,"status":%q,"items":[%s]}`, id, status, strings.Join(items, ","))
}

func note(method, thread, params string) string {
	return fmt.Sprintf(`{"method":%q,"params":{"threadId":%q%s}}`, method, thread, params)
}

func TestCodexTreeHistoryThenLive(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{
		tRoot: {status: sessionIdle, turns: []string{
			turnJSON("r-t1", "completed",
				item("userMessage", "r-u1", `,"content":[{"type":"text","text":"spawn two"}]`),
				item("subAgentActivity", "call-a", `,"kind":"started","agentThreadId":"child-a","agentPath":"/root/a"`),
				// An agent named by a spawn item but not a child: refused.
				item("subAgentActivity", "call-x", `,"kind":"started","agentThreadId":"unrelated-u","agentPath":"/root/x"`),
				// A message to another agent is no ancestry proof.
				item("collabAgentToolCall", "call-s", `,"tool":"sendInput","status":"completed","senderThreadId":"root-1","receiverThreadIds":["unrelated-u"],"prompt":"hi","agentsStates":{}`)),
			turnJSON("r-t2", "completed", item("agentMessage", "r-m2", `,"text":"root done"`)),
		}},
		tChild: {parent: tRoot, nick: nickAda, status: statusActive, turns: []string{
			turnJSON("a-t1", "inProgress",
				item("commandExecution", "a-cmd", `,"command":"echo a","cwd":"/work/demo","status":"completed","aggregatedOutput":"a\n","exitCode":0`),
				item("subAgentActivity", "call-g", `,"kind":"started","agentThreadId":"grandchild-g","agentPath":"/root/a/g"`),
				item("commandExecution", "a-run", `,"command":"sleep 9","status":"inProgress"`)),
		}},
		tNest:  {parent: tChild, nick: "Gus", status: codexNotLoaded, turns: []string{turnJSON("g-t1", "completed", item("agentMessage", "g-m1", `,"text":"G-DONE"`))}},
		tOther: {parent: "elsewhere", status: sessionIdle},
	}, beforeResume: map[string]string{
		// Sent before the child's subscription answer: covered by history.
		tChild: note("item/completed", tChild, `,"turnId":"a-t0","item":`+item("agentMessage", "a-early", `,"text":"EARLY"`)),
	}}
	f.serve(t)
	acp := &acpRecorder{}
	server := acp.serve(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var st *Status
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: server}, func(s *Status) { st = s; close(ready) })
	}()
	<-ready
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if ok() {
				return
			}
		}
		t.Fatalf("timed out: %s; view %+v", what, st.Snapshot())
	}
	waitFor("live", func() bool { v := st.Snapshot(); return v.Stream == StreamStreaming && v.Pending == 0 })

	// Live: the child streams a message (overlapping a history item), the
	// root's turn ends, the child goes on; a server request is not answered.
	f.push(t, note("item/started", tChild, `,"turnId":"a-t1","item":`+item("agentMessage", "a-m1", `,"text":""`)))
	f.push(t, note("item/agentMessage/delta", tChild, `,"turnId":"a-t1","itemId":"a-m1","delta":"Hel"`))
	f.push(t, note("item/agentMessage/delta", tChild, `,"turnId":"a-t1","itemId":"a-m1","delta":"lo"`))
	f.push(t, note("item/completed", tChild, `,"turnId":"a-t1","item":`+item("commandExecution", "a-cmd", `,"command":"echo a","status":"completed","aggregatedOutput":"a\n","exitCode":0`)))
	f.push(t, note("turn/completed", tRoot, `,"turn":{"id":"r-t3","status":"completed"}`))
	f.push(t, `{"id":7,"method":"item/commandExecution/requestApproval","params":{"threadId":"child-a","turnId":"a-t1","itemId":"a-run"}}`)
	f.push(t, note("item/completed", tChild, `,"turnId":"a-t1","item":`+item("agentMessage", "a-m1", `,"text":"Hello world"`)))
	f.push(t, note("item/completed", tChild, `,"turnId":"a-t1","item":`+item("commandExecution", "a-run", `,"command":"sleep 9","status":"completed","aggregatedOutput":"slept","exitCode":0`)))
	f.push(t, note("turn/completed", tChild, `,"turn":{"id":"a-t1","status":"completed"}`))
	f.push(t, note("item/completed", tOther, `,"turnId":"u-t","item":`+item("agentMessage", "u-m", `,"text":"NOT OURS"`)))
	waitFor("child turn end", func() bool {
		ts := acp.texts(tChild)
		return len(ts) > 0 && strings.Contains(ts[len(ts)-1], "turnEnd")
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop: %v", err)
	}

	root, child, nest := acp.texts(tRoot), acp.texts(tChild), acp.texts(tNest)
	t.Logf("root %q\nchild %q\nnest %q", root, child, nest)
	want := map[string][]string{
		tRoot: {"user_message_chunk:spawn two", "tool_call:spawn_agent /root/a", "tool_call:spawn_agent /root/x", "tool_call:collab sendInput",
			"tool_call_update:completed", "agent_message_chunk:root done", "subagent_spawned:/root/a (Ada)"},
		tChild: {"tool_call:echo a", "tool_call_update:a\n", "tool_call:spawn_agent /root/a/g", "tool_call:sleep 9", "subagent_spawned:/root/a/g (Gus)",
			"agent_message_chunk:Hel", "agent_message_chunk:lo", "agent_message_chunk: world", "tool_call_update:slept"},
		tNest: {"agent_message_chunk:G-DONE"},
	}
	for session, items := range want {
		got := strings.Join(acp.texts(session), "\n")
		last := -1
		for _, w := range items {
			i := strings.Index(got[last+1:], w)
			if i < 0 {
				t.Errorf("%s: missing %q (in order) in:\n%s", session, w, got)
				break
			}
			last += 1 + i
		}
	}
	all := strings.Join(append(append(root, child...), nest...), "\n")
	for _, bad := range []string{"EARLY", "NOT OURS"} {
		if strings.Contains(all, bad) {
			t.Errorf("%s was sent:\n%s", bad, all)
		}
	}
	if strings.Contains(strings.Join(child, "\n"), "subagent_state_update") {
		t.Error("an unloaded child was reported ended; it may still get new work")
	}
	if n := strings.Count(strings.Join(child, "\n"), "tool_call:echo a"); n != 1 {
		t.Errorf("history item sent %d times", n)
	}
	if len(acp.texts(tOther)) != 0 {
		t.Errorf("unrelated thread streamed: %q", acp.texts(tOther))
	}
	if !strings.Contains(strings.Join(root, "\n"), `"turnEnd"`) {
		t.Error("root turn end not sent")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.subscribed[tNest] || f.subscribed[tOther] {
		t.Errorf("subscribed to a thread that is not loaded or not in the tree: %v", f.subscribed)
	}
	if strings.Join(sorted(f.unsub), ",") != strings.Join(sorted([]string{tRoot, tChild}), ",") {
		t.Errorf("unsubscribed %v, want root and child", f.unsub)
	}
	if f.clientNoMtd != 0 {
		t.Errorf("the observer answered %d server request(s)", f.clientNoMtd)
	}
}

func sorted(s []string) []string {
	out := append([]string(nil), s...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

// History must reach a viewer that opens later, through main's real server
// (a bracketed replay after the read-only marker would be dropped there).
func TestCodexHistoryReachesLateViewer(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{
		tRoot:  {status: sessionIdle, turns: []string{turnJSON("r-t1", "completed", item("agentMessage", "r-m", `,"text":"ROOT-HISTORY"`))}},
		tChild: {parent: tRoot, status: sessionIdle, turns: []string{turnJSON("a-t1", "completed", item("agentMessage", "a-m", `,"text":"CHILD-HISTORY"`))}},
	}}
	f.serve(t)
	srv := acpdebug.New(acpdebug.Options{Out: io.Discard})
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())
	hs := httptest.NewServer(mux)
	defer hs.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan *Status, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: hs.URL + "/acp"}, func(s *Status) { ready <- s })
	}()
	st := <-ready
	for deadline := time.Now().Add(5 * time.Second); st.Snapshot().Stream != StreamStreaming || st.Snapshot().Pending > 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not live: %+v", st.Snapshot())
		}
	}
	for session, want := range map[string]string{tRoot: "ROOT-HISTORY", tChild: "CHILD-HISTORY"} {
		lctx, lcancel := context.WithTimeout(ctx, 3*time.Second)
		req, err := http.NewRequestWithContext(lctx, http.MethodGet, hs.URL+"/debug/live?session="+session, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body) //nolint:errcheck // ends at the deadline
		resp.Body.Close()
		lcancel()
		if !strings.Contains(string(b), want) {
			t.Errorf("%s: history %q not replayed to a late viewer:\n%.600s", session, want, b)
		}
	}
	cancel()
	<-done
}

// A daemon that stops reading cannot keep the read loop alive after close.
func TestCodexConnCloseWithStuckDaemon(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "es-s-") //nolint:usetesting // a short path for a Unix socket
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "d.sock")
	ln, err := net.Listen("unix", sock) //nolint:noctx // test listener
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	hs := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := websocket.Accept(w, r, nil); err != nil {
			return
		}
		<-release // never reads: the close handshake cannot complete
	})}
	go func() { _ = hs.Serve(ln) }() //nolint:errcheck // ends at cleanup
	t.Cleanup(func() { close(release); hs.Close() })
	c, err := dialCodex(t.Context(), sock, nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	c.close()
	select {
	case <-c.done:
	default:
		t.Fatal("close returned with the read loop still running")
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("close took %s", took)
	}
}

// A message saved part-way into an unfinished turn's history gets only its
// remainder when it completes live: nothing lost, nothing repeated.
func TestCodexPartialHistoryTextCompletesLive(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{
		tRoot: {status: statusActive, turns: []string{turnJSON("r-t1", codexInProgress,
			item("userMessage", "r-u", `,"content":[{"type":"text","text":"go"}]`),
			item("agentMessage", "r-m", `,"text":"Hel"`))}},
	}}
	f.serve(t)
	acp := &acpRecorder{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan *Status, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: acp.serve(t)}, func(s *Status) { ready <- s })
	}()
	st := <-ready
	for deadline := time.Now().Add(5 * time.Second); st.Snapshot().Stream != StreamStreaming; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not live: %+v", st.Snapshot())
		}
	}
	f.push(t, note("item/agentMessage/delta", tRoot, `,"turnId":"r-t1","itemId":"r-m","delta":"l"`)) // no live start seen: ignored
	f.push(t, note("item/completed", tRoot, `,"turnId":"r-t1","item":`+item("agentMessage", "r-m", `,"text":"Hello"`)))
	f.push(t, note("turn/completed", tRoot, `,"turn":{"id":"r-t1","status":"completed"}`))
	for deadline := time.Now().Add(5 * time.Second); !strings.Contains(strings.Join(acp.texts(tRoot), "\n"), "turnEnd"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no turn end: %q", acp.texts(tRoot))
		}
	}
	cancel()
	<-done
	var msg []string
	for _, x := range acp.texts(tRoot) {
		if strings.HasPrefix(x, "agent_message_chunk:") {
			msg = append(msg, strings.TrimPrefix(x, "agent_message_chunk:"))
		}
	}
	if strings.Join(msg, "|") != "Hel|lo" {
		t.Fatalf("message chunks %q, want Hel then lo", msg)
	}
}

// Text from the observed session cannot send escape sequences to the
// operator's terminal, in plain output or on the status screen.
func TestSessionTextCannotEscapeTheTerminal(t *testing.T) {
	evil := "ok\x1b]0;pwned\x07\x1b[2J\x9b31m\r"
	var plain strings.Builder
	st := newStatus(providerCodex, "root-"+evil)
	PlainOutput(&plain)(st)
	st.setThread("t1", func(v *ThreadView) { v.Path, v.Phase, v.State = "/root/"+evil, "live", evil })
	st.event("SENT", "root agent_message_chunk", evil)
	var screen strings.Builder
	drawStatus(&screen, st.Snapshot(), false)
	frame := strings.TrimPrefix(screen.String(), "\x1b[H\x1b[2J") // the screen's own clear
	for name, out := range map[string]string{"plain": plain.String(), "screen": frame} {
		if strings.ContainsAny(strings.ReplaceAll(out, "\r\n", "\n"), "\u001b\u0007\u009b\r") {
			t.Errorf("%s output carries control characters: %q", name, out)
		}
		if !strings.Contains(out, "ok") {
			t.Errorf("%s output lost the text: %q", name, out)
		}
	}
}

// startRun runs the stream against the scripted daemon until it is live.
func startRun(t *testing.T, server string) (*Status, context.CancelFunc, chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan *Status, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{Ref: Ref{Provider: providerCodex, ID: tRoot}, Server: server}, func(s *Status) { ready <- s })
	}()
	st := <-ready
	waitTrue(t, "live", func() bool { return st.Snapshot().Stream == StreamStreaming && st.Snapshot().Pending == 0 })
	return st, cancel, done
}

func waitTrue(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
	}
}

func agentText(a *acpRecorder, session string) string {
	var b strings.Builder
	for _, x := range a.texts(session) {
		if s, ok := strings.CutPrefix(x, "agent_message_chunk:"); ok {
			b.WriteString(s)
		}
	}
	return b.String()
}

// SS-008: completions queued for turns already sent from history (several
// of them, before and around an unfinished turn) repeat nothing, and a
// stale completion does not overwrite the current turn's state.
func TestCodexQueuedCompletionsOfReplayedTurns(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: statusActive, turns: []string{
		turnJSON("t1", "completed", item(itemAgentMsg, "m1", `,"text":"FIRST|"`)),
		turnJSON("t2", "completed", item(itemAgentMsg, "m2", `,"text":"SECOND|"`), item("commandExecution", "c2", `,"command":"ls","status":"completed","aggregatedOutput":"x","exitCode":0`)),
		turnJSON("t3", codexInProgress, item(itemAgentMsg, "m3", `,"text":"THI"`)),
	}}}}
	f.serve(t)
	acp := &acpRecorder{}
	st, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	for _, n := range []string{
		note("item/completed", tRoot, `,"turnId":"t1","item":`+item(itemAgentMsg, "m1", `,"text":"FIRST|"`)),
		note("turn/completed", tRoot, `,"turn":{"id":"t1","status":"completed"}`),
		note("item/completed", tRoot, `,"turnId":"t2","item":`+item(itemAgentMsg, "m2", `,"text":"SECOND|"`)),
		note("item/completed", tRoot, `,"turnId":"t2","item":`+item("commandExecution", "c2", `,"command":"ls","status":"completed","aggregatedOutput":"x","exitCode":0`)),
		note("turn/completed", tRoot, `,"turn":{"id":"t2","status":"completed"}`),
		note("item/completed", tRoot, `,"turnId":"t3","item":`+item(itemAgentMsg, "m3", `,"text":"THIRD|"`)),
	} {
		f.push(t, n)
	}
	waitTrue(t, "third message", func() bool { return strings.Contains(agentText(acp, tRoot), "THIRD|") })
	if got := agentText(acp, tRoot); got != "FIRST|SECOND|THIRD|" {
		t.Errorf("text %q, want each message once", got)
	}
	if n := strings.Count(strings.Join(acp.texts(tRoot), "\n"), "tool_call:ls"); n != 1 {
		t.Errorf("history tool sent %d times", n)
	}
	if s := st.Snapshot().Threads[0].State; s != "turn active" {
		t.Errorf("state %q after stale completions, want turn active", s)
	}
	f.push(t, note("turn/completed", tRoot, `,"turn":{"id":"t3","status":"completed"}`))
	waitTrue(t, "idle", func() bool { return st.Snapshot().Threads[0].State == sessionIdle })
	cancel()
	<-done
}

// SS-009: a descendant not loaded at attach is followed again when its
// parent gives it more work: its new turn and a child it spawns arrive
// once, in the same linked conversations.
func TestCodexFollowUpToUnloadedChild(t *testing.T) {
	old := turnJSON("c1", "completed", item(itemAgentMsg, "c-m1", `,"text":"OLD|"`))
	f := &fakeCodex{threads: map[string]fakeThread{
		tRoot:  {status: sessionIdle},
		tChild: {parent: tRoot, nick: nickAda, status: codexNotLoaded, turns: []string{old}},
	}}
	f.serve(t)
	acp := &acpRecorder{}
	st, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	waitTrue(t, "history only", func() bool {
		v := st.Snapshot()
		return len(v.Threads) == 2 && v.Threads[1].Phase == "history only (not loaded)"
	})
	f.mu.Lock()
	subscribedEarly := f.subscribed[tChild]
	f.mu.Unlock()
	if subscribedEarly {
		t.Fatal("an unloaded child was resumed")
	}
	// The parent sends the child a follow-up: Codex loads it and it works.
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: statusActive, turns: []string{old,
		turnJSON("c2", codexInProgress, item(itemAgentMsg, "c-m2", `,"text":"NEW|"`),
			item(itemSubAgent, "call-g", `,"kind":"started","agentThreadId":"grandchild-g","agentPath":"/root/a/g"`))}})
	f.set(tNest, fakeThread{parent: tChild, nick: "Gus", status: sessionIdle, turns: []string{turnJSON("g1", "completed", item(itemAgentMsg, "g-m", `,"text":"G-DONE|"`))}})
	f.push(t, note("item/completed", tRoot, `,"turnId":"r2","item":`+item(itemSubAgent, "call-f", `,"kind":"interacted","agentThreadId":"child-a","agentPath":"/root/a"`)))
	f.push(t, note("thread/status/changed", tChild, `,"status":{"type":"active"}`))
	waitTrue(t, "grandchild history", func() bool { return agentText(acp, tNest) == "G-DONE|" })
	f.push(t, note("item/completed", tChild, `,"turnId":"c2","item":`+item(itemAgentMsg, "c-m3", `,"text":"MORE|"`)))
	waitTrue(t, "live child text", func() bool { return strings.Contains(agentText(acp, tChild), "MORE|") })
	if got := agentText(acp, tChild); got != "OLD|NEW|MORE|" {
		t.Errorf("child text %q, want OLD|NEW|MORE| once each", got)
	}
	f.mu.Lock()
	if !f.subscribed[tChild] {
		t.Error("child not subscribed after it was loaded again")
	}
	f.mu.Unlock()
	cancel()
	<-done
}

// A child spawned live is read before Codex saved it: the stream retries
// it instead of ending, then follows it.
func TestCodexLiveSpawnOfUnsavedChild(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: sessionIdle}}, unsaved: map[string]int{}}
	f.serve(t)
	acp := &acpRecorder{}
	st, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	f.mu.Lock()
	f.unsaved[tChild] = 2
	f.mu.Unlock()
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: statusActive, turns: []string{turnJSON("c1", "completed", item(itemAgentMsg, "c-m", `,"text":"HI|"`))}})
	f.push(t, note("item/completed", tRoot, `,"turnId":"r1","item":`+item(itemSubAgent, "call-a", `,"kind":"started","agentThreadId":"child-a","agentPath":"/root/a"`)))
	waitTrue(t, "child followed", func() bool { return agentText(acp, tChild) == "HI|" })
	if !strings.Contains(strings.Join(acp.texts(tRoot), "\n"), "subagent_spawned:/root/a (Ada)") {
		t.Errorf("child not announced: %q", acp.texts(tRoot))
	}
	if v := st.Snapshot(); v.Stream != StreamStreaming {
		t.Errorf("stream %q", v.Stream)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("stop: %v", err)
	}
}

// A v1 collab spawnAgent names its child only when completed; the child is
// followed live, and closing it after a failed turn reports it failed.
func TestCodexLiveCollabSpawnAndFailedClose(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: sessionIdle}}}
	f.serve(t)
	acp := &acpRecorder{}
	_, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: statusActive})
	f.push(t, note("item/started", tRoot, `,"turnId":"r1","item":`+item("collabAgentToolCall", "call-s", `,"tool":"spawnAgent","status":"inProgress","senderThreadId":"root-1","receiverThreadIds":[],"prompt":"p"`)))
	f.push(t, note("item/completed", tRoot, `,"turnId":"r1","item":`+item("collabAgentToolCall", "call-s", `,"tool":"spawnAgent","status":"completed","senderThreadId":"root-1","receiverThreadIds":["child-a"],"prompt":"p","agentsStates":{}`)))
	waitTrue(t, "child announced", func() bool { return strings.Contains(strings.Join(acp.texts(tRoot), "\n"), "subagent_spawned:") })
	waitTrue(t, "child subscribed", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.subscribed[tChild] })
	f.push(t, note("turn/completed", tChild, `,"turn":{"id":"c1","status":"failed"}`))
	f.push(t, note("thread/closed", tChild, ""))
	waitTrue(t, "child state", func() bool { return strings.Contains(strings.Join(acp.texts(tRoot), "\n"), "subagent_state_update") })
	var state string
	acp.mu.Lock()
	for _, u := range acp.got[tRoot] {
		if u[fieldSessUpd] == updSubagentState {
			state, _ = u[fieldState].(string) //nolint:errcheck // checked below
		}
	}
	acp.mu.Unlock()
	if state != statusFailed {
		t.Errorf("closed child state %q, want failed", state)
	}
	cancel()
	<-done
}

// Steady daemon traffic does not postpone the retry of a waiting child.
func TestCodexUnsavedChildRetriedDespiteTraffic(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: sessionIdle}}, unsaved: map[string]int{}}
	f.serve(t)
	acp := &acpRecorder{}
	_, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	f.mu.Lock()
	f.unsaved[tChild] = 1
	f.mu.Unlock()
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: statusActive, turns: []string{turnJSON("c1", "completed", item(itemAgentMsg, "c-m", `,"text":"HI|"`))}})
	f.push(t, note("item/completed", tRoot, `,"turnId":"r1","item":`+item(itemSubAgent, "call-a", `,"kind":"started","agentThreadId":"child-a","agentPath":"/root/a"`)))
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(300 * time.Millisecond):
				f.push(t, note("thread/status/changed", tRoot, `,"status":{"type":"active"}`))
			}
		}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for agentText(acp, tChild) != "HI|" {
		if time.Now().After(deadline) {
			t.Fatal("child not followed during steady traffic")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

// A brand-new root not saved yet is waited for, and a child closed mid-turn
// is reported cancelled.
func TestCodexUnsavedRootAndMidTurnClose(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: sessionIdle}, tChild: {parent: tRoot, nick: nickAda, status: statusActive}},
		unsaved: map[string]int{tRoot: 2}}
	f.serve(t)
	acp := &acpRecorder{}
	_, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	waitTrue(t, "child subscribed", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.subscribed[tChild] })
	f.push(t, note("turn/started", tChild, `,"turn":{"id":"c1","status":"inProgress"}`))
	f.push(t, note("thread/closed", tChild, ""))
	waitTrue(t, "child state", func() bool { return strings.Contains(strings.Join(acp.texts(tRoot), "\n"), "subagent_state_update") })
	acp.mu.Lock()
	var state string
	for _, u := range acp.got[tRoot] {
		if u[fieldSessUpd] == updSubagentState {
			state, _ = u[fieldState].(string) //nolint:errcheck // checked below
		}
	}
	acp.mu.Unlock()
	if state != "cancelled" {
		t.Errorf("state %q, want cancelled", state)
	}
	cancel()
	<-done
}

// A v1 closeAgent only unloads the child (status notLoaded, no
// thread/closed): its final state is reported once; the completed collab
// spawn's update carries the model Codex fills in at completion.
func TestCodexUnloadedChildReportedOnce(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: sessionIdle}}}
	f.serve(t)
	acp := &acpRecorder{}
	_, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: statusActive})
	f.push(t, note("item/completed", tRoot, `,"turnId":"r1","item":`+item("collabAgentToolCall", "call-s", `,"tool":"spawnAgent","status":"completed","senderThreadId":"root-1","receiverThreadIds":["child-a"],"prompt":"p","model":"gpt-5.5","agentsStates":{}`)))
	waitTrue(t, "child subscribed", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.subscribed[tChild] })
	f.push(t, note("turn/completed", tChild, `,"turn":{"id":"c1","status":"completed"}`))
	f.push(t, note("thread/status/changed", tChild, `,"status":{"type":"notLoaded"}`))
	f.push(t, note("thread/closed", tChild, ""))
	f.push(t, note("turn/completed", tRoot, `,"turn":{"id":"r1","status":"completed"}`))
	waitTrue(t, "root turn end", func() bool { return strings.Contains(strings.Join(acp.texts(tRoot), "\n"), "turnEnd") })
	acp.mu.Lock()
	var states []string
	var model any
	for _, u := range acp.got[tRoot] {
		if u[fieldSessUpd] == updSubagentState {
			states = append(states, fmt.Sprint(u[fieldState]))
		}
		if u[fieldSessUpd] == updToolUpdate && u[fieldToolCallID] == "call-s" {
			if in, ok := u["rawInput"].(map[string]any); ok {
				model = in["model"]
			}
		}
	}
	acp.mu.Unlock()
	if strings.Join(states, ",") != statusDone {
		t.Errorf("states %v, want one completed", states)
	}
	if model != "gpt-5.5" {
		t.Errorf("update model %v", model)
	}
	cancel()
	<-done
}

func TestClosedState(t *testing.T) {
	for _, tc := range []struct {
		last string
		open bool
		want string
	}{
		{statusDone, false, statusDone},
		{statusFailed, false, statusFailed},
		{statusInterrupted, false, stateCancelled},
		{"", false, stateCancelled}, // closed before any turn finished
		{statusDone, true, stateCancelled},
		{"weird", false, "unknown"},
	} {
		if got := closedState(tc.last, tc.open); got != tc.want {
			t.Errorf("closedState(%q, %v) = %q, want %q", tc.last, tc.open, got, tc.want)
		}
	}
}

// A child reported closed and then given more work is reported running
// again before its new updates.
func TestCodexClosedChildRunsAgain(t *testing.T) {
	f := &fakeCodex{threads: map[string]fakeThread{tRoot: {status: sessionIdle}, tChild: {parent: tRoot, nick: nickAda, status: statusActive}}}
	f.serve(t)
	acp := &acpRecorder{}
	_, cancel, done := startRun(t, acp.serve(t))
	defer cancel()
	waitTrue(t, "child subscribed", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.subscribed[tChild] })
	f.push(t, note("turn/completed", tChild, `,"turn":{"id":"c1","status":"completed"}`))
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: codexNotLoaded})
	f.push(t, note("thread/status/changed", tChild, `,"status":{"type":"notLoaded"}`))
	f.set(tChild, fakeThread{parent: tRoot, nick: nickAda, status: statusActive})
	f.push(t, note("thread/status/changed", tChild, `,"status":{"type":"active"}`))
	states := func() string {
		acp.mu.Lock()
		defer acp.mu.Unlock()
		var out []string
		for _, u := range acp.got[tRoot] {
			if u[fieldSessUpd] == updSubagentState {
				out = append(out, fmt.Sprint(u[fieldState]))
			}
		}
		return strings.Join(out, ",")
	}
	waitTrue(t, "running again", func() bool { return states() == "completed,running" })
	cancel()
	<-done
}

// A child its parent names again while it waits keeps its first not-saved
// time: rediscovery never restarts the clock, so it is given up on.
func TestCodexRediscoveryKeepsUnsavedClock(t *testing.T) {
	s := &codexSource{st: newStatus(providerCodex, tRoot), unsaved: map[string]time.Time{}, gaveUp: map[string]bool{}}
	notSavedErr := errors.New("rollout at /x is empty")
	s.wait(discovery{id: tChild, parent: tRoot}, notSavedErr)
	s.retryWaiting()
	s.unsaved[tChild] = time.Now().Add(-codexChildWait - time.Second) // waited long enough
	// The parent names it again first (a fresh discovery), then the retry.
	s.wait(discovery{id: tChild, parent: tRoot}, notSavedErr)
	s.wait(s.queue[0], notSavedErr)
	if len(s.waiting) != 0 {
		t.Fatalf("still waiting after %s: %+v", codexChildWait, s.waiting)
	}
	// Named again later: no new wait, and the warning is not repeated.
	s.wait(discovery{id: tChild, parent: tRoot}, notSavedErr)
	warns := 0
	for _, e := range s.st.Snapshot().Recent {
		if e.State == "WARN" {
			warns++
		}
	}
	if len(s.waiting) != 0 || warns != 1 {
		t.Errorf("waiting %d, warnings %d", len(s.waiting), warns)
	}
}
