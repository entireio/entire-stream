package acpchat

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/entireio/entire-stream/internal/acpdebug"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// When the session stream can't be opened, answers from the browser view
// can't arrive, so the terminal doesn't offer that.
func TestNoBrowserOfferWithoutSessionStream(t *testing.T) {
	_, ts := newDebug(t)
	noStream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.Error(w, "no streams today", http.StatusServiceUnavailable)
			return
		}
		r.URL.Path = "/acp"
		ts.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(noStream.Close)

	a := &fakeAgent{permission: true}
	out, err := askRun(t, a, Options{Server: noStream.URL + "/acp"}, "y")
	if err != nil {
		t.Fatal(err)
	}
	s := out.String()
	if !strings.Contains(s, "[mirror] session stream") {
		t.Errorf("no warning about the stream:\n%s", s)
	}
	if strings.Contains(s, "answer in the browser view") {
		t.Errorf("offered browser answers without a stream:\n%s", s)
	}
	if got := string(<-a.got); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("permission = %s", got)
	}
}

// A session stream that breaks after it opened is reported and reconnected,
// so prompts from other participants keep arriving.
func TestSessionStreamReconnects(t *testing.T) {
	defer func(d time.Duration) { streamRetryMin = d }(streamRetryMin)
	streamRetryMin = 50 * time.Millisecond
	_, ts := newDebug(t)
	a := &fakeAgent{texts: make(chan string, 4)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	defer inW.Close()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))

	ts.CloseClientConnections() // the stream breaks (as if the network or server hiccuped)
	waitCh(t, out.waitFor("session stream to the debug server ended"))
	waitCh(t, out.waitFor("session stream reconnected"))

	alice := joinAs(t, ctx, ts, "alice", "s1")
	alice.post("s1", `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"after the break"}]}}`)
	select {
	case got := <-a.texts:
		if got != "after the break" {
			t.Fatalf("agent got %q", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("the relayed prompt never reached the agent after the reconnect")
	}
	cancel()
	<-done
}

// swappable serves whichever debug server is current, like a debug server
// restarted on the same address.
type swappable struct {
	mu  sync.Mutex
	srv *acpdebug.Server
	mux *http.ServeMux
}

func (s *swappable) set(srv *acpdebug.Server) {
	if srv == nil { // the server is down
		s.mu.Lock()
		s.srv, s.mux = nil, http.NewServeMux()
		s.mu.Unlock()
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/acp", srv)
	mux.Handle("/debug/", srv.DebugHandler())
	s.mu.Lock()
	s.srv, s.mux = srv, mux
	s.mu.Unlock()
}

func (s *swappable) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	mux := s.mux
	s.mu.Unlock()
	mux.ServeHTTP(w, r)
}

// After the debug server restarts, acp-chat reconnects with a fresh
// handshake: the new server knows it takes relayed prompts and has the
// session's agent info again.
func TestReconnectAfterServerRestartRedoesHandshake(t *testing.T) {
	defer func(d time.Duration) { streamRetryMin = d }(streamRetryMin)
	streamRetryMin = 50 * time.Millisecond
	sw := &swappable{}
	first := acpdebug.New(acpdebug.Options{Out: io.Discard})
	sw.set(first)
	ts := httptest.NewUnstartedServer(sw)
	ts.Config.Protocols = new(http.Protocols)
	ts.Config.Protocols.SetHTTP1(true)
	ts.Config.Protocols.SetUnencryptedHTTP2(true)
	ts.Start()
	t.Cleanup(ts.Close)

	a := &fakeAgent{texts: make(chan string, 4)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	defer inW.Close()
	dir := t.TempDir()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Server: ts.URL + "/acp", Cwd: dir})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))
	typeIn(t, inW, "/effort low\n")
	waitCh(t, out.waitFor("effort → low"))

	// The server goes down; a prompt meanwhile fails to mirror, which
	// switches mirroring off.
	sw.set(nil)
	ts.CloseClientConnections()
	waitCh(t, out.waitFor("session stream to the debug server ended"))
	typeIn(t, inW, "during the outage\n")
	waitCh(t, out.waitFor("mirroring disabled"))

	second := acpdebug.New(acpdebug.Options{Out: io.Discard}) // the restart
	t.Cleanup(func() { first.Close(); second.Close() })
	sw.set(second)
	waitCh(t, out.waitFor("session stream reconnected"))
	waitCh(t, out.waitFor("mirroring resumed"))

	// The re-sent agent info has the settings as they are now.
	evs := entireEvents(t, ts, "s1", "agent")
	if len(evs) != 1 || !strings.Contains(fmt.Sprint(field(evs[0], "session", "configOptions")), "currentValue:low") {
		t.Errorf("re-sent agent events = %v", evs)
	}

	// The new server has the session's agent info and cwd again.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/debug/sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var ss []struct {
		Agent string `json:"agent"`
		Cwd   string `json:"cwd"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ss); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(ss) != 1 || ss[0].Agent != "fake-agent 1.2" || ss[0].Cwd != dir {
		t.Errorf("new server's sessions = %+v", ss)
	}

	// And it relays a browser prompt to acp-chat.
	alice := joinAs(t, ctx, ts, "alice", "s1")
	alice.post("s1", `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"after the restart"}]}}`).Body.Close()
	select {
	case got := <-a.texts:
		if got != "during the outage" {
			t.Fatalf("agent got %q first", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("the typed prompt never reached the agent")
	}
	select {
	case got := <-a.texts:
		if got != "after the restart" {
			t.Fatalf("agent got %q", got)
		}
	case <-time.After(waitLimit):
		t.Fatal("the restarted server never relayed the prompt to acp-chat")
	}
	// Mirroring is back on: the reply to it reaches the new server.
	deadline := time.Now().Add(waitLimit)
	for sessions(t, ts)[0].Updates["agent_message_chunk"] == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no agent output mirrored to the restarted server")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

// A session stream that drops while the server keeps running reconnects on
// the same connection: a permission offered before the drop is still
// answered by the other participant (a fresh handshake would strand the
// answer on the old connection).
func TestPermissionAnswerSurvivesStreamDrop(t *testing.T) {
	defer func(d time.Duration) { streamRetryMin = d }(streamRetryMin)
	streamRetryMin = 50 * time.Millisecond
	_, ts, log := newDebugLog(t)
	a := &fakeAgent{permission: true}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	defer inW.Close()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Ask: true, Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))
	// alice uses her own HTTP server, so dropping peyton's connections
	// leaves hers alone.
	ts2 := httptest.NewServer(ts.Config.Handler)
	defer ts2.Close()
	alice := joinAs(t, ctx, ts2, "alice", "s1")
	typeIn(t, inW, "one\n")
	ids := alice.offers(1)
	waitCh(t, out.waitFor("allow? [y/n]"))
	ts.CloseClientConnections()
	waitCh(t, out.waitFor("session stream reconnected"))
	alice.post("s1", fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`, ids["Run A"])).Body.Close()
	select {
	case <-out.waitFor("answered by @alice"):
	case <-time.After(waitLimit):
		t.Fatalf("answer lost after the stream reconnected:\n%s", out.String())
	}
	if n := strings.Count(log.String(), "opened by @peyton"); n != 1 {
		t.Errorf("peyton opened %d connections, want 1 (a reconnect keeps it):\n%s", n, log.String())
	}
	cancel()
	<-done
}

// A failed reconnect handshake keeps the old connection id, so messages
// sent meanwhile still name a connection (instead of none).
func TestFailedRehandshakeKeepsConnection(t *testing.T) {
	var fail atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if fail.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Acp-Connection-Id", "c1")
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()
	m := newMirror(ts.URL, "peyton", func(string) {})
	m.init(context.Background())
	if m.connID != "c1" {
		t.Fatalf("connID after init = %q", m.connID)
	}
	fail.Store(true)
	if err := m.rehandshake(context.Background(), "s1"); err == nil {
		t.Fatal("rehandshake should fail")
	}
	if m.connID != "c1" {
		t.Errorf("connID after a failed rehandshake = %q, want c1 kept", m.connID)
	}
}

// Posts that reach a restarted server before the session stream
// reconnects (the user typing, the agent streaming) must not hide the
// restart: the stream still gets 404, so acp-chat initializes again and
// the new server relays browser prompts to it.
func TestPostsBeforeReconnectDoNotHideRestart(t *testing.T) {
	defer func(d time.Duration) { streamRetryMin = d }(streamRetryMin)
	streamRetryMin = 600 * time.Millisecond // posts land first
	sw := &swappable{}
	first := acpdebug.New(acpdebug.Options{Out: io.Discard})
	sw.set(first)
	ts := httptest.NewServer(sw)
	t.Cleanup(ts.Close)

	a := &fakeAgent{texts: make(chan string, 4)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	defer inW.Close()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Server: ts.URL + "/acp"})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))

	second := acpdebug.New(acpdebug.Options{Out: io.Discard}) // the restart
	t.Cleanup(func() { first.Close(); second.Close() })
	sw.set(second)
	ts.CloseClientConnections()
	waitCh(t, out.waitFor("session stream to the debug server ended"))
	typeIn(t, inW, "typed right after the restart\n") // mirrored before the reconnect
	if got := <-a.texts; got != "typed right after the restart" {
		t.Fatalf("agent got %q", got)
	}
	waitCh(t, out.waitFor("◆ end_turn"))
	waitCh(t, out.waitFor("session stream reconnected"))

	alice := joinAs(t, ctx, ts, "alice", "s1")
	alice.post("s1", `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"from the browser"}]}}`).Body.Close()
	select {
	case got := <-a.texts:
		if got != "from the browser" {
			t.Fatalf("agent got %q", got)
		}
	case <-time.After(waitLimit):
		t.Fatalf("the restarted server never relayed the prompt (no re-handshake?):\n%s", out.String())
	}
	cancel()
	<-done
}

// A server that answers 404 to every stream request (even right after a
// fresh initialize) gets one retry, then acp-chat gives up and says so,
// instead of opening connection after connection.
func TestStream404AfterHandshakeGivesUp(t *testing.T) {
	srv := acpdebug.New(acpdebug.Options{Out: io.Discard})
	t.Cleanup(srv.Close)
	var inits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if strings.Contains(string(body), `"method":"initialize"`) {
			inits.Add(1)
		}
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		srv.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	a := &fakeAgent{}
	_, out, err := run(t, a, Options{In: strings.NewReader("/quit\n"), Server: ts.URL + "/acp"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "404 even after a fresh initialize") {
		t.Errorf("output:\n%s", out.String())
	}
	time.Sleep(300 * time.Millisecond)
	if n := inits.Load(); n != 2 {
		t.Errorf("initialize sent %d times, want 2 (start, one retry)", n)
	}
}
