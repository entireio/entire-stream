package acpchat

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
