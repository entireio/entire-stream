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
	"testing"
	"time"
)

// waitCount waits until sub has been written at least n times.
func waitCount(t *testing.T, out *safeBuf, sub string, n int) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for strings.Count(out.String(), sub) < n {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d× %q:\n%s", n, sub, out.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// askRun drives an --ask chat: it types "go", then each answer once the next
// "allow? [y/n]" prompt is showing, then /quit once the turn ended.
func askRun(t *testing.T, a *fakeAgent, o Options, answers ...string) (*safeBuf, error) {
	t.Helper()
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	o.In, o.Out, o.Ask = inR, out, true
	if o.Handle == "" {
		o.Handle = "tester"
	}
	chat := New(o)
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	io.WriteString(inW, "go\n")
	for i, ans := range answers {
		waitCount(t, out, "allow? [y/n]", i+1)
		io.WriteString(inW, ans+"\n")
	}
	waitCh(t, out.waitFor("◆ "))
	io.WriteString(inW, "/quit\n")
	err := <-done
	inW.Close()
	return out, err
}

// waitRead waits until the chat has read n lines of input.
func waitRead(t *testing.T, c *Chat, n uint64) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for c.inSeq.Load() < n {
		if time.Now().After(deadline) {
			t.Fatalf("chat read %d lines, want %d", c.inSeq.Load(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// participant is a second session participant ("alice") on the debug server.
type participant struct {
	t    *testing.T
	ts   *httptest.Server
	conn string
	sc   *bufio.Scanner
}

func joinAs(t *testing.T, ctx context.Context, ts *httptest.Server, handle, sid string) *participant {
	t.Helper()
	p := &participant{t: t, ts: ts}
	p.conn = p.post("", `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}`).Header.Get("Acp-Connection-Id")
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/acp", nil)
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Acp-Connection-Id", p.conn)
	req.Header.Set("Acp-Session-Id", sid)
	sse, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sse.Body.Close() })
	p.sc = bufio.NewScanner(sse.Body)
	p.sc.Buffer(nil, 1<<20)
	p.post("", fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":%q,"cwd":"/","mcpServers":[]}}`, sid))
	return p
}

func (p *participant) post(sess, body string) *http.Response {
	req, _ := http.NewRequest("POST", p.ts.URL+"/acp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+demoToken("alice"))
	if p.conn != "" {
		req.Header.Set("Acp-Connection-Id", p.conn)
	}
	if sess != "" {
		req.Header.Set("Acp-Session-Id", sess)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		p.t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

// offers reads the stream until n permission requests were offered and
// returns their relay ids by tool call title.
func (p *participant) offers(n int) map[string]string {
	p.t.Helper()
	ids := map[string]string{}
	for len(ids) < n && p.sc.Scan() {
		data, ok := strings.CutPrefix(p.sc.Text(), "data: ")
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
			ids[m.Params.ToolCall.Title] = m.ID
		}
	}
	if len(ids) < n {
		p.t.Fatalf("offered %v, want %d", ids, n)
	}
	return ids
}

// A prompt typed while the agent works is not taken as the answer to a
// permission question asked later: it runs as the next prompt.
func TestTypedAheadPromptIsNotAPermissionAnswer(t *testing.T) {
	hold := make(chan struct{})
	a := &fakeAgent{permission: true, hold: hold, texts: make(chan string, 4)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Ask: true, Interactive: true})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()

	io.WriteString(inW, "one\n")
	waitCh(t, out.waitFor("⚙ Read file completed"))
	io.WriteString(inW, "two\n") // typed while the agent works
	waitRead(t, chat, 2)
	close(hold)
	waitCh(t, out.waitFor("allow? [y/n]"))
	io.WriteString(inW, "y\n")
	waitCh(t, out.waitFor("◆ end_turn"))
	for _, want := range []string{"one", "two"} {
		select {
		case got := <-a.texts:
			if got != want {
				t.Fatalf("agent got prompt %q, want %q", got, want)
			}
		case <-time.After(waitLimit):
			t.Fatalf("agent never got prompt %q:\n%s", want, out.String())
		}
	}
	if got := string(<-a.got); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("permission = %s", got)
	}
	if strings.Contains(out.String(), "answer y or n") {
		t.Errorf("typed-ahead prompt taken as an answer:\n%s", out.String())
	}
	waitCount(t, out, "allow? [y/n]", 2) // "two" asks too
	io.WriteString(inW, "n\n")
	waitCount(t, out, "◆ end_turn", 2)
	inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// When another participant answers a question first, a "y" the user typed
// for it moments later is ignored, not taken as the answer to the next one.
func TestLateAnswerAfterBrowserWinsIsIgnored(t *testing.T) {
	_, ts := newDebug(t)
	a := &fakeAgent{permission: true, permCount: 2}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Ask: true, Server: ts.URL + "/acp", Interactive: true})
	chat.staleGrace = 500 * time.Millisecond
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))
	alice := joinAs(t, ctx, ts, "alice", "s1")

	io.WriteString(inW, "go\n")
	ids := alice.offers(2)
	waitCh(t, out.waitFor("allow? [y/n]"))
	first, second := "Run A", "Run B"
	if !strings.Contains(out.String(), `permission for "Run A"`) {
		first, second = second, first
	}
	alice.post("s1", fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`, ids[first]))
	waitCh(t, out.waitFor("answered by @alice"))
	io.WriteString(inW, "y\n") // meant for the first question
	waitCh(t, out.waitFor(`(ignored "y": already answered in the browser view)`))
	time.Sleep(chat.staleGrace)
	io.WriteString(inW, "n\n")
	waitCh(t, out.waitFor("◆ end_turn"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	agentID := map[string]string{"Run A": "perm1", "Run B": "perm2"}
	if got := string(a.byID[agentID[first]]); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("first = %s", got)
	}
	if got := string(a.byID[agentID[second]]); got != `{"outcome":{"optionId":"rej","outcome":"selected"}}` {
		t.Errorf("second = %s (the late y answered it)", got)
	}
}

// Piped (non-interactive) input answers questions in order, as before:
// `printf 'go\ny\n' | acp-chat --ask` approves the permission.
func TestPipedAnswerAnswersTheQuestion(t *testing.T) {
	a := &fakeAgent{permission: true, calls: make(chan agentCall, 64)}
	_, _, err := run(t, a, Options{Ask: true, In: strings.NewReader("go\ny\n/quit\n")})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(<-a.got); got != `{"outcome":{"optionId":"allow","outcome":"selected"}}` {
		t.Errorf("answer = %s", got)
	}
	prompts := 0
	for _, c := range collect(a.calls) {
		if c.Method == "session/prompt" {
			prompts++
		}
	}
	if prompts != 1 {
		t.Errorf("prompts sent = %d, want 1 (the y answered the question)", prompts)
	}
}

// Many lines typed ahead are all stamped when typed: none is mistaken for
// the answer to a question shown later.
func TestLongTypeAheadIsNotTakenAsAnswers(t *testing.T) {
	a := &fakeAgent{permission: true, hold: make(chan struct{}), calls: make(chan agentCall, 256)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	chat := New(Options{In: inR, Out: out, Handle: "tester", Ask: true, Interactive: true})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	io.WriteString(inW, "go\n")
	waitCh(t, out.waitFor("agent: Hi there"))
	var paste strings.Builder
	for i := 1; i <= 80; i++ {
		fmt.Fprintf(&paste, "p%d\n", i)
	}
	io.WriteString(inW, paste.String())
	time.Sleep(200 * time.Millisecond)
	close(a.hold) // now the permission question appears
	waitCh(t, out.waitFor("allow? [y/n]"))
	io.WriteString(inW, "n\n")
	waitCh(t, out.waitFor("◆"))
	if strings.Contains(out.String(), "answer y or n (got \"p") {
		t.Errorf("a typed-ahead line was taken as an answer:\n%s", out.String())
	}
	inW.Close()
	<-done
}
