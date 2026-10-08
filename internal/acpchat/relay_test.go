package acpchat

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

// response reads the stream until the answer to request id arrives.
func (p *participant) response(id int) string {
	p.t.Helper()
	for p.sc.Scan() {
		data, ok := strings.CutPrefix(p.sc.Text(), "data: ")
		if !ok {
			continue
		}
		var m struct {
			ID     *int   `json:"id"`
			Method string `json:"method"`
		}
		if json.Unmarshal([]byte(data), &m) == nil && m.Method == "" && m.ID != nil && *m.ID == id {
			return data
		}
	}
	p.t.Fatalf("no answer to id %d", id)
	return ""
}

// waitQueued waits until n relayed prompts are queued for the chat.
func waitQueued(t *testing.T, c *Chat, n int) {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for len(c.remote) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d relayed prompts queued, want %d", len(c.remote), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// Many prompts queued during a long turn don't hold up the answer to a
// permission question offered meanwhile.
func TestQueuedPromptsDoNotStallPermissionAnswers(t *testing.T) {
	_, ts := newDebug(t)
	hold := make(chan struct{})
	a := &fakeAgent{permission: true, hold: hold}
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
	alice := joinAs(t, ctx, ts, "alice", "s1")

	io.WriteString(inW, "one\n")
	waitCh(t, out.waitFor("⚙ Read file completed"))
	n := cap(chat.remote) + 4
	for i := 0; i < n; i++ {
		alice.post("s1", fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"queued %d"}]}}`, 100+i, i))
	}
	waitQueued(t, chat, cap(chat.remote))
	close(hold)
	ids := alice.offers(1)
	alice.post("s1", fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`, ids["Run A"]))
	waitCh(t, out.waitFor("answered by @alice"))
	cancel()
	<-done
}

// A prompt relayed for one session is not run on another one the chat
// switched to meanwhile: its sender gets an error instead.
func TestRelayedPromptForOldSessionIsRefused(t *testing.T) {
	_, ts := newDebug(t)
	hold := make(chan struct{})
	a := &fakeAgent{permission: true, hold: hold, texts: make(chan string, 4)}
	a.t = t
	out := &safeBuf{}
	inR, inW := io.Pipe()
	// Interactive: the /resume typed while the agent works is a command for
	// later, not the answer to the permission question that follows.
	chat := New(Options{In: inR, Out: out, Handle: "peyton", Ask: true, Server: ts.URL + "/acp", Interactive: true})
	conn := startAgent(t, a, chat)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- chat.Run(ctx, conn) }()
	waitCh(t, out.waitFor("type a prompt"))
	alice := joinAs(t, ctx, ts, "alice", "s1")

	io.WriteString(inW, "one\n")
	waitCh(t, out.waitFor("⚙ Read file completed"))
	alice.post("s1", `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"from alice"}]}}`)
	waitQueued(t, chat, 1)
	io.WriteString(inW, "/resume old1\n") // runs before the queued prompt
	waitRead(t, chat, 2)
	close(hold)
	waitCh(t, out.waitFor("allow? [y/n]"))
	io.WriteString(inW, "y\n")

	answer := alice.response(9)
	// From acp-chat's refusal, or from the debug server, which fails relays
	// as soon as their driver stops reading the session's stream.
	if !strings.Contains(answer, `"code":-32002`) || !(strings.Contains(answer, "switched to another session") || strings.Contains(answer, "stopped reading the session stream")) {
		t.Errorf("alice's answer = %s", answer)
	}
	waitCh(t, out.waitFor("not run"))
	inW.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := <-a.texts; got != "one" {
		t.Fatalf("first prompt = %q", got)
	}
	select {
	case got := <-a.texts:
		t.Errorf("agent ran %q after the switch", got)
	default:
	}
}
