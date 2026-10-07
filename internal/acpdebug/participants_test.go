package acpdebug

import (
	"context"
	"strings"
	"testing"
	"time"
)

// expectNone fails if a data message arrives on ch within a short window.
func expectNone(t *testing.T, ch <-chan string, what string) {
	t.Helper()
	select {
	case d := <-ch:
		t.Fatalf("%s: unexpected message %s", what, d)
	case <-time.After(100 * time.Millisecond):
	}
}

// @peyton owns s1 and watches its session stream; @alice resumes it from a
// new connection and adds her own messages. Peyton must see them, Alice must
// not get her own messages echoed, and a later load replays everything.
func TestResumerMessagesReachOwnerAndHistory(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	owner := h.initialize()
	ownerHdr := map[string]string{headerConnectionID: owner, headerSessionID: "s1", "Authorization": bearer("peyton")}
	h.postJSON(ownerHdr, chunk("s1", "owner-1"))
	ownerStream := h.openStream(ctx, owner, "s1")

	resumer := h.initialize()
	resumerStream := h.openStream(ctx, resumer, "s1")
	h.postJSON(map[string]string{headerConnectionID: resumer, "Authorization": bearer("alice")},
		`{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/r","mcpServers":[]}}`)
	resumerHdr := map[string]string{headerConnectionID: resumer, headerSessionID: "s1", "Authorization": bearer("alice")}

	// An update from the resumer reaches the owner, not the resumer.
	h.postJSON(resumerHdr, chunk("s1", "alice-update"))
	if got := textOf(next(t, ownerStream)); got != "alice-update" {
		t.Fatalf("owner got %q", got)
	}

	// A prompt from the resumer is shared as a user_message_chunk.
	h.postJSON(resumerHdr, `{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"alice asks"}]}}`)
	m := next(t, ownerStream)
	if m["params"].(map[string]any)["update"].(map[string]any)["sessionUpdate"] != "user_message_chunk" || textOf(m) != "alice asks" {
		t.Fatalf("owner got %v", m)
	}
	// The resumer gets only its prompt response: no echoes.
	if r := next(t, resumerStream); r["id"] != float64(2) {
		t.Fatalf("resumer got %v", r)
	}
	expectNone(t, resumerStream, "resumer echo")

	// The owner's later messages reach the resumer (a viewer).
	h.postJSON(ownerHdr, chunk("s1", "owner-2"))
	if got := textOf(next(t, resumerStream)); got != "owner-2" {
		t.Fatalf("resumer got %q", got)
	}

	// A fresh viewer's load replays everyone's messages, in order.
	replayed, _ := loadAndWatch(t, h, ctx, "s1")
	if got := strings.Join(replayed, ","); got != "owner-1,alice-update,alice asks,owner-2" {
		t.Fatalf("replayed %s", got)
	}
	mustContain(t, h.out.String(), "relayed to 1 participant(s) as user_message_chunk")
}

// An agent-side client that never opens its session stream must not pile up
// forwarded messages (and dropped-message warnings).
func TestWriterWithoutStreamIsNotForwardedTo(t *testing.T) {
	h := newHarness(t)
	agent := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: agent, headerSessionID: "s1"}, chunk("s1", "a"))
	viewer := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: viewer}, `{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/r","mcpServers":[]}}`)
	for i := 0; i < h.srv.reg.buf+10; i++ {
		h.postJSON(map[string]string{headerConnectionID: viewer, headerSessionID: "s1"}, chunk("s1", "v"))
	}
	mustNotContain(t, h.out.String(), "dropped")
}
