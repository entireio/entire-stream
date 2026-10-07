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
	// The POST handler logs before the 202 is flushed, so the log is current.
	mustContain(t, h.out.String(), "prompt from @alice (iss=https://entire.io) recorded and relayed to 1 participant(s) as user_message_chunk")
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
	// Relies on the POST handler logging before the 202 is flushed to the
	// client, so every log line exists by the time postJSON returns.
	mustNotContain(t, h.out.String(), "dropped")
}

const resumeS1 = `{"jsonrpc":"2.0","id":1,"method":"session/resume","params":{"sessionId":"s1","cwd":"/r","mcpServers":[]}}`

// session/close ends the session for everyone: its viewers are dropped and
// later updates are no longer forwarded.
func TestSessionCloseClearsParticipants(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	owner := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(owner, chunk("s1", "a"))

	viewer := h.initialize()
	viewerStream := h.openStream(ctx, viewer, "s1")
	h.postJSON(map[string]string{headerConnectionID: viewer}, resumeS1)

	h.postJSON(owner, chunk("s1", "before-close"))
	if got := textOf(next(t, viewerStream)); got != "before-close" {
		t.Fatalf("viewer got %q", got)
	}

	h.postJSON(owner, `{"jsonrpc":"2.0","id":9,"method":"session/close","params":{"sessionId":"s1"}}`)
	forwards := strings.Count(h.out.String(), "forwarded live")
	h.postJSON(owner, chunk("s1", "after-close"))
	expectNone(t, viewerStream, "viewer after session/close")
	// The POST handler logs before the 202 is flushed, so the log is current.
	if got := strings.Count(h.out.String(), "forwarded live"); got != forwards {
		t.Fatalf("forwarded after session/close: %d -> %d\n%s", forwards, got, h.out.String())
	}
}

// Updates forwarded to a viewer before it opens its session stream are
// queued and delivered, in order, once the stream opens.
func TestViewerForwardsQueuedBeforeSessionStreamOpens(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	owner := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(owner, chunk("s1", "a"))

	viewer := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: viewer}, resumeS1)
	h.postJSON(owner, chunk("s1", "queued-1"))
	h.postJSON(owner, chunk("s1", "queued-2"))

	viewerStream := h.openStream(ctx, viewer, "s1")
	for _, want := range []string{"queued-1", "queued-2"} {
		if got := textOf(next(t, viewerStream)); got != want {
			t.Fatalf("viewer got %q want %q", got, want)
		}
	}
	expectNone(t, viewerStream, "extra queued message")
}

// A prompt with several content blocks is relayed and recorded as one
// user_message_chunk per block, in order.
func TestMultiBlockPromptIsRelayedAsOneChunkPerBlock(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	owner := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: owner, headerSessionID: "s1"}, chunk("s1", "owner-1"))
	ownerStream := h.openStream(ctx, owner, "s1")

	alice := h.initialize()
	aliceHdr := map[string]string{headerConnectionID: alice, headerSessionID: "s1", "Authorization": bearer("alice")}
	h.postJSON(map[string]string{headerConnectionID: alice, "Authorization": bearer("alice")}, resumeS1)
	h.postJSON(aliceHdr, `{"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"first"},{"type":"text","text":"second"}]}}`)

	for _, want := range []string{"first", "second"} {
		m := next(t, ownerStream)
		if kind := m["params"].(map[string]any)["update"].(map[string]any)["sessionUpdate"]; kind != "user_message_chunk" || textOf(m) != want {
			t.Fatalf("owner got %v, want user_message_chunk %q", m, want)
		}
	}
	expectNone(t, ownerStream, "third chunk")

	replayed, _ := loadAndWatch(t, h, ctx, "s1")
	if got := strings.Join(replayed, ","); got != "owner-1,first,second" {
		t.Fatalf("replayed %s", got)
	}
}
