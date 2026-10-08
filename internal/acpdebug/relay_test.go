package acpdebug

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

const initRelay = `{"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{"_meta":{"entire":{"relay":true}}}}}`

// initializeDriver opens a connection that advertises prompt relay, as
// acp-chat does.
func (h *harness) initializeDriver() string {
	h.t.Helper()
	resp := h.postJSON(nil, initRelay)
	if resp.StatusCode != http.StatusOK {
		h.t.Fatalf("initialize status = %d", resp.StatusCode)
	}
	return resp.Header.Get(headerConnectionID)
}

// A prompt from another participant goes to the agent-side driver, and the
// driver's answer goes back to the prompter under its original id.
func TestPromptRelayedToDriver(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	driver := h.initializeDriver()
	driverHdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1", "Authorization": bearer("peyton")}
	h.postJSON(driverHdr, chunk("s1", "hello"))
	// That output opened a turn without a prompt; end it, as acp-chat would.
	h.postJSON(driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	driverStream := h.openStream(ctx, driver, "s1")

	alice := h.initialize()
	aliceStream := h.openStream(ctx, alice, "s1")
	h.postJSON(map[string]string{headerConnectionID: alice, "Authorization": bearer("alice")}, resumeS1)
	aliceHdr := map[string]string{headerConnectionID: alice, headerSessionID: "s1", "Authorization": bearer("alice")}
	h.postJSON(aliceHdr, `{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"alice asks"}]}}`)

	// The driver sees the prompt as a user message (for its viewers' sake),
	// then as a request to run.
	if m := next(t, driverStream); textOf(m) != "alice asks" {
		t.Fatalf("driver got %v", m)
	}
	req := next(t, driverStream)
	if req["method"] != "session/prompt" || req["id"] != "relay-1" {
		t.Fatalf("driver got %v, want relayed session/prompt", req)
	}
	params := req["params"].(map[string]any)
	if params["sessionId"] != "s1" || !strings.Contains(mustJSONString(params["prompt"]), "alice asks") {
		t.Errorf("relayed params = %v", params)
	}
	if from := params["_meta"].(map[string]any)["entire"].(map[string]any)["from"]; from != "@alice (iss=https://entire.io)" {
		t.Errorf("from = %v", from)
	}
	// No stub answer while the driver works on it.
	expectNone(t, aliceStream, "stub answer before the driver answered")

	h.postJSON(driverHdr, `{"jsonrpc":"2.0","id":"relay-1","result":{"stopReason":"end_turn"}}`)
	r := next(t, aliceStream)
	if r["id"] != float64(7) || r["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("alice got %v", r)
	}
	mustContain(t, h.out.String(), "relayed to the agent side on "+driver+" as relay-1", "answer to relay-1 routed to "+alice)

	var ss []struct {
		Turns []struct {
			StopReason string `json:"stopReason"`
		} `json:"turns"`
	}
	// The driver's first chunk opened a turn of its own (output without a
	// prompt); the relayed prompt's turn is the last and ended.
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) != 1 || len(ss[0].Turns) == 0 || ss[0].Turns[len(ss[0].Turns)-1].StopReason != "end_turn" {
		t.Fatalf("turns = %+v (%v)", ss, err)
	}
}

// An error answer is routed back too.
func TestRelayedPromptErrorRoutedBack(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	driver := h.initializeDriver()
	driverHdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(driverHdr, chunk("s1", "hello"))
	driverStream := h.openStream(ctx, driver, "s1")
	alice := h.initialize()
	aliceStream := h.openStream(ctx, alice, "s1")
	h.postJSON(map[string]string{headerConnectionID: alice}, resumeS1)
	h.postJSON(map[string]string{headerConnectionID: alice, headerSessionID: "s1"}, `{"jsonrpc":"2.0","id":"p","method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"x"}]}}`)
	next(t, driverStream) // user_message_chunk
	if req := next(t, driverStream); req["id"] != "relay-1" {
		t.Fatalf("driver got %v", req)
	}
	h.postJSON(driverHdr, `{"jsonrpc":"2.0","id":"relay-1","error":{"code":-32000,"message":"boom"}}`)
	r := next(t, aliceStream)
	if r["id"] != "p" || r["error"].(map[string]any)["message"] != "boom" {
		t.Fatalf("alice got %v", r)
	}
}

// Without a driver that advertised prompt relay and opened its session
// stream, the stub answers as before.
func TestPromptStubbedWithoutRelayDriver(t *testing.T) {
	for _, tc := range []struct {
		name       string
		advertise  bool
		openStream bool
	}{
		{"not advertised", false, true},
		{"stream not open", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var driver string
			if tc.advertise {
				driver = h.initializeDriver()
			} else {
				driver = h.initialize()
			}
			h.postJSON(map[string]string{headerConnectionID: driver, headerSessionID: "s1"}, chunk("s1", "hello"))
			if tc.openStream {
				h.openStream(ctx, driver, "s1")
			}
			alice := h.initialize()
			aliceStream := h.openStream(ctx, alice, "s1")
			h.postJSON(map[string]string{headerConnectionID: alice}, resumeS1)
			h.postJSON(map[string]string{headerConnectionID: alice, headerSessionID: "s1"}, `{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"x"}]}}`)
			if r := next(t, aliceStream); r["id"] != float64(3) {
				t.Fatalf("alice got %v, want stub answer", r)
			}
			mustNotContain(t, h.out.String(), "relayed to the agent side")
		})
	}
}

// The driver's own prompts are never relayed back to it.
func TestDriverPromptNotRelayedToItself(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	driver := h.initializeDriver()
	hdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(hdr, chunk("s1", "hello"))
	stream := h.openStream(ctx, driver, "s1")
	h.postJSON(hdr, `{"jsonrpc":"2.0","id":4,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"x"}]}}`)
	if r := next(t, stream); r["id"] != float64(4) {
		t.Fatalf("driver got %v, want its stub answer", r)
	}
}

func mustJSONString(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

const permReq = `{"jsonrpc":"2.0","id":"p1","method":"session/request_permission","params":{"sessionId":"s1","toolCall":{"toolCallId":"t9","title":"Run X"},"options":[{"optionId":"allow","name":"Allow","kind":"allow_once"},{"optionId":"no","name":"No","kind":"reject_once"}]}}`

// A permission request the driver posts is offered to the session's other
// participants; the first answer goes back to the driver, with who answered.
func TestPermissionRequestOfferedAndFirstAnswerRouted(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	driver := h.initializeDriver()
	driverHdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(driverHdr, chunk("s1", "hello"))
	driverStream := h.openStream(ctx, driver, "s1")

	viewers := map[string]<-chan string{}
	conns := map[string]string{}
	for _, who := range []string{"alice", "bob"} {
		conn := h.initialize()
		conns[who] = conn
		viewers[who] = h.openStream(ctx, conn, "s1")
		h.postJSON(map[string]string{headerConnectionID: conn, "Authorization": bearer(who)}, resumeS1)
	}
	h.postJSON(driverHdr, permReq)
	expectNone(t, driverStream, "stub answer to a relayed permission request")
	for _, who := range []string{"alice", "bob"} {
		m := next(t, viewers[who])
		if m["method"] != "session/request_permission" || m["id"] != "perm-1" {
			t.Fatalf("%s got %v", who, m)
		}
	}
	answer := `{"jsonrpc":"2.0","id":"perm-1","result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`
	alice, bob := conns["alice"], conns["bob"]
	h.postJSON(map[string]string{headerConnectionID: alice, headerSessionID: "s1", "Authorization": bearer("alice")}, answer)
	r := next(t, driverStream)
	res, _ := r["result"].(map[string]any)
	if r["id"] != "p1" || res["outcome"].(map[string]any)["optionId"] != "allow" {
		t.Fatalf("driver got %v", r)
	}
	if from := res["_meta"].(map[string]any)["entire"].(map[string]any)["from"]; from != "@alice (iss=https://entire.io)" {
		t.Errorf("from = %v", from)
	}
	// Bob was too late.
	h.postJSON(map[string]string{headerConnectionID: bob, headerSessionID: "s1", "Authorization": bearer("bob")}, answer)
	expectNone(t, driverStream, "second answer")
	mustContain(t, h.out.String(), `permission request "p1" offered to 2 participant(s) as perm-1`, "answer to perm-1 from @alice (iss=https://entire.io) routed to "+driver)
}

// A browser that opens the live view while a permission request waits is
// offered it after the history.
func TestPendingPermissionOfferedToNewLiveViewer(t *testing.T) {
	h := newLiveHarness(t)
	driver := h.initializeDriver()
	driverHdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(driverHdr, chunk("s1", "hello"))
	h.postJSON(driverHdr, permReq)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	live, _ := h.openLive(ctx, "s1")
	if got := textOf(next(t, live)); got != "hello" {
		t.Fatalf("history = %q", got)
	}
	if m := next(t, live); m["method"] != "session/request_permission" || m["id"] != "perm-1" {
		t.Fatalf("live got %v", m)
	}
}

// Once the driver mirrors its own decision (e.g. answered in the terminal),
// the request is withdrawn: new viewers are not offered it and late
// answers are not routed.
func TestPermissionDecidedByDriverIsWithdrawn(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	driver := h.initializeDriver()
	driverHdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(driverHdr, chunk("s1", "hello"))
	driverStream := h.openStream(ctx, driver, "s1")
	h.postJSON(driverHdr, permReq)
	h.postJSON(driverHdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"permission":{"state":"selected","toolCallId":"t9","optionId":"allow","by":"user"}}}}}}`)
	live, _ := h.openLive(ctx, "s1")
	next(t, live) // hello chunk
	next(t, live) // the decision event
	expectNone(t, live, "withdrawn permission request")
	viewer := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: viewer, headerSessionID: "s1"}, `{"jsonrpc":"2.0","id":"perm-1","result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`)
	expectNone(t, driverStream, "late answer")
}
