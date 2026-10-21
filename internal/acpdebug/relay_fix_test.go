package acpdebug

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// relaySetup is a driver (acp-chat) with its session stream open on s1 and a
// viewer (alice) watching s1 on her own stream.
type relaySetup struct {
	h                      *harness
	driver, alice          string
	driverHdr, aliceHdr    map[string]string
	driverStream, aliceSSE <-chan string
	cancelDriver           context.CancelFunc
}

func newRelaySetup(t *testing.T, ctx context.Context) *relaySetup {
	t.Helper()
	return newRelaySetupOn(t, ctx, newHarness(t))
}

// newRelaySetupOn is newRelaySetup on an existing harness (e.g. a live one).
//
//nolint:revive // t first, as in newRelaySetup
func newRelaySetupOn(t *testing.T, ctx context.Context, h *harness) *relaySetup {
	t.Helper()
	rs := &relaySetup{h: h}
	rs.driver = h.initializeDriver()
	rs.driverHdr = map[string]string{headerConnectionID: rs.driver, headerSessionID: "s1", "Authorization": bearer("peyton")}
	h.postJSON(rs.driverHdr, chunk("s1", "hello"))
	dctx, cancel := context.WithCancel(ctx)
	rs.cancelDriver = cancel
	rs.driverStream = h.openStream(dctx, rs.driver, "s1")
	rs.alice = h.initialize()
	rs.aliceSSE = h.openStream(ctx, rs.alice, "s1")
	h.postJSON(map[string]string{headerConnectionID: rs.alice, "Authorization": bearer("alice")}, resumeS1)
	rs.aliceHdr = map[string]string{headerConnectionID: rs.alice, headerSessionID: "s1", "Authorization": bearer("alice")}
	return rs
}

// postRaw posts body with exactly the given headers (no default
// Content-Type), as a cross-site "simple request" would.
func (h *harness) postRaw(headers map[string]string, body string) int {
	h.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, h.url, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// Answers to offered permission questions and relayed prompts count only
// from those they were sent to: a participant of the session (permissions)
// or the driver (prompts). A web page's no-header text/plain POST, or any
// other connection, is ignored.
func TestAnswersFromOutsidersAreIgnored(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, permReq)
	if m := next(t, rs.aliceSSE); m["id"] != "perm-1" {
		t.Fatalf("alice got %v", m)
	}
	allow := `{"jsonrpc":"2.0","id":"perm-1","result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`
	// A cross-site page: text/plain, no ACP headers.
	h.postRaw(map[string]string{"Content-Type": "text/plain;charset=UTF-8", "Origin": "https://evil.example"}, "["+allow+"]")
	// Another local connection that never joined s1.
	mallory := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: mallory, "Authorization": bearer("mallory")}, allow)
	expectNone(t, rs.driverStream, "answer from an outsider")
	mustContain(t, h.out.String(), "answer to perm-1 from @mallory (iss=https://entire.io) ignored: not a participant of s1")

	// Alice's answer still counts.
	h.postJSON(rs.aliceHdr, allow)
	if r := next(t, rs.driverStream); r["id"] != "p1" {
		t.Fatalf("driver got %v", r)
	}

	// A relayed prompt's answer counts only from the driver.
	h.postJSON(rs.aliceHdr, `{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"q"}]}}`)
	next(t, rs.driverStream) // the user_message_chunk
	req := next(t, rs.driverStream)
	rid, _ := req["id"].(string)
	if !strings.HasPrefix(rid, "relay-") {
		t.Fatalf("driver got %v", req)
	}
	forged := `{"jsonrpc":"2.0","id":"` + rid + `","result":{"stopReason":"refusal"}}`
	h.postJSON(map[string]string{headerConnectionID: mallory}, forged)
	h.postJSON(rs.aliceHdr, forged) // not even the prompter may answer for the agent
	expectNone(t, rs.aliceSSE, "forged relay answer")
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"`+rid+`","result":{"stopReason":"end_turn"}}`)
	if r := next(t, rs.aliceSSE); r["id"] != float64(7) {
		t.Fatalf("alice got %v", r)
	}
}

// A prompt is relayed only while the driver is reading its session stream;
// once it left (e.g. acp-chat switched sessions) the stub answers instead.
func TestPromptNotRelayedToAStreamNobodyReads(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	rs.cancelDriver()
	waitUntil(t, func() bool { return !rs.h.srv.streamReading(rs.driver, "s1") })
	rs.h.postJSON(rs.aliceHdr, `{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"q"}]}}`)
	if r := next(t, rs.aliceSSE); r["id"] != float64(7) {
		t.Fatalf("alice got %v, want the stub answer", r)
	}
	mustNotContain(t, rs.h.out.String(), "relayed to the agent side")
}

// When the driver goes away, prompts it never answered get an error and its
// permission questions are withdrawn.
func TestDriverGoneFailsRelaysAndWithdrawsPermissions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, permReq)
	next(t, rs.aliceSSE) // the offered permission
	h.postJSON(rs.aliceHdr, `{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"q"}]}}`)
	h.do(http.MethodDelete, map[string]string{headerConnectionID: rs.driver}).Body.Close()

	r := next(t, rs.aliceSSE)
	if r["id"] != float64(7) || r["error"] == nil {
		t.Fatalf("alice got %v, want an error answer", r)
	}
	if n := len(h.srv.pendingPermissions("s1")); n != 0 {
		t.Errorf("pending permissions after the driver left = %d", n)
	}
	h.srv.relayMu.Lock()
	left := len(h.srv.relays) + len(h.srv.perms)
	h.srv.relayMu.Unlock()
	if left != 0 {
		t.Errorf("relay entries left = %d", left)
	}
}

// A prompt sent while another turn runs waits its turn: the running turn
// keeps its own end and usage, and the queued prompt's turn starts when it
// ends.
func TestOverlappingPromptsQueueTheirTurns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	userMsg := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"typed"}}}}`
	turnEnd := func(total int) string {
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": "s1", "update": map[string]any{
			"sessionUpdate": "session_info_update",
			"_meta":         map[string]any{"entire": map[string]any{"turnEnd": map[string]any{"stopReason": "end_turn", "response": map[string]any{"usage": map[string]any{"totalTokens": total}}}}},
		}}})
		return string(b)
	}
	// The "hello" chunk opened a turn without a prompt; end it first.
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)

	h.postJSON(rs.driverHdr, userMsg) // peyton's typed prompt: turn 2
	h.postJSON(rs.aliceHdr, `{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"from alice"}]}}`)
	h.postJSON(rs.driverHdr, chunk("s1", "working on typed"))
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"end_turn"}}`)
	before := len(h.out.String())
	h.postJSON(rs.driverHdr, turnEnd(105))
	mustContain(t, h.out.String()[before:], `↳ turn 2: @peyton (iss=https://entire.io) asked "typed"`)
	h.postJSON(rs.driverHdr, chunk("s1", "working on alice's"))
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"relay-1","result":{"stopReason":"end_turn"}}`)
	h.postJSON(rs.driverHdr, turnEnd(7))

	var ss []struct {
		Turns []struct {
			StopReason string `json:"stopReason"`
			By         string `json:"by"`
			Usage      struct {
				Total int `json:"totalTokens"`
			} `json:"usage"`
		} `json:"turns"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil {
		t.Fatal(err)
	}
	turns := ss[0].Turns
	if len(turns) != 3 {
		t.Fatalf("turns = %+v, want 3 (no extra turn for alice's)", turns)
	}
	if turns[1].By != "@peyton (iss=https://entire.io)" || turns[1].StopReason != "end_turn" || turns[1].Usage.Total != 105 {
		t.Errorf("typed turn = %+v", turns[1])
	}
	if turns[2].By != "@alice (iss=https://entire.io)" || turns[2].StopReason != "end_turn" || turns[2].Usage.Total != 7 {
		t.Errorf("alice's turn = %+v", turns[2])
	}
}

// A replay whose client went away does not leave the session "replaying"
// (which would stop every later turn from being recorded).
func TestReplayFlagClearedWhenReplayerLeaves(t *testing.T) {
	h := newHarness(t)
	a := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(a, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"start","method":"session/load"}}}}}}`)
	h.do(http.MethodDelete, map[string]string{headerConnectionID: a[headerConnectionID]}).Body.Close()
	b := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "s1"}
	h.postJSON(b, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"new"}}}}`)
	mustContain(t, h.out.String(), "turn 1 started in s1")
}

// Secrets in mcpServers are redacted wherever they appear, e.g. in the
// session request a mirroring client forwards inside _meta.entire.agent.
func TestNestedMcpServerSecretsRedacted(t *testing.T) {
	raw := json.RawMessage(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"agent":{"sessionParams":{"cwd":"/x","mcpServers":[{"name":"gh","command":"x","env":[{"name":"GITHUB_TOKEN","value":"sekret-1"}],"headers":[{"name":"Authorization","value":"Bearer sekret-2"}]}]}}}}}}}`)
	out, _ := abbreviateJSON(raw)
	if strings.Contains(string(out), "sekret") {
		t.Errorf("secret survived: %s", out)
	}
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition never held")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A live view of a parent session opened late is offered its subagents'
// pending permission questions too.
func TestPendingSubagentPermissionOfferedToParentView(t *testing.T) {
	h := newLiveHarness(t)
	driver := h.initializeDriver()
	hdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(hdr, chunk("s1", "hello"))
	h.postJSON(hdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"explorer"}}}`)
	h.postJSON(map[string]string{headerConnectionID: driver, headerSessionID: "k1"}, strings.Replace(permReq, `"sessionId":"s1"`, `"sessionId":"k1"`, 1))
	if got := h.srv.pendingPermissions("s1"); len(got) != 1 {
		t.Fatalf("pending for the parent view = %d, want the subagent's 1", len(got))
	}
}

func turnsOf(t *testing.T, h *harness) (status string, turns []struct {
	StopReason string `json:"stopReason"`
	By         string `json:"by"`
}) {
	t.Helper()
	var ss []struct {
		Status string `json:"status"`
		Turns  []struct {
			StopReason string `json:"stopReason"`
			By         string `json:"by"`
		} `json:"turns"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) == 0 {
		t.Fatalf("sessions: %v", err)
	}
	return ss[0].Status, ss[0].Turns
}

const alicePrompt = `{"jsonrpc":"2.0","id":7,"method":"session/prompt","params":{"sessionId":"s1","prompt":[{"type":"text","text":"from alice"}]}}`

// A relayed prompt the driver refuses (an error answer) ends its turn, so
// the session does not stay "active" and later prompts are not queued
// behind it.
func TestRefusedRelayEndsItsTurn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	h.postJSON(rs.aliceHdr, alicePrompt)
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"relay-1","error":{"code":-32002,"message":"acp-chat switched to another session"}}`)
	status, turns := turnsOf(t, h)
	if status != "idle" || len(turns) != 2 || turns[1].StopReason != "error" {
		t.Fatalf("status %s turns %+v", status, turns)
	}
}

// Refused while still queued: the queued prompt is dropped, and nothing
// starts when the running turn ends.
func TestRefusedQueuedRelayIsDequeued(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"typed"}}}}`)
	h.postJSON(rs.aliceHdr, alicePrompt)
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"relay-1","error":{"code":-32002,"message":"no"}}`)
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"end_turn"}}`)
	status, turns := turnsOf(t, h)
	if status != "idle" || len(turns) != 2 {
		t.Fatalf("status %s turns %+v, want the typed turn last and nothing started", status, turns)
	}
}

// The stub's answer to a prompt queued behind a running turn drops that
// prompt; it does not end the running turn.
func TestStubAnswerKeepsTheRunningTurn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	rs.cancelDriver() // not reading: prompts get the stub
	waitUntil(t, func() bool { return !h.srv.streamReading(rs.driver, "s1") })
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"typed"}}}}`)
	h.postJSON(rs.aliceHdr, alicePrompt)
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"max_tokens"}}`)
	_, turns := turnsOf(t, h)
	if len(turns) != 2 || turns[1].By != "@peyton (iss=https://entire.io)" || turns[1].StopReason != "max_tokens" {
		t.Fatalf("turns %+v", turns)
	}
}

// A subagent's permission question answered from the parent's view
// reaches the driver on the stream it reads (the parent's).
func TestSubagentPermissionAnswerReachesDriver(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"explorer"}}}`)
	next(t, rs.aliceSSE) // the spawn update
	sub := map[string]string{headerConnectionID: rs.driver, headerSessionID: "k1"}
	h.postJSON(sub, strings.Replace(permReq, `"sessionId":"s1"`, `"sessionId":"k1"`, 1))
	if m := next(t, rs.aliceSSE); m["id"] != "perm-1" {
		t.Fatalf("alice got %v", m)
	}
	h.postJSON(rs.aliceHdr, `{"jsonrpc":"2.0","id":"perm-1","result":{"outcome":{"outcome":"selected","optionId":"allow"}}}`)
	if r := next(t, rs.driverStream); r["id"] != "p1" {
		t.Fatalf("driver got %v", r)
	}
}

// When the driver stops reading a session's stream, relayed prompts it
// had not answered there fail, so their prompters stop waiting.
func TestDriverLeavingTheStreamFailsItsRelays(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	h.postJSON(rs.aliceHdr, alicePrompt)
	next(t, rs.driverStream) // user_message_chunk
	next(t, rs.driverStream) // relay-1
	rs.cancelDriver()
	if r := next(t, rs.aliceSSE); r["id"] != float64(7) || r["error"] == nil {
		t.Fatalf("alice got %v, want an error answer", r)
	}
	if status, _ := turnsOf(t, h); status != "idle" {
		t.Errorf("status %s", status)
	}
}

// A prompt queued behind a running turn is recorded with
// _meta.entire.queued, so viewers do not show it as ending that turn.
func TestQueuedPromptIsMarked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx) // the "hello" chunk left a turn running
	rs.h.postJSON(rs.aliceHdr, alicePrompt)
	if m := next(t, rs.driverStream); !strings.Contains(mustJSONString(m), `"queued":true`) {
		t.Fatalf("relayed user message = %v", m)
	}

	idle := newRelaySetup(t, ctx)
	idle.h.postJSON(idle.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	idle.h.postJSON(idle.aliceHdr, alicePrompt)
	if m := next(t, idle.driverStream); strings.Contains(mustJSONString(m), `"queued"`) {
		t.Fatalf("idle session, yet marked queued: %v", m)
	}
}

// A driver that stops reading between the "is it reading" check and the
// relay being stored leaves no relay behind: the prompt gets the stub's
// answer instead.
func TestRelayToAStreamThatJustEndedIsNotLeft(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	relayCheckedHook = func() {
		// A session switch: the driver moves to s2's stream and stays
		// connected, so no disconnect cleanup will come for s1's relays.
		h.openStream(ctx, rs.driver, "s2")
		waitUntil(t, func() bool { return h.srv.streamReading(rs.driver, "s2") })
		rs.cancelDriver()
		waitUntil(t, func() bool { return !h.srv.streamReading(rs.driver, "s1") })
	}
	defer func() { relayCheckedHook = nil }()
	h.postJSON(rs.aliceHdr, alicePrompt)
	if r := next(t, rs.aliceSSE); r["id"] != float64(7) {
		t.Fatalf("alice got %v", r)
	}
	expectNone(t, rs.aliceSSE, "a second answer")
	h.srv.relayMu.Lock()
	left := len(h.srv.relays)
	h.srv.relayMu.Unlock()
	if left != 0 {
		t.Errorf("relays left = %d", left)
	}
}

// A queued prompt whose turn would start during a history replay waits for
// the replay to end: it is not dropped, and the ended turn keeps its own
// sender and prompt.
func TestQueuedPromptWaitsOutAReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx)
	h := rs.h
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`)
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"typed"}}}}`)
	h.postJSON(rs.aliceHdr, alicePrompt) // queued behind "typed"
	replay := func(state string) string {
		return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"` + state + `","method":"session/load"}}}}}}`
	}
	h.postJSON(rs.driverHdr, replay("start"))
	h.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"end_turn"}}`)
	_, turns := turnsOf(t, h)
	if len(turns) != 2 || turns[1].By != "@peyton (iss=https://entire.io)" {
		t.Fatalf("during the replay: turns %+v (the ended turn must keep its sender)", turns)
	}
	h.postJSON(rs.driverHdr, replay("end"))
	status, turns := turnsOf(t, h)
	if status != "active" || len(turns) != 3 || turns[2].By != "@alice (iss=https://entire.io)" {
		t.Fatalf("after the replay: status %s turns %+v, want alice's queued turn running", status, turns)
	}
}

func replayMark(state string) string {
	return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"` + state + `","method":"session/load"}}}}}}`
}

// info is a session_info_update with the given _meta.entire.
func info(sess, entire string) string {
	return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"` + sess + `","update":{"sessionUpdate":"session_info_update","_meta":{"entire":` + entire + `}}}}`
}

const toolCompleted = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Run","status":"completed"}}}`
const toolPending = `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Run","status":"pending"}}}`

// /load of a session this server already tracks replays history it has:
// the replayed updates are logged, not recorded, counted or forwarded
// again, and tool state is left alone.
func TestReplayOfKnownSessionIsNotRecordedAgain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs := newRelaySetup(t, ctx) // history: one "hello" chunk
	h := rs.h
	h.postJSON(rs.driverHdr, toolCompleted)
	next(t, rs.aliceSSE) // the tool call, live
	h.postJSON(rs.driverHdr, replayMark("start"))
	h.postJSON(rs.driverHdr, chunk("s1", "hello"))
	h.postJSON(rs.driverHdr, toolPending)
	h.postJSON(rs.driverHdr, replayMark("end"))

	// Alice sees the replay markers, not the history a second time.
	for _, want := range []string{"start", "end"} {
		m := next(t, rs.aliceSSE)
		if !strings.Contains(mustJSONString(m), `"state":"`+want+`"`) {
			t.Fatalf("alice got %v, want the replay %s marker", m, want)
		}
	}
	var ss []struct {
		Updates   map[string]int `json:"updates"`
		ToolCalls map[string]struct {
			Status string `json:"status"`
		} `json:"toolCalls"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) != 1 {
		t.Fatal(err)
	}
	if ss[0].Updates["agent_message_chunk"] != 1 || ss[0].Updates["tool_call"] != 1 {
		t.Errorf("updates = %v, want the replay not counted", ss[0].Updates)
	}
	if st := ss[0].ToolCalls["t1"].Status; st != "completed" {
		t.Errorf("t1 status = %s, want completed (not reverted by the replay)", st)
	}
	mustContain(t, h.out.String(), "already tracked here")
}

// A replay is the only history of a session this server never saw (e.g.
// after it restarted): it is recorded and counted, but starts no turns.
func TestReplayOfNewSessionIsRecorded(t *testing.T) {
	h := newHarness(t)
	hdr := map[string]string{headerConnectionID: h.initializeDriver(), headerSessionID: "s1"}
	// An observer announces the session before its replay (Claude /resume).
	for _, entire := range []string{`{"observer":{"readOnly":true}}`, `{"agent":{"initialize":{"agentInfo":{"name":"Claude Code (hooks)"}}}}`} {
		h.postJSON(hdr, info("s1", entire)).Body.Close()
	}
	h.postJSON(hdr, replayMark("start"))
	h.postJSON(hdr, chunk("s1", "old answer"))
	h.postJSON(hdr, toolCompleted)
	h.postJSON(hdr, replayMark("end"))
	var ss []struct {
		Updates map[string]int `json:"updates"`
		Turns   []any          `json:"turns"`
	}
	if err := json.Unmarshal(h.srv.trk.snapshot(), &ss); err != nil || len(ss) != 1 {
		t.Fatal(err)
	}
	if ss[0].Updates["agent_message_chunk"] != 1 || len(ss[0].Turns) != 0 {
		t.Errorf("updates %v turns %v", ss[0].Updates, ss[0].Turns)
	}
}

// A permission question offered while a live view is being set up reaches
// it once, not from both the pending list and the live queue.
func TestPermissionOfferedDuringLiveSetupArrivesOnce(t *testing.T) {
	h := newLiveHarness(t)
	driver := h.initializeDriver()
	hdr := map[string]string{headerConnectionID: driver, headerSessionID: "s1"}
	h.postJSON(hdr, chunk("s1", "hello"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	liveSetupHook = func() { h.postJSON(hdr, permReq) } // offered in the gap
	defer func() { liveSetupHook = nil }()
	live, _ := h.openLive(ctx, "s1")
	next(t, live) // hello
	if m := next(t, live); m["id"] != "perm-1" {
		t.Fatalf("live got %v", m)
	}
	expectNone(t, live, "the same question again")
}
