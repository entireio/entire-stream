package acpdebug

import (
	"bufio"
	"context"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"
)

// openLiveTasks opens /debug/live and returns its task events' data.
func (h *liveHarness) openLiveTasks(ctx context.Context, session string) <-chan string {
	h.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.debugURL+"?session="+session, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	resp, err := h.client.Do(req) //nolint:bodyclose // closed by the reader goroutine
	if err != nil {
		h.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		h.t.Fatalf("live view status %d", resp.StatusCode)
	}
	ch := make(chan string, 64)
	go func() {
		defer close(ch)
		defer resp.Body.Close()
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 1<<20)
		event := ""
		for sc.Scan() {
			line := sc.Text()
			if ev, ok := strings.CutPrefix(line, "event: "); ok {
				event = ev
				continue
			}
			if d, ok := strings.CutPrefix(line, "data: "); ok && event == "task" {
				select {
				case ch <- d:
				case <-ctx.Done():
					return
				}
			}
			if line == "" {
				event = ""
			}
		}
	}()
	return ch
}

// waitTask waits for a task event containing all of want.
func waitTask(t *testing.T, ch <-chan string, want ...string) string {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case d, ok := <-ch:
			if !ok {
				t.Fatalf("live stream ended waiting for %q", want)
			}
			hit := true
			for _, w := range want {
				hit = hit && strings.Contains(d, w)
			}
			if hit {
				return d
			}
		case <-deadline:
			t.Fatalf("no task event with %q", want)
		}
	}
}

// launch is a Cursor-shaped subagent launch with toolCallId id in sess.
func launch(sess, id string) string {
	return `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"` + sess + `","update":{"sessionUpdate":"tool_call","toolCallId":"` + id + `","status":"in_progress","rawInput":{"_toolName":"task","prompt":"p","description":"d"}}}}`
}

var launchA = launch("p1", "A")

func TestTaskEventOnRecognition(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}}}`).Body.Close()
	tasks := h.openLiveTasks(ctx, "p1")
	h.postJSON(agent, launchA).Body.Close()
	waitTask(t, tasks, `"toolCallId":"A"`, `"status":"in_progress"`, `"version":1`)
	h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"completed"}}}`).Body.Close()
	waitTask(t, tasks, `"toolCallId":"A"`, `"status":"completed"`)
}

func TestTaskSnapshotOnAttach(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, launchA).Body.Close()
	waitTask(t, h.openLiveTasks(ctx, "p1"), `"toolCallId":"A"`)
}

func TestTaskEventOnDelete(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := h.initialize()
	agent := map[string]string{headerConnectionID: conn, headerSessionID: "p1"}
	h.postJSON(agent, launchA).Body.Close()
	tasks := h.openLiveTasks(ctx, "p1")
	waitTask(t, tasks, `"toolCallId":"A"`) // snapshot
	r := h.do(http.MethodDelete, map[string]string{headerConnectionID: conn})
	r.Body.Close()
	waitTask(t, tasks, `"abandoned":true`)
}

func TestTaskEventOnSessionClose(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, launchA).Body.Close()
	tasks := h.openLiveTasks(ctx, "p1")
	waitTask(t, tasks, `"toolCallId":"A"`)
	h.postJSON(agent, `{"jsonrpc":"2.0","id":7,"method":"session/close","params":{"sessionId":"p1"}}`).Body.Close()
	waitTask(t, tasks, `"abandoned":true`)
}

func TestACPClientGetsNoTaskFrames(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, launchA).Body.Close()
	other := h.initialize()
	h.postJSON(map[string]string{headerConnectionID: other}, `{"jsonrpc":"2.0","id":3,"method":"session/load","params":{"sessionId":"p1","cwd":"/","mcpServers":[]}}`).Body.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set(headerConnectionID, other)
	req.Header.Set(headerSessionID, "p1")
	resp, err := h.client.Do(req) //nolint:bodyclose // closed below
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	lines := make(chan string, 256)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(nil, 1<<20)
		defer close(lines)
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	done := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"completed"}}}`
	h.postJSON(agent, done).Body.Close()
	// Wait for the update, then a moment more for any stray task frame.
	deadline := time.After(3 * time.Second)
	sawUpdate := false
	for {
		select {
		case l, ok := <-lines:
			if !ok {
				t.Fatal("stream ended")
			}
			if strings.HasPrefix(l, "event: task") {
				t.Fatalf("ACP client got a task frame: %q", l)
			}
			if strings.Contains(l, `"status":"completed"`) {
				// The ACP stream carries the posted message byte for byte.
				if l != "data: "+done {
					t.Fatalf("ACP client got %q, want %q", l, "data: "+done)
				}
				if !sawUpdate {
					deadline = time.After(200 * time.Millisecond)
				}
				sawUpdate = true
			}
		case <-deadline:
			if !sawUpdate {
				t.Fatal("ACP client never got the tool update")
			}
			return
		}
	}
}

// alicePrompt (relay_fix_test.go) is alice's prompt in s1. The relay
// setup's first chunk opened turn 0, so end it first or her prompt queues.

// firstRelayID is the id the driver gets alice's first relayed prompt as.
const firstRelayID = "relay-1"

// relayStart ends turn 0, sends alice's prompt and waits until the driver
// gets it as relay-1 (her turn has started).
func relayStart(t *testing.T, lh *liveHarness, rs *relaySetup) {
	t.Helper()
	lh.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"turn-0","result":{"stopReason":"end_turn"}}`).Body.Close()
	lh.postJSON(rs.aliceHdr, alicePrompt).Body.Close()
	for range 10 {
		if m := next(t, rs.driverStream); m["id"] == firstRelayID {
			return
		}
	}
	t.Fatal("driver never got relay-1")
}

func TestTaskEventOnRelayErrorAnswer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lh := newLiveHarness(t)
	rs := newRelaySetupOn(t, ctx, lh.harness)
	tasks := lh.openLiveTasks(ctx, "s1")
	relayStart(t, lh, rs)
	lh.postJSON(rs.driverHdr, launch("s1", "A")).Body.Close() // in alice's turn
	waitTask(t, tasks, `"toolCallId":"A"`)
	lh.postJSON(rs.driverHdr, `{"jsonrpc":"2.0","id":"relay-1","error":{"code":-32603,"message":"refused"}}`).Body.Close()
	waitTask(t, tasks, `"toolCallId":"A"`, `"abandoned":true`)
}

func TestTaskEventWhenDriverStopsReading(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lh := newLiveHarness(t)
	lh.srv.grace = time.Minute // so only handleGet's cleanup (not the disconnect timer) can publish
	rs := newRelaySetupOn(t, ctx, lh.harness)
	tasks := lh.openLiveTasks(ctx, "s1")
	relayStart(t, lh, rs) // relay-1 in flight: its turn ends if the driver leaves
	lh.postJSON(rs.driverHdr, launch("s1", "A")).Body.Close()
	waitTask(t, tasks, `"toolCallId":"A"`)
	rs.cancelDriver() // handleGet's stream-end cleanup drops the relay
	waitTask(t, tasks, `"toolCallId":"A"`, `"abandoned":true`)
}

func TestTaskEventOnPromptResponseTurnEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lh := newLiveHarness(t)
	agent := map[string]string{headerConnectionID: lh.initialize(), headerSessionID: "p1"}
	lh.postJSON(agent, launchA).Body.Close() // agent output opens a turn
	tasks := lh.openLiveTasks(ctx, "p1")
	waitTask(t, tasks, `"toolCallId":"A"`)
	// A prompt response: no params, so the session comes from the header.
	lh.postJSON(agent, `{"jsonrpc":"2.0","id":"turn-1","result":{"stopReason":"cancelled"}}`).Body.Close()
	waitTask(t, tasks, `"toolCallId":"A"`, `"abandoned":true`)
}

// The disconnect timer's check publishes what changed meanwhile (there,
// dropRelays can end a turn). Record a change without any handler
// draining it, then let check run.
func TestDisconnectCheckPublishes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lh := newLiveHarness(t)
	lh.srv.grace = 10 * time.Millisecond
	agent := map[string]string{headerConnectionID: lh.initialize(), headerSessionID: "p1"}
	lh.postJSON(agent, chunk("p1", "hi")).Body.Close()
	tasks := lh.openLiveTasks(ctx, "p1")
	// The idle connection first: initialize is a POST, whose own drain
	// would publish the change below.
	c, ok := lh.srv.reg.lookup(lh.initialize())
	if !ok {
		t.Fatal("no connection")
	}
	m, raw := upd("p1", `{"sessionUpdate":"tool_call","toolCallId":"A","status":"in_progress","rawInput":{"_toolName":"task","prompt":"p"}}`)
	lh.srv.trk.observeForward(call{Conn: "x"}, m, raw, "p1")
	lh.srv.watchDisconnect(c)
	waitTask(t, tasks, `"toolCallId":"A"`)
}

func TestLogTagsSubagentCalls(t *testing.T) {
	h := newHarness(t)
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"tool_call","toolCallId":"toolu_launch0001","status":"in_progress","_meta":{"claudeCode":{"toolName":"Agent"}},"rawInput":{"prompt":"p"}}}}`).Body.Close()
	h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":{"sessionUpdate":"tool_call","toolCallId":"toolu_nested","status":"pending","_meta":{"claudeCode":{"toolName":"Read","parentToolUseId":"toolu_launch0001"}}}}}`).Body.Close()
	waitLog(t, h, "toolu_nested")
	// The nested call's own entry carries sub= (its header line precedes
	// the summary naming the call).
	if !regexp.MustCompile(`sub=unch0001[^\n]*\n[^\n]*toolu_nested`).MatchString(h.out.String()) {
		t.Errorf("nested call not tagged:\n%s", h.out.String())
	}
	if strings.Count(h.jsonl.String(), `"sub":"unch0001"`) < 2 {
		t.Error("JSONL entries lack the sub field")
	}
}

// A child session's live view gets its launching task's changes from the
// parent.
func TestTaskEventReachesChildLiveView(t *testing.T) {
	h := newLiveHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agent := map[string]string{headerConnectionID: h.initialize(), headerSessionID: "p1"}
	post := func(u string) {
		h.postJSON(agent, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"p1","update":`+u+`}}`).Body.Close()
	}
	post(agentLaunch("A"))
	post(agentChild("A", "kid1"))
	tasks := h.openLiveTasks(ctx, "kid1")
	waitTask(t, tasks, `"toolCallId":"A"`, `"childId":"kid1"`) // snapshot
	post(agentDone("A"))
	waitTask(t, tasks, `"toolCallId":"A"`, `"status":"completed"`, `"sessionId":"p1"`)
}
