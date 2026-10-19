package acpdebug

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

var (
	alice = identity{Key: "iss|alice", Label: "@alice"}
	bob   = identity{Key: "iss|bob", Label: "@bob"}
)

func newTestTracker() *tracker {
	clock := time.Unix(1_800_000_000, 0)
	return newTracker(func() time.Time { clock = clock.Add(time.Second); return clock })
}

// upd builds a raw session/update notification.
func upd(sess, u string) (message, []byte) {
	raw := []byte(fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":%q,"update":%s}}`, sess, u))
	var m message
	_ = json.Unmarshal(raw, &m)
	return m, raw
}

func req(id int, method, params string) (message, []byte) {
	raw := []byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":%q,"params":%s}`, id, method, params))
	var m message
	_ = json.Unmarshal(raw, &m)
	return m, raw
}

// feed sends an update and returns the joined events.
func feed(t *tracker, c call, sess, u string) string {
	m, raw := upd(sess, u)
	return strings.Join(t.observe(c, m, raw, sess), "\n")
}

func mustContain(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Fatalf("missing %q in:\n%s", w, got)
		}
	}
}

func mustNotContain(t *testing.T, got string, bad ...string) {
	t.Helper()
	for _, b := range bad {
		if strings.Contains(got, b) {
			t.Fatalf("unexpected %q in:\n%s", b, got)
		}
	}
}

func TestDifferentUserResumeIsFlagged(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/repo", call{Conn: "c1", Who: alice})
	m, raw := req(5, "session/resume", `{"sessionId":"s1","cwd":"/repo"}`)
	got := strings.Join(tr.observe(call{Conn: "c2", Who: bob}, m, raw, "s1"), "\n")
	mustContain(t, got,
		"⚠ session s1 resumed by @bob on c2 (owner @alice, created on c1)",
		"↻ session s1 resumed on c2 by @bob (stays on c1)")
}

func TestSameUserResumeOnNewConnectionIsNotAWarning(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/repo", call{Conn: "c1", Who: alice})
	m, raw := req(5, "session/load", `{"sessionId":"s1"}`)
	got := strings.Join(tr.observe(call{Conn: "c2", Who: alice}, m, raw, "s1"), "\n")
	mustContain(t, got, "↻ session s1 loaded on c2 by @alice")
	mustNotContain(t, got, "⚠")
}

// A viewer's DELETE must not end the owner's live session; the owner's must.
func TestViewerDeleteDoesNotEndOwnersSession(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/repo", call{Conn: "c1", Who: alice})
	m, raw := req(5, "session/resume", `{"sessionId":"s1","cwd":"/repo"}`)
	viewer := call{Conn: "c2", Who: bob}
	tr.observe(viewer, m, raw, "s1")
	tr.attachViewer("s1", viewer, false, false)
	feed(tr, viewer, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"x"}}`)

	got := strings.Join(tr.connDeleted("c2"), "\n")
	mustContain(t, got, "@bob stopped watching s1")
	mustNotContain(t, got, "ended")
	if ev := tr.connStreamGone("c2"); len(ev) != 0 {
		t.Fatalf("viewer's disconnect touched the owner's session: %v", ev)
	}
	mustContain(t, strings.Join(tr.connDeleted("c1"), "\n"), "■ session s1 ended: connection c1 deleted")
}

// Loading a session whose client is gone is a reconnect: the session moves to
// the loader's connection, so that connection's DELETE ends it.
func TestLoadOfDisconnectedSessionRehomesIt(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/repo", call{Conn: "c1", Who: alice})
	tr.connStreamGone("c1")
	m, raw := req(5, "session/load", `{"sessionId":"s1"}`)
	mustContain(t, strings.Join(tr.observe(call{Conn: "c2", Who: alice}, m, raw, "s1"), "\n"),
		"↻ session s1 loaded on c2 by @alice (was on c1)")
	mustContain(t, strings.Join(tr.connDeleted("c2"), "\n"), "■ session s1 ended: connection c2 deleted")
}

// A failing reason that replaces "unspecified" on a duplicate turn end is
// still counted.
func TestLateFailingStopReasonIsCounted(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	feed(tr, c, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"a"}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"state_update","state":"idle"}`)
	m, raw := message{ID: json.RawMessage("3"), Result: json.RawMessage(`{"stopReason":"max_tokens"}`)}, []byte(`{"jsonrpc":"2.0","id":3,"result":{"stopReason":"max_tokens"}}`)
	mustContain(t, strings.Join(tr.observe(c, m, raw, "s1"), "\n"), "✗ turn 1 in s1 stopped: max_tokens")
	if f := tr.sessions["s1"].Failures; f != 1 {
		t.Fatalf("failures = %d, want 1", f)
	}
}

// A subagent that reports it is still running keeps its session open.
func TestRunningSubagentStateDoesNotEndChild(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	got := feed(tr, c, "p1", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"k1","state":"running"}`)
	mustContain(t, got, "● subagent k1 running")
	mustNotContain(t, got, "■")
	got = feed(tr, c, "p1", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"k1","state":"completed"}`)
	mustContain(t, got, "■ session k1 ended: subagent completed")
}

func TestOwnershipWarningOncePerCaller(t *testing.T) {
	tr := newTestTracker()
	feed(tr, call{Conn: "c1", Who: alice}, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"a"}}`)
	first := feed(tr, call{Conn: "c1", Who: bob}, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"b"}}`)
	second := feed(tr, call{Conn: "c1", Who: bob}, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"c"}}`)
	mustContain(t, first, "updated by @bob")
	mustNotContain(t, second, "⚠")
}

// The agent-side flow entire stream will use: no session/new, just updates.
func TestAgentSideTurnLifecycle(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice, Proto: "HTTP/1.1"}
	mustContain(t, feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"fix it"}}`),
		"● session s1 first seen via session/update from @alice on c1",
		`● turn 1 started in s1 (prompt from @alice: "fix it")`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"go test","status":"pending"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t2","title":"read","status":"pending"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed"}`)
	mustContain(t, feed(tr, c, "s1", `{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`),
		"⚠ turn 1 ended with unfinished tool calls: t2(pending)",
		"◆ turn 1 ended (end_turn), s1 waiting for input")
	mustContain(t, feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"again"}}`),
		"turn 2 started")
}

func TestPromptResponseEndsTurn(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"x"}}`)
	var m message
	raw := []byte(`{"jsonrpc":"2.0","id":2,"result":{"stopReason":"refusal"}}`)
	_ = json.Unmarshal(raw, &m)
	mustContain(t, strings.Join(tr.observe(c, m, raw, "s1"), "\n"),
		"✗ turn 1 in s1 stopped: refusal", "◆ turn 1 ended (refusal)")
}

func TestFailuresAreMarked(t *testing.T) {
	cases := []struct{ name, update, want string }{
		{"tool failed", `{"sessionUpdate":"tool_call","toolCallId":"t1","name":"Bash","status":"failed"}`, "✗ tool call t1 Bash failed"},
		{"subagent failed", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"k1","state":"failed"}`, "✗ subagent k1 failed"},
		{"async task failed", `{"sessionUpdate":"async_task_state_update","asyncTaskId":"a1","state":"failed"}`, "✗ async_task_state_update a1 failed"},
		{"compaction failed", `{"sessionUpdate":"compaction_update","compactionId":"cmp1","status":"failed"}`, "✗ compaction_update cmp1 failed"},
		{"error notice", `{"sessionUpdate":"notice","severity":"error","title":"rate limited"}`, "✗ notice: rate limited"},
		{"error stop reason", `{"sessionUpdate":"state_update","state":"idle","stopReason":"error"}`, "✗ turn 1 in s1 stopped: error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mustContain(t, feed(newTestTracker(), call{Conn: "c1", Who: alice}, "s1", tc.update), tc.want)
		})
	}
	var m message
	raw := []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32603,"message":"boom"}}`)
	_ = json.Unmarshal(raw, &m)
	mustContain(t, strings.Join(newTestTracker().observe(call{Who: alice}, m, raw, ""), "\n"), "✗ error response id=7: -32603 boom")
}

func TestConsistencyWarnings(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	mustContain(t, feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"ghost","status":"completed"}`),
		"⚠ tool_call_update for unannounced tool call ghost")
	mustContain(t, feed(tr, c, "s1", `{"sessionUpdate":"brand_new_thing"}`),
		`⚠ unrecognized sessionUpdate "brand_new_thing" (logged raw)`)
	m, raw := req(9, "session/close", `{"sessionId":"s1"}`)
	tr.observe(c, m, raw, "s1")
	mustContain(t, feed(tr, c, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"late"}}`),
		"⚠ update for closed session s1")
}

func TestSubagentsAndSkills(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	mustContain(t, feed(tr, c, "p1", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Skill","status":"completed","_meta":{"claudeCode":{"toolName":"Skill"},"air":{"skill":{"name":"brainstorming"}}}}`),
		"● skill brainstorming invoked (t1)")
	feed(tr, c, "p1", `{"sessionUpdate":"tool_call","toolCallId":"t2","title":"Investigate","status":"in_progress","_meta":{"claudeCode":{"toolName":"Agent"},"air":{"subagent":true}}}`)
	mustContain(t, feed(tr, c, "p1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"Test investigator","task":"find the flake"}`),
		`● subagent k1 "Test investigator" spawned by p1`)
	// RFD shape for a second child.
	feed(tr, c, "p1", `{"sessionUpdate":"subagent_update","sessionId":"k2","title":"Doc writer"}`)
	feed(tr, c, "k1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"looking"}}`)
	feed(tr, c, "p1", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"k1","state":"completed"}`)

	tr.mu.Lock()
	k1 := tr.sessions["k1"]
	k1Status, k1Stop := k1.Status, k1.Turns[len(k1.Turns)-1].StopReason
	tr.mu.Unlock()
	if k1Status != statusEnded || k1Stop != "completed" {
		t.Fatalf("child after completion: status=%s stop=%s", k1Status, k1Stop)
	}
	if !tr.isChildOf("k1", "p1") || tr.isChildOf("p1", "k1") {
		t.Fatal("isChildOf")
	}
	if got := tr.label("k1"); got != `p1 › k1 "Test investigator"` {
		t.Fatalf("label = %q", got)
	}
	tr.mu.Lock()
	sum := strings.Join(tr.summaryLocked(tr.sessions["p1"]), "\n")
	tr.mu.Unlock()
	mustContain(t, sum,
		"skills: brainstorming=1",
		`subagents: k1 "Test investigator" (completed), k2 "Doc writer" (running)`,
		"tools: Agent=1 Skill=1",
		"_meta namespaces: air=2 claudeCode=2")
}

func TestConnectionEndings(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/a", call{Conn: "c1", Who: alice})
	tr.created("s2", "/b", call{Conn: "c2", Who: alice})

	got := strings.Join(tr.connDeleted("c1"), "\n")
	mustContain(t, got, "■ session s1 ended: connection c1 deleted", "owner @alice", "turns: 0")
	mustNotContain(t, got, "s2")

	mustContain(t, strings.Join(tr.connStreamGone("c2"), "\n"),
		"⚠ session s2: client disconnected from c2 without DELETE")
	mustContain(t, strings.Join(tr.finalSummaries(), "\n"), "■ session s2 still disconnected at shutdown")
}

func TestHistoryAndList(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/repo", call{Conn: "c1", Who: alice})
	tr.created("s2", "/other", call{Conn: "c1", Who: alice})
	_, raw := upd("s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}`)
	m, _ := upd("s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}`)
	tr.observe(call{Conn: "c1", Who: alice}, m, raw, "s1")

	h := tr.history("s1")
	if len(h) != 1 || string(h[0]) != string(raw) {
		t.Fatalf("history = %q", h)
	}
	if l := tr.list("/repo"); len(l) != 1 || l[0].SessionID != "s1" {
		t.Fatalf("list(/repo) = %+v", l)
	}
	if l := tr.list(""); len(l) != 2 {
		t.Fatalf("list() = %+v", l)
	}
}

func TestSubagentStateWithoutIDIsWarnedNotTracked(t *testing.T) {
	tr := newTestTracker()
	got := feed(tr, call{Conn: "c1", Who: alice}, "p1", `{"sessionUpdate":"subagent_state_update","state":"completed"}`)
	mustContain(t, got, "⚠ subagent_state_update without subagentSessionId")
	tr.mu.Lock()
	_, created := tr.sessions[""]
	tr.mu.Unlock()
	if created {
		t.Fatal("created a session with an empty ID")
	}
}

// --- closed/ended sessions are terminal until load/resume ---

func statusOf(tr *tracker, id string) string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.sessions[id].Status
}

func snapOf(tr *tracker, id string) session {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return *tr.sessions[id]
}

func closeSession(tr *tracker, c call, id string) string {
	m, raw := req(99, "session/close", fmt.Sprintf(`{"sessionId":%q}`, id))
	return strings.Join(tr.observe(c, m, raw, id), "\n")
}

const userChunk = `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"late"}}`

func TestClosedSessionStaysClosedOnLateTraffic(t *testing.T) {
	c := call{Conn: "c1", Who: alice}
	tr := newTestTracker()
	tr.created("s1", "/r", c)
	mustContain(t, closeSession(tr, c, "s1"), "■ session s1 closed: closed by @alice")

	mustContain(t, feed(tr, c, "s1", userChunk), "⚠ update for closed session s1")
	if got := statusOf(tr, "s1"); got != statusClosed {
		t.Fatalf("status after late chunk = %s", got)
	}
	feed(tr, c, "s1", `{"sessionUpdate":"state_update","state":"running"}`)
	if got := statusOf(tr, "s1"); got != statusClosed {
		t.Fatalf("status after non-idle state_update = %s", got)
	}
	// The conn is then deleted: no second ■ and no second summary.
	got := strings.Join(tr.connDeleted("c1"), "\n")
	mustNotContain(t, got, "■", "owner @alice")
	if ev := tr.finalSummaries(); len(ev) != 0 {
		t.Fatalf("closed session summarized at shutdown: %v", ev)
	}
}

func TestPromptAfterCloseWarnsAndKeepsStatus(t *testing.T) {
	for _, end := range []string{statusClosed, statusEnded} {
		t.Run(end, func(t *testing.T) {
			c := call{Conn: "c1", Who: alice}
			tr := newTestTracker()
			tr.created("s1", "/r", c)
			if end == statusClosed {
				closeSession(tr, c, "s1")
			} else {
				tr.connDeleted("c1")
			}
			before := snapOf(tr, "s1").Warnings
			m, raw := req(3, "session/prompt", `{"sessionId":"s1","prompt":[]}`)
			got := strings.Join(tr.observe(c, m, raw, "s1"), "\n")
			mustContain(t, got, "⚠ prompt for "+end+" session s1")
			s := snapOf(tr, "s1")
			if s.Status != end || s.Warnings != before+1 {
				t.Fatalf("status=%s warnings %d->%d", s.Status, before, s.Warnings)
			}
			if len(s.Turns) != 1 {
				t.Fatalf("turn not recorded: %d", len(s.Turns))
			}
			if _, w := s.Writers["c1"]; w {
				t.Fatal("prompt re-added a writer to an ended session")
			}
		})
	}
}

const observerHello = `{"sessionUpdate":"session_info_update","_meta":{"entire":{"observer":{"readOnly":true}}}}`

// An observer announcing its closed session again (a resume, or the
// observer restarted on a new connection) makes it live: no warnings, and
// later updates are recorded; the new connection may close it again. A
// client's closed session is not reopened that way.
func TestObserverAnnouncementReopensItsClosedSession(t *testing.T) {
	tr := newTestTracker()
	first := call{Conn: "c1", Who: anonymous}
	feed(tr, first, "s1", observerHello)
	feed(tr, first, "s1", txtU("before"))
	closeSession(tr, first, "s1")
	before := snapOf(tr, "s1")

	restarted := call{Conn: "c2", Who: anonymous}
	ev := feed(tr, restarted, "s1", observerHello)
	mustContain(t, ev, "session s1 reopened by its observer after it closed")
	mustNotContain(t, ev, "⚠")
	ev = feed(tr, restarted, "s1", txtU("after"))
	mustNotContain(t, ev, "⚠")
	s := snapOf(tr, "s1")
	if s.Status != statusIdle || s.Warnings != before.Warnings {
		t.Fatalf("status %s, warnings %d -> %d", s.Status, before.Warnings, s.Warnings)
	}
	var texts []string
	for _, x := range replayTexts(tr.history("s1")) {
		if x != "" {
			texts = append(texts, x)
		}
	}
	if !reflect.DeepEqual(texts, []string{"before", "after"}) {
		t.Fatalf("history texts = %q", texts)
	}
	if tr.refusesControl("s1", "c2", "session/close") || !tr.refusesControl("s1", "c1", "session/close") {
		t.Fatal("only the restarted observer's connection may close the session")
	}
	// An ordinary client's closed session is neither reopened nor made
	// read-only (which would let a second announcement reopen it).
	c := call{Conn: "c3", Who: alice}
	tr.created("s2", "/r", c)
	closeSession(tr, c, "s2")
	for range 2 {
		mustNotContain(t, feed(tr, restarted, "s2", observerHello), "reopened")
	}
	if s := snapOf(tr, "s2"); s.Status != statusClosed || s.ReadOnly {
		t.Fatalf("client session: status %s, readOnly %v", s.Status, s.ReadOnly)
	}
}

func TestUpdateToEndedSessionDoesNotReAddWriter(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice})
	closeSession(tr, call{Conn: "c1", Who: alice}, "s1")
	feed(tr, call{Conn: "c2", Who: alice}, "s1", userChunk)
	if w := snapOf(tr, "s1").Writers; len(w) != 0 {
		t.Fatalf("writers = %v", w)
	}
}

func TestDefaultMethodCreatesAndTouchesSession(t *testing.T) {
	tr := newTestTracker()
	m, raw := req(4, "session/set_mode", `{"sessionId":"s1","modeId":"x"}`)
	got := strings.Join(tr.observe(call{Conn: "c1", Who: alice, Proto: "HTTP/2.0"}, m, raw, "s1"), "\n")
	mustContain(t, got, "● session s1 first seen via")
	s := snapOf(tr, "s1")
	if s.Protocols["HTTP/2.0"] != 1 {
		t.Fatalf("protocols = %v", s.Protocols)
	}
	// A different identity addressing it later gets the ownership warning.
	m, raw = req(5, "session/set_mode", `{"sessionId":"s1"}`)
	mustContain(t, strings.Join(tr.observe(call{Conn: "c2", Who: bob}, m, raw, "s1"), "\n"),
		"⚠ session s1 addressed by @bob on c2 (owner @alice, created on c1)")
}

func TestPostedResponsesTouchTheirSession(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice})
	var m message
	raw := []byte(`{"jsonrpc":"2.0","id":2,"result":{"stopReason":"end_turn"}}`)
	_ = json.Unmarshal(raw, &m)
	got := strings.Join(tr.observe(call{Conn: "c2", Who: bob, Proto: "HTTP/1.1"}, m, raw, "s1"), "\n")
	mustContain(t, got, "⚠ session s1", "by @bob on c2 (owner @alice, created on c1)")
	if p := snapOf(tr, "s1").Protocols["HTTP/1.1"]; p != 1 {
		t.Fatalf("protocol not recorded: %d", p)
	}

	// A result without a stopReason still touches the session.
	raw = []byte(`{"jsonrpc":"2.0","id":3,"result":{}}`)
	_ = json.Unmarshal(raw, &m)
	tr.observe(call{Conn: "c2", Who: bob, Proto: "HTTP/1.1"}, m, raw, "s1")
	if p := snapOf(tr, "s1").Protocols["HTTP/1.1"]; p != 2 {
		t.Fatalf("protocol count = %d", p)
	}

	// Error responses touch and count a failure.
	tr2 := newTestTracker()
	tr2.created("s1", "/r", call{Conn: "c1", Who: alice})
	raw = []byte(`{"jsonrpc":"2.0","id":7,"error":{"code":-32603,"message":"boom"}}`)
	_ = json.Unmarshal(raw, &m)
	got = strings.Join(tr2.observe(call{Conn: "c2", Who: bob}, m, raw, "s1"), "\n")
	mustContain(t, got, "✗ error response id=7: -32603 boom", "by @bob on c2")
	if s := snapOf(tr2, "s1"); s.Failures != 1 || s.Warnings != 1 {
		t.Fatalf("failures=%d warnings=%d", s.Failures, s.Warnings)
	}
}

func TestLoadOfUnknownSessionDoesNotMakeAWriter(t *testing.T) {
	tr := newTestTracker()
	m, raw := req(5, "session/load", `{"sessionId":"ghost"}`)
	got := strings.Join(tr.observe(call{Conn: "c1", Who: alice, Proto: "HTTP/1.1"}, m, raw, "ghost"), "\n")
	mustContain(t, got, "⚠ session/load of unknown session ghost (a real agent would error)")
	mustNotContain(t, got, "owner @alice, created")
	s := snapOf(tr, "ghost")
	if s.Owner.Key != alice.Key || len(s.Writers) != 0 || s.Protocols["HTTP/1.1"] != 1 || s.Warnings != 1 {
		t.Fatalf("owner=%v writers=%v protocols=%v warnings=%d", s.Owner, s.Writers, s.Protocols, s.Warnings)
	}
}

func TestExpiredCredentialWarnsOncePerSessionAndIdentity(t *testing.T) {
	tr := newTestTracker()
	exp := identity{Key: "iss|old", Label: "@old", Expired: true}
	c := call{Conn: "c1", Who: exp}
	chunk := `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"a"}}`
	mustContain(t, feed(tr, c, "s1", chunk), "⚠ credential for @old is expired")
	mustNotContain(t, feed(tr, c, "s1", chunk), "expired")
	// A different session warns again.
	mustContain(t, feed(tr, c, "s2", chunk), "⚠ credential for @old is expired")
	if w := snapOf(tr, "s1").Warnings; w != 1 {
		t.Fatalf("warnings = %d", w)
	}
}

func TestIdentityExpiredAlwaysInJSON(t *testing.T) {
	b, _ := json.Marshal(alice)
	mustContain(t, string(b), `"expired":false`)
}

// --- viewers, targets, forwarding ---

func targetMap(ts []target) map[string]target {
	m := map[string]target{}
	for _, x := range ts {
		m[x.Conn] = x
	}
	return m
}

func observeUpd(tr *tracker, c call, sess, u string) []target {
	m, raw := upd(sess, u)
	_, fwd := tr.observeForward(c, m, raw, sess)
	return fwd
}

const textChunk = `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"x"}}`

func TestViewerTargetsAndExclusions(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice}) // c1 is a writer
	tr.attachViewer("s1", call{Conn: "c2", Who: bob}, false, false)

	got := targetMap(observeUpd(tr, call{Conn: "c1", Who: alice}, "s1", textChunk))
	if len(got) != 1 || !got["c2"].Always || got["c2"].Key != "s1" {
		t.Fatalf("targets from writer = %+v", got)
	}
	got = targetMap(observeUpd(tr, call{Conn: "c2", Who: bob}, "s1", textChunk))
	if len(got) != 1 || got["c1"].Always || got["c1"].Key != "s1" {
		t.Fatalf("targets from viewer = %+v", got)
	}
	if f := snapOf(tr, "s1").Forwarded; f != 2 {
		t.Fatalf("forwarded = %d", f)
	}
}

func TestAncestorParticipantsReceiveChildUpdates(t *testing.T) {
	tr := newTestTracker()
	tr.created("p1", "/r", call{Conn: "c1", Who: alice})
	tr.attachViewer("p1", call{Conn: "c3", Who: bob}, false, false)
	feed(tr, call{Conn: "c1", Who: alice}, "p1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"n"}`)

	got := targetMap(observeUpd(tr, call{Conn: "c9", Who: alice}, "k1", textChunk))
	if got["c3"].Key != "p1" || !got["c3"].Always {
		t.Fatalf("ancestor viewer target = %+v", got["c3"])
	}
	if got["c1"].Key != "k1" && got["c1"].Key != "p1" {
		t.Fatalf("writer target = %+v", got["c1"])
	}
	if _, self := got["c9"]; self {
		t.Fatal("sender targeted")
	}
}

func TestReplayAndLiveAreExactlyOnce(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice})
	if fwd := observeUpd(tr, call{Conn: "c1", Who: alice}, "s1", textChunk); len(fwd) != 0 {
		t.Fatalf("targets before attach = %+v", fwd)
	}
	hist, ev, _ := tr.attachViewer("s1", call{Conn: "c2", Who: bob}, true, false)
	mustContain(t, strings.Join(ev, "\n"), "● @bob watching s1 on c2 (live updates forwarded)")
	if len(hist) != 1 {
		t.Fatalf("replay = %d", len(hist))
	}
	fwd := observeUpd(tr, call{Conn: "c1", Who: alice}, "s1", textChunk)
	if len(fwd) != 1 || fwd[0].Conn != "c2" {
		t.Fatalf("targets after attach = %+v", fwd)
	}
	if h := tr.history("s1"); len(h) != 2 {
		t.Fatalf("history = %d", len(h))
	}
	// Re-attaching does not duplicate the viewer event.
	_, ev, _ = tr.attachViewer("s1", call{Conn: "c2", Who: bob}, false, false)
	if len(ev) != 0 {
		t.Fatalf("re-attach events = %v", ev)
	}
}

func TestPromptUpdatesRecordAndForward(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice})
	tr.attachViewer("s1", call{Conn: "c2", Who: bob}, false, false)
	raws, fwd, _ := tr.promptUpdates("s1", call{Conn: "c1", Who: alice},
		json.RawMessage(`{"sessionId":"s1","prompt":[{"type":"text","text":"a"},{"type":"text","text":"b"}]}`))
	if len(raws) != 2 || len(fwd) != 1 || fwd[0].Conn != "c2" {
		t.Fatalf("raws=%d fwd=%+v", len(raws), fwd)
	}
	for _, r := range raws {
		mustContain(t, string(r), `"sessionUpdate":"user_message_chunk"`, `"sessionId":"s1"`)
	}
	if h := tr.history("s1"); len(h) != 2 || string(h[0]) != string(raws[0]) {
		t.Fatalf("history = %q", h)
	}
	if f := snapOf(tr, "s1").Forwarded; f != 2 {
		t.Fatalf("forwarded = %d", f)
	}
	if r, f, _ := tr.promptUpdates("s1", call{Conn: "c1"}, json.RawMessage(`{"prompt":[]}`)); r != nil || f != nil {
		t.Fatal("empty prompt produced updates")
	}
}

func TestCloseClearsParticipantsAndDeleteRemovesViewer(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("s1", "/r", c)
	tr.attachViewer("s1", call{Conn: "c2", Who: bob}, false, false)
	closeSession(tr, c, "s1")
	if s := snapOf(tr, "s1"); len(s.Viewers) != 0 || len(s.Writers) != 0 {
		t.Fatalf("viewers=%v writers=%v", s.Viewers, s.Writers)
	}

	tr = newTestTracker()
	tr.created("s1", "/r", c)
	tr.attachViewer("s1", call{Conn: "c2", Who: bob}, false, false)
	mustContain(t, strings.Join(tr.connDeleted("c2"), "\n"), "● @bob stopped watching s1 (connection deleted)")
	if v := snapOf(tr, "s1").Viewers; len(v) != 0 {
		t.Fatalf("viewers = %v", v)
	}
}

// --- remaining lifecycle coverage ---

func TestCancelAuthenticateAndPromptEvents(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("s1", "/r", c)
	m, raw := req(1, "authenticate", `{"methodId":"oauth"}`)
	mustContain(t, strings.Join(tr.observe(c, m, raw, ""), "\n"), "● authenticate method=oauth by @alice")
	m, raw = req(2, "session/prompt", `{"sessionId":"s1","prompt":[]}`)
	mustContain(t, strings.Join(tr.observe(c, m, raw, "s1"), "\n"), "● turn 1 started in s1 (prompt from @alice)")
	if statusOf(tr, "s1") != statusActive {
		t.Fatal("prompt did not activate the session")
	}
	m, raw = req(3, "session/cancel", `{"sessionId":"s1"}`)
	mustContain(t, strings.Join(tr.observe(c, m, raw, "s1"), "\n"), "● cancel requested for s1 by @alice")
}

func TestLoadOfClosedSessionReturnsToIdle(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("s1", "/r", c)
	closeSession(tr, c, "s1")
	m, raw := req(5, "session/load", `{"sessionId":"s1"}`)
	mustContain(t, strings.Join(tr.observe(c, m, raw, "s1"), "\n"), "↻ session s1 loaded after it closed")
	if statusOf(tr, "s1") != statusIdle {
		t.Fatalf("status = %s", statusOf(tr, "s1"))
	}
}

func TestDisconnectedReturnsToIdleOnNewConnection(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice})
	tr.connStreamGone("c1")
	if statusOf(tr, "s1") != statusDisconnected {
		t.Fatal("not disconnected")
	}
	m, raw := req(5, "session/resume", `{"sessionId":"s1"}`)
	tr.observe(call{Conn: "c2", Who: alice}, m, raw, "s1")
	if statusOf(tr, "s1") != statusIdle {
		t.Fatalf("status = %s", statusOf(tr, "s1"))
	}
}

func TestUnparsableUpdateWarns(t *testing.T) {
	tr := newTestTracker()
	raw := []byte(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1"}}`)
	var m message
	_ = json.Unmarshal(raw, &m)
	mustContain(t, strings.Join(tr.observe(call{Conn: "c1", Who: alice}, m, raw, "s1"), "\n"),
		"⚠ session/update without a parsable update object")
	if w := snapOf(tr, "s1").Warnings; w != 1 {
		t.Fatalf("warnings = %d", w)
	}
}

func TestHistoryIsCappedAndMaxMessageRecorded(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	for i := 0; i < historyLimit+5; i++ {
		m, raw := upd("s1", textChunk)
		tr.observe(c, m, raw, "s1")
	}
	if n := len(tr.history("s1")); n != historyLimit {
		t.Fatalf("history = %d", n)
	}
	_, raw := upd("s1", textChunk)
	if s := snapOf(tr, "s1"); s.MaxMessage != len(raw) || s.Updates["agent_message_chunk"] != historyLimit+5 {
		t.Fatalf("max=%d (want %d) updates=%v", s.MaxMessage, len(raw), s.Updates)
	}
}

func TestSnapshotHasSpecFields(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/r", call{Conn: "c1", Who: alice})
	var all []map[string]json.RawMessage
	if err := json.Unmarshal(tr.snapshot(), &all); err != nil || len(all) != 1 {
		t.Fatalf("snapshot: %v %d", err, len(all))
	}
	for _, k := range []string{"sessionId", "status", "owner", "ownerConn", "conn", "callers", "viewers", "writers",
		"createdAt", "updatedAt", "turns", "updates", "toolCalls", "toolNames", "skills", "subagents",
		"metaNamespaces", "protocols", "warnings", "failures", "maxMessageBytes", "forwarded"} {
		if _, ok := all[0][k]; !ok {
			t.Errorf("snapshot missing %q", k)
		}
	}
	var owner map[string]any
	_ = json.Unmarshal(all[0]["owner"], &owner)
	for _, k := range []string{"key", "label", "expired"} {
		if _, ok := owner[k]; !ok {
			t.Errorf("owner missing %q", k)
		}
	}
}

func TestMoreFailuresAndUnfinishedAtClose(t *testing.T) {
	c := call{Conn: "c1", Who: alice}
	for name, tc := range map[string]struct{ u, want string }{
		"subagent disconnected": {`{"sessionUpdate":"subagent_state_update","subagentSessionId":"k1","state":"disconnected"}`, "✗ subagent k1 disconnected"},
		"max_tokens":            {`{"sessionUpdate":"state_update","state":"idle","stopReason":"max_tokens"}`, "✗ turn 1 in s1 stopped: max_tokens"},
		"max_turn_requests":     {`{"sessionUpdate":"state_update","state":"idle","stopReason":"max_turn_requests"}`, "✗ turn 1 in s1 stopped: max_turn_requests"},
	} {
		t.Run(name, func(t *testing.T) {
			tr := newTestTracker()
			mustContain(t, feed(tr, c, "s1", tc.u), tc.want)
			if f := snapOf(tr, "s1").Failures; f != 1 {
				t.Fatalf("failures = %d", f)
			}
		})
	}
	tr := newTestTracker()
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"x","status":"in_progress"}`)
	mustContain(t, closeSession(tr, c, "s1"), "⚠ session closed with unfinished tool calls: t1(in_progress)")
	// cancelled is not a failure.
	tr = newTestTracker()
	feed(tr, c, "s1", `{"sessionUpdate":"state_update","state":"idle","stopReason":"cancelled"}`)
	if f := snapOf(tr, "s1").Failures; f != 0 {
		t.Fatalf("cancelled counted as failure")
	}
}

func TestCloseSummaryCoverage(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice, Proto: "HTTP/1.1"}
	tr.created("s1", "/r", c)
	tr.attachViewer("s1", call{Conn: "c3", Who: bob}, false, false)
	tr.attachViewer("s1", call{Conn: "c2", Who: identity{Key: "k", Label: "@aaron"}}, false, false)
	feed(tr, c, "s1", `{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"plan"},{"name":"fix"}]}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t1","name":"Bash","status":"completed"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t2","name":"Read","status":"failed"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t3","name":"Edit","status":"completed"}`)
	got := closeSession(tr, c, "s1")
	mustContain(t, got, "■ session s1 closed: closed by @alice",
		"    owner @alice", "commands: /plan /fix",
		"callers: @alice  protocols: HTTP/1.1=",
		"forwarded to viewers: 8 message(s)",
		"tool calls: 3 (completed 2, failed 1, unfinished 0)",
		"viewers: @aaron, @bob")
}

// within fails the test instead of hanging when f does not return promptly.
func within(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out: parent cycle hang")
	}
}

func TestSelfParentSubagentIsRejected(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	within(t, func() {
		got := feed(tr, c, "A", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"A","name":"me"}`)
		mustContain(t, got, "⚠ subagent cycle: A is A or its ancestor; ignored")
		if s := snapOf(tr, "A"); s.Parent != "" || s.Warnings != 1 || len(s.Subagents) != 0 {
			t.Fatalf("parent=%q warnings=%d subs=%d", s.Parent, s.Warnings, len(s.Subagents))
		}
		feed(tr, c, "A", textChunk)
		_ = tr.label("A")
	})
}

func TestMutualParentSubagentIsRejected(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	within(t, func() {
		feed(tr, c, "A", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"B","name":"b"}`)
		got := feed(tr, c, "B", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"A","name":"a"}`)
		mustContain(t, got, "⚠ subagent cycle: A is B or its ancestor; ignored")
		if a := snapOf(tr, "A"); a.Parent != "" {
			t.Fatalf("A parent = %q", a.Parent)
		}
		if b := snapOf(tr, "B"); b.Parent != "A" || b.Warnings != 1 {
			t.Fatalf("B parent=%q warnings=%d", b.Parent, b.Warnings)
		}
		// Grandchild cycle too: C under B, then A under C.
		feed(tr, c, "B", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"C"}`)
		mustContain(t, feed(tr, c, "C", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"A","state":"completed"}`), "subagent cycle")
		feed(tr, c, "A", textChunk)
		feed(tr, c, "B", textChunk)
		if l := tr.label("C"); l != `A › B "b" › C` {
			t.Fatalf("label = %q", l)
		}
	})
}

func TestTargetsAndLabelSurviveForcedCycle(t *testing.T) {
	tr := newTestTracker()
	tr.created("A", "", call{Conn: "c1", Who: alice})
	tr.created("B", "", call{Conn: "c2", Who: alice})
	tr.sessions["A"].Parent = "B"
	tr.sessions["B"].Parent = "A"
	within(t, func() {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		if got := tr.targetsLocked("A", "x"); len(got) != 0 && len(got) != 2 {
			t.Fatalf("targets = %v", got)
		}
		_ = tr.labelLocked("A")
	})
}

func TestDuplicateTurnEndDoesNotCreatePhantomTurn(t *testing.T) {
	c := call{Conn: "c1", Who: alice}
	idle := `{"sessionUpdate":"state_update","state":"idle","stopReason":"max_tokens"}`
	resp := func(tr *tracker) string {
		var m message
		raw := []byte(`{"jsonrpc":"2.0","id":2,"result":{"stopReason":"max_tokens"}}`)
		_ = json.Unmarshal(raw, &m)
		return strings.Join(tr.observe(c, m, raw, "s1"), "\n")
	}
	for name, order := range map[string]func(tr *tracker) (string, string){
		"idle then response": func(tr *tracker) (string, string) { return feed(tr, c, "s1", idle), resp(tr) },
		"response then idle": func(tr *tracker) (string, string) { first := resp(tr); return first, feed(tr, c, "s1", idle) },
	} {
		t.Run(name, func(t *testing.T) {
			tr := newTestTracker()
			feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"x"}}`)
			first, second := order(tr)
			mustContain(t, first, "◆ turn 1 ended (max_tokens)")
			mustNotContain(t, second, "◆", "✗", "turn 2")
			if s := snapOf(tr, "s1"); len(s.Turns) != 1 || s.Failures != 1 || s.Turns[0].StopReason != "max_tokens" {
				t.Fatalf("turns=%v failures=%d", s.Turns, s.Failures)
			}
		})
	}
	// An end with no turn at all still synthesizes one.
	tr := newTestTracker()
	mustContain(t, feed(tr, c, "s1", idle), "◆ turn 1 ended")
}

func TestHistoryCountLimitWarnsOnce(t *testing.T) {
	old := historyLimit
	historyLimit = 3
	defer func() { historyLimit = old }()
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	var all []string
	for i := 0; i < 6; i++ {
		all = append(all, feed(tr, c, "s1", textChunk))
	}
	if n := strings.Count(strings.Join(all, "\n"), "⚠ history for s1 truncated for replay (limit reached)"); n != 1 {
		t.Fatalf("warnings logged = %d", n)
	}
	if n := len(tr.history("s1")); n != 3 {
		t.Fatalf("history = %d", n)
	}
	if w := snapOf(tr, "s1").Warnings; w != 1 {
		t.Fatalf("warnings = %d", w)
	}
}

func TestHistoryByteLimitWarnsOnce(t *testing.T) {
	_, raw := upd("s1", textChunk)
	old := historyBytesLimit
	historyBytesLimit = len(raw)*2 + 1
	defer func() { historyBytesLimit = old }()
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	var all []string
	for i := 0; i < 5; i++ {
		all = append(all, feed(tr, c, "s1", textChunk))
	}
	if n := strings.Count(strings.Join(all, "\n"), "truncated for replay"); n != 1 {
		t.Fatalf("warnings logged = %d", n)
	}
	if n := len(tr.history("s1")); n != 2 {
		t.Fatalf("history = %d", n)
	}
}

func TestPromptHistoryLimitWarningIsReturned(t *testing.T) {
	old := historyLimit
	historyLimit = 1
	defer func() { historyLimit = old }()
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("s1", "", c)
	prompt := json.RawMessage(`{"prompt":[{"type":"text","text":"a"},{"type":"text","text":"b"},{"type":"text","text":"c"}]}`)
	raws, _, ev := tr.promptUpdates("s1", c, prompt)
	if len(raws) != 3 || len(tr.history("s1")) != 1 {
		t.Fatalf("raws=%d history=%d", len(raws), len(tr.history("s1")))
	}
	if got := strings.Join(ev, "\n"); strings.Count(got, "⚠ history for s1 truncated for replay (limit reached)") != 1 {
		t.Fatalf("events = %q", got)
	}
	// Later events carry no delayed warning and it is not repeated.
	mustNotContain(t, feed(tr, c, "s1", textChunk), "truncated")
	if _, _, ev := tr.promptUpdates("s1", c, prompt); len(ev) != 0 {
		t.Fatalf("repeated warning: %v", ev)
	}
}

func TestToolSweepIsPerTurnAndCoversPreTurnTools(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	idle := `{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}`
	// Tool announced before any turn belongs to turn 1.
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"pre","title":"x","status":"pending"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"x"}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t1","title":"x","status":"in_progress"}`)
	mustContain(t, feed(tr, c, "s1", idle), "⚠ turn 1 ended with unfinished tool calls: pre(pending), t1(in_progress)")
	feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"again"}}`)
	got := feed(tr, c, "s1", idle)
	mustNotContain(t, got, "unfinished")
	s := snapOf(tr, "s1")
	if !s.Tools["t1"].Abandoned || s.Tools["t1"].Status != "in_progress" || s.Warnings != 1 {
		t.Fatalf("t1=%+v warnings=%d", s.Tools["t1"], s.Warnings)
	}
	// A call made between turns is swept at the next turn's end.
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"late","title":"x","status":"pending"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"3"}}`)
	mustContain(t, feed(tr, c, "s1", idle), "turn 3 ended with unfinished tool calls: late(pending)")
}

func TestAbandonedToolKeepsACPStatusAndIsSummarized(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"t1","status":"in_progress"}`)
	got := closeSession(tr, c, "s1")
	mustContain(t, got, "unfinished 1, abandoned 1")
	b, _ := json.Marshal(snapOf(tr, "s1").Tools["t1"])
	mustContain(t, string(b), `"status":"in_progress"`, `"abandoned":true`)
	mustNotContain(t, string(b), "→")
}

func TestEmptyIDsAreIgnored(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	if ev := tr.turnEnded("", "end_turn", c); len(ev) != 0 {
		t.Fatalf("events = %v", ev)
	}
	if raws, fwd, ev := tr.promptUpdates("", c, json.RawMessage(`{"prompt":[{"type":"text","text":"a"}]}`)); raws != nil || fwd != nil || ev != nil {
		t.Fatalf("prompt updates for empty session")
	}
	if len(tr.sessions) != 0 {
		t.Fatalf("created sessions: %v", tr.order)
	}
	for _, kind := range []string{"tool_call", "tool_call_update"} {
		got := feed(tr, c, "s1", fmt.Sprintf(`{"sessionUpdate":%q,"status":"pending"}`, kind))
		mustContain(t, got, "⚠ tool call without toolCallId")
	}
	if s := snapOf(tr, "s1"); len(s.Tools) != 0 || s.Warnings != 2 {
		t.Fatalf("tools=%v warnings=%d", s.Tools, s.Warnings)
	}
}

// Once the byte cap refuses a message, nothing later is stored either, so a
// replay is a clean prefix of the session instead of having holes in it.
func TestHistoryStopsAtFirstRefusal(t *testing.T) {
	_, small := upd("s1", textChunk)
	old := historyBytesLimit
	historyBytesLimit = len(small) * 3
	defer func() { historyBytesLimit = old }()
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	feed(tr, c, "s1", textChunk)
	feed(tr, c, "s1", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"`+strings.Repeat("x", len(small)*3)+`"}}`)
	feed(tr, c, "s1", textChunk)
	if h := tr.history("s1"); len(h) != 1 || string(h[0]) != string(small) {
		t.Fatalf("history = %d entries, want only the first message", len(h))
	}
}

// A later end signal with a real stop reason replaces an "unspecified" one
// from an earlier duplicate, without logging the turn end again.
func TestDuplicateTurnEndUpgradesUnspecifiedReason(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"go"}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"state_update","state":"idle"}`)
	got := strings.Join(tr.turnEnded("s1", "end_turn", c), "\n")
	mustNotContain(t, got, "◆")
	s := snapOf(tr, "s1")
	if len(s.Turns) != 1 || s.Turns[0].StopReason != "end_turn" {
		t.Fatalf("turns = %+v", s.Turns)
	}
}

func txtU(s string) string {
	return `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + s + `"}}`
}

// replayTexts extracts the text of each replayed message ("" for non-text).
func replayTexts(hist [][]byte) []string {
	var out []string
	for _, h := range hist {
		var m struct {
			Params struct {
				Update struct {
					Content struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"update"`
			} `json:"params"`
		}
		_ = json.Unmarshal(h, &m)
		out = append(out, m.Params.Update.Content.Text)
	}
	return out
}

func TestReplayIncludesDescendantsInOrder(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("p1", "/r", c)
	feed(tr, c, "p1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"k"}`)
	feed(tr, c, "k1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"g1","name":"g"}`)
	feed(tr, c, "p1", txtU("p-a"))
	feed(tr, c, "k1", txtU("k-a"))
	feed(tr, c, "p1", txtU("p-b"))
	feed(tr, c, "g1", txtU("g-a"))
	feed(tr, c, "k1", txtU("k-b"))

	hist, _, _ := tr.attachViewer("p1", call{Conn: "c2", Who: bob}, true, false)
	want := []string{"", "", "p-a", "k-a", "p-b", "g-a", "k-b"}
	if got := replayTexts(hist); !reflect.DeepEqual(got, want) {
		t.Fatalf("p1 replay = %q, want %q", got, want)
	}
	hist, _, _ = tr.attachViewer("k1", call{Conn: "c3", Who: bob}, true, false)
	want = []string{"", "k-a", "g-a", "k-b"}
	if got := replayTexts(hist); !reflect.DeepEqual(got, want) {
		t.Fatalf("k1 replay = %q, want %q", got, want)
	}
	hist, _, _ = tr.attachViewer("g1", call{Conn: "c4", Who: bob}, true, false)
	if got := replayTexts(hist); !reflect.DeepEqual(got, []string{"g-a"}) {
		t.Fatalf("g1 replay = %q", got)
	}
}

func TestReplayWithChildThenLiveChildIsExactlyOnce(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("p1", "/r", c)
	feed(tr, c, "p1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"k"}`)
	feed(tr, c, "k1", txtU("before"))
	hist, _, _ := tr.attachViewer("p1", call{Conn: "c2", Who: bob}, true, false)
	if got := replayTexts(hist); !reflect.DeepEqual(got, []string{"", "before"}) {
		t.Fatalf("replay = %q", got)
	}
	fwd := observeUpd(tr, c, "k1", txtU("after"))
	if len(fwd) != 1 || fwd[0].Conn != "c2" {
		t.Fatalf("live targets = %+v", fwd)
	}
}

// Replay follows the current parent links, like live forwarding: a subagent
// re-parented from a to b is replayed under b, not under its old parent.
func TestReplayFollowsReparentedSubagent(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("a", "/r", c)
	tr.created("b", "/r", c)
	feed(tr, c, "a", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k","name":"k"}`)
	feed(tr, c, "k", txtU("k-1"))
	feed(tr, c, "b", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k","name":"k"}`)
	feed(tr, c, "k", txtU("k-2"))

	histA, _, _ := tr.attachViewer("a", call{Conn: "va", Who: bob}, true, false)
	for _, s := range replayTexts(histA) {
		if strings.HasPrefix(s, "k-") {
			t.Fatalf("old parent a still replays k: %q", replayTexts(histA))
		}
	}
	histB, _, _ := tr.attachViewer("b", call{Conn: "vb", Who: bob}, true, false)
	if got := replayTexts(histB); !reflect.DeepEqual(got, []string{"k-1", "", "k-2"}) { // k-1 predates b's spawn marker
		t.Fatalf("b replay = %q", got)
	}
	// Live: a new k update goes to b's viewer only, matching the replay.
	fwd := observeUpd(tr, c, "k", txtU("k-3"))
	if len(fwd) != 1 || fwd[0].Conn != "vb" {
		t.Fatalf("live targets = %+v, want only vb", fwd)
	}
}

// The merged replay (session plus subagents) is capped like a single
// session's history: the most recent updates are kept and one warning says so.
func TestMergedReplayIsCapped(t *testing.T) {
	old := historyLimit
	historyLimit = 3
	defer func() { historyLimit = old }()
	tr := newTestTracker()
	c := call{Conn: "c1", Who: alice}
	tr.created("p1", "/r", c)
	feed(tr, c, "p1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"k1","name":"k"}`)
	feed(tr, c, "p1", txtU("p-a"))
	feed(tr, c, "k1", txtU("k-a"))
	feed(tr, c, "k1", txtU("k-b"))

	hist, ev, _ := tr.attachViewer("p1", call{Conn: "v", Who: bob}, true, false)
	if got := replayTexts(hist); !reflect.DeepEqual(got, []string{"p-a", "k-a", "k-b"}) {
		t.Fatalf("replay = %q, want the 3 most recent", got)
	}
	mustContain(t, strings.Join(ev, "\n"), "⚠ replay of p1 truncated: 1 oldest update(s) dropped")
}
