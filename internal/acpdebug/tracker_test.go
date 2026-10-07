package acpdebug

import (
	"encoding/json"
	"fmt"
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
		"↻ session s1 resumed on c2 by @bob (was on c1)")
}

func TestSameUserResumeOnNewConnectionIsNotAWarning(t *testing.T) {
	tr := newTestTracker()
	tr.created("s1", "/repo", call{Conn: "c1", Who: alice})
	m, raw := req(5, "session/load", `{"sessionId":"s1"}`)
	got := strings.Join(tr.observe(call{Conn: "c2", Who: alice}, m, raw, "s1"), "\n")
	mustContain(t, got, "↻ session s1 loaded on c2 by @alice")
	mustNotContain(t, got, "⚠")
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
		"● turn 1 started in s1 (user message)")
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

	if ev := tr.connStreamGone("c2", true); len(ev) != 0 {
		t.Fatalf("reconnected client flagged: %v", ev)
	}
	mustContain(t, strings.Join(tr.connStreamGone("c2", false), "\n"),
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
