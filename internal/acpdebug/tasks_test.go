package acpdebug

import (
	"encoding/json"
	"strings"
	"testing"
)

// feedFixture feeds every update of a fixture to session sess and returns
// the joined events.
func feedFixture(t *testing.T, tr *tracker, c call, sess, name string) string {
	t.Helper()
	var all []string
	for _, u := range fixture(t, name) {
		b, err := json.Marshal(u)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, feed(tr, c, sess, string(b)))
	}
	return strings.Join(all, "\n")
}

func trackedSession(t *testing.T, tr *tracker, id string) *session {
	t.Helper()
	tr.mu.Lock()
	defer tr.mu.Unlock()
	s := tr.sessions[id]
	if s == nil {
		t.Fatalf("no session %s", id)
	}
	return s
}

// Ids and labels the task tests repeat.
const (
	claudeLaunch = "toolu_015oYztDuCoiRbPCYHhet5oB"
	viewerLabel  = "browser viewer"
)

func TestClaudeSubagentTask(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	ev := feedFixture(t, tr, c, "s1", "claude")
	mustContain(t, ev,
		`● subagent started: general-purpose "Read hello.txt contents" (claude, toolu_015oYztDuCoiRbPCYHhet5oB)`,
		"● subagent toolu_015oYztDuCoiRbPCYHhet5oB → child session a43e24954e17f399e",
		"■ subagent toolu_015oYztDuCoiRbPCYHhet5oB completed: 7.2s, 32,036 tokens",
		"1 tool use")
	s := trackedSession(t, tr, "s1")
	tk := s.Tasks[claudeLaunch]
	if tk == nil || tk.Status != callCompleted || tk.EndedAt == nil || len(tk.Calls) != 1 || tk.Calls[0] != "toolu_019wKTj8vPF41MWfVx6aRRxs" {
		t.Fatalf("task = %+v", tk)
	}
	if s.SubagentTokens == nil || s.SubagentTokens.Total != 32036 {
		t.Errorf("subagentTokens = %+v", s.SubagentTokens)
	}
	if len(s.Subagents) != 1 || s.Subagents[0].SessionID != "a43e24954e17f399e" || s.Subagents[0].State != callCompleted {
		t.Errorf("subagents = %+v", s.Subagents)
	}
	cs := trackedSession(t, tr, "a43e24954e17f399e")
	if cs.Parent != "s1" || cs.Status != statusEnded {
		t.Errorf("child = parent %q status %q", cs.Parent, cs.Status)
	}
	// Task-created children end without the full summary block (its lines
	// start "    owner …"; the parent session has not ended).
	mustContain(t, ev, "■ session a43e24954e17f399e ended: subagent completed")
	mustNotContain(t, ev, "    owner ")
	if id, ok := tr.taskOf("s1", "toolu_019wKTj8vPF41MWfVx6aRRxs"); !ok || id != claudeLaunch {
		t.Errorf("taskOf nested = %q %v", id, ok)
	}
	if id, ok := tr.taskOf("s1", claudeLaunch); !ok || id != claudeLaunch {
		t.Errorf("taskOf launch = %q %v", id, ok)
	}
}

func TestCursorTaskHasNoChild(t *testing.T) {
	tr := newTestTracker()
	feedFixture(t, tr, call{Conn: "c1"}, "s1", "cursor")
	s := trackedSession(t, tr, "s1")
	if len(s.Tasks) != 1 || len(s.Subagents) != 0 || s.SubagentTokens != nil {
		t.Errorf("tasks %d subagents %d tokens %v", len(s.Tasks), len(s.Subagents), s.SubagentTokens)
	}
}

func TestGuessIsLabelled(t *testing.T) {
	tr := newTestTracker()
	ev := feed(tr, call{Conn: "c1"}, "s1", `{"sessionUpdate":"tool_call","toolCallId":"g1","status":"pending","rawInput":{"prompt":"do it","subagent_type":"helper","description":"d"}}`)
	mustContain(t, ev, `● looks like a subagent (guess): helper "d" (g1)`)
	if tk := trackedSession(t, tr, "s1").Tasks["g1"]; tk == nil || tk.Agent != "guess" {
		t.Fatalf("task = %+v", tk)
	}
}

func TestCopilotUnattributedWarnsOncePerSet(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1"}
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"A","status":"in_progress","rawInput":{"agent_type":"explore","prompt":"a"}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"B","status":"in_progress","rawInput":{"agent_type":"explore","prompt":"b"}}`)
	nested := func(id string) string {
		return feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"`+id+`","status":"pending","_meta":{"github.com/copilot":{"agentId":"x"}}}`)
	}
	mustContain(t, nested("n1"), "⚠ subagent call not attributed: 2 Copilot subagents running")
	mustNotContain(t, nested("n2"), "not attributed")
}

func TestTaskAbandonedWithItsTurn(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1"}
	feed(tr, c, "s1", `{"sessionUpdate":"user_message_chunk","content":{"type":"text","text":"go"}}`) // opens turn 1
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"A","status":"in_progress","rawInput":{"agent_type":"explore","prompt":"a"}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"n","_meta":{"github.com/copilot":{"agentId":"kid"}}}`)
	ev := feed(tr, c, "s1", `{"sessionUpdate":"state_update","state":"idle","stopReason":"cancelled"}`)
	mustContain(t, ev, "■ subagent A abandoned (turn 1 ended)")
	s := trackedSession(t, tr, "s1")
	if tk := s.Tasks["A"]; !tk.Abandoned || tk.Status != "in_progress" {
		t.Fatalf("task = %+v", tk)
	}
	if s.Subagents[0].State != "abandoned" || trackedSession(t, tr, "kid").Status != statusEnded {
		t.Errorf("child not ended as abandoned: %+v", s.Subagents[0])
	}
	// A late completion updates the status; the child stays ended.
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"completed"}`)
	if tk := s.Tasks["A"]; tk.Status != callCompleted || !tk.Abandoned {
		t.Errorf("late completion: %+v", tk)
	}
	if s.Subagents[0].State != callCompleted || trackedSession(t, tr, "kid").Status != statusEnded {
		t.Errorf("late completion child: %+v", s.Subagents[0])
	}
}

func TestReplayedUpdatesCreateNoTasks(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1"}
	feed(tr, c, "s1", `{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"start","method":"session/load"}}}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"A","rawInput":{"_toolName":"task","prompt":"p"}}`)
	feed(tr, c, "s1", `{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"end","method":"session/load"}}}}`)
	if n := len(trackedSession(t, tr, "s1").Tasks); n != 0 {
		t.Errorf("replay created %d task(s)", n)
	}
}

func TestTaskChangesCarryVersionsAndRecordTimeTargets(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "writer"}
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"A","status":"pending","rawInput":{"_toolName":"task","prompt":"p"}}`)
	tr.attachViewer("s1", call{Conn: "view", Who: identity{Key: "v", Label: viewerLabel}}, false, false)
	tr.takeTaskChanges() // drop the earlier change (no viewer then)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"in_progress"}`)
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"completed"}`)
	got := tr.takeTaskChanges()
	var toView []taskChange
	for _, ch := range got {
		if ch.Target.Conn == "view" {
			toView = append(toView, ch)
		}
	}
	if len(toView) != 1 { // merged: latest frame per task and target
		t.Fatalf("changes to view = %d (%v)", len(toView), got)
	}
	f := string(toView[0].Frame)
	if !strings.HasPrefix(f, "event: task\ndata: ") || !strings.Contains(f, `"status":"completed"`) || !strings.Contains(f, `"sessionId":"s1"`) {
		t.Errorf("frame = %q", f)
	}
	if len(tr.takeTaskChanges()) != 0 {
		t.Error("outbox not drained")
	}
}

func TestSnapshotIncludesDescendantsAndOwnTask(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "writer"}
	feedFixture(t, tr, c, "s1", "claude") // child a43e24954e17f399e
	_, _, frames := tr.attachViewer("s1", call{Conn: "v1", Who: identity{Key: "v", Label: viewerLabel}}, true, true)
	if len(frames) != 1 || !strings.Contains(string(frames[0]), claudeLaunch) {
		t.Fatalf("parent snapshot = %q", frames)
	}
	_, _, frames = tr.attachViewer("a43e24954e17f399e", call{Conn: "v2", Who: identity{Key: "v", Label: viewerLabel}}, true, true)
	if len(frames) != 1 || !strings.Contains(string(frames[0]), `"sessionId":"s1"`) {
		t.Fatalf("child snapshot = %q", frames)
	}
	_, _, frames = tr.attachViewer("s1", call{Conn: "acp", Who: identity{Key: "a", Label: "@a"}}, true, false)
	if len(frames) != 0 {
		t.Errorf("session/load got task frames: %q", frames)
	}
}
