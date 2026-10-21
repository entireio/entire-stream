package acpdebug

import (
	"strings"
	"testing"
)

// The entire stream observer's shapes: an Agent call with Claude's input,
// its result text, and the child session it announces for the subagent's
// transcript ("<parent>:agent:<agentId>").
func observerLaunch(id string) string {
	return `{"sessionUpdate":"tool_call","toolCallId":"` + id + `","title":"Agent","kind":"other","status":"` + inProgress + `","rawInput":{"description":"Count files","prompt":"p","subagent_type":"Explore"}}`
}

func observerResult(id, text string) string {
	q := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(text)
	return `{"sessionUpdate":"tool_call_update","toolCallId":"` + id + `","status":"completed","rawOutput":[{"type":"text","text":"` + q + `"}]}`
}

func spawnedChild(child, name string) string {
	return `{"sessionUpdate":"subagent_spawned","subagentSessionId":"` + child + `","name":"` + name + `"}`
}

func childState(child, state string) string {
	return `{"sessionUpdate":"subagent_state_update","subagentSessionId":"` + child + `","state":"` + state + `"}`
}

const (
	observedAgent = "abd0a6deddaea7242"
	observedChild = "s1:agent:" + observedAgent
	inProgress    = "in_progress"
	doneText      = "the report\nagentId: " + observedAgent + " (use SendMessage with to: '" + observedAgent + "' to continue this agent)\n<usage>subagent_tokens: 31895\ntool_uses: 1\nduration_ms: 8399</usage>"
)

func TestObserverTaskLinksAnnouncedChild(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", observerLaunch("A"))
	feed(tr, c, "s1", spawnedChild(observedChild, "Explore ("+observedAgent+")"))
	feed(tr, c, "s1", childState(observedChild, "running"))
	ev := feed(tr, c, "s1", observerResult("A", doneText))
	mustContain(t, ev, "subagent A → child session "+observedChild, "■ subagent A completed: 8.4s, 31,895 tokens")
	mustNotContain(t, ev, "session "+observedChild+" ended")
	s := trackedSession(t, tr, "s1")
	tk := s.Tasks["A"]
	if tk == nil || tk.ChildID != observedChild || tk.ChildState != "running" || tk.Background {
		t.Fatalf("task = %+v", tk)
	}
	if tk.Tokens == nil || tk.Tokens.Total != 31895 || tk.ToolUses == nil || *tk.ToolUses != 1 {
		t.Errorf("task usage = %+v %v", tk.Tokens, tk.ToolUses)
	}
	if s.SubagentTokens == nil || s.SubagentTokens.Total != 31895 {
		t.Errorf("subagentTokens = %+v", s.SubagentTokens)
	}
	// The child reports its own end; the card mirrors it.
	if cs := trackedSession(t, tr, observedChild); cs.Status == statusEnded || cs.fromTask {
		t.Errorf("child ended by its task: %+v", cs.Status)
	}
	if len(s.Subagents) != 1 || s.Subagents[0].Name != "Explore ("+observedAgent+")" {
		t.Errorf("subagents = %+v", s.Subagents)
	}
	feed(tr, c, "s1", childState(observedChild, "completed"))
	if tk.ChildState != callCompleted || trackedSession(t, tr, observedChild).Status != statusEnded {
		t.Errorf("after child end: task %q child %q", tk.ChildState, trackedSession(t, tr, observedChild).Status)
	}
}

// A background launch returns at once; the child announced later is linked
// and keeps running after the launching call completed.
func TestObserverBackgroundTaskLinksLaterChild(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", observerLaunch("A"))
	ev := feed(tr, c, "s1", observerResult("A", "Async agent launched successfully. (metadata)\nagentId: "+observedAgent+" (internal ID)\noutput_file: /tmp/x"))
	mustContain(t, ev, "subagent A launched in background")
	mustNotContain(t, ev, "→ child session", "subagent A completed")
	tk := trackedSession(t, tr, "s1").Tasks["A"]
	if tk == nil || !tk.Background || tk.Status != callCompleted || tk.ChildID != "" {
		t.Fatalf("task = %+v", tk)
	}
	v := tk.Version
	ev = feed(tr, c, "s1", spawnedChild(observedChild, observedAgent))
	mustContain(t, ev, "subagent A → child session "+observedChild)
	if tk.ChildID != observedChild || tk.Version == v {
		t.Fatalf("task after spawn = %+v", tk)
	}
	feed(tr, c, "s1", childState(observedChild, "running"))
	if tk.ChildState != "running" || trackedSession(t, tr, observedChild).Status == statusEnded {
		t.Errorf("child state %q status %q", tk.ChildState, trackedSession(t, tr, observedChild).Status)
	}
}

// The hint links only an announced child of the same session, once.
func TestHintLinksOnlyAnnouncedOwnChild(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	// Another session's child with the same agent id.
	feed(tr, c, "s2", spawnedChild("s2:agent:"+observedAgent, "x"))
	feed(tr, c, "s1", observerLaunch("A"))
	feed(tr, c, "s1", observerResult("A", doneText))
	if tk := trackedSession(t, tr, "s1").Tasks["A"]; tk.ChildID != "" {
		t.Fatalf("linked another session's child: %+v", tk)
	}
	// A second task with the same hint does not take an already linked child.
	feed(tr, c, "s1", spawnedChild(observedChild, "x"))
	feed(tr, c, "s1", observerLaunch("B"))
	feed(tr, c, "s1", observerResult("B", doneText))
	s := trackedSession(t, tr, "s1")
	if s.Tasks["A"].ChildID != observedChild || s.Tasks["B"].ChildID != "" {
		t.Errorf("A %q B %q", s.Tasks["A"].ChildID, s.Tasks["B"].ChildID)
	}
}

func TestAgentResultTextOnlyForFinishedNamedCalls(t *testing.T) {
	for _, tc := range []struct {
		name, agent, status string
		want                bool
	}{
		{"named completed", agentNamed, callCompleted, true},
		{"named running", agentNamed, inProgress, false},
		{"claude adapter", agentClaude, callCompleted, false},
	} {
		u := updateOf(t, observerResult("A", doneText))
		u.Status = tc.status
		f := &taskFields{Agent: tc.agent}
		agentResultText(f, u)
		if got := f.ChildHint == observedAgent && f.Tokens != nil && f.DurationMs != nil; got != tc.want {
			t.Errorf("%s: fields %+v", tc.name, f)
		}
	}
}

// Codex v1 (collab spawnAgent), replayed from history: the children are
// announced after all of the parent's items, and each wait reports its
// child's final message.
func TestCodexV1TasksLinkAnnouncedThreads(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	ev := feedFixture(t, tr, c, "root", "codex-v1")
	s := trackedSession(t, tr, "root")
	if len(s.Tasks) != 2 {
		t.Fatalf("tasks = %d", len(s.Tasks))
	}
	tk := s.Tasks["call_qpr5g4yUfz9QYrhy7jwCzeJf"]
	if tk == nil || tk.Agent != agentCodex || tk.ChildID != "01a122dd-f162-7cd3-83fa-503d0d9213fa" || !tk.Background ||
		tk.Model != "gpt-5.5" || !strings.HasPrefix(tk.Prompt, "In /work/demo, run exactly") ||
		tk.ChildState != callCompleted || !strings.Contains(tk.Result, "93 Go files") {
		t.Fatalf("task = %+v", tk)
	}
	mustContain(t, ev, `subagent started: ? "In /work/demo, run exactly`, "subagent call_qpr5g4yUfz9QYrhy7jwCzeJf completed (reported by the agent)",
		"subagent call_qpr5g4yUfz9QYrhy7jwCzeJf → child session 01a122dd-f162-7cd3-83fa-503d0d9213fa",
		"subagent call_sS3dqAKCACP071wN2kgAQloE → child session 01a122dd-f32f-7f30-9ad6-4b9d4139c2f7")
	// The waits are not tasks of their own.
	if s.Tasks["call_7CvErHhwVCoBnRM3Hq97smFF"] != nil {
		t.Error("wait recognized as a launch")
	}
	if cs := trackedSession(t, tr, "01a122dd-f162-7cd3-83fa-503d0d9213fa"); cs.Status == statusEnded || cs.Parent != "root" {
		t.Errorf("child: parent %q status %q", cs.Parent, cs.Status)
	}
}

// Codex v2 (spawn_agent activity), live: the spawn arrives completed, the
// child is announced right after, and "subagent completed" ends the card.
func TestCodexV2TasksLinkAnnouncedThreads(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feedFixture(t, tr, c, "root", "codex-v2")
	s := trackedSession(t, tr, "root")
	if len(s.Tasks) != 2 {
		t.Fatalf("tasks = %d: %+v", len(s.Tasks), s.Tasks)
	}
	tk := s.Tasks["call_c98329e85a4745c890d3a20c756d51cc"]
	if tk == nil || tk.Description != "/root/count_go_files" || tk.Model != "gpt-5.6-sol" ||
		tk.ChildID != "01a122db-98bc-7ed1-9319-292d54c02f91" || tk.ChildState != callCompleted || tk.Status != callCompleted {
		t.Fatalf("task = %+v", tk)
	}
	if len(s.Subagents) != 2 || s.Subagents[0].Name != "/root/count_go_files (Banach)" {
		t.Errorf("subagents = %+v", s.Subagents)
	}
}

// A live v1 spawn names its child only in the completion's agentsStates.
func TestCodexV1LiveChildFromAgentsStates(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"S","title":"collab spawnAgent","kind":"other","status":"in_progress","rawInput":{"tool":"spawnAgent","senderThreadId":"root","receiverThreadIds":[],"prompt":"p","model":""}}`)
	feed(tr, c, "root", spawnedChild("kid", "kid (Ada)"))
	ev := feed(tr, c, "root", `{"sessionUpdate":"tool_call_update","toolCallId":"S","status":"completed","rawOutput":{"status":"completed","agentsStates":{"kid":{"status":"pendingInit","message":null}}}}`)
	mustContain(t, ev, "subagent S → child session kid")
	if tk := trackedSession(t, tr, "root").Tasks["S"]; tk.ChildID != "kid" || tk.ChildState != "" {
		t.Errorf("task = %+v", tk)
	}
}

// Recent Claude Code keeps a foreground run's id and totals out of the
// result text; the observer relays them from the record's toolUseResult.
func TestObserverTaskLinksFromToolResponse(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", spawnedChild(observedChild, "Explore ("+observedAgent+")"))
	feed(tr, c, "s1", observerLaunch("A"))
	ev := feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"completed","rawOutput":[{"type":"text","text":"the report"}],"_meta":{"claudeCode":{"toolResponse":{"agentId":"`+observedAgent+`","agentType":"Explore","status":"completed","totalTokens":19543,"totalDurationMs":3527,"totalToolUseCount":1}},"entire":{"recordId":"r"}}}`)
	mustContain(t, ev, "subagent A → child session "+observedChild, "■ subagent A completed: 3.5s, 19,543 tokens")
	tk := trackedSession(t, tr, "s1").Tasks["A"]
	if tk.ChildID != observedChild || tk.Background || trackedSession(t, tr, observedChild).Status == statusEnded {
		t.Errorf("task = %+v", tk)
	}
	if _, ok := trackedSession(t, tr, "s1").Tasks["A"]; !ok || len(trackedSession(t, tr, "s1").Subagents) != 1 {
		t.Errorf("subagents = %+v", trackedSession(t, tr, "s1").Subagents)
	}
}

// The trailer is the last agentId/usage: the report before it may quote one.
func TestAgentResultTextUsesTrailer(t *testing.T) {
	quoted := "saw this in a log:\nagentId: aaa (x)\n<usage>subagent_tokens: 1</usage>\n" + doneText
	u := updateOf(t, observerResult("B", quoted))
	f := &taskFields{Agent: agentNamed}
	agentResultText(f, u)
	if f.ChildHint != observedAgent || f.Tokens == nil || f.Tokens.Total != 31895 {
		t.Errorf("fields = %+v tokens %+v", f, f.Tokens)
	}
}

// Codex's other final states are reported too; errored shows as failed.
func TestCodexReportsOtherFinalStates(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"S","title":"collab spawnAgent","kind":"other","status":"completed","rawInput":{"tool":"spawnAgent","senderThreadId":"root","receiverThreadIds":["kid"],"prompt":"p"}}`)
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"V","title":"spawn_agent /root/v","kind":"other","status":"completed","rawInput":{"agentPath":"/root/v","agentThreadId":"kid2"}}`)
	ev := feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"W","title":"collab wait","kind":"other","status":"completed","rawInput":{"tool":"wait","senderThreadId":"root","receiverThreadIds":["kid"]},"rawOutput":{"status":"completed","agentsStates":{"kid":{"status":"errored","message":"boom"}}}}`)
	ev += feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"I","title":"subagent interrupted /root/v","kind":"other","status":"completed","rawInput":{"agentPath":"/root/v","agentThreadId":"kid2"}}`)
	mustContain(t, ev, "subagent S failed (reported by the agent)", "subagent V interrupted (reported by the agent)")
	s := trackedSession(t, tr, "root")
	if tk := s.Tasks["S"]; tk.ChildState != callFailed || tk.Result != "boom" {
		t.Errorf("S = %+v", tk)
	}
	if s.Tasks["V"].ChildState != "interrupted" {
		t.Errorf("V = %+v", s.Tasks["V"])
	}
}

// A background launch through the Claude ACP adapter leaves its child
// session running when the launching call returns.
func TestBackgroundLaunchKeepsTaskChildRunning(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", agentLaunch("A"))
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","_meta":{"claudeCode":{"toolName":"Agent","toolResponse":{"agentId":"kid","status":"async_launched"}}}}`)
	ev := feed(tr, c, "s1", agentDone("A"))
	mustContain(t, ev, "subagent A launched in background")
	mustNotContain(t, ev, "session kid ended")
	if cs := trackedSession(t, tr, "kid"); cs.Status == statusEnded {
		t.Errorf("child ended at launch")
	}
}

// Codex's own final report wins over the stream's "completed" on close.
func TestReportedStateSurvivesChildClose(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"S","title":"collab spawnAgent","kind":"other","status":"completed","rawInput":{"tool":"spawnAgent","senderThreadId":"root","receiverThreadIds":["kid"],"prompt":"p"}}`)
	feed(tr, c, "root", spawnedChild("kid", "kid (Ada)"))
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"W","title":"collab wait","kind":"other","status":"completed","rawInput":{"tool":"wait","senderThreadId":"root","receiverThreadIds":["kid"]},"rawOutput":{"agentsStates":{"kid":{"status":"errored","message":"boom"}}}}`)
	feed(tr, c, "root", childState("kid", callCompleted))
	if tk := trackedSession(t, tr, "root").Tasks["S"]; tk.ChildState != callFailed {
		t.Errorf("childState = %q", tk.ChildState)
	}
}

// The observer's toolResponse wins over lines the report text quotes.
func TestToolResponseBeatsQuotedTrailer(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", spawnedChild("s1:agent:real", "x"))
	feed(tr, c, "s1", spawnedChild("s1:agent:other", "y"))
	feed(tr, c, "s1", observerLaunch("A"))
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","status":"completed","rawOutput":[{"type":"text","text":"report\nagentId: other (running)\n<usage>total_tokens: 7</usage>"}],"_meta":{"claudeCode":{"toolResponse":{"agentId":"real","status":"completed","totalTokens":19543}}}}`)
	tk := trackedSession(t, tr, "s1").Tasks["A"]
	if tk.ChildID != "s1:agent:real" || tk.Tokens == nil || tk.Tokens.Total != 19543 {
		t.Errorf("task = %+v tokens %+v", tk, tk.Tokens)
	}
}

// A background child the task created ends with its parent session, its
// outcome unknown.
func TestBackgroundChildEndsWithParent(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", agentLaunch("A"))
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"A","_meta":{"claudeCode":{"toolName":"Agent","toolResponse":{"agentId":"kid","status":"async_launched"}}}}`)
	feed(tr, c, "s1", agentDone("A"))
	ev := strings.Join(tr.connDeleted("c1"), "\n")
	mustContain(t, ev, "session kid ended: parent session ended, outcome unknown")
	s := trackedSession(t, tr, "s1")
	if s.Subagents[0].State != "unknown" || trackedSession(t, tr, "kid").Status != statusEnded {
		t.Errorf("subagents = %+v", s.Subagents)
	}
}

// The parent's summary follows its own end line; its background children
// end after it, in task order, and one that ended first still shows an
// unknown outcome.
func TestBackgroundChildrenEndAfterParentSummary(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "kid0", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}`)
	for _, id := range []string{"A", "B"} {
		kid := map[string]string{"A": "kid0", "B": "kid1"}[id]
		feed(tr, c, "s1", agentLaunch(id))
		feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"`+id+`","_meta":{"claudeCode":{"toolName":"Agent","toolResponse":{"agentId":"`+kid+`","status":"async_launched"}}}}`)
		feed(tr, c, "s1", agentDone(id))
	}
	tr.mu.Lock()
	var ev events
	tr.endLocked(tr.sessions["kid0"], statusEnded, "closed by its client", &ev) // ended on its own first
	tr.mu.Unlock()
	out := strings.Join(tr.connDeleted("c1"), "\n")
	end, sum, kid := strings.Index(out, "session s1 ended"), strings.Index(out, "    owner "), strings.Index(out, "session kid1 ended: parent session ended")
	if end < 0 || sum < end || kid < sum {
		t.Fatalf("order: end %d summary %d child %d in:\n%s", end, sum, kid, out)
	}
	for _, ch := range trackedSession(t, tr, "s1").Subagents {
		if ch.State != "unknown" {
			t.Errorf("subagent %s state %q", ch.SessionID, ch.State)
		}
	}
}

// A child given more work after the agent reported it final mirrors the
// stream's states again.
func TestReportedStateYieldsWhenChildRunsAgain(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"S","title":"collab spawnAgent","kind":"other","status":"completed","rawInput":{"tool":"spawnAgent","senderThreadId":"root","receiverThreadIds":["kid"],"prompt":"p"}}`)
	feed(tr, c, "root", spawnedChild("kid", "kid (Ada)"))
	feed(tr, c, "root", `{"sessionUpdate":"tool_call","toolCallId":"W","title":"collab wait","kind":"other","status":"completed","rawInput":{"tool":"wait","senderThreadId":"root","receiverThreadIds":["kid"]},"rawOutput":{"agentsStates":{"kid":{"status":"errored","message":"boom"}}}}`)
	feed(tr, c, "root", childState("kid", "running"))
	feed(tr, c, "root", childState("kid", "cancelled"))
	if tk := trackedSession(t, tr, "root").Tasks["S"]; tk.ChildState != "cancelled" {
		t.Errorf("childState = %q", tk.ChildState)
	}
}

// Text usage fills only the fields the agent's record left empty.
func TestTextUsageFillsOnlyMissingFields(t *testing.T) {
	u := updateOf(t, observerResult("A", doneText))
	d := int64(5)
	f := &taskFields{Agent: agentNamed, DurationMs: &d}
	agentResultText(f, u)
	if *f.DurationMs != 5 || f.Tokens == nil || f.Tokens.Total != 31895 || f.ToolUses == nil {
		t.Errorf("fields %+v tokens %+v", f, f.Tokens)
	}
}

// Pi's subagent call (the entire stream observer's shape) and the child it
// announces with that call's id: the child is linked to the call's card.
func TestPiTaskLinksChildByToolCallID(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"P","title":"subagent","kind":"other","status":"`+inProgress+`","rawInput":{"agent":"scout","task":"find the bug"}}`)
	ev := feed(tr, c, "s1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"pi-child","name":"scout","task":"find the bug","toolCallId":"P"}`)
	mustContain(t, ev, "subagent P → child session pi-child")
	feed(tr, c, "s1", childState("pi-child", "completed"))
	s := trackedSession(t, tr, "s1")
	tk := s.Tasks["P"]
	if tk == nil || tk.ChildID != "pi-child" || tk.ChildState != callCompleted || tk.Type != "scout" || tk.Prompt != "find the bug" || tk.Children != nil {
		t.Fatalf("task = %+v", tk)
	}
	// Another agent's tool that happens to be called subagent is no launch.
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"Q","title":"subagent","kind":"other","status":"`+inProgress+`","rawInput":{"query":"x"}}`)
	if tk := trackedSession(t, tr, "s1").Tasks["Q"]; tk != nil {
		t.Errorf("recognized as a launch: %+v", tk)
	}
}

func TestPiParallelTaskLinksEveryChild(t *testing.T) {
	tr := newTestTracker()
	c := call{Conn: "c1", Who: identity{Key: "k", Label: "@p"}}
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"P","title":"subagent","kind":"other","status":"`+inProgress+`","rawInput":{"tasks":[{"agent":"scout","task":"a"},{"agent":"scout","task":"b"},{"agent":"scout","task":"c"}]}}`)
	kids := []string{"pc1", "pc2", "pc3"}
	for _, id := range kids {
		ev := feed(tr, c, "s1", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"`+id+`","name":"scout","toolCallId":"P"}`)
		mustContain(t, ev, "subagent P → child session "+id)
	}
	tk := trackedSession(t, tr, "s1").Tasks["P"]
	states := func() string {
		var b strings.Builder
		for _, ch := range tk.Children {
			b.WriteString(ch.SessionID + "=" + ch.State + " ")
		}
		return b.String() + "→ " + tk.ChildState
	}
	feed(tr, c, "s1", childState(kids[0], "completed"))
	feed(tr, c, "s1", childState(kids[1], "running"))
	if got, want := states(), "pc1=completed pc2=running pc3= → running"; got != want || tk.ChildID != kids[0] {
		t.Fatalf("children %q (child %q), want %q", got, tk.ChildID, want)
	}
	feed(tr, c, "s1", childState(kids[1], "failed"))
	feed(tr, c, "s1", childState(kids[2], "completed"))
	if got, want := states(), "pc1=completed pc2=failed pc3=completed → failed"; got != want {
		t.Fatalf("children %q, want %q", got, want)
	}
	// The call's result carries the children's summed usage (the stream
	// observer's _meta.entire.subagentUsage).
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call_update","toolCallId":"P","status":"completed","_meta":{"entire":{"subagentUsage":{"inputTokens":46,"outputTokens":1182,"cachedReadTokens":8251,"cachedWriteTokens":10374,"totalTokens":19853}}}}`)
	want := tokenUsage{Input: 46, Output: 1182, CachedRead: 8251, CachedWrite: 10374, Total: 19853}
	s := trackedSession(t, tr, "s1")
	if tk.Type != "scout" || tk.Description != "parallel: 3 tasks" || tk.Tokens == nil || *tk.Tokens != want {
		t.Fatalf("task type %q, description %q, tokens %+v", tk.Type, tk.Description, tk.Tokens)
	}
	if s.SubagentTokens == nil || *s.SubagentTokens != want {
		t.Errorf("session subagent tokens %+v, want %+v", s.SubagentTokens, want)
	}
	// Each child's page gets the launching card.
	for _, id := range kids {
		tr.mu.Lock()
		frames := tr.taskSnapshotLocked(tr.sessions[id])
		tr.mu.Unlock()
		if len(frames) != 1 || !strings.Contains(string(frames[0]), `"toolCallId":"P"`) {
			t.Errorf("%s snapshot = %q", id, frames)
		}
	}
	// A chain names its distinct agents, in order.
	feed(tr, c, "s1", `{"sessionUpdate":"tool_call","toolCallId":"C","title":"subagent","kind":"other","status":"`+inProgress+`","rawInput":{"chain":[{"agent":"scout","task":"a"},{"agent":"worker","task":"{previous}"},{"agent":"scout","task":"c"}]}}`)
	if ch := trackedSession(t, tr, "s1").Tasks["C"]; ch == nil || ch.Type != "scout, worker" || ch.Description != "chain: 3 steps" {
		t.Errorf("chain task = %+v", ch)
	}
}
