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
	mustNotContain(t, ev, "→ child session")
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
