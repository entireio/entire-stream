package acpdebug

import "testing"

func TestObserverChildCanResumeUnderClosedParent(t *testing.T) {
	t.Parallel()
	tr := newTestTracker()
	c := call{Conn: observerProducer, Who: alice}
	feed(tr, c, "root", observerFlag)
	feed(tr, c, "root", observerSpawn)
	feed(tr, c, "root", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"child","state":"completed"}`)
	tr.mu.Lock()
	var ev events
	tr.endLocked(tr.sessions["root"], statusClosed, "parent exited", &ev)
	tr.mu.Unlock()
	feed(tr, c, "root", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"child","state":"running"}`)
	feed(tr, c, "root", `{"sessionUpdate":"subagent_update","subagentSessionId":"child","name":"Explore (a)"}`)
	feed(tr, c, "child", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"continued child"}}`)
	root, child := snapOf(tr, "root"), snapOf(tr, "child")
	if root.Status != statusClosed || root.Warnings != 0 || len(root.Turns) != 0 {
		t.Fatalf("child lifecycle affected closed parent: %+v", root)
	}
	if child.Status != statusActive || child.Warnings != 0 || !child.ReadOnly || child.Name != "Explore (a)" {
		t.Fatalf("child did not resume safely: %+v", child)
	}
}
