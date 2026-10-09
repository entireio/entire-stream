package acpdebug

import (
	"fmt"
	"testing"
)

func TestChildLinkLimitPreservesExistingChildren(t *testing.T) {
	t.Parallel()
	tr := newTestTracker()
	c := call{Conn: observerProducer, Who: alice}
	feed(tr, c, "root", observerFlag)
	for i := range maxChildrenPerSession {
		feed(tr, c, "root", fmt.Sprintf(`{"sessionUpdate":"subagent_spawned","subagentSessionId":"kid-%d"}`, i))
	}
	root := snapOf(tr, "root")
	if len(root.Subagents) != maxChildrenPerSession || len(tr.sessions) != maxChildrenPerSession+1 {
		t.Fatal("failed to admit the supported child count")
	}
	// All three update kinds share the cap; refusals must not allocate sessions.
	const spawned = "subagent_spawned"
	const updated = "subagent_update"
	const stateUpdated = "subagent_state_update"
	for _, kind := range []string{spawned, updated, stateUpdated} {
		events := feed(tr, c, "root", fmt.Sprintf(`{"sessionUpdate":%q,"subagentSessionId":"overflow","state":"completed"}`, kind))
		mustContain(t, events, "subagent limit reached")
	}
	root = snapOf(tr, "root")
	if len(root.Subagents) != maxChildrenPerSession || len(tr.sessions) != maxChildrenPerSession+1 || root.Warnings != 3 {
		t.Fatal("over-limit updates grew the registry or failed to report refusal")
	}
	// Existing children still accept duplicate discovery, names, and completion.
	feed(tr, c, "root", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"kid-0"}`)
	feed(tr, c, "root", `{"sessionUpdate":"subagent_update","subagentSessionId":"kid-0","name":"renamed"}`)
	feed(tr, c, "root", `{"sessionUpdate":"subagent_state_update","subagentSessionId":"kid-0","state":"completed"}`)
	child := snapOf(tr, "kid-0")
	if child.Name != "renamed" || child.Status != statusEnded || !child.ReadOnly || snapOf(tr, "root").Warnings != 3 {
		t.Fatal("limit interfered with an existing child's lifecycle or protection")
	}
	// Another parent has its own budget: this is not a global session limit.
	feed(tr, c, "other", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"other-child"}`)
	if len(snapOf(tr, "other").Subagents) != 1 {
		t.Fatal("one full parent blocked unrelated sessions")
	}
}
