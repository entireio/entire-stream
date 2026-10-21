package acpdebug

import (
	"strings"
	"testing"
)

const observerProducer = "producer"

const testRootID = "root"

const observerFlag = `{"sessionUpdate":"session_info_update","_meta":{"entire":{"observer":{"readOnly":true}}}}`
const observerReplayStart = `{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"start","method":"transcript"}}}}`
const observerReplayEnd = `{"sessionUpdate":"session_info_update","_meta":{"entire":{"replay":{"state":"end"}}}}`
const observerSpawn = `{"sessionUpdate":"subagent_spawned","subagentSessionId":"child","name":"Explore"}`

func TestObserverChildrenInheritReadOnly(t *testing.T) {
	t.Parallel()
	for _, late := range []bool{false, true} {
		t.Run(map[bool]string{false: "flag-first", true: "flag-during-replay"}[late], func(t *testing.T) {
			t.Parallel()
			tr := newTestTracker()
			producer := call{Conn: observerProducer, Who: alice}
			if !late {
				feed(tr, producer, testRootID, observerFlag)
			}
			feed(tr, producer, testRootID, observerSpawn)
			feed(tr, producer, "child", `{"sessionUpdate":"subagent_spawned","subagentSessionId":"grandchild"}`)
			if late {
				feed(tr, producer, testRootID, observerReplayStart)
				feed(tr, producer, testRootID, observerFlag)
			}
			for _, id := range []string{testRootID, "child", "grandchild"} {
				if !snapOf(tr, id).ReadOnly {
					t.Fatalf("%s did not inherit read-only", id)
				}
				for _, method := range []string{"session/prompt", "session/cancel", "session/set_mode", "session/set_model", "session/set_config_option", methodRequestPermission} { //nolint:goconst // Keep the denied wire-method test cases explicit and independent of the implementation.
					if !tr.refusesControl(id, "viewer", method) {
						t.Fatalf("%s allowed %s", id, method)
					}
				}
				if !tr.refusesControl(id, "viewer", "session/close") {
					t.Fatal("viewer allowed to close child")
				}
				if tr.refusesControl(id, observerProducer, "session/close") {
					t.Fatal("producer forbidden from closing child")
				}
			}
		})
	}
}

func TestObserverBackfillKeepsChildLinksAndHistory(t *testing.T) {
	t.Parallel()
	tr := newTestTracker()
	c := call{Conn: observerProducer, Who: alice}
	feed(tr, c, testRootID, observerFlag)
	feed(tr, c, testRootID, observerReplayStart)
	if tr.sessions[testRootID].replayDup {
		t.Fatal("observer setup mistaken for previously replayed transcript")
	}
	feed(tr, c, testRootID, observerSpawn)
	child := snapOf(tr, "child")
	if child.Parent != testRootID || !child.ReadOnly {
		t.Fatal("parent replay swallowed child linkage/protection")
	}
	feed(tr, c, "child", observerFlag)
	feed(tr, c, "child", observerReplayStart)
	feed(tr, c, "child", `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"child history"}}`)
	feed(tr, c, "child", observerReplayEnd)
	feed(tr, c, testRootID, `{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"root history"}}`)
	// Child lifecycle is live even while the parent is still replaying history.
	feed(tr, c, testRootID, `{"sessionUpdate":"subagent_state_update","subagentSessionId":"child","state":"completed"}`)
	if snapOf(tr, "child").Status != statusEnded {
		t.Fatal("parent replay swallowed child completion")
	}
	feed(tr, c, testRootID, observerReplayEnd)
	tr.mu.Lock()
	history, _ := tr.replayLocked(tr.sessions[testRootID])
	tr.mu.Unlock()
	var joined strings.Builder
	for _, raw := range history {
		joined.Write(raw)
	}
	if !strings.Contains(joined.String(), "child history") || !strings.Contains(joined.String(), "root history") {
		t.Fatalf("missing backfill: %s", joined.String())
	}
	if len(snapOf(tr, testRootID).Turns) != 0 || len(snapOf(tr, "child").Turns) != 0 {
		t.Fatal("backfill opened live turns")
	}
}
