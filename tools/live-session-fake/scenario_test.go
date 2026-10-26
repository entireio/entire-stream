package main

import (
	"testing"
	"time"
)

var testStart = time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)

// byID writes script as session fake-1 and returns its sessions by ID.
func byID(script scenario) map[string]*session {
	m := map[string]*session{}
	for _, s := range write("fake-1", "", "test", testStart, 1, script) {
		m[s.id] = s
	}
	return m
}

// checkSession checks one session's steps against what entire-api accepts.
func checkSession(t *testing.T, s *session) {
	t.Helper()
	created := map[string]map[string]bool{} // message id -> its tool_use ids
	var at time.Duration
	for i, st := range s.steps {
		if st.at < at {
			t.Fatalf("%s step %d: due at %s, before the step ahead of it (%s)", s.id, i, st.at, at)
		}
		at = st.at
		switch {
		case i == 0 && (st.kind != kindOpen || str(st.body, "agent") == "" || st.body["model"] != nil):
			t.Fatalf("%s: first event %s %v, want session.open with an agent and, as sessionsource sends it, no model", s.id, st.kind, st.body)
		case st.kind == kindClose && i != len(s.steps)-1:
			t.Fatalf("%s: session.close at step %d is not the session's last event", s.id, i)
		case st.kind == kindRecords:
			checkRecords(t, s.id, i, st, created)
		}
	}
	if k := s.steps[len(s.steps)-1].kind; k != kindClose {
		t.Fatalf("%s: last event %s, want session.close", s.id, k)
	}
}

// checkRecords checks what entire-api validates: a record other than message
// targets an existing message, and every message and append carries an
// RFC 3339 ts. It also checks that a result answers a tool_use already on its
// message, so the viewer can pair the two. created maps each message id to its
// tool_use ids. Every assistant message and every usage snapshot carries a
// model, as the CLI's Claude adapter writes them.
func checkRecords(t *testing.T, id string, i int, st step, created map[string]map[string]bool) {
	t.Helper()
	recs, ok := st.body["records"].([]map[string]any)
	if !ok || len(recs) == 0 {
		t.Fatalf("%s step %d: records body %v", id, i, st.body)
	}
	for _, r := range recs {
		op := str(r, "op")
		msgID := str(r, "id")
		if op == "message" {
			created[msgID] = map[string]bool{}
		} else if created[msgID] == nil {
			t.Fatalf("%s step %d: %s targets unknown message %q", id, i, op, msgID)
		}
		if op == "message" || op == "append" {
			ts := str(r, "ts")
			if _, err := time.Parse(time.RFC3339, ts); err != nil {
				t.Fatalf("%s step %d: %s %s without an RFC 3339 ts (%q)", id, i, op, msgID, ts)
			}
			if blocks, ok := r["content"].([]map[string]any); ok {
				for _, b := range blocks {
					if str(b, "type") == "tool_use" {
						created[msgID][str(b, "id")] = true
					}
				}
			}
		}
		u, hasUsage := r["usage"].(map[string]any)
		if (hasUsage || op == "usage" || str(r, "role") == roleAssistant) && str(u, "model") == "" {
			t.Fatalf("%s step %d: %s %s without a usage snapshot naming the model (%v)", id, i, op, msgID, r["usage"])
		}
		if op == "result" && !created[msgID][str(r, "toolUseId")] {
			t.Fatalf("%s step %d: result for %q, which is not a tool_use on message %q", id, i, str(r, "toolUseId"), msgID)
		}
	}
}

func TestScenariosWriteValidSessions(t *testing.T) {
	for name, script := range scenarios {
		t.Run(name, func(t *testing.T) {
			for _, s := range byID(script) {
				checkSession(t, s)
			}
		})
	}
}

// TestToolsScenarioRunsItsSubagentAsClaudeDoes checks the subagent's stream
// as Claude's: <parent>:agent:<agentId>, open while the Agent call runs;
// subagent.spawned (all four fields) right after the records event whose
// result names the agent, at its ts; and the child closing with the root.
func TestToolsScenarioRunsItsSubagentAsClaudeDoes(t *testing.T) {
	all := write("fake-1", "", "test", testStart, 1, toolsScenario)
	const childID = "fake-1:agent:a7c1d2e3f4a5b6c70"
	if len(all) != 2 || all[0].id != "fake-1" || all[1].id != childID {
		t.Fatalf("sessions %v, want fake-1 then %s", all, childID)
	}
	parent, child := all[0], all[1]
	if child.steps[0].body["parentSessionId"] != "fake-1" {
		t.Fatalf("child session.open %v, want parentSessionId fake-1", child.steps[0].body)
	}
	call, spawned := -1, -1
	for j, st := range parent.steps {
		if recs, ok := st.body["records"].([]map[string]any); ok && call < 0 {
			if blocks, ok := recs[0]["content"].([]map[string]any); ok && str(blocks[0], "name") == "Agent" {
				call = j
			}
		}
		if st.kind == "subagent.spawned" {
			spawned = j
		}
	}
	if call < 0 || spawned < 1 {
		t.Fatalf("the parent sent no Agent call (%d) or no subagent.spawned (%d)", call, spawned)
	}
	sp, res := parent.steps[spawned], parent.steps[spawned-1]
	recs, ok := res.body["records"].([]map[string]any)
	if !ok || len(recs) != 1 || str(recs[0], "op") != "result" {
		t.Fatalf("subagent.spawned follows %s %v, want the call's result", res.kind, res.body)
	}
	outcome, _ := recs[0]["result"].(map[string]any) //nolint:errcheck // nil fails the check below
	agent, _ := outcome["agent"].(map[string]any)    //nolint:errcheck // nil fails the check below
	if str(agent, "id") != "a7c1d2e3f4a5b6c70" || !sp.ts.Equal(res.ts) {
		t.Fatalf("result names agent %v at %s; subagent.spawned at %s", agent, res.ts, sp.ts)
	}
	want := map[string]string{"childSessionId": childID, "toolCallId": str(recs[0], "toolUseId"), "name": "Explore", "task": "Find callers"}
	for key, v := range want {
		if str(sp.body, key) != v {
			t.Fatalf("subagent.spawned %v: %s %q, want %q", sp.body, key, str(sp.body, key), v)
		}
	}
	childLast := child.steps[len(child.steps)-2].at // before its close
	if child.steps[0].at < parent.steps[call].at || res.at < childLast {
		t.Fatalf("child runs %s..%s; the call is at %s and its result at %s",
			child.steps[0].at, childLast, parent.steps[call].at, res.at)
	}
	if pc, cc := parent.steps[len(parent.steps)-1], child.steps[len(child.steps)-1]; cc.kind != kindClose || cc.at != pc.at {
		t.Fatalf("child ends with %s at %s, want session.close with the root's at %s", cc.kind, cc.at, pc.at)
	}
}

// models lists the models of session s's usage snapshots, each once, in the
// order they first appear.
func models(s *session) []string {
	var out []string
	seen := map[string]bool{}
	for _, st := range s.steps {
		recs, _ := st.body["records"].([]map[string]any) //nolint:errcheck // nil has no records
		for _, r := range recs {
			u, _ := r["usage"].(map[string]any) //nolint:errcheck // nil has no model
			if m := str(u, "model"); m != "" && !seen[m] {
				seen[m] = true
				out = append(out, m)
			}
		}
	}
	return out
}

// TestModelsArePerMessage checks the model is sent where Claude's stream
// sends it, on each assistant message's usage: the long scenario switches it
// halfway, and the tools scenario's subagent runs on its own.
func TestModelsArePerMessage(t *testing.T) {
	long := byID(longScenario)["fake-1"]
	if got := models(long); len(got) != 2 || got[0] != fakeModel || got[1] != "claude-sonnet-5-5" {
		t.Fatalf("long scenario models %v, want %s then claude-sonnet-5-5", got, fakeModel)
	}
	tools := byID(toolsScenario)
	if p, c := models(tools["fake-1"]), models(tools["fake-1:agent:a7c1d2e3f4a5b6c70"]); len(p) != 1 || p[0] != fakeModel || len(c) != 1 || c[0] != "claude-haiku-5-5" {
		t.Fatalf("tools scenario models %v, subagent %v; want %s and claude-haiku-5-5", p, c, fakeModel)
	}
}

func TestDropScenarioDropsAMessage(t *testing.T) {
	for _, st := range byID(dropScenario)["fake-1"].steps {
		if recs, ok := st.body["records"].([]map[string]any); ok && recs[0]["op"] == "drop" {
			return
		}
	}
	t.Fatal("no drop record")
}

func TestSpeedScalesThePacing(t *testing.T) {
	slow := write("fake-1", "", "test", testStart, 1, basicScenario)[0]
	fast := write("fake-1", "", "test", testStart, 4, basicScenario)[0]
	if got, want := fast.at, slow.at/4; got != want {
		t.Fatalf("at speed 4 the session lasts %s, want %s", got, want)
	}
}

// str reads a string field of a record, "" when it is absent or not a string.
func str(r map[string]any, key string) string {
	s, ok := r[key].(string)
	if !ok {
		return ""
	}
	return s
}
