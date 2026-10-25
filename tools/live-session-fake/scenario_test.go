package main

import (
	"testing"
	"time"
)

var testStart = time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)

// byID writes script as session id and returns its sessions by ID.
func byID(id string, script scenario) map[string]*session {
	m := map[string]*session{}
	for _, s := range write(id, "", "test", testStart, 1, script) {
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
		case i == 0 && (st.kind != kindOpen || str(st.body, "agent") == ""):
			t.Fatalf("%s: first event %s %v, want session.open with an agent", s.id, st.kind, st.body)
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
// tool_use ids.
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
		if op == "result" && !created[msgID][str(r, "toolUseId")] {
			t.Fatalf("%s step %d: result for %q, which is not a tool_use on message %q", id, i, str(r, "toolUseId"), msgID)
		}
	}
}

func TestScenariosWriteValidSessions(t *testing.T) {
	for name, script := range scenarios {
		t.Run(name, func(t *testing.T) {
			for _, s := range byID("fake-1", script) {
				checkSession(t, s)
			}
		})
	}
}

// TestToolsScenarioPlaysItsSubagentInline checks the subagent's session opens
// after the parent announces it, and the parent goes on only once it ended.
func TestToolsScenarioPlaysItsSubagentInline(t *testing.T) {
	all := write("fake-1", "", "test", testStart, 1, toolsScenario)
	if len(all) != 2 || all[0].id != "fake-1" || all[1].id != "fake-1-sub" {
		t.Fatalf("sessions %v, want fake-1 then fake-1-sub", all)
	}
	parent, child := all[0], all[1]
	if child.steps[0].body["parentSessionId"] != "fake-1" {
		t.Fatalf("child session.open %v, want parentSessionId fake-1", child.steps[0].body)
	}
	i := -1
	for j, st := range parent.steps {
		if st.kind == "subagent.spawned" && st.body["childSessionId"] == "fake-1-sub" {
			i = j
		}
	}
	if i < 0 {
		t.Fatal("the parent never sent subagent.spawned for fake-1-sub")
	}
	// The spec's body: all four fields, always present.
	for _, key := range []string{"childSessionId", "toolCallId", "name", "task"} {
		if str(parent.steps[i].body, key) == "" {
			t.Fatalf("subagent.spawned %v has no %s", parent.steps[i].body, key)
		}
	}
	childEnd := child.steps[len(child.steps)-1].at
	if child.steps[0].at < parent.steps[i].at || parent.steps[i+1].at < childEnd {
		t.Fatalf("child runs %s..%s; parent spawns at %s and goes on at %s",
			child.steps[0].at, childEnd, parent.steps[i].at, parent.steps[i+1].at)
	}
}

func TestDropScenarioDropsAMessage(t *testing.T) {
	for _, st := range byID("fake-1", dropScenario)["fake-1"].steps {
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
