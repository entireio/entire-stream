package main

import (
	"testing"
	"time"
)

// recorded is what a scenario sent, per session.
type recorded struct {
	batches map[string][][]event
	order   []string // sessions in the order they opened
}

// record plays script as session id against an in-memory recorder, with a
// fixed clock and no pauses.
func record(t *testing.T, id string, script scenario) recorded {
	t.Helper()
	rec := recorded{batches: map[string][][]event{}}
	clock := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	var run func(id, parent string, script scenario) error
	run = func(id, parent string, script scenario) error {
		rec.order = append(rec.order, id)
		s := &session{
			id: id, parent: parent,
			now:   func() time.Time { return clock },
			sleep: func(time.Duration) {},
			send: func(b []event) error {
				rec.batches[id] = append(rec.batches[id], b)
				return nil
			},
			child: run,
		}
		return play(s, script)
	}
	if err := run(id, "", script); err != nil {
		t.Fatal(err)
	}
	return rec
}

// checkStream checks one session's batches against what entire-api accepts.
func checkStream(t *testing.T, id string, batches [][]event) {
	t.Helper()
	var seq int64
	created := map[string]map[string]bool{} // message id -> its tool_use ids
	for bi, batch := range batches {
		for ei, e := range batch {
			seq++
			if e.Seq != seq {
				t.Fatalf("%s: seq %d where %d was due", id, e.Seq, seq)
			}
			if _, err := time.Parse(time.RFC3339, e.TS); err != nil {
				t.Fatalf("%s seq %d: ts %q: %v", id, e.Seq, e.TS, err)
			}
			switch {
			case seq == 1 && (e.Kind != "session.open" || str(e.Body, "agent") == ""):
				t.Fatalf("%s: first event %s %v, want session.open with an agent", id, e.Kind, e.Body)
			case e.Kind == kindClose && (bi != len(batches)-1 || ei != len(batch)-1):
				t.Fatalf("%s: session.close at seq %d is not the stream's last event", id, e.Seq)
			case e.Kind == kindRecords:
				checkRecords(t, id, e, created)
			}
		}
	}
	last := batches[len(batches)-1]
	if k := last[len(last)-1].Kind; k != kindClose {
		t.Fatalf("%s: last event %s, want session.close", id, k)
	}
}

// checkRecords checks what entire-api validates: a record other than message
// targets an existing message, and every message and append carries an
// RFC 3339 ts. It also checks that a result answers a tool_use already on its
// message, so the viewer can pair the two. created maps each message id to its
// tool_use ids.
func checkRecords(t *testing.T, id string, e event, created map[string]map[string]bool) {
	t.Helper()
	recs, ok := e.Body["records"].([]map[string]any)
	if !ok || len(recs) == 0 {
		t.Fatalf("%s seq %d: records body %v", id, e.Seq, e.Body)
	}
	for _, r := range recs {
		op := str(r, "op")
		msgID := str(r, "id")
		if op == "message" {
			created[msgID] = map[string]bool{}
		} else if created[msgID] == nil {
			t.Fatalf("%s seq %d: %s targets unknown message %q", id, e.Seq, op, msgID)
		}
		if op == "message" || op == "append" {
			ts := str(r, "ts")
			if _, err := time.Parse(time.RFC3339, ts); err != nil {
				t.Fatalf("%s seq %d: %s %s without an RFC 3339 ts (%q)", id, e.Seq, op, msgID, ts)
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
			t.Fatalf("%s seq %d: result for %q, which is not a tool_use on message %q", id, e.Seq, str(r, "toolUseId"), msgID)
		}
	}
}

func TestScenariosBuildValidStreams(t *testing.T) {
	for name, script := range scenarios {
		t.Run(name, func(t *testing.T) {
			rec := record(t, "fake-1", script)
			for _, id := range rec.order {
				checkStream(t, id, rec.batches[id])
			}
		})
	}
}

func TestToolsScenarioStreamsItsSubagent(t *testing.T) {
	rec := record(t, "fake-1", toolsScenario)
	if len(rec.order) != 2 || rec.order[1] != "fake-1-sub" {
		t.Fatalf("sessions %v, want fake-1 then fake-1-sub", rec.order)
	}
	open := rec.batches["fake-1-sub"][0][0]
	if open.Body["parentSessionId"] != "fake-1" {
		t.Fatalf("child session.open %v, want parentSessionId fake-1", open.Body)
	}
	var spawned bool
	for _, b := range rec.batches["fake-1"] {
		for _, e := range b {
			spawned = spawned || (e.Kind == "subagent.spawned" && e.Body["childSessionId"] == "fake-1-sub")
		}
	}
	if !spawned {
		t.Fatal("the parent never sent subagent.spawned for fake-1-sub")
	}
}

func TestDropScenarioDropsAMessage(t *testing.T) {
	rec := record(t, "fake-1", dropScenario)
	for _, b := range rec.batches["fake-1"] {
		for _, e := range b {
			if recs, ok := e.Body["records"].([]map[string]any); ok && recs[0]["op"] == "drop" {
				return
			}
		}
	}
	t.Fatal("no drop record")
}

// str reads a string field of a record, "" when it is absent or not a string.
func str(r map[string]any, key string) string {
	s, ok := r[key].(string)
	if !ok {
		return ""
	}
	return s
}
