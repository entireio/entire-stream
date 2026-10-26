package main

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/entireio/entire-stream/internal/livestream"
)

// stepSession returns a session of n events, session.open then records,
// one every gap from start.
func stepSession(start time.Time, n int, gap time.Duration) *session {
	s := &session{id: "s", start: start}
	s.emit(0, ev(kindOpen, map[string]any{"agent": fakeAgent}))
	for i := 1; i < n; i++ {
		s.at += gap
		s.records(1, message("m", roleUser, s.ts(), textBlock("hi")))
	}
	return s
}

// drain returns every event src has now.
func drain(t *testing.T, src *source) []livestream.Event {
	t.Helper()
	var out []livestream.Event
	for {
		e, ok, err := src.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out = append(out, e)
	}
}

func TestSourceHoldsAnEventUntilItIsDue(t *testing.T) {
	src := newSource(stepSession(time.Now(), 2, 50*time.Millisecond), time.Now)
	if got := drain(t, src); len(got) != 1 || got[0].Kind != kindOpen {
		t.Fatalf("events at the start %v, want session.open alone", got)
	}
	select {
	case <-src.Ready():
	case <-time.After(5 * time.Second):
		t.Fatal("Ready was not signalled when the next event was due")
	}
	if got := drain(t, src); len(got) != 1 || got[0].Kind != kindRecords || got[0].Turn != 1 {
		t.Fatalf("events once due %v, want the records event of turn 1", got)
	}
}

func TestSourceResetToGivesTheSameEvents(t *testing.T) {
	src := newSource(stepSession(testStart, 4, time.Second), func() time.Time { return testStart.Add(time.Hour) })
	first := drain(t, src)
	if err := src.ResetTo(2); err != nil {
		t.Fatal(err)
	}
	again := drain(t, src)
	if len(first) != 4 || len(again) != 3 {
		t.Fatalf("got %d events, then %d from seq 2; want 4 and 3", len(first), len(again))
	}
	for i, e := range again {
		if want := first[i+1]; e.Kind != want.Kind || !e.TS.Equal(want.TS) || !bytes.Equal(e.Body, want.Body) {
			t.Fatalf("seq %d resent as %s %s, first sent as %s %s", i+2, e.Kind, e.Body, want.Kind, want.Body)
		}
	}
	if err := src.ResetTo(6); err == nil {
		t.Fatal("ResetTo past the script's end returned no error")
	}
}

func TestSourceDetachKeepsWhatWasSentAndCloses(t *testing.T) {
	now := testStart.Add(1500 * time.Millisecond)
	src := newSource(stepSession(testStart, 5, time.Second), func() time.Time { return now })
	if got := drain(t, src); len(got) != 2 {
		t.Fatalf("got %d events by 1.5 s, want 2", len(got))
	}
	if reason := src.detach(); reason != reasonDetached {
		t.Fatalf("detach reason %q, want detached", reason)
	}
	if err := src.ResetTo(1); err != nil {
		t.Fatal(err)
	}
	got := drain(t, src)
	if len(got) != 3 || got[0].Kind != kindOpen || got[1].Kind != kindRecords || got[2].Kind != kindClose {
		t.Fatalf("events after detach %v, want session.open, records, session.close", got)
	}
	var body map[string]string
	if err := json.Unmarshal(got[2].Body, &body); err != nil || body["reason"] != reasonDetached {
		t.Fatalf("close body %s, want reason detached", got[2].Body)
	}
	if reason := src.detach(); reason != reasonDetached {
		t.Fatalf("second detach reason %q, want the close already sent (detached)", reason)
	}
}

func TestSourceDetachSendsNothingForAnUnopenedSession(t *testing.T) {
	src := newSource(stepSession(testStart.Add(time.Hour), 3, time.Second), func() time.Time { return testStart })
	if reason := src.detach(); reason != "" {
		t.Fatalf("detach reason %q for a session that never opened, want none", reason)
	}
	if got := drain(t, src); len(got) != 0 {
		t.Fatalf("an unopened session sent %v after detach", got)
	}
}

func TestSourceDetachAfterTheScriptsCloseKeepsIt(t *testing.T) {
	s := write("fake-1", "", "test", testStart, 1, basicScenario)[0]
	src := newSource(s, func() time.Time { return testStart.Add(time.Hour) })
	drain(t, src)
	if reason := src.detach(); reason != reasonEnded {
		t.Fatalf("detach reason %q after the script closed, want ended", reason)
	}
	if got := drain(t, src); len(got) != 0 {
		t.Fatalf("detach after the close added %v", got)
	}
}
