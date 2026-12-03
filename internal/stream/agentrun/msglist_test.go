//nolint:goconst // request IDs, as the terminal shows them
package agentrun

import (
	"slices"
	"testing"
)

func textEntry(s string) wireMsg {
	return wireMsg{Type: msgMessage, Line: &Line{Kind: lineText, Text: s}}
}

// shown is a batch as a terminal shows it: its lines' texts, a state as
// "state" followed by the requests of its open permissions.
func shown(ms []wireMsg) []string {
	var out []string
	for _, m := range ms {
		switch {
		case m.Type == msgState:
			out = append(out, "state")
			for _, p := range m.Lines {
				out = append(out, p.Permission.RequestID)
			}
		case m.Line != nil:
			out = append(out, m.Line.Text)
		case m.Permission != nil:
			out = append(out, m.Permission.RequestID+" "+m.Permission.Outcome)
		}
	}
	return out
}

// A bookmark within the kept entries reads on from it; one that fell off
// (or none) gets the state, with the permissions opened before the kept
// entries and still open, then the kept entries. A status like the last
// is not added again, and the state carries the latest.
func TestMsgListBookmarks(t *testing.T) {
	t.Parallel()
	l := newMsgList(3)
	l.add(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "old"}})
	l.add(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "gone"}})
	l.add(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "gone", Outcome: "Denied"}})
	l.add(wireMsg{Type: msgStatus, Status: &StatusView{Phase: phaseActive}})
	l.add(wireMsg{Type: msgStatus, Status: &StatusView{Phase: phaseActive}}) // the same: not added
	l.add(textEntry("a"))
	l.add(textEntry("b"))
	got, mark, ok := l.read(0, nil)
	if !ok || mark != 6 || !slices.Equal(shown(got), []string{"state", "old", "a", "b"}) || got[0].Status.Phase != phaseActive {
		t.Fatalf("fresh read %q mark %d", shown(got), mark)
	}
	l.add(textEntry("c"))
	if got, mark, _ = l.read(mark, nil); mark != 7 || !slices.Equal(shown(got), []string{"c"}) {
		t.Fatalf("read on %q mark %d", shown(got), mark)
	}
	for _, s := range []string{"d", "e", "f"} {
		l.add(textEntry(s))
	}
	if got, mark, _ = l.read(7, nil); mark != 10 || !slices.Equal(shown(got), []string{"d", "e", "f"}) {
		t.Fatalf("read at the edge %q mark %d", shown(got), mark)
	}
	if got, _, _ = l.read(5, nil); !slices.Equal(shown(got), []string{"state", "old", "d", "e", "f"}) {
		t.Fatalf("fell off: %q", shown(got))
	}
	l.close()
	if _, _, ok = l.read(mark, nil); ok {
		t.Fatal("a closed list read past its end")
	}
}

// A reader waits for the next entry, and a closed done ends its wait.
func TestMsgListWaits(t *testing.T) {
	t.Parallel()
	l := newMsgList(10)
	l.add(textEntry("a"))
	got := make(chan []string, 1)
	go func() {
		out, _, _ := l.read(1, nil)
		got <- shown(out)
	}()
	l.add(textEntry("b"))
	if s := <-got; !slices.Equal(s, []string{"b"}) {
		t.Fatalf("waited for %q", s)
	}
	done := make(chan struct{})
	close(done)
	if _, _, ok := l.read(2, done); ok {
		t.Fatal("a read whose terminal went did not end")
	}
}
