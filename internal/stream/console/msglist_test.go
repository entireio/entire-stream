//nolint:goconst // the tests' literal inputs and outputs, as written
package console

import (
	"fmt"
	"strconv"
	"testing"
)

func textMsg(s string) wireMsg { return wireMsg{Type: msgLine, Line: &Line{Kind: lineText, Text: s}} }

func texts(ms []wireMsg) []string {
	var out []string
	for _, m := range ms {
		switch {
		case m.Line != nil:
			out = append(out, m.Line.Text)
		case m.Permission != nil:
			out = append(out, "perm:"+m.Permission.RequestID+":"+m.Permission.Outcome)
		default:
			out = append(out, m.Type)
		}
	}
	return out
}

// A terminal that keeps up gets exactly the entries after its bookmark, in
// order.
func TestMsgListReadsFromTheBookmark(t *testing.T) {
	t.Parallel()
	l := newMsgList(10)
	l.add(textMsg("a"))
	out, mark, ok := l.read(fresh, nil)
	if !ok || fmt.Sprint(texts(out)) != "[state a]" || mark != 1 {
		t.Fatalf("first read %v %d %v", texts(out), mark, ok)
	}
	l.add(textMsg("b"))
	l.add(textMsg("c"))
	out, mark, _ = l.read(mark, nil)
	if fmt.Sprint(texts(out)) != "[b c]" || mark != 3 {
		t.Fatalf("second read %v %d", texts(out), mark)
	}
}

// A slow terminal is never dropped: once its bookmark fell off the kept
// entries it gets the state (with a permission opened before them and
// still open), then everything kept, and goes on from there.
func TestMsgListSlowTerminalCatchesUp(t *testing.T) {
	t.Parallel()
	l := newMsgList(5)
	l.add(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: "Bash"}})
	_, mark, _ := l.read(fresh, nil)
	for i := range 12 {
		l.add(textMsg(strconv.Itoa(i)))
	}
	out, mark, ok := l.read(mark, nil)
	if !ok || out[0].Type != msgState || len(out[0].Lines) != 1 || out[0].Lines[0].Permission.RequestID != "r1" {
		t.Fatalf("catch-up starts %+v", out[0])
	}
	if got := fmt.Sprint(texts(out[1:])); got != "[7 8 9 10 11]" {
		t.Fatalf("catch-up entries %s", got)
	}
	l.add(textMsg("12"))
	if out, _, _ := l.read(mark, nil); fmt.Sprint(texts(out)) != "[12]" {
		t.Fatalf("after catching up %v", texts(out))
	}
}

// Two terminals both see a permission and its resolution; the resolved
// one leaves the state.
func TestMsgListTwoTerminalsSeeAPermissionAndItsAnswer(t *testing.T) {
	t.Parallel()
	l := newMsgList(100)
	_, a, _ := l.read(fresh, nil)
	_, b, _ := l.read(fresh, nil)
	l.add(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1"}})
	l.add(wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Outcome: "allowed"}})
	for _, mark := range []int64{a, b} {
		if out, _, _ := l.read(mark, nil); fmt.Sprint(texts(out)) != "[perm:r1: perm:r1:allowed]" {
			t.Fatalf("terminal read %v", texts(out))
		}
	}
	if st := l.state(); len(l.open) != 0 || len(st.Lines) != 0 {
		t.Fatalf("still open: %+v", l.open)
	}
}

// A closed list gives a reader what is left, then ends it; nobody attaches
// to it.
func TestMsgListClose(t *testing.T) {
	t.Parallel()
	l := newMsgList(10)
	if n, ok := l.attach(); !ok || n != 1 {
		t.Fatalf("attach = %d %v", n, ok)
	}
	_, mark, _ := l.read(fresh, nil)
	l.add(textMsg("bye"))
	l.close(wireMsg{Type: msgEnded, Code: 3})
	if out, m, ok := l.read(mark, nil); !ok || fmt.Sprint(texts(out)) != "[bye]" {
		t.Fatalf("left %v %v", texts(out), ok)
	} else if _, _, ok := l.read(m, nil); ok {
		t.Fatal("read after the end: ok")
	}
	if l.lastMsg().Code != 3 {
		t.Fatalf("last %+v", l.lastMsg())
	}
	if _, ok := l.attach(); ok {
		t.Fatal("attached to a closed list")
	}
	if n := l.detach(); n != 0 {
		t.Fatalf("readers left %d", n)
	}
}

// A reader waiting for entries leaves when its terminal goes.
func TestMsgListReadLeavesWhenDone(t *testing.T) {
	t.Parallel()
	l := newMsgList(10)
	_, mark, _ := l.read(fresh, nil)
	done := make(chan struct{})
	close(done)
	if _, _, ok := l.read(mark, done); ok {
		t.Fatal("read past done")
	}
}

func TestMsgListStatusOnlyOnChange(t *testing.T) {
	t.Parallel()
	l := newMsgList(10)
	st := StatusView{Phase: "idle"}
	l.add(wireMsg{Type: msgStatus, Status: &st})
	l.add(wireMsg{Type: msgStatus, Status: &st})
	if l.next != 2 {
		t.Fatalf("%d entries, want 1", l.next-1)
	}
}
