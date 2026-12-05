//go:build unix

package console

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A held socket's probe: a live host answers; nothing listening doesn't.
func TestAnswers(t *testing.T) {
	dir := shortRunDir(t)
	socket := filepath.Join(dir, "h.sock")
	if answers(t.Context(), socket) {
		t.Fatal("no socket answered")
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if !answers(t.Context(), socket) {
		t.Fatal("a listening host didn't answer")
	}
}

// A terminal that types /detach (in any case) is answered detached and
// leaves; the session goes on (the host counted it in and out).
func TestDetach(t *testing.T) {
	dir := shortRunDir(t)
	r := newHostRig(t, true)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(dir, "h.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go r.h.serve(ln)
	conn, err := dialHost(t.Context(), ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	in, typed := io.Pipe()
	done := make(chan error, 1)
	out := &lockedBuffer{}
	go func() { _, err := (&view{conn: conn, in: in, out: out}).run(); done <- err }()
	if _, err := io.WriteString(typed, "/Detach\n"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, errDetached) {
		t.Fatalf("view ended with %v, want errDetached", err)
	}
	if m := <-r.h.ev; m != (evTerminals{+1}) {
		t.Fatalf("first %#v", m)
	}
	if m := <-r.h.ev; m != (evTerminals{-1}) {
		t.Fatalf("then %#v", m)
	}
	if r.h.finished || strings.Contains(out.String(), "ended") {
		t.Fatal("the session ended")
	}
}

// A terminal that detaches as the session ends is told the session ended
// (its exit status and delivery summary follow), not that it keeps running.
func TestDetachRacingTheEndIsToldTheEnd(t *testing.T) {
	t.Parallel()
	r := newHostRig(t, true)
	if got := r.h.leaving(); got.Type != msgDetached {
		t.Fatalf("a running session: told %q, want detached", got.Type)
	}
	r.h.msgs.close(wireMsg{Type: msgEnded, Code: 3})
	if got := r.h.leaving(); got.Type != msgEnded || got.Code != 3 {
		t.Fatalf("an ended session: told %+v, want ended with its code", got)
	}
}

// A reattached terminal whose input is no terminal and ends (a pipe,
// /dev/null) detaches: the session it found running keeps running.
func TestReattachedInputEndDetaches(t *testing.T) {
	dir := shortRunDir(t)
	r := newHostRig(t, true)
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(dir, "h.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go r.h.serve(ln)
	conn, err := dialHost(t.Context(), ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	out := &lockedBuffer{}
	if _, err := (&view{conn: conn, in: strings.NewReader(""), out: out, detachAtEOF: true}).run(); !errors.Is(err, errDetached) {
		t.Fatalf("view ended with %v, want errDetached", err)
	}
	if r.h.finished || strings.Contains(out.String(), "ended") {
		t.Fatal("the session ended")
	}
}

// A host gone without a word (it crashed) leaves the terminal with how to
// resume the session.
func TestHostGoneSaysHowToResume(t *testing.T) {
	t.Parallel()
	conn, host := net.Pipe()
	_ = host.Close()
	in, typed := io.Pipe()
	defer typed.Close()
	sig := &terminalSignals{interrupts: make(chan os.Signal), terminated: make(chan os.Signal)}
	ended, err := runView("claude", testSession, conn, in, io.Discard, sig, false)
	if ended || !errors.Is(err, errHostGone) || !strings.Contains(err.Error(), "resume it with `entire stream claude:"+testSession+" --console`") {
		t.Fatalf("ended %v, %v", ended, err)
	}
}

// A terminal reattaching to a session whose earlier requests were answered
// before it attached: their resolutions in the history it is shown make no
// bare y late, so its first y answers the request opened since. A request
// it was shown open, then answered elsewhere, still makes the next bare y
// late.
func TestReattachedHistoryMakesNoAnswerLate(t *testing.T) {
	dir := shortRunDir(t)
	r := newHostRig(t, true)
	asked := func(id string) any {
		return evReport{Report{Kind: ReportPermission, Permission: Permission{RequestID: id, Tool: testTool, Summary: "ls " + id}}}
	}
	answered := func(id string) any { return evInput{wireMsg{Type: msgAnswer, RequestID: id, Allow: true}} }
	r.do(evReport{Report{Kind: ReportTurnStart}})
	for i := 1; i <= 6; i++ {
		id := fmt.Sprintf("r%d", i)
		r.do(asked(id), answered(id)) // by a terminal gone since
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(dir, "h.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go r.h.serve(ln)
	conn, err := dialHost(t.Context(), ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	in, typed := io.Pipe()
	defer typed.Close()
	out := &lockedBuffer{}
	go func() { _, _ = (&view{conn: conn, in: in, out: out, detachAtEOF: true}).run() }() //nolint:errcheck // the test reads what it printed
	out.waitFor(t, "#6 Bash: allowed")
	if m := <-r.h.ev; m != (evTerminals{+1}) {
		t.Fatalf("first %#v", m)
	}
	typeAnswer := func(line, id string) {
		t.Helper()
		if _, err := io.WriteString(typed, line+"\n"); err != nil {
			t.Fatal(err)
		}
		var got any
		select {
		case got = <-r.h.ev:
		case <-time.After(5 * time.Second):
		}
		m, ok := got.(evInput)
		if !ok || m.m.Type != msgAnswer || m.m.RequestID != id {
			t.Fatalf("%q sent %#v, want an answer to %s; the view printed:\n%s", line, got, id, out.String())
		}
		r.do(m)
	}
	r.do(asked("r7"))
	out.waitFor(t, "? #7 Allow Bash: ls r7 [y/n]")
	typeAnswer("y", "r7")
	out.waitFor(t, "#7 Bash: allowed")
	r.do(asked("r8"))
	out.waitFor(t, "? #8 Allow Bash: ls r8 [y/n]")
	r.do(answered("r8"), asked("r9")) // answered elsewhere
	out.waitFor(t, "? #9 Allow Bash: ls r9 [y/n]")
	from := len(out.String())
	if _, err := io.WriteString(typed, "y\n"); err != nil {
		t.Fatal(err)
	}
	out.waitFrom(t, from, "- That request was already answered.\n- #9 is open: answer y 9 or n 9.")
	typeAnswer("y 9", "r9")
}
