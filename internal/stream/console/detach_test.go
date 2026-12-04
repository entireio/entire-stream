//go:build unix

package console

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
