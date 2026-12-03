//nolint:goconst // test values
package agentrun

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"golang.org/x/term"
)

// clientRig runs the client against a scripted host on a pipe.
type clientRig struct {
	host net.Conn
	out  *syncWriter
	in   *io.PipeWriter
	sent chan wireMsg
	done chan error
}

func runClient(t *testing.T) *clientRig {
	t.Helper()
	a, b := net.Pipe()
	inR, inW := io.Pipe()
	r := &clientRig{host: b, out: &syncWriter{w: &bytes.Buffer{}}, in: inW, sent: make(chan wireMsg, 16), done: make(chan error, 1)}
	go func() { r.done <- (&termClient{agent: "Claude", conn: a, in: inR, out: r.out}).run(t.Context()) }()
	go func() {
		dec := json.NewDecoder(b)
		for {
			var m wireMsg
			if dec.Decode(&m) != nil {
				return
			}
			r.sent <- m
		}
	}()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = b.Close()
		if err := <-r.done; err != nil && !errors.Is(err, ErrDetached) {
			t.Errorf("the client: %v", err)
		}
	})
	return r
}

func (r *clientRig) hostSends(t *testing.T, msgs ...wireMsg) {
	t.Helper()
	enc := json.NewEncoder(r.host)
	for _, m := range msgs {
		if err := enc.Encode(m); err != nil {
			t.Fatal(err)
		}
	}
}

func (r *clientRig) next(t *testing.T) wireMsg {
	t.Helper()
	select {
	case m := <-r.sent:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("the client sent nothing")
		return wireMsg{}
	}
}

func TestClientRendersTheSession(t *testing.T) {
	r := runClient(t)
	r.hostSends(t,
		wireMsg{Type: msgState},
		wireMsg{Type: msgMessage, Line: &Line{Kind: "prompt", Text: "fix the flaky test in codex_test.go"}},
		wireMsg{Type: msgMessage, Line: &Line{Kind: "tool", Text: "Agent Explore: find the race"}},
		wireMsg{Type: msgMessage, Line: &Line{Kind: "tool", Text: "Grep t.Parallel", Depth: 1}},
		wireMsg{Type: msgMessage, Line: &Line{Kind: "text", Text: "The test races on …"}},
		wireMsg{Type: msgMessage, Line: &Line{Kind: "prompt", Text: "also run vet", Via: "web", Note: "sent · Claude reads it after the current step"}},
		wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: "Bash", Summary: "git push", Web: true}},
		wireMsg{Type: msgMessage, Line: &Line{Kind: "failure", Text: "Claude stopped: boom", Fix: "Run entire stream claude:s1 in /r on m"}},
		wireMsg{Type: msgStatus, Status: &StatusView{Phase: "active", WebControl: "on"}},
	)
	want := "› fix the flaky test in codex_test.go\n" +
		"● Agent Explore: find the race\n" +
		"  ⎿ ● Grep t.Parallel\n" +
		"Claude: The test races on …\n" +
		"› (web) also run vet  (sent · Claude reads it after the current step)\n" +
		"⚠ Permission: Bash `git push` — allow? [y/n]   (also on entire.com)\n" +
		"✗ Claude stopped: boom\n  → Run entire stream claude:s1 in /r on m\n" +
		"· active · web control: on\n"
	waitOutput(t, r, want)
}

func TestClientAnswersThePendingPermission(t *testing.T) {
	r := runClient(t)
	r.hostSends(t, wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: "Bash", Summary: "git push"}})
	waitOutput(t, r, "⚠ Permission: Bash `git push` — allow? [y/n]\n") // the card is in: the client knows it waits
	typeIn(t, r, "n not on main\n")
	if m := r.next(t); m.Type != msgAnswer || m.RequestID != "r1" || m.Allow || m.Reason != "not on main" {
		t.Fatalf("sent %+v", m)
	}
	r.hostSends(t, wireMsg{Type: msgPermission, Permission: &PermissionView{RequestID: "r1", Tool: "Bash", Summary: "git push", Outcome: "Denied in terminal"}})
	waitOutput(t, r, "⚠ Permission: Bash `git push` — allow? [y/n]\n✗ Bash `git push`: Denied in terminal\n")
	typeIn(t, r, "n\n") // no permission waits now: a prompt
	if m := r.next(t); m.Type != msgPrompt || m.Text != "n" {
		t.Fatalf("sent %+v", m)
	}
}

// In raw mode, Ctrl-C (byte 3) is an interrupt, not the end.
func TestClientCtrlCInterrupts(t *testing.T) {
	r := runClient(t)
	typeIn(t, r, "\x03\n") // what a pipe carries; a terminal's raw byte goes through ctrlWatch
	if m := r.next(t); m.Type != msgInterrupt {
		t.Fatalf("sent %+v, want an interrupt", m)
	}
}

// Ctrl-D (EOF) and /detach detach: the session keeps running, and the
// terminal says how to come back.
func TestClientCtrlDDetaches(t *testing.T) {
	for name, detach := range map[string]func(r *clientRig){
		"Ctrl-D":  func(r *clientRig) { _ = r.in.Close() },
		"/detach": func(r *clientRig) { typeIn(t, r, "/detach\n") },
	} {
		t.Run(name, func(t *testing.T) {
			r := runClient(t)
			r.hostSends(t, wireMsg{Type: msgState, Ref: "claude:s1"})
			detach(r)
			if m := r.next(t); m.Type != msgDetach {
				t.Fatalf("sent %+v, want detach", m)
			}
			r.hostSends(t, wireMsg{Type: msgDetached})
			_ = r.host.Close()
			if err := <-r.done; !errors.Is(err, ErrDetached) {
				t.Fatalf("run = %v, want ErrDetached", err)
			}
			r.done <- nil
			waitOutput(t, r, "Detached. Session keeps running. Reattach: entire stream claude:s1\n")
		})
	}
}

func waitOutput(t *testing.T, r *clientRig, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got := r.out.String()
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("output\n%s\nwant\n%s", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (s *syncWriter) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return fmt.Sprint(s.w)
}

// typeIn types s into the client's input.
func typeIn(t *testing.T, r *clientRig, s string) {
	t.Helper()
	if _, err := io.WriteString(r.in, s); err != nil {
		t.Fatal(err)
	}
}

// With a line editor, the terminal shows what was typed already: the
// host's echo of this terminal's prompt isn't printed again (its note
// is), and the end leaves the cursor on a line of its own.
func TestClientWithALineEditor(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	inR, inW := io.Pipe()
	t.Cleanup(func() { _ = inW.Close() })
	var shown bytes.Buffer
	out := &syncWriter{w: &shown}
	c := &termClient{agent: "Claude", conn: a, in: inR, out: out}
	c.line = term.NewTerminal(struct {
		io.Reader
		io.Writer
	}{inR, out}, "› ")
	c.sentPrompt("say hi")
	c.sentPrompt("also this")
	c.render(wireMsg{Type: msgMessage, Line: &Line{Kind: linePrompt, Text: "say hi"}})
	c.render(wireMsg{Type: msgMessage, Line: &Line{Kind: linePrompt, Text: "also this", Note: "sent · Claude reads it after the current step"}})
	c.render(wireMsg{Type: msgMessage, Line: &Line{Kind: linePrompt, Text: "from another terminal"}})
	c.sessionEnded() // the host closed the connection
	got := out.String()
	if strings.Contains(got, "say hi") || strings.Contains(got, "› also this") || !strings.Contains(got, "(sent · Claude reads it after the current step)") ||
		!strings.Contains(got, "› from another terminal") {
		t.Fatalf("shown %q", got)
	}
	if !strings.HasSuffix(got, "Session ended\r\n") {
		t.Fatalf("shown %q: want the end on a line of its own, no prompt after it", got)
	}
}

func TestClientStatusLine(t *testing.T) {
	t.Parallel()
	r := runClient(t)
	r.hostSends(t, wireMsg{Type: msgStatus, Status: &StatusView{Phase: "idle", Mode: "Auto mode", Agent: "Claude Code 2.1.333", WebControl: "on"}})
	waitOutput(t, r, "· idle · Auto mode · Claude Code 2.1.333 · web control: on\n")
}

// A host that dies without saying the session ended (killed): the
// terminal says so, with how to resume, on lines of their own.
func TestClientHostGone(t *testing.T) {
	r := runClient(t)
	r.hostSends(t, wireMsg{Type: msgState, Ref: "claude:s1", Machine: "devbox", Path: "/r"})
	if err := r.host.Close(); err != nil {
		t.Fatal(err)
	}
	err := <-r.done
	r.done <- nil // for the cleanup
	if code, ok := errors.AsType[*ExitCodeError](err); !ok || code.Code != 1 {
		t.Fatalf("run = %v, want exit 1", err)
	}
	waitOutput(t, r, "✗ Session ended unexpectedly on devbox\n  → Run entire stream claude:s1 in /r\n")
}

// The client forwards the SIGINTs the command took as interrupts, and its
// forwarder ends with it.
func TestClientJoinsItsInterrupts(t *testing.T) {
	t.Parallel()
	a, b := net.Pipe()
	inR, inW := io.Pipe()
	t.Cleanup(func() { _ = inW.Close() })
	ints := make(chan os.Signal, 1)
	c := &termClient{agent: "Claude", conn: a, in: inR, out: io.Discard, interrupts: ints}
	done := make(chan error, 1)
	go func() { done <- c.run(t.Context()) }()
	ints <- os.Interrupt
	var m wireMsg
	if err := json.NewDecoder(b).Decode(&m); err != nil || m.Type != msgInterrupt {
		t.Fatalf("sent %+v (%v), want an interrupt", m, err)
	}
	_ = b.Close() // the host ends the session
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := c.g.running(); n != 0 {
		t.Fatalf("%d of the client's goroutines still run after it returned", n)
	}
}
